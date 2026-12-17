"""Tier-C Statistical Parity Engine for SAS Statistical & Analytical PROCs.

For statistical procedures (`PROC LOGISTIC`, `PROC GLM`, `PROC MIXED`, `PROC GENMOD`,
`PROC LIFETEST`, `PROC PHREG`), numeric optimization solvers (SAS Newton-Raphson / Fisher
scoring / REML vs. Python statsmodels / scikit-learn / Spark MLlib) produce minor
floating-point solver differences (`1e-5` to `1e-3`) where exact bit-level equality is
inappropriate.

This zero-dependency engine implements regulator-grade statistical equivalence gates:
1. Two-sample Kolmogorov-Smirnov (KS) test (`D`-statistic + asymptotic Smirnov p-value)
2. Population Stability Index (PSI) with decile binning (SR 11-7 standard < 0.10)
3. Quantile band parity across tail and median percentiles (P01, P05, P25, P50, P75, P95, P99)
4. Scorecard / probability model parity: ROC-AUC delta, aligned RMSE, MAE, Max Abs Diff,
   and Spearman rank correlation (`rho`)
5. Regression parameter estimate table parity (`Estimate`, `StdErr`, `Probt` by `Parameter`)
6. Cryptographic SHA-256 sealing of every `StatisticalParityCertificate`
"""

from __future__ import annotations

import hashlib
import json
import math
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from stratashift.models import StatisticalParityCertificate, StatParityMetricResult
from stratashift.parity.loaders import load_dataset, try_parse_float


@dataclass
class StatisticalParityConfig:
    """Configurable tolerances for Tier-C statistical equivalence verification."""

    max_ks_stat: float = 0.05
    min_ks_pvalue: float | None = 0.05
    max_psi: float = 0.10
    psi_bins: int = 10
    quantiles: tuple[float, ...] = (0.01, 0.05, 0.25, 0.50, 0.75, 0.95, 0.99)
    max_quantile_rel_tol: float = 0.01
    max_quantile_abs_tol: float = 1e-4
    max_auc_delta: float = 0.002
    max_rmse: float = 0.01
    min_rank_corr: float = 0.995
    param_rel_tol: float = 0.005
    param_abs_tol: float = 1e-4


def _smirnov_survival(z: float) -> float:
    """Asymptotic Kolmogorov-Smirnov survival function Q_KS(z) = 2 * sum_{k=1..inf} (-1)^{k-1} exp(-2 k^2 z^2)."""
    if z <= 0.0:
        return 1.0
    if z > 4.0:
        return 0.0
    total = 0.0
    for k in range(1, 101):
        term = math.exp(-2.0 * (k * k) * (z * z))
        total += term if (k % 2 == 1) else -term
        if term < 1e-12:
            break
    return max(0.0, min(1.0, 2.0 * total))


def compute_ks_2samp(x: list[float], y: list[float]) -> tuple[float, float]:
    """Exact two-sample KS supremum statistic `D` and asymptotic Smirnov p-value."""
    n = len(x)
    m = len(y)
    if n == 0 or m == 0:
        return 1.0, 0.0

    sx = sorted(x)
    sy = sorted(y)
    i = 0
    j = 0
    max_d = 0.0
    while i < n and j < m:
        vx = sx[i]
        vy = sy[j]
        if vx <= vy:
            while i < n and sx[i] == vx:
                i += 1
        if vy <= vx:
            while j < m and sy[j] == vy:
                j += 1
        d = abs((i / n) - (j / m))
        if d > max_d:
            max_d = d

    n_eff = (n * m) / (n + m)
    sqrt_n = math.sqrt(n_eff)
    z = (sqrt_n + 0.12 + 0.11 / sqrt_n) * max_d
    p_val = _smirnov_survival(z)
    return round(max_d, 8), round(p_val, 8)


def _quantile_sorted(sorted_vals: list[float], q: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    pos = max(0.0, min(1.0, q)) * (len(sorted_vals) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return sorted_vals[lo]
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def compute_psi(expected: list[float], actual: list[float], *, bins: int = 10) -> float:
    """Compute Population Stability Index (PSI) using legacy baseline quantile cutpoints."""
    if not expected or not actual:
        return 1.0

    sx = sorted(expected)
    if sx[0] == sx[-1]:
        # Constant baseline distribution
        exact_match = sum(1 for v in actual if abs(v - sx[0]) <= 1e-9) / len(actual)
        return 0.0 if exact_match >= 0.9999 else 1.0

    edges: list[float] = []
    for b in range(1, max(2, bins)):
        edge = _quantile_sorted(sx, b / bins)
        if not edges or edge > edges[-1]:
            edges.append(edge)

    num_buckets = len(edges) + 1
    exp_counts = [0] * num_buckets
    act_counts = [0] * num_buckets

    def _bucket(val: float) -> int:
        for idx, edge in enumerate(edges):
            if val <= edge:
                return idx
        return len(edges)

    for v in expected:
        exp_counts[_bucket(v)] += 1
    for v in actual:
        act_counts[_bucket(v)] += 1

    eps = 1e-6
    n_exp = len(expected)
    n_act = len(actual)
    psi = 0.0
    for c_e, c_a in zip(exp_counts, act_counts, strict=True):
        pe = max(eps, c_e / n_exp)
        pa = max(eps, c_a / n_act)
        psi += (pa - pe) * math.log(pa / pe)
    return round(max(0.0, psi), 8)


def compute_quantile_diffs(
    expected: list[float],
    actual: list[float],
    *,
    quantiles: tuple[float, ...] = (0.01, 0.05, 0.25, 0.50, 0.75, 0.95, 0.99),
) -> dict[str, dict[str, float]]:
    """Compare empirical quantiles between legacy and target numeric series."""
    sx = sorted(expected)
    sy = sorted(actual)
    out: dict[str, dict[str, float]] = {}
    for q in quantiles:
        qv_e = _quantile_sorted(sx, q)
        qv_a = _quantile_sorted(sy, q)
        abs_d = abs(qv_e - qv_a)
        rel_d = abs_d / max(abs(qv_e), 1e-12)
        out[f"P{int(round(q * 100)):02d}"] = {
            "legacy": round(qv_e, 8),
            "target": round(qv_a, 8),
            "abs_diff": round(abs_d, 8),
            "rel_diff": round(rel_d, 8),
        }
    return out


def _average_ranks(values: list[float]) -> list[float]:
    n = len(values)
    indexed = sorted(enumerate(values), key=lambda kv: kv[1])
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i
        while j + 1 < n and indexed[j + 1][1] == indexed[i][1]:
            j += 1
        avg_rank = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[indexed[k][0]] = avg_rank
        i = j + 1
    return ranks


def compute_roc_auc(y_true: list[int], y_score: list[float]) -> float | None:
    """Compute exact ROC-AUC via Mann-Whitney U with tie-averaged ranks."""
    if len(y_true) != len(y_score) or not y_true:
        return None
    n_pos = sum(1 for y in y_true if y == 1)
    n_neg = sum(1 for y in y_true if y == 0)
    if n_pos == 0 or n_neg == 0:
        return None
    ranks = _average_ranks(y_score)
    sum_pos_ranks = sum(r for r, y in zip(ranks, y_true, strict=True) if y == 1)
    u_stat = sum_pos_ranks - (n_pos * (n_pos + 1)) / 2.0
    return round(u_stat / (n_pos * n_neg), 8)


def compute_spearman(a: list[float], b: list[float]) -> float | None:
    """Compute exact Spearman rank correlation coefficient `rho`."""
    if len(a) != len(b) or len(a) < 2:
        return None
    ra = _average_ranks(a)
    rb = _average_ranks(b)
    mean_a = sum(ra) / len(ra)
    mean_b = sum(rb) / len(rb)
    cov = sum((x - mean_a) * (y - mean_b) for x, y in zip(ra, rb, strict=True))
    var_a = sum((x - mean_a) ** 2 for x in ra)
    var_b = sum((y - mean_b) ** 2 for y in rb)
    if var_a <= 0.0 or var_b <= 0.0:
        return 1.0 if a == b else 0.0
    return round(max(-1.0, min(1.0, cov / math.sqrt(var_a * var_b))), 8)


def _extract_numeric_series(rows: list[dict[str, Any]], col: str) -> list[float]:
    vals: list[float] = []
    for r in rows:
        num = try_parse_float(r.get(col))
        if num is not None and not math.isnan(num) and not math.isinf(num):
            vals.append(num)
    return vals


def _seal_stat_certificate(cert: StatisticalParityCertificate) -> str:
    payload = cert.model_dump(mode="json", exclude={"certificate_sha256"})
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class StatisticalParityEngine:
    """Evaluates Tier-C statistical equivalence for SAS analytical & modeling PROC outputs."""

    def __init__(self, config: StatisticalParityConfig | None = None) -> None:
        self.config = config or StatisticalParityConfig()

    def compare_files(
        self,
        *,
        unit_id: str,
        dataset_name: str,
        legacy_path: Path,
        target_path: Path,
        proc_family: str = "GENERIC_STAT",
        numeric_columns: list[str] | None = None,
        key_columns: list[str] | None = None,
        score_column: str | None = None,
        target_column: str | None = None,
        parameter_key_column: str | None = None,
    ) -> StatisticalParityCertificate:
        legacy_ds = load_dataset(legacy_path)
        target_ds = load_dataset(target_path)
        return self.compare_rows(
            unit_id=unit_id,
            dataset_name=dataset_name,
            legacy_columns=legacy_ds.columns,
            legacy_rows=legacy_ds.rows,
            target_columns=target_ds.columns,
            target_rows=target_ds.rows,
            proc_family=proc_family,
            numeric_columns=numeric_columns,
            key_columns=key_columns,
            score_column=score_column,
            target_column=target_column,
            parameter_key_column=parameter_key_column,
        )

    def compare_rows(
        self,
        *,
        unit_id: str,
        dataset_name: str,
        legacy_columns: list[str],
        legacy_rows: list[dict[str, Any]],
        target_columns: list[str],
        target_rows: list[dict[str, Any]],
        proc_family: str = "GENERIC_STAT",
        numeric_columns: list[str] | None = None,
        key_columns: list[str] | None = None,
        score_column: str | None = None,
        target_column: str | None = None,
        parameter_key_column: str | None = None,
    ) -> StatisticalParityCertificate:
        cfg = self.config
        common_cols = [c for c in legacy_columns if c in set(target_columns)]
        skip_cols = set(key_columns or [])
        if target_column:
            skip_cols.add(target_column)
        if parameter_key_column:
            skip_cols.add(parameter_key_column)

        if numeric_columns:
            eval_cols = [c for c in numeric_columns if c in common_cols]
        else:
            eval_cols = []
            for c in common_cols:
                if c in skip_cols:
                    continue
                lx = _extract_numeric_series(legacy_rows, c)
                tx = _extract_numeric_series(target_rows, c)
                if lx and tx:
                    eval_cols.append(c)

        metrics: list[StatParityMetricResult] = []
        auc_legacy: float | None = None
        auc_target: float | None = None
        auc_delta: float | None = None
        rmse_val: float | None = None
        mae_val: float | None = None
        max_abs_val: float | None = None
        rank_corr: float | None = None

        # Mode A: Parameter Estimate Table comparison (PROC GLM / PROC MIXED / PROC LOGISTIC estimates)
        if parameter_key_column and parameter_key_column in common_cols:
            leg_by_param = {str(r.get(parameter_key_column, "")).strip(): r for r in legacy_rows}
            tgt_by_param = {str(r.get(parameter_key_column, "")).strip(): r for r in target_rows}
            shared_params = sorted(set(leg_by_param) & set(tgt_by_param))
            missing_params = sorted(set(leg_by_param) - set(tgt_by_param))

            for col in eval_cols:
                worst_rel = 0.0
                worst_abs = 0.0
                worst_param = ""
                failed_params: list[str] = list(missing_params)
                for p in shared_params:
                    lv = try_parse_float(leg_by_param[p].get(col))
                    tv = try_parse_float(tgt_by_param[p].get(col))
                    if lv is None or tv is None:
                        continue
                    abs_d = abs(lv - tv)
                    rel_d = abs_d / max(abs(lv), 1e-12)
                    if abs_d > worst_abs:
                        worst_abs = abs_d
                    if rel_d > worst_rel:
                        worst_rel = rel_d
                        worst_param = p
                    if abs_d > cfg.param_abs_tol and rel_d > cfg.param_rel_tol:
                        failed_params.append(p)
                passed_col = len(failed_params) == 0 and len(shared_params) > 0
                metrics.append(
                    StatParityMetricResult(
                        column=col,
                        metric_kind="parameter_tolerance",
                        statistic=round(worst_rel, 8),
                        threshold=cfg.param_rel_tol,
                        passed=passed_col,
                        details={
                            "shared_parameters": len(shared_params),
                            "missing_parameters": missing_params,
                            "worst_parameter": worst_param,
                            "worst_abs_diff": round(worst_abs, 8),
                            "failed_parameters": failed_params[:10],
                        },
                        note=(
                            f"All {len(shared_params)} parameter estimates within tolerance"
                            if passed_col
                            else f"{len(failed_params)} parameter(s) exceeded tol (worst={worst_param}, rel={worst_rel:.4%})"
                        ),
                    )
                )
        else:
            # Mode B: Distribution-level equivalence (KS, PSI, Quantile Bands) per numeric column
            for col in eval_cols:
                leg_vals = _extract_numeric_series(legacy_rows, col)
                tgt_vals = _extract_numeric_series(target_rows, col)
                if not leg_vals or not tgt_vals:
                    continue

                ks_d, ks_p = compute_ks_2samp(leg_vals, tgt_vals)
                ks_ok = ks_d <= cfg.max_ks_stat and (
                    cfg.min_ks_pvalue is None or ks_p >= cfg.min_ks_pvalue
                )
                metrics.append(
                    StatParityMetricResult(
                        column=col,
                        metric_kind="ks_test",
                        statistic=ks_d,
                        p_value=ks_p,
                        threshold=cfg.max_ks_stat,
                        passed=ks_ok,
                        details={"n_legacy": len(leg_vals), "n_target": len(tgt_vals)},
                        note=f"KS D={ks_d:.5f} (p={ks_p:.4f}) vs max {cfg.max_ks_stat}",
                    )
                )

                psi_val = compute_psi(leg_vals, tgt_vals, bins=cfg.psi_bins)
                psi_ok = psi_val <= cfg.max_psi
                metrics.append(
                    StatParityMetricResult(
                        column=col,
                        metric_kind="psi",
                        statistic=psi_val,
                        threshold=cfg.max_psi,
                        passed=psi_ok,
                        details={"bins": cfg.psi_bins},
                        note=f"PSI={psi_val:.5f} vs SR 11-7 max {cfg.max_psi}",
                    )
                )

                q_diffs = compute_quantile_diffs(leg_vals, tgt_vals, quantiles=cfg.quantiles)
                worst_q_rel = max(d["rel_diff"] for d in q_diffs.values())
                q_ok = all(
                    (d["abs_diff"] <= cfg.max_quantile_abs_tol or d["rel_diff"] <= cfg.max_quantile_rel_tol)
                    for d in q_diffs.values()
                )
                metrics.append(
                    StatParityMetricResult(
                        column=col,
                        metric_kind="quantile_band",
                        statistic=round(worst_q_rel, 8),
                        threshold=cfg.max_quantile_rel_tol,
                        passed=q_ok,
                        details=q_diffs,
                        note=f"Max quantile rel diff={worst_q_rel:.4%} across {len(q_diffs)} percentiles",
                    )
                )

        # Mode C: Scorecard / Model Prediction Accuracy & Rank Order (when score_column specified)
        if score_column and score_column in common_cols:
            aligned_leg: list[float] = []
            aligned_tgt: list[float] = []
            aligned_y: list[int] = []

            if key_columns and all(k in common_cols for k in key_columns):
                leg_idx = {
                    tuple(str(r.get(k, "")) for k in key_columns): r for r in legacy_rows
                }
                tgt_idx = {
                    tuple(str(r.get(k, "")) for k in key_columns): r for r in target_rows
                }
                for key, lr in leg_idx.items():
                    tr = tgt_idx.get(key)
                    if tr is None:
                        continue
                    ls = try_parse_float(lr.get(score_column))
                    ts = try_parse_float(tr.get(score_column))
                    if ls is None or ts is None:
                        continue
                    aligned_leg.append(ls)
                    aligned_tgt.append(ts)
                    if target_column and target_column in common_cols:
                        yv = try_parse_float(lr.get(target_column))
                        if yv is not None:
                            aligned_y.append(1 if yv >= 0.5 else 0)
            else:
                for lr, tr in zip(legacy_rows, target_rows, strict=False):
                    ls = try_parse_float(lr.get(score_column))
                    ts = try_parse_float(tr.get(score_column))
                    if ls is None or ts is None:
                        continue
                    aligned_leg.append(ls)
                    aligned_tgt.append(ts)
                    if target_column and target_column in common_cols:
                        yv = try_parse_float(lr.get(target_column))
                        if yv is not None:
                            aligned_y.append(1 if yv >= 0.5 else 0)

            if aligned_leg:
                diffs = [abs(a - b) for a, b in zip(aligned_leg, aligned_tgt, strict=True)]
                rmse_val = round(math.sqrt(sum(d * d for d in diffs) / len(diffs)), 8)
                mae_val = round(sum(diffs) / len(diffs), 8)
                max_abs_val = round(max(diffs), 8)
                rank_corr = compute_spearman(aligned_leg, aligned_tgt)

                metrics.append(
                    StatParityMetricResult(
                        column=score_column,
                        metric_kind="rmse",
                        statistic=rmse_val,
                        threshold=cfg.max_rmse,
                        passed=rmse_val <= cfg.max_rmse,
                        details={"mae": mae_val, "max_abs_diff": max_abs_val, "aligned_rows": len(aligned_leg)},
                        note=f"RMSE={rmse_val:.6f}, MAE={mae_val:.6f}, MaxDiff={max_abs_val:.6f}",
                    )
                )
                if rank_corr is not None:
                    metrics.append(
                        StatParityMetricResult(
                            column=score_column,
                            metric_kind="spearman_rho",
                            statistic=rank_corr,
                            threshold=cfg.min_rank_corr,
                            passed=rank_corr >= cfg.min_rank_corr,
                            details={"aligned_rows": len(aligned_leg)},
                            note=f"Spearman rho={rank_corr:.6f} vs min {cfg.min_rank_corr}",
                        )
                    )
                if len(aligned_y) == len(aligned_leg):
                    auc_legacy = compute_roc_auc(aligned_y, aligned_leg)
                    auc_target = compute_roc_auc(aligned_y, aligned_tgt)
                    if auc_legacy is not None and auc_target is not None:
                        auc_delta = round(abs(auc_legacy - auc_target), 8)
                        metrics.append(
                            StatParityMetricResult(
                                column=score_column,
                                metric_kind="roc_auc_delta",
                                statistic=auc_delta,
                                threshold=cfg.max_auc_delta,
                                passed=auc_delta <= cfg.max_auc_delta,
                                details={"auc_legacy": auc_legacy, "auc_target": auc_target},
                                note=f"ROC-AUC legacy={auc_legacy:.5f} vs target={auc_target:.5f} (delta={auc_delta:.5f})",
                            )
                        )

        passed_cnt = sum(1 for m in metrics if m.passed)
        total_cnt = len(metrics)
        overall_passed = total_cnt > 0 and passed_cnt == total_cnt
        score = round(passed_cnt / total_cnt, 6) if total_cnt > 0 else 0.0

        failed_notes = [f"{m.column}:{m.metric_kind} ({m.note})" for m in metrics if not m.passed]
        summary = (
            f"Tier-C {proc_family} statistical parity PASSED ({passed_cnt}/{total_cnt} gates across {len(eval_cols)} column(s))."
            if overall_passed
            else f"Tier-C {proc_family} statistical parity FAILED ({passed_cnt}/{total_cnt} passed): "
            + "; ".join(failed_notes[:4])
        )

        cert = StatisticalParityCertificate(
            certificate_id=f"statcert_{uuid.uuid4().hex[:12]}",
            unit_id=unit_id,
            dataset_name=dataset_name,
            proc_family=proc_family,
            passed=overall_passed,
            overall_score=score,
            legacy_row_count=len(legacy_rows),
            target_row_count=len(target_rows),
            columns_evaluated=eval_cols,
            metrics=metrics,
            auc_legacy=auc_legacy,
            auc_target=auc_target,
            auc_delta=auc_delta,
            rmse=rmse_val,
            mean_abs_diff=mae_val,
            max_abs_diff=max_abs_val,
            rank_correlation=rank_corr,
            diagnostic_summary=summary,
        )
        cert.certificate_sha256 = _seal_stat_certificate(cert)
        return cert
