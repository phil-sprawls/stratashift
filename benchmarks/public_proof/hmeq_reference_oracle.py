"""Deterministic SAS-semantics reference oracle for the public 5,960-row HMEQ dataset.

Generates golden baseline CSV outputs directly from the official public
`sassoftware/sas-viya-dmml-pipelines/data/hmeq.csv` file when a live SAS
server is not attached. If you run the `.sas` scripts inside SAS Viya or
SAS OnDemand for Academics, pass your SAS-exported CSV/SAS7BDAT baselines
directly via `--baselines-dir` instead.
"""

from __future__ import annotations

import csv
from collections import defaultdict
from pathlib import Path
from typing import Any


def _is_missing(val: Any) -> bool:
    if val is None:
        return True
    s = str(val).strip()
    return s in ("", ".", "NA", "NaN", "nan", "null", "NULL")


def _to_float_or_none(val: Any) -> float | None:
    if _is_missing(val):
        return None
    return float(str(val).strip())


def _ltv_band(cltv: float | None) -> str:
    if cltv is None:
        return "UNKNOWN"
    if cltv < 0.60:
        return "LOW_LTV"
    if cltv < 0.85:
        return "MODERATE_LTV"
    return "HIGH_LTV"


def _dti_band(dti: float | None) -> str:
    if dti is None:
        return "MISSING_DTI"
    if dti < 30.0:
        return "HEALTHY"
    if dti < 43.0:
        return "ELEVATED"
    return "STRESSED"


def generate_hmeq_baselines(raw_hmeq_csv: Path, baselines_dir: Path) -> dict[str, Path]:
    """Compute exact SAS-equivalent baseline CSVs from the real 5,960-row `hmeq.csv`."""
    baselines_dir.mkdir(parents=True, exist_ok=True)

    clean_rows: list[dict[str, Any]] = []
    feature_rows: list[dict[str, Any]] = []

    with raw_hmeq_csv.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for idx, raw in enumerate(reader, start=1):
            # Case-insensitive column lookup matching SAS column naming
            row = {k.strip().upper(): v for k, v in raw.items()}

            bad = int(float(row["BAD"])) if not _is_missing(row.get("BAD")) else 0
            debtinc = _to_float_or_none(row.get("DEBTINC"))
            derog_raw = _to_float_or_none(row.get("DEROG"))
            debtinc_missing_flag = 1 if debtinc is None else 0
            derog_missing_flag = 1 if derog_raw is None else 0

            reason = str(row.get("REASON") or "").strip().upper() or "OTHER"
            job = str(row.get("JOB") or "").strip().upper() or "OTHER"

            loan = round(_to_float_or_none(row.get("LOAN")) or 0.0, 2)
            mortdue = round(_to_float_or_none(row.get("MORTDUE")) or 0.0, 2)
            value = round(_to_float_or_none(row.get("VALUE")) or 0.0, 2)
            yoj = _to_float_or_none(row.get("YOJ")) or 0.0
            derog = derog_raw or 0.0
            delinq = _to_float_or_none(row.get("DELINQ")) or 0.0
            clage = round(_to_float_or_none(row.get("CLAGE")) or 0.0, 2)
            ninq = _to_float_or_none(row.get("NINQ")) or 0.0
            clno = _to_float_or_none(row.get("CLNO")) or 0.0
            debtinc_rounded = round(debtinc, 4) if debtinc is not None else ""

            clean_rows.append(
                {
                    "loan_id": idx,
                    "bad": bad,
                    "loan": loan,
                    "mortdue": mortdue,
                    "value": value,
                    "reason": reason,
                    "job": job,
                    "yoj": yoj,
                    "derog": derog,
                    "delinq": delinq,
                    "clage": clage,
                    "ninq": ninq,
                    "clno": clno,
                    "debtinc": debtinc_rounded,
                    "debtinc_missing_flag": debtinc_missing_flag,
                    "derog_missing_flag": derog_missing_flag,
                }
            )

            cltv = round((loan + mortdue) / value, 4) if value > 0 else None
            ltv_band = _ltv_band(cltv)
            dti_band = _dti_band(debtinc)
            severe_event = 1 if (derog >= 2.0 or delinq >= 2.0) else 0

            feature_rows.append(
                {
                    "loan_id": idx,
                    "bad": bad,
                    "job_category": job,
                    "reason": reason,
                    "loan": loan,
                    "mortdue": mortdue,
                    "value": value,
                    "cltv_ratio": cltv if cltv is not None else "",
                    "ltv_band": ltv_band,
                    "debtinc": debtinc_rounded,
                    "dti_band": dti_band,
                    "severe_credit_event": severe_event,
                    "debtinc_missing_flag": debtinc_missing_flag,
                }
            )

    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in feature_rows:
        grouped[(r["job_category"], r["ltv_band"])].append(r)

    summary_rows: list[dict[str, Any]] = []
    for (job_cat, ltv_b) in sorted(grouped.keys()):
        grp = grouped[(job_cat, ltv_b)]
        cnt = len(grp)
        defaults = sum(int(r["bad"]) for r in grp)
        vol = sum(float(r["loan"]) for r in grp)
        severe = sum(int(r["severe_credit_event"]) for r in grp)
        miss_dti = sum(int(r["debtinc_missing_flag"]) for r in grp)
        summary_rows.append(
            {
                "job_category": job_cat,
                "ltv_band": ltv_b,
                "loan_count": cnt,
                "default_count": defaults,
                "default_rate": round(defaults / cnt, 4),
                "total_loan_volume": round(vol, 2),
                "avg_loan_amount": round(vol / cnt, 2),
                "severe_event_loans": severe,
                "missing_dti_loans": miss_dti,
            }
        )

    outputs: dict[str, Path] = {}
    for name, rows in (
        ("hmeq_clean", clean_rows),
        ("hmeq_features", feature_rows),
        ("hmeq_portfolio_summary", summary_rows),
    ):
        out_path = baselines_dir / f"{name}.csv"
        if rows:
            with out_path.open("w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
                writer.writeheader()
                writer.writerows(rows)
        outputs[name] = out_path

    return outputs
