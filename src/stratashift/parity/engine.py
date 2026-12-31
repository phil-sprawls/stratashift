"""Multi-tier deterministic Data Parity Proof Engine.

Computes auditable, cryptographically hashed ParityCertificates across 3 tiers:
- Tier 1: Schema & Data Type Compatibility
- Tier 2: Volume & Statistical Profile Parity (row counts, nulls, sums, means, min/max)
- Tier 3: Key-Aligned Row & Cell Reconciliation + Canonical Dataset SHA-256 Checksums
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import uuid
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml

from stratashift.config import ParityConfig
from stratashift.models import (
    ColumnProfileDiff,
    ParityCertificate,
    ParityTierResult,
    ParityWaiver,
    RowDiffSample,
)
from stratashift.parity.loaders import (
    TabularDataset,
    is_sas_date_format,
    is_sas_datetime_format,
    is_sas_special_missing_token,
    normalize_cell,
    normalize_sas_date_to_days,
    normalize_sas_datetime_to_seconds,
    try_parse_float,
)


def load_parity_waivers(path: Path | None) -> list[ParityWaiver]:
    """Load versioned `parity_waivers.yaml` governance waivers."""
    if path is None or not path.exists():
        return []
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    items = raw.get("waivers", []) if isinstance(raw, dict) else raw
    return [ParityWaiver.model_validate(item) for item in items]

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2})?")


def _infer_column_type(values: list[Any]) -> str:
    non_null = [v for v in values if v is not None and not is_sas_special_missing_token(v)]
    if not non_null:
        return "null"
    if all(try_parse_float(v) is not None for v in non_null):
        return "numeric"
    if all(isinstance(v, str) and bool(_ISO_DATE_RE.match(v.strip())) for v in non_null):
        return "date"
    return "string"


def _floats_close(a: float, b: float, *, abs_tol: float, rel_tol: float) -> bool:
    return math.isclose(a, b, rel_tol=rel_tol, abs_tol=abs_tol)


def _quantize_fixed_decimal(val: float, decimals: int) -> str:
    """Round `val` to fixed decimal places via Decimal ROUND_HALF_UP (normalizing -0 to 0)."""
    quant = Decimal(1) if decimals <= 0 else Decimal(f"1e-{decimals}")
    try:
        dec = Decimal(str(val)).quantize(quant, rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return f"{round(val, decimals):.{decimals}f}"
    if dec == 0:
        dec = Decimal(0).quantize(quant)
    return format(dec, f".{decimals}f")


def _effective_fixed_decimals(cfg: ParityConfig) -> int | None:
    if cfg.comparison_mode == "tolerance":
        return None
    if cfg.fixed_decimal_places is not None:
        return cfg.fixed_decimal_places
    return 6


def _numbers_match(a: float, b: float, cfg: ParityConfig) -> bool:
    fixed_dp = _effective_fixed_decimals(cfg)
    if fixed_dp is not None:
        return _quantize_fixed_decimal(a, fixed_dp) == _quantize_fixed_decimal(b, fixed_dp)
    return _floats_close(a, b, abs_tol=cfg.float_abs_tol, rel_tol=cfg.float_rel_tol)


def _canonical_cell_str(value: Any, *, numeric_precision: int = 6) -> str:
    if value is None:
        return "<NULL>"
    num = try_parse_float(value)
    if num is not None:
        return _quantize_fixed_decimal(num, numeric_precision)
    return str(value)


def _compute_dataset_checksum(
    columns: list[str],
    rows: list[dict[str, Any]],
) -> str:
    """Compute a deterministic order-independent canonical SHA-256 over dataset rows."""
    sorted_cols = sorted(columns)
    row_hashes: list[str] = []
    for row in rows:
        encoded = "|".join(f"{c}={_canonical_cell_str(row.get(c))}" for c in sorted_cols)
        row_hashes.append(hashlib.sha256(encoded.encode("utf-8")).hexdigest())
    row_hashes.sort()
    master = hashlib.sha256("\n".join(row_hashes).encode("utf-8")).hexdigest()
    return master


class ParityEngine:
    """Compares legacy baseline datasets against migrated target datasets."""

    def __init__(self, config: ParityConfig | None = None) -> None:
        self.config = config or ParityConfig()

    def compare_files(
        self,
        *,
        unit_id: str,
        dataset_name: str,
        legacy_path: Path,
        target_path: Path,
        key_columns: list[str] | None = None,
        waivers: list[ParityWaiver] | None = None,
    ) -> ParityCertificate:
        """Compare two dataset files, using DuckDB when enabled/supported and falling back to Python."""
        from stratashift.parity.duckdb_engine import (
            _DUCKDB_NATIVE_EXTS,
            compare_files_duckdb,
            duckdb_available,
        )
        from stratashift.parity.loaders import load_dataset

        # Keep keyless & fixed_decimals comparisons on DuckDB (fast for millions of rows!);
        # only route to Python when SAS date/datetime metadata normalization is required.
        needs_python_features = bool(
            self.config.sas_date_columns
            or self.config.sas_datetime_columns
        )
        use_duckdb = (
            self.config.engine in ("auto", "duckdb")
            and duckdb_available()
            and legacy_path.suffix.lower() in _DUCKDB_NATIVE_EXTS
            and target_path.suffix.lower() in _DUCKDB_NATIVE_EXTS
            and (self.config.engine == "duckdb" or not needs_python_features)
        )
        if self.config.engine == "duckdb" and not use_duckdb:
            raise RuntimeError(
                "ParityConfig.engine='duckdb' requires `duckdb` installed and CSV/TSV/Parquet/JSONL inputs."
            )
        if use_duckdb:
            return compare_files_duckdb(
                config=self.config,
                unit_id=unit_id,
                dataset_name=dataset_name,
                legacy_path=legacy_path,
                target_path=target_path,
                key_columns=key_columns,
                waivers=waivers,
            )

        legacy_ds = load_dataset(legacy_path, name=dataset_name)
        target_ds = load_dataset(target_path, name=dataset_name)
        return self.compare(
            unit_id=unit_id,
            dataset_name=dataset_name,
            legacy=legacy_ds,
            target=target_ds,
            key_columns=key_columns,
            waivers=waivers,
        )

    def _normalize_dataset(
        self,
        ds: TabularDataset,
        *,
        sas_date_cols: set[str] | None = None,
        sas_datetime_cols: set[str] | None = None,
    ) -> tuple[list[str], list[dict[str, Any]]]:
        cfg = self.config
        if cfg.case_insensitive_columns:
            col_map = {c: c.strip().lower() for c in ds.columns}
        else:
            col_map = {c: c.strip() for c in ds.columns}

        date_set = sas_date_cols or set()
        dt_set = sas_datetime_cols or set()

        norm_cols = [col_map[c] for c in ds.columns]
        norm_rows: list[dict[str, Any]] = []
        for row in ds.rows:
            norm_row: dict[str, Any] = {}
            for orig_col, norm_col in col_map.items():
                val = normalize_cell(
                    row.get(orig_col),
                    trim_trailing_whitespace=cfg.trim_trailing_whitespace,
                    treat_sas_missing_as_null=cfg.treat_sas_missing_as_null,
                    preserve_special_missings=cfg.preserve_special_missings,
                )
                if val is not None:
                    if norm_col in date_set:
                        days = normalize_sas_date_to_days(val)
                        if days is not None:
                            val = days
                    elif norm_col in dt_set:
                        secs = normalize_sas_datetime_to_seconds(val)
                        if secs is not None:
                            val = secs
                norm_row[norm_col] = val
            norm_rows.append(norm_row)
        return norm_cols, norm_rows

    def compare(
        self,
        *,
        unit_id: str,
        dataset_name: str,
        legacy: TabularDataset,
        target: TabularDataset,
        key_columns: list[str] | None = None,
        waivers: list[ParityWaiver] | None = None,
    ) -> ParityCertificate:
        cfg = self.config
        active_waivers = [
            w
            for w in (waivers or [])
            if w.dataset_name.strip().lower() in (dataset_name.strip().lower(), "*")
        ]
        waived_columns = {
            w.column.strip().lower()
            for w in active_waivers
            if w.column and not w.key_values
        }

        def _is_cell_waived(col_name: str, key_dict: dict[str, Any]) -> bool:
            c_low = col_name.strip().lower()
            for w in active_waivers:
                if w.column and w.column.strip().lower() != c_low:
                    continue
                if w.key_values:
                    if all(
                        str(key_dict.get(k.strip().lower(), "")) == str(v)
                        for k, v in w.key_values.items()
                    ):
                        return True
                elif w.column:
                    return True
            return False

        # Collect SAS date/datetime columns from SAS file metadata + explicit ParityConfig lists
        def _norm_key(c: str) -> str:
            return c.strip().lower() if cfg.case_insensitive_columns else c.strip()

        sas_date_cols: set[str] = {_norm_key(c) for c in cfg.sas_date_columns}
        sas_datetime_cols: set[str] = {_norm_key(c) for c in cfg.sas_datetime_columns}
        for ds_obj in (legacy, target):
            for col_name, fmt in (ds_obj.column_formats or {}).items():
                nk = _norm_key(col_name)
                if is_sas_datetime_format(fmt):
                    sas_datetime_cols.add(nk)
                elif is_sas_date_format(fmt):
                    sas_date_cols.add(nk)

        leg_cols, leg_rows = self._normalize_dataset(
            legacy, sas_date_cols=sas_date_cols, sas_datetime_cols=sas_datetime_cols
        )
        tgt_cols, tgt_rows = self._normalize_dataset(
            target, sas_date_cols=sas_date_cols, sas_datetime_cols=sas_datetime_cols
        )

        leg_col_set = set(leg_cols)
        tgt_col_set = set(tgt_cols)
        missing_cols = sorted(leg_col_set - tgt_col_set)
        extra_cols = sorted(tgt_col_set - leg_col_set)
        common_cols = [c for c in leg_cols if c in tgt_col_set]

        # ---------------- Tier 1: Schema & Metadata Parity ----------------
        schema_passed = len(missing_cols) == 0 and len(extra_cols) == 0
        col_diffs: list[ColumnProfileDiff] = []

        for col in common_cols:
            l_vals = [r.get(col) for r in leg_rows]
            t_vals = [r.get(col) for r in tgt_rows]
            l_type = _infer_column_type(l_vals)
            t_type = _infer_column_type(t_vals)
            dtype_ok = (l_type == t_type) or ("null" in (l_type, t_type))

            l_nulls = sum(1 for v in l_vals if v is None)
            t_nulls = sum(1 for v in t_vals if v is None)

            l_sum = t_sum = l_mean = t_mean = None
            l_min = t_min = l_max = t_max = None
            notes: list[str] = []

            if not dtype_ok:
                notes.append(f"Type mismatch: legacy={l_type}, target={t_type}")
            if l_nulls != t_nulls:
                notes.append(f"Null count mismatch: legacy={l_nulls}, target={t_nulls}")

            if l_type == "numeric" and t_type == "numeric":
                l_nums = [x for x in (try_parse_float(v) for v in l_vals) if x is not None]
                t_nums = [x for x in (try_parse_float(v) for v in t_vals) if x is not None]
                if l_nums:
                    l_sum = round(sum(l_nums), 6)
                    l_mean = round(l_sum / len(l_nums), 6)
                    l_min = str(min(l_nums))
                    l_max = str(max(l_nums))
                if t_nums:
                    t_sum = round(sum(t_nums), 6)
                    t_mean = round(t_sum / len(t_nums), 6)
                    t_min = str(min(t_nums))
                    t_max = str(max(t_nums))
                if l_sum is not None and t_sum is not None:
                    fixed_dp = _effective_fixed_decimals(cfg)
                    if fixed_dp is not None:
                        l_qsum = sum(
                            Decimal(_quantize_fixed_decimal(x, fixed_dp)) for x in l_nums
                        )
                        t_qsum = sum(
                            Decimal(_quantize_fixed_decimal(x, fixed_dp)) for x in t_nums
                        )
                        if l_qsum != t_qsum:
                            notes.append(f"Sum drift (fixed {fixed_dp}dp): legacy={l_qsum}, target={t_qsum}")
                    elif not _floats_close(
                        l_sum, t_sum, abs_tol=cfg.float_abs_tol * max(1, len(l_nums)), rel_tol=cfg.float_rel_tol
                    ):
                        notes.append(f"Sum drift: legacy={l_sum}, target={t_sum}")
            else:
                l_strs = sorted(str(v) for v in l_vals if v is not None)
                t_strs = sorted(str(v) for v in t_vals if v is not None)
                if l_strs:
                    l_min, l_max = l_strs[0], l_strs[-1]
                if t_strs:
                    t_min, t_max = t_strs[0], t_strs[-1]

            col_waived = col.lower() in waived_columns
            col_diffs.append(
                ColumnProfileDiff(
                    column=col,
                    legacy_dtype=l_type,
                    target_dtype=t_type,
                    dtype_compatible=dtype_ok,
                    legacy_nulls=l_nulls,
                    target_nulls=t_nulls,
                    legacy_sum=l_sum,
                    target_sum=t_sum,
                    legacy_mean=l_mean,
                    target_mean=t_mean,
                    legacy_min=l_min,
                    target_min=t_min,
                    legacy_max=l_max,
                    target_max=t_max,
                    passed=(len(notes) == 0) or col_waived,
                    note=(
                        f"WAIVED ({'; '.join(notes)})"
                        if col_waived and notes
                        else "; ".join(notes)
                    ),
                )
            )

        tier1_passed = schema_passed and all(cd.dtype_compatible for cd in col_diffs)
        tier1 = ParityTierResult(
            tier_name="Tier 1: Schema & Types",
            passed=tier1_passed,
            summary=(
                f"All {len(common_cols)} columns & types match."
                if tier1_passed
                else f"Missing cols={missing_cols}, extra cols={extra_cols}, incompatible types="
                f"{[c.column for c in col_diffs if not c.dtype_compatible]}"
            ),
            details={"missing_columns": missing_cols, "extra_columns": extra_cols},
        )

        # ---------------- Tier 2: Volume & Statistical Profile Parity ----------------
        row_count_match = len(leg_rows) == len(tgt_rows)
        profile_passed = row_count_match and all(cd.passed for cd in col_diffs)
        tier2 = ParityTierResult(
            tier_name="Tier 2: Volume & Statistical Aggregates",
            passed=profile_passed,
            summary=(
                f"Exact row count ({len(leg_rows)}) and column profiles match."
                if profile_passed
                else f"Row count legacy={len(leg_rows)} vs target={len(tgt_rows)}; "
                f"failing column profiles={[c.column for c in col_diffs if not c.passed]}"
            ),
            details={"legacy_rows": len(leg_rows), "target_rows": len(tgt_rows)},
        )

        # ---------------- Tier 3: Key-Aligned OR Whole-Row Multiset Reconciliation ----------------
        resolved_keys: list[str] = []
        if key_columns:
            resolved_keys = [
                k.strip().lower() if cfg.case_insensitive_columns else k.strip()
                for k in key_columns
                if (k.strip().lower() if cfg.case_insensitive_columns else k.strip()) in common_cols
            ]

        fixed_dp = _effective_fixed_decimals(cfg)
        canon_precision = fixed_dp if fixed_dp is not None else 6

        missing_in_target = 0
        extra_in_target = 0
        matched_rows = 0
        mismatched_cells = 0
        waived_cells = 0
        total_cells_compared = 0
        diff_samples: list[RowDiffSample] = []
        col_mismatch_counts: dict[str, int] = {}

        def _compare_row_pair(
            l_row: dict[str, Any],
            t_row: dict[str, Any],
            key_dict: dict[str, Any],
        ) -> bool:
            nonlocal mismatched_cells, waived_cells, total_cells_compared
            row_has_diff = False
            for col in common_cols:
                total_cells_compared += 1
                lv = l_row.get(col)
                tv = t_row.get(col)

                if lv is None and tv is None:
                    continue
                if (lv is None) != (tv is None):
                    if _is_cell_waived(col, key_dict):
                        waived_cells += 1
                        continue
                    mismatched_cells += 1
                    col_mismatch_counts[col] = col_mismatch_counts.get(col, 0) + 1
                    row_has_diff = True
                    if len(diff_samples) < cfg.max_diff_samples:
                        diff_samples.append(
                            RowDiffSample(
                                key_values=key_dict,
                                diff_kind="value_mismatch",
                                column=col,
                                legacy_value=lv,
                                target_value=tv,
                            )
                        )
                    continue

                l_num = try_parse_float(lv)
                t_num = try_parse_float(tv)
                if l_num is not None and t_num is not None:
                    if not _numbers_match(l_num, t_num, cfg):
                        if _is_cell_waived(col, key_dict):
                            waived_cells += 1
                            continue
                        mismatched_cells += 1
                        col_mismatch_counts[col] = col_mismatch_counts.get(col, 0) + 1
                        row_has_diff = True
                        if len(diff_samples) < cfg.max_diff_samples:
                            diff_samples.append(
                                RowDiffSample(
                                    key_values=key_dict,
                                    diff_kind="value_mismatch",
                                    column=col,
                                    legacy_value=l_num,
                                    target_value=t_num,
                                    delta=round(t_num - l_num, 6),
                                )
                            )
                elif str(lv) != str(tv):
                    if _is_cell_waived(col, key_dict):
                        waived_cells += 1
                        continue
                    mismatched_cells += 1
                    col_mismatch_counts[col] = col_mismatch_counts.get(col, 0) + 1
                    row_has_diff = True
                    if len(diff_samples) < cfg.max_diff_samples:
                        diff_samples.append(
                            RowDiffSample(
                                key_values=key_dict,
                                diff_kind="value_mismatch",
                                column=col,
                                legacy_value=lv,
                                target_value=tv,
                            )
                        )
            return row_has_diff

        if not resolved_keys:
            # Keyless whole-row multiset comparison (never arbitrarily key on column 0!)
            def _whole_row_sig(row: dict[str, Any]) -> tuple[str, ...]:
                return tuple(
                    _canonical_cell_str(row.get(c), numeric_precision=canon_precision)
                    for c in common_cols
                )

            leg_buckets: dict[tuple[str, ...], list[dict[str, Any]]] = {}
            for r in leg_rows:
                leg_buckets.setdefault(_whole_row_sig(r), []).append(r)

            tgt_buckets: dict[tuple[str, ...], list[dict[str, Any]]] = {}
            for r in tgt_rows:
                tgt_buckets.setdefault(_whole_row_sig(r), []).append(r)

            rem_leg: list[dict[str, Any]] = []
            rem_tgt: list[dict[str, Any]] = []

            for sig in sorted(set(leg_buckets.keys()) | set(tgt_buckets.keys())):
                lb = leg_buckets.get(sig, [])
                tb = tgt_buckets.get(sig, [])
                exact_pairs = min(len(lb), len(tb))
                for p_idx in range(exact_pairs):
                    # Verify exact numeric match (e.g. tolerance mode when sig precision differs)
                    if not _compare_row_pair(lb[p_idx], tb[p_idx], {"row_match": "whole_row"}):
                        matched_rows += 1
                if len(lb) > exact_pairs:
                    rem_leg.extend(lb[exact_pairs:])
                if len(tb) > exact_pairs:
                    rem_tgt.extend(tb[exact_pairs:])

            # Pair remaining unmatched rows deterministically so differing column names are surfaced cleanly
            rem_leg.sort(key=_whole_row_sig)
            rem_tgt.sort(key=_whole_row_sig)
            rem_paired = min(len(rem_leg), len(rem_tgt))
            for idx in range(rem_paired):
                row_diff = _compare_row_pair(rem_leg[idx], rem_tgt[idx], {"row_index": idx})
                if not row_diff:
                    matched_rows += 1
            if len(rem_leg) > rem_paired:
                missing_in_target += len(rem_leg) - rem_paired
                for r in rem_leg[rem_paired:]:
                    if len(diff_samples) >= cfg.max_diff_samples:
                        break
                    diff_samples.append(
                        RowDiffSample(
                            key_values={"row_match": "whole_row"},
                            diff_kind="missing_in_target",
                            legacy_value=r,
                            target_value=None,
                        )
                    )
            if len(rem_tgt) > rem_paired:
                extra_in_target += len(rem_tgt) - rem_paired
                for r in rem_tgt[rem_paired:]:
                    if len(diff_samples) >= cfg.max_diff_samples:
                        break
                    diff_samples.append(
                        RowDiffSample(
                            key_values={"row_match": "whole_row"},
                            diff_kind="extra_in_target",
                            legacy_value=None,
                            target_value=r,
                        )
                    )
        else:
            def _row_key(row: dict[str, Any]) -> tuple[Any, ...]:
                return tuple(
                    _canonical_cell_str(row.get(k), numeric_precision=canon_precision)
                    for k in resolved_keys
                )

            leg_index: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
            for row in leg_rows:
                leg_index.setdefault(_row_key(row), []).append(row)

            tgt_index: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
            for row in tgt_rows:
                tgt_index.setdefault(_row_key(row), []).append(row)

            all_keys = sorted(set(leg_index.keys()) | set(tgt_index.keys()))
            for key_tuple in all_keys:
                l_bucket = leg_index.get(key_tuple, [])
                t_bucket = tgt_index.get(key_tuple, [])
                key_dict = {k: v for k, v in zip(resolved_keys, key_tuple, strict=False)}

                paired = min(len(l_bucket), len(t_bucket))
                if len(l_bucket) > len(t_bucket):
                    missing_in_target += len(l_bucket) - len(t_bucket)
                    if len(diff_samples) < cfg.max_diff_samples:
                        diff_samples.append(
                            RowDiffSample(
                                key_values=key_dict,
                                diff_kind="missing_in_target",
                                legacy_value=l_bucket[paired],
                                target_value=None,
                            )
                        )
                elif len(t_bucket) > len(l_bucket):
                    extra_in_target += len(t_bucket) - len(l_bucket)
                    if len(diff_samples) < cfg.max_diff_samples:
                        diff_samples.append(
                            RowDiffSample(
                                key_values=key_dict,
                                diff_kind="extra_in_target",
                                legacy_value=None,
                                target_value=t_bucket[paired],
                            )
                        )

                for pair_idx in range(paired):
                    row_has_diff = _compare_row_pair(l_bucket[pair_idx], t_bucket[pair_idx], key_dict)
                    if not row_has_diff:
                        matched_rows += 1

        # Propagate Tier-3 per-column cell mismatches back onto ColumnProfileDiff so repair feedback
        # NEVER reports `failing_columns=[]` when cell values differ!
        for cd in col_diffs:
            mm_cnt = col_mismatch_counts.get(cd.column, 0)
            if mm_cnt > 0:
                cd.mismatched_cells = mm_cnt
                cd.passed = False
                cell_note = f"{mm_cnt} cell value mismatch(es)"
                cd.note = f"{cd.note}; {cell_note}" if cd.note else cell_note

        max_rows = max(len(leg_rows), len(tgt_rows), 1)
        row_match_ratio = 1.0 if (len(leg_rows) == 0 and len(tgt_rows) == 0) else (matched_rows / max_rows)
        cell_match_ratio = (
            (total_cells_compared - mismatched_cells) / total_cells_compared
            if total_cells_compared > 0
            else (1.0 if len(leg_rows) == len(tgt_rows) == 0 else 0.0)
        )
        overall_score = round(
            min(row_match_ratio, cell_match_ratio) if schema_passed else 0.0,
            6,
        )

        tier3_passed = (
            missing_in_target == 0
            and extra_in_target == 0
            and mismatched_cells == 0
            and overall_score >= cfg.required_pass_rate
        )
        tier3 = ParityTierResult(
            tier_name="Tier 3: Row & Cell Reconciliation",
            passed=tier3_passed,
            summary=(
                f"100% row & cell parity across {matched_rows} rows ({total_cells_compared} cells)."
                if tier3_passed
                else f"matched_rows={matched_rows}/{max_rows}, missing={missing_in_target}, "
                f"extra={extra_in_target}, mismatched_cells={mismatched_cells}"
            ),
            details={
                "key_columns": resolved_keys,
                "matched_rows": matched_rows,
                "mismatched_cells": mismatched_cells,
            },
        )

        passed = tier1.passed and tier2.passed and tier3.passed
        leg_sha = _compute_dataset_checksum(leg_cols, leg_rows)
        tgt_sha = _compute_dataset_checksum(tgt_cols, tgt_rows)

        if passed:
            waiver_note = f", {waived_cells} waived via {len(active_waivers)} signed waiver(s)" if waived_cells else ""
            diag = (
                f"PARITY PROVEN: {len(leg_rows)} rows, {len(common_cols)} columns, "
                f"{total_cells_compared} cells verified within tolerance{waiver_note} (SHA256={tgt_sha[:12]})."
            )
        else:
            parts = [t.summary for t in (tier1, tier2, tier3) if not t.passed]
            diag = " | ".join(parts)

        cert_id = f"cert_{unit_id}_{dataset_name}_{uuid.uuid4().hex[:8]}"
        seal_payload = {
            "certificate_id": cert_id,
            "unit_id": unit_id,
            "dataset_name": dataset_name,
            "passed": passed,
            "overall_score": overall_score,
            "legacy_checksum_sha256": leg_sha,
            "target_checksum_sha256": tgt_sha,
            "applied_waiver_ids": [w.waiver_id for w in active_waivers],
        }
        cert_sha = hashlib.sha256(
            json.dumps(seal_payload, sort_keys=True).encode("utf-8")
        ).hexdigest()

        return ParityCertificate(
            certificate_id=cert_id,
            unit_id=unit_id,
            dataset_name=dataset_name,
            passed=passed,
            overall_score=overall_score,
            legacy_row_count=len(leg_rows),
            target_row_count=len(tgt_rows),
            matched_rows=matched_rows,
            missing_in_target_count=missing_in_target,
            extra_in_target_count=extra_in_target,
            mismatched_cell_count=mismatched_cells,
            total_cells_compared=total_cells_compared,
            key_columns=resolved_keys,
            tiers=[tier1, tier2, tier3],
            column_diffs=col_diffs,
            diff_samples=diff_samples,
            applied_waivers=active_waivers,
            waived_cell_count=waived_cells,
            legacy_checksum_sha256=leg_sha,
            target_checksum_sha256=tgt_sha,
            certificate_sha256=cert_sha,
            diagnostic_summary=diag,
        )
