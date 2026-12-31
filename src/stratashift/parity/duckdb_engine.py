"""DuckDB-accelerated local 3-tier Data Parity Engine.

Executes schema profiling, aggregate statistics, key-aligned FULL OUTER JOIN
reconciliation, and canonical dataset checksums directly inside DuckDB's
vectorized C++ engine so multi-million-row CSV/Parquet baselines verify in
seconds without materializing Python lists of dicts.
"""

from __future__ import annotations

import hashlib
import json
import math
import uuid
from pathlib import Path
from typing import Any

from stratashift.config import ParityConfig
from stratashift.models import (
    ColumnProfileDiff,
    ParityCertificate,
    ParityTierResult,
    ParityWaiver,
    RowDiffSample,
)

_DUCKDB_NATIVE_EXTS = frozenset({".csv", ".tsv", ".parquet", ".jsonl", ".ndjson"})


def duckdb_available() -> bool:
    """Return True if the optional `duckdb` package is importable."""
    try:
        import duckdb  # noqa: F401

        return True
    except ImportError:
        return False


def _q(ident: str) -> str:
    """Quote a DuckDB SQL identifier safely."""
    return '"' + ident.replace('"', '""') + '"'


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _floats_close(a: float, b: float, *, abs_tol: float, rel_tol: float) -> bool:
    return math.isclose(a, b, rel_tol=rel_tol, abs_tol=abs_tol)


def _norm_cell_sql(col_ident: str, cfg: ParityConfig) -> str:
    """SQL expression normalizing SAS missing tokens and trailing whitespace (right-trim only).

    Preserves literal 'None'/'null'/'nan' strings and keeps SAS special missing tokens
    (._, .A-.Z) distinct from plain '.' (NULL) when `preserve_special_missings=True`.
    """
    base = f"CAST({col_ident} AS VARCHAR)"
    if cfg.trim_trailing_whitespace:
        base = f"RTRIM({base})"
    if not cfg.treat_sas_missing_as_null:
        return base
    if cfg.preserve_special_missings:
        return (
            f"CASE WHEN {base} IS NULL OR RTRIM({base}) = '' OR RTRIM({base}) = '.' THEN NULL "
            f"WHEN regexp_matches(RTRIM({base}), '^\\.(?:_|[A-Za-z])$') "
            f"THEN CONCAT('<SAS_MISSING:', UPPER(RTRIM({base})), '>') "
            f"ELSE {base} END"
        )
    return (
        f"CASE WHEN {base} IS NULL "
        f"OR RTRIM({base}) = '' "
        f"OR regexp_matches(RTRIM({base}), '^\\.(?:_|[A-Za-z])?$') "
        f"THEN NULL ELSE {base} END"
    )


def _load_table_into_duckdb(con: Any, view_name: str, path: Path) -> list[str]:
    """Create a raw DuckDB view reading CSV/TSV/Parquet/JSONL as strings for exact SAS normalization."""
    ext = path.suffix.lower()
    path_sql = _sql_str(str(path.resolve()))
    if ext == ".csv":
        con.execute(
            f"CREATE OR REPLACE VIEW {view_name} AS "
            f"SELECT * FROM read_csv_auto({path_sql}, all_varchar=true, header=true)"
        )
    elif ext == ".tsv":
        con.execute(
            f"CREATE OR REPLACE VIEW {view_name} AS "
            f"SELECT * FROM read_csv_auto({path_sql}, delim='\\t', all_varchar=true, header=true)"
        )
    elif ext == ".parquet":
        con.execute(
            f"CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM read_parquet({path_sql})"
        )
    elif ext in (".jsonl", ".ndjson"):
        con.execute(
            f"CREATE OR REPLACE VIEW {view_name} AS SELECT * FROM read_json_auto({path_sql})"
        )
    else:
        raise ValueError(f"Unsupported DuckDB native file extension: {ext}")

    desc = con.execute(f"DESCRIBE {view_name}").fetchall()
    return [str(row[0]) for row in desc]


def _create_normalized_view(
    con: Any,
    raw_view: str,
    norm_view: str,
    raw_cols: list[str],
    cfg: ParityConfig,
) -> list[str]:
    norm_cols = [c.strip().lower() if cfg.case_insensitive_columns else c.strip() for c in raw_cols]
    exprs = [
        f"{_norm_cell_sql(_q(raw_c), cfg)} AS {_q(norm_c)}"
        for raw_c, norm_c in zip(raw_cols, norm_cols, strict=True)
    ]
    select_list = ", ".join(exprs) if exprs else "1 AS __empty"
    con.execute(f"CREATE OR REPLACE VIEW {norm_view} AS SELECT {select_list} FROM {raw_view}")
    return norm_cols


def _infer_column_types_and_profiles(
    con: Any,
    view_name: str,
    cols: list[str],
) -> dict[str, dict[str, Any]]:
    """Compute row count, inferred semantic type, nulls, numeric stats, and min/max in DuckDB."""
    profiles: dict[str, dict[str, Any]] = {}
    if not cols:
        return profiles

    for col in cols:
        qc = _q(col)
        row = con.execute(
            f"""
            SELECT
                COUNT(*) AS total_rows,
                COUNT(*) FILTER (WHERE {qc} IS NULL) AS null_cnt,
                COUNT(*) FILTER (WHERE {qc} IS NOT NULL AND NOT starts_with({qc}, '<SAS_MISSING:')) AS non_null_cnt,
                COUNT(*) FILTER (
                    WHERE {qc} IS NOT NULL
                    AND NOT starts_with({qc}, '<SAS_MISSING:')
                    AND TRY_CAST({qc} AS DOUBLE) IS NOT NULL
                    AND isfinite(TRY_CAST({qc} AS DOUBLE))
                    AND NOT regexp_matches(RTRIM({qc}), '^[+-]?0[0-9]+$')
                    AND NOT regexp_matches(RTRIM({qc}), '^[+-]?[0-9]{{16,}}$')
                ) AS num_cnt,
                COUNT(*) FILTER (
                    WHERE {qc} IS NOT NULL
                    AND NOT starts_with({qc}, '<SAS_MISSING:')
                    AND regexp_matches(RTRIM({qc}), '^\\d{{4}}-\\d{{2}}-\\d{{2}}(?:[T ]\\d{{2}}:\\d{{2}}:\\d{{2}})?')
                ) AS date_cnt,
                ROUND(SUM(TRY_CAST({qc} AS DOUBLE)), 6) AS num_sum,
                ROUND(AVG(TRY_CAST({qc} AS DOUBLE)), 6) AS num_avg,
                MIN(TRY_CAST({qc} AS DOUBLE)) AS num_min,
                MAX(TRY_CAST({qc} AS DOUBLE)) AS num_max,
                MIN({qc}) AS str_min,
                MAX({qc}) AS str_max
            FROM {view_name}
            """
        ).fetchone()
        _, null_cnt, non_null_cnt, num_cnt, date_cnt, num_sum, num_avg, num_min, num_max, str_min, str_max = row
        if non_null_cnt == 0:
            inferred = "null"
        elif num_cnt == non_null_cnt:
            inferred = "numeric"
        elif date_cnt == non_null_cnt:
            inferred = "date"
        else:
            inferred = "string"

        profiles[col] = {
            "dtype": inferred,
            "nulls": int(null_cnt),
            "non_nulls": int(non_null_cnt),
            "sum": float(num_sum) if (inferred == "numeric" and num_sum is not None) else None,
            "mean": float(num_avg) if (inferred == "numeric" and num_avg is not None) else None,
            "min": str(num_min) if (inferred == "numeric" and num_min is not None) else (str(str_min) if str_min is not None else None),
            "max": str(num_max) if (inferred == "numeric" and num_max is not None) else (str(str_max) if str_max is not None else None),
        }
    return profiles


def _decimal_round_sql(qc: str, precision: int) -> str:
    """Exact Decimal HALF_UP rounding in DuckDB matching Python's Decimal(ROUND_HALF_UP)."""
    zero_str = "0" if precision <= 0 else ("0." + "0" * precision)
    # DuckDB DECIMAL ROUND() uses exact decimal half-away-from-zero (identical to Python Decimal ROUND_HALF_UP).
    # Fall back to DOUBLE for values outside DECIMAL(38,12) range (e.g. scientific notation 1e30).
    dec_scale = max(precision, 12)
    return (
        f"CASE WHEN {qc} IS NULL THEN '<NULL>' "
        f"WHEN starts_with({qc}, '<SAS_MISSING:') THEN {qc} "
        f"WHEN TRY_CAST({qc} AS DECIMAL(38, {dec_scale})) IS NOT NULL THEN "
        f"  CASE WHEN ROUND(TRY_CAST({qc} AS DECIMAL(38, {dec_scale})), {precision}) = 0 THEN '{zero_str}' "
        f"  ELSE CAST(CAST(ROUND(TRY_CAST({qc} AS DECIMAL(38, {dec_scale})), {precision}) AS DECIMAL(38, {precision})) AS VARCHAR) END "
        f"WHEN TRY_CAST({qc} AS DOUBLE) IS NOT NULL THEN "
        f"  CASE WHEN ABS(ROUND(TRY_CAST({qc} AS DOUBLE), {precision})) = 0 THEN '{zero_str}' "
        f"  ELSE printf('%.{precision}f', ROUND(TRY_CAST({qc} AS DOUBLE), {precision})) END "
        f"ELSE {qc} END"
    )


def _canonical_col_sql(col: str, col_type: str, *, precision: int = 6) -> str:
    qc = _q(col)
    if col_type == "numeric":
        return _decimal_round_sql(qc, precision)
    return f"COALESCE({qc}, '<NULL>')"


def _compute_duckdb_checksum(con: Any, view_name: str, cols: list[str], profiles: dict[str, dict[str, Any]]) -> str:
    """Compute a deterministic order-independent SHA-256 dataset checksum inside DuckDB."""
    sorted_cols = sorted(cols)
    if not sorted_cols:
        return hashlib.sha256(b"").hexdigest()

    parts = [
        f"CONCAT({_sql_str(c + '=')}, {_canonical_col_sql(c, profiles[c]['dtype'])})"
        for c in sorted_cols
    ]
    concat_expr = " || '|' || ".join(parts)
    rows = con.execute(
        f"SELECT sha256({concat_expr}) AS h FROM {view_name} ORDER BY h"
    ).fetchall()
    joined = "\n".join(str(r[0]) for r in rows)
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()


def compare_files_duckdb(
    *,
    config: ParityConfig,
    unit_id: str,
    dataset_name: str,
    legacy_path: Path,
    target_path: Path,
    key_columns: list[str] | None = None,
    waivers: list[ParityWaiver] | None = None,
) -> ParityCertificate:
    """Compare two DuckDB-readable files across all 3 StrataShift Parity Tiers."""
    import duckdb

    if legacy_path.suffix.lower() not in _DUCKDB_NATIVE_EXTS or target_path.suffix.lower() not in _DUCKDB_NATIVE_EXTS:
        raise ValueError("DuckDB direct file mode supports CSV, TSV, Parquet, and JSONL files.")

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
    row_waivers = [w for w in active_waivers if w.key_values]

    def _is_cell_waived(col_name: str, key_dict: dict[str, Any]) -> bool:
        c_low = col_name.strip().lower()
        for w in active_waivers:
            if w.column and w.column.strip().lower() != c_low:
                continue
            if w.key_values:
                if all(str(key_dict.get(k.strip().lower(), "")) == str(v) for k, v in w.key_values.items()):
                    return True
            elif w.column:
                return True
        return False

    con = duckdb.connect(database=":memory:")
    try:
        raw_leg_cols = _load_table_into_duckdb(con, "leg_raw", legacy_path)
        raw_tgt_cols = _load_table_into_duckdb(con, "tgt_raw", target_path)
        leg_cols = _create_normalized_view(con, "leg_raw", "leg_norm", raw_leg_cols, config)
        tgt_cols = _create_normalized_view(con, "tgt_raw", "tgt_norm", raw_tgt_cols, config)

        leg_cnt_row = con.execute("SELECT COUNT(*) FROM leg_norm").fetchone()
        tgt_cnt_row = con.execute("SELECT COUNT(*) FROM tgt_norm").fetchone()
        leg_row_count = int(leg_cnt_row[0]) if leg_cnt_row else 0
        tgt_row_count = int(tgt_cnt_row[0]) if tgt_cnt_row else 0

        leg_col_set = set(leg_cols)
        tgt_col_set = set(tgt_cols)
        missing_cols = sorted(leg_col_set - tgt_col_set)
        extra_cols = sorted(tgt_col_set - leg_col_set)
        common_cols = [c for c in leg_cols if c in tgt_col_set]

        leg_profiles = _infer_column_types_and_profiles(con, "leg_norm", leg_cols)
        tgt_profiles = _infer_column_types_and_profiles(con, "tgt_norm", tgt_cols)

        # ---------------- Tier 1 & Tier 2 ----------------
        schema_passed = len(missing_cols) == 0 and len(extra_cols) == 0
        col_diffs: list[ColumnProfileDiff] = []

        for col in common_cols:
            lp = leg_profiles[col]
            tp = tgt_profiles[col]
            l_type = lp["dtype"]
            t_type = tp["dtype"]
            dtype_ok = (l_type == t_type) or ("null" in (l_type, t_type))
            notes: list[str] = []

            if not dtype_ok:
                notes.append(f"Type mismatch: legacy={l_type}, target={t_type}")
            if lp["nulls"] != tp["nulls"]:
                notes.append(f"Null count mismatch: legacy={lp['nulls']}, target={tp['nulls']}")
            if l_type == "numeric" and t_type == "numeric" and lp["sum"] is not None and tp["sum"] is not None:
                fixed_dp_t2 = (
                    None
                    if config.comparison_mode == "tolerance"
                    else (config.fixed_decimal_places if config.fixed_decimal_places is not None else 6)
                )
                if fixed_dp_t2 is not None:
                    qc = _q(col)
                    dec_sc = max(fixed_dp_t2, 12)
                    l_qrow = con.execute(
                        f"SELECT SUM(CAST(ROUND(TRY_CAST({qc} AS DECIMAL(38, {dec_sc})), {fixed_dp_t2}) AS DECIMAL(38, {fixed_dp_t2}))) FROM leg_norm WHERE {qc} IS NOT NULL AND NOT starts_with({qc}, '<SAS_MISSING:')"
                    ).fetchone()
                    t_qrow = con.execute(
                        f"SELECT SUM(CAST(ROUND(TRY_CAST({qc} AS DECIMAL(38, {dec_sc})), {fixed_dp_t2}) AS DECIMAL(38, {fixed_dp_t2}))) FROM tgt_norm WHERE {qc} IS NOT NULL AND NOT starts_with({qc}, '<SAS_MISSING:')"
                    ).fetchone()
                    l_qsum = l_qrow[0] if l_qrow else None
                    t_qsum = t_qrow[0] if t_qrow else None
                    if l_qsum != t_qsum:
                        notes.append(f"Sum drift (fixed {fixed_dp_t2}dp): legacy={l_qsum}, target={t_qsum}")
                elif not _floats_close(
                    lp["sum"],
                    tp["sum"],
                    abs_tol=config.float_abs_tol * max(1, lp["non_nulls"]),
                    rel_tol=config.float_rel_tol,
                ):
                    notes.append(f"Sum drift: legacy={lp['sum']}, target={tp['sum']}")

            col_waived = col.lower() in waived_columns
            col_diffs.append(
                ColumnProfileDiff(
                    column=col,
                    legacy_dtype=l_type,
                    target_dtype=t_type,
                    dtype_compatible=dtype_ok,
                    legacy_nulls=lp["nulls"],
                    target_nulls=tp["nulls"],
                    legacy_sum=lp["sum"],
                    target_sum=tp["sum"],
                    legacy_mean=lp["mean"],
                    target_mean=tp["mean"],
                    legacy_min=lp["min"],
                    target_min=tp["min"],
                    legacy_max=lp["max"],
                    target_max=tp["max"],
                    passed=(len(notes) == 0) or col_waived,
                    note=f"WAIVED ({'; '.join(notes)})" if col_waived and notes else "; ".join(notes),
                )
            )

        tier1_passed = schema_passed and all(cd.dtype_compatible for cd in col_diffs)
        tier1 = ParityTierResult(
            tier_name="Tier 1: Schema & Types",
            passed=tier1_passed,
            summary=(
                f"All {len(common_cols)} columns & types match (engine=duckdb)."
                if tier1_passed
                else f"Missing cols={missing_cols}, extra cols={extra_cols}, incompatible types="
                f"{[c.column for c in col_diffs if not c.dtype_compatible]}"
            ),
            details={"missing_columns": missing_cols, "extra_columns": extra_cols, "engine": "duckdb"},
        )

        row_count_match = leg_row_count == tgt_row_count
        profile_passed = row_count_match and all(cd.passed for cd in col_diffs)
        tier2 = ParityTierResult(
            tier_name="Tier 2: Volume & Statistical Aggregates",
            passed=profile_passed,
            summary=(
                f"Exact row count ({leg_row_count}) and column profiles match (engine=duckdb)."
                if profile_passed
                else f"Row count legacy={leg_row_count} vs target={tgt_row_count}; "
                f"failing column profiles={[c.column for c in col_diffs if not c.passed]}"
            ),
            details={"legacy_rows": leg_row_count, "target_rows": tgt_row_count, "engine": "duckdb"},
        )

        # ---------------- Tier 3: Vectorized Key-Aligned OR Whole-Row Reconciliation ----------------
        resolved_keys: list[str] = []
        if key_columns:
            resolved_keys = [
                k.strip().lower() if config.case_insensitive_columns else k.strip()
                for k in key_columns
                if (k.strip().lower() if config.case_insensitive_columns else k.strip()) in common_cols
            ]

        fixed_dp = (
            None
            if config.comparison_mode == "tolerance"
            else (config.fixed_decimal_places if config.fixed_decimal_places is not None else 6)
        )
        key_precision = fixed_dp if fixed_dp is not None else 6
        # When no key_columns are supplied, use ALL common columns for whole-row multiset matching (never col 0!)
        partition_cols = resolved_keys if resolved_keys else list(common_cols)

        col_mismatch_counts: dict[str, int] = {}
        if not common_cols:
            missing_in_target = leg_row_count
            extra_in_target = tgt_row_count
            matched_rows = 0
            mismatched_cells = 0
            waived_cells = 0
            total_cells_compared = 0
            diff_samples: list[RowDiffSample] = []
        else:
            key_exprs = [
                _canonical_col_sql(k, leg_profiles[k]["dtype"], precision=key_precision)
                for k in partition_cols
            ]
            part_by = ", ".join(key_exprs)
            order_by = ", ".join(_q(c) for c in sorted(common_cols))

            leg_key_aliases = ", ".join(
                f"{_canonical_col_sql(k, leg_profiles[k]['dtype'], precision=key_precision)} AS {_q('__k_' + k)}"
                for k in partition_cols
            )
            tgt_key_aliases = ", ".join(
                f"{_canonical_col_sql(k, tgt_profiles[k]['dtype'], precision=key_precision)} AS {_q('__k_' + k)}"
                for k in partition_cols
            )

            con.execute(
                f"CREATE OR REPLACE TEMP VIEW leg_idx AS "
                f"SELECT *, {leg_key_aliases}, "
                f"ROW_NUMBER() OVER (PARTITION BY {part_by} ORDER BY {order_by}) AS __dup_rn "
                f"FROM leg_norm"
            )
            con.execute(
                f"CREATE OR REPLACE TEMP VIEW tgt_idx AS "
                f"SELECT *, {tgt_key_aliases}, "
                f"ROW_NUMBER() OVER (PARTITION BY {part_by} ORDER BY {order_by}) AS __dup_rn "
                f"FROM tgt_norm"
            )

            join_cond = " AND ".join(
                [f"l.{_q('__k_' + k)} = t.{_q('__k_' + k)}" for k in partition_cols]
                + ["l.__dup_rn = t.__dup_rn"]
            )

            # Build per-column mismatch boolean predicates
            col_diff_exprs: dict[str, str] = {}
            for col in common_cols:
                qc = _q(col)
                is_num = leg_profiles[col]["dtype"] == "numeric" and tgt_profiles[col]["dtype"] == "numeric"
                if is_num and fixed_dp is not None:
                    l_canon = _decimal_round_sql(f"l.{qc}", fixed_dp)
                    t_canon = _decimal_round_sql(f"t.{qc}", fixed_dp)
                    diff_pred = f"({l_canon} != {t_canon})"
                elif is_num:
                    diff_pred = (
                        f"((l.{qc} IS NULL) != (t.{qc} IS NULL) OR "
                        f"starts_with(COALESCE(l.{qc}, ''), '<SAS_MISSING:') != starts_with(COALESCE(t.{qc}, ''), '<SAS_MISSING:') OR "
                        f"(starts_with(COALESCE(l.{qc}, ''), '<SAS_MISSING:') AND l.{qc} != t.{qc}) OR ("
                        f"l.{qc} IS NOT NULL AND t.{qc} IS NOT NULL AND "
                        f"NOT starts_with(l.{qc}, '<SAS_MISSING:') AND NOT starts_with(t.{qc}, '<SAS_MISSING:') AND "
                        f"ABS(TRY_CAST(l.{qc} AS DOUBLE) - TRY_CAST(t.{qc} AS DOUBLE)) > "
                        f"GREATEST({config.float_abs_tol}, {config.float_rel_tol} * GREATEST(ABS(TRY_CAST(l.{qc} AS DOUBLE)), ABS(TRY_CAST(t.{qc} AS DOUBLE))))"
                        f"))"
                    )
                else:
                    diff_pred = f"(l.{qc} IS DISTINCT FROM t.{qc})"
                col_diff_exprs[col] = diff_pred

            # Count missing/extra/paired rows
            row_stats = con.execute(
                f"""
                SELECT
                    COUNT(*) FILTER (WHERE t.__dup_rn IS NULL) AS missing_in_target,
                    COUNT(*) FILTER (WHERE l.__dup_rn IS NULL) AS extra_in_target,
                    COUNT(*) FILTER (WHERE l.__dup_rn IS NOT NULL AND t.__dup_rn IS NOT NULL) AS paired_rows
                FROM leg_idx l
                FULL OUTER JOIN tgt_idx t ON {join_cond}
                """
            ).fetchone()
            assert row_stats is not None
            missing_in_target = int(row_stats[0])
            extra_in_target = int(row_stats[1])
            paired_rows = int(row_stats[2])
            total_cells_compared = paired_rows * len(common_cols)

            diff_samples = []
            # Collect missing_in_target samples
            if missing_in_target > 0:
                key_select = ", ".join(f"l.{_q('__k_' + k)}" for k in partition_cols)
                miss_rows = con.execute(
                    f"""
                    SELECT {key_select}
                    FROM leg_idx l
                    LEFT JOIN tgt_idx t ON {join_cond}
                    WHERE t.__dup_rn IS NULL
                    LIMIT {config.max_diff_samples}
                    """
                ).fetchall()
                for mr in miss_rows:
                    if len(diff_samples) >= config.max_diff_samples:
                        break
                    diff_samples.append(
                        RowDiffSample(
                            key_values=dict(zip(partition_cols, mr, strict=True)),
                            diff_kind="missing_in_target",
                            legacy_value="(present)",
                            target_value=None,
                        )
                    )

            # Collect extra_in_target samples
            if extra_in_target > 0 and len(diff_samples) < config.max_diff_samples:
                key_select = ", ".join(f"t.{_q('__k_' + k)}" for k in partition_cols)
                ext_rows = con.execute(
                    f"""
                    SELECT {key_select}
                    FROM tgt_idx t
                    LEFT JOIN leg_idx l ON {join_cond}
                    WHERE l.__dup_rn IS NULL
                    LIMIT {config.max_diff_samples - len(diff_samples)}
                    """
                ).fetchall()
                for er in ext_rows:
                    if len(diff_samples) >= config.max_diff_samples:
                        break
                    diff_samples.append(
                        RowDiffSample(
                            key_values=dict(zip(partition_cols, er, strict=True)),
                            diff_kind="extra_in_target",
                            legacy_value=None,
                            target_value="(extra)",
                        )
                    )

            # Count cell mismatches & apply waivers cleanly
            mismatched_cells = 0
            waived_cells = 0
            any_unwaived_preds: list[str] = []

            for col in common_cols:
                pred = col_diff_exprs[col]
                col_cnt_row = con.execute(
                    f"SELECT COUNT(*) FROM leg_idx l INNER JOIN tgt_idx t ON {join_cond} WHERE {pred}"
                ).fetchone()
                col_mismatch_cnt = int(col_cnt_row[0]) if col_cnt_row else 0
                if col_mismatch_cnt == 0:
                    continue

                if col.lower() in waived_columns:
                    waived_cells += col_mismatch_cnt
                    continue

                if row_waivers:
                    key_select = ", ".join(f"l.{_q('__k_' + k)}" for k in partition_cols)
                    qc = _q(col)
                    bad_rows = con.execute(
                        f"SELECT {key_select}, l.{qc}, t.{qc} "
                        f"FROM leg_idx l INNER JOIN tgt_idx t ON {join_cond} WHERE {pred}"
                    ).fetchall()
                    unwaived_for_col = 0
                    for br in bad_rows:
                        k_dict = dict(zip(partition_cols, br[: len(partition_cols)], strict=True))
                        lv, tv = br[-2], br[-1]
                        if _is_cell_waived(col, k_dict):
                            waived_cells += 1
                            continue
                        unwaived_for_col += 1
                        if len(diff_samples) < config.max_diff_samples:
                            diff_samples.append(
                                RowDiffSample(
                                    key_values=k_dict,
                                    diff_kind="value_mismatch",
                                    column=col,
                                    legacy_value=lv,
                                    target_value=tv,
                                )
                            )
                    mismatched_cells += unwaived_for_col
                    if unwaived_for_col > 0:
                        col_mismatch_counts[col] = unwaived_for_col
                        any_unwaived_preds.append(pred)
                else:
                    mismatched_cells += col_mismatch_cnt
                    col_mismatch_counts[col] = col_mismatch_cnt
                    any_unwaived_preds.append(pred)
                    if len(diff_samples) < config.max_diff_samples:
                        key_select = ", ".join(f"l.{_q('__k_' + k)}" for k in partition_cols)
                        qc = _q(col)
                        sample_rows = con.execute(
                            f"SELECT {key_select}, l.{qc}, t.{qc} "
                            f"FROM leg_idx l INNER JOIN tgt_idx t ON {join_cond} WHERE {pred} "
                            f"LIMIT {config.max_diff_samples - len(diff_samples)}"
                        ).fetchall()
                        for sr in sample_rows:
                            k_dict = dict(zip(partition_cols, sr[: len(partition_cols)], strict=True))
                            diff_samples.append(
                                RowDiffSample(
                                    key_values=k_dict,
                                    diff_kind="value_mismatch",
                                    column=col,
                                    legacy_value=sr[-2],
                                    target_value=sr[-1],
                                )
                            )

            if not any_unwaived_preds:
                matched_rows = paired_rows
            else:
                any_diff_sql = " OR ".join(any_unwaived_preds)
                diff_cnt_row = con.execute(
                    f"SELECT COUNT(*) FROM leg_idx l INNER JOIN tgt_idx t ON {join_cond} WHERE {any_diff_sql}"
                ).fetchone()
                diff_row_cnt = int(diff_cnt_row[0]) if diff_cnt_row else 0
                matched_rows = max(0, paired_rows - diff_row_cnt)

            # Fast vectorized per-column value-multiset diff for keyless outputs when whole-row
            # comparison fails — ensures DuckDB ALWAYS names differing columns (never failing_columns=[]!)
            if (not resolved_keys) and (missing_in_target > 0 or extra_in_target > 0):
                for col in common_cols:
                    if col.lower() in waived_columns:
                        continue
                    c_expr = _canonical_col_sql(col, leg_profiles[col]["dtype"], precision=key_precision)
                    t_expr = _canonical_col_sql(col, tgt_profiles[col]["dtype"], precision=key_precision)
                    mm_row = con.execute(
                        f"""
                        SELECT
                            (SELECT COUNT(*) FROM (
                                SELECT {c_expr} AS v FROM leg_norm
                                EXCEPT ALL
                                SELECT {t_expr} AS v FROM tgt_norm
                            ))
                            +
                            (SELECT COUNT(*) FROM (
                                SELECT {t_expr} AS v FROM tgt_norm
                                EXCEPT ALL
                                SELECT {c_expr} AS v FROM leg_norm
                            ))
                        """
                    ).fetchone()
                    col_multiset_diff = int(mm_row[0]) if mm_row else 0
                    if col_multiset_diff > 0:
                        # Divide symmetric multiset delta cleanly (each changed value contributes 1 missing + 1 extra)
                        est_cells = max(1, (col_multiset_diff + 1) // 2)
                        col_mismatch_counts[col] = max(col_mismatch_counts.get(col, 0), est_cells)
                if not col_mismatch_counts:
                    # Every column's value multiset matched individually -> pure cross-row permutation/swap!
                    for col in common_cols:
                        if col.lower() in waived_columns:
                            continue
                        qc = _q(col)
                        dist_row = con.execute(f"SELECT COUNT(DISTINCT {qc}) FROM leg_norm").fetchone()
                        if dist_row and int(dist_row[0]) > 1:
                            col_mismatch_counts[col] = max(missing_in_target, extra_in_target)
                if mismatched_cells == 0 and col_mismatch_counts:
                    mismatched_cells = max(col_mismatch_counts.values())

        # Propagate Tier-3 per-column cell mismatches back onto ColumnProfileDiff
        for cd in col_diffs:
            mm_cnt = col_mismatch_counts.get(cd.column, 0)
            if mm_cnt > 0:
                cd.mismatched_cells = mm_cnt
                cd.passed = False
                cell_note = f"{mm_cnt} cell value mismatch(es)"
                cd.note = f"{cd.note}; {cell_note}" if cd.note else cell_note

        max_rows = max(leg_row_count, tgt_row_count, 1)
        row_match_ratio = 1.0 if (leg_row_count == 0 and tgt_row_count == 0) else (matched_rows / max_rows)
        cell_match_ratio = (
            (total_cells_compared - mismatched_cells) / total_cells_compared
            if total_cells_compared > 0
            else (1.0 if leg_row_count == tgt_row_count == 0 else 0.0)
        )
        overall_score = round(min(row_match_ratio, cell_match_ratio) if schema_passed else 0.0, 6)

        tier3_passed = (
            missing_in_target == 0
            and extra_in_target == 0
            and mismatched_cells == 0
            and overall_score >= config.required_pass_rate
        )
        tier3 = ParityTierResult(
            tier_name="Tier 3: Row & Cell Reconciliation",
            passed=tier3_passed,
            summary=(
                f"100% row & cell parity across {matched_rows} rows ({total_cells_compared} cells, engine=duckdb)."
                if tier3_passed
                else f"matched_rows={matched_rows}/{max_rows}, missing={missing_in_target}, "
                f"extra={extra_in_target}, mismatched_cells={mismatched_cells} (engine=duckdb)"
            ),
            details={
                "key_columns": resolved_keys,
                "matched_rows": matched_rows,
                "mismatched_cells": mismatched_cells,
                "engine": "duckdb",
            },
        )

        passed = tier1.passed and tier2.passed and tier3.passed
        leg_sha = _compute_duckdb_checksum(con, "leg_norm", leg_cols, leg_profiles)
        tgt_sha = _compute_duckdb_checksum(con, "tgt_norm", tgt_cols, tgt_profiles)

        if passed:
            waiver_note = (
                f", {waived_cells} waived via {len(active_waivers)} signed waiver(s)"
                if waived_cells
                else ""
            )
            diag = (
                f"PARITY PROVEN (duckdb): {leg_row_count} rows, {len(common_cols)} columns, "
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
        cert_sha = hashlib.sha256(json.dumps(seal_payload, sort_keys=True).encode("utf-8")).hexdigest()

        return ParityCertificate(
            certificate_id=cert_id,
            unit_id=unit_id,
            dataset_name=dataset_name,
            passed=passed,
            overall_score=overall_score,
            legacy_row_count=leg_row_count,
            target_row_count=tgt_row_count,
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
    finally:
        con.close()
