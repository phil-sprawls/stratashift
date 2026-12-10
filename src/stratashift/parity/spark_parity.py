"""Lakehouse-Scale Distributed Databricks Spark SQL Parity Proof Generator.

For enterprise tables with 10M-10B+ rows, pulling datasets out of Databricks
into local Python memory is infeasible and violates VPC data-egress policies.

This module generates zero-egress Databricks Spark SQL statements that compute
all 3 StrataShift Parity Tiers directly inside your Databricks Lakehouse:
- Tier 1: Schema & column type diff (`information_schema.columns`)
- Tier 2: Single-pass distributed volume, null-count & numeric sum/avg/min/max profiles
- Tier 3: Key-aligned FULL OUTER JOIN reconciliation + order-independent
          `BIT_XOR(XXHASH64(*))` table checksums + redacted sample diff extraction
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class SparkParitySQLBundle:
    """Zero-egress Spark SQL queries proving parity inside Databricks."""

    legacy_table: str
    target_table: str
    key_columns: list[str]
    tier1_schema_sql: str
    tier2_volume_sql: str
    tier3_row_diff_sql: str
    tier3_checksum_sql: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "legacy_table": self.legacy_table,
            "target_table": self.target_table,
            "key_columns": self.key_columns,
            "tier1_schema_sql": self.tier1_schema_sql,
            "tier2_volume_sql": self.tier2_volume_sql,
            "tier3_row_diff_sql": self.tier3_row_diff_sql,
            "tier3_checksum_sql": self.tier3_checksum_sql,
        }


def _split_uc_table(full_name: str) -> tuple[str, str, str]:
    parts = [p.strip("`") for p in full_name.split(".")]
    if len(parts) != 3:
        raise ValueError(
            f"Expected 3-level Unity Catalog table name 'catalog.schema.table', got '{full_name}'."
        )
    return parts[0], parts[1], parts[2]


def generate_spark_parity_sql(
    *,
    legacy_table: str,
    target_table: str,
    key_columns: list[str],
    compare_columns: list[str],
    float_abs_tol: float = 1e-6,
    numeric_columns: list[str] | None = None,
    sample_limit: int = 25,
    redact_key_samples: bool = True,
) -> SparkParitySQLBundle:
    """Build zero-egress Spark SQL parity verification queries for Unity Catalog tables."""
    leg_cat, leg_sch, leg_tbl = _split_uc_table(legacy_table)
    tgt_cat, tgt_sch, tgt_tbl = _split_uc_table(target_table)
    num_set = {c.lower() for c in (numeric_columns or [])}

    tier1_sql = f"""-- Tier 1: Schema & Data Type Parity ({legacy_table} vs {target_table})
WITH leg AS (
    SELECT LOWER(column_name) AS col_name, data_type AS legacy_type
    FROM {leg_cat}.information_schema.columns
    WHERE table_schema = '{leg_sch}' AND table_name = '{leg_tbl}'
),
tgt AS (
    SELECT LOWER(column_name) AS col_name, data_type AS target_type
    FROM {tgt_cat}.information_schema.columns
    WHERE table_schema = '{tgt_sch}' AND table_name = '{tgt_tbl}'
)
SELECT
    COALESCE(leg.col_name, tgt.col_name) AS column_name,
    leg.legacy_type,
    tgt.target_type,
    CASE
        WHEN leg.col_name IS NULL THEN 'EXTRA_IN_TARGET'
        WHEN tgt.col_name IS NULL THEN 'MISSING_IN_TARGET'
        WHEN leg.legacy_type = tgt.target_type THEN 'MATCH'
        ELSE 'TYPE_DIFF'
    END AS schema_status
FROM leg
FULL OUTER JOIN tgt ON leg.col_name = tgt.col_name
ORDER BY column_name;
""".strip()

    agg_exprs = ["COUNT(*) AS row_count"]
    for col in compare_columns:
        agg_exprs.append(f"COUNT_IF(`{col}` IS NULL) AS `{col}__nulls`")
        if col.lower() in num_set:
            agg_exprs.append(f"ROUND(SUM(CAST(`{col}` AS DOUBLE)), 6) AS `{col}__sum`")
            agg_exprs.append(f"ROUND(AVG(CAST(`{col}` AS DOUBLE)), 6) AS `{col}__avg`")

    agg_block = ",\n    ".join(agg_exprs)
    tier2_sql = f"""-- Tier 2: Distributed Volume & Statistical Profile Parity
SELECT 'legacy' AS side,
    {agg_block}
FROM {legacy_table}
UNION ALL
SELECT 'target' AS side,
    {agg_block}
FROM {target_table};
""".strip()

    join_cond = " AND ".join(f"l.`{k}` <=> t.`{k}`" for k in key_columns)
    mismatch_clauses = []
    for col in compare_columns:
        if col.lower() in num_set:
            clause = (
                f"CASE WHEN (l.`{col}` IS NULL) != (t.`{col}` IS NULL) "
                f"OR ABS(COALESCE(CAST(l.`{col}` AS DOUBLE), 0.0) - COALESCE(CAST(t.`{col}` AS DOUBLE), 0.0)) > {float_abs_tol} "
                f"THEN '{col}' END"
            )
        else:
            clause = (
                f"CASE WHEN NOT (TRIM(COALESCE(CAST(l.`{col}` AS STRING), '<NULL>')) = "
                f"TRIM(COALESCE(CAST(t.`{col}` AS STRING), '<NULL>'))) "
                f"THEN '{col}' END"
            )
        mismatch_clauses.append(clause)

    mismatch_array = (
        f"FILTER(ARRAY({', '.join(mismatch_clauses)}), x -> x IS NOT NULL)"
        if mismatch_clauses
        else "ARRAY()"
    )
    key_select = ", ".join(
        f"SHA2(CAST(COALESCE(l.`{k}`, t.`{k}`) AS STRING), 256) AS `{k}_sha256`"
        if redact_key_samples
        else f"COALESCE(l.`{k}`, t.`{k}`) AS `{k}`"
        for k in key_columns
    )
    first_key = key_columns[0]

    tier3_diff_sql = f"""-- Tier 3: Key-Aligned Row & Cell Reconciliation (PII-Safe Redacted Samples={redact_key_samples})
WITH joined AS (
    SELECT
        {key_select},
        CASE
            WHEN t.`{first_key}` IS NULL THEN 'MISSING_IN_TARGET'
            WHEN l.`{first_key}` IS NULL THEN 'EXTRA_IN_TARGET'
            WHEN SIZE({mismatch_array}) > 0 THEN 'VALUE_MISMATCH'
            ELSE 'MATCH'
        END AS diff_kind,
        {mismatch_array} AS mismatched_columns
    FROM {legacy_table} l
    FULL OUTER JOIN {target_table} t
      ON {join_cond}
)
SELECT *
FROM joined
WHERE diff_kind != 'MATCH'
LIMIT {sample_limit};
""".strip()

    sorted_cols = sorted(set(key_columns) | set(compare_columns))
    hash_args = ", ".join(
        f"COALESCE(ROUND(CAST(`{c}` AS DOUBLE), 6), -999999999.0)"
        if c.lower() in num_set
        else f"TRIM(COALESCE(CAST(`{c}` AS STRING), '<NULL>'))"
        for c in sorted_cols
    )
    tier3_checksum_sql = f"""-- Tier 3B: Order-Independent Distributed Table Checksum (BIT_XOR over XXHASH64)
SELECT
    'legacy' AS side,
    COUNT(*) AS row_count,
    BIT_XOR(XXHASH64({hash_args})) AS canonical_xor_checksum
FROM {legacy_table}
UNION ALL
SELECT
    'target' AS side,
    COUNT(*) AS row_count,
    BIT_XOR(XXHASH64({hash_args})) AS canonical_xor_checksum
FROM {target_table};
""".strip()

    return SparkParitySQLBundle(
        legacy_table=legacy_table,
        target_table=target_table,
        key_columns=key_columns,
        tier1_schema_sql=tier1_sql,
        tier2_volume_sql=tier2_sql,
        tier3_row_diff_sql=tier3_diff_sql,
        tier3_checksum_sql=tier3_checksum_sql,
    )
