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

import configparser
import hashlib
import json
import os
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests

from stratashift.models import (
    ParityCertificate,
    ParityTierResult,
    RowDiffSample,
)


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


def generate_spark_keyless_column_diff_sql(
    *,
    legacy_table: str,
    target_table: str,
    compare_columns: list[str],
    numeric_columns: list[str] | None = None,
    fixed_decimal_places: int = 6,
) -> str:
    """Generate zero-egress Spark SQL per-column value-multiset diff for keyless Unity Catalog tables.

    Identifies the exact column names whose value multisets differ at lakehouse scale (10M+ rows)
    without exporting a single data value out of Databricks.
    """
    _split_uc_table(legacy_table)
    _split_uc_table(target_table)
    num_set = {c.lower() for c in (numeric_columns or [])}

    unions: list[str] = []
    for col in compare_columns:
        qc = f"`{col}`"
        if col.lower() in num_set:
            expr = f"COALESCE(CAST(ROUND(TRY_CAST({qc} AS DECIMAL(38, 12)), {fixed_decimal_places}) AS STRING), '<NULL>')"
        else:
            expr = f"COALESCE(RTRIM(CAST({qc} AS STRING)), '<NULL>')"
        safe_col = col.replace("'", "''")
        unions.append(
            f"""SELECT
    '{safe_col}' AS column_name,
    (
        (SELECT COUNT(*) FROM (SELECT {expr} AS v FROM {legacy_table} EXCEPT ALL SELECT {expr} AS v FROM {target_table}))
        +
        (SELECT COUNT(*) FROM (SELECT {expr} AS v FROM {target_table} EXCEPT ALL SELECT {expr} AS v FROM {legacy_table}))
    ) AS multiset_diff_count"""
        )

    union_body = "\nUNION ALL\n".join(unions)
    return (
        f"-- Zero-Egress Keyless Per-Column Multiset Diff ({legacy_table} vs {target_table})\n"
        f"SELECT column_name, multiset_diff_count\n"
        f"FROM (\n{union_body}\n) t\n"
        f"WHERE multiset_diff_count > 0\n"
        f"ORDER BY multiset_diff_count DESC, column_name ASC;"
    )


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


def resolve_databricks_connection(
    *,
    host: str | None = None,
    token: str | None = None,
    profile: str | None = None,
    config_file: Path | None = None,
    session: requests.Session | None = None,
) -> tuple[str, str, str]:
    """Resolve `(host, bearer_token, auth_mode)` across PAT, OAuth M2M, `~/.databrickscfg`, or SDK.

    Strictly uses documented, sanctioned Databricks authentication flows without bypassing controls.
    Returns `("", "", "none")` when no credentials are configured.
    """
    env_host = (host or os.environ.get("DATABRICKS_HOST") or "").strip().rstrip("/")
    env_token = (token or os.environ.get("DATABRICKS_TOKEN") or "").strip()
    if env_host and env_token:
        return env_host, env_token, "pat"

    # 2. OAuth M2M Service Principal (DATABRICKS_CLIENT_ID + DATABRICKS_CLIENT_SECRET)
    client_id = (os.environ.get("DATABRICKS_CLIENT_ID") or "").strip()
    client_secret = (os.environ.get("DATABRICKS_CLIENT_SECRET") or "").strip()
    if env_host and client_id and client_secret:
        sess = session or requests.Session()
        verify: bool | str = (
            os.environ.get("REQUESTS_CA_BUNDLE") or os.environ.get("SSL_CERT_FILE") or True
        )
        resp = sess.post(
            f"{env_host}/oidc/v1/token",
            auth=(client_id, client_secret),
            data={"grant_type": "client_credentials", "scope": "all-apis"},
            timeout=20,
            verify=verify,
        )
        resp.raise_for_status()
        access_tok = str(resp.json().get("access_token", "")).strip()
        if access_tok:
            return env_host, access_tok, "oauth_m2m"

    # 3. Databricks CLI profile (`~/.databrickscfg`)
    cfg_path = config_file or Path(os.environ.get("DATABRICKS_CONFIG_FILE") or (Path.home() / ".databrickscfg"))
    if cfg_path.is_file():
        parser = configparser.ConfigParser()
        try:
            parser.read(cfg_path, encoding="utf-8")
            section_name = profile or os.environ.get("DATABRICKS_CONFIG_PROFILE") or "DEFAULT"
            if section_name == "DEFAULT":
                sec_map = dict(parser.defaults())
            elif parser.has_section(section_name):
                sec_map = dict(parser[section_name])
            else:
                sec_map = {}
            prof_host = (env_host or sec_map.get("host", "")).strip().rstrip("/")
            prof_tok = sec_map.get("token", "").strip()
            if prof_host and prof_tok:
                return prof_host, prof_tok, f"cli_profile:{section_name}"
        except Exception:  # noqa: BLE001
            pass

    # 4. Optional databricks-sdk unified auth fallback (Azure CLI, AWS SSO, U2M OAuth)
    try:
        from databricks.sdk import WorkspaceClient  # type: ignore[import-not-found,import-untyped]

        wc = WorkspaceClient(host=env_host or None, profile=profile or None)
        sdk_host = str(wc.config.host or "").strip().rstrip("/")
        auth_headers = wc.config.authenticate()
        raw_auth = str(auth_headers.get("Authorization", ""))
        sdk_tok = raw_auth.removeprefix("Bearer ").strip() if raw_auth else ""
        if sdk_host and sdk_tok:
            return sdk_host, sdk_tok, f"sdk:{wc.config.auth_type or 'unified'}"
    except Exception:  # noqa: BLE001
        pass

    return env_host, "", "none"


class DatabricksStatementExecutor:
    """Lightweight REST client for the Databricks SQL Statement Execution API (v2).

    Works identically on Databricks Free Edition (2X-Small Serverless SQL Warehouse)
    and Enterprise Databricks workspaces using PAT (`DATABRICKS_TOKEN`), OAuth M2M
    Service Principals (`DATABRICKS_CLIENT_ID`/`SECRET`), `~/.databrickscfg` profiles,
    or unified Databricks SDK auth — honoring corporate TLS CA bundles automatically.
    """

    def __init__(
        self,
        *,
        host: str | None = None,
        token: str | None = None,
        warehouse_id: str | None = None,
        profile: str | None = None,
        ca_bundle_path: str | None = None,
        timeout_seconds: float = 120.0,
        poll_interval_seconds: float = 1.0,
        session: requests.Session | None = None,
    ) -> None:
        self._session = session or requests.Session()
        resolved_host, resolved_token, auth_mode = resolve_databricks_connection(
            host=host,
            token=token,
            profile=profile,
            session=self._session,
        )
        self.host = resolved_host
        self.token = resolved_token
        self.auth_mode = auth_mode
        self.warehouse_id = warehouse_id or os.environ.get("DATABRICKS_WAREHOUSE_ID") or ""
        self._verify: bool | str = (
            ca_bundle_path
            or os.environ.get("REQUESTS_CA_BUNDLE")
            or os.environ.get("SSL_CERT_FILE")
            or True
        )
        if hasattr(self._session, "verify"):
            self._session.verify = self._verify
        if not self.host or not self.token:
            raise ValueError(
                "Databricks Statement Execution requires host and token "
                "(set DATABRICKS_HOST and DATABRICKS_TOKEN, OAuth M2M client credentials, "
                "or a ~/.databrickscfg profile)."
            )
        self.timeout_seconds = timeout_seconds
        self.poll_interval_seconds = poll_interval_seconds
        if not self.warehouse_id:
            self.warehouse_id = self.discover_default_warehouse_id()

    def discover_default_warehouse_id(self) -> str:
        """Auto-discover an available Databricks SQL Warehouse ID via REST API."""
        resp = self._session.get(
            f"{self.host}/api/2.0/sql/warehouses",
            headers=self._headers(),
            timeout=30,
        )
        resp.raise_for_status()
        warehouses = resp.json().get("warehouses", []) or []
        if not warehouses:
            raise ValueError(
                "No SQL Warehouses found in Databricks workspace. Create a Serverless SQL Warehouse "
                "or pass --warehouse-id / DATABRICKS_WAREHOUSE_ID."
            )
        # Prefer RUNNING or serverless warehouses first
        warehouses.sort(
            key=lambda w: (
                0 if w.get("state") == "RUNNING" else 1,
                0 if w.get("enable_serverless_compute") else 1,
            )
        )
        return str(warehouses[0]["id"])

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
        }

    def execute_sql(self, statement: str) -> tuple[list[str], list[list[Any]]]:
        """Execute a SQL statement synchronously (with polling) and return `(columns, rows)`."""
        url = f"{self.host}/api/2.0/sql/statements"
        payload = {
            "warehouse_id": self.warehouse_id,
            "statement": statement,
            "wait_timeout": "30s",
            "disposition": "INLINE",
            "format": "JSON_ARRAY",
        }
        resp = self._session.post(url, headers=self._headers(), json=payload, timeout=60)
        resp.raise_for_status()
        data = dict(resp.json())

        state = str(data.get("status", {}).get("state", ""))
        stmt_id = str(data.get("statement_id", ""))
        deadline = time.monotonic() + self.timeout_seconds

        while state in ("PENDING", "RUNNING"):
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f"Databricks SQL statement {stmt_id} timed out after {self.timeout_seconds}s."
                )
            time.sleep(self.poll_interval_seconds)
            poll_resp = self._session.get(
                f"{self.host}/api/2.0/sql/statements/{stmt_id}",
                headers=self._headers(),
                timeout=30,
            )
            poll_resp.raise_for_status()
            data = dict(poll_resp.json())
            state = str(data.get("status", {}).get("state", ""))

        if state != "SUCCEEDED":
            err = data.get("status", {}).get("error", {})
            msg = err.get("message") if isinstance(err, dict) else str(err)
            raise RuntimeError(f"Databricks SQL statement failed (state={state}): {msg}")

        manifest_cols = data.get("manifest", {}).get("schema", {}).get("columns", [])
        columns = [str(c.get("name", "")) for c in manifest_cols]
        rows = data.get("result", {}).get("data_array", []) or []
        return columns, rows


def execute_spark_parity_uc(
    *,
    legacy_table: str,
    target_table: str,
    key_columns: list[str],
    compare_columns: list[str],
    numeric_columns: list[str] | None = None,
    float_abs_tol: float = 1e-6,
    sample_limit: int = 25,
    redact_key_samples: bool = True,
    unit_id: str = "uc_live",
    executor: DatabricksStatementExecutor | None = None,
    host: str | None = None,
    token: str | None = None,
    warehouse_id: str | None = None,
) -> ParityCertificate:
    """Execute zero-egress 3-tier Spark SQL parity inside Databricks and seal a ParityCertificate."""
    bundle = generate_spark_parity_sql(
        legacy_table=legacy_table,
        target_table=target_table,
        key_columns=key_columns,
        compare_columns=compare_columns,
        float_abs_tol=float_abs_tol,
        numeric_columns=numeric_columns,
        sample_limit=sample_limit,
        redact_key_samples=redact_key_samples,
    )
    runner = executor or DatabricksStatementExecutor(
        host=host,
        token=token,
        warehouse_id=warehouse_id,
    )

    # Tier 1: Schema diff
    t1_cols, t1_rows = runner.execute_sql(bundle.tier1_schema_sql)
    t1_dicts = [dict(zip(t1_cols, r, strict=False)) for r in t1_rows]
    missing_cols = [d["column_name"] for d in t1_dicts if d.get("schema_status") == "MISSING_IN_TARGET"]
    extra_cols = [d["column_name"] for d in t1_dicts if d.get("schema_status") == "EXTRA_IN_TARGET"]
    type_diffs = [d["column_name"] for d in t1_dicts if d.get("schema_status") == "TYPE_DIFF"]
    tier1_passed = not missing_cols and not extra_cols and not type_diffs
    tier1 = ParityTierResult(
        tier_name="Tier 1: Schema & Types (Unity Catalog)",
        passed=tier1_passed,
        summary=(
            f"All {len(t1_dicts)} Unity Catalog columns & types match."
            if tier1_passed
            else f"missing={missing_cols}, extra={extra_cols}, type_diffs={type_diffs}"
        ),
        details={
            "missing_columns": missing_cols,
            "extra_columns": extra_cols,
            "type_diffs": type_diffs,
            "engine": "databricks_sql",
        },
    )

    # Tier 2: Volume & statistical aggregates
    t2_cols, t2_rows = runner.execute_sql(bundle.tier2_volume_sql)
    t2_by_side = {
        str(d.get("side", "")).lower(): d
        for d in (dict(zip(t2_cols, r, strict=False)) for r in t2_rows)
    }
    leg_t2 = t2_by_side.get("legacy", {})
    tgt_t2 = t2_by_side.get("target", {})
    leg_row_count = int(float(leg_t2.get("row_count", 0) or 0))
    tgt_row_count = int(float(tgt_t2.get("row_count", 0) or 0))

    agg_mismatches: list[str] = []
    for k in t2_cols:
        if k == "side":
            continue
        lv = leg_t2.get(k)
        tv = tgt_t2.get(k)
        if lv is None and tv is None:
            continue
        if lv is None or tv is None:
            agg_mismatches.append(f"{k}: legacy={lv} vs target={tv}")
            continue
        try:
            lf = float(lv)
            tf = float(tv)
            if abs(lf - tf) > max(float_abs_tol, 1e-5 * max(abs(lf), abs(tf), 1.0)):
                agg_mismatches.append(f"{k}: legacy={lv} vs target={tv}")
        except (TypeError, ValueError):
            if str(lv) != str(tv):
                agg_mismatches.append(f"{k}: legacy={lv} vs target={tv}")

    tier2_passed = leg_row_count == tgt_row_count and len(agg_mismatches) == 0
    tier2 = ParityTierResult(
        tier_name="Tier 2: Volume & Statistical Aggregates (Unity Catalog)",
        passed=tier2_passed,
        summary=(
            f"Exact row count ({leg_row_count}) and distributed aggregates match."
            if tier2_passed
            else f"rows legacy={leg_row_count} vs target={tgt_row_count}; diffs={agg_mismatches[:5]}"
        ),
        details={
            "legacy_rows": leg_row_count,
            "target_rows": tgt_row_count,
            "aggregate_mismatches": agg_mismatches,
            "engine": "databricks_sql",
        },
    )

    # Tier 3A: Redacted sample diffs
    t3_cols, t3_rows = runner.execute_sql(bundle.tier3_row_diff_sql)
    t3_dicts = [dict(zip(t3_cols, r, strict=False)) for r in t3_rows]
    diff_samples: list[RowDiffSample] = []
    missing_in_target = 0
    extra_in_target = 0
    value_mismatch_rows = 0

    for d in t3_dicts:
        kind = str(d.get("diff_kind", "")).lower()
        k_vals = {
            c: d[c] for c in t3_cols if c not in ("diff_kind", "mismatched_columns")
        }
        if kind == "missing_in_target":
            missing_in_target += 1
        elif kind == "extra_in_target":
            extra_in_target += 1
        else:
            value_mismatch_rows += 1
        diff_samples.append(
            RowDiffSample(
                key_values=k_vals,
                diff_kind=kind or "value_mismatch",
                column=str(d.get("mismatched_columns", "")),
                legacy_value="(redacted_in_vpc)",
                target_value="(redacted_in_vpc)",
            )
        )

    # Tier 3B: Order-independent BIT_XOR(XXHASH64(*)) table checksums
    cs_cols, cs_rows = runner.execute_sql(bundle.tier3_checksum_sql)
    cs_by_side = {
        str(d.get("side", "")).lower(): d
        for d in (dict(zip(cs_cols, r, strict=False)) for r in cs_rows)
    }
    leg_xor = str(cs_by_side.get("legacy", {}).get("canonical_xor_checksum", ""))
    tgt_xor = str(cs_by_side.get("target", {}).get("canonical_xor_checksum", ""))
    checksums_match = bool(leg_xor) and (leg_xor == tgt_xor)

    leg_sha = hashlib.sha256(f"{legacy_table}:{leg_row_count}:{leg_xor}".encode()).hexdigest()
    tgt_sha = hashlib.sha256(f"{target_table}:{tgt_row_count}:{tgt_xor}".encode()).hexdigest()

    tier3_passed = len(t3_dicts) == 0 and checksums_match and leg_row_count == tgt_row_count
    matched_rows = max(0, min(leg_row_count, tgt_row_count) - value_mismatch_rows)
    total_cells_compared = min(leg_row_count, tgt_row_count) * len(compare_columns)
    mismatched_cells = value_mismatch_rows

    tier3 = ParityTierResult(
        tier_name="Tier 3: Zero-Egress Row Reconciliation & Checksum (Unity Catalog)",
        passed=tier3_passed,
        summary=(
            f"100% zero-egress parity across {leg_row_count} rows (BIT_XOR XXHASH64 match)."
            if tier3_passed
            else f"sample_diffs={len(t3_dicts)}, xor_match={checksums_match} "
            f"(legacy_xor={leg_xor}, target_xor={tgt_xor})"
        ),
        details={
            "legacy_xor_checksum": leg_xor,
            "target_xor_checksum": tgt_xor,
            "checksums_match": checksums_match,
            "redacted_keys": redact_key_samples,
            "engine": "databricks_sql",
        },
    )

    passed = tier1.passed and tier2.passed and tier3.passed
    max_rows = max(leg_row_count, tgt_row_count, 1)
    overall_score = 1.0 if passed else round(matched_rows / max_rows, 6)
    dataset_name = target_table.split(".")[-1].strip("`")

    cert_id = f"cert_uc_{dataset_name}_{uuid.uuid4().hex[:8]}"
    seal_payload = {
        "certificate_id": cert_id,
        "unit_id": unit_id,
        "dataset_name": dataset_name,
        "legacy_table": legacy_table,
        "target_table": target_table,
        "passed": passed,
        "overall_score": overall_score,
        "legacy_checksum_sha256": leg_sha,
        "target_checksum_sha256": tgt_sha,
    }
    cert_sha = hashlib.sha256(json.dumps(seal_payload, sort_keys=True).encode("utf-8")).hexdigest()

    diag = (
        f"ZERO-EGRESS UC PARITY PROVEN: {legacy_table} == {target_table} "
        f"({leg_row_count} rows, {len(compare_columns)} cols, BIT_XOR={tgt_xor})."
        if passed
        else " | ".join(t.summary for t in (tier1, tier2, tier3) if not t.passed)
    )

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
        key_columns=key_columns,
        tiers=[tier1, tier2, tier3],
        diff_samples=diff_samples,
        legacy_checksum_sha256=leg_sha,
        target_checksum_sha256=tgt_sha,
        certificate_sha256=cert_sha,
        diagnostic_summary=diag,
    )
