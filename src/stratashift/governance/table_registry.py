"""Mixed-Estate Table Cutover Registry, Zero-Rewrite UC Routing Views & Pre-Usage Parity Gate.

Solves the real enterprise mixed-estate challenge where downstream cohorts migrate into
Databricks months before upstream SAS producers cut over:
1. Tracks every legacy SAS table (`lib.table`) across explicit lifecycle states:
   `sas_hydrated` -> `migrated_shadow` -> `parity_certified` -> `cutover_active`.
2. Generates atomic zero-rewrite Unity Catalog routing views (`CREATE OR REPLACE VIEW`)
   so downstream jobs never hardcode either SAS-hydrated mirrors or final Silver/Gold tables.
3. Enforces a Pre-Usage Upstream Parity Gate before migrating or executing downstream units,
   preventing failed or stale upstream Databricks tables from cascading silent errors.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from stratashift.models import (
    MigrationUnit,
    ParityCertificate,
    TableCutoverState,
    TableRegistryEntry,
    UpstreamGateReport,
    UpstreamTableResolution,
    WavePlan,
)
from stratashift.state import StateStore


def _safe_view_ident(legacy_name: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_]", "__", legacy_name.strip().lower())
    cleaned = re.sub(r"_+", "_", cleaned).strip("_")
    return cleaned or "unnamed_table"


def _normalize_legacy_name(name: str) -> str:
    return name.strip().lower()


class TableCutoverRegistry:
    """Manages SAS-vs-Databricks source routing, promotion lifecycle, and upstream parity gates."""

    def __init__(
        self,
        state: StateStore,
        *,
        catalog: str = "enterprise_migration",
        sas_hydrated_schema: str = "sas_hydrated",
        silver_schema: str = "silver_curated",
        gold_schema: str = "gold_analytics",
        routing_schema: str = "mig_routing",
        default_max_cert_age_hours: float = 24.0,
    ) -> None:
        self.state = state
        self.catalog = catalog
        self.sas_hydrated_schema = sas_hydrated_schema
        self.silver_schema = silver_schema
        self.gold_schema = gold_schema
        self.routing_schema = routing_schema
        self.default_max_cert_age_hours = default_max_cert_age_hours

    def seed_from_wave_plan(
        self,
        plan: WavePlan,
        *,
        table_mapping: dict[str, str] | None = None,
        cohort_by_unit: dict[str, tuple[str, str]] | None = None,
    ) -> list[TableRegistryEntry]:
        """Populate/update table registry entries from all inputs and outputs in a WavePlan.

        Preserves existing cutover states and parity certificates for tables already registered.
        """
        mapping = {k.lower(): v for k, v in (table_mapping or {}).items()}
        cohorts = cohort_by_unit or {}

        producer_map: dict[str, str] = {}
        all_tables: set[str] = set()
        for unit in plan.units:
            for out_ds in unit.outputs_written:
                norm = _normalize_legacy_name(out_ds)
                if norm.startswith("work."):
                    continue
                producer_map[norm] = unit.unit_id
                all_tables.add(norm)
            for in_ds in unit.inputs_read:
                norm = _normalize_legacy_name(in_ds)
                if norm.startswith(("work.", "dictionary.", "sashelp.")):
                    continue
                all_tables.add(norm)

        entries: list[TableRegistryEntry] = []
        for legacy_name in sorted(all_tables):
            existing = self.state.get_table_entry(legacy_name)
            producer_id = producer_map.get(legacy_name)
            short = legacy_name.split(".")[-1]
            default_schema = (
                self.gold_schema
                if any(tok in short for tok in ("summary", "exec", "mart", "report", "kpi"))
                else self.silver_schema
            )
            target_tbl = mapping.get(legacy_name) or f"{self.catalog}.{default_schema}.{short}"
            hydrated_tbl = f"{self.catalog}.{self.sas_hydrated_schema}.{short}"
            routing_view = f"{self.catalog}.{self.routing_schema}.{_safe_view_ident(legacy_name)}"
            cohort, owner = cohorts.get(producer_id or "", ("unassigned", ""))

            if existing is not None:
                entry = existing.model_copy(
                    update={
                        "producer_unit_id": producer_id or existing.producer_unit_id,
                        "databricks_target_table": mapping.get(legacy_name, existing.databricks_target_table),
                        "cohort": cohort if cohort != "unassigned" else existing.cohort,
                        "owner": owner or existing.owner,
                    }
                )
            else:
                entry = TableRegistryEntry(
                    legacy_name=legacy_name,
                    sas_hydrated_table=hydrated_tbl,
                    databricks_target_table=target_tbl,
                    routing_view_name=routing_view,
                    producer_unit_id=producer_id,
                    state=TableCutoverState.SAS_HYDRATED,
                    cohort=cohort,
                    owner=owner,
                    max_cert_age_hours=self.default_max_cert_age_hours,
                )
            self.state.upsert_table_entry(entry)
            entries.append(entry)
        return entries

    def record_parity_result(
        self,
        *,
        legacy_name: str,
        certificate: ParityCertificate,
        producer_unit_id: str | None = None,
    ) -> TableRegistryEntry:
        """Update table cutover state from a newly computed ParityCertificate.

        - Passing cert on a non-cutover table -> promotes to `PARITY_CERTIFIED`.
        - Failing cert on a non-cutover table -> demotes/holds at `MIGRATED_SHADOW`
          so downstream routing stays safely pinned to `sas_hydrated.*`.
        """
        norm = _normalize_legacy_name(legacy_name)
        existing = self.state.get_table_entry(norm)
        short = norm.split(".")[-1]
        if existing is None:
            existing = TableRegistryEntry(
                legacy_name=norm,
                sas_hydrated_table=f"{self.catalog}.{self.sas_hydrated_schema}.{short}",
                databricks_target_table=f"{self.catalog}.{self.silver_schema}.{short}",
                routing_view_name=f"{self.catalog}.{self.routing_schema}.{_safe_view_ident(norm)}",
                producer_unit_id=producer_unit_id or certificate.unit_id,
                max_cert_age_hours=self.default_max_cert_age_hours,
            )

        if certificate.passed:
            new_state = (
                TableCutoverState.CUTOVER_ACTIVE
                if existing.state == TableCutoverState.CUTOVER_ACTIVE
                else TableCutoverState.PARITY_CERTIFIED
            )
        else:
            new_state = (
                TableCutoverState.CUTOVER_ACTIVE
                if existing.state == TableCutoverState.CUTOVER_ACTIVE
                else TableCutoverState.MIGRATED_SHADOW
            )

        updated = existing.model_copy(
            update={
                "state": new_state,
                "producer_unit_id": producer_unit_id or existing.producer_unit_id or certificate.unit_id,
                "last_certificate_id": certificate.certificate_id,
                "last_verified_at": certificate.verified_at,
                "updated_at": datetime.now(UTC),
            }
        )
        self.state.upsert_table_entry(updated)
        return updated

    def promote_table(
        self,
        legacy_name: str,
        target_state: TableCutoverState,
        *,
        force: bool = False,
        notes: str = "",
    ) -> TableRegistryEntry:
        """Promote or demote a registered table's lifecycle state with safety guards."""
        entry = self.state.get_table_entry(legacy_name)
        if entry is None:
            raise KeyError(f"Table '{legacy_name}' is not registered in table_registry.")

        if target_state == TableCutoverState.CUTOVER_ACTIVE and not force:
            if entry.state not in (TableCutoverState.PARITY_CERTIFIED, TableCutoverState.CUTOVER_ACTIVE):
                raise ValueError(
                    f"Refusing to promote '{entry.legacy_name}' from '{entry.state.value}' to "
                    f"'cutover_active' without a passing ParityCertificate (pass force=True to override)."
                )
            if not entry.last_certificate_id:
                raise ValueError(
                    f"Refusing to promote '{entry.legacy_name}' to 'cutover_active': no certificate recorded."
                )

        updated = entry.model_copy(
            update={
                "state": target_state,
                "notes": notes or entry.notes,
                "updated_at": datetime.now(UTC),
            }
        )
        self.state.upsert_table_entry(updated)
        return updated

    @staticmethod
    def is_cert_fresh(entry: TableRegistryEntry, *, now: datetime | None = None) -> tuple[bool, float | None]:
        """Check whether an entry's last parity verification is within `max_cert_age_hours`."""
        if entry.last_verified_at is None:
            return False, None
        ref_now = now or datetime.now(UTC)
        verified = entry.last_verified_at
        if verified.tzinfo is None:
            verified = verified.replace(tzinfo=UTC)
        age_hours = max(0.0, (ref_now - verified).total_seconds() / 3600.0)
        return age_hours <= entry.max_cert_age_hours, round(age_hours, 2)

    def resolve_active_source(
        self,
        entry: TableRegistryEntry,
        *,
        now: datetime | None = None,
    ) -> tuple[str, str, float | None]:
        """Return `(active_uc_table, decision_code, cert_age_hours)` for a registered table."""
        fresh, age = self.is_cert_fresh(entry, now=now)
        if entry.state == TableCutoverState.CUTOVER_ACTIVE:
            return entry.databricks_target_table, "USE_DATABRICKS", age
        if entry.state == TableCutoverState.PARITY_CERTIFIED and fresh:
            return entry.databricks_target_table, "USE_DATABRICKS", age
        return entry.sas_hydrated_table, "USE_SAS_HYDRATED", age

    def check_upstream_parity_gate(
        self,
        unit: MigrationUnit,
        *,
        strict: bool = False,
        now: datetime | None = None,
    ) -> UpstreamGateReport:
        """Evaluate every upstream input table consumed by `unit` before migration or execution.

        - `CUTOVER_ACTIVE` -> `USE_DATABRICKS`
        - `PARITY_CERTIFIED` (fresh) -> `USE_DATABRICKS`
        - `PARITY_CERTIFIED` (stale) or `MIGRATED_SHADOW` -> `BLOCKED` if `strict=True`, else
          safely routes to `USE_SAS_HYDRATED` with a warning so downstream parity stays isolated.
        - `SAS_HYDRATED` -> `USE_SAS_HYDRATED`
        """
        resolutions: list[UpstreamTableResolution] = []
        blocked: list[str] = []
        warnings: list[str] = []

        for raw_in in unit.inputs_read:
            norm = _normalize_legacy_name(raw_in)
            if norm.startswith(("work.", "dictionary.", "sashelp.")):
                continue
            entry = self.state.get_table_entry(norm)
            if entry is None:
                resolutions.append(
                    UpstreamTableResolution(
                        legacy_name=norm,
                        state=None,
                        decision="UNREGISTERED",
                        reason="Not registered in table_registry; assumed raw external/landing source.",
                    )
                )
                continue
            if entry.producer_unit_id == unit.unit_id:
                continue

            fresh, age = self.is_cert_fresh(entry, now=now)
            if entry.state == TableCutoverState.CUTOVER_ACTIVE:
                resolutions.append(
                    UpstreamTableResolution(
                        legacy_name=entry.legacy_name,
                        state=entry.state,
                        decision="USE_DATABRICKS",
                        resolved_table=entry.databricks_target_table,
                        routing_view=entry.routing_view_name,
                        certificate_id=entry.last_certificate_id,
                        cert_age_hours=age,
                        reason="Upstream table is officially cut over in Databricks production.",
                    )
                )
            elif entry.state == TableCutoverState.PARITY_CERTIFIED and fresh:
                resolutions.append(
                    UpstreamTableResolution(
                        legacy_name=entry.legacy_name,
                        state=entry.state,
                        decision="USE_DATABRICKS",
                        resolved_table=entry.databricks_target_table,
                        routing_view=entry.routing_view_name,
                        certificate_id=entry.last_certificate_id,
                        cert_age_hours=age,
                        reason=f"Fresh ParityCertificate ({entry.last_certificate_id}, age={age}h <= {entry.max_cert_age_hours}h).",
                    )
                )
            elif entry.state == TableCutoverState.SAS_HYDRATED:
                resolutions.append(
                    UpstreamTableResolution(
                        legacy_name=entry.legacy_name,
                        state=entry.state,
                        decision="USE_SAS_HYDRATED",
                        resolved_table=entry.sas_hydrated_table,
                        routing_view=entry.routing_view_name,
                        reason="Upstream producer still runs in SAS; routing via SAS-hydrated mirror.",
                    )
                )
            else:
                # Either MIGRATED_SHADOW (unproven/failed) or PARITY_CERTIFIED with stale cert
                reason = (
                    f"Parity certificate is stale (age={age}h > {entry.max_cert_age_hours}h)."
                    if entry.state == TableCutoverState.PARITY_CERTIFIED
                    else "Upstream Databricks table is in MIGRATED_SHADOW without a passing ParityCertificate."
                )
                if strict:
                    blocked.append(entry.legacy_name)
                    resolutions.append(
                        UpstreamTableResolution(
                            legacy_name=entry.legacy_name,
                            state=entry.state,
                            decision="BLOCKED",
                            resolved_table="",
                            routing_view=entry.routing_view_name,
                            certificate_id=entry.last_certificate_id,
                            cert_age_hours=age,
                            reason=f"STRICT GATE BLOCKED: {reason}",
                        )
                    )
                else:
                    warnings.append(
                        f"{entry.legacy_name}: {reason} Routing safely to {entry.sas_hydrated_table}."
                    )
                    resolutions.append(
                        UpstreamTableResolution(
                            legacy_name=entry.legacy_name,
                            state=entry.state,
                            decision="USE_SAS_HYDRATED",
                            resolved_table=entry.sas_hydrated_table,
                            routing_view=entry.routing_view_name,
                            certificate_id=entry.last_certificate_id,
                            cert_age_hours=age,
                            reason=f"Fallback to SAS-hydrated mirror: {reason}",
                        )
                    )

        return UpstreamGateReport(
            unit_id=unit.unit_id,
            passed=len(blocked) == 0,
            strict_mode=strict,
            resolutions=resolutions,
            blocked_tables=blocked,
            warnings=warnings,
        )

    def generate_uc_routing_views_sql(
        self,
        *,
        entries: list[TableRegistryEntry] | None = None,
        now: datetime | None = None,
    ) -> list[str]:
        """Generate atomic Unity Catalog `CREATE OR REPLACE VIEW` statements for zero-rewrite routing."""
        items = entries if entries is not None else self.state.list_table_entries()
        statements: list[str] = []
        if not items:
            return statements

        # Ensure routing schema exists (derived from first entry's routing view)
        first_parts = items[0].routing_view_name.split(".")
        if len(first_parts) == 3:
            statements.append(f"CREATE SCHEMA IF NOT EXISTS `{first_parts[0]}`.`{first_parts[1]}`;")

        for entry in items:
            active_tbl, decision, age = self.resolve_active_source(entry, now=now)
            comment = (
                f"StrataShift routing view for {entry.legacy_name} | "
                f"state={entry.state.value} | route={decision} | "
                f"cert={entry.last_certificate_id or 'none'} | age_h={age if age is not None else 'n/a'}"
            ).replace("'", "''")
            sql = (
                f"CREATE OR REPLACE VIEW {entry.routing_view_name}\n"
                f"COMMENT '{comment}'\n"
                f"AS SELECT * FROM {active_tbl};"
            )
            statements.append(sql)
        return statements

    def generate_uc_grants_sql(
        self,
        ownership: Any,
        *,
        entries: list[TableRegistryEntry] | None = None,
        volumes: list[str] | None = None,
    ) -> list[str]:
        """Generate reviewable, idempotent Unity Catalog GRANT DDL for Azure AD / Entra ID groups.

        Never executes grants automatically—intended for Data Governance PR / Terraform / DBSQL review.
        """
        items = entries if entries is not None else self.state.list_table_entries()
        if not items and not volumes:
            return []

        cohort_by_name = {c.name.strip().lower(): c for c in getattr(ownership, "cohorts", [])}
        default_readers: list[str] = list(getattr(ownership, "default_reader_ad_groups", []) or [])
        default_writers: list[str] = list(getattr(ownership, "default_writer_ad_groups", []) or [])

        def _q_principal(principal: str) -> str:
            cleaned = principal.strip().replace("`", "").replace(";", "").replace("\n", "")
            return f"`{cleaned}`"

        cat_grants: set[tuple[str, str]] = set()
        schema_grants: set[tuple[str, str, str]] = set()
        obj_statements: list[str] = []

        for entry in items:
            cohort_obj = cohort_by_name.get((entry.cohort or "").strip().lower())
            readers = list(getattr(cohort_obj, "reader_ad_groups", []) or []) if cohort_obj else []
            writers = list(getattr(cohort_obj, "writer_ad_groups", []) or []) if cohort_obj else []
            if not readers:
                readers = list(default_readers)
            if not writers:
                writers = list(default_writers)

            for grp in readers:
                p = _q_principal(grp)
                for fq in (entry.routing_view_name, entry.databricks_target_table):
                    parts = [s.strip("`") for s in fq.split(".")]
                    if len(parts) == 3:
                        cat_grants.add((parts[0], p))
                        schema_grants.add((parts[0], parts[1], p))
                obj_statements.append(f"GRANT SELECT ON VIEW {entry.routing_view_name} TO {p};")
                obj_statements.append(f"GRANT SELECT ON TABLE {entry.databricks_target_table} TO {p};")

            for grp in writers:
                p = _q_principal(grp)
                parts = [s.strip("`") for s in entry.databricks_target_table.split(".")]
                if len(parts) == 3:
                    cat_grants.add((parts[0], p))
                    schema_grants.add((parts[0], parts[1], p))
                obj_statements.append(
                    f"GRANT MODIFY, SELECT ON TABLE {entry.databricks_target_table} TO {p};"
                )

        # Optional promoted Unity Catalog Volumes (replacing owner-only network shares)
        all_vol_groups: list[str] = []
        for c in getattr(ownership, "cohorts", []):
            all_vol_groups.extend(getattr(c, "volume_ad_groups", []) or [])
        if not all_vol_groups:
            all_vol_groups = list(default_readers)
        dedup_vol_groups = sorted(set(all_vol_groups))

        for raw_vol in volumes or []:
            vol_clean = raw_vol.strip().strip("/")
            if vol_clean.lower().startswith("volumes/"):
                vol_parts = vol_clean.split("/")[1:4]
                vol_fqn = ".".join(vol_parts) if len(vol_parts) == 3 else vol_clean
            else:
                vol_fqn = vol_clean
            vparts = [s.strip("`") for s in vol_fqn.split(".")]
            for grp in dedup_vol_groups:
                p = _q_principal(grp)
                if len(vparts) == 3:
                    cat_grants.add((vparts[0], p))
                    schema_grants.add((vparts[0], vparts[1], p))
                obj_statements.append(f"GRANT READ VOLUME, WRITE VOLUME ON VOLUME {vol_fqn} TO {p};")

        stmts: list[str] = [
            "-- StrataShift Reviewable Unity Catalog Entra ID (Azure AD) Group Grants",
            "-- Review and apply via Data Governance PR / Terraform / Databricks SQL.",
        ]
        for cat, p in sorted(cat_grants):
            stmts.append(f"GRANT USE CATALOG ON CATALOG `{cat}` TO {p};")
        for cat, sch, p in sorted(schema_grants):
            stmts.append(f"GRANT USE SCHEMA ON SCHEMA `{cat}`.`{sch}` TO {p};")
        stmts.extend(dict.fromkeys(obj_statements))
        return stmts

    def export_yaml(self, destination: Path) -> Path:
        """Persist the full table registry to a version-controllable YAML file."""
        entries = self.state.list_table_entries()
        payload = {"tables": [e.model_dump(mode="json") for e in entries]}
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
        return destination

    def import_yaml(self, source: Path) -> list[TableRegistryEntry]:
        """Load/merge table registry entries from a YAML file into SQLite state."""
        raw = yaml.safe_load(source.read_text(encoding="utf-8")) or {}
        items = raw.get("tables", []) if isinstance(raw, dict) else raw
        loaded: list[TableRegistryEntry] = []
        for item in items:
            entry = TableRegistryEntry.model_validate(item)
            self.state.upsert_table_entry(entry)
            loaded.append(entry)
        return loaded


def sync_uc_routing_views(
    registry_mgr: TableCutoverRegistry,
    *,
    executor: Any | None = None,
    host: str | None = None,
    token: str | None = None,
    warehouse_id: str | None = None,
) -> dict[str, Any]:
    """Execute generated Unity Catalog routing views live on Databricks via Statement Execution API."""
    from stratashift.parity.spark_parity import DatabricksStatementExecutor

    stmts = registry_mgr.generate_uc_routing_views_sql()
    runner = executor or DatabricksStatementExecutor(
        host=host,
        token=token,
        warehouse_id=warehouse_id,
    )
    executed: list[str] = []
    for stmt in stmts:
        runner.execute_sql(stmt.rstrip(";"))
        executed.append(stmt)
    return {
        "views_synced": max(0, len(executed) - 1),
        "statements_executed": len(executed),
        "warehouse_id": runner.warehouse_id,
    }
