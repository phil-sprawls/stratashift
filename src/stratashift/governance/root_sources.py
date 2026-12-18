"""Wave -1 Root Source Catalog, External Engine Mapping & Pre-Wave-0 Parity Gate.

Enterprise Wave 0 SAS scripts rarely read neat local CSVs—they ingest from Oracle,
Teradata, DB2, ODBC, mainframe fixed-width drops, SMB/UNC Excel sheets, and
cross-domain read-only SAS libraries.

This module governs Wave -1 root sources before Wave 0 migration begins:
1. Discovers every external root source (`unit.root_sources` + unproduced `inputs_read`)
2. Merges a declarative `sources.yaml` overlay classifying each root source as:
   - `already_in_databricks` (mapped to existing Unity Catalog Bronze table/Volume)
   - `needs_acquisition` (triggers blast-radius Infra/Data-Eng action tickets)
   - `bridge_via_sas_hydrated` (temporary Strangler-Fig bridge via `sas_hydrated.*`)
   - `unmapped` (discovered, awaiting architecture classification)
3. Executes a Pre-Wave-0 Root Parity Gate (DuckDB local or zero-egress Databricks SQL
   `verify-uc`) comparing what SAS sees against existing Databricks Bronze to catch
   timezone, CDC soft-delete, or string-padding drift BEFORE LLM conversion starts.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

from stratashift.config import ParityConfig
from stratashift.models import (
    MigrationUnit,
    ParityCertificate,
    RootAcquisitionState,
    RootSourceEngine,
    RootSourceEntry,
    RootSourceGateReport,
    RootSourceResolution,
    WavePlan,
)
from stratashift.parity.engine import ParityEngine
from stratashift.parity.spark_parity import DatabricksStatementExecutor, execute_spark_parity_uc
from stratashift.state import StateStore


class SourceOverrideSpec(BaseModel):
    """Single root source mapping entry inside `sources.yaml`."""

    source_id: str
    engine: RootSourceEngine | None = None
    legacy_ref: str = ""
    acquisition_state: RootAcquisitionState = RootAcquisitionState.ALREADY_IN_DATABRICKS
    databricks_bronze_table: str = ""
    sas_hydrated_table: str = ""
    adapter_sql: str = ""
    connector_type: str = ""
    owner: str = ""
    cohort: str = ""
    notes: str = ""


class RootSourcesOverlay(BaseModel):
    """Declarative `sources.yaml` schema mapping Wave -1 external sources."""

    default_bronze_catalog: str = "enterprise_migration"
    default_bronze_schema: str = "bronze_raw"
    default_sas_hydrated_schema: str = "sas_hydrated"
    sources: list[SourceOverrideSpec] = Field(default_factory=list)


def load_sources_overlay(path: Path | None) -> RootSourcesOverlay:
    """Load a declarative `sources.yaml` overlay, or return defaults if absent."""
    if path is None or not path.exists():
        return RootSourcesOverlay()
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return RootSourcesOverlay.model_validate(raw)


def _safe_short_table(ref: str) -> str:
    cleaned = ref.strip().lower().replace("\\", "/")
    if "/" in cleaned:
        cleaned = cleaned.rsplit("/", 1)[-1]
    if "." in cleaned:
        cleaned = cleaned.split(".")[-1]
    out = "".join(ch if (ch.isalnum() or ch == "_") else "_" for ch in cleaned).strip("_")
    return out or "root_source"


class RootSourceCatalog:
    """SQLite-backed Wave -1 catalog managing external root source discovery, mapping & parity."""

    def __init__(
        self,
        state: StateStore,
        *,
        catalog: str = "enterprise_migration",
        bronze_schema: str = "bronze_raw",
        sas_hydrated_schema: str = "sas_hydrated",
    ) -> None:
        self.state = state
        self.catalog = catalog
        self.bronze_schema = bronze_schema
        self.sas_hydrated_schema = sas_hydrated_schema

    def seed_from_wave_plan(
        self,
        plan: WavePlan,
        *,
        overlay: RootSourcesOverlay | None = None,
        unit_cohorts: dict[str, tuple[str, str]] | None = None,
    ) -> list[RootSourceEntry]:
        """Discover all Wave -1 external root sources from `plan`, merge `sources.yaml`, and persist."""
        ov = overlay or RootSourcesOverlay(
            default_bronze_catalog=self.catalog,
            default_bronze_schema=self.bronze_schema,
            default_sas_hydrated_schema=self.sas_hydrated_schema,
        )
        cohorts = unit_cohorts or {}

        # Index every table produced internally inside the SAS repo
        internal_outputs: set[str] = set()
        for unit in plan.units:
            for out_ds in unit.outputs_written:
                norm = out_ds.strip().lower()
                if norm and not norm.startswith("work."):
                    internal_outputs.add(norm)
                    internal_outputs.add(norm.split(".")[-1])

        discovered: dict[str, dict[str, Any]] = {}
        explicit_objects: set[str] = set()

        def _record_consumer(
            *,
            source_id: str,
            engine: RootSourceEngine,
            legacy_ref: str,
            connection_hint: str,
            unit_id: str,
        ) -> None:
            sid = source_id.strip().lower()
            if sid not in discovered:
                discovered[sid] = {
                    "source_id": sid,
                    "engine": engine,
                    "legacy_ref": legacy_ref,
                    "connection_hint": connection_hint,
                    "consumers": [],
                }
            if unit_id not in discovered[sid]["consumers"]:
                discovered[sid]["consumers"].append(unit_id)

        # 1. Explicit RootSourceRefs discovered by SASSourcePlugin (Oracle, Teradata, DB2, pass-through, UNC, mainframe)
        for unit in plan.units:
            for ref in unit.root_sources:
                _record_consumer(
                    source_id=ref.source_id,
                    engine=ref.engine,
                    legacy_ref=ref.object_name or ref.libref or ref.source_id,
                    connection_hint=ref.connection_hint,
                    unit_id=unit.unit_id,
                )
                if ref.object_name:
                    explicit_objects.add(ref.object_name.strip().lower())

        # 2. Any unproduced two-level `inputs_read` table (not created by any SAS script in this estate)
        for unit in plan.units:
            for in_ds in unit.inputs_read:
                norm = in_ds.strip().lower()
                if not norm or norm.startswith(("work.", "dictionary.", "sashelp.")):
                    continue
                short = norm.split(".")[-1]
                if norm in internal_outputs or short in internal_outputs:
                    continue
                if norm in explicit_objects:
                    continue
                _record_consumer(
                    source_id=f"external_table:{norm}",
                    engine=RootSourceEngine.OTHER,
                    legacy_ref=norm,
                    connection_hint="Unproduced upstream dataset (external to SAS repo)",
                    unit_id=unit.unit_id,
                )

        # Map overrides by exact source_id and by legacy_ref
        override_by_id: dict[str, SourceOverrideSpec] = {}
        override_by_ref: dict[str, SourceOverrideSpec] = {}
        for spec in ov.sources:
            override_by_id[spec.source_id.strip().lower()] = spec
            if spec.legacy_ref:
                override_by_ref[spec.legacy_ref.strip().lower()] = spec

        # Also include declared overrides that weren't statically parsed
        for spec in ov.sources:
            sid = spec.source_id.strip().lower()
            if sid not in discovered:
                discovered[sid] = {
                    "source_id": sid,
                    "engine": spec.engine or RootSourceEngine.OTHER,
                    "legacy_ref": spec.legacy_ref or sid,
                    "connection_hint": "",
                    "consumers": [],
                }

        entries: list[RootSourceEntry] = []
        for sid in sorted(discovered):
            info = discovered[sid]
            existing = self.state.get_root_source(sid)
            matched_spec: SourceOverrideSpec | None = (
                override_by_id.get(sid) or override_by_ref.get(str(info["legacy_ref"]).lower())
            )

            consumers = sorted(info["consumers"])
            first_cohort, first_owner = ("unassigned", "")
            for cid in consumers:
                if cid in cohorts:
                    first_cohort, first_owner = cohorts[cid]
                    break

            short_tbl = _safe_short_table(str(info["legacy_ref"]))
            default_hydrated = f"{self.catalog}.{self.sas_hydrated_schema}.{short_tbl}"

            if existing is not None:
                entry = existing.model_copy(
                    update={
                        "engine": (matched_spec.engine if matched_spec and matched_spec.engine else info["engine"]),
                        "connection_hint": str(info["connection_hint"]) or existing.connection_hint,
                        "acquisition_state": (
                            matched_spec.acquisition_state if matched_spec is not None else existing.acquisition_state
                        ),
                        "databricks_bronze_table": (
                            matched_spec.databricks_bronze_table
                            if matched_spec and matched_spec.databricks_bronze_table
                            else existing.databricks_bronze_table
                        ),
                        "sas_hydrated_table": (
                            matched_spec.sas_hydrated_table
                            if matched_spec and matched_spec.sas_hydrated_table
                            else (existing.sas_hydrated_table or default_hydrated)
                        ),
                        "adapter_sql": (
                            matched_spec.adapter_sql if matched_spec and matched_spec.adapter_sql else existing.adapter_sql
                        ),
                        "connector_type": (
                            matched_spec.connector_type
                            if matched_spec and matched_spec.connector_type
                            else existing.connector_type
                        ),
                        "owner": (
                            matched_spec.owner
                            if matched_spec and matched_spec.owner
                            else (existing.owner or first_owner)
                        ),
                        "cohort": (
                            matched_spec.cohort
                            if matched_spec and matched_spec.cohort
                            else (existing.cohort or first_cohort)
                        ),
                        "consumer_unit_ids": consumers or existing.consumer_unit_ids,
                        "notes": (matched_spec.notes if matched_spec and matched_spec.notes else existing.notes),
                        "updated_at": datetime.now(UTC),
                    }
                )
            else:
                entry = RootSourceEntry(
                    source_id=sid,
                    engine=(matched_spec.engine if matched_spec and matched_spec.engine else info["engine"]),
                    legacy_ref=str(info["legacy_ref"]),
                    connection_hint=str(info["connection_hint"]),
                    acquisition_state=(
                        matched_spec.acquisition_state if matched_spec is not None else RootAcquisitionState.UNMAPPED
                    ),
                    databricks_bronze_table=(matched_spec.databricks_bronze_table if matched_spec else ""),
                    sas_hydrated_table=(
                        matched_spec.sas_hydrated_table
                        if (matched_spec and matched_spec.sas_hydrated_table)
                        else default_hydrated
                    ),
                    adapter_sql=(matched_spec.adapter_sql if matched_spec else ""),
                    connector_type=(matched_spec.connector_type if matched_spec else ""),
                    owner=(matched_spec.owner if (matched_spec and matched_spec.owner) else first_owner),
                    cohort=(matched_spec.cohort if (matched_spec and matched_spec.cohort) else first_cohort),
                    consumer_unit_ids=consumers,
                    notes=(matched_spec.notes if matched_spec else ""),
                )

            self.state.upsert_root_source(entry)
            entries.append(entry)
        return entries

    def record_root_parity(
        self,
        source_id: str,
        certificate: ParityCertificate,
    ) -> RootSourceEntry:
        """Persist Pre-Wave-0 root parity verdict onto a RootSourceEntry."""
        entry = self.state.get_root_source(source_id)
        if entry is None:
            raise KeyError(f"Root source '{source_id}' not found in root_sources catalog.")
        self.state.save_certificate(certificate)
        updated = entry.model_copy(
            update={
                "root_parity_passed": certificate.passed,
                "root_parity_certificate_id": certificate.certificate_id,
                "root_parity_verified_at": certificate.verified_at,
                "updated_at": datetime.now(UTC),
            }
        )
        self.state.upsert_root_source(updated)
        return updated

    def verify_root_source_local(
        self,
        *,
        source_id: str,
        sas_extract_path: Path,
        databricks_bronze_path: Path,
        key_columns: list[str] | None = None,
        parity_config: ParityConfig | None = None,
    ) -> tuple[RootSourceEntry, ParityCertificate]:
        """Run Pre-Wave-0 Root Parity Gate locally (DuckDB/Python) comparing SAS vs Bronze extract."""
        entry = self.state.get_root_source(source_id)
        if entry is None:
            raise KeyError(f"Root source '{source_id}' not found in root_sources catalog.")
        engine = ParityEngine(parity_config or ParityConfig())
        cert = engine.compare_files(
            unit_id=f"wave_minus_1__{entry.source_id.replace(':', '_')}",
            dataset_name=_safe_short_table(entry.legacy_ref),
            legacy_path=sas_extract_path,
            target_path=databricks_bronze_path,
            key_columns=key_columns,
        )
        updated = self.record_root_parity(entry.source_id, cert)
        return updated, cert

    def verify_root_source_uc(
        self,
        *,
        source_id: str,
        key_columns: list[str],
        compare_columns: list[str],
        numeric_columns: list[str] | None = None,
        executor: DatabricksStatementExecutor | None = None,
    ) -> tuple[RootSourceEntry, ParityCertificate]:
        """Run zero-egress Pre-Wave-0 Root Parity Gate inside Databricks Unity Catalog."""
        entry = self.state.get_root_source(source_id)
        if entry is None:
            raise KeyError(f"Root source '{source_id}' not found in root_sources catalog.")
        if not entry.sas_hydrated_table or not entry.databricks_bronze_table:
            raise ValueError(
                f"Root source '{entry.source_id}' requires both sas_hydrated_table and "
                f"databricks_bronze_table for Unity Catalog root parity."
            )
        cert = execute_spark_parity_uc(
            legacy_table=entry.sas_hydrated_table,
            target_table=entry.databricks_bronze_table,
            key_columns=key_columns,
            compare_columns=compare_columns,
            numeric_columns=numeric_columns,
            unit_id=f"wave_minus_1__{entry.source_id.replace(':', '_')}",
            executor=executor,
        )
        updated = self.record_root_parity(entry.source_id, cert)
        return updated, cert

    def check_wave_minus_1_gate(
        self,
        unit: MigrationUnit,
        *,
        strict: bool = False,
    ) -> RootSourceGateReport:
        """Evaluate whether all Wave -1 external root sources consumed by `unit` are ready."""
        all_entries = self.state.list_root_sources()
        matched = [e for e in all_entries if unit.unit_id in e.consumer_unit_ids]

        resolutions: list[RootSourceResolution] = []
        blocked: list[str] = []
        warnings: list[str] = []

        for entry in matched:
            st = entry.acquisition_state
            if st == RootAcquisitionState.ALREADY_IN_DATABRICKS:
                if entry.root_parity_passed is False:
                    msg = (
                        f"Root source '{entry.source_id}' failed Pre-Wave-0 parity against "
                        f"'{entry.databricks_bronze_table}' (cert={entry.root_parity_certificate_id})."
                    )
                    if strict:
                        blocked.append(entry.source_id)
                        decision = "BLOCKED"
                    else:
                        warnings.append(msg)
                        decision = "READY_SAS_BRIDGE"
                    resolutions.append(
                        RootSourceResolution(
                            source_id=entry.source_id,
                            engine=entry.engine,
                            acquisition_state=st,
                            decision=decision,
                            resolved_target=(
                                entry.sas_hydrated_table
                                if decision == "READY_SAS_BRIDGE"
                                else entry.databricks_bronze_table
                            ),
                            root_parity_passed=False,
                            reason=msg,
                        )
                    )
                else:
                    if entry.root_parity_passed is None:
                        warnings.append(
                            f"Root source '{entry.source_id}' mapped to '{entry.databricks_bronze_table}' "
                            "without a Pre-Wave-0 root parity check yet."
                        )
                    resolutions.append(
                        RootSourceResolution(
                            source_id=entry.source_id,
                            engine=entry.engine,
                            acquisition_state=st,
                            decision="READY_BRONZE",
                            resolved_target=entry.databricks_bronze_table,
                            root_parity_passed=entry.root_parity_passed,
                            reason="Mapped to existing Databricks Bronze table/Volume.",
                        )
                    )
            elif st == RootAcquisitionState.BRIDGE_VIA_SAS_HYDRATED:
                warnings.append(
                    f"Root source '{entry.source_id}' using temporary SAS-hydrated bridge "
                    f"('{entry.sas_hydrated_table}'); permanent acquisition deferred."
                )
                resolutions.append(
                    RootSourceResolution(
                        source_id=entry.source_id,
                        engine=entry.engine,
                        acquisition_state=st,
                        decision="READY_SAS_BRIDGE",
                        resolved_target=entry.sas_hydrated_table,
                        root_parity_passed=entry.root_parity_passed,
                        reason="Temporary Strangler-Fig bridge via SAS-hydrated UC mirror.",
                    )
                )
            elif st == RootAcquisitionState.OWNER_ONLY_HANDOFF:
                msg = (
                    f"Root source '{entry.source_id}' ({entry.engine.value}) requires SAS process-owner handoff "
                    "(promote to UC Volume with Entra ID group grants, or run Individual Databricks Notebook Mode)."
                )
                if strict:
                    blocked.append(entry.source_id)
                    decision = "BLOCKED"
                else:
                    warnings.append(msg)
                    decision = "READY_SAS_BRIDGE"
                resolutions.append(
                    RootSourceResolution(
                        source_id=entry.source_id,
                        engine=entry.engine,
                        acquisition_state=st,
                        decision=decision,
                        resolved_target=entry.databricks_bronze_table or entry.sas_hydrated_table,
                        root_parity_passed=entry.root_parity_passed,
                        reason=msg,
                    )
                )
            else:
                msg = (
                    f"Root source '{entry.source_id}' ({entry.engine.value}) is '{st.value}' — "
                    "map to an existing UC Bronze table or provision ingestion in sources.yaml."
                )
                if strict:
                    blocked.append(entry.source_id)
                    decision = "BLOCKED"
                else:
                    warnings.append(msg)
                    decision = "READY_SAS_BRIDGE"
                resolutions.append(
                    RootSourceResolution(
                        source_id=entry.source_id,
                        engine=entry.engine,
                        acquisition_state=st,
                        decision=decision,
                        resolved_target=entry.sas_hydrated_table,
                        root_parity_passed=entry.root_parity_passed,
                        reason=msg,
                    )
                )

        return RootSourceGateReport(
            unit_id=unit.unit_id,
            passed=len(blocked) == 0,
            strict_mode=strict,
            resolutions=resolutions,
            blocked_sources=blocked,
            warnings=warnings,
        )

    def export_yaml(self, destination: Path) -> Path:
        """Export the discovered Wave -1 root source catalog as a starter `sources.yaml`."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "default_bronze_catalog": self.catalog,
            "default_bronze_schema": self.bronze_schema,
            "default_sas_hydrated_schema": self.sas_hydrated_schema,
            "sources": [
                {
                    "source_id": e.source_id,
                    "engine": e.engine.value,
                    "legacy_ref": e.legacy_ref,
                    "acquisition_state": e.acquisition_state.value,
                    "databricks_bronze_table": e.databricks_bronze_table,
                    "sas_hydrated_table": e.sas_hydrated_table,
                    "adapter_sql": e.adapter_sql,
                    "connector_type": e.connector_type,
                    "owner": e.owner,
                    "cohort": e.cohort,
                    "notes": e.notes,
                }
                for e in self.state.list_root_sources()
            ],
        }
        destination.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
        return destination
