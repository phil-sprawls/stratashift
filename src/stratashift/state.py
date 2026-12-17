"""SQLite-backed durable checkpoint, artifact, certificate, and telemetry store.

Enables long-running enterprise migrations (hundreds or thousands of workflows)
to pause, recover from transient errors, and resume with zero lost work.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from stratashift.models import (
    ArchitectureContract,
    DistilledRule,
    GeneratedArtifact,
    MigrationMetrics,
    MigrationUnit,
    ParityCertificate,
    RootSourceEntry,
    SelfServiceReceipt,
    ShadowRunRecord,
    StatisticalParityCertificate,
    SwarmTaskEvent,
    TableRegistryEntry,
    UnitStatus,
    WavePlan,
)


class StateStore:
    """Durable SQLite persistence layer for a StrataShift migration run."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            yield conn
            conn.commit()
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS metadata (
                    key TEXT PRIMARY KEY,
                    value_json TEXT NOT NULL,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS units (
                    unit_id TEXT PRIMARY KEY,
                    wave_index INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    neon_escalations INTEGER NOT NULL DEFAULT 0,
                    payload_json TEXT NOT NULL,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS artifacts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    unit_id TEXT NOT NULL,
                    attempt_number INTEGER NOT NULL,
                    target_path TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS parity_certificates (
                    certificate_id TEXT PRIMARY KEY,
                    unit_id TEXT NOT NULL,
                    dataset_name TEXT NOT NULL,
                    passed INTEGER NOT NULL,
                    overall_score REAL NOT NULL,
                    payload_json TEXT NOT NULL,
                    verified_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp TEXT NOT NULL,
                    agent_role TEXT NOT NULL,
                    model TEXT NOT NULL,
                    unit_id TEXT,
                    wave_index INTEGER,
                    event_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS table_registry (
                    legacy_name TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    producer_unit_id TEXT,
                    payload_json TEXT NOT NULL,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS root_sources (
                    source_id TEXT PRIMARY KEY,
                    engine TEXT NOT NULL,
                    acquisition_state TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS shadow_runs (
                    run_id TEXT PRIMARY KEY,
                    legacy_name TEXT NOT NULL,
                    business_date TEXT NOT NULL,
                    is_month_end INTEGER NOT NULL DEFAULT 0,
                    passed INTEGER NOT NULL,
                    circuit_breaker_triggered INTEGER NOT NULL DEFAULT 0,
                    payload_json TEXT NOT NULL,
                    recorded_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS distilled_rules (
                    rule_id TEXT PRIMARY KEY,
                    hazard_code TEXT NOT NULL,
                    helper_name TEXT NOT NULL,
                    reuse_count INTEGER NOT NULL DEFAULT 0,
                    payload_json TEXT NOT NULL,
                    updated_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS self_service_receipts (
                    receipt_id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    source_name TEXT NOT NULL,
                    parity_passed INTEGER,
                    payload_json TEXT NOT NULL,
                    recorded_at TEXT DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS statistical_parity_certificates (
                    certificate_id TEXT PRIMARY KEY,
                    unit_id TEXT NOT NULL,
                    dataset_name TEXT NOT NULL,
                    proc_family TEXT NOT NULL,
                    passed INTEGER NOT NULL,
                    overall_score REAL NOT NULL,
                    payload_json TEXT NOT NULL,
                    verified_at TEXT DEFAULT CURRENT_TIMESTAMP
                );
                """
            )

    def save_wave_plan(self, plan: WavePlan) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO metadata (key, value_json, updated_at)
                VALUES ('wave_plan', ?, CURRENT_TIMESTAMP)
                ON CONFLICT(key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (plan.model_dump_json(),),
            )
            for unit in plan.units:
                existing_row = conn.execute(
                    "SELECT payload_json FROM units WHERE unit_id = ?",
                    (unit.unit_id,),
                ).fetchone()
                if existing_row is not None:
                    prev = MigrationUnit.model_validate_json(existing_row["payload_json"])
                    unit_to_store = unit.model_copy(
                        update={
                            "status": prev.status,
                            "attempts": prev.attempts,
                            "neon_escalations": prev.neon_escalations,
                            "last_error": prev.last_error,
                        }
                    )
                else:
                    unit_to_store = unit

                conn.execute(
                    """
                    INSERT INTO units (unit_id, wave_index, status, attempts, neon_escalations, payload_json)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(unit_id) DO UPDATE SET
                        wave_index = excluded.wave_index,
                        status = excluded.status,
                        attempts = excluded.attempts,
                        neon_escalations = excluded.neon_escalations,
                        payload_json = excluded.payload_json,
                        updated_at = CURRENT_TIMESTAMP
                    """,
                    (
                        unit_to_store.unit_id,
                        unit_to_store.wave_index,
                        unit_to_store.status.value,
                        unit_to_store.attempts,
                        unit_to_store.neon_escalations,
                        unit_to_store.model_dump_json(),
                    ),
                )

    def load_wave_plan(self) -> WavePlan | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT value_json FROM metadata WHERE key = 'wave_plan'"
            ).fetchone()
            if not row:
                return None
            plan = WavePlan.model_validate_json(row["value_json"])
            stored_units = {u.unit_id: u for u in self.list_units()}
            plan.units = [stored_units.get(u.unit_id, u) for u in plan.units]
            return plan

    def save_contract(self, contract: ArchitectureContract) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO metadata (key, value_json, updated_at)
                VALUES ('architecture_contract', ?, CURRENT_TIMESTAMP)
                ON CONFLICT(key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (contract.model_dump_json(),),
            )

    def load_contract(self) -> ArchitectureContract | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT value_json FROM metadata WHERE key = 'architecture_contract'"
            ).fetchone()
            return ArchitectureContract.model_validate_json(row["value_json"]) if row else None

    def upsert_unit(self, unit: MigrationUnit) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO units (unit_id, wave_index, status, attempts, neon_escalations, payload_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(unit_id) DO UPDATE SET
                    wave_index = excluded.wave_index,
                    status = excluded.status,
                    attempts = excluded.attempts,
                    neon_escalations = excluded.neon_escalations,
                    payload_json = excluded.payload_json,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    unit.unit_id,
                    unit.wave_index,
                    unit.status.value,
                    unit.attempts,
                    unit.neon_escalations,
                    unit.model_dump_json(),
                ),
            )

    def get_unit(self, unit_id: str) -> MigrationUnit | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT payload_json FROM units WHERE unit_id = ?", (unit_id,)
            ).fetchone()
            return MigrationUnit.model_validate_json(row["payload_json"]) if row else None

    def list_units(self) -> list[MigrationUnit]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM units ORDER BY wave_index ASC, unit_id ASC"
            ).fetchall()
            return [MigrationUnit.model_validate_json(r["payload_json"]) for r in rows]

    def update_unit_status(
        self,
        unit_id: str,
        status: UnitStatus,
        *,
        attempts: int | None = None,
        neon_escalations: int | None = None,
        last_error: str | None = None,
    ) -> MigrationUnit | None:
        unit = self.get_unit(unit_id)
        if unit is None:
            return None
        unit.status = status
        if attempts is not None:
            unit.attempts = attempts
        if neon_escalations is not None:
            unit.neon_escalations = neon_escalations
        if last_error is not None:
            unit.last_error = last_error
        elif status == UnitStatus.PARITY_VERIFIED:
            unit.last_error = None
        self.upsert_unit(unit)
        return unit

    def save_artifact(self, artifact: GeneratedArtifact) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO artifacts (unit_id, attempt_number, target_path, payload_json)
                VALUES (?, ?, ?, ?)
                """,
                (
                    artifact.unit_id,
                    artifact.attempt_number,
                    artifact.target_path,
                    artifact.model_dump_json(),
                ),
            )

    def get_latest_artifact(self, unit_id: str) -> GeneratedArtifact | None:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT payload_json FROM artifacts
                WHERE unit_id = ?
                ORDER BY id DESC LIMIT 1
                """,
                (unit_id,),
            ).fetchone()
            return GeneratedArtifact.model_validate_json(row["payload_json"]) if row else None

    def save_certificate(self, cert: ParityCertificate) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO parity_certificates (
                    certificate_id, unit_id, dataset_name, passed, overall_score, payload_json
                )
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(certificate_id) DO UPDATE SET
                    passed = excluded.passed,
                    overall_score = excluded.overall_score,
                    payload_json = excluded.payload_json,
                    verified_at = CURRENT_TIMESTAMP
                """,
                (
                    cert.certificate_id,
                    cert.unit_id,
                    cert.dataset_name,
                    1 if cert.passed else 0,
                    cert.overall_score,
                    cert.model_dump_json(),
                ),
            )

    def list_certificates(self, unit_id: str | None = None) -> list[ParityCertificate]:
        with self._connect() as conn:
            if unit_id:
                rows = conn.execute(
                    "SELECT payload_json FROM parity_certificates WHERE unit_id = ? ORDER BY verified_at DESC",
                    (unit_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT payload_json FROM parity_certificates ORDER BY unit_id ASC, dataset_name ASC"
                ).fetchall()
            return [ParityCertificate.model_validate_json(r["payload_json"]) for r in rows]

    def record_event(self, event: SwarmTaskEvent) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO events (timestamp, agent_role, model, unit_id, wave_index, event_type, payload_json)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event.timestamp.isoformat(),
                    event.agent_role,
                    event.model,
                    event.unit_id,
                    event.wave_index,
                    event.event_type,
                    event.model_dump_json(),
                ),
            )

    def list_events(self, limit: int = 200) -> list[SwarmTaskEvent]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM events ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [SwarmTaskEvent.model_validate_json(r["payload_json"]) for r in reversed(rows)]

    def save_metrics(self, metrics: MigrationMetrics) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO metadata (key, value_json, updated_at)
                VALUES ('latest_metrics', ?, CURRENT_TIMESTAMP)
                ON CONFLICT(key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (metrics.model_dump_json(),),
            )

    def load_metrics(self) -> MigrationMetrics | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT value_json FROM metadata WHERE key = 'latest_metrics'"
            ).fetchone()
            return MigrationMetrics.model_validate_json(row["value_json"]) if row else None

    def upsert_table_entry(self, entry: TableRegistryEntry) -> None:
        key = entry.legacy_name.strip().lower()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO table_registry (legacy_name, state, producer_unit_id, payload_json, updated_at)
                VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(legacy_name) DO UPDATE SET
                    state = excluded.state,
                    producer_unit_id = excluded.producer_unit_id,
                    payload_json = excluded.payload_json,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    key,
                    entry.state.value,
                    entry.producer_unit_id,
                    entry.model_dump_json(),
                ),
            )

    def get_table_entry(self, legacy_name: str) -> TableRegistryEntry | None:
        key = legacy_name.strip().lower()
        with self._connect() as conn:
            row = conn.execute(
                "SELECT payload_json FROM table_registry WHERE legacy_name = ?",
                (key,),
            ).fetchone()
            if row is not None:
                return TableRegistryEntry.model_validate_json(row["payload_json"])
            short = key.split(".")[-1]
            rows = conn.execute(
                "SELECT payload_json FROM table_registry WHERE legacy_name LIKE ?",
                (f"%.{short}",),
            ).fetchall()
            if len(rows) == 1:
                return TableRegistryEntry.model_validate_json(rows[0]["payload_json"])
            return None

    def list_table_entries(self) -> list[TableRegistryEntry]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM table_registry ORDER BY legacy_name ASC"
            ).fetchall()
            return [TableRegistryEntry.model_validate_json(r["payload_json"]) for r in rows]

    # ------------------------------------------------------------------
    # v0.4.0 Wave -1 Root Source Catalog & Shadow Dual-Run Persistence
    # ------------------------------------------------------------------

    def upsert_root_source(self, entry: RootSourceEntry) -> None:
        key = entry.source_id.strip().lower()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO root_sources (source_id, engine, acquisition_state, payload_json, updated_at)
                VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(source_id) DO UPDATE SET
                    engine = excluded.engine,
                    acquisition_state = excluded.acquisition_state,
                    payload_json = excluded.payload_json,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    key,
                    entry.engine.value,
                    entry.acquisition_state.value,
                    entry.model_dump_json(),
                ),
            )

    def get_root_source(self, source_id: str) -> RootSourceEntry | None:
        key = source_id.strip().lower()
        with self._connect() as conn:
            row = conn.execute(
                "SELECT payload_json FROM root_sources WHERE source_id = ?",
                (key,),
            ).fetchone()
            if row is not None:
                return RootSourceEntry.model_validate_json(row["payload_json"])
            # Fallback match by suffix/legacy_ref
            rows = conn.execute(
                "SELECT payload_json FROM root_sources WHERE source_id LIKE ?",
                (f"%:{key}",),
            ).fetchall()
            if len(rows) == 1:
                return RootSourceEntry.model_validate_json(rows[0]["payload_json"])
            return None

    def list_root_sources(self) -> list[RootSourceEntry]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM root_sources ORDER BY source_id ASC"
            ).fetchall()
            return [RootSourceEntry.model_validate_json(r["payload_json"]) for r in rows]

    def save_shadow_run(self, record: ShadowRunRecord) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO shadow_runs (
                    run_id, legacy_name, business_date, is_month_end, passed,
                    circuit_breaker_triggered, payload_json, recorded_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(run_id) DO UPDATE SET
                    passed = excluded.passed,
                    circuit_breaker_triggered = excluded.circuit_breaker_triggered,
                    payload_json = excluded.payload_json,
                    recorded_at = CURRENT_TIMESTAMP
                """,
                (
                    record.run_id,
                    record.legacy_name.strip().lower(),
                    record.business_date,
                    1 if record.is_month_end else 0,
                    1 if record.passed else 0,
                    1 if record.circuit_breaker_triggered else 0,
                    record.model_dump_json(),
                ),
            )

    def list_shadow_runs(self, legacy_name: str | None = None) -> list[ShadowRunRecord]:
        with self._connect() as conn:
            if legacy_name:
                rows = conn.execute(
                    """
                    SELECT payload_json FROM shadow_runs
                    WHERE legacy_name = ?
                    ORDER BY business_date ASC, recorded_at ASC
                    """,
                    (legacy_name.strip().lower(),),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT payload_json FROM shadow_runs ORDER BY legacy_name ASC, business_date ASC, recorded_at ASC"
                ).fetchall()
            return [ShadowRunRecord.model_validate_json(r["payload_json"]) for r in rows]

    # ------------------------------------------------------------------
    # v0.6.0 Distilled Deterministic Rules Persistence
    # ------------------------------------------------------------------

    def upsert_distilled_rule(self, rule: DistilledRule) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO distilled_rules (rule_id, hazard_code, helper_name, reuse_count, payload_json, updated_at)
                VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(rule_id) DO UPDATE SET
                    hazard_code = excluded.hazard_code,
                    helper_name = excluded.helper_name,
                    reuse_count = excluded.reuse_count,
                    payload_json = excluded.payload_json,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (
                    rule.rule_id,
                    rule.hazard_code,
                    rule.helper_name,
                    rule.reuse_count,
                    rule.model_dump_json(),
                ),
            )

    def list_distilled_rules(self) -> list[DistilledRule]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM distilled_rules ORDER BY reuse_count DESC, rule_id ASC"
            ).fetchall()
            return [DistilledRule.model_validate_json(r["payload_json"]) for r in rows]

    # ------------------------------------------------------------------
    # v0.7.0 Privacy-Preserving Self-Service Receipts (Metadata-Only)
    # ------------------------------------------------------------------

    def save_self_service_receipt(self, receipt: SelfServiceReceipt) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO self_service_receipts (
                    receipt_id, user_id, source_name, parity_passed, payload_json, recorded_at
                )
                VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(receipt_id) DO UPDATE SET
                    parity_passed = excluded.parity_passed,
                    payload_json = excluded.payload_json,
                    recorded_at = CURRENT_TIMESTAMP
                """,
                (
                    receipt.receipt_id,
                    receipt.user_id,
                    receipt.source_name,
                    None if receipt.parity_passed is None else (1 if receipt.parity_passed else 0),
                    receipt.model_dump_json(),
                ),
            )

    def list_self_service_receipts(self) -> list[SelfServiceReceipt]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT payload_json FROM self_service_receipts ORDER BY recorded_at DESC, receipt_id ASC"
            ).fetchall()
            return [SelfServiceReceipt.model_validate_json(r["payload_json"]) for r in rows]

    # ------------------------------------------------------------------
    # v0.8.0 Tier-C Statistical Parity Certificates Persistence
    # ------------------------------------------------------------------

    def save_stat_certificate(self, cert: StatisticalParityCertificate) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO statistical_parity_certificates (
                    certificate_id, unit_id, dataset_name, proc_family,
                    passed, overall_score, payload_json, verified_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(certificate_id) DO UPDATE SET
                    passed = excluded.passed,
                    overall_score = excluded.overall_score,
                    payload_json = excluded.payload_json,
                    verified_at = CURRENT_TIMESTAMP
                """,
                (
                    cert.certificate_id,
                    cert.unit_id,
                    cert.dataset_name,
                    cert.proc_family,
                    1 if cert.passed else 0,
                    cert.overall_score,
                    cert.model_dump_json(),
                ),
            )

    def list_stat_certificates(self, unit_id: str | None = None) -> list[StatisticalParityCertificate]:
        with self._connect() as conn:
            if unit_id:
                rows = conn.execute(
                    "SELECT payload_json FROM statistical_parity_certificates WHERE unit_id = ? ORDER BY verified_at DESC",
                    (unit_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT payload_json FROM statistical_parity_certificates ORDER BY verified_at DESC, certificate_id ASC"
                ).fetchall()
            return [StatisticalParityCertificate.model_validate_json(r["payload_json"]) for r in rows]

    def export_audit_bundle(self, destination: Path) -> Path:
        """Export the full migration state, root sources, table registry, shadow runs, distilled rules, receipts, stat & deterministic certificates & events."""
        destination.parent.mkdir(parents=True, exist_ok=True)
        plan = self.load_wave_plan()
        contract = self.load_contract()
        metrics = self.load_metrics()
        bundle = {
            "wave_plan": plan.model_dump(mode="json") if plan else None,
            "architecture_contract": contract.model_dump(mode="json") if contract else None,
            "metrics": metrics.model_dump(mode="json") if metrics else None,
            "units": [u.model_dump(mode="json") for u in self.list_units()],
            "root_sources": [r.model_dump(mode="json") for r in self.list_root_sources()],
            "table_registry": [t.model_dump(mode="json") for t in self.list_table_entries()],
            "shadow_runs": [s.model_dump(mode="json") for s in self.list_shadow_runs()],
            "distilled_rules": [d.model_dump(mode="json") for d in self.list_distilled_rules()],
            "self_service_receipts": [
                s.model_dump(mode="json") for s in self.list_self_service_receipts()
            ],
            "certificates": [c.model_dump(mode="json") for c in self.list_certificates()],
            "statistical_parity_certificates": [
                sc.model_dump(mode="json") for sc in self.list_stat_certificates()
            ],
            "events": [e.model_dump(mode="json") for e in self.list_events(limit=1000)],
        }
        destination.write_text(json.dumps(bundle, indent=2), encoding="utf-8")
        return destination
