"""Shadow Dual-Run Burn-In Tracker & Autonomic Parity Circuit-Breaker.

Enterprises rarely cut over a SAS table after a single passing run—they require
multi-cycle burn-in (e.g., 14 consecutive business days + 1 month-end close) with
zero unwaived drift, plus instant rollback if a cutover table ever drifts.

This module provides:
1. Durable business-date shadow run tracking (`ShadowRunRecord` in SQLite)
2. Automated `CutoverReadinessVerdict` enforcing consecutive pass & month-end streaks
3. Autonomic Parity Circuit-Breaker: when a `PARITY_CERTIFIED` or `CUTOVER_ACTIVE`
   table fails a parity check, automatically demotes it back to `MIGRATED_SHADOW`,
   reverts active routing to `sas_hydrated.*`, records an audit event, and optionally
   executes a `<1s` Unity Catalog Routing View rollback via Databricks SQL.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

from stratashift.governance.table_registry import (
    TableCutoverRegistry,
    sync_uc_routing_views,
)
from stratashift.models import (
    CutoverReadinessVerdict,
    ParityCertificate,
    ShadowRunRecord,
    SwarmTaskEvent,
    TableCutoverState,
    TableRegistryEntry,
)
from stratashift.parity.spark_parity import DatabricksStatementExecutor
from stratashift.state import StateStore


class ShadowDualRunTracker:
    """Tracks multi-cycle parallel SAS vs. Databricks burn-in and enforces automatic rollback."""

    def __init__(
        self,
        state: StateStore,
        registry: TableCutoverRegistry,
    ) -> None:
        self.state = state
        self.registry = registry

    def record_shadow_run(
        self,
        *,
        legacy_name: str,
        certificate: ParityCertificate,
        business_date: str,
        is_month_end: bool = False,
        auto_circuit_breaker: bool = True,
        execute_uc_rollback: bool = False,
        uc_executor: DatabricksStatementExecutor | None = None,
    ) -> ShadowRunRecord:
        """Record a single business-cycle shadow parity run and fire circuit-breaker on drift."""
        existing = self.state.get_table_entry(legacy_name)
        canonical_name = existing.legacy_name if existing is not None else legacy_name.strip().lower()
        prior_state = existing.state if existing is not None else TableCutoverState.SAS_HYDRATED

        # Always persist the underlying cryptographic ParityCertificate
        self.state.save_certificate(certificate)

        circuit_breaker_triggered = False
        rollback_executed = False

        if not certificate.passed and auto_circuit_breaker and prior_state in (
            TableCutoverState.CUTOVER_ACTIVE,
            TableCutoverState.PARITY_CERTIFIED,
        ):
            circuit_breaker_triggered = True
            note = (
                f"AUTO-CIRCUIT-BREAKER triggered on {business_date} by failing cert "
                f"{certificate.certificate_id} (score={certificate.overall_score:.4f}, "
                f"mismatched_cells={certificate.mismatched_cell_count}). "
                f"Reverted routing from {prior_state.value} -> migrated_shadow (sas_hydrated)."
            )
            if existing is not None:
                reverted = existing.model_copy(
                    update={
                        "state": TableCutoverState.MIGRATED_SHADOW,
                        "last_certificate_id": certificate.certificate_id,
                        "last_verified_at": certificate.verified_at,
                        "notes": note,
                        "updated_at": datetime.now(UTC),
                    }
                )
                self.state.upsert_table_entry(reverted)
            else:
                self.registry.record_parity_result(
                    legacy_name=canonical_name,
                    certificate=certificate,
                )

            self.state.record_event(
                SwarmTaskEvent(
                    agent_role="parity_engine",
                    model="circuit_breaker",
                    unit_id=certificate.unit_id,
                    event_type="circuit_breaker_rollback",
                    message=note,
                    metadata={
                        "legacy_name": canonical_name,
                        "business_date": business_date,
                        "prior_state": prior_state.value,
                        "certificate_id": certificate.certificate_id,
                    },
                )
            )

            if execute_uc_rollback:
                sync_uc_routing_views(self.registry, executor=uc_executor)
                rollback_executed = True
        else:
            self.registry.record_parity_result(
                legacy_name=canonical_name,
                certificate=certificate,
            )

        record = ShadowRunRecord(
            run_id=f"shd_{uuid.uuid4().hex[:10]}",
            legacy_name=canonical_name,
            business_date=business_date.strip(),
            is_month_end=is_month_end,
            certificate_id=certificate.certificate_id,
            passed=certificate.passed,
            overall_score=certificate.overall_score,
            mismatched_cells=certificate.mismatched_cell_count,
            waived_cells=certificate.waived_cell_count,
            row_count_delta=certificate.target_row_count - certificate.legacy_row_count,
            circuit_breaker_triggered=circuit_breaker_triggered,
            rollback_executed=rollback_executed,
            diagnostic_summary=certificate.diagnostic_summary,
        )
        self.state.save_shadow_run(record)
        return record

    def evaluate_cutover_readiness(
        self,
        legacy_name: str,
        *,
        required_consecutive_passes: int = 14,
        required_month_end_passes: int = 1,
    ) -> CutoverReadinessVerdict:
        """Compute trailing clean burn-in streak and month-end passes for a legacy table."""
        entry = self.state.get_table_entry(legacy_name)
        canonical = entry.legacy_name if entry is not None else legacy_name.strip().lower()
        current_state = entry.state if entry is not None else TableCutoverState.SAS_HYDRATED

        runs = self.state.list_shadow_runs(legacy_name=canonical)
        # Deduplicate per business_date keeping the latest re-run for that date
        by_date: dict[str, ShadowRunRecord] = {}
        for r in runs:
            by_date[r.business_date] = r
        ordered = [by_date[d] for d in sorted(by_date)]

        drift_dates = [r.business_date for r in ordered if not r.passed]
        cb_events = sum(1 for r in runs if r.circuit_breaker_triggered)

        # Count consecutive passing business dates from the tail + month-end passes inside that clean streak
        streak = 0
        month_end_passes = 0
        for r in reversed(ordered):
            if not r.passed:
                break
            streak += 1
            if r.is_month_end:
                month_end_passes += 1

        ready = (
            streak >= required_consecutive_passes
            and month_end_passes >= required_month_end_passes
        )
        if ready:
            summary = (
                f"READY FOR CUTOVER: {streak}/{required_consecutive_passes} consecutive passes "
                f"and {month_end_passes}/{required_month_end_passes} month-end close(s) passed."
            )
        else:
            gaps: list[str] = []
            if streak < required_consecutive_passes:
                gaps.append(f"streak {streak}/{required_consecutive_passes}")
            if month_end_passes < required_month_end_passes:
                gaps.append(f"month-end {month_end_passes}/{required_month_end_passes}")
            summary = f"HOLD ({', '.join(gaps)}; drift_dates={len(drift_dates)})."

        return CutoverReadinessVerdict(
            legacy_name=canonical,
            ready_for_cutover=ready,
            consecutive_passes=streak,
            required_consecutive_passes=required_consecutive_passes,
            month_end_passes=month_end_passes,
            required_month_end_passes=required_month_end_passes,
            total_runs=len(ordered),
            recent_drift_dates=drift_dates[-5:],
            current_table_state=current_state,
            circuit_breaker_events=cb_events,
            summary=summary,
        )

    def evaluate_all(
        self,
        *,
        required_consecutive_passes: int = 14,
        required_month_end_passes: int = 1,
    ) -> list[CutoverReadinessVerdict]:
        """Return shadow burn-in readiness verdicts for every tracked table."""
        names = sorted(
            {e.legacy_name for e in self.state.list_table_entries()}
            | {r.legacy_name for r in self.state.list_shadow_runs()}
        )
        return [
            self.evaluate_cutover_readiness(
                name,
                required_consecutive_passes=required_consecutive_passes,
                required_month_end_passes=required_month_end_passes,
            )
            for name in names
        ]

    def promote_if_ready(
        self,
        legacy_name: str,
        *,
        required_consecutive_passes: int = 14,
        required_month_end_passes: int = 1,
        notes: str = "",
        execute_uc_flip: bool = False,
        uc_executor: DatabricksStatementExecutor | None = None,
    ) -> tuple[TableRegistryEntry, CutoverReadinessVerdict, dict[str, Any] | None]:
        """Promote a table to `CUTOVER_ACTIVE` ONLY if it meets shadow burn-in criteria."""
        verdict = self.evaluate_cutover_readiness(
            legacy_name,
            required_consecutive_passes=required_consecutive_passes,
            required_month_end_passes=required_month_end_passes,
        )
        if not verdict.ready_for_cutover:
            raise ValueError(
                f"Refusing to cut over '{verdict.legacy_name}': {verdict.summary}"
            )
        promoted = self.registry.promote_table(
            verdict.legacy_name,
            TableCutoverState.CUTOVER_ACTIVE,
            notes=notes or verdict.summary,
        )
        uc_result = (
            sync_uc_routing_views(self.registry, executor=uc_executor)
            if execute_uc_flip
            else None
        )
        return promoted, verdict, uc_result
