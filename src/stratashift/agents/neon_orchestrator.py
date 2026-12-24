"""Gemini 4 Neon Primary Orchestrator managing swarms of Hydrogen subagents.

Responsibilities of Neon (`gemini-4-neon`):
1. Global Architecture Contract: Synthesizes the entire legacy DAG, macro libraries,
   custom formats, and semantic hazards inside its 1M context window to design one
   cohesive target blueprint (Unity Catalog mappings + shared compatibility helpers).
2. Topological Wave Scheduling: Dispatches independent units in each wave concurrently
   across a bounded swarm of Gemini 4 Hydrogen subagents (`max_parallel_workers`).
3. Deep Escalation Debugging (`thinking_level="xhigh"`): When a Hydrogen worker
   cannot resolve a subtle semantic parity diff, Neon takes over, performs deep root-cause
   analysis, issues a corrected artifact, and re-runs the parity proof engine.
4. Resumability & Telemetry: Persists every wave, artifact, certificate, and token metric
   to SQLite so enterprise migrations are fully auditable and resumable.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Callable
from pathlib import Path

from stratashift.agents.gemini_runtime import (
    AgentBackend,
    estimate_cost_usd,
    extract_code_block,
    extract_code_from_payload,
    extract_json_payload,
)
from stratashift.agents.hydrogen_worker import EscalationPacket, HydrogenWorker, WorkerOutcome
from stratashift.agents.rule_distiller import RuleDistiller
from stratashift.agents.tools import WorkspaceToolbelt
from stratashift.compat.precompiler import SASDeterministicPrecompiler
from stratashift.config import MigrationConfig
from stratashift.models import (
    ArchitectureContract,
    GeneratedArtifact,
    MigrationMetrics,
    MigrationUnit,
    ParityCertificate,
    SwarmTaskEvent,
    UnitStatus,
    WavePlan,
    utc_now,
)
from stratashift.parity.verifier import (
    Verifier,
    resolve_verifier,
    sanitize_certificate_for_prompt,
)
from stratashift.plugins.base import SourcePlugin, TargetPlugin
from stratashift.state import StateStore

ProgressCallback = Callable[[str], None]


NEON_ARCHITECT_PROMPT = """You are Gemini 4 Neon, the Principal Data Migration Architect orchestrating StrataShift.
You manage a swarm of Gemini 4 Hydrogen subagents that will migrate legacy workflows in parallel waves.

Before any Hydrogen worker writes code, you MUST establish a single, rock-solid ArchitectureContract:
1. Define Unity Catalog / target table mappings for all legacy datasets.
2. Write the shared compatibility Python module (`shared/sas_compat.py`) containing all shared
   PROC FORMAT value maps, %MACRO equivalents, SAS date helpers, and missing-value rules.
3. Enumerate strict semantic invariants that EVERY Hydrogen worker must obey.

Respond ONLY with a valid JSON object matching:
{
  "naming_conventions": {"catalog": "...", "bronze_schema": "...", "silver_schema": "...", "gold_schema": "..."},
  "shared_utilities_module": "shared/sas_compat.py",
  "shared_utilities_code": "<complete Python module code>",
  "semantic_rules": ["..."],
  "table_mapping": {"legacy.table": "catalog.schema.table"},
  "wave_notes": {"0": "..."}
}
"""

NEON_ESCALATION_PROMPT = """You are Gemini 4 Neon performing an XHIGH-depth escalation debug.
A Gemini 4 Hydrogen subagent failed to reach 100% data parity after multiple attempts.

Analyze the exact parity certificate diffs (row counts, missing/extra keys, column profile diffs,
cell-level value mismatches) against the original legacy code and the broken migrated code.
Identify subtle legacy platform semantics (e.g., SAS missing '.' < -inf, PROC SORT NODUPKEY
keeping FIRST row, SAS MERGE overwrite semantics, BY-group RETAIN reset timing, INTCK boundary
counting, banker's rounding vs half-up).

Return ONLY a valid JSON object with the fully fixed module:
{
  "root_cause": "<concise root-cause diagnosis>",
  "code": "<complete fixed Python module source>",
  "test_code": "<updated pytest module source>",
  "translation_notes": ["..."],
  "hazards_addressed": ["..."]
}
"""


class NeonOrchestrator:
    """Primary Gemini 4 Neon orchestrator coordinating parallel Hydrogen subagent swarms."""

    def __init__(
        self,
        *,
        config: MigrationConfig,
        source_plugin: SourcePlugin,
        target_plugin: TargetPlugin,
        backend: AgentBackend,
        state: StateStore,
        on_progress: ProgressCallback | None = None,
    ) -> None:
        self.config = config
        self.source_plugin = source_plugin
        self.target_plugin = target_plugin
        self.backend = backend
        self.state = state
        self.on_progress = on_progress or (lambda _msg: None)

        self.toolbelt = WorkspaceToolbelt(
            source_dir=config.source_dir,
            output_dir=config.output_dir,
            golden_inputs_dir=config.golden_inputs_dir,
            golden_baselines_dir=config.golden_baselines_dir,
            share_data_samples=config.models.share_data_samples,
        )
        self.verifier: Verifier = resolve_verifier(config)

    def _emit(self, message: str) -> None:
        self.on_progress(message)

    async def design_architecture_contract(self, plan: WavePlan) -> ArchitectureContract:
        """Phase 1: Neon inspects the entire estate and authors the ArchitectureContract."""
        self._emit(
            f"[Neon/{self.config.models.primary_model}] Designing global ArchitectureContract "
            f"for {len(plan.units)} units across {len(plan.waves)} waves..."
        )

        # Gather macro/format library source contents so Neon sees all shared definitions upfront
        shared_snippets: list[str] = []
        all_outputs: list[str] = []
        for u in plan.units:
            all_outputs.extend(u.outputs_written)
            if u.unit_type == "macro_library" or u.macros_defined or u.formats_defined:
                txt = Path(u.absolute_path).read_text(encoding="utf-8", errors="replace")
                shared_snippets.append(f"### {u.source_path}\n```sas\n{txt}\n```")

        hazard_summary = [
            {
                "unit_id": u.unit_id,
                "hazards": [h.code for h in u.hazards],
                "inputs": u.inputs_read,
                "outputs": u.outputs_written,
            }
            for u in plan.units
        ]

        prompt = (
            f"## Project: {plan.project_name} ({plan.source_platform} -> {plan.target_platform})\n"
            f"- Databricks catalog: `{self.config.databricks.catalog}`\n"
            f"- Schemas: bronze=`{self.config.databricks.bronze_schema}`, "
            f"silver=`{self.config.databricks.silver_schema}`, "
            f"gold=`{self.config.databricks.gold_schema}`\n"
            f"- Waves: {json.dumps(plan.waves)}\n\n"
            f"## Discovered Units & Hazards\n```json\n{json.dumps(hazard_summary, indent=2)}\n```\n\n"
            f"## Shared Macro / Format Libraries\n"
            + ("\n\n".join(shared_snippets) if shared_snippets else "None.")
            + "\n\nReturn ONLY the ArchitectureContract JSON."
        )

        response = await self.backend.run_agent(
            model=self.config.models.primary_model,
            thinking_level=self.config.models.primary_thinking_level,
            system_instruction=NEON_ARCHITECT_PROMPT,
            prompt=prompt,
            tools=None,
            max_turns=2,
            context={
                "role": "neon_architecture_contract",
                "catalog": self.config.databricks.catalog,
                "bronze_schema": self.config.databricks.bronze_schema,
                "silver_schema": self.config.databricks.silver_schema,
                "gold_schema": self.config.databricks.gold_schema,
                "all_outputs": all_outputs,
            },
        )

        try:
            data = extract_json_payload(response.text)
        except ValueError:
            # Deterministic fallback contract so non-JSON model replies never crash Phase 1
            data = {
                "naming_conventions": {
                    "catalog": self.config.databricks.catalog,
                    "bronze_schema": self.config.databricks.bronze_schema,
                    "silver_schema": self.config.databricks.silver_schema,
                    "gold_schema": self.config.databricks.gold_schema,
                },
                "shared_utilities_module": "shared/sas_compat.py",
                "shared_utilities_code": "",
                "semantic_rules": [
                    "Treat SAS missing values ('.', '._', '.A'-'.Z') explicitly.",
                    "Preserve deterministic PROC SORT NODUPKEY first-row semantics.",
                    "Preserve SAS MERGE IN= join and column-overwrite semantics.",
                ],
                "table_mapping": {
                    ds: f"{self.config.databricks.catalog}.{self.config.databricks.silver_schema}.{ds.split('.')[-1].lower()}"
                    for ds in all_outputs
                },
                "wave_notes": {},
            }
        wave_notes = {int(k): str(v) for k, v in (data.get("wave_notes") or {}).items()}
        contract = ArchitectureContract(
            created_by_model=response.model,
            target_platform=plan.target_platform,
            naming_conventions=data.get("naming_conventions") or {},
            shared_utilities_module=str(
                data.get("shared_utilities_module") or "shared/sas_compat.py"
            ),
            shared_utilities_code=str(data.get("shared_utilities_code") or ""),
            semantic_rules=[str(r) for r in (data.get("semantic_rules") or [])],
            table_mapping=data.get("table_mapping") or {},
            wave_notes=wave_notes,
        )

        # Write shared utility module so every Hydrogen worker can import it immediately
        if contract.shared_utilities_code:
            shared_path = self.config.output_dir / contract.shared_utilities_module
            shared_path.parent.mkdir(parents=True, exist_ok=True)
            (shared_path.parent / "__init__.py").touch(exist_ok=True)
            shared_path.write_text(contract.shared_utilities_code, encoding="utf-8")

        self.state.save_contract(contract)
        self.state.record_event(
            SwarmTaskEvent(
                agent_role="neon_orchestrator",
                model=response.model,
                event_type="architecture_contract_created",
                message=f"Created ArchitectureContract with {len(contract.table_mapping)} table mappings and {len(contract.semantic_rules)} invariants.",
                duration_ms=response.duration_ms,
                input_tokens=response.input_tokens,
                output_tokens=response.output_tokens,
            )
        )
        return contract

    async def _verify_unit_adapter(
        self,
        unit: MigrationUnit,
        artifact: GeneratedArtifact,
    ) -> list[ParityCertificate]:
        """Execute migrated artifact and run multi-tier parity proof via configured Verifier."""
        if asyncio.iscoroutinefunction(self.verifier.verify):
            certs = await self.verifier.verify(unit, artifact.code)
        else:
            certs = await asyncio.to_thread(
                self.verifier.verify,
                unit,
                artifact.code,
            )
        return list(certs)

    async def _resolve_escalation_with_neon(
        self,
        packet: EscalationPacket,
        contract: ArchitectureContract,
        worker: HydrogenWorker,
    ) -> tuple[UnitStatus, GeneratedArtifact, list[ParityCertificate], int, int, int]:
        """Phase 3: Gemini 4 Neon (xhigh) takes over a stubborn parity mismatch."""
        unit = packet.unit
        source_code = Path(unit.absolute_path).read_text(encoding="utf-8", errors="replace")
        total_in = 0
        total_out = 0
        escalations_used = 0
        latest_artifact = packet.latest_artifact
        latest_certs = packet.certificates

        for esc_round in range(1, self.config.swarm.max_neon_escalations + 1):
            escalations_used = esc_round
            self._emit(
                f"  [Neon Escalation #{esc_round} | xhigh] Debugging `{unit.unit_id}`: "
                f"{packet.failure_summary[:120]}"
            )
            diag_payload = [
                sanitize_certificate_for_prompt(
                    c,
                    share_data_samples=self.config.models.share_data_samples,
                    key_columns=self.config.dataset_keys.get(c.dataset_name),
                )
                for c in latest_certs
                if not c.passed
            ]

            prompt = (
                f"## Escalated Unit: `{unit.unit_id}` (`{unit.source_path}`)\n"
                f"Escalation round: {esc_round}/{self.config.swarm.max_neon_escalations}\n\n"
                f"## Parity Failure Evidence\n```json\n{json.dumps(diag_payload, indent=2)}\n```\n\n"
                f"## Failing Migrated Code\n```python\n{latest_artifact.code}\n```\n\n"
                f"## Original Legacy Source\n```sas\n{source_code}\n```\n\n"
                f"## Shared Utilities Module: `{contract.shared_utilities_module}`\n"
                "Diagnose the exact semantic root cause and return ONLY the JSON fix."
            )

            response = await self.backend.run_agent(
                model=self.config.models.primary_model,
                thinking_level=self.config.models.escalation_thinking_level,
                system_instruction=NEON_ESCALATION_PROMPT,
                prompt=prompt,
                tools=self.toolbelt.build_tools(),
                max_turns=self.config.swarm.max_tool_turns_per_agent,
                context={
                    "role": "neon_escalation",
                    "unit_id": unit.unit_id,
                    "outputs_written": unit.outputs_written,
                    "hazard_codes": [h.code for h in unit.hazards],
                },
            )
            total_in += response.input_tokens
            total_out += response.output_tokens

            try:
                data = extract_json_payload(response.text)
                fixed_code, extracted_tests = extract_code_from_payload(
                    data, fallback_text=response.text
                )
                fixed_tests = extracted_tests or latest_artifact.test_code
                root_cause = str(data.get("root_cause", "Resolved semantic discrepancy."))
                raw_notes = data.get("translation_notes") or data.get("notes") or []
                notes = [raw_notes] if isinstance(raw_notes, str) else [str(n) for n in raw_notes]
                notes.insert(0, f"Neon root cause: {root_cause}")
            except ValueError:
                candidate = extract_code_block(response.text, language="python").strip()
                fixed_code = (
                    ""
                    if candidate.startswith("```")
                    or (candidate.startswith("{") and candidate.endswith("}"))
                    else candidate
                )
                fixed_tests = latest_artifact.test_code
                notes = ["Neon escalation code block fix."]

            # Never wipe out a valid target module on disk if the model wrote via tools or returned empty text
            disk_target = self.config.output_dir / latest_artifact.target_path
            if not fixed_code:
                if disk_target.exists() and disk_target.read_text(encoding="utf-8").strip():
                    fixed_code = disk_target.read_text(encoding="utf-8")
                else:
                    fixed_code = latest_artifact.code
            else:
                fixed_code = fixed_code + "\n"

            latest_artifact = GeneratedArtifact(
                unit_id=unit.unit_id,
                target_path=latest_artifact.target_path,
                test_path=latest_artifact.test_path,
                language="python",
                code=fixed_code,
                test_code=fixed_tests,
                translation_notes=notes,
                hazards_addressed=[h.code for h in unit.hazards],
                produced_by_model=response.model,
                attempt_number=packet.attempts_made + esc_round,
            )
            worker.write_artifact_files(latest_artifact)
            self.state.save_artifact(latest_artifact)

            self.state.record_event(
                SwarmTaskEvent(
                    agent_role="neon_orchestrator",
                    model=response.model,
                    unit_id=unit.unit_id,
                    wave_index=unit.wave_index,
                    event_type="neon_escalation_patch",
                    message=notes[0] if notes else "Applied Neon escalation patch.",
                    duration_ms=response.duration_ms,
                    input_tokens=response.input_tokens,
                    output_tokens=response.output_tokens,
                )
            )

            try:
                latest_certs = await self._verify_unit_adapter(unit, latest_artifact)
            except Exception as exc:  # noqa: BLE001
                latest_certs = [
                    ParityCertificate(
                        certificate_id=f"cert_err_{unit.unit_id}_esc{esc_round}",
                        unit_id=unit.unit_id,
                        dataset_name=unit.outputs_written[0] if unit.outputs_written else unit.unit_id,
                        passed=False,
                        overall_score=0.0,
                        diagnostic_summary=f"Execution error during escalation parity run: {type(exc).__name__}: {exc}",
                    )
                ]
            for cert in latest_certs:
                self.state.save_certificate(cert)

            if all(c.passed for c in latest_certs):
                self.state.update_unit_status(
                    unit.unit_id,
                    UnitStatus.PARITY_VERIFIED,
                    attempts=latest_artifact.attempt_number,
                    neon_escalations=escalations_used,
                )
                return (
                    UnitStatus.PARITY_VERIFIED,
                    latest_artifact,
                    latest_certs,
                    escalations_used,
                    total_in,
                    total_out,
                )

        err_msg = "; ".join(
            f"{c.dataset_name}: {c.diagnostic_summary}" for c in latest_certs if not c.passed
        )
        self.state.update_unit_status(
            unit.unit_id,
            UnitStatus.FAILED,
            attempts=latest_artifact.attempt_number,
            neon_escalations=escalations_used,
            last_error=err_msg,
        )
        return (
            UnitStatus.FAILED,
            latest_artifact,
            latest_certs,
            escalations_used,
            total_in,
            total_out,
        )

    async def run_migration(
        self,
        plan: WavePlan,
        *,
        resume: bool = False,
        strict_upstream: bool = False,
    ) -> MigrationMetrics:
        """Execute the full autonomous migration across all topological waves."""
        run_started = time.perf_counter()
        metrics = MigrationMetrics(
            run_id=f"run_{uuid.uuid4().hex[:10]}",
            project_name=plan.project_name,
            total_units=len(plan.units),
        )

        self.config.output_dir.mkdir(parents=True, exist_ok=True)
        self.state.save_wave_plan(plan)

        # Phase 1: Architecture Contract (reuse on resume if present)
        contract = self.state.load_contract() if resume else None
        if contract is None:
            contract = await self.design_architecture_contract(plan)
            metrics.neon_calls += 1
            for ev in self.state.list_events(limit=10):
                if ev.event_type == "architecture_contract_created":
                    metrics.neon_input_tokens += ev.input_tokens
                    metrics.neon_output_tokens += ev.output_tokens
                    break

        from stratashift.governance.table_registry import TableCutoverRegistry

        table_registry = TableCutoverRegistry(
            self.state,
            catalog=self.config.databricks.catalog,
            silver_schema=self.config.databricks.silver_schema,
            gold_schema=self.config.databricks.gold_schema,
        )
        table_registry.seed_from_wave_plan(plan, table_mapping=contract.table_mapping)

        def _record_unit_certificates(uid: str, certs: list[ParityCertificate]) -> None:
            unit_obj = unit_map[uid]
            for cert in certs:
                if cert.dataset_name == "(library_module)":
                    continue
                # Match against canonical legacy output name if present
                matched_legacy = next(
                    (
                        out_ds
                        for out_ds in unit_obj.outputs_written
                        if out_ds.split(".")[-1].lower() == cert.dataset_name.split(".")[-1].lower()
                    ),
                    cert.dataset_name,
                )
                table_registry.record_parity_result(
                    legacy_name=matched_legacy,
                    certificate=cert,
                    producer_unit_id=uid,
                )

        unit_map: dict[str, MigrationUnit] = {u.unit_id: u for u in plan.units}
        target_instructions = self.target_plugin.render_target_guidelines(self.config)
        sem = asyncio.Semaphore(self.config.swarm.max_parallel_workers)

        async def _dispatch_hydrogen(unit: MigrationUnit) -> WorkerOutcome:
            async with sem:
                self._emit(
                    f"  [Hydrogen/{self.config.models.worker_model}] Migrating `{unit.unit_id}` "
                    f"(wave {unit.wave_index}, complexity {unit.complexity_score:.1f})..."
                )
                worker = HydrogenWorker(
                    config=self.config,
                    backend=self.backend,
                    state=self.state,
                    toolbelt=self.toolbelt,
                    verify_unit=self._verify_unit_adapter,
                    target_instructions=target_instructions,
                )
                return await worker.execute_unit(unit, contract)

        # Phase 2 & 3: Topological wave-by-wave parallel Hydrogen swarms + Neon escalation
        for wave_idx, wave_unit_ids in enumerate(plan.waves):
            self._emit(
                f"\n[Wave {wave_idx}/{len(plan.waves) - 1}] Dispatching {len(wave_unit_ids)} "
                f"unit(s) to Hydrogen swarm (max concurrency={self.config.swarm.max_parallel_workers})..."
            )
            pending_units: list[MigrationUnit] = []
            for uid in wave_unit_ids:
                existing = self.state.get_unit(uid)
                if resume and existing and existing.status == UnitStatus.PARITY_VERIFIED:
                    self._emit(f"  [Skip/Resume] `{uid}` already parity-verified.")
                    certs = sorted(
                        self.state.list_certificates(unit_id=uid),
                        key=lambda c: (c.verified_at, 1 if c.passed else 0),
                        reverse=True,
                    )
                    latest_by_ds: dict[str, ParityCertificate] = {}
                    for c in certs:
                        short_ds = c.dataset_name.split(".")[-1].lower()
                        latest_by_ds.setdefault(short_ds, c)
                    _record_unit_certificates(uid, list(latest_by_ds.values()))
                    metrics.units_verified += 1
                    continue
                unit_obj = unit_map[uid]
                gate = table_registry.check_upstream_parity_gate(unit_obj, strict=strict_upstream)
                for warn in gate.warnings:
                    self._emit(f"  [Upstream Gate] {uid}: {warn}")
                if not gate.passed:
                    err = f"Blocked by strict upstream parity gate: {', '.join(gate.blocked_tables)}"
                    self._emit(f"  [BLOCKED] `{uid}` — {err}")
                    self.state.update_unit_status(uid, UnitStatus.FAILED, last_error=err)
                    metrics.units_failed += 1
                    continue

                # Attempt $0-token deterministic pre-compilation before invoking LLM agents
                if self.config.swarm.deterministic_precompile:
                    pre = SASDeterministicPrecompiler(
                        catalog=self.config.databricks.catalog,
                        default_schema=self.config.databricks.silver_schema,
                        scratch_schema=self.config.databricks.scratch_schema,
                        output_prefix=self.config.databricks.output_table_prefix,
                        module_contract=self.config.databricks.module_contract,
                    ).try_precompile(unit_obj)
                    if pre.compiled_deterministically and pre.code:
                        pre_worker = HydrogenWorker(
                            config=self.config,
                            backend=self.backend,
                            state=self.state,
                            toolbelt=self.toolbelt,
                            verify_unit=self._verify_unit_adapter,
                            target_instructions=target_instructions,
                        )
                        pre_art = GeneratedArtifact(
                            unit_id=uid,
                            target_path=pre_worker.target_file_relpath(uid),
                            language="python",
                            code=pre.code,
                            translation_notes=[pre.summary],
                            hazards_addressed=[h.code for h in unit_obj.hazards],
                            produced_by_model="deterministic_precompiler",
                            attempt_number=0,
                        )
                        pre_worker.write_artifact_files(pre_art)
                        try:
                            pre_certs = await self._verify_unit_adapter(unit_obj, pre_art)
                        except Exception:  # noqa: BLE001
                            pre_certs = []
                        if pre_certs and all(c.passed for c in pre_certs):
                            self.state.save_artifact(pre_art)
                            for c in pre_certs:
                                self.state.save_certificate(c)
                            self.state.update_unit_status(uid, UnitStatus.PARITY_VERIFIED, attempts=0)
                            _record_unit_certificates(uid, pre_certs)
                            self.state.record_event(
                                SwarmTaskEvent(
                                    agent_role="deterministic_precompiler",
                                    model="ast_precompiler",
                                    unit_id=uid,
                                    wave_index=wave_idx,
                                    event_type="deterministic_precompile_verified",
                                    message=pre.summary,
                                )
                            )
                            metrics.units_verified += 1
                            metrics.units_autonomous_first_pass += 1
                            self._emit(
                                f"  [PARITY PROVEN | $0 TOKENS] `{uid}` deterministically compiled "
                                f"({', '.join(pre.patterns_compiled)})."
                            )
                            continue

                pending_units.append(unit_obj)

            if not pending_units:
                continue

            outcomes = await asyncio.gather(*(_dispatch_hydrogen(u) for u in pending_units))

            wave_failed = False
            for outcome in outcomes:
                metrics.hydrogen_calls += outcome.attempts
                metrics.hydrogen_input_tokens += outcome.input_tokens
                metrics.hydrogen_output_tokens += outcome.output_tokens

                if outcome.status == UnitStatus.PARITY_VERIFIED:
                    _record_unit_certificates(outcome.unit_id, outcome.certificates)
                    metrics.units_verified += 1
                    if outcome.repaired_autonomously:
                        metrics.units_repaired_by_hydrogen += 1
                        if self.config.swarm.enable_rule_distillation and outcome.artifact is not None:
                            distilled = RuleDistiller(self.state, self.config.output_dir).distill_from_verified_repair(
                                unit=unit_map[outcome.unit_id],
                                artifact=outcome.artifact,
                                contract=contract,
                            )
                            if distilled:
                                self._emit(
                                    f"  [Rule Distiller] Promoted {len(distilled)} verified rule(s) from `{outcome.unit_id}`."
                                )
                        self._emit(
                            f"  [PARITY PROVEN] `{outcome.unit_id}` repaired autonomously by Hydrogen "
                            f"in {outcome.attempts} attempts."
                        )
                    else:
                        metrics.units_autonomous_first_pass += 1
                        self._emit(
                            f"  [PARITY PROVEN] `{outcome.unit_id}` verified on first pass!"
                        )
                elif outcome.status == UnitStatus.ESCALATED_TO_NEON and outcome.escalation:
                    worker = HydrogenWorker(
                        config=self.config,
                        backend=self.backend,
                        state=self.state,
                        toolbelt=self.toolbelt,
                        verify_unit=self._verify_unit_adapter,
                        target_instructions=target_instructions,
                    )
                    (
                        final_status,
                        _art,
                        final_certs,
                        esc_count,
                        n_in,
                        n_out,
                    ) = await self._resolve_escalation_with_neon(
                        outcome.escalation, contract, worker
                    )
                    _record_unit_certificates(outcome.unit_id, final_certs)
                    metrics.neon_calls += esc_count
                    metrics.neon_input_tokens += n_in
                    metrics.neon_output_tokens += n_out

                    if final_status == UnitStatus.PARITY_VERIFIED:
                        metrics.units_verified += 1
                        metrics.units_resolved_by_neon += 1
                        if self.config.swarm.enable_rule_distillation:
                            distilled = RuleDistiller(self.state, self.config.output_dir).distill_from_verified_repair(
                                unit=unit_map[outcome.unit_id],
                                artifact=_art,
                                contract=contract,
                            )
                            if distilled:
                                self._emit(
                                    f"  [Rule Distiller] Promoted {len(distilled)} Neon rule(s) into shared/sas_compat.py."
                                )
                        self._emit(
                            f"  [PARITY PROVEN via Neon] `{outcome.unit_id}` resolved in "
                            f"{esc_count} escalation(s)."
                        )
                    else:
                        metrics.units_failed += 1
                        wave_failed = True
                        self._emit(f"  [FAILED] `{outcome.unit_id}` requires human review.")
                else:
                    _record_unit_certificates(outcome.unit_id, outcome.certificates)
                    metrics.units_failed += 1
                    wave_failed = True

            if wave_failed and self.config.swarm.fail_fast:
                self._emit("[Neon] Halting migration early due to fail_fast=true.")
                break

        # Phase 4: Generate target orchestration artifacts (e.g., Databricks Asset Bundle)
        self.target_plugin.emit_orchestration_bundle(
            plan=plan,
            contract=contract,
            config=self.config,
            output_dir=self.config.output_dir,
        )
        table_registry.export_yaml(self.config.output_dir / "table_registry.yaml")
        routing_sql = table_registry.generate_uc_routing_views_sql()
        if routing_sql:
            (self.config.output_dir / "routing_views.sql").write_text(
                "\n\n".join(routing_sql) + "\n", encoding="utf-8"
            )

        # Finalize KPI metrics
        metrics.completed_at = utc_now()
        metrics.total_duration_seconds = round(time.perf_counter() - run_started, 3)
        if metrics.total_units > 0:
            metrics.parity_pass_rate = round(metrics.units_verified / metrics.total_units, 4)
            autonomous = (
                metrics.units_autonomous_first_pass
                + metrics.units_repaired_by_hydrogen
                + metrics.units_resolved_by_neon
            )
            metrics.autonomy_rate = round(autonomous / metrics.total_units, 4)
            metrics.mean_seconds_per_unit = round(
                metrics.total_duration_seconds / metrics.total_units, 3
            )

        metrics.estimated_cost_usd = round(
            estimate_cost_usd(
                self.config.models.primary_model,
                metrics.neon_input_tokens,
                metrics.neon_output_tokens,
            )
            + estimate_cost_usd(
                self.config.models.worker_model,
                metrics.hydrogen_input_tokens,
                metrics.hydrogen_output_tokens,
            ),
            6,
        )

        self.state.save_metrics(metrics)
        self.state.export_audit_bundle(self.config.output_dir / "audit_bundle.json")
        return metrics
