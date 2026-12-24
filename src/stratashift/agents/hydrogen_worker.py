"""Gemini 4 Hydrogen parallel subagent worker.

Each HydrogenWorker owns a single MigrationUnit in a topological wave:
1. Reads the legacy unit + Neon's ArchitectureContract + upstream context.
2. Generates idiomatic target code (e.g., Databricks PySpark + local parity runner + pytest).
3. Executes the unit against golden datasets and runs multi-tier parity proof.
4. If parity fails, autonomously diagnoses the structured diff report and repairs
   the code up to `max_hydrogen_repair_attempts` times.
5. If parity still fails, emits an EscalationPacket to Gemini 4 Neon.
"""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path

from stratashift.agents.gemini_runtime import (
    AgentBackend,
    AgentResponse,
    extract_code_block,
    extract_code_from_payload,
    extract_json_payload,
)
from stratashift.agents.tools import WorkspaceToolbelt
from stratashift.config import MigrationConfig
from stratashift.models import (
    ArchitectureContract,
    GeneratedArtifact,
    MigrationUnit,
    ParityCertificate,
    SwarmTaskEvent,
    UnitStatus,
)
from stratashift.parity.verifier import sanitize_certificate_for_prompt
from stratashift.state import StateStore

VerifyUnitCallback = Callable[[MigrationUnit, GeneratedArtifact], Awaitable[list[ParityCertificate]]]


@dataclass(slots=True)
class EscalationPacket:
    """Structured diagnostic handoff from a Hydrogen worker to Gemini 4 Neon."""

    unit: MigrationUnit
    latest_artifact: GeneratedArtifact
    certificates: list[ParityCertificate]
    attempts_made: int
    failure_summary: str


@dataclass(slots=True)
class WorkerOutcome:
    """Result returned by a HydrogenWorker after completing or escalating a unit."""

    unit_id: str
    status: UnitStatus
    artifact: GeneratedArtifact | None = None
    certificates: list[ParityCertificate] = field(default_factory=list)
    escalation: EscalationPacket | None = None
    attempts: int = 0
    repaired_autonomously: bool = False
    input_tokens: int = 0
    output_tokens: int = 0


HYDROGEN_SYSTEM_PROMPT = """You are a StrataShift specialist migration subagent operating under the global ArchitectureContract.

Your mission:
1. Faithfully migrate ONE legacy data workflow unit into clean, production-grade Databricks PySpark/SQL code.
2. Preserve EVERY legacy semantic nuance (missing values, sort tie-breaking, BY-group RETAIN state,
   MERGE overwrite behavior, date epoch/interval boundaries, custom formats, and string trimming).
3. Produce production Python modules that expose `run_databricks(spark, catalog: str)` for Databricks Delta Lake execution.
   (Only emit an optional `run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]` when local Python/DuckDB execution is explicitly requested.)
4. Respond ONLY with a valid JSON object matching:
   {
     "code": "<complete Python module source>",
     "test_code": "<pytest unit test module source>",
     "translation_notes": ["..."],
     "hazards_addressed": ["HAZARD_CODE", ...]
   }
"""

SPARK_ONLY_SYSTEM_PROMPT = """You are a StrataShift specialist migration subagent generating strict Spark-only Databricks modules.

Required module contract:
1. Expose top-level metadata constants:
   - `TABLES: dict[str, str]` (logical legacy input table name -> target Unity Catalog table name)
   - `OUTPUTS: list[str]` (output table names or `WORK.<MEMBER>` names produced by this unit)
   - `PARAMS: dict[str, Any]` (configurable runtime parameters / macro defaults)
   - `UNSUPPORTED: list[str]` (honest list of any SAS steps that cannot be converted faithfully)
2. Expose ONE primary entrypoint (do NOT generate DuckDB / `run_local`):
   `def run_databricks(spark, catalog: str, schema: str, tables: dict[str, str] | None = None, outputs: list[str] | None = None, params: dict[str, Any] | None = None) -> dict[str, Any]:`
3. Output isolation:
   - Write persistent outputs ONLY to the provided scratch `schema` (`f"{catalog}.{schema}.<output>"`).
   - Register final `WORK` tables as Spark temporary views (`createOrReplaceTempView`) and return them in a dict keyed as `"WORK.<MEMBER>"`.
4. Spark ANSI mode rules (MANDATORY):
   - Use `try_divide(a, b)` for division, `try_cast(...)` / `try_to_timestamp(...)` for parsing/casting, and explicit casts in mixed-type comparisons.
   - Always alias joined DataFrames and select columns explicitly to avoid ambiguous column references.
   - NEVER use `eval(...)` or `exec(...)`.
5. Honest gaps:
   - If a SAS step or PROC cannot be faithfully converted with verified semantics, DO NOT guess — list it in `UNSUPPORTED` and raise `NotImplementedError("<clear reason>")` at that step.
6. Respond ONLY with a valid JSON object matching:
   {
     "code": "<complete Python module source>",
     "test_code": "<pytest unit test module source>",
     "translation_notes": ["..."],
     "hazards_addressed": ["HAZARD_CODE", ...]
   }
"""


class HydrogenWorker:
    """Autonomous parallel subagent powered by Gemini 4 Hydrogen."""

    def __init__(
        self,
        *,
        config: MigrationConfig,
        backend: AgentBackend,
        state: StateStore,
        toolbelt: WorkspaceToolbelt,
        verify_unit: VerifyUnitCallback,
        target_instructions: str = "",
    ) -> None:
        self.config = config
        self.backend = backend
        self.state = state
        self.toolbelt = toolbelt
        self.verify_unit = verify_unit
        self.target_instructions = target_instructions

    @staticmethod
    def safe_module_name(unit_id: str) -> str:
        name = re.sub(r"[^a-zA-Z0-9_]", "_", unit_id).strip("_").lower()
        if not name or name[0].isdigit():
            name = f"job_{name}" if name else "job_unit"
        return name

    def target_file_relpath(self, unit_id: str) -> str:
        safe = re.sub(r"[^a-zA-Z0-9_]", "_", unit_id)
        return f"jobs/{safe}.py"

    def test_file_relpath(self, unit_id: str) -> str:
        safe = re.sub(r"[^a-zA-Z0-9_]", "_", unit_id)
        return f"tests/test_{safe}.py"

    def write_artifact_files(self, artifact: GeneratedArtifact) -> None:
        """Persist generated job code and pytest test suite into output_dir."""
        out_root = self.config.output_dir
        job_path = out_root / artifact.target_path
        job_path.parent.mkdir(parents=True, exist_ok=True)
        (job_path.parent / "__init__.py").touch(exist_ok=True)
        job_path.write_text(artifact.code, encoding="utf-8")

        if artifact.test_code and artifact.test_path:
            test_path = out_root / artifact.test_path
            test_path.parent.mkdir(parents=True, exist_ok=True)
            test_path.write_text(artifact.test_code, encoding="utf-8")

    def _parse_agent_artifact(
        self,
        response: AgentResponse,
        unit: MigrationUnit,
        attempt: int,
    ) -> GeneratedArtifact:
        code = ""
        test_code = ""
        notes: list[str] = []
        hazards: list[str] = []
        try:
            data = extract_json_payload(response.text)
            code, test_code = extract_code_from_payload(data, fallback_text=response.text)
            raw_notes = data.get("translation_notes") or data.get("notes") or []
            notes = [raw_notes] if isinstance(raw_notes, str) else [str(n) for n in raw_notes]
            hazards = [str(h) for h in data.get("hazards_addressed", [])]
        except ValueError:
            pass

        if not code:
            extracted = extract_code_block(response.text, language="python").strip()
            if (
                extracted
                and not extracted.startswith("```")
                and not (extracted.startswith("{") and extracted.endswith("}"))
            ):
                code = extracted
                if not notes:
                    notes = ["Parsed raw Python code block fallback from worker output."]
                if not hazards:
                    hazards = [h.code for h in unit.hazards]

        if code:
            code = code + "\n"

        return GeneratedArtifact(
            unit_id=unit.unit_id,
            target_path=self.target_file_relpath(unit.unit_id),
            test_path=self.test_file_relpath(unit.unit_id),
            language="python",
            code=code,
            test_code=test_code,
            translation_notes=notes,
            hazards_addressed=hazards,
            produced_by_model=response.model,
            attempt_number=attempt,
        )

    def _build_transpile_prompt(
        self,
        unit: MigrationUnit,
        contract: ArchitectureContract,
        source_code: str,
    ) -> str:
        hazards_text = "\n".join(
            f"- [{h.severity.value.upper()}] {h.code} (line {h.line_number}): {h.title} — {h.mitigation_hint}"
            for h in unit.hazards
        ) or "None detected."

        return (
            f"## Migration Unit: `{unit.unit_id}` (`{unit.source_path}`)\n"
            f"- Source platform: {unit.platform}\n"
            f"- Target platform: {contract.target_platform}\n"
            f"- Unit type: {unit.unit_type}\n"
            f"- Inputs read: {unit.inputs_read}\n"
            f"- Outputs written: {unit.outputs_written}\n"
            f"- Dependencies already migrated: {unit.dependencies}\n\n"
            f"## Semantic Hazards Detected\n{hazards_text}\n\n"
            f"## Neon Architecture Contract\n"
            f"- Shared module: `{contract.shared_utilities_module}`\n"
            f"- Table mapping: {json.dumps(contract.table_mapping)}\n"
            f"- Semantic invariants:\n"
            + "\n".join(f"  * {r}" for r in contract.semantic_rules)
            + f"\n\n## Target Platform Guidelines\n{self.target_instructions}\n\n"
            f"## Legacy Source Code\n```sas\n{source_code}\n```\n\n"
            "Use `inspect_dataset_sample` or `read_migrated_file` if you need to inspect "
            "golden schemas or `shared/sas_compat.py`. Return ONLY the JSON artifact."
        )

    def _system_prompt(self) -> str:
        if self.config.databricks.module_contract == "spark_only":
            return SPARK_ONLY_SYSTEM_PROMPT
        if self.config.databricks.execution_mode in ("local_python", "local_duckdb"):
            return (
                HYDROGEN_SYSTEM_PROMPT
                + "\nLocal parity mode is active: also include `run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]`.\n"
            )
        return HYDROGEN_SYSTEM_PROMPT

    def _build_repair_prompt(
        self,
        unit: MigrationUnit,
        contract: ArchitectureContract,
        source_code: str,
        previous_artifact: GeneratedArtifact,
        failed_certs: list[ParityCertificate],
        attempt: int,
    ) -> str:
        share_samples = self.config.models.share_data_samples
        diagnostics = [
            sanitize_certificate_for_prompt(
                cert,
                share_data_samples=share_samples,
                key_columns=self.config.dataset_keys.get(cert.dataset_name),
            )
            for cert in failed_certs
        ]

        return (
            f"## AUTONOMOUS PARITY REPAIR (Attempt {attempt}) for `{unit.unit_id}`\n\n"
            "Your previous Databricks migration failed automated parity verification against "
            "the golden legacy baseline. Diagnose the EXACT semantic root cause and fix it.\n\n"
            f"## Parity Failure Diagnostics\n```json\n{json.dumps(diagnostics, indent=2)}\n```\n\n"
            f"## Previous Migrated Code (`{previous_artifact.target_path}`)\n"
            f"```python\n{previous_artifact.code}\n```\n\n"
            f"## Original Legacy Source (`{unit.source_path}`)\n"
            f"```sas\n{source_code}\n```\n\n"
            f"## Shared Utilities Path: `{contract.shared_utilities_module}`\n"
            "Return ONLY the corrected JSON artifact."
        )

    async def execute_unit(
        self,
        unit: MigrationUnit,
        contract: ArchitectureContract,
    ) -> WorkerOutcome:
        """Run full Hydrogen transpile -> verify -> autonomous repair loop for one unit."""
        source_path = Path(unit.absolute_path)
        source_code = source_path.read_text(encoding="utf-8", errors="replace")
        tools = self.toolbelt.build_tools()
        total_in_tokens = 0
        total_out_tokens = 0
        max_attempts = 1 + self.config.swarm.max_hydrogen_repair_attempts

        current_artifact: GeneratedArtifact | None = None
        last_certs: list[ParityCertificate] = []

        for attempt in range(1, max_attempts + 1):
            is_repair = attempt > 1
            status = UnitStatus.REPAIRING if is_repair else UnitStatus.TRANSPILING
            self.state.update_unit_status(unit.unit_id, status, attempts=attempt)

            if not is_repair:
                prompt = self._build_transpile_prompt(unit, contract, source_code)
                role_tag = "hydrogen_transpile"
            else:
                assert current_artifact is not None
                failed = [c for c in last_certs if not c.passed]
                prompt = self._build_repair_prompt(
                    unit, contract, source_code, current_artifact, failed, attempt
                )
                role_tag = "hydrogen_repair"

            response = await self.backend.run_agent(
                model=self.config.models.worker_model,
                thinking_level=self.config.models.worker_thinking_level,
                system_instruction=self._system_prompt(),
                prompt=prompt,
                tools=tools,
                max_turns=self.config.swarm.max_tool_turns_per_agent,
                context={
                    "role": role_tag,
                    "unit_id": unit.unit_id,
                    "outputs_written": unit.outputs_written,
                    "hazard_codes": [h.code for h in unit.hazards],
                },
            )
            total_in_tokens += response.input_tokens
            total_out_tokens += response.output_tokens

            self.state.record_event(
                SwarmTaskEvent(
                    agent_role="hydrogen_worker",
                    model=response.model,
                    unit_id=unit.unit_id,
                    wave_index=unit.wave_index,
                    event_type=role_tag,
                    message=f"Attempt {attempt} generated `{self.target_file_relpath(unit.unit_id)}`",
                    duration_ms=response.duration_ms,
                    input_tokens=response.input_tokens,
                    output_tokens=response.output_tokens,
                )
            )

            parsed_artifact = self._parse_agent_artifact(response, unit, attempt)
            if not parsed_artifact.code.strip():
                disk_target = self.config.output_dir / parsed_artifact.target_path
                if disk_target.exists() and disk_target.read_text(encoding="utf-8").strip():
                    parsed_artifact.code = disk_target.read_text(encoding="utf-8")
                elif current_artifact is not None and current_artifact.code.strip():
                    parsed_artifact.code = current_artifact.code
            current_artifact = parsed_artifact
            self.write_artifact_files(current_artifact)
            self.state.save_artifact(current_artifact)

            # Execute & prove parity
            self.state.update_unit_status(unit.unit_id, UnitStatus.VERIFYING, attempts=attempt)
            try:
                last_certs = await self.verify_unit(unit, current_artifact)
            except Exception as exc:  # noqa: BLE001
                err_cert = ParityCertificate(
                    certificate_id=f"cert_{unit.unit_id}_exec_err_{attempt}",
                    unit_id=unit.unit_id,
                    dataset_name=unit.outputs_written[0] if unit.outputs_written else unit.unit_id,
                    passed=False,
                    overall_score=0.0,
                    diagnostic_summary=f"Execution error during parity run: {type(exc).__name__}: {exc}",
                )
                last_certs = [err_cert]

            for cert in last_certs:
                self.state.save_certificate(cert)

            all_passed = all(c.passed for c in last_certs)
            if all_passed:
                self.state.update_unit_status(
                    unit.unit_id, UnitStatus.PARITY_VERIFIED, attempts=attempt
                )
                self.state.record_event(
                    SwarmTaskEvent(
                        agent_role="parity_engine",
                        model="deterministic",
                        unit_id=unit.unit_id,
                        wave_index=unit.wave_index,
                        event_type="parity_passed",
                        message=f"Parity verified ({len(last_certs)} dataset(s)) on attempt {attempt}.",
                    )
                )
                return WorkerOutcome(
                    unit_id=unit.unit_id,
                    status=UnitStatus.PARITY_VERIFIED,
                    artifact=current_artifact,
                    certificates=last_certs,
                    attempts=attempt,
                    repaired_autonomously=attempt > 1,
                    input_tokens=total_in_tokens,
                    output_tokens=total_out_tokens,
                )

            summary = "; ".join(
                f"{c.dataset_name}: {c.diagnostic_summary}" for c in last_certs if not c.passed
            )
            self.state.record_event(
                SwarmTaskEvent(
                    agent_role="parity_engine",
                    model="deterministic",
                    unit_id=unit.unit_id,
                    wave_index=unit.wave_index,
                    event_type="parity_failed",
                    message=f"Attempt {attempt} parity mismatch: {summary[:300]}",
                )
            )

        # Exhausted Hydrogen retries -> escalate to Gemini 4 Neon
        assert current_artifact is not None
        failure_summary = "; ".join(
            f"{c.dataset_name}: {c.diagnostic_summary}" for c in last_certs if not c.passed
        )
        self.state.update_unit_status(
            unit.unit_id,
            UnitStatus.ESCALATED_TO_NEON,
            attempts=max_attempts,
            last_error=failure_summary,
        )
        return WorkerOutcome(
            unit_id=unit.unit_id,
            status=UnitStatus.ESCALATED_TO_NEON,
            artifact=current_artifact,
            certificates=last_certs,
            escalation=EscalationPacket(
                unit=unit,
                latest_artifact=current_artifact,
                certificates=last_certs,
                attempts_made=max_attempts,
                failure_summary=failure_summary,
            ),
            attempts=max_attempts,
            input_tokens=total_in_tokens,
            output_tokens=total_out_tokens,
        )
