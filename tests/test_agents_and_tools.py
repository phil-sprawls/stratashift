"""Tests for WorkspaceToolbelt security, GeminiInteractionsBackend, EnterpriseGatewayBackend & NeonOrchestrator."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import (
    AgentResponse,
    GeminiInteractionsBackend,
    ToolDefinition,
    create_backend,
    estimate_cost_usd,
    extract_code_block,
    extract_code_from_payload,
    extract_json_payload,
)
from stratashift.agents.neon_orchestrator import NeonOrchestrator
from stratashift.agents.tools import WorkspaceToolbelt
from stratashift.config import GatewayConfig, MigrationConfig, ModelConfig
from stratashift.models import ParityCertificate, TableCutoverState, UnitStatus
from stratashift.plugins import DAGWavePlanner, registry
from stratashift.state import StateStore


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]], delimiter: str = ",") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames, delimiter=delimiter)
        w.writeheader()
        w.writerows(rows)


# ---------------------------------------------------------------------------
# 1. WorkspaceToolbelt (security path traversal + file/dataset inspection)
# ---------------------------------------------------------------------------


def test_workspace_toolbelt_security_and_handlers(tmp_path: Path) -> None:
    src = tmp_path / "src"
    out = tmp_path / "out"
    inputs = tmp_path / "inputs"
    baselines = tmp_path / "baselines"
    src.mkdir()
    out.mkdir()

    (src / "job1.sas").write_text("data a; set b; run;\n", encoding="utf-8")
    (out / "shared_helper.py").write_text("X = 1\n", encoding="utf-8")
    _write_csv(inputs / "raw_orders.csv", ["id", "amt"], [{"id": "1", "amt": "10"}, {"id": "2", "amt": "20"}])
    _write_csv(baselines / "orders_out.tsv", ["id", "amt"], [{"id": "1", "amt": "10"}], delimiter="\t")

    tb = WorkspaceToolbelt(
        source_dir=src,
        output_dir=out,
        golden_inputs_dir=inputs,
        golden_baselines_dir=baselines,
        share_data_samples=True,
    )

    # Security: path traversal MUST be blocked
    with pytest.raises(ValueError, match="Path traversal blocked"):
        tb.read_legacy_file("../out/shared_helper.py")
    with pytest.raises(ValueError, match="Path traversal blocked"):
        tb.read_migrated_file("../../etc/passwd")

    # Happy + missing file paths
    assert tb.read_legacy_file("job1.sas")["line_count"] == 1
    assert "error" in tb.read_legacy_file("missing.sas")
    assert tb.list_legacy_files()["files"] == ["job1.sas"]
    assert "X = 1" in tb.read_migrated_file("shared_helper.py")["content"]
    assert "error" in tb.read_migrated_file("missing.py")

    # Dataset sample inspection (.csv, .tsv, limit, missing dataset, missing dir)
    s_in = tb.inspect_dataset_sample("bronze.raw_orders", kind="input", limit=1)
    assert s_in["columns"] == ["id", "amt"]
    assert len(s_in["sample_rows"]) == 1
    s_base = tb.inspect_dataset_sample("silver.orders_out", kind="baseline", limit=5)
    assert s_base["sample_rows"][0]["id"] == "1"
    assert "error" in tb.inspect_dataset_sample("no_such_table", kind="input")

    tb_no_dirs = WorkspaceToolbelt(source_dir=src, output_dir=out)
    assert "error" in tb_no_dirs.inspect_dataset_sample("raw_orders", kind="input")

    tools = tb.build_tools()
    assert len(tools) == 4
    assert tools[0].to_interaction_tool()["type"] == "function"


# ---------------------------------------------------------------------------
# 2. GeminiInteractionsBackend (multi-turn tools, xhigh downgrade, max_turns)
# ---------------------------------------------------------------------------


def test_extract_helpers_pricing_and_factory(monkeypatch: pytest.MonkeyPatch) -> None:
    assert extract_json_payload('{"a": 1}') == {"a": 1}
    assert extract_json_payload('prose\n```json\n{"b": 2}\n```\nmore') == {"b": 2}
    assert extract_json_payload('prefix {"c": 3} suffix') == {"c": 3}
    with pytest.raises(ValueError):
        extract_json_payload("no json here")

    assert extract_code_block("```python\nx = 1\n```") == "x = 1\n"
    assert extract_code_block("```\ny = 2\n```") == "y = 2\n"
    assert extract_code_block("z = 3") == "z = 3\n"
    code, tests = extract_code_from_payload(
        {
            "artifacts": [
                {"path": "jobs/sdtm_dm.py", "content": "def run_local(a, b):\n    return {}\n"},
                {"path": "tests/test_sdtm_dm.py", "content": "def test_ok():\n    assert True\n"},
            ]
        }
    )
    assert "def run_local" in code
    assert "def test_ok" in tests
    assert extract_code_from_payload({}, fallback_text='```json\n{"not": "python"}\n```') == ("", "")
    assert estimate_cost_usd("gemini-4-neon", 1_000_000, 1_000_000) == pytest.approx(18.0)

    # Factory routing
    assert type(create_backend(ModelConfig(dry_run=True))).__name__ == "DryRunDeterministicBackend"
    gw_cfg = ModelConfig(
        gateway=GatewayConfig(provider="openai_gateway", base_url="https://gw.corp.internal")
    )
    assert isinstance(create_backend(gw_cfg), EnterpriseGatewayBackend)

    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    with pytest.raises(RuntimeError, match="Missing Gemini API key"):
        GeminiInteractionsBackend(ModelConfig())


@pytest.mark.asyncio
async def test_gemini_interactions_tool_loop_xhigh_downgrade_and_max_turns() -> None:
    calls: list[dict[str, Any]] = []

    class _FakeInteractions:
        async def create(self, **kwargs: Any) -> Any:
            calls.append(kwargs)
            turn = len(calls)
            if turn == 1:
                # Invoke one real tool, one unknown tool, and one raising tool
                return SimpleNamespace(
                    id="int-1",
                    usage=SimpleNamespace(total_input_tokens=100, total_output_tokens=20),
                    steps=[
                        SimpleNamespace(type="function_call", id="c1", name="echo", arguments={"msg": "hi"}),
                        SimpleNamespace(type="function_call", id="c2", name="unknown_fn", arguments={}),
                        SimpleNamespace(type="function_call", id="c3", name="boom", arguments={}),
                    ],
                    output_text="",
                )
            return SimpleNamespace(
                id="int-2",
                usage=SimpleNamespace(total_input_tokens=150, total_output_tokens=40),
                steps=[],
                output_text='{"code": "x = 1"}',
            )

    backend = object.__new__(GeminiInteractionsBackend)
    backend.config = ModelConfig(gateway=GatewayConfig(provider="gemini_interactions"))
    backend._client = SimpleNamespace(aio=SimpleNamespace(interactions=_FakeInteractions()))

    async def _async_echo(msg: str) -> dict[str, str]:
        return {"echoed": msg}

    def _boom() -> None:
        raise RuntimeError("tool failed")

    tools = [
        ToolDefinition(name="echo", description="echo", parameters={}, handler=_async_echo),
        ToolDefinition(name="boom", description="boom", parameters={}, handler=_boom),
    ]

    # Non-flagship model with xhigh MUST auto-downgrade to high!
    resp = await backend.run_agent(
        model="gemini-3.8-flash",
        thinking_level="xhigh",
        system_instruction="sys",
        prompt="go",
        tools=tools,
        max_turns=3,
    )
    assert calls[0]["generation_config"]["thinking_level"] == "high"
    assert resp.tool_calls_executed == 3
    assert resp.input_tokens == 250
    assert resp.output_tokens == 60
    assert resp.text == '{"code": "x = 1"}'

    # Now test exhausting max_turns -> triggers final tool-free closing turn
    calls.clear()

    class _LoopingInteractions:
        async def create(self, **kwargs: Any) -> Any:
            calls.append(kwargs)
            if "tools" in kwargs:
                return SimpleNamespace(
                    id=f"loop-{len(calls)}",
                    usage=SimpleNamespace(input_tokens=10, output_tokens=5),
                    steps=[SimpleNamespace(type="function_call", id="c1", name="echo", arguments={"msg": "loop"})],
                    output_text="",
                )
            return SimpleNamespace(
                id="final-closing",
                usage=SimpleNamespace(input_tokens=15, output_tokens=25),
                steps=[],
                output_text='{"code": "def run_local(a,b): return {}"}',
            )

    backend._client = SimpleNamespace(aio=SimpleNamespace(interactions=_LoopingInteractions()))
    resp2 = await backend.run_agent(
        model="gemini-4-neon",
        thinking_level="xhigh",
        system_instruction="sys",
        prompt="go",
        tools=tools,
        max_turns=1,
    )
    assert len(calls) == 2
    assert "tools" not in calls[-1]
    assert "run_local" in resp2.text


# ---------------------------------------------------------------------------
# 3. EnterpriseGatewayBackend retry & error handling
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_gateway_backend_validation_and_429_retry() -> None:
    with pytest.raises(ValueError, match="requires `models.gateway.base_url`"):
        EnterpriseGatewayBackend(ModelConfig(gateway=GatewayConfig(provider="openai_gateway", base_url=None)))

    attempts = {"count": 0}

    class _Resp:
        def __init__(self, status_code: int, payload: dict[str, Any], headers: dict[str, str] | None = None) -> None:
            self.status_code = status_code
            self._payload = payload
            self.headers = headers or {}

        def raise_for_status(self) -> None:
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

        def json(self) -> dict[str, Any]:
            return self._payload

    class _RetryingSession:
        def post(self, _url: str, **_kwargs: Any) -> _Resp:
            attempts["count"] += 1
            if attempts["count"] == 1:
                return _Resp(429, {}, headers={"Retry-After": "0"})
            return _Resp(
                200,
                {
                    "id": "chatcmpl-1",
                    "choices": [{"message": {"role": "assistant", "content": '{"ok": true}'}}],
                    "usage": {"prompt_tokens": 12, "completion_tokens": 6},
                },
            )

    cfg = ModelConfig(
        gateway=GatewayConfig(
            provider="openai_gateway",
            base_url="https://gw.corp.internal",
            max_retries=2,
            requests_per_minute=600,
        )
    )
    gw = EnterpriseGatewayBackend(cfg, session=_RetryingSession())  # type: ignore[arg-type]
    resp = await gw.run_agent(
        model="gpt-4o",
        thinking_level="medium",
        system_instruction="sys",
        prompt="hi",
    )
    assert attempts["count"] == 2
    assert resp.text == '{"ok": true}'


# ---------------------------------------------------------------------------
# 4. NeonOrchestrator (escalation resolution, exception catching, strict_upstream, fail_fast)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_neon_orchestrator_escalation_and_strict_upstream_gate(tmp_path: Path) -> None:
    src_dir = tmp_path / "sas"
    in_dir = tmp_path / "inputs"
    base_dir = tmp_path / "baselines"
    out_dir = tmp_path / "out"
    src_dir.mkdir()

    (src_dir / "01_step.sas").write_text(
        "data silver.step1; set bronze.raw_in; run;\n", encoding="utf-8"
    )
    (src_dir / "02_step.sas").write_text(
        "data gold.step2; set silver.step1; run;\n", encoding="utf-8"
    )
    _write_csv(in_dir / "raw_in.csv", ["id", "v"], [{"id": "1", "v": "10"}])
    _write_csv(base_dir / "step1.csv", ["id", "v"], [{"id": "1", "v": "10"}])
    _write_csv(base_dir / "step2.csv", ["id", "v"], [{"id": "1", "v": "10"}])

    good_step1 = """
import csv
from pathlib import Path
def run_local(inputs_dir, outputs_dir):
    dest = outputs_dir / "step1.csv"
    with dest.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["id", "v"])
        w.writeheader()
        w.writerow({"id": "1", "v": "10"})
    return {"step1": dest}
def run_databricks(spark, catalog="c"): pass
"""
    good_step2 = """
import csv
from pathlib import Path
def run_local(inputs_dir, outputs_dir):
    dest = outputs_dir / "step2.csv"
    with dest.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["id", "v"])
        w.writeheader()
        w.writerow({"id": "1", "v": "10"})
    return {"step2": dest}
def run_databricks(spark, catalog="c"): pass
"""
    bad_code = "def run_local(i, o): raise ValueError('intentional bug')\n"

    class _EscalatingBackend:
        def __init__(self) -> None:
            self.esc_calls = 0

        async def run_agent(
            self,
            *,
            model: str,
            thinking_level: str,
            system_instruction: str,
            prompt: str,
            tools: Any = None,
            max_turns: int = 12,
            context: dict[str, Any] | None = None,
        ) -> AgentResponse:
            ctx = context or {}
            role = ctx.get("role", "")
            uid = ctx.get("unit_id", "")
            if role == "neon_architecture_contract":
                # Return non-JSON to exercise deterministic fallback contract too!
                return AgentResponse(text="not json at all", model=model)
            if uid == "01_step":
                if role in ("hydrogen_transpile", "hydrogen_repair"):
                    return AgentResponse(text=json.dumps({"code": bad_code}), model=model)
                if role == "neon_escalation":
                    self.esc_calls += 1
                    if self.esc_calls == 1:
                        # First escalation raises runtime error -> Neon catches and retries on escalation #2!
                        return AgentResponse(text=json.dumps({"code": bad_code}), model=model)
                    return AgentResponse(
                        text=json.dumps({"code": good_step1, "root_cause": "Fixed ValueError"}),
                        model=model,
                    )
            return AgentResponse(text=json.dumps({"code": good_step2}), model=model)

    cfg = MigrationConfig(
        project_name="esc-test",
        source_dir=src_dir,
        output_dir=out_dir,
        golden_inputs_dir=in_dir,
        golden_baselines_dir=base_dir,
        state_db_path=tmp_path / "state.db",
        dataset_keys={"step1": ["id"], "step2": ["id"]},
    )
    cfg.swarm.max_hydrogen_repair_attempts = 1
    cfg.swarm.max_neon_escalations = 2
    cfg.swarm.deterministic_precompile = False
    cfg.databricks.execution_mode = "local_python"

    src_plugin = registry.get_source("sas")
    tgt_plugin = registry.get_target("databricks")
    plan = DAGWavePlanner().build_plan(
        project_name="esc-test",
        source_platform="sas",
        target_platform="databricks",
        units=src_plugin.discover(src_dir),
    )

    orch = NeonOrchestrator(
        config=cfg,
        source_plugin=src_plugin,
        target_plugin=tgt_plugin,
        backend=_EscalatingBackend(),
        state=StateStore(cfg.state_db_path),
    )
    metrics = await orch.run_migration(plan)
    assert metrics.units_verified == 2
    assert metrics.units_resolved_by_neon == 1
    assert metrics.parity_pass_rate == 1.0

    # Test strict_upstream blocking when an upstream table is MIGRATED_SHADOW (unproven)
    store2 = StateStore(tmp_path / "state_strict.db")
    from stratashift.governance import TableCutoverRegistry

    reg2 = TableCutoverRegistry(store2, catalog="c")
    reg2.seed_from_wave_plan(plan)
    reg2.record_parity_result(
        legacy_name="silver.step1",
        certificate=ParityCertificate(
            certificate_id="c_fail",
            unit_id="01_step",
            dataset_name="step1",
            passed=False,
            overall_score=0.5,
        ),
    )
    assert store2.get_table_entry("silver.step1") is not None
    assert store2.get_table_entry("silver.step1").state == TableCutoverState.MIGRATED_SHADOW  # type: ignore[union-attr]

    # Mark wave 0 as already verified so resume skips straight to wave 1 with strict_upstream=True
    store2.save_wave_plan(plan)
    store2.update_unit_status("01_step", UnitStatus.PARITY_VERIFIED)
    cfg2 = cfg.model_copy(update={"state_db_path": tmp_path / "state_strict.db", "output_dir": tmp_path / "out2"})
    orch2 = NeonOrchestrator(
        config=cfg2,
        source_plugin=src_plugin,
        target_plugin=tgt_plugin,
        backend=_EscalatingBackend(),
        state=store2,
    )
    metrics2 = await orch2.run_migration(plan, resume=True, strict_upstream=True)
    assert metrics2.units_failed == 1
    step2_state = store2.get_unit("02_step")
    assert step2_state is not None and step2_state.status == UnitStatus.FAILED
    assert "strict upstream parity gate" in (step2_state.last_error or "").lower()

    # Now record an older failed cert ('silver.step1') AND a newer passing cert ('step1')
    # and verify resume deduplicates by short dataset name so the newer passing cert wins!
    from datetime import UTC, datetime, timedelta

    t_old = datetime.now(UTC) - timedelta(minutes=5)
    t_new = datetime.now(UTC)
    store2.save_certificate(
        ParityCertificate(
            certificate_id="c_old_fail",
            unit_id="01_step",
            dataset_name="silver.step1",
            passed=False,
            overall_score=0.0,
            verified_at=t_old,
        )
    )
    store2.save_certificate(
        ParityCertificate(
            certificate_id="c_new_pass",
            unit_id="01_step",
            dataset_name="step1",
            passed=True,
            overall_score=1.0,
            verified_at=t_new,
        )
    )
    # Run wave 0 resume sync -> silver.step1 MUST become PARITY_CERTIFIED (not overwritten by c_old_fail)
    await orch2.run_migration(plan, resume=True, strict_upstream=True)
    synced = store2.get_table_entry("silver.step1")
    assert synced is not None
    assert synced.state == TableCutoverState.PARITY_CERTIFIED
    assert synced.last_certificate_id == "c_new_pass"
