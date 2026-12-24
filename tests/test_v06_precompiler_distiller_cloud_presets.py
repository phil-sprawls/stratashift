"""Comprehensive tests for StrataShift v0.6.0:
1. $0-token Deterministic SAS Pre-Compiler (PROC FORMAT, PROC SORT NODUPKEY,
   pure PROC SQL CTAS, simple DATA subset/filter, complex handoff, end-to-end
   execution inside NeonOrchestrator with 0 LLM worker calls!)
2. Agent-to-Deterministic Rule Distiller (AST helper extraction, SQLite persistence,
   append to shared/sas_compat.py, ArchitectureContract enrichment)
3. Native Enterprise Cloud LLM Presets (Azure OpenAI, AWS Bedrock Converse API,
   Google Vertex AI + EnvironmentProber auto-detection)
4. CLI (`stratashift precompile`, `stratashift rules`) & MCP (`stratashift_precompile`).
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import AgentResponse, ToolDefinition, create_backend
from stratashift.agents.neon_orchestrator import NeonOrchestrator
from stratashift.agents.rule_distiller import RuleDistiller, extract_reusable_helpers
from stratashift.cli import app
from stratashift.compat.precompiler import SASDeterministicPrecompiler, extract_proc_format_maps
from stratashift.config import GatewayConfig, MigrationConfig, ModelConfig
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import (
    ArchitectureContract,
    GeneratedArtifact,
    HazardSeverity,
    MigrationUnit,
    SemanticHazard,
    UnitStatus,
)
from stratashift.plugins import DAGWavePlanner, SASSourcePlugin, registry
from stratashift.probe import EnvironmentProber, build_adapted_config
from stratashift.state import StateStore

runner = CliRunner(env={"COLUMNS": "240"})


# =========================================================================
# 1. Deterministic $0-Token SAS Pre-Compiler (All 4 Patterns + E2E 0-Call Proof)
# =========================================================================


def test_deterministic_precompiler_all_four_patterns_and_execution(tmp_path: Path) -> None:
    src = tmp_path / "sas_mech"
    inputs = tmp_path / "inputs"
    outputs = tmp_path / "outputs"
    src.mkdir()
    inputs.mkdir()
    outputs.mkdir()

    # Pattern 1: PROC FORMAT library
    (src / "00_formats.sas").write_text(
        """
        proc format;
            value $region_fmt 'NE'='Northeast' 'SW'='Southwest' other='Unknown';
        run;
        """,
        encoding="utf-8",
    )
    # Pattern 2: PROC SORT NODUPKEY
    (src / "01_dedup.sas").write_text(
        """
        proc sort data=bronze.raw_acct out=silver.acct_dedup nodupkey;
            by acct_id;
        run;
        """,
        encoding="utf-8",
    )
    # Pattern 3: Pure PROC SQL CTAS
    (src / "02_sql_agg.sas").write_text(
        """
        proc sql;
            create table gold.region_totals as
            select region, sum(balance) as total_bal
            from silver.acct_dedup
            group by region
            order by region;
        quit;
        """,
        encoding="utf-8",
    )
    # Pattern 4: Simple DATA subset/filter
    (src / "03_filter.sas").write_text(
        """
        data gold.high_bal;
            set gold.region_totals;
            where total_bal >= 100;
            keep region total_bal;
        run;
        """,
        encoding="utf-8",
    )
    # Complex stateful script MUST hand off to LLM swarm!
    (src / "04_complex_retain.sas").write_text(
        """
        data silver.running;
            set silver.acct_dedup;
            by acct_id;
            retain cum_bal 0;
            if first.acct_id then cum_bal = 0;
            cum_bal + balance;
        run;
        """,
        encoding="utf-8",
    )

    (inputs / "raw_acct.csv").write_text(
        "acct_id,region,balance\nA1,NE,60\nA1,NE,999\nA2,NE,80\nA3,SW,50\n",
        encoding="utf-8",
    )

    units = {u.unit_id: u for u in SASSourcePlugin().discover(src)}
    compiler = SASDeterministicPrecompiler(catalog="corp_prod", default_schema="silver")

    fmt_maps = extract_proc_format_maps((src / "00_formats.sas").read_text(encoding="utf-8"))
    assert fmt_maps["$region_fmt"]["NE"] == "Northeast"

    r0 = compiler.try_precompile(units["00_formats"])
    r1 = compiler.try_precompile(units["01_dedup"])
    r2 = compiler.try_precompile(units["02_sql_agg"])
    r3 = compiler.try_precompile(units["03_filter"])
    r4 = compiler.try_precompile(units["04_complex_retain"])

    assert r0.compiled_deterministically and r0.patterns_compiled == ["PROC_FORMAT"]
    assert r1.compiled_deterministically and r1.patterns_compiled == ["PROC_SORT_NODUPKEY"]
    assert r2.compiled_deterministically and r2.patterns_compiled == ["PROC_SQL_CTAS"]
    assert r3.compiled_deterministically and r3.patterns_compiled == ["DATA_STEP_SUBSET_FILTER"]
    assert r4.compiled_deterministically is False
    assert "SAS_RETAIN_OR_BY_FLAG" in r4.unsupported_constructs

    # Execute compiled modules sequentially (00 -> 01 -> 02 -> 03) with ZERO LLM tokens!
    for res in (r0, r1, r2, r3):
        mod_file = tmp_path / f"{res.unit_id}.py"
        mod_file.write_text(res.code, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(f"pre_{res.unit_id}", str(mod_file))
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        mod.run_local(inputs, outputs)

    high_bal_text = (outputs / "high_bal.csv").read_text(encoding="utf-8")
    assert "NE,140" in high_bal_text
    assert "SW" not in high_bal_text  # SW total is 50 < 100


@pytest.mark.asyncio
async def test_orchestrator_uses_zero_llm_calls_for_precompilable_unit(tmp_path: Path) -> None:
    src = tmp_path / "src"
    inputs = tmp_path / "inputs"
    baselines = tmp_path / "baselines"
    src.mkdir()
    inputs.mkdir()
    baselines.mkdir()

    (src / "01_sort.sas").write_text(
        "proc sort data=bronze.raw_t out=silver.sorted_t nodupkey; by id; run;\n",
        encoding="utf-8",
    )
    (inputs / "raw_t.csv").write_text("id,val\n2,20\n1,10\n1,99\n", encoding="utf-8")
    (baselines / "sorted_t.csv").write_text("id,val\n1,10\n2,20\n", encoding="utf-8")

    worker_calls = {"count": 0}

    class _ArchitectOnlyBackend:
        async def run_agent(self, **kwargs: Any) -> AgentResponse:
            ctx = kwargs.get("context") or {}
            if ctx.get("role") == "neon_architecture_contract":
                return AgentResponse(
                    text=json.dumps(
                        {
                            "naming_conventions": {"catalog": "c"},
                            "shared_utilities_module": "shared/sas_compat.py",
                            "shared_utilities_code": "X = 1\n",
                            "semantic_rules": [],
                            "table_mapping": {},
                            "wave_notes": {},
                        }
                    ),
                    model="mock-neon",
                )
            worker_calls["count"] += 1
            raise AssertionError("Hydrogen LLM worker should NOT be called for $0-token pre-compiled unit!")

    cfg = MigrationConfig(
        project_name="zero-token-proof",
        source_dir=src,
        output_dir=tmp_path / "out",
        golden_inputs_dir=inputs,
        golden_baselines_dir=baselines,
        state_db_path=tmp_path / "state.db",
    )
    cfg.databricks.execution_mode = "local_python"
    src_plugin = registry.get_source("sas")
    plan = DAGWavePlanner().build_plan(
        project_name="zero-token-proof",
        source_platform="sas",
        target_platform="databricks",
        units=src_plugin.discover(src),
    )
    store = StateStore(cfg.state_db_path)
    orch = NeonOrchestrator(
        config=cfg,
        source_plugin=src_plugin,
        target_plugin=registry.get_target("databricks"),
        backend=_ArchitectOnlyBackend(),  # type: ignore[arg-type]
        state=store,
    )
    metrics = await orch.run_migration(plan)
    assert metrics.units_verified == 1
    assert metrics.hydrogen_calls == 0
    assert worker_calls["count"] == 0
    u_state = store.get_unit("01_sort")
    assert u_state is not None and u_state.status == UnitStatus.PARITY_VERIFIED


# =========================================================================
# 2. Agent-to-Deterministic Rule Distiller Tests
# =========================================================================


def test_rule_distiller_extracts_helpers_and_enriches_shared_compat(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "distill.db")
    out_dir = tmp_path / "out"
    distiller = RuleDistiller(store, out_dir)

    sample_code = """
from __future__ import annotations

def sas_round_half_up(val: float, digits: int = 2) -> float:
    scale = 10 ** digits
    return int(val * scale + (0.5 if val >= 0 else -0.5)) / scale

def run_local(inputs_dir, outputs_dir):
    return {}
"""
    helpers = extract_reusable_helpers(sample_code)
    assert len(helpers) == 1 and helpers[0][0] == "sas_round_half_up"

    unit = MigrationUnit(
        unit_id="02_feature_eng",
        source_path="02_feature_eng.sas",
        absolute_path=str(tmp_path / "02_feature_eng.sas"),
        hazards=[
            SemanticHazard(
                code="SAS_MISSING_COMPARISON",
                severity=HazardSeverity.CRITICAL,
                title="SAS missing comparison",
                description="Missing < -inf",
                mitigation_hint="Use sas_round_half_up",
            )
        ],
    )
    artifact = GeneratedArtifact(
        unit_id="02_feature_eng",
        target_path="jobs/02_feature_eng.py",
        code=sample_code,
        translation_notes=["Neon root cause: IEEE 754 banker rounding drifted from SAS half-up round()."],
    )
    contract = ArchitectureContract(
        project_name="distill-test",
        shared_utilities_module="shared/sas_compat.py",
        shared_utilities_code='"""Shared helpers."""\n\nfrom __future__ import annotations\n',
    )

    rules = distiller.distill_from_verified_repair(unit=unit, artifact=artifact, contract=contract)
    assert len(rules) == 2
    assert len(store.list_distilled_rules()) == 2
    compat_src = (out_dir / "shared" / "sas_compat.py").read_text(encoding="utf-8")
    assert "def sas_round_half_up(" in compat_src
    assert any("half-up round()" in r for r in contract.semantic_rules)

    # CLI `stratashift rules` inspects and exports distilled rules
    rules_json = tmp_path / "rules.json"
    res = runner.invoke(app, ["rules", "--state-db", str(tmp_path / "distill.db"), "--json-out", str(rules_json)])
    assert res.exit_code == 0
    assert len(json.loads(rules_json.read_text(encoding="utf-8"))) == 2


# =========================================================================
# 3. Native Enterprise Cloud LLM Presets (Azure OpenAI, AWS Bedrock, Vertex AI)
# =========================================================================


def test_azure_openai_aws_bedrock_and_vertex_ai_presets(monkeypatch: pytest.MonkeyPatch) -> None:
    # 3a. Azure OpenAI deployment URL + api-key header
    monkeypatch.setenv("AZURE_OPENAI_ENDPOINT", "https://corp-aoai.openai.azure.com/")
    monkeypatch.setenv("AZURE_OPENAI_API_KEY", "az-secret-key")
    monkeypatch.setenv("AZURE_OPENAI_DEPLOYMENT", "gpt-41-prod")

    captured: list[tuple[str, dict[str, str]]] = []

    class _AzResp:
        status_code = 200
        headers: dict[str, str] = {}

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict[str, Any]:
            return {
                "id": "az-1",
                "choices": [{"message": {"role": "assistant", "content": "Azure OK"}}],
                "usage": {"prompt_tokens": 11, "completion_tokens": 5},
            }

    class _AzSess:
        def post(self, url: str, headers: dict[str, str], **_kwargs: Any) -> _AzResp:
            captured.append((url, headers))
            return _AzResp()

    az_cfg = ModelConfig(
        primary_model="gpt-41-prod",
        gateway=GatewayConfig(provider="azure_openai", requests_per_minute=6000),
    )
    az_backend = create_backend(az_cfg)
    assert isinstance(az_backend, EnterpriseGatewayBackend)
    az_backend._session = _AzSess()  # type: ignore[assignment]
    az_resp = asyncio.run(
        az_backend.run_agent(model="gpt-41-prod", thinking_level="low", system_instruction="sys", prompt="hi")
    )
    assert az_resp.text == "Azure OK"
    assert "/openai/deployments/gpt-41-prod/chat/completions?api-version=2024-10-21" in captured[0][0]
    assert captured[0][1]["api-key"] == "az-secret-key"

    # 3b. AWS Bedrock Converse API multi-turn tool loop (mocked boto3 runtime client)
    class _FakeBedrockClient:
        def __init__(self) -> None:
            self.calls = 0

        def converse(self, **_kwargs: Any) -> dict[str, Any]:
            self.calls += 1
            if self.calls == 1:
                return {
                    "usage": {"inputTokens": 20, "outputTokens": 10},
                    "output": {
                        "message": {
                            "role": "assistant",
                            "content": [{"toolUse": {"toolUseId": "t1", "name": "ping", "input": {"x": 1}}}],
                        }
                    },
                }
            return {
                "usage": {"inputTokens": 15, "outputTokens": 8},
                "output": {"message": {"role": "assistant", "content": [{"text": "Bedrock OK"}]}},
            }

    br_cfg = ModelConfig(
        primary_model="us.anthropic.claude-sonnet-4-20250514-v1:0",
        gateway=GatewayConfig(provider="aws_bedrock", aws_region="us-east-1", requests_per_minute=6000),
    )
    br_backend = create_backend(br_cfg)
    assert isinstance(br_backend, EnterpriseGatewayBackend)
    br_backend._bedrock_client = _FakeBedrockClient()
    br_resp = asyncio.run(
        br_backend.run_agent(
            model="us.anthropic.claude-sonnet-4-20250514-v1:0",
            thinking_level="medium",
            system_instruction="sys",
            prompt="hello",
            tools=[ToolDefinition(name="ping", description="ping", parameters={}, handler=lambda x: {"pong": x})],
        )
    )
    assert br_resp.text == "Bedrock OK"
    assert br_resp.tool_calls_executed == 1
    assert br_resp.input_tokens == 35

    # 3c. Vertex AI validation (must raise RuntimeError even when optional google-genai is absent)
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    monkeypatch.setitem(sys.modules, "google", None)
    with pytest.raises(RuntimeError, match="gcp_project or GOOGLE_CLOUD_PROJECT"):
        create_backend(ModelConfig(gateway=GatewayConfig(provider="vertex_ai")))
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    with pytest.raises(RuntimeError, match="Missing Gemini API key"):
        create_backend(ModelConfig(gateway=GatewayConfig(provider="gemini_interactions")))

    monkeypatch.delenv("ENTERPRISE_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    profile = EnvironmentProber(offline=True).probe()
    assert profile.recommended_llm_mode == "azure_openai"
    adapted = build_adapted_config(profile)
    assert adapted.models.gateway.provider == "azure_openai"


# =========================================================================
# 4. CLI `stratashift precompile` & MCP `stratashift_precompile`
# =========================================================================


def test_v06_precompile_cli_and_mcp(tmp_path: Path) -> None:
    src = tmp_path / "sas_p"
    src.mkdir()
    (src / "01_sort.sas").write_text("proc sort data=bronze.a out=silver.a nodupkey; by id; run;\n", encoding="utf-8")

    out_dir = tmp_path / "pre_out"
    res = runner.invoke(app, ["precompile", str(src), "--out-dir", str(out_dir)])
    assert res.exit_code == 0
    assert (out_dir / "jobs" / "01_sort.py").exists()

    srv = StrataShiftMCPServer()
    mcp_res = srv.handle_tool_call("stratashift_precompile", {"source_dir": str(src)})
    assert mcp_res["compiled_deterministically"] == 1
    assert mcp_res["estimated_tokens_saved"] > 0
