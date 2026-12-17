"""Tests for enterprise stack adaptations: AI Gateway, messy SAS/Excel/EGP/logs, waivers, Spark SQL, MCP."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path
from typing import Any

import pytest

from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import ToolDefinition, create_backend
from stratashift.config import GatewayConfig, ModelConfig
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import MigrationDisposition, ParityWaiver
from stratashift.parity.engine import ParityEngine
from stratashift.parity.loaders import TabularDataset
from stratashift.parity.spark_parity import generate_spark_parity_sql
from stratashift.plugins import DAGWavePlanner, SASSourcePlugin
from stratashift.plugins.excel_bridge import generate_excel_bridge_assets
from stratashift.plugins.sas_log_analyzer import extract_mprint_code

MESSY_SAS_DIR = (
    Path(__file__).resolve().parent.parent
    / "examples"
    / "enterprise_messy_sas"
    / "sas_source"
)


class _FakeResponse:
    def __init__(self, status_code: int, payload: dict[str, Any], headers: dict[str, str] | None = None) -> None:
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self) -> dict[str, Any]:
        return self._payload


class _FakeSession:
    def __init__(self, responses: list[_FakeResponse]) -> None:
        self._responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, **kwargs: Any) -> _FakeResponse:
        self.calls.append({"url": url, **kwargs})
        return self._responses.pop(0)


@pytest.mark.asyncio
async def test_enterprise_gateway_anthropic_opus_tool_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ENTERPRISE_AI_GATEWAY_TOKEN", "corp-jwt-token")
    session = _FakeSession(
        [
            _FakeResponse(
                200,
                {
                    "id": "msg_1",
                    "usage": {"input_tokens": 120, "output_tokens": 45},
                    "content": [
                        {"type": "tool_use", "id": "tu_1", "name": "ping", "input": {"val": "ok"}}
                    ],
                },
            ),
            _FakeResponse(
                200,
                {
                    "id": "msg_2",
                    "usage": {"input_tokens": 180, "output_tokens": 60},
                    "content": [{"type": "text", "text": '{"status": "migrated"}'}],
                },
            ),
        ]
    )

    cfg = ModelConfig(
        primary_model="claude-opus-5-5",
        gateway=GatewayConfig(
            provider="anthropic_gateway",
            base_url="https://ai-gateway.corp.internal/anthropic/v1",
            extra_headers={"X-Cost-Center": "CC-4200"},
            requests_per_minute=6000,
        ),
    )
    backend = EnterpriseGatewayBackend(cfg, session=session)  # type: ignore[arg-type]

    tool = ToolDefinition(
        name="ping",
        description="Echo tool",
        parameters={"type": "object", "properties": {"val": {"type": "string"}}},
        handler=lambda val: {"echo": val},
    )
    resp = await backend.run_agent(
        model="claude-opus-5-5",
        thinking_level="high",
        system_instruction="You are Opus 5.5",
        prompt="Migrate SAS job",
        tools=[tool],
    )

    assert resp.text == '{"status": "migrated"}'
    assert resp.tool_calls_executed == 1
    assert resp.input_tokens == 300
    assert resp.output_tokens == 105
    assert session.calls[0]["url"].endswith("/messages")
    assert session.calls[0]["headers"]["X-Cost-Center"] == "CC-4200"
    assert session.calls[0]["headers"]["Authorization"] == "Bearer corp-jwt-token"
    assert "thinking" in session.calls[0]["json"]


@pytest.mark.asyncio
async def test_enterprise_gateway_openai_retries_on_429(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ENTERPRISE_AI_GATEWAY_TOKEN", "corp-key")
    session = _FakeSession(
        [
            _FakeResponse(429, {"error": "rate_limited"}, headers={"Retry-After": "0"}),
            _FakeResponse(
                200,
                {
                    "id": "chatcmpl_1",
                    "usage": {"prompt_tokens": 50, "completion_tokens": 20},
                    "choices": [{"message": {"role": "assistant", "content": "done"}}],
                },
            ),
        ]
    )
    cfg = ModelConfig(
        worker_model="corp/claude-sonnet-4-5",
        gateway=GatewayConfig(
            provider="openai_gateway",
            base_url="https://ai-gateway.corp.internal/openai/v1",
            requests_per_minute=6000,
        ),
    )
    backend = EnterpriseGatewayBackend(cfg, session=session)  # type: ignore[arg-type]
    resp = await backend.run_agent(
        model="corp/claude-sonnet-4-5",
        thinking_level="medium",
        system_instruction="Worker",
        prompt="Test",
    )
    assert resp.text == "done"
    assert len(session.calls) == 2
    assert isinstance(create_backend(cfg), EnterpriseGatewayBackend)


def test_messy_enterprise_sas_discovery_triage_excel_and_logs(tmp_path: Path) -> None:
    plugin = SASSourcePlugin()
    units = plugin.discover(MESSY_SAS_DIR)
    by_id = {u.unit_id: u for u in units}

    # Unit 1: Network-drive Excel reads/writes + HASH + messy companion .log -> Tier B Re-Engineer
    u1 = by_id["01_load_network_excel_rates"]
    assert u1.disposition == MigrationDisposition.TIER_B_REENGINEER
    assert len(u1.external_files) == 3
    assert all(f.is_network_share for f in u1.external_files)
    assert any("rate_cards_2026.xlsx" in f.raw_path and f.direction == "read" for f in u1.external_files)
    assert any("weekly_treasury.xlsx" in f.raw_path and f.direction == "write" for f in u1.external_files)
    assert {"SAS_EXCEL_NETWORK_IO", "SAS_HASH_OR_POINT_ACCESS", "SAS_ODS_REPORT_DELIVERABLE"} <= {
        h.code for h in u1.hazards
    }
    log_codes = {a.code for a in u1.log_anomalies}
    assert {
        "SAS_LOG_CHAR_TO_NUM",
        "SAS_LOG_LENGTH_TRUNCATION",
        "SAS_LOG_MERGE_REPEAT_BY",
        "SAS_LOG_DIV_BY_ZERO",
    } <= log_codes

    # Verify MPRINT extraction from companion .log
    mprint = extract_mprint_code(MESSY_SAS_DIR / "01_load_network_excel_rates.log")
    assert "silver.priced_positions_ne" in mprint
    assert "silver.priced_positions_we" in mprint

    # Unit 2: CALL EXECUTE dynamic codegen -> Tier B Re-Engineer
    u2 = by_id["02_dynamic_call_execute_etl"]
    assert u2.disposition == MigrationDisposition.TIER_B_REENGINEER
    assert "SAS_CALL_EXECUTE_DYNAMIC" in {h.code for h in u2.hazards}

    # Unit 3: PROC LOGISTIC + EMAIL -> Tier C Replace
    u3 = by_id["03_pd_logistic_scorecard"]
    assert u3.disposition == MigrationDisposition.TIER_C_REPLACE
    assert {"SAS_STATISTICAL_OR_PROC", "SAS_OS_SHELL_EXEC"} <= {h.code for h in u3.hazards}

    # Unit 4: Clean PROC SQL -> Tier A Autonomous
    u4 = by_id["04_clean_sql_mart"]
    assert u4.disposition == MigrationDisposition.TIER_A_AUTONOMOUS

    # Generate Excel Bridge assets and confirm manifest + bridge module exist
    plan = DAGWavePlanner().build_plan(
        project_name="messy-corp",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    bridge = generate_excel_bridge_assets(
        plan=plan,
        catalog="corp_treasury",
        output_dir=tmp_path / "excel_out",
    )
    assert bridge["total_external_refs"] == 3
    assert bridge["inbound_count"] == 2
    assert bridge["outbound_count"] == 2  # LIBNAME XLSX is read_write + ODS EXCEL is write
    assert Path(bridge["manifest_path"]).exists()
    assert Path(bridge["bridge_module_path"]).exists()


def test_egp_archive_discovery(tmp_path: Path) -> None:
    egp_path = tmp_path / "treasury_flow.egp"
    with zipfile.ZipFile(egp_path, "w") as zf:
        zf.writestr(
            "code/step1.sas",
            "proc sql; create table silver.out1 as select * from bronze.in1; quit;\n",
        )
    units = SASSourcePlugin().discover(tmp_path)
    assert len(units) == 1
    assert units[0].source_path == "treasury_flow.egp::code/step1.sas"
    assert "silver.out1" in units[0].outputs_written


def test_parity_waivers_allow_approved_fix_forward_divergences() -> None:
    legacy = TabularDataset(
        name="priced_positions",
        columns=["account_id", "product_code", "effective_rate"],
        rows=[
            {"account_id": "A1", "product_code": "MORTGAG", "effective_rate": 425.0},  # SAS truncated
            {"account_id": "A2", "product_code": "HELOC", "effective_rate": 510.0},
        ],
    )
    target = TabularDataset(
        name="priced_positions",
        columns=["account_id", "product_code", "effective_rate"],
        rows=[
            {"account_id": "A1", "product_code": "MORTGAGE", "effective_rate": 425.0},  # Fixed forward
            {"account_id": "A2", "product_code": "HELOC", "effective_rate": 510.0},
        ],
    )

    # Without waiver -> fails parity
    strict_cert = ParityEngine().compare(
        unit_id="u1",
        dataset_name="priced_positions",
        legacy=legacy,
        target=target,
        key_columns=["account_id"],
    )
    assert strict_cert.passed is False
    assert strict_cert.mismatched_cell_count == 1

    # With signed fix-forward waiver -> passes parity and records waiver audit trail
    waiver = ParityWaiver(
        waiver_id="WVR-2026-001",
        dataset_name="priced_positions",
        column="product_code",
        category="fix_forward",
        reason="Fixed legacy SAS LENGTH $7 silent truncation on product_code.",
        approver="jane.doe@corp.internal",
        ticket_id="DATA-4812",
    )
    waived_cert = ParityEngine().compare(
        unit_id="u1",
        dataset_name="priced_positions",
        legacy=legacy,
        target=target,
        key_columns=["account_id"],
        waivers=[waiver],
    )
    assert waived_cert.passed is True
    assert waived_cert.waived_cell_count == 1
    assert len(waived_cert.applied_waivers) == 1
    assert waived_cert.applied_waivers[0].waiver_id == "WVR-2026-001"


def test_spark_parity_sql_and_mcp_server_roundtrip() -> None:
    sql_bundle = generate_spark_parity_sql(
        legacy_table="migration_baselines.treasury.priced_positions",
        target_table="migration_shadow.treasury.priced_positions",
        key_columns=["account_id"],
        compare_columns=["product_code", "effective_rate"],
        numeric_columns=["effective_rate"],
        redact_key_samples=True,
    )
    assert "BIT_XOR(XXHASH64(" in sql_bundle.tier3_checksum_sql
    assert "SHA2(" in sql_bundle.tier3_row_diff_sql
    assert "information_schema.columns" in sql_bundle.tier1_schema_sql

    mcp = StrataShiftMCPServer()
    init_resp = mcp.handle_request({"jsonrpc": "2.0", "id": 1, "method": "initialize"})
    assert init_resp is not None and init_resp["result"]["serverInfo"]["name"] == "stratashift"

    list_resp = mcp.handle_request({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
    assert list_resp is not None and len(list_resp["result"]["tools"]) == 15

    call_resp = mcp.handle_request(
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "stratashift_discover",
                "arguments": {"source_dir": str(MESSY_SAS_DIR)},
            },
        }
    )
    assert call_resp is not None and call_resp["result"]["isError"] is False
    parsed = json.loads(call_resp["result"]["content"][0]["text"])
    assert parsed["unit_count"] == 4
    assert parsed["external_excel_or_network_refs"] == 3
    assert parsed["disposition_summary"]["tier_a_autonomous"] == 1
    assert parsed["disposition_summary"]["tier_b_reengineer"] == 2
    assert parsed["disposition_summary"]["tier_c_replace"] == 1
