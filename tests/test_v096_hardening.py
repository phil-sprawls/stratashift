"""Regression tests for StrataShift v0.9.6 enterprise review hardening (fb4).

Covers all 6 findings:
1. No false passes on empty outputs or missing golden baselines.
2. Keyless whole-row multiset comparison + fixed-decimals numeric comparison.
3. Repair feedback always names differing columns (never `failing_columns=[]` on value drift).
4. SAS column metadata date/datetime normalization to SAS day numbers / seconds.
5. Gateway `stop_reason`/`finish_reason` truncation enforcement & SSE stream error handling.
6. Privacy mode redaction of raw execution errors & DLP scrubbing of tool results.
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend, GatewayStreamError
from stratashift.agents.gemini_runtime import GeminiInteractionsBackend, ToolDefinition
from stratashift.config import (
    DatabricksTargetConfig,
    GatewayConfig,
    MigrationConfig,
    ModelConfig,
    ParityConfig,
)
from stratashift.models import MigrationUnit, ParityCertificate
from stratashift.parity.engine import ParityEngine
from stratashift.parity.loaders import (
    TabularDataset,
    is_sas_date_format,
    is_sas_datetime_format,
    normalize_sas_date_to_days,
)
from stratashift.parity.verifier import ParityVerifier, sanitize_certificate_for_prompt

# ---------------------------------------------------------------------------
# 1. No False Passes (Empty Outputs / Missing Baselines)
# ---------------------------------------------------------------------------


def test_verifier_blocks_false_pass_on_empty_output_and_missing_baseline(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"
    in_dir = tmp_path / "in"
    base_dir = tmp_path / "base"
    for d in (out_dir, in_dir, base_dir):
        d.mkdir()

    cfg = MigrationConfig(
        source_dir=tmp_path,
        output_dir=out_dir,
        golden_inputs_dir=in_dir,
        golden_baselines_dir=base_dir,
        databricks=DatabricksTargetConfig(execution_mode="local_python"),
    )
    verifier = ParityVerifier(config=cfg)

    # 1a. Non-library module producing nothing MUST FAIL (no score=1.0 false pass!)
    empty_unit = MigrationUnit(
        unit_id="empty_etl",
        source_path="empty_etl.sas",
        absolute_path=str(tmp_path / "empty_etl.sas"),
        unit_type="etl_script",
        outputs_written=["silver.result_tbl"],
    )
    empty_code = "def run_local(inputs_dir, outputs_dir):\n    return {}\n"
    certs_empty = verifier.verify(empty_unit, empty_code)
    assert len(certs_empty) == 1
    assert certs_empty[0].passed is False
    assert certs_empty[0].overall_score == 0.0

    # 1b. Macro library with NO expected outputs still passes cleanly
    lib_unit = MigrationUnit(
        unit_id="common_macros",
        source_path="common_macros.sas",
        absolute_path=str(tmp_path / "common_macros.sas"),
        unit_type="macro_library",
        outputs_written=[],
    )
    certs_lib = verifier.verify(lib_unit, empty_code)
    assert len(certs_lib) == 1
    assert certs_lib[0].passed is True

    # 1c. Output produced with NO golden baseline MUST FAIL by default
    prod_code = (
        "def run_local(inputs_dir, outputs_dir):\n"
        "    p = outputs_dir / 'orphan_tbl.csv'\n"
        "    p.write_text('id,v\\n1,10\\n', encoding='utf-8')\n"
        "    return {'orphan_tbl': p}\n"
    )
    certs_nobase = verifier.verify(empty_unit, prod_code)
    assert len(certs_nobase) == 1
    assert certs_nobase[0].passed is False
    assert certs_nobase[0].overall_score == 0.0

    # 1d. Explicit opt-in allow_missing_baseline=True allows missing baseline when requested
    cfg.parity.allow_missing_baseline = True
    verifier_opt = ParityVerifier(config=cfg)
    certs_opt = verifier_opt.verify(empty_unit, prod_code)
    assert certs_opt[0].passed is True


# ---------------------------------------------------------------------------
# 2. Keyless Whole-Row Multiset Comparison & Fixed-Decimals Comparison
# ---------------------------------------------------------------------------


def test_keyless_whole_row_multiset_and_fixed_decimals_comparison() -> None:
    # Shuffled keyless rows with duplicate first column ("EAST") — must match 100% without col-0 collisions
    leg = TabularDataset(
        name="summary",
        columns=["region", "product", "amount"],
        rows=[
            {"region": "EAST", "product": "A", "amount": 100.0},
            {"region": "EAST", "product": "B", "amount": 250.0},
            {"region": "EAST", "product": "A", "amount": 100.0},
            {"region": "WEST", "product": "C", "amount": 50.0},
        ],
    )
    tgt_shuffled = TabularDataset(
        name="summary",
        columns=["region", "product", "amount"],
        rows=[
            {"region": "WEST", "product": "C", "amount": 50.0},
            {"region": "EAST", "product": "A", "amount": 100.0},
            {"region": "EAST", "product": "B", "amount": 250.0},
            {"region": "EAST", "product": "A", "amount": 100.0},
        ],
    )
    cert_ok = ParityEngine(ParityConfig()).compare(
        unit_id="u1", dataset_name="summary", legacy=leg, target=tgt_shuffled, key_columns=None
    )
    assert cert_ok.passed is True
    assert cert_ok.key_columns == []

    # Large number relative tolerance trap: 12,345,678.90 vs 12,345,800 MUST FAIL under fixed_decimals
    leg_big = TabularDataset(
        name="totals",
        columns=["bucket", "amt"],
        rows=[{"bucket": "ALL", "amt": 12345678.90}],
    )
    tgt_big = TabularDataset(
        name="totals",
        columns=["bucket", "amt"],
        rows=[{"bucket": "ALL", "amt": 12345800.00}],
    )
    cert_fixed_fail = ParityEngine(
        ParityConfig(comparison_mode="fixed_decimals", fixed_decimal_places=2)
    ).compare(unit_id="u2", dataset_name="totals", legacy=leg_big, target=tgt_big, key_columns=None)
    assert cert_fixed_fail.passed is False
    assert cert_fixed_fail.mismatched_cell_count == 1
    assert [c.column for c in cert_fixed_fail.column_diffs if not c.passed] == ["amt"]

    # Sub-cent rounding matches at 2dp, while rates at 6dp catch smaller rate differences
    leg_rate = TabularDataset(name="rates", columns=["id", "rate"], rows=[{"id": "1", "rate": 0.012345}])
    tgt_rate = TabularDataset(name="rates", columns=["id", "rate"], rows=[{"id": "1", "rate": 0.014567}])
    cert_rate_6dp = ParityEngine(
        ParityConfig(comparison_mode="fixed_decimals", fixed_decimal_places=6)
    ).compare(unit_id="u3", dataset_name="rates", legacy=leg_rate, target=tgt_rate, key_columns=["id"])
    assert cert_rate_6dp.passed is False


# ---------------------------------------------------------------------------
# 3. Repair Feedback Names Differing Columns (Never `failing_columns=[]` on Value Drift)
# ---------------------------------------------------------------------------


def test_repair_feedback_names_columns_with_offsetting_cell_diffs(tmp_path: Path) -> None:
    # Classic offsetting swap: row counts, sums, means, mins, maxes, and nulls ALL match!
    leg_csv = tmp_path / "leg.csv"
    tgt_csv = tmp_path / "tgt.csv"
    leg_csv.write_text("id,amount,status\n1,100.0,ACTIVE\n2,200.0,ACTIVE\n", encoding="utf-8")
    tgt_csv.write_text("id,amount,status\n1,200.0,ACTIVE\n2,100.0,ACTIVE\n", encoding="utf-8")

    for eng_name in ("python", "duckdb"):
        cert = ParityEngine(ParityConfig(engine=eng_name)).compare_files(  # type: ignore[arg-type]
            unit_id="swap_unit",
            dataset_name="ledger",
            legacy_path=leg_csv,
            target_path=tgt_csv,
            key_columns=["id"],
        )
        assert cert.passed is False
        assert cert.mismatched_cell_count == 2

        amt_diff = next(c for c in cert.column_diffs if c.column == "amount")
        assert amt_diff.passed is False
        assert amt_diff.mismatched_cells == 2

        diag = sanitize_certificate_for_prompt(cert, share_data_samples=False, key_columns=["id"])
        assert diag["failing_column_names"] == ["amount"]
        assert len(diag["failing_columns"]) == 1
        assert diag["failing_columns"][0]["column"] == "amount"
        assert diag["failing_columns"][0]["mismatched_cells"] == 2
        assert "sample_diffs" not in diag


# ---------------------------------------------------------------------------
# 4. SAS Column Metadata Date Normalization to SAS Day Numbers
# ---------------------------------------------------------------------------


def test_sas_metadata_normalizes_dates_to_sas_day_numbers() -> None:
    assert is_sas_date_format("DATE9.") is True
    assert is_sas_date_format("MMDDYY10.") is True
    assert is_sas_date_format("DATETIME20.") is False
    assert is_sas_datetime_format("DATETIME20.") is True
    assert normalize_sas_date_to_days("1960-01-01") == 0
    assert normalize_sas_date_to_days("15JAN2025") == (date(2025, 1, 15) - date(1960, 1, 1)).days

    sas_day_2025_01_15 = (date(2025, 1, 15) - date(1960, 1, 1)).days
    sas_sec = (datetime(2025, 1, 15, 12, 0, 0) - datetime(1960, 1, 1, 0, 0, 0)).total_seconds()

    leg = TabularDataset(
        name="claims",
        columns=["claim_id", "service_dt", "created_ts"],
        rows=[{"claim_id": "C1", "service_dt": sas_day_2025_01_15, "created_ts": sas_sec}],
        column_formats={"service_dt": "DATE9.", "created_ts": "DATETIME20."},
    )
    tgt = TabularDataset(
        name="claims",
        columns=["claim_id", "service_dt", "created_ts"],
        rows=[{"claim_id": "C1", "service_dt": "2025-01-15", "created_ts": "2025-01-15T12:00:00"}],
    )
    cert = ParityEngine(ParityConfig()).compare(
        unit_id="u_dates", dataset_name="claims", legacy=leg, target=tgt, key_columns=["claim_id"]
    )
    assert cert.passed is True

    # Off-by-one day MUST fail and report `service_dt`
    tgt_bad = TabularDataset(
        name="claims",
        columns=["claim_id", "service_dt", "created_ts"],
        rows=[{"claim_id": "C1", "service_dt": date(2025, 1, 16), "created_ts": "2025-01-15T12:00:00"}],
    )
    cert_bad = ParityEngine(ParityConfig()).compare(
        unit_id="u_dates", dataset_name="claims", legacy=leg, target=tgt_bad, key_columns=["claim_id"]
    )
    assert cert_bad.passed is False
    diag = sanitize_certificate_for_prompt(cert_bad, share_data_samples=False)
    assert "service_dt" in diag["failing_column_names"]


# ---------------------------------------------------------------------------
# 5. Gateway Client Enforces `stop_reason` / `finish_reason` & Stream Errors
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_gateway_rejects_truncated_stop_reason_and_sse_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TEST_GW_TOK", "tok123")

    class _FakeResp:
        def __init__(self, *, json_body: dict[str, Any] | None = None, sse_lines: list[str] | None = None) -> None:
            self.status_code = 200
            self.headers: dict[str, str] = {}
            self._json = json_body
            self._sse = sse_lines or []

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict[str, Any]:
            assert self._json is not None
            return self._json

        def iter_lines(self, decode_unicode: bool = True) -> Any:
            del decode_unicode
            return iter(self._sse)

    # 5a. Anthropic stop_reason="max_tokens" MUST fail loudly
    class _TruncatedAnthropicSession:
        def post(self, _url: str, **_kwargs: Any) -> _FakeResp:
            return _FakeResp(
                json_body={
                    "id": "m1",
                    "stop_reason": "max_tokens",
                    "content": [{"type": "text", "text": "def run_databricks(spark): # cut off..."}],
                    "usage": {"input_tokens": 10, "output_tokens": 4096},
                }
            )

    cfg_ant = ModelConfig(
        gateway=GatewayConfig(
            provider="anthropic_gateway",
            base_url="https://gw.corp.internal/v1",
            token_env="TEST_GW_TOK",
            requests_per_minute=6000,
        )
    )
    ant_backend = EnterpriseGatewayBackend(cfg_ant, session=_TruncatedAnthropicSession())  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="truncated/halted.*max_tokens"):
        await ant_backend.run_agent(
            model="claude-sonnet-4-5", thinking_level="low", system_instruction="sys", prompt="hi"
        )

    # 5b. Anthropic SSE error event MUST raise GatewayStreamError
    class _ErrorStreamSession:
        def post(self, _url: str, **_kwargs: Any) -> _FakeResp:
            return _FakeResp(
                sse_lines=[
                    "event: error",
                    'data: {"type":"error","error":{"type":"overloaded_error","message":"gateway overload"}}',
                ]
            )

    cfg_stream = ModelConfig(
        gateway=GatewayConfig(
            provider="anthropic_gateway",
            base_url="https://gw.corp.internal/v1",
            token_env="TEST_GW_TOK",
            stream=True,
            requests_per_minute=6000,
        )
    )
    stream_backend = EnterpriseGatewayBackend(cfg_stream, session=_ErrorStreamSession())  # type: ignore[arg-type]
    with pytest.raises(GatewayStreamError, match="Anthropic SSE stream error"):
        await stream_backend.run_agent(
            model="claude-sonnet-4-5", thinking_level="low", system_instruction="sys", prompt="hi"
        )

    # 5c. Abruptly cut off SSE stream without message_stop MUST raise GatewayStreamError
    class _PrematureEOFStreamSession:
        def post(self, _url: str, **_kwargs: Any) -> _FakeResp:
            return _FakeResp(
                sse_lines=[
                    'data: {"type":"message_start","message":{"id":"m2","usage":{"input_tokens":5}}}',
                    'data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial"}}',
                ]
            )

    eof_backend = EnterpriseGatewayBackend(cfg_stream, session=_PrematureEOFStreamSession())  # type: ignore[arg-type]
    with pytest.raises(GatewayStreamError, match="ended prematurely"):
        await eof_backend.run_agent(
            model="claude-sonnet-4-5", thinking_level="low", system_instruction="sys", prompt="hi"
        )

    # 5d. OpenAI finish_reason="length" MUST fail loudly
    class _TruncatedOpenAISession:
        def post(self, _url: str, **_kwargs: Any) -> _FakeResp:
            return _FakeResp(
                json_body={
                    "id": "cmpl_1",
                    "choices": [{"message": {"role": "assistant", "content": "cut"}, "finish_reason": "length"}],
                    "usage": {"prompt_tokens": 5, "completion_tokens": 100},
                }
            )

    cfg_oai = ModelConfig(
        gateway=GatewayConfig(
            provider="openai_gateway",
            base_url="https://gw.corp.internal/v1",
            token_env="TEST_GW_TOK",
            requests_per_minute=6000,
        )
    )
    oai_backend = EnterpriseGatewayBackend(cfg_oai, session=_TruncatedOpenAISession())  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="truncated/filtered.*length"):
        await oai_backend.run_agent(
            model="gpt-4.1", thinking_level="low", system_instruction="sys", prompt="hi"
        )


# ---------------------------------------------------------------------------
# 6. Privacy: Redact Raw Execution Errors & DLP-Scrub Tool Results
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_privacy_redacts_execution_error_text_and_scrubs_tool_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 6a. Execution error containing sensitive row data MUST be redacted in privacy mode
    secret_ssn = "123-45-6789"
    secret_name = "JANE_SECRET_DOE"
    err_cert = ParityCertificate(
        certificate_id="c_err",
        unit_id="u_err",
        dataset_name="patients",
        passed=False,
        overall_score=0.0,
        diagnostic_summary=f"Execution error during parity run: ValueError: cannot cast '{secret_name}' ({secret_ssn}) to int",
    )
    diag = sanitize_certificate_for_prompt(err_cert, share_data_samples=False)
    assert "ValueError" in diag["summary"]
    assert "redacted in privacy mode" in diag["summary"]
    assert secret_ssn not in diag["summary"]
    assert secret_name not in diag["summary"]

    # 6b. Gateway tool results MUST be DLP-scrubbed before being sent back to the LLM
    monkeypatch.setenv("TEST_GW_TOK", "tok123")
    sent_payloads: list[dict[str, Any]] = []

    class _ToolLoopSession:
        def __init__(self) -> None:
            self.turn = 0

        def post(self, _url: str, **kwargs: Any) -> Any:
            sent_payloads.append(dict(kwargs.get("json") or {}))
            self.turn += 1
            if self.turn == 1:
                body = {
                    "id": "m_t1",
                    "stop_reason": "tool_use",
                    "content": [{"type": "tool_use", "id": "tu_1", "name": "read_file", "input": {}}],
                    "usage": {"input_tokens": 10, "output_tokens": 10},
                }
            else:
                body = {
                    "id": "m_t2",
                    "stop_reason": "end_turn",
                    "content": [{"type": "text", "text": "done"}],
                    "usage": {"input_tokens": 10, "output_tokens": 5},
                }

            class _R:
                status_code = 200
                headers: dict[str, str] = {}

                def raise_for_status(self) -> None:
                    return None

                def json(self) -> dict[str, Any]:
                    return body

            return _R()

    cfg = ModelConfig(
        gateway=GatewayConfig(
            provider="anthropic_gateway",
            base_url="https://gw.corp.internal/v1",
            token_env="TEST_GW_TOK",
            requests_per_minute=6000,
        )
    )
    gw = EnterpriseGatewayBackend(cfg, session=_ToolLoopSession())  # type: ignore[arg-type]
    leaky_tool = ToolDefinition(
        name="read_file",
        description="Read legacy script",
        parameters={"type": "object", "properties": {}},
        handler=lambda: {"content": f"CONNECT TO oracle (USER=svc PASSWORD=SuperSecret99); /* {secret_ssn} */"},
    )
    await gw.run_agent(
        model="claude-sonnet-4-5",
        thinking_level="low",
        system_instruction="sys",
        prompt="go",
        tools=[leaky_tool],
    )
    second_turn_str = str(sent_payloads[1])
    assert "SuperSecret99" not in second_turn_str
    assert secret_ssn not in second_turn_str

    # 6c. Gemini runtime tool results are ALSO DLP-scrubbed
    gemini_inputs: list[Any] = []

    class _FakeGeminiInteractions:
        async def create(self, **kwargs: Any) -> Any:
            gemini_inputs.append(kwargs.get("input"))
            if len(gemini_inputs) == 1:
                return SimpleNamespace(
                    id="g1",
                    usage=SimpleNamespace(total_input_tokens=5, total_output_tokens=5),
                    steps=[SimpleNamespace(type="function_call", id="c1", name="read_file", arguments={})],
                    output_text="",
                )
            return SimpleNamespace(
                id="g2",
                usage=SimpleNamespace(total_input_tokens=5, total_output_tokens=5),
                steps=[],
                output_text="ok",
            )

    gem = object.__new__(GeminiInteractionsBackend)
    gem.config = ModelConfig(gateway=GatewayConfig(provider="gemini_interactions"))
    gem._client = SimpleNamespace(aio=SimpleNamespace(interactions=_FakeGeminiInteractions()))
    await gem.run_agent(
        model="gemini-4-hydrogen",
        thinking_level="low",
        system_instruction="sys",
        prompt="go",
        tools=[leaky_tool],
    )
    gem_tool_str = str(gemini_inputs[1])
    assert "SuperSecret99" not in gem_tool_str
    assert secret_ssn not in gem_tool_str
