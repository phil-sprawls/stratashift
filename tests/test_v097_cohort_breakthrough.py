"""Comprehensive acceptance tests for StrataShift v0.9.7 (fb5/fb6 cohort breakthrough).

Covers all 4 bugfixes + all 9 empirically ranked cohort improvements:
1. 0-row schema smoke-run pre-flight gate before calling external verifier.
2. SAS row-order preservation (`_sas_row_num`) in config, smoke runner, and prompts.
3. Fast DuckDB keyless whole-row + vectorized per-column multiset diff (`failing_columns` never `[]`)
   + zero-egress Spark SQL keyless column diff generator.
4. Hard-coded period parameterization (`claims_202301`, date literals, `TODAY()` -> `PARAMS`).
5. Static pre-screen readiness classifier (`stratashift prescreen` CLI + `stratashift_prescreen` MCP).
6. Default fixed-decimals comparison (`6dp`) + identical Decimal HALF_UP rounding in Python & DuckDB.
7. Distinct SAS special missings (`.A`–`.Z`, `._`), literal `"None"`/`"null"` preserved, right-trim only.
8. Report-only programs (`PROC PRINT`, `PROC FREQ`, `PROC MEANS`) ODS table-capture plan & prompt rules.
9. Anthropic prompt caching (`cache_control: {"type": "ephemeral"}`) & cache token telemetry.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import AgentResponse, ToolDefinition
from stratashift.agents.hydrogen_worker import HydrogenWorker
from stratashift.agents.tools import WorkspaceToolbelt
from stratashift.cli import app
from stratashift.config import (
    GatewayConfig,
    MigrationConfig,
    ModelConfig,
    ParityConfig,
    SwarmConfig,
)
from stratashift.governance.prescreen import (
    BlockerCode,
    ReadinessVerdict,
    build_report_only_capture_plan,
    extract_period_parameters,
    generate_ods_output_wrapper,
    prescreen_estate,
    render_prescreen_markdown,
)
from stratashift.mcp_server import MCP_TOOLS, StrataShiftMCPServer
from stratashift.models import ArchitectureContract, MigrationUnit, ParityCertificate, UnitStatus
from stratashift.parity.engine import ParityEngine
from stratashift.parity.smoke import smoke_run_module
from stratashift.parity.spark_parity import generate_spark_keyless_column_diff_sql
from stratashift.parity.verifier import sanitize_certificate_for_prompt
from stratashift.plugins import registry
from stratashift.state import StateStore

# ---------------------------------------------------------------------------
# 1 & 2. 0-Row Schema Smoke-Run Gate + SAS Row-Order Preservation
# ---------------------------------------------------------------------------


def test_zero_row_smoke_run_catches_syntax_name_and_column_errors() -> None:
    # SyntaxError caught
    r_syn = smoke_run_module("def run_databricks(spark:\n    pass\n")
    assert r_syn.passed is False and r_syn.error_type == "SyntaxError"

    # Runtime NameError caught on 0-row table
    r_name = smoke_run_module("def run_databricks(spark, catalog='c'):\n    return undefined_var + 1\n")
    assert r_name.passed is False and r_name.error_type == "NameError"

    # Unresolved column typo caught against 0-row input schema (with _sas_row_num preserved!)
    r_col = smoke_run_module(
        "def run_databricks(spark, catalog='c'):\n"
        "    df = spark.table(f'{catalog}.bronze.orders')\n"
        "    return df.select('id', 'nonexistent_col')\n",
        input_schemas={"orders": ["id", "amount"]},
    )
    assert r_col.passed is False and r_col.error_type == "KeyError"
    assert "nonexistent_col" in r_col.error_summary

    # Clean Spark-only module referencing _sas_row_num passes 0-row smoke check!
    r_ok = smoke_run_module(
        "TABLES = {'bronze.orders': 'c.bronze.orders'}\n"
        "OUTPUTS = ['WORK.OUT_ORDERS']\n"
        "PARAMS = {}\n"
        "UNSUPPORTED = []\n"
        "def run_databricks(spark, catalog, schema, tables=None, outputs=None, params=None):\n"
        "    df = spark.table(f'{catalog}.bronze.orders').select('id', 'amount', '_sas_row_num').drop('_sas_row_num')\n"
        "    df.createOrReplaceTempView('out_orders')\n"
        "    return {'WORK.OUT_ORDERS': df}\n",
        input_schemas={"orders": ["id", "amount"]},
        preserve_sas_row_order=True,
    )
    assert r_ok.passed is True
    assert r_ok.temp_views_registered == ["out_orders"]


@pytest.mark.asyncio
async def test_hydrogen_smoke_run_short_circuits_verifier_and_drives_repair(tmp_path: Path) -> None:
    src = tmp_path / "src"
    inp = tmp_path / "inputs"
    src.mkdir()
    inp.mkdir()
    sas_p = src / "order_job.sas"
    sas_p.write_text(
        "data silver.out_orders; set bronze.orders_202401; if dt >= '01JAN2024'd; run;\n",
        encoding="utf-8",
    )
    (inp / "orders_202401.csv").write_text("id,amount\n1,100\n", encoding="utf-8")

    cfg = MigrationConfig(
        source_dir=src,
        output_dir=tmp_path / "out",
        golden_inputs_dir=inp,
        state_db_path=tmp_path / "state.db",
        models=ModelConfig(dry_run=True),
        swarm=SwarmConfig(max_hydrogen_repair_attempts=2, smoke_run_before_verify=True),
    )
    assert cfg.databricks.preserve_sas_row_order is True

    prompts_seen: list[str] = []

    class _SmokeRepairBackend:
        def __init__(self) -> None:
            self.n = 0

        async def run_agent(self, **kwargs: Any) -> AgentResponse:
            self.n += 1
            prompts_seen.append(str(kwargs.get("prompt", "")))
            if self.n == 1:
                # Broken runtime code: NameError before hitting verifier!
                code = "def run_databricks(spark, catalog='c'):\n    return broken_symbol\n"
            else:
                code = "def run_databricks(spark, catalog='c'):\n    return spark.table(f'{catalog}.bronze.orders_202401').select('id', 'amount')\n"
            return AgentResponse(text=json.dumps({"code": code, "test_code": ""}), model="mock")

    verifier_calls = {"count": 0}

    async def _counting_verifier(unit: MigrationUnit, _art: Any) -> list[ParityCertificate]:
        verifier_calls["count"] += 1
        return [
            ParityCertificate(
                certificate_id="c_ok",
                unit_id=unit.unit_id,
                dataset_name="out_orders",
                passed=True,
                overall_score=1.0,
            )
        ]

    unit = MigrationUnit(
        unit_id="order_job",
        source_path="order_job.sas",
        absolute_path=str(sas_p),
        inputs_read=["bronze.orders_202401"],
        outputs_written=["silver.out_orders"],
    )
    worker = HydrogenWorker(
        config=cfg,
        backend=_SmokeRepairBackend(),
        state=StateStore(cfg.state_db_path),
        toolbelt=WorkspaceToolbelt(source_dir=src, output_dir=tmp_path / "out", golden_inputs_dir=inp),
        verify_unit=_counting_verifier,
    )
    outcome = await worker.execute_unit(unit, ArchitectureContract(target_platform="databricks"))
    assert outcome.status == UnitStatus.PARITY_VERIFIED
    assert outcome.attempts == 2
    assert outcome.repaired_autonomously is True
    # Verifier was NOT called on broken attempt 1 (saved expensive warehouse/SAS run!)
    assert verifier_calls["count"] == 1
    # Attempt 1 prompt included period parameters & row-order instructions
    assert "orders_202401" in prompts_seen[0] and "period_yyyymm" in prompts_seen[0]
    assert "_sas_row_num" in prompts_seen[0]
    # Attempt 2 repair prompt received the safe 0-row smoke error (NameError)
    assert "0-row smoke" in prompts_seen[1] and "NameError" in prompts_seen[1]


# ---------------------------------------------------------------------------
# 3 & 6. Fast DuckDB Keyless Whole-Row + Vectorized Column Diff + Identical HALF_UP
# ---------------------------------------------------------------------------


def test_fast_duckdb_keyless_names_differing_columns_and_rounds_identically_to_python(
    tmp_path: Path,
) -> None:
    # Default ParityConfig uses fixed_decimals (6dp) and routes keyless CSVs to DuckDB!
    cfg_default = ParityConfig()
    assert cfg_default.comparison_mode == "fixed_decimals"
    assert cfg_default.fixed_decimal_places == 6

    leg_csv = tmp_path / "leg_keyless.csv"
    tgt_csv = tmp_path / "tgt_keyless.csv"
    leg_csv.write_text(
        "region,product,amount\n"
        "EAST,A,12345678.90\n"
        "EAST,B,250.00\n"
        "WEST,C,50.00\n",
        encoding="utf-8",
    )
    # Shuffled order + $121 drift on $12M total (previously hidden by relative tolerance 1e-5!)
    tgt_csv.write_text(
        "region,product,amount\n"
        "WEST,C,50.00\n"
        "EAST,A,12345800.00\n"
        "EAST,B,250.00\n",
        encoding="utf-8",
    )

    cert_auto = ParityEngine(cfg_default).compare_files(
        unit_id="u_kl",
        dataset_name="sales",
        legacy_path=leg_csv,
        target_path=tgt_csv,
        key_columns=None,
    )
    assert cert_auto.passed is False
    # MUST run on fast DuckDB engine (NOT pure-Python fallback!)
    assert cert_auto.tiers[2].details.get("engine") == "duckdb"
    # MUST name differing column `amount` even in keyless DuckDB mode (never failing_columns=[]!)
    diag = sanitize_certificate_for_prompt(cert_auto, share_data_samples=False)
    assert diag["failing_column_names"] == ["amount"]

    # Identical Decimal HALF_UP rounding on exact .5 halfway values in BOTH Python and DuckDB
    half_leg = tmp_path / "half_leg.csv"
    half_tgt = tmp_path / "half_tgt.csv"
    half_leg.write_text("id,v\n1,1.005\n2,1.015\n3,-1.005\n4,2.505\n", encoding="utf-8")
    half_tgt.write_text("id,v\n1,1.01\n2,1.02\n3,-1.01\n4,2.51\n", encoding="utf-8")

    cert_py = ParityEngine(ParityConfig(engine="python", fixed_decimal_places=2)).compare_files(
        unit_id="u_rnd", dataset_name="rnd", legacy_path=half_leg, target_path=half_tgt, key_columns=["id"]
    )
    cert_ddb = ParityEngine(ParityConfig(engine="duckdb", fixed_decimal_places=2)).compare_files(
        unit_id="u_rnd", dataset_name="rnd", legacy_path=half_leg, target_path=half_tgt, key_columns=["id"]
    )
    assert cert_py.passed is True
    assert cert_ddb.passed is True

    # Zero-egress Spark SQL keyless column-diff generator
    sql = generate_spark_keyless_column_diff_sql(
        legacy_table="cat.sas.sales",
        target_table="cat.dbx.sales",
        compare_columns=["region", "amount"],
        numeric_columns=["amount"],
        fixed_decimal_places=2,
    )
    assert "EXCEPT ALL" in sql and "DECIMAL(38, 12)" in sql and "WHERE multiset_diff_count > 0" in sql


# ---------------------------------------------------------------------------
# 7. Distinct SAS Special Missings (.A-.Z, ._), Literal "None" Preserved, Right-Trim Only
# ---------------------------------------------------------------------------


def test_missing_values_preserve_special_missings_literal_none_and_leading_spaces(
    tmp_path: Path,
) -> None:
    # 7a. Literal "None" is NOT NULL!
    f1 = tmp_path / "none1.csv"
    f2 = tmp_path / "none2.csv"
    f1.write_text("id,plan\n1,None\n2,Gold\n", encoding="utf-8")
    f2.write_text("id,plan\n1,\n2,Gold\n", encoding="utf-8")
    for eng in ("python", "duckdb"):
        c = ParityEngine(ParityConfig(engine=eng)).compare_files(  # type: ignore[arg-type]
            unit_id="u_none", dataset_name="plans", legacy_path=f1, target_path=f2, key_columns=["id"]
        )
        assert c.passed is False, f"{eng} wrongly treated literal 'None' as NULL!"

    # 7b. SAS special missings .A vs .B vs plain . stay distinct in BOTH engines!
    m1 = tmp_path / "miss1.csv"
    m2 = tmp_path / "miss2.csv"
    m1.write_text("id,score\n1,.A\n2,.B\n3,.\n4,10.5\n", encoding="utf-8")
    m2.write_text("id,score\n1,.B\n2,.B\n3,.\n4,10.5\n", encoding="utf-8")
    for eng in ("python", "duckdb"):
        c_diff = ParityEngine(ParityConfig(engine=eng)).compare_files(  # type: ignore[arg-type]
            unit_id="u_miss", dataset_name="scores", legacy_path=m1, target_path=m2, key_columns=["id"]
        )
        assert c_diff.passed is False, f"{eng} wrongly collapsed .A and .B!"
        c_same = ParityEngine(ParityConfig(engine=eng)).compare_files(  # type: ignore[arg-type]
            unit_id="u_miss", dataset_name="scores", legacy_path=m1, target_path=m1, key_columns=["id"]
        )
        assert c_same.passed is True

    # 7c. Right-trim ONLY: trailing spaces match, leading spaces MUST NOT be stripped!
    t1 = tmp_path / "trim1.csv"
    t2 = tmp_path / "trim2.csv"
    t3 = tmp_path / "trim3.csv"
    t1.write_text("id,code\n1,  ABC   \n", encoding="utf-8")
    t2.write_text("id,code\n1,  ABC\n", encoding="utf-8")
    t3.write_text("id,code\n1,ABC\n", encoding="utf-8")
    for eng in ("python", "duckdb"):
        c_rtrim = ParityEngine(ParityConfig(engine=eng)).compare_files(  # type: ignore[arg-type]
            unit_id="u_tr", dataset_name="tr", legacy_path=t1, target_path=t2, key_columns=["id"]
        )
        assert c_rtrim.passed is True
        c_ltrim = ParityEngine(ParityConfig(engine=eng)).compare_files(  # type: ignore[arg-type]
            unit_id="u_tr", dataset_name="tr", legacy_path=t1, target_path=t3, key_columns=["id"]
        )
        assert c_ltrim.passed is False, f"{eng} wrongly stripped leading spaces!"


# ---------------------------------------------------------------------------
# 4, 5 & 8. Static Pre-Screen Readiness + Period Parameterizer + Report-Only Capture
# ---------------------------------------------------------------------------


def test_prescreen_period_params_report_capture_cli_and_mcp(tmp_path: Path) -> None:
    estate = tmp_path / "cohort_c1"
    estate.mkdir()

    # Unit 1: Clean & ready
    (estate / "01_clean.sas").write_text(
        "libname raw '/data/raw'; libname out '/data/out';\n"
        "data out.clean; set raw.base; run;\n",
        encoding="utf-8",
    )
    # Unit 2: Blocked (metadata library + Oracle login + DB write)
    (estate / "02_oracle_write.sas").write_text(
        "libname mdlib meta library='ProdMeta';\n"
        "libname oradb oracle user=svc password=secret path=PROD;\n"
        "data oradb.target_tbl; set mdlib.src_tbl; run;\n",
        encoding="utf-8",
    )
    # Unit 3: Needs period parameterization
    (estate / "03_dated_period.sas").write_text(
        "libname raw '/data/raw'; libname out '/data/out';\n"
        "data out.monthly; set raw.claims_202301; where svc_dt >= '01JAN2023'd and run_dt <= today(); run;\n",
        encoding="utf-8",
    )
    # Unit 4: Report-only (PROC FREQ + PROC MEANS, no persistent output table)
    (estate / "04_report_only.sas").write_text(
        "libname raw '/data/raw';\n"
        "proc freq data=raw.claims; tables state; run;\n"
        "proc means data=raw.claims; var paid_amt; run;\n",
        encoding="utf-8",
    )

    units = registry.get_source("sas").discover(estate)
    report = prescreen_estate(units, project_name="cohort-c1", workspace_root=estate)
    assert report.total_units == 4
    assert report.ready_count == 1
    assert report.blocked_count == 1
    assert report.needs_period_params_count == 1
    assert report.report_only_count == 1
    assert report.estimated_sas_runs_saved == 2

    by_id = {u.unit_id: u for u in report.units}
    assert by_id["01_clean"].verdict == ReadinessVerdict.READY_TO_PROVE
    assert by_id["02_oracle_write"].verdict == ReadinessVerdict.BLOCKED_INFRASTRUCTURE
    b_codes = {b.code for b in by_id["02_oracle_write"].blockers}
    assert {BlockerCode.MISSING_LIBRARY, BlockerCode.EXTERNAL_LOGIN, BlockerCode.DB_WRITE}.issubset(b_codes)

    assert by_id["03_dated_period"].verdict == ReadinessVerdict.NEEDS_PERIOD_PARAMS
    assert by_id["03_dated_period"].suggested_params["period_yyyymm"] == "202301"
    assert by_id["03_dated_period"].suggested_params["as_of_date"] == "01JAN2023"
    assert by_id["03_dated_period"].suggested_params["run_date"] == "CURRENT_DATE"

    assert by_id["04_report_only"].verdict == ReadinessVerdict.REPORT_ONLY_TABLE_CAPTURE
    assert len(by_id["04_report_only"].report_captures) == 2
    wrapped = generate_ods_output_wrapper((estate / "04_report_only.sas").read_text(encoding="utf-8"))
    assert "ods output OneWayFreqs=" in wrapped
    assert "ods output Summary=" in wrapped

    md = render_prescreen_markdown(report)
    assert "cohort-c1" in md and "HARDCODED_PERIOD" in md

    # Period helper & report helper directly
    assert len(extract_period_parameters("data x; set raw.rx_2024Q2; run;")) == 1
    assert len(build_report_only_capture_plan("proc print data=work.a; run;")) == 1

    # CLI `stratashift prescreen`
    runner = CliRunner()
    out_j = tmp_path / "ps.json"
    out_m = tmp_path / "ps.md"
    cli_res = runner.invoke(
        app,
        ["prescreen", str(estate), "--out-json", str(out_j), "--out-md", str(out_m)],
    )
    assert cli_res.exit_code == 0, cli_res.output
    assert out_j.is_file() and out_m.is_file()

    # MCP `stratashift_prescreen` (20 MCP tools total!)
    assert len(MCP_TOOLS) == 20
    srv = StrataShiftMCPServer()
    mcp_out = srv.handle_tool_call("stratashift_prescreen", {"source_dir": str(estate)})
    assert mcp_out["total_units"] == 4
    assert mcp_out["blocked_count"] == 1


# ---------------------------------------------------------------------------
# 9. Anthropic Prompt Caching (`cache_control: {"type": "ephemeral"}`)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_anthropic_prompt_caching_headers_and_usage_telemetry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CACHE_GW_TOK", "tok_cache")
    captured_payloads: list[dict[str, Any]] = []

    class _CacheSession:
        def post(self, _url: str, **kwargs: Any) -> Any:
            captured_payloads.append(dict(kwargs.get("json") or {}))

            class _R:
                status_code = 200
                headers: dict[str, str] = {}

                def raise_for_status(self) -> None:
                    return None

                def json(self) -> dict[str, Any]:
                    return {
                        "id": "m_cache_1",
                        "stop_reason": "end_turn",
                        "content": [{"type": "text", "text": "cached ok"}],
                        "usage": {
                            "input_tokens": 50,
                            "output_tokens": 12,
                            "cache_creation_input_tokens": 1200,
                            "cache_read_input_tokens": 900,
                        },
                    }

            return _R()

    cfg = ModelConfig(
        gateway=GatewayConfig(
            provider="anthropic_gateway",
            base_url="https://gw.corp.internal/v1",
            token_env="CACHE_GW_TOK",
            prompt_caching=True,
            requests_per_minute=6000,
        )
    )
    gw = EnterpriseGatewayBackend(cfg, session=_CacheSession())  # type: ignore[arg-type]
    resp = await gw.run_agent(
        model="claude-sonnet-4-5",
        thinking_level="low",
        system_instruction="Long shared architecture contract...",
        prompt="Convert unit 1",
        tools=[ToolDefinition(name="ping", description="ping", parameters={"type": "object", "properties": {}}, handler=lambda: {})],
    )
    assert resp.text == "cached ok"
    assert resp.cache_creation_input_tokens == 1200
    assert resp.cache_read_input_tokens == 900

    sent = captured_payloads[0]
    assert isinstance(sent["system"], list)
    assert sent["system"][0]["cache_control"] == {"type": "ephemeral"}
    assert sent["tools"][-1]["cache_control"] == {"type": "ephemeral"}
