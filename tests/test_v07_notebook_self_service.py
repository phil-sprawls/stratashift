"""Tests for StrataShift v0.7.0 Individual Self-Service Databricks Notebook Mode & .egp Support."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from stratashift.agents.gemini_runtime import AgentResponse
from stratashift.cli import app
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import (
    RootAcquisitionState,
    RootSourceEngine,
    RootSourceEntry,
    TableCutoverState,
    TableRegistryEntry,
)
from stratashift.notebook import (
    SelfServiceSession,
    convert_egp,
    convert_sas,
    detect_databricks_notebook_context,
    parse_user_table_mapping,
)
from stratashift.plugins.egp_extractor import extract_egp
from stratashift.state import StateStore


def _build_sample_egp(egp_path: Path) -> Path:
    """Create a realistic SAS Enterprise Guide (.egp) ZIP with UTF-16 project.xml & links."""
    project_xml = """<?xml version="1.0" encoding="utf-16"?>
<ProjectCollection>
  <Elements>
    <Element Type="SAS.EG.ProjectElements.CodeTask" ID="CodeTask-2" Label="Step 2 - Filter High Value">
      <ProcessFlow>Monthly Portfolio Flow</ProcessFlow>
      <Code>
        data gold.high_value;
          set silver.dedup_txns;
          where amount &gt; 50;
          keep txn_id amount;
        run;
      </Code>
    </Element>
    <Element Type="SAS.EG.ProjectElements.CodeTask" ID="CodeTask-1" Label="Step 1 - Deduplicate Raw">
      <ProcessFlow>Monthly Portfolio Flow</ProcessFlow>
    </Element>
  </Elements>
  <Links>
    <Link From="CodeTask-1" To="CodeTask-2" />
  </Links>
</ProjectCollection>
"""
    with zipfile.ZipFile(egp_path, "w") as zf:
        zf.writestr("project.xml", project_xml.encode("utf-16"))
        zf.writestr(
            "CodeTask-1/code.sas",
            "proc sort data=bronze.raw_txns out=silver.dedup_txns nodupkey; by txn_id; run;\n",
        )
        zf.writestr(
            "extra/03_formats.sas",
            "proc format; value $tier 'A'='Prime' 'B'='Standard'; run;\n",
        )
    return egp_path


def test_egp_extractor_utf16_topological_order_and_members(tmp_path: Path) -> None:
    egp = _build_sample_egp(tmp_path / "portfolio_analyst.egp")
    out_dir = tmp_path / "extracted"
    res = extract_egp(egp, output_dir=out_dir)

    assert res.project_name == "portfolio_analyst"
    assert len(res.programs) == 3
    # CodeTask-1 MUST come before CodeTask-2 because of <Link From="CodeTask-1" To="CodeTask-2" />
    ids = [p.program_id for p in res.programs]
    assert ids.index("CodeTask-1") < ids.index("CodeTask-2")
    assert res.programs[ids.index("CodeTask-2")].dependencies == ["CodeTask-1"]

    for p in res.programs:
        written = out_dir / p.relative_filename
        assert written.exists()
        assert "Extracted from SAS Enterprise Guide" in written.read_text(encoding="utf-8")


def test_self_service_deterministic_notebook_inline_parity_and_display_html(tmp_path: Path) -> None:
    sas_code = "proc sort data=bronze.raw_orders out=silver.clean_orders nodupkey; by order_id; run;\n"
    inputs_dir = tmp_path / "inputs"
    baselines_dir = tmp_path / "baselines"
    inputs_dir.mkdir()
    baselines_dir.mkdir()

    (inputs_dir / "raw_orders.csv").write_text("order_id,amt\n2,200\n1,100\n1,999\n", encoding="utf-8")
    (baselines_dir / "clean_orders.csv").write_text("order_id,amt\n1,100\n2,200\n", encoding="utf-8")

    # Simulate a live Databricks notebook namespace with dbutils + spark + displayHTML
    rendered_html: list[str] = []

    class _Opt:
        def __init__(self, val: str) -> None:
            self._v = val

        def get(self) -> str:
            return self._v

    class _FakeCtx:
        def apiUrl(self) -> _Opt:
            return _Opt("https://adb-123456.azuredatabricks.net")

        def apiToken(self) -> _Opt:
            return _Opt("dapi-ephemeral-session-token")

        def userName(self) -> _Opt:
            return _Opt("analyst.pat@corp.internal")

    class _FakeDbutils:
        class notebook:
            class entry_point:
                @staticmethod
                def getDbutils() -> Any:
                    class _Inner:
                        class notebook:
                            @staticmethod
                            def getContext() -> _FakeCtx:
                                return _FakeCtx()

                    return _Inner()

    fake_ns = {
        "dbutils": _FakeDbutils(),
        "spark": object(),
        "displayHTML": lambda html_str: rendered_html.append(html_str),
    }

    ctx = detect_databricks_notebook_context(namespace=fake_ns)
    assert ctx.in_databricks is True
    assert ctx.workspace_url == "https://adb-123456.azuredatabricks.net"
    assert ctx.user_name == "analyst.pat@corp.internal"
    assert ctx.has_spark is True and ctx.has_display_html is True

    nb_out = tmp_path / "out" / "clean_orders_nb.py"
    result = convert_sas(
        sas_code,
        source_name="h_drive_orders.sas",
        inputs_dir=inputs_dir,
        baseline_dir=baselines_dir,
        output_notebook=nb_out,
        catalog="prod_finance",
        schema="analyst_sandbox",
        namespace=fake_ns,
    )

    assert result.compiled_deterministically is True
    assert result.llm_provider_used == "none"
    assert result.parity_passed is True
    assert len(result.parity_certificates) == 1
    assert result.parity_certificates[0].overall_score == 1.0
    assert nb_out.exists()
    nb_txt = nb_out.read_text(encoding="utf-8")
    assert nb_txt.startswith("# Databricks notebook source")
    assert "# COMMAND ----------" in nb_txt
    assert "dbutils.widgets.text('catalog', 'prod_finance'" in nb_txt
    # Interactive HTML scorecard auto-rendered to Databricks displayHTML AND available via _repr_html_()
    assert len(rendered_html) == 1
    assert "PARITY CERTIFIED" in rendered_html[0]
    assert result._repr_html_() == result.html_card

    # Also verify .ipynb export format
    ipynb_out = tmp_path / "out" / "clean_orders.ipynb"
    res_ipynb = convert_sas(
        sas_code,
        output_notebook=ipynb_out,
        notebook_format="ipynb",
        auto_display=False,
    )
    nb_json = json.loads(ipynb_out.read_text(encoding="utf-8"))
    assert res_ipynb.notebook_format == "ipynb"
    assert nb_json["nbformat"] == 4
    assert len(nb_json["cells"]) == 4


def test_readonly_uc_table_auto_binding_and_zero_code_privacy_receipt(tmp_path: Path) -> None:
    # 1. Central governance StateStore (read-only for analyst)
    central_db = tmp_path / "central_governance.db"
    central_store = StateStore(central_db)
    central_store.upsert_table_entry(
        TableRegistryEntry(
            legacy_name="silver.customers_clean",
            sas_hydrated_table="corp.sas_hydrated.customers_clean",
            databricks_target_table="corp.silver_curated.customers_clean",
            routing_view_name="corp.mig_routing.silver_customers_clean",
            state=TableCutoverState.PARITY_CERTIFIED,
        )
    )
    central_store.upsert_root_source(
        RootSourceEntry(
            source_id="oracle:raw_rates",
            engine=RootSourceEngine.ORACLE,
            legacy_ref="bronze.raw_rates",
            acquisition_state=RootAcquisitionState.ALREADY_IN_DATABRICKS,
            databricks_bronze_table="corp.bronze_oracle.fx_rates_live",
        )
    )

    secret_marker = "CONFIDENTIAL_SECRET_ALPHA_FORMULA_987654321"
    sas_code = (
        f"/* {secret_marker} */\n"
        "proc sql;\n"
        "  create table gold.my_view as\n"
        "  select c.cust_id, r.rate\n"
        "  from silver.customers_clean c\n"
        "  left join bronze.raw_rates r on c.ccy = r.ccy;\n"
        "quit;\n"
    )

    receipt_db = tmp_path / "decommission_receipts.db"
    receipt_jsonl = tmp_path / "receipts.jsonl"

    # Run with SQLite receipt destination
    res = convert_sas(
        sas_code,
        source_name="private_h_drive_fx.sas",
        central_state_db=central_db,
        publish_receipt_to=receipt_db,
        user_id="analyst.alex",
        auto_display=False,
    )

    # Governed UC tables auto-bound in both metadata AND rewritten Spark SQL!
    assert res.resolved_uc_tables["silver.customers_clean"] == "corp.silver_curated.customers_clean"
    assert res.resolved_uc_tables["bronze.raw_rates"] == "corp.bronze_oracle.fx_rates_live"
    assert "corp.silver_curated.customers_clean" in res.notebook_source
    assert "corp.bronze_oracle.fx_rates_live" in res.notebook_source

    # Privacy guarantee: secret comment / SAS code NEVER leaks into the governance receipt!
    assert res.receipt is not None
    assert res.receipt.user_id == "analyst.alex"
    assert "silver.customers_clean" in res.receipt.legacy_tables_read
    receipt_json = res.receipt.model_dump_json()
    assert secret_marker not in receipt_json
    assert "proc sql" not in receipt_json.lower()

    # Persisted cleanly to SQLite + included in export_audit_bundle
    r_store = StateStore(receipt_db)
    stored = r_store.list_self_service_receipts()
    assert len(stored) == 1
    assert stored[0].receipt_id == res.receipt.receipt_id
    bundle_path = r_store.export_audit_bundle(tmp_path / "audit_bundle.json")
    bundle_text = bundle_path.read_text(encoding="utf-8")
    assert secret_marker not in bundle_text
    assert res.receipt.receipt_id in bundle_text

    # Also test append-only .jsonl receipt publishing (for shared UC Volumes)
    convert_sas(
        sas_code,
        source_name="private_h_drive_fx.sas",
        central_state_db=central_db,
        publish_receipt_to=receipt_jsonl,
        user_id="analyst.alex",
        auto_display=False,
    )
    lines = receipt_jsonl.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    assert secret_marker not in lines[0]


@pytest.mark.asyncio
async def test_complex_sas_llm_fallback_inside_running_event_loop_and_offline_scaffold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    del tmp_path
    complex_sas = (
        "data silver.running_bal;\n"
        "  set bronze.ledger;\n"
        "  by acct_id;\n"
        "  retain cum_bal 0;\n"
        "  if first.acct_id then cum_bal = 0;\n"
        "  cum_bal + amount;\n"
        "run;\n"
    )

    class _FakeWorkspaceLLM:
        async def run_agent(self, **kwargs: Any) -> AgentResponse:
            del kwargs
            return AgentResponse(
                text=json.dumps(
                    {
                        "code": (
                            "def run_databricks(spark, catalog='main'):\n"
                            "    return spark.table(f'{catalog}.bronze_raw.ledger')\n"
                            "def run_local(inputs_dir, outputs_dir):\n"
                            "    return {}\n"
                        )
                    }
                ),
                model="databricks-meta-llama-3-3-70b-instruct",
            )

    # Runs inside an active asyncio event loop (just like Databricks/Jupyter notebooks!)
    res_llm = convert_sas(
        complex_sas,
        source_name="running_bal.sas",
        llm_backend=_FakeWorkspaceLLM(),  # type: ignore[arg-type]
        table_mapping={"bronze.ledger": "corp.bronze_core.gl_ledger"},
        auto_display=False,
    )
    assert res_llm.compiled_deterministically is False
    assert res_llm.llm_provider_used == "_FakeWorkspaceLLM"
    assert "corp.bronze_core.gl_ledger" in res_llm.python_code
    assert any("RETAIN" in h.code for h in res_llm.hazards)

    # Completely offline (no backend, no DATABRICKS_TOKEN) -> clean scaffold + warning
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    session_offline = SelfServiceSession(auto_display=False)
    res_off = session_offline.convert_sas(complex_sas, source_name="offline.sas")
    assert res_off.compiled_deterministically is False
    assert res_off.llm_provider_used == "none"
    assert "NotImplementedError" in res_off.python_code
    assert len(res_off.warnings) >= 1


def test_egp_cli_and_mcp_notebook_convert_roundtrip(tmp_path: Path) -> None:
    egp = _build_sample_egp(tmp_path / "analyst_flow.egp")
    runner = CliRunner(env={"COLUMNS": "240"})

    # 1. CLI: egp-extract
    ext_dir = tmp_path / "cli_ext"
    r1 = runner.invoke(app, ["egp-extract", str(egp), "--out-dir", str(ext_dir)])
    assert r1.exit_code == 0, r1.stdout
    assert "portfolio" in r1.stdout.lower() or "analyst_flow" in r1.stdout.lower()

    # 2. CLI: notebook convert on .egp + opt-in receipt DB
    nb_dir = tmp_path / "cli_nb"
    rcpt_db = tmp_path / "cli_receipts.db"
    r2 = runner.invoke(
        app,
        [
            "notebook",
            "convert",
            str(egp),
            "--out-dir",
            str(nb_dir),
            "--publish-receipt-to",
            str(rcpt_db),
            "--user-id",
            "pat.analyst",
        ],
    )
    assert r2.exit_code == 0, r2.stdout
    assert len(list((nb_dir / "notebooks").glob("*.py"))) == 3
    assert (nb_dir / "parity_card_01.html").exists()

    # 3. CLI: receipts listing
    rcpt_json = tmp_path / "receipts_export.json"
    r3 = runner.invoke(app, ["receipts", "--state-db", str(rcpt_db), "--json-out", str(rcpt_json)])
    assert r3.exit_code == 0, r3.stdout
    assert "pat.analyst" in r3.stdout
    exported = json.loads(rcpt_json.read_text(encoding="utf-8"))
    assert len(exported) == 3

    # 4. Python convenience API: convert_egp
    egp_results = convert_egp(egp, output_dir=tmp_path / "py_egp", auto_display=False)
    assert len(egp_results) == 3
    assert all(r.compiled_deterministically for r in egp_results)

    # 5. MCP tool: stratashift_notebook_convert
    mcp = StrataShiftMCPServer()
    mcp_res = mcp.handle_tool_call(
        "stratashift_notebook_convert",
        {"source_path": str(egp), "out_dir": str(tmp_path / "mcp_nb")},
    )
    assert mcp_res["converted_count"] == 3
    assert all(item["compiled_deterministically"] for item in mcp_res["results"])


def test_user_custom_table_mapping_formats_cli_and_mcp(tmp_path: Path) -> None:
    # 1. Inline k=v pairs, inline JSON, YAML file, and CSV file
    assert parse_user_table_mapping("bronze.a=cat.s.a, silver.b=cat.s.b") == {
        "bronze.a": "cat.s.a",
        "silver.b": "cat.s.b",
    }
    assert parse_user_table_mapping('{"bronze.x": "prod.raw.x"}') == {"bronze.x": "prod.raw.x"}

    ymap = tmp_path / "my_tables.yaml"
    ymap.write_text("table_mapping:\n  bronze.dept_rates: dept.ref.rates\n", encoding="utf-8")
    assert parse_user_table_mapping(ymap) == {"bronze.dept_rates": "dept.ref.rates"}

    cmap = tmp_path / "my_tables.csv"
    cmap.write_text("legacy_table,uc_table\nbronze.local_adj,dept.sandbox.local_adj\n", encoding="utf-8")
    assert parse_user_table_mapping(cmap) == {"bronze.local_adj": "dept.sandbox.local_adj"}

    # 2. End-to-end CLI `--table-map` + MCP `table_mapping` override for unmapped source tables
    sas_f = tmp_path / "my_unmapped.sas"
    sas_f.write_text("proc sort data=bronze.dept_rates out=silver.sorted_rates nodupkey; by ccy; run;\n", encoding="utf-8")

    runner = CliRunner(env={"COLUMNS": "240"})
    out_cli = tmp_path / "cli_custom_map"
    r = runner.invoke(
        app,
        [
            "notebook",
            "convert",
            str(sas_f),
            "--out-dir",
            str(out_cli),
            "--table-map",
            str(ymap),
        ],
    )
    assert r.exit_code == 0, r.stdout
    nb_txt = (out_cli / "my_unmapped_notebook.py").read_text(encoding="utf-8")
    assert "dept.ref.rates" in nb_txt

    mcp = StrataShiftMCPServer()
    m_res = mcp.handle_tool_call(
        "stratashift_notebook_convert",
        {
            "source_path": str(sas_f),
            "table_mapping": "bronze.dept_rates=dept.custom.rates_live",
        },
    )
    assert m_res["results"][0]["resolved_uc_tables"]["bronze.dept_rates"] == "dept.custom.rates_live"

    # 3. Starter Databricks notebook exposes `custom_table_mapping` widget
    starter = Path(__file__).resolve().parents[1] / "notebooks" / "stratashift_self_service_converter.py"
    assert "custom_table_mapping" in starter.read_text(encoding="utf-8")
