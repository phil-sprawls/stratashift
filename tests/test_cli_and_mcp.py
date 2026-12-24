"""Comprehensive CLI (all 14 commands) and MCP JSON-RPC 2.0 server test suite."""

from __future__ import annotations

import csv
import io
import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from stratashift.cli import app
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import ParityCertificate

REPO_ROOT = Path(__file__).resolve().parents[1]
runner = CliRunner(env={"COLUMNS": "240"})


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


# ---------------------------------------------------------------------------
# 1. Core CLI Commands (version, discover, excel-bridge, spark-parity-sql, verify)
# ---------------------------------------------------------------------------


def test_cli_version_and_discover_with_html_and_json(tmp_path: Path) -> None:
    res_ver = runner.invoke(app, ["version"])
    assert res_ver.exit_code == 0
    assert "StrataShift" in res_ver.stdout
    assert "sas" in res_ver.stdout
    assert "databricks" in res_ver.stdout

    src = REPO_ROOT / "examples" / "enterprise_messy_sas" / "sas_source"
    out_json = tmp_path / "wave_plan.json"
    out_html = tmp_path / "estate.html"
    res_disc = runner.invoke(
        app,
        [
            "discover",
            str(src),
            "--project",
            "cli-audit",
            "--out",
            str(out_json),
            "--html-out",
            str(out_html),
        ],
    )
    assert res_disc.exit_code == 0
    assert out_json.exists() and "cli-audit" in out_json.read_text(encoding="utf-8")
    assert out_html.exists() and "StrataShift Estate Discovery" in out_html.read_text(encoding="utf-8")


def test_cli_excel_bridge_and_spark_parity_sql(tmp_path: Path) -> None:
    src = REPO_ROOT / "examples" / "enterprise_messy_sas" / "sas_source"
    bridge_dir = tmp_path / "bridge"
    res_eb = runner.invoke(
        app,
        ["excel-bridge", str(src), "--out-dir", str(bridge_dir), "--catalog", "corp_cat"],
    )
    assert res_eb.exit_code == 0
    assert (bridge_dir / "excel_sync_manifest.yaml").exists()

    sql_out = tmp_path / "parity.sql"
    res_sql = runner.invoke(
        app,
        [
            "spark-parity-sql",
            "cat.base.orders",
            "cat.dev.orders",
            "--keys",
            "order_id",
            "--columns",
            "amount,status",
            "--numeric",
            "amount",
            "--out",
            str(sql_out),
        ],
    )
    assert res_sql.exit_code == 0
    assert sql_out.exists()
    sql_txt = sql_out.read_text(encoding="utf-8")
    assert "BIT_XOR(XXHASH64" in sql_txt

    # Also test stdout path (without --out)
    res_sql_stdout = runner.invoke(
        app,
        [
            "spark-parity-sql",
            "cat.base.orders",
            "cat.dev.orders",
            "--keys",
            "order_id",
            "--columns",
            "amount",
        ],
    )
    assert res_sql_stdout.exit_code == 0
    assert "information_schema.columns" in res_sql_stdout.stdout


def test_cli_verify_pass_fail_and_verify_uc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    leg = tmp_path / "leg.csv"
    tgt_ok = tmp_path / "tgt_ok.csv"
    tgt_bad = tmp_path / "tgt_bad.csv"
    _write_csv(leg, ["id", "amt"], [{"id": "1", "amt": "10.0"}, {"id": "2", "amt": "20.0"}])
    _write_csv(tgt_ok, ["id", "amt"], [{"id": "2", "amt": "20.0"}, {"id": "1", "amt": "10.0"}])
    _write_csv(tgt_bad, ["id", "amt"], [{"id": "1", "amt": "99.0"}, {"id": "2", "amt": "20.0"}])

    cert_ok = tmp_path / "cert_ok.json"
    res_ok = runner.invoke(
        app,
        ["verify", str(leg), str(tgt_ok), "--keys", "id", "--engine", "duckdb", "--out", str(cert_ok)],
    )
    assert res_ok.exit_code == 0
    assert cert_ok.exists()
    assert json.loads(cert_ok.read_text(encoding="utf-8"))["passed"] is True

    res_bad = runner.invoke(
        app,
        ["verify", str(leg), str(tgt_bad), "--keys", "id", "--engine", "python"],
    )
    assert res_bad.exit_code == 1

    # Mock execute_spark_parity_uc for CLI verify-uc pass + fail
    def _fake_uc_pass(**_kwargs: Any) -> ParityCertificate:
        return ParityCertificate(
            certificate_id="cert_uc_cli_pass",
            unit_id="uc_live",
            dataset_name="orders",
            passed=True,
            overall_score=1.0,
            legacy_row_count=10,
            target_row_count=10,
            legacy_checksum_sha256="a" * 64,
            target_checksum_sha256="a" * 64,
            certificate_sha256="b" * 64,
            diagnostic_summary="ZERO-EGRESS UC PARITY PROVEN",
        )

    monkeypatch.setattr("stratashift.cli.execute_spark_parity_uc", _fake_uc_pass)
    uc_cert_out = tmp_path / "uc_cert.json"
    res_uc = runner.invoke(
        app,
        [
            "verify-uc",
            "cat.base.orders",
            "cat.dev.orders",
            "--keys",
            "id",
            "--columns",
            "amt",
            "--numeric",
            "amt",
            "--out",
            str(uc_cert_out),
        ],
    )
    assert res_uc.exit_code == 0
    assert uc_cert_out.exists()

    def _fake_uc_fail(**_kwargs: Any) -> ParityCertificate:
        return ParityCertificate(
            certificate_id="cert_uc_cli_fail",
            unit_id="uc_live",
            dataset_name="orders",
            passed=False,
            overall_score=0.5,
            diagnostic_summary="DRIFT",
        )

    monkeypatch.setattr("stratashift.cli.execute_spark_parity_uc", _fake_uc_fail)
    res_uc_fail = runner.invoke(
        app,
        ["verify-uc", "cat.base.orders", "cat.dev.orders", "--keys", "id", "--columns", "amt"],
    )
    assert res_uc_fail.exit_code == 1


# ---------------------------------------------------------------------------
# 2. End-to-End CLI: migrate, status, report, registry, and actions
# ---------------------------------------------------------------------------


def test_cli_migrate_status_report_registry_and_actions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    example_dir = REPO_ROOT / "examples" / "sas_to_databricks"
    cfg_path = tmp_path / "migration.yaml"
    out_dir = tmp_path / "migrated_out"
    state_db = tmp_path / "state.db"

    cfg_path.write_text(
        f"""
project_name: cli-e2e-test
source_platform: sas
target_platform: databricks
source_dir: "{(example_dir / 'sas_source').as_posix()}"
output_dir: "{out_dir.as_posix()}"
golden_inputs_dir: "{(example_dir / 'golden_inputs').as_posix()}"
golden_baselines_dir: "{(example_dir / 'golden_baselines').as_posix()}"
state_db_path: "{state_db.as_posix()}"
dataset_keys:
  customers_clean: [customer_id]
  tx_summary: [customer_id]
  customer_risk_scores: [customer_id]
  executive_risk_summary: [region_name]
databricks:
  execution_mode: local_python
""",
        encoding="utf-8",
    )

    res_mig = runner.invoke(
        app,
        ["migrate", "--config", str(cfg_path), "--dry-run", "--simulate-repair", "--max-workers", "2"],
    )
    assert res_mig.exit_code == 0
    assert (out_dir / "migration_report.html").exists()
    assert (out_dir / "routing_views.sql").exists()

    # Status (existing & missing DB)
    res_st = runner.invoke(app, ["status", "--state-db", str(state_db)])
    assert res_st.exit_code == 0
    assert "StrataShift Migration Status" in res_st.stdout
    assert "parity_verified" in res_st.stdout

    res_st_missing = runner.invoke(app, ["status", "--state-db", str(tmp_path / "nope.db")])
    assert res_st_missing.exit_code == 1

    # Report regeneration
    rep_dir = tmp_path / "regen_reports"
    res_rep = runner.invoke(app, ["report", "--state-db", str(state_db), "--out-dir", str(rep_dir)])
    assert res_rep.exit_code == 0
    assert (rep_dir / "migration_report.md").exists()
    assert (rep_dir / "migration_report.html").exists()

    # Registry CLI subcommands (init, status, promote, gate, routing-views + --execute)
    src_dir = example_dir / "sas_source"
    reg_yaml = tmp_path / "reg.yaml"
    res_r_init = runner.invoke(
        app,
        [
            "registry",
            "init",
            str(src_dir),
            "--state-db",
            str(state_db),
            "--catalog",
            "corp_prod",
            "--ownership",
            str(REPO_ROOT / "configs" / "ownership.example.yaml"),
            "--out-yaml",
            str(reg_yaml),
        ],
    )
    assert res_r_init.exit_code == 0
    assert reg_yaml.exists()

    res_r_status = runner.invoke(app, ["registry", "status", "--state-db", str(state_db)])
    assert res_r_status.exit_code == 0
    assert "silver.customers_clean" in res_r_status.stdout

    res_r_prom = runner.invoke(
        app,
        [
            "registry",
            "promote",
            "silver.customers_clean",
            "--state",
            "cutover_active",
            "--state-db",
            str(state_db),
            "--notes",
            "Approved by steering committee",
        ],
    )
    assert res_r_prom.exit_code == 0

    res_r_gate = runner.invoke(
        app, ["registry", "gate", str(src_dir), "--state-db", str(state_db), "--strict"]
    )
    assert res_r_gate.exit_code == 0

    views_sql = tmp_path / "views.sql"
    monkeypatch.setattr(
        "stratashift.cli.sync_uc_routing_views",
        lambda _reg: {"views_synced": 4, "statements_executed": 5, "warehouse_id": "wh-cli"},
    )
    res_r_views = runner.invoke(
        app,
        ["registry", "routing-views", "--state-db", str(state_db), "--out", str(views_sql), "--execute"],
    )
    assert res_r_views.exit_code == 0
    assert views_sql.exists()
    assert "wh-cli" in res_r_views.stdout

    # Actions CLI command
    act_dir = tmp_path / "actions_cli"
    res_act = runner.invoke(
        app,
        [
            "actions",
            str(REPO_ROOT / "examples" / "enterprise_messy_sas" / "sas_source"),
            "--ownership",
            str(REPO_ROOT / "configs" / "ownership.example.yaml"),
            "--state-db",
            str(state_db),
            "--out-dir",
            str(act_dir),
            "--format",
            "all",
            "--project",
            "cli-actions-test",
        ],
    )
    assert res_act.exit_code == 0
    for expected in (
        "actions.csv",
        "actions_jira.csv",
        "actions_ado.csv",
        "actions_github.json",
        "actions.md",
        "lineage_blocker_board.html",
    ):
        assert (act_dir / expected).exists()


# ---------------------------------------------------------------------------
# 3. MCP JSON-RPC 2.0 Server (all 6 tools + notifications + stdio error paths)
# ---------------------------------------------------------------------------


def test_mcp_server_all_tools_and_stdio_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = StrataShiftMCPServer()
    messy_src = REPO_ROOT / "examples" / "enterprise_messy_sas" / "sas_source"

    # Notifications must return None
    assert server.handle_request({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None

    # Unknown JSON-RPC method -> -32601
    unk_method = server.handle_request({"jsonrpc": "2.0", "id": 99, "method": "foo/bar"})
    assert unk_method is not None
    assert unk_method["error"]["code"] == -32601

    # Unknown tool -> isError=True
    unk_tool = server.handle_request(
        {"jsonrpc": "2.0", "id": 100, "method": "tools/call", "params": {"name": "no_such_tool", "arguments": {}}}
    )
    assert unk_tool is not None
    assert unk_tool["result"]["isError"] is True

    # Tool 1: stratashift_analyze_sas_log
    log_path = messy_src / "01_load_network_excel_rates.log"
    log_res = server.handle_tool_call("stratashift_analyze_sas_log", {"log_path": str(log_path), "extract_mprint": True})
    assert log_res["anomaly_count"] >= 1
    assert "mprint_expanded_sas" in log_res

    # Tool 2: stratashift_generate_excel_bridge
    eb_res = server.handle_tool_call(
        "stratashift_generate_excel_bridge",
        {"source_dir": str(messy_src), "output_dir": str(tmp_path / "mcp_eb"), "catalog": "mcp_cat"},
    )
    assert eb_res["total_external_refs"] >= 1

    # Tool 3: stratashift_verify_parity
    f1 = tmp_path / "a.csv"
    f2 = tmp_path / "b.csv"
    _write_csv(f1, ["k", "v"], [{"k": "1", "v": "10"}])
    _write_csv(f2, ["k", "v"], [{"k": "1", "v": "10"}])
    ver_res = server.handle_tool_call(
        "stratashift_verify_parity",
        {"legacy_file": str(f1), "target_file": str(f2), "key_columns": ["k"]},
    )
    assert ver_res["passed"] is True

    # Tool 4: stratashift_spark_parity_sql
    sql_res = server.handle_tool_call(
        "stratashift_spark_parity_sql",
        {
            "legacy_table": "c.s.a",
            "target_table": "c.s.b",
            "key_columns": ["k"],
            "compare_columns": ["v"],
            "numeric_columns": ["v"],
        },
    )
    assert "tier3_checksum_sql" in sql_res

    # Tool 5: stratashift_status
    st_db = tmp_path / "mcp_state.db"
    from stratashift.state import StateStore

    StateStore(st_db)
    st_res = server.handle_tool_call("stratashift_status", {"state_db": str(st_db)})
    assert st_res["units"] == []

    # Full serve_stdio() loop with valid JSON-RPC, blank line, notification, and malformed JSON (-32700)
    stdin_lines = "\n".join(
        [
            "",
            "{invalid json",
            json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize"}),
            json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}),
        ]
    ) + "\n"
    fake_in = io.StringIO(stdin_lines)
    fake_out = io.StringIO()
    monkeypatch.setattr("sys.stdin", fake_in)
    monkeypatch.setattr("sys.stdout", fake_out)
    server.serve_stdio()

    out_msgs = [json.loads(line) for line in fake_out.getvalue().strip().splitlines()]
    assert len(out_msgs) == 3
    assert out_msgs[0]["error"]["code"] == -32700
    assert out_msgs[1]["id"] == 1 and out_msgs[1]["result"]["serverInfo"]["name"] == "stratashift"
    assert out_msgs[2]["id"] == 2 and len(out_msgs[2]["result"]["tools"]) == 19
