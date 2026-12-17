"""Comprehensive tests for StrataShift v0.4.0:
1. Wave -1 Root Source Discovery (Oracle, Teradata, DB2, CONNECT TO pass-through,
   read-only cross-domain SAS libs, mainframe LRECL INFILE, UNC Excel)
2. RootSourceCatalog (`sources.yaml` overlay, Pre-Wave-0 local & UC parity gates,
   Wave -1 strict/lenient gate evaluation, starter YAML export)
3. LineageActionEngine rules (`ROOT_SOURCE_ACQUISITION`, `ROOT_SOURCE_PARITY_DRIFT`)
   and Lineage Explorer HTML `"root_source"` nodes & `feeds` edges
4. ShadowDualRunTracker (consecutive pass streak, month-end close gating,
   Autonomic Parity Circuit-Breaker automatic demotion + live UC rollback + audit event)
5. CLI (`stratashift sources ...`, `stratashift shadow ...`, `stratashift actions --sources-yaml`)
   and MCP tools (`stratashift_root_sources`, `stratashift_shadow_status`).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from stratashift.cli import app
from stratashift.governance import (
    LineageActionEngine,
    RootSourceCatalog,
    ShadowDualRunTracker,
    TableCutoverRegistry,
    build_lineage_graph_data,
    generate_action_board_html,
    load_sources_overlay,
)
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import (
    ParityCertificate,
    RootSourceEngine,
    TableCutoverState,
)
from stratashift.plugins import DAGWavePlanner, SASSourcePlugin
from stratashift.state import StateStore

runner = CliRunner(env={"COLUMNS": "240"})


def _build_enterprise_wave_minus_1_fixture(tmp_path: Path) -> Path:
    src = tmp_path / "sas_estate"
    src.mkdir()

    # Wave 0 script ingesting Oracle LIBNAME + Teradata CONNECT TO pass-through + read-only actuarial SAS lib
    (src / "01_extract_claims.sas").write_text(
        """
        libname ora oracle path=erp_prod schema=fin;
        libname act '/sasdata/actuarial/prod' access=readonly;

        data work.claims_base;
            set ora.claims_hdr;
        run;

        proc sql;
            connect to teradata (server=td_prod database=edw);
            create table work.elig as
            select * from connection to teradata (
                select member_id, plan_cd from edw.member_eligibility
            );
            disconnect from teradata;
        quit;

        data silver.claims_enriched;
            merge work.claims_base work.elig act.mortality_rates;
            by member_id;
        run;
        """,
        encoding="utf-8",
    )

    # Wave 0 script reading mainframe fixed-width .dat + UNC Excel sheet
    (src / "02_load_external_files.sas").write_text(
        r"""
        filename mf '/mnt/mainframe/policy_master.dat' lrecl=400 recfm=f;
        data work.mf_raw;
            infile '/mnt/mainframe/policy_master.dat' lrecl=400;
            input @1 policy_id $10.;
        run;

        proc import datafile="\\corp-nas\finance\rebate_rates.xlsx"
            out=work.rates dbms=xlsx replace;
        run;

        data silver.policy_rates;
            merge work.mf_raw work.rates;
            by policy_id;
        run;
        """,
        encoding="utf-8",
    )

    # Wave 1 downstream consumer (creates blast radius!)
    (src / "03_gold_claims_mart.sas").write_text(
        """
        data gold.claims_mart;
            merge silver.claims_enriched silver.policy_rates;
            by member_id;
        run;
        """,
        encoding="utf-8",
    )
    return src


# =========================================================================
# 1. Wave -1 Root Source Discovery, Catalog, Parity Gate & Lineage Explorer
# =========================================================================


def test_wave_minus_1_discovery_catalog_parity_and_lineage_ui(tmp_path: Path) -> None:
    src = _build_enterprise_wave_minus_1_fixture(tmp_path)
    units = SASSourcePlugin().discover(src)
    plan = DAGWavePlanner().build_plan(
        project_name="enterprise-wave-minus-1",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )

    by_id = {u.unit_id: u for u in plan.units}
    u1_engines = {r.engine for r in by_id["01_extract_claims"].root_sources}
    assert RootSourceEngine.ORACLE in u1_engines
    assert RootSourceEngine.TERADATA in u1_engines
    assert RootSourceEngine.SAS_READONLY in u1_engines

    u2_engines = {r.engine for r in by_id["02_load_external_files"].root_sources}
    assert RootSourceEngine.FILE_MAINFRAME in u2_engines
    assert RootSourceEngine.FILE_UNC in u2_engines

    # Seed RootSourceCatalog with a declarative sources.yaml overlay
    sources_yaml = tmp_path / "sources.yaml"
    sources_yaml.write_text(
        """
default_bronze_catalog: corp_prod
default_bronze_schema: bronze_raw
sources:
  - source_id: oracle:ora.claims_hdr
    acquisition_state: already_in_databricks
    databricks_bronze_table: corp_prod.bronze_erp.claims_hdr
    sas_hydrated_table: corp_prod.sas_hydrated.claims_hdr
    owner: "@erp-data-eng"
  - source_id: teradata:edw.member_eligibility
    acquisition_state: needs_acquisition
    connector_type: adf_self_hosted_ir
    owner: "@edw-infra"
  - source_id: sas_readonly:act.mortality_rates
    acquisition_state: bridge_via_sas_hydrated
    sas_hydrated_table: corp_prod.sas_hydrated.mortality_rates
""",
        encoding="utf-8",
    )

    store = StateStore(tmp_path / "state.db")
    cat = RootSourceCatalog(store, catalog="corp_prod")
    entries = cat.seed_from_wave_plan(plan, overlay=load_sources_overlay(sources_yaml))
    assert len(entries) >= 5

    # Export starter YAML round-trip
    exported_yaml = cat.export_yaml(tmp_path / "exported_sources.yaml")
    assert exported_yaml.exists()
    assert "oracle:ora.claims_hdr" in exported_yaml.read_text(encoding="utf-8")

    # Strict Wave -1 gate blocks 01_extract_claims because teradata is needs_acquisition
    gate_strict = cat.check_wave_minus_1_gate(by_id["01_extract_claims"], strict=True)
    assert gate_strict.passed is False
    assert "teradata:edw.member_eligibility" in gate_strict.blocked_sources

    # Pre-Wave-0 Root Parity Gate (local DuckDB): first FAIL (bronze drift), then PASS!
    sas_csv = tmp_path / "sas_claims.csv"
    bronze_bad = tmp_path / "bronze_bad.csv"
    bronze_good = tmp_path / "bronze_good.csv"
    sas_csv.write_text("claim_id,amt\n1,100.0\n2,200.0\n", encoding="utf-8")
    bronze_bad.write_text("claim_id,amt\n1,100.0\n2,999.0\n", encoding="utf-8")
    bronze_good.write_text("claim_id,amt\n1,100.0\n2,200.0\n", encoding="utf-8")

    entry_fail, cert_fail = cat.verify_root_source_local(
        source_id="oracle:ora.claims_hdr",
        sas_extract_path=sas_csv,
        databricks_bronze_path=bronze_bad,
        key_columns=["claim_id"],
    )
    assert cert_fail.passed is False
    assert entry_fail.root_parity_passed is False

    # Action Engine emits BOTH ROOT_SOURCE_ACQUISITION and ROOT_SOURCE_PARITY_DRIFT!
    action_engine = LineageActionEngine(state=store)
    actions = action_engine.generate_actions(plan)
    rule_ids = {a.rule_id for a in actions}
    assert "ROOT_SOURCE_ACQUISITION" in rule_ids
    assert "ROOT_SOURCE_PARITY_DRIFT" in rule_ids

    # Fix Bronze drift -> Pre-Wave-0 Root Parity passes!
    entry_pass, cert_pass = cat.verify_root_source_local(
        source_id="oracle:ora.claims_hdr",
        sas_extract_path=sas_csv,
        databricks_bronze_path=bronze_good,
        key_columns=["claim_id"],
    )
    assert cert_pass.passed is True
    assert entry_pass.root_parity_passed is True

    # Zero-egress UC Root Parity Gate with stub executor
    class _PassUCExec:
        def __init__(self) -> None:
            self.n = 0

        def execute_sql(self, _sql: str) -> tuple[list[str], list[list[Any]]]:
            self.n += 1
            if self.n == 1:
                return ["column_name", "legacy_type", "target_type", "schema_status"], [
                    ["claim_id", "INT", "INT", "MATCH"],
                    ["amt", "DOUBLE", "DOUBLE", "MATCH"],
                ]
            if self.n == 2:
                return ["side", "row_count", "amt__nulls", "amt__sum"], [
                    ["legacy", 2, 0, 300.0],
                    ["target", 2, 0, 300.0],
                ]
            if self.n == 3:
                return ["claim_id_sha256", "diff_kind", "mismatched_columns"], []
            return ["side", "row_count", "canonical_xor_checksum"], [
                ["legacy", 2, "424242"],
                ["target", 2, "424242"],
            ]

    uc_entry, uc_cert = cat.verify_root_source_uc(
        source_id="oracle:ora.claims_hdr",
        key_columns=["claim_id"],
        compare_columns=["amt"],
        numeric_columns=["amt"],
        executor=_PassUCExec(),  # type: ignore[arg-type]
    )
    assert uc_cert.passed is True
    assert uc_entry.root_parity_certificate_id == uc_cert.certificate_id

    # Lineage Explorer graph includes Wave -1 root_source nodes + feeds edges
    graph = build_lineage_graph_data(plan, actions, state=store)
    root_nodes = [n for n in graph["nodes"] if n["kind"] == "root_source"]
    assert len(root_nodes) >= 5
    feeds_edges = [e for e in graph["edges"] if e["kind"] == "feeds"]
    assert len(feeds_edges) >= 5

    html_out = generate_action_board_html(plan, actions, tmp_path / "board.html", state=store)
    html_text = html_out.read_text(encoding="utf-8")
    assert "Root Sources" in html_text
    assert "oracle:ora.claims_hdr" in html_text


# =========================================================================
# 2. Shadow Dual-Run Tracker & Autonomic Parity Circuit-Breaker
# =========================================================================


def test_shadow_dual_run_burn_in_and_autonomic_circuit_breaker(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "shadow.db")
    reg = TableCutoverRegistry(store, catalog="corp_prod")
    tracker = ShadowDualRunTracker(store, reg)

    def _cert(cid: str, passed: bool, score: float = 1.0, mismatches: int = 0) -> ParityCertificate:
        return ParityCertificate(
            certificate_id=cid,
            unit_id="u_gold",
            dataset_name="claims_mart",
            passed=passed,
            overall_score=score,
            legacy_row_count=100,
            target_row_count=100,
            matched_rows=100 if passed else 98,
            mismatched_cell_count=mismatches,
        )

    # Day 1 passes, Day 2 drifts -> streak resets!
    tracker.record_shadow_run(
        legacy_name="gold.claims_mart",
        certificate=_cert("c_d1", True),
        business_date="2026-11-28",
    )
    rec_drift = tracker.record_shadow_run(
        legacy_name="gold.claims_mart",
        certificate=_cert("c_d2", False, score=0.98, mismatches=2),
        business_date="2026-11-29",
        auto_circuit_breaker=True,
    )
    # Was PARITY_CERTIFIED after Day 1 -> drift triggers circuit-breaker!
    assert rec_drift.circuit_breaker_triggered is True
    assert store.get_table_entry("gold.claims_mart").state == TableCutoverState.MIGRATED_SHADOW  # type: ignore[union-attr]

    # Days 3, 4, 5 (Day 5 is month-end) all pass -> clean streak of 3 + 1 month-end!
    tracker.record_shadow_run(
        legacy_name="gold.claims_mart",
        certificate=_cert("c_d3", True),
        business_date="2026-11-30",
        is_month_end=True,
    )
    tracker.record_shadow_run(
        legacy_name="gold.claims_mart",
        certificate=_cert("c_d4", True),
        business_date="2026-12-01",
    )

    # Require streak=3, month_end=1 -> still HOLD (2/3)
    verdict_hold = tracker.evaluate_cutover_readiness(
        "gold.claims_mart", required_consecutive_passes=3, required_month_end_passes=1
    )
    assert verdict_hold.ready_for_cutover is False
    assert verdict_hold.consecutive_passes == 2
    with pytest.raises(ValueError, match="Refusing to cut over"):
        tracker.promote_if_ready(
            "gold.claims_mart", required_consecutive_passes=3, required_month_end_passes=1
        )

    # Day 5 passes -> streak=3, month_end=1 -> READY & PROMOTES TO CUTOVER_ACTIVE!
    tracker.record_shadow_run(
        legacy_name="gold.claims_mart",
        certificate=_cert("c_d5", True),
        business_date="2026-12-02",
    )
    promoted, verdict_ok, _ = tracker.promote_if_ready(
        "gold.claims_mart", required_consecutive_passes=3, required_month_end_passes=1
    )
    assert verdict_ok.ready_for_cutover is True
    assert promoted.state == TableCutoverState.CUTOVER_ACTIVE

    # NOW simulate live production drift on a CUTOVER_ACTIVE table -> Autonomic Circuit-Breaker
    # MUST demote to MIGRATED_SHADOW, revert routing to USE_SAS_HYDRATED, and execute UC view rollback!
    executed_sqls: list[str] = []

    class _StubUC:
        warehouse_id = "wh_prod"

        def execute_sql(self, sql: str) -> tuple[list[str], list[list[Any]]]:
            executed_sqls.append(sql)
            return [], []

    rec_cb = tracker.record_shadow_run(
        legacy_name="gold.claims_mart",
        certificate=_cert("c_d6_drift", False, score=0.95, mismatches=5),
        business_date="2026-12-03",
        auto_circuit_breaker=True,
        execute_uc_rollback=True,
        uc_executor=_StubUC(),  # type: ignore[arg-type]
    )
    assert rec_cb.circuit_breaker_triggered is True
    assert rec_cb.rollback_executed is True
    assert any("sas_hydrated" in sql for sql in executed_sqls)

    reverted = store.get_table_entry("gold.claims_mart")
    assert reverted is not None
    assert reverted.state == TableCutoverState.MIGRATED_SHADOW
    _tbl, decision, _age = reg.resolve_active_source(reverted)
    assert decision == "USE_SAS_HYDRATED"

    # Audit bundle includes root_sources, shadow_runs, and circuit_breaker_rollback event!
    bundle_path = store.export_audit_bundle(tmp_path / "audit.json")
    bundle = json.loads(bundle_path.read_text(encoding="utf-8"))
    assert len(bundle["shadow_runs"]) == 6
    assert any(ev["event_type"] == "circuit_breaker_rollback" for ev in bundle["events"])


# =========================================================================
# 3. CLI (`sources`, `shadow`, `actions --sources-yaml`) & MCP Server Tools
# =========================================================================


def test_v04_cli_sources_shadow_and_mcp_tools(tmp_path: Path) -> None:
    src = _build_enterprise_wave_minus_1_fixture(tmp_path)
    state_db = tmp_path / "cli_v04.db"
    out_yaml = tmp_path / "starter_sources.yaml"

    # stratashift sources init & status & gate
    r_init = runner.invoke(
        app,
        ["sources", "init", str(src), "--state-db", str(state_db), "--out-yaml", str(out_yaml)],
    )
    assert r_init.exit_code == 0
    assert out_yaml.exists()

    r_status = runner.invoke(app, ["sources", "status", "--state-db", str(state_db)])
    assert r_status.exit_code == 0
    assert "oracle:ora.claims_hdr" in r_status.stdout

    # Strict Wave -1 gate fails while unmapped
    r_gate = runner.invoke(app, ["sources", "gate", str(src), "--state-db", str(state_db), "--strict"])
    assert r_gate.exit_code == 1

    # Local Pre-Wave-0 root verify via CLI
    f1 = tmp_path / "s1.csv"
    f2 = tmp_path / "b1.csv"
    f1.write_text("id,v\n1,10\n", encoding="utf-8")
    f2.write_text("id,v\n1,10\n", encoding="utf-8")
    r_ver = runner.invoke(
        app,
        [
            "sources",
            "verify",
            "oracle:ora.claims_hdr",
            "--sas-file",
            str(f1),
            "--bronze-file",
            str(f2),
            "--key-cols",
            "id",
            "--state-db",
            str(state_db),
        ],
    )
    assert r_ver.exit_code == 0
    assert "PASS" in r_ver.stdout

    # Actions CLI with --sources-yaml produces Wave -1 root actions & HTML board
    act_dir = tmp_path / "actions_v04"
    r_act = runner.invoke(
        app,
        [
            "actions",
            str(src),
            "--sources-yaml",
            str(out_yaml),
            "--state-db",
            str(state_db),
            "--out-dir",
            str(act_dir),
        ],
    )
    assert r_act.exit_code == 0
    assert (act_dir / "lineage_blocker_board.html").exists()

    # Shadow CLI record (2 passing days, 2nd is month-end) -> status -> promote!
    for bdate, is_me in (("2026-12-30", False), ("2026-12-31", True)):
        cmd = [
            "shadow",
            "record",
            "gold.claims_mart",
            "--business-date",
            bdate,
            "--legacy",
            str(f1),
            "--target",
            str(f2),
            "--key-cols",
            "id",
            "--state-db",
            str(state_db),
        ]
        if is_me:
            cmd.append("--month-end")
        r_rec = runner.invoke(app, cmd)
        assert r_rec.exit_code == 0

    r_sh_st = runner.invoke(
        app,
        [
            "shadow",
            "status",
            "--state-db",
            str(state_db),
            "--required-streak",
            "2",
            "--required-month-ends",
            "1",
        ],
    )
    assert r_sh_st.exit_code == 0
    assert "READY" in r_sh_st.stdout

    r_sh_prom = runner.invoke(
        app,
        [
            "shadow",
            "promote",
            "gold.claims_mart",
            "--state-db",
            str(state_db),
            "--required-streak",
            "2",
            "--required-month-ends",
            "1",
        ],
    )
    assert r_sh_prom.exit_code == 0
    assert "CUTOVER ACTIVE" in r_sh_prom.stdout

    # MCP server exposes both new v0.4 tools cleanly!
    srv = StrataShiftMCPServer()
    roots_res = srv.handle_tool_call("stratashift_root_sources", {"state_db": str(state_db)})
    assert roots_res["count"] >= 5

    shadow_res = srv.handle_tool_call(
        "stratashift_shadow_status",
        {"state_db": str(state_db), "required_consecutive_passes": 2, "required_month_end_passes": 1},
    )
    assert shadow_res["count"] >= 1
    assert any(v["ready_for_cutover"] for v in shadow_res["verdicts"])
