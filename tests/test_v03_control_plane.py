"""v0.3.0 Mixed-Estate Control Plane tests: TableCutoverRegistry, Pre-Usage Gate, UC Views & Action Engine."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from stratashift.governance import (
    LineageActionEngine,
    TableCutoverRegistry,
    build_lineage_graph_data,
    export_actions_ado_csv,
    export_actions_csv,
    export_actions_github_json,
    export_actions_jira_csv,
    export_actions_markdown,
    generate_action_board_html,
    load_ownership_overlay,
    sync_uc_routing_views,
)
from stratashift.models import (
    MigrationUnit,
    ParityCertificate,
    TableCutoverState,
    UnitStatus,
)
from stratashift.plugins import DAGWavePlanner, registry
from stratashift.state import StateStore

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_table_cutover_registry_lifecycle_and_upstream_gate(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "state.db")
    reg = TableCutoverRegistry(store, catalog="acme_prod", default_max_cert_age_hours=24.0)

    src_dir = REPO_ROOT / "examples" / "sas_to_databricks" / "sas_source"
    units = registry.get_source("sas").discover(src_dir)
    plan = DAGWavePlanner().build_plan(
        project_name="credit-exit",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )

    entries = reg.seed_from_wave_plan(plan)
    assert len(entries) >= 4
    # Every newly seeded table starts safely at SAS_HYDRATED
    assert all(e.state == TableCutoverState.SAS_HYDRATED for e in entries)

    # Cannot promote to CUTOVER_ACTIVE without a passing ParityCertificate unless force=True
    with pytest.raises(ValueError, match="Refusing to promote"):
        reg.promote_table("silver.customers_clean", TableCutoverState.CUTOVER_ACTIVE)

    # Record a FAILING parity cert -> table stays in MIGRATED_SHADOW
    now = datetime.now(UTC)
    fail_cert = ParityCertificate(
        certificate_id="cert_fail_1",
        unit_id="01_ingest_customers",
        dataset_name="customers_clean",
        passed=False,
        overall_score=0.95,
        verified_at=now,
    )
    e_fail = reg.record_parity_result(legacy_name="silver.customers_clean", certificate=fail_cert)
    assert e_fail.state == TableCutoverState.MIGRATED_SHADOW

    # Downstream consumer (`03_risk_scoring`) checks Pre-Usage Upstream Parity Gate:
    risk_unit = next(u for u in plan.units if u.unit_id == "03_risk_scoring")
    safe_gate = reg.check_upstream_parity_gate(risk_unit, strict=False, now=now)
    assert safe_gate.passed is True
    assert len(safe_gate.warnings) >= 1
    cust_res = next(r for r in safe_gate.resolutions if "customers_clean" in r.legacy_name)
    assert cust_res.decision == "USE_SAS_HYDRATED"

    strict_gate = reg.check_upstream_parity_gate(risk_unit, strict=True, now=now)
    assert strict_gate.passed is False
    assert "silver.customers_clean" in strict_gate.blocked_tables

    # Now record a FRESH passing ParityCertificate -> table promotes to PARITY_CERTIFIED
    pass_cert = ParityCertificate(
        certificate_id="cert_pass_1",
        unit_id="01_ingest_customers",
        dataset_name="customers_clean",
        passed=True,
        overall_score=1.0,
        verified_at=now,
    )
    e_pass = reg.record_parity_result(legacy_name="silver.customers_clean", certificate=pass_cert)
    assert e_pass.state == TableCutoverState.PARITY_CERTIFIED

    gate_after = reg.check_upstream_parity_gate(risk_unit, strict=True, now=now + timedelta(hours=2))
    cust_after = next(r for r in gate_after.resolutions if "customers_clean" in r.legacy_name)
    assert cust_after.decision == "USE_DATABRICKS"
    assert cust_after.resolved_table == "acme_prod.silver_curated.customers_clean"

    # Stale certificate (> 24h) automatically blocks under strict mode and falls back to SAS_HYDRATED in safe mode
    stale_gate = reg.check_upstream_parity_gate(risk_unit, strict=True, now=now + timedelta(hours=48))
    assert stale_gate.passed is False
    assert "silver.customers_clean" in stale_gate.blocked_tables

    # Promote to CUTOVER_ACTIVE -> always routes to Databricks regardless of cert age
    cutover = reg.promote_table("silver.customers_clean", TableCutoverState.CUTOVER_ACTIVE)
    assert cutover.state == TableCutoverState.CUTOVER_ACTIVE
    cutover_gate = reg.check_upstream_parity_gate(risk_unit, strict=True, now=now + timedelta(days=30))
    cust_cut = next(r for r in cutover_gate.resolutions if "customers_clean" in r.legacy_name)
    assert cust_cut.decision == "USE_DATABRICKS"

    # Zero-rewrite Unity Catalog routing view SQL flips automatically
    sqls = reg.generate_uc_routing_views_sql(now=now + timedelta(days=30))
    combined = "\n".join(sqls)
    assert "CREATE SCHEMA IF NOT EXISTS `acme_prod`.`mig_routing`;" in combined
    assert "CREATE OR REPLACE VIEW acme_prod.mig_routing.silver_customers_clean" in combined
    assert "AS SELECT * FROM acme_prod.silver_curated.customers_clean;" in combined

    # YAML export/import round-trip
    yaml_path = reg.export_yaml(tmp_path / "table_registry.yaml")
    store2 = StateStore(tmp_path / "state2.db")
    reg2 = TableCutoverRegistry(store2, catalog="acme_prod")
    loaded = reg2.import_yaml(yaml_path)
    assert len(loaded) == len(entries)
    assert store2.get_table_entry("silver.customers_clean") is not None


def test_sync_uc_routing_views_executes_all_statements(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "state.db")
    reg = TableCutoverRegistry(store, catalog="workspace", routing_schema="stratashift_routing")
    u = MigrationUnit(
        unit_id="u1",
        source_path="u1.sas",
        absolute_path=str(tmp_path / "u1.sas"),
        outputs_written=["silver.orders"],
    )
    plan = DAGWavePlanner().build_plan(
        project_name="p", source_platform="sas", target_platform="databricks", units=[u]
    )
    reg.seed_from_wave_plan(plan)

    class _FakeExec:
        warehouse_id = "wh-test"
        executed: list[str] = []

        def execute_sql(self, stmt: str) -> tuple[list[str], list[list[Any]]]:
            self.executed.append(stmt)
            return [], []

    ex = _FakeExec()
    res = sync_uc_routing_views(reg, executor=ex)
    assert res["views_synced"] == 1
    assert res["statements_executed"] == 2
    assert any("CREATE OR REPLACE VIEW workspace.stratashift_routing.silver_orders" in s for s in ex.executed)


def test_lineage_action_engine_exporters_and_html_board(tmp_path: Path) -> None:
    src_dir = REPO_ROOT / "examples" / "enterprise_messy_sas" / "sas_source"
    units = registry.get_source("sas").discover(src_dir)
    plan = DAGWavePlanner().build_plan(
        project_name="messy-enterprise-exit",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    store = StateStore(tmp_path / "state.db")
    store.save_wave_plan(plan)
    # Mark one unit FAILED to verify Governance waiver action emission
    store.update_unit_status(
        plan.units[0].unit_id, UnitStatus.FAILED, last_error="2 rounding mismatches"
    )

    reg = TableCutoverRegistry(store, catalog="acme_prod")
    reg_entries = reg.seed_from_wave_plan(plan)

    overlay = load_ownership_overlay(REPO_ROOT / "configs" / "ownership.example.yaml")
    engine = LineageActionEngine(ownership=overlay, state=store, table_registry=reg)
    actions_run1 = engine.generate_actions(plan)
    actions_run2 = engine.generate_actions(plan)

    # 100% deterministic & idempotent action IDs across runs
    assert [a.action_id for a in actions_run1] == [a.action_id for a in actions_run2]
    rule_ids = {a.rule_id for a in actions_run1}
    assert "UNC_EXCEL_BRIDGE" in rule_ids
    assert "TIER_C_REPLACEMENT" in rule_ids
    assert "DYNAMIC_MACRO_MPRINT" in rule_ids
    assert "PARITY_WAIVER_REVIEW" in rule_ids
    assert "BLACKOUT_FREEZE_GUARD" in rule_ids

    # All 5 exporters + standalone filterable HTML Blocker Board
    csv_p = export_actions_csv(actions_run1, tmp_path / "actions.csv")
    jira_p = export_actions_jira_csv(actions_run1, tmp_path / "jira.csv")
    ado_p = export_actions_ado_csv(actions_run1, tmp_path / "ado.csv")
    gh_p = export_actions_github_json(actions_run1, tmp_path / "gh.json")
    md_p = export_actions_markdown(actions_run1, tmp_path / "actions.md")
    html_p = generate_action_board_html(
        plan, actions_run1, tmp_path / "board.html", registry_entries=reg_entries
    )

    assert csv_p.exists() and "UNC_EXCEL_BRIDGE" in csv_p.read_text(encoding="utf-8")
    assert jira_p.exists() and "External ID" in jira_p.read_text(encoding="utf-8")
    assert ado_p.exists() and "Work Item Type" in ado_p.read_text(encoding="utf-8")
    gh_data = json.loads(gh_p.read_text(encoding="utf-8"))
    assert len(gh_data["issues"]) == len(actions_run1)
    assert "stratashift-action-id:" in gh_data["issues"][0]["body"]
    assert md_p.exists() and "Action Ledger" in md_p.read_text(encoding="utf-8")
    html_txt = html_p.read_text(encoding="utf-8")
    assert "StrataShift Lineage Explorer &amp; Action Control Plane" in html_txt
    assert "Mixed-Estate Table Cutover Registry" in html_txt
    assert "LINEAGE_DATA" in html_txt
    assert "applyActionFilters" in html_txt


def test_lineage_explorer_graph_traces_scripts_tables_and_statuses(tmp_path: Path) -> None:
    src_dir = REPO_ROOT / "examples" / "sas_to_databricks" / "sas_source"
    units = registry.get_source("sas").discover(src_dir)
    plan = DAGWavePlanner().build_plan(
        project_name="credit-risk-lineage",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    store = StateStore(tmp_path / "state.db")
    store.save_wave_plan(plan)
    store.update_unit_status("01_ingest_customers", UnitStatus.PARITY_VERIFIED)
    store.update_unit_status("02_tx_aggregation", UnitStatus.FAILED, last_error="missing rows")

    reg = TableCutoverRegistry(store, catalog="acme_prod")
    reg.seed_from_wave_plan(plan)
    reg.record_parity_result(
        legacy_name="silver.customers_clean",
        certificate=ParityCertificate(
            certificate_id="cert_cust_ok",
            unit_id="01_ingest_customers",
            dataset_name="customers_clean",
            passed=True,
            overall_score=1.0,
        ),
    )
    reg.promote_table("silver.customers_clean", TableCutoverState.CUTOVER_ACTIVE)
    reg.record_parity_result(
        legacy_name="silver.tx_summary",
        certificate=ParityCertificate(
            certificate_id="cert_tx_fail",
            unit_id="02_tx_aggregation",
            dataset_name="tx_summary",
            passed=False,
            overall_score=0.90,
        ),
    )

    actions = LineageActionEngine(state=store, table_registry=reg).generate_actions(plan)
    graph = build_lineage_graph_data(
        plan,
        actions,
        registry_entries=store.list_table_entries(),
        state=store,
    )
    nodes_by_id = {n["id"]: n for n in graph["nodes"]}
    assert nodes_by_id["script:01_ingest_customers"]["status"] == "parity_verified"
    assert nodes_by_id["script:02_tx_aggregation"]["status"] == "failed"
    assert nodes_by_id["table:silver.customers_clean"]["status"] == "cutover_active"
    assert nodes_by_id["table:silver.tx_summary"]["status"] == "migrated_shadow"

    # Verify directed table->script->table lineage path into 03_risk_scoring -> gold executive summary
    edge_pairs = {(e["source"], e["target"]) for e in graph["edges"]}
    assert ("script:01_ingest_customers", "table:silver.customers_clean") in edge_pairs
    assert ("table:silver.customers_clean", "script:03_risk_scoring") in edge_pairs
    assert ("script:03_risk_scoring", "table:silver.customer_risk_scores") in edge_pairs
    assert ("table:silver.customer_risk_scores", "script:04_executive_summary") in edge_pairs
    assert ("script:04_executive_summary", "table:gold.executive_risk_summary") in edge_pairs

    board = generate_action_board_html(
        plan,
        actions,
        tmp_path / "credit_lineage_board.html",
        registry_entries=store.list_table_entries(),
        state=store,
    )
    text = board.read_text(encoding="utf-8")
    assert "silver.customers_clean" in text
    assert "cutover_active" in text
    assert "migrated_shadow" in text
