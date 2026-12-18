"""Tests for Entra ID (Azure AD) Group UC GRANT DDL & Owner-Only Source Handoff Routing."""

from __future__ import annotations

from pathlib import Path

from typer.testing import CliRunner

from stratashift.cli import app
from stratashift.governance import (
    LineageActionEngine,
    RootSourceCatalog,
    TableCutoverRegistry,
    load_ownership_overlay,
)
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import (
    ExternalFileRef,
    MigrationUnit,
    RootAcquisitionState,
    RootSourceEngine,
    RootSourceEntry,
    TableCutoverState,
    TableRegistryEntry,
    WavePlan,
)
from stratashift.state import StateStore

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_entra_id_group_uc_grants_ddl_cli_and_mcp(tmp_path: Path) -> None:
    db = tmp_path / "grants_state.db"
    store = StateStore(db)
    store.upsert_table_entry(
        TableRegistryEntry(
            legacy_name="treasury.daily_rates",
            sas_hydrated_table="prod_fin.sas_hydrated.daily_rates",
            databricks_target_table="prod_fin.silver_curated.daily_rates",
            routing_view_name="prod_fin.mig_routing.treasury_daily_rates",
            state=TableCutoverState.PARITY_CERTIFIED,
            cohort="treasury-rates",
        )
    )
    store.upsert_table_entry(
        TableRegistryEntry(
            legacy_name="risk.pd_scores",
            sas_hydrated_table="prod_fin.sas_hydrated.pd_scores",
            databricks_target_table="prod_fin.gold_analytics.pd_scores",
            routing_view_name="prod_fin.mig_routing.risk_pd_scores",
            state=TableCutoverState.CUTOVER_ACTIVE,
            cohort="credit-risk-ml",
        )
    )

    own_path = REPO_ROOT / "configs" / "ownership.example.yaml"
    overlay = load_ownership_overlay(own_path)
    reg = TableCutoverRegistry(store)
    stmts = reg.generate_uc_grants_sql(
        overlay,
        volumes=["/Volumes/prod_fin/bronze_raw/treasury_drops"],
    )
    sql_blob = "\n".join(stmts)

    assert "GRANT USE CATALOG ON CATALOG `prod_fin` TO `AAD_TREASURY_ANALYTICS_READ`;" in sql_blob
    assert "GRANT SELECT ON VIEW prod_fin.mig_routing.treasury_daily_rates TO `AAD_TREASURY_ANALYTICS_READ`;" in sql_blob
    assert "GRANT MODIFY, SELECT ON TABLE prod_fin.silver_curated.daily_rates TO `AAD_TREASURY_ETL_SP`;" in sql_blob
    assert "GRANT SELECT ON TABLE prod_fin.gold_analytics.pd_scores TO `AAD_CREDIT_RISK_MODELING_READ`;" in sql_blob
    assert "GRANT READ VOLUME, WRITE VOLUME ON VOLUME prod_fin.bronze_raw.treasury_drops TO `AAD_TREASURY_VOLUME_OPS`;" in sql_blob

    # CLI roundtrip
    runner = CliRunner(env={"COLUMNS": "240"})
    out_sql = tmp_path / "uc_grants.sql"
    r = runner.invoke(
        app,
        [
            "registry",
            "grants",
            "--ownership",
            str(own_path),
            "--state-db",
            str(db),
            "--out",
            str(out_sql),
            "--volume",
            "/Volumes/prod_fin/bronze_raw/treasury_drops",
        ],
    )
    assert r.exit_code == 0, r.stdout
    assert out_sql.exists()
    assert "AAD_TREASURY_ANALYTICS_READ" in out_sql.read_text(encoding="utf-8")

    # MCP roundtrip
    mcp = StrataShiftMCPServer()
    m_res = mcp.handle_tool_call(
        "stratashift_generate_uc_grants",
        {
            "state_db": str(db),
            "ownership_yaml": str(own_path),
            "volumes": ["/Volumes/prod_fin/bronze_raw/treasury_drops"],
        },
    )
    assert m_res["grant_statement_count"] >= 10


def test_owner_only_network_drive_and_sandbox_handoff_routing(tmp_path: Path) -> None:
    db = tmp_path / "handoff.db"
    store = StateStore(db)
    overlay = load_ownership_overlay(REPO_ROOT / "configs" / "ownership.example.yaml")

    unit = MigrationUnit(
        unit_id="01_treasury_excel",
        source_path="treasury/01_treasury_excel.sas",
        absolute_path=str(tmp_path / "01_treasury_excel.sas"),
        external_files=[
            ExternalFileRef(
                direction="read",
                file_format="excel",
                raw_path=r"H:\MyPrivateDrive\treasury_rates.xlsx",
                is_network_share=True,
                proc_or_stmt="PROC IMPORT",
            )
        ],
        outputs_written=["treasury.daily_rates"],
    )
    plan = WavePlan(
        project_name="owner-handoff-test",
        source_platform="sas",
        target_platform="databricks",
        units=[unit],
        waves=[[unit.unit_id]],
    )

    owner_root = RootSourceEntry(
        source_id="sandbox:personal_rates",
        engine=RootSourceEngine.FILE_UNC,
        legacy_ref=r"H:\MyPrivateDrive\treasury_rates.xlsx",
        acquisition_state=RootAcquisitionState.OWNER_ONLY_HANDOFF,
        owner="treasury-vp@corp.example",
        cohort="treasury-rates",
        consumer_unit_ids=[unit.unit_id],
    )
    store.upsert_root_source(owner_root)

    # Wave -1 gate blocks strict central factory execution until owner completes handoff
    cat = RootSourceCatalog(store)
    gate_strict = cat.check_wave_minus_1_gate(unit, strict=True)
    assert gate_strict.passed is False
    assert "sandbox:personal_rates" in gate_strict.blocked_sources

    gate_lenient = cat.check_wave_minus_1_gate(unit, strict=False)
    assert gate_lenient.passed is True
    assert any("process-owner handoff" in w.lower() for w in gate_lenient.warnings)

    # LineageActionEngine routes OWNER_ONLY_SOURCE_HANDOFF tickets to SAS Process Owner
    engine = LineageActionEngine(ownership=overlay, state=store, root_sources=[owner_root])
    actions = engine.generate_actions(plan)
    handoff_actions = [a for a in actions if a.rule_id == "OWNER_ONLY_SOURCE_HANDOFF"]
    assert len(handoff_actions) == 2
    assert all(a.owner_role == "SAS Process Owner" for a in handoff_actions)
    assert all(a.assignee == "treasury-vp@corp.example" for a in handoff_actions)
    assert any("custom_table_mapping" in a.description for a in handoff_actions)
