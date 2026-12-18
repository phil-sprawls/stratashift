"""Tests for Process-Owner UAT Sign-Off & Self-Reproducibility Pack (`stratashift uat-pack`)."""

from __future__ import annotations

import csv
from pathlib import Path

import yaml
from typer.testing import CliRunner

from stratashift.cli import app
from stratashift.governance import generate_uat_pack, load_ownership_overlay
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import (
    ColumnProfileDiff,
    MigrationUnit,
    ParityCertificate,
    ParityWaiver,
    TableCutoverState,
    TableRegistryEntry,
)
from stratashift.parity.statistical_parity import StatisticalParityEngine
from stratashift.state import StateStore

REPO_ROOT = Path(__file__).resolve().parents[1]


def _seed_uat_state(tmp_path: Path) -> Path:
    db = tmp_path / "uat_state.db"
    store = StateStore(db)

    # Cohort 1: treasury-rates (owner: treasury-vp@corp.example)
    store.upsert_unit(
        MigrationUnit(
            unit_id="01_treasury_rates",
            source_path="treasury/01_treasury_rates.sas",
            absolute_path=str(tmp_path / "01_treasury_rates.sas"),
            outputs_written=["treasury.daily_rates"],
        )
    )
    store.upsert_table_entry(
        TableRegistryEntry(
            legacy_name="treasury.daily_rates",
            sas_hydrated_table="prod_fin.sas_hydrated.daily_rates",
            databricks_target_table="prod_fin.silver_curated.daily_rates",
            routing_view_name="prod_fin.mig_routing.treasury_daily_rates",
            state=TableCutoverState.PARITY_CERTIFIED,
            cohort="treasury-rates",
            owner="treasury-vp@corp.example",
        )
    )
    store.save_certificate(
        ParityCertificate(
            certificate_id="cert_treasury_01",
            unit_id="01_treasury_rates",
            dataset_name="treasury.daily_rates",
            passed=True,
            overall_score=1.0,
            legacy_row_count=500,
            target_row_count=500,
            matched_rows=500,
            key_columns=["rate_date", "ccy"],
            column_diffs=[
                ColumnProfileDiff(
                    column="rate_date",
                    legacy_dtype="date",
                    target_dtype="date",
                    dtype_compatible=True,
                    legacy_nulls=0,
                    target_nulls=0,
                    legacy_min="2026-01-01",
                    target_min="2026-01-01",
                    legacy_max="2026-12-31",
                    target_max="2026-12-31",
                    passed=True,
                ),
                ColumnProfileDiff(
                    column="fx_rate",
                    legacy_dtype="numeric",
                    target_dtype="numeric",
                    dtype_compatible=True,
                    legacy_nulls=0,
                    target_nulls=0,
                    legacy_sum=624.125,
                    target_sum=624.125,
                    legacy_mean=1.24825,
                    target_mean=1.24825,
                    passed=True,
                ),
            ],
            applied_waivers=[
                ParityWaiver(
                    waiver_id="WVR-TREAS-01",
                    dataset_name="treasury.daily_rates",
                    column="source_code",
                    reason="Removed legacy 6-char truncation",
                    approver="treasury-vp@corp.example",
                    ticket_id="FIN-102",
                )
            ],
            waived_cell_count=2,
            certificate_sha256="a" * 64,
            diagnostic_summary="PARITY PROVEN: 500 rows verified (100%).",
        )
    )

    # Cohort 2: credit-risk-ml (owner: credit-risk-director@corp.example) with Tier-C stat cert
    store.upsert_unit(
        MigrationUnit(
            unit_id="02_credit_logistic",
            source_path="risk/02_credit_logistic.sas",
            absolute_path=str(tmp_path / "02_credit_logistic.sas"),
            outputs_written=["risk.pd_params"],
        )
    )
    store.upsert_table_entry(
        TableRegistryEntry(
            legacy_name="risk.pd_params",
            sas_hydrated_table="prod_fin.sas_hydrated.pd_params",
            databricks_target_table="prod_fin.gold_analytics.pd_params",
            routing_view_name="prod_fin.mig_routing.risk_pd_params",
            state=TableCutoverState.PARITY_CERTIFIED,
            cohort="credit-risk-ml",
            owner="credit-risk-director@corp.example",
        )
    )
    p1 = tmp_path / "p1.csv"
    p2 = tmp_path / "p2.csv"
    for p, val in ((p1, 1.25), (p2, 1.2502)):
        with p.open("w", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=["Parameter", "Estimate"])
            w.writeheader()
            w.writerow({"Parameter": "Intercept", "Estimate": val})
    scert = StatisticalParityEngine().compare_files(
        unit_id="02_credit_logistic",
        dataset_name="risk.pd_params",
        legacy_path=p1,
        target_path=p2,
        proc_family="PROC LOGISTIC",
        parameter_key_column="Parameter",
    )
    store.save_stat_certificate(scert)
    return db


def test_uat_pack_owner_scoping_reproducibility_artifacts_cli_and_mcp(tmp_path: Path) -> None:
    db = _seed_uat_state(tmp_path)
    own_path = REPO_ROOT / "configs" / "ownership.example.yaml"
    overlay = load_ownership_overlay(own_path)
    store = StateStore(db)

    # 1. Scope strictly to Treasury VP -> MUST include only treasury.daily_rates, NOT credit-risk-ml!
    treas_dir = tmp_path / "uat_treasury"
    rep_treas = generate_uat_pack(
        store,
        output_dir=treas_dir,
        ownership=overlay,
        owner_filter="treasury-vp@corp.example",
        project_name="fin-2026",
        waivers_file="configs/parity_waivers.yaml",
    )
    assert rep_treas.total_certificates == 1
    assert rep_treas.passed_certificates == 1
    assert rep_treas.waived_certificates == 1
    assert rep_treas.entries[0].dataset_name == "treasury.daily_rates"

    # All 6 artifacts generated cleanly
    for key in ("html", "sql", "ps1", "sh", "signoff_yaml", "json"):
        assert Path(rep_treas.artifacts[key]).exists()

    sql_txt = Path(rep_treas.artifacts["sql"]).read_text(encoding="utf-8")
    assert "prod_fin.sas_hydrated.daily_rates" in sql_txt
    assert "prod_fin.silver_curated.daily_rates" in sql_txt
    assert "BIT_XOR(XXHASH64(" in sql_txt

    ps1_txt = Path(rep_treas.artifacts["ps1"]).read_text(encoding="utf-8")
    assert "stratashift verify" in ps1_txt
    assert "--keys rate_date,ccy" in ps1_txt
    assert "--waivers configs/parity_waivers.yaml" in ps1_txt

    html_txt = Path(rep_treas.artifacts["html"]).read_text(encoding="utf-8")
    assert "Copy Databricks SQL" in html_txt
    assert "WVR-TREAS-01" in html_txt
    assert "risk.pd_params" not in html_txt

    signoff = yaml.safe_load(Path(rep_treas.artifacts["signoff_yaml"]).read_text(encoding="utf-8"))
    assert signoff["decision"] == "PENDING"
    assert len(signoff["verified_certificates"]) == 1
    assert signoff["verified_certificates"][0]["certificate_id"] == "cert_treasury_01"

    # 2. Full pack via CLI (`stratashift uat-pack`) includes BOTH deterministic & Tier-C statistical certs!
    runner = CliRunner(env={"COLUMNS": "240"})
    cli_out = tmp_path / "uat_all_cli"
    r = runner.invoke(
        app,
        [
            "uat-pack",
            "--state-db",
            str(db),
            "--ownership",
            str(own_path),
            "--out-dir",
            str(cli_out),
            "--project",
            "fin-2026",
        ],
    )
    assert r.exit_code == 0, r.stdout
    assert (cli_out / "uat_signoff_report.html").exists()
    assert "PROC LOGISTIC" in (cli_out / "uat_signoff_report.html").read_text(encoding="utf-8")

    # 3. MCP tool (`stratashift_generate_uat_pack`) filtered by cohort
    mcp = StrataShiftMCPServer()
    m_res = mcp.handle_tool_call(
        "stratashift_generate_uat_pack",
        {
            "state_db": str(db),
            "output_dir": str(tmp_path / "uat_mcp"),
            "ownership_yaml": str(own_path),
            "cohort": "credit-risk-ml",
        },
    )
    assert m_res["total_certificates"] == 1
    assert m_res["statistical_certificates"] == 1
    assert m_res["entries"][0]["dataset_name"] == "risk.pd_params"
