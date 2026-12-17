"""Comprehensive tests for StrataShift v0.8.0:
1. Tier-C Statistical Parity Engine (KS-test, PSI, quantile bands, ROC-AUC, RMSE, Spearman rho)
2. Regression parameter estimate table parity (PROC GLM / PROC MIXED / PROC LOGISTIC estimates)
3. One-Click SR 11-7, SOX 404 & FDA 21 CFR Part 11 Compliance Dossier (HTML + JSON + SHA256SUMS)
4. CLI (`stratashift verify-stat`, `stratashift dossier`) & MCP tools.
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
from pathlib import Path

from typer.testing import CliRunner

from stratashift.cli import app
from stratashift.governance.compliance_dossier import generate_compliance_dossier
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import (
    ComplianceFramework,
    MigrationUnit,
    ParityCertificate,
    ParityWaiver,
    RootAcquisitionState,
    RootSourceEngine,
    RootSourceEntry,
    SelfServiceReceipt,
    ShadowRunRecord,
    TableCutoverState,
    TableRegistryEntry,
    UnitStatus,
)
from stratashift.parity.statistical_parity import (
    StatisticalParityConfig,
    StatisticalParityEngine,
    compute_ks_2samp,
    compute_psi,
    compute_roc_auc,
    compute_spearman,
)
from stratashift.state import StateStore


def _write_rows(path: Path, fieldnames: list[str], rows: list[dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    return path


def test_statistical_primitives_and_proc_logistic_scorecard_pass_and_fail(tmp_path: Path) -> None:
    # 1. Verify textbook statistical primitives
    base = [i / 200.0 for i in range(1, 201)]
    near = [min(0.9999, max(0.0001, v + (0.0002 if i % 2 == 0 else -0.0002))) for i, v in enumerate(base)]
    shifted = [min(0.9999, v * 0.55 + 0.35) for v in base]

    ks_ok_d, ks_ok_p = compute_ks_2samp(base, near)
    assert ks_ok_d < 0.02 and ks_ok_p > 0.90
    ks_bad_d, ks_bad_p = compute_ks_2samp(base, shifted)
    assert ks_bad_d > 0.25 and ks_bad_p < 0.001

    assert compute_psi(base, near) < 0.01
    assert compute_psi(base, shifted) > 0.25

    y_true = [1 if v >= 0.55 else 0 for v in base]
    assert compute_roc_auc(y_true, base) == 1.0
    rho = compute_spearman(base, near)
    assert rho is not None and rho > 0.999

    # 2. Build synthetic PROC LOGISTIC credit scorecard dataset (200 loans)
    leg_rows = []
    tgt_pass_rows = []
    tgt_drift_rows = []
    for idx in range(200):
        prob = 0.05 + 0.90 * (idx / 199.0)
        # Noisy binary default label correlated with prob
        default = 1 if (prob + 0.15 * math.sin(idx * 1.7)) > 0.55 else 0
        # Tiny solver noise (~1e-4) -> MUST PASS Tier-C
        prob_pass = min(0.9999, max(0.0001, prob + (0.00015 * math.cos(idx))))
        # Systematic calibration drift + rank scrambling -> MUST FAIL Tier-C
        prob_drift = min(0.9999, max(0.0001, 0.50 + 0.25 * math.sin(idx * 0.4)))

        leg_rows.append({"loan_id": f"L{idx:04d}", "default_flag": default, "pd_score": round(prob, 6)})
        tgt_pass_rows.append({"loan_id": f"L{idx:04d}", "default_flag": default, "pd_score": round(prob_pass, 6)})
        tgt_drift_rows.append({"loan_id": f"L{idx:04d}", "default_flag": default, "pd_score": round(prob_drift, 6)})

    leg_f = _write_rows(tmp_path / "leg_scores.csv", ["loan_id", "default_flag", "pd_score"], leg_rows)
    pass_f = _write_rows(tmp_path / "tgt_pass.csv", ["loan_id", "default_flag", "pd_score"], tgt_pass_rows)
    drift_f = _write_rows(tmp_path / "tgt_drift.csv", ["loan_id", "default_flag", "pd_score"], tgt_drift_rows)

    eng = StatisticalParityEngine(StatisticalParityConfig())
    cert_pass = eng.compare_files(
        unit_id="05_credit_logistic",
        dataset_name="credit_pd_scores",
        legacy_path=leg_f,
        target_path=pass_f,
        proc_family="PROC LOGISTIC",
        numeric_columns=["pd_score"],
        key_columns=["loan_id"],
        score_column="pd_score",
        target_column="default_flag",
    )
    assert cert_pass.passed is True
    assert cert_pass.overall_score == 1.0
    assert cert_pass.auc_delta is not None and cert_pass.auc_delta <= 0.002
    assert cert_pass.rank_correlation is not None and cert_pass.rank_correlation > 0.999
    assert len(cert_pass.certificate_sha256) == 64

    cert_fail = eng.compare_files(
        unit_id="05_credit_logistic",
        dataset_name="credit_pd_scores",
        legacy_path=leg_f,
        target_path=drift_f,
        proc_family="PROC LOGISTIC",
        numeric_columns=["pd_score"],
        key_columns=["loan_id"],
        score_column="pd_score",
        target_column="default_flag",
    )
    assert cert_fail.passed is False
    assert any(m.metric_kind == "psi" and not m.passed for m in cert_fail.metrics)
    assert any(m.metric_kind == "roc_auc_delta" and not m.passed for m in cert_fail.metrics)


def test_proc_mixed_parameter_estimate_table_tolerance(tmp_path: Path) -> None:
    leg_params = [
        {"Parameter": "Intercept", "Estimate": 1.2450, "StdErr": 0.1120, "Probt": 0.0001},
        {"Parameter": "Treatment_A", "Estimate": -0.6380, "StdErr": 0.0840, "Probt": 0.0004},
        {"Parameter": "Age_Baseline", "Estimate": 0.0215, "StdErr": 0.0042, "Probt": 0.0012},
    ]
    tgt_ok = [
        {"Parameter": "Intercept", "Estimate": 1.2453, "StdErr": 0.1121, "Probt": 0.0001},
        {"Parameter": "Treatment_A", "Estimate": -0.6378, "StdErr": 0.0841, "Probt": 0.0004},
        {"Parameter": "Age_Baseline", "Estimate": 0.0215, "StdErr": 0.0042, "Probt": 0.0012},
    ]
    tgt_bad = [
        {"Parameter": "Intercept", "Estimate": 1.2453, "StdErr": 0.1121, "Probt": 0.0001},
        {"Parameter": "Treatment_A", "Estimate": -0.5100, "StdErr": 0.0841, "Probt": 0.0200},
        {"Parameter": "Age_Baseline", "Estimate": 0.0215, "StdErr": 0.0042, "Probt": 0.0012},
    ]
    lf = _write_rows(tmp_path / "leg_p.csv", ["Parameter", "Estimate", "StdErr", "Probt"], leg_params)
    okf = _write_rows(tmp_path / "ok_p.csv", ["Parameter", "Estimate", "StdErr", "Probt"], tgt_ok)
    badf = _write_rows(tmp_path / "bad_p.csv", ["Parameter", "Estimate", "StdErr", "Probt"], tgt_bad)

    eng = StatisticalParityEngine()
    c_ok = eng.compare_files(
        unit_id="08_clinical_mixed",
        dataset_name="mixed_fixed_effects",
        legacy_path=lf,
        target_path=okf,
        proc_family="PROC MIXED",
        parameter_key_column="Parameter",
    )
    assert c_ok.passed is True
    assert all(m.metric_kind == "parameter_tolerance" for m in c_ok.metrics)

    c_bad = eng.compare_files(
        unit_id="08_clinical_mixed",
        dataset_name="mixed_fixed_effects",
        legacy_path=lf,
        target_path=badf,
        proc_family="PROC MIXED",
        parameter_key_column="Parameter",
    )
    assert c_bad.passed is False
    assert "Treatment_A" in c_bad.diagnostic_summary


def test_compliance_dossier_sr117_sox_fda_and_sha256_manifest(tmp_path: Path) -> None:
    db = tmp_path / "audit_state.db"
    store = StateStore(db)

    store.upsert_unit(
        MigrationUnit(
            unit_id="01_credit_etl",
            source_path="01_credit_etl.sas",
            absolute_path=str(tmp_path / "01_credit_etl.sas"),
            status=UnitStatus.PARITY_VERIFIED,
        )
    )
    waiver = ParityWaiver(
        waiver_id="WVR-SR117-01",
        dataset_name="credit_features",
        column="zip_code",
        category="fix_forward",
        reason="Removed legacy SAS 5-char truncation on ZIP+4.",
        approver="mrm.chair@bank.internal",
        ticket_id="MRM-4402",
    )
    store.save_certificate(
        ParityCertificate(
            certificate_id="cert_det_01",
            unit_id="01_credit_etl",
            dataset_name="credit_features",
            passed=True,
            overall_score=1.0,
            legacy_row_count=1000,
            target_row_count=1000,
            matched_rows=1000,
            applied_waivers=[waiver],
            waived_cell_count=3,
            certificate_sha256="a" * 64,
        )
    )

    # Add a sealed Tier-C statistical parity cert
    lf = _write_rows(tmp_path / "p1.csv", ["Parameter", "Estimate"], [{"Parameter": "B0", "Estimate": 1.5}])
    tf = _write_rows(tmp_path / "p2.csv", ["Parameter", "Estimate"], [{"Parameter": "B0", "Estimate": 1.5001}])
    stat_cert = StatisticalParityEngine().compare_files(
        unit_id="01_credit_etl",
        dataset_name="pd_params",
        legacy_path=lf,
        target_path=tf,
        proc_family="PROC LOGISTIC",
        parameter_key_column="Parameter",
    )
    store.save_stat_certificate(stat_cert)
    assert len(store.list_stat_certificates()) == 1

    store.save_shadow_run(
        ShadowRunRecord(
            run_id="sh_01",
            legacy_name="gold.credit_features",
            business_date="2026-11-30",
            is_month_end=True,
            certificate_id="cert_det_01",
            passed=True,
            overall_score=1.0,
        )
    )
    store.upsert_root_source(
        RootSourceEntry(
            source_id="oracle:core_loans",
            engine=RootSourceEngine.ORACLE,
            legacy_ref="bronze.core_loans",
            acquisition_state=RootAcquisitionState.ALREADY_IN_DATABRICKS,
            databricks_bronze_table="prod.bronze_oracle.core_loans",
            consumer_unit_ids=["01_credit_etl"],
        )
    )
    store.upsert_table_entry(
        TableRegistryEntry(
            legacy_name="gold.credit_features",
            sas_hydrated_table="prod.sas_hydrated.credit_features",
            databricks_target_table="prod.gold_risk.credit_features",
            routing_view_name="prod.mig_routing.gold_credit_features",
            state=TableCutoverState.CUTOVER_ACTIVE,
        )
    )
    store.save_self_service_receipt(
        SelfServiceReceipt(
            receipt_id="rcpt_01",
            user_id="risk.analyst",
            source_name="h_drive_ad_hoc.sas",
            source_hash_sha256="b" * 64,
            legacy_tables_read=["gold.credit_features"],
            parity_passed=True,
        )
    )

    # Generate SR 11-7, SOX 404, and FDA 21 CFR Part 11 dossiers
    for fw in (ComplianceFramework.SR_11_7, ComplianceFramework.SOX_404, ComplianceFramework.FDA_21_CFR_11):
        out_dir = tmp_path / f"dossier_{fw.value.lower()}"
        dossier = generate_compliance_dossier(
            store,
            output_dir=out_dir,
            framework=fw,
            project_name="credit-risk-2026",
        )
        assert dossier.overall_readiness == "CONDITIONAL_WAIVERS"  # All controls PASS, 1 signed waiver present
        assert all(c.status == "PASS" for c in dossier.controls)
        assert dossier.statistical_parity_passed == 1
        assert dossier.signed_waivers == 1
        assert dossier.self_service_receipts == 1

        html_p = Path(dossier.artifacts["html"])
        json_p = Path(dossier.artifacts["json"])
        sums_p = Path(dossier.artifacts["sha256sums"])
        assert html_p.exists() and json_p.exists() and sums_p.exists()
        html_txt = html_p.read_text(encoding="utf-8")
        assert fw.value in html_txt
        assert "WVR-SR117-01" in html_txt
        assert "PROC LOGISTIC" in html_txt

        # Verify cryptographic SHA256SUMS integrity matches actual files on disk!
        for line in sums_p.read_text(encoding="utf-8").strip().splitlines():
            digest, fname = line.split()
            actual = hashlib.sha256((out_dir / fname).read_bytes()).hexdigest()
            assert actual == digest

    # Verify export_audit_bundle also includes statistical_parity_certificates
    bundle = json.loads(store.export_audit_bundle(tmp_path / "bundle.json").read_text(encoding="utf-8"))
    assert len(bundle["statistical_parity_certificates"]) == 1


def test_v08_cli_and_mcp_roundtrip(tmp_path: Path) -> None:
    db = tmp_path / "cli_v08.db"
    lf = _write_rows(tmp_path / "leg.csv", ["Parameter", "Estimate"], [{"Parameter": "X1", "Estimate": 2.0}])
    tf = _write_rows(tmp_path / "tgt.csv", ["Parameter", "Estimate"], [{"Parameter": "X1", "Estimate": 2.001}])
    cert_json = tmp_path / "stat_cert.json"

    runner = CliRunner(env={"COLUMNS": "240"})
    r1 = runner.invoke(
        app,
        [
            "verify-stat",
            str(lf),
            str(tf),
            "--proc-family",
            "PROC GLM",
            "--parameter-key-column",
            "Parameter",
            "--state-db",
            str(db),
            "--out-json",
            str(cert_json),
        ],
    )
    assert r1.exit_code == 0, r1.stdout
    assert cert_json.exists()
    assert "PROC GLM" in r1.stdout

    dos_dir = tmp_path / "cli_dossier"
    r2 = runner.invoke(
        app,
        [
            "dossier",
            "--state-db",
            str(db),
            "--framework",
            "FDA_21_CFR_11",
            "--out-dir",
            str(dos_dir),
            "--project",
            "pharma-biostats",
        ],
    )
    assert r2.exit_code == 0, r2.stdout
    assert (dos_dir / "compliance_dossier.html").exists()
    assert (dos_dir / "SHA256SUMS.txt").exists()

    # MCP tools roundtrip
    mcp = StrataShiftMCPServer()
    s_res = mcp.handle_tool_call(
        "stratashift_verify_statistical_parity",
        {
            "legacy_file": str(lf),
            "target_file": str(tf),
            "proc_family": "PROC GLM",
            "parameter_key_column": "Parameter",
            "state_db": str(db),
        },
    )
    assert s_res["passed"] is True
    assert len(s_res["certificate_sha256"]) == 64

    d_res = mcp.handle_tool_call(
        "stratashift_generate_compliance_dossier",
        {
            "state_db": str(db),
            "output_dir": str(tmp_path / "mcp_dossier"),
            "framework": "SR_11_7",
            "project_name": "mcp-audit",
        },
    )
    assert d_res["statistical_parity_passed"] == 2
    assert Path(d_res["artifacts"]["html"]).exists()
