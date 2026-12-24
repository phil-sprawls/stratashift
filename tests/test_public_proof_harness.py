"""Tests for the Public Proof Benchmark Suite (PhUSE/CDISC manifest & SAS HMEQ workflow)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
import yaml

from stratashift.agents.neon_orchestrator import NeonOrchestrator
from stratashift.config import MigrationConfig
from stratashift.plugins import DAGWavePlanner, SASSourcePlugin, registry
from stratashift.state import StateStore

PUBLIC_PROOF_DIR = Path(__file__).resolve().parent.parent / "benchmarks" / "public_proof"
HMEQ_WORKFLOW_DIR = PUBLIC_PROOF_DIR / "hmeq_sas_workflow"


def test_public_proof_manifest_has_phuse_and_hmeq_sources() -> None:
    manifest = yaml.safe_load((PUBLIC_PROOF_DIR / "manifest.yaml").read_text(encoding="utf-8"))
    assert "phuse_cdisc" in manifest["suites"]
    assert "sas_hmeq" in manifest["suites"]
    assert any(
        "phuse-org/phuse-scripts" in s["url"]
        for s in manifest["suites"]["phuse_cdisc"]["scripts"]
    )
    assert any(
        "sassoftware/sas-viya-dmml-pipelines" in d["url"]
        for d in manifest["suites"]["sas_hmeq"]["datasets"]
    )


def test_hmeq_public_sas_workflow_discovers_exact_4_wave_dag() -> None:
    units = SASSourcePlugin().discover(HMEQ_WORKFLOW_DIR)
    plan = DAGWavePlanner().build_plan(
        project_name="hmeq-test",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    assert plan.cycles_detected == []
    assert plan.waves == [
        ["macros__hmeq_formats"],
        ["01_hmeq_cleanse_impute"],
        ["02_hmeq_feature_engineering"],
        ["03_hmeq_portfolio_summary"],
    ]


@pytest.mark.asyncio
async def test_hmeq_oracle_and_neon_hydrogen_parity_proof_end_to_end(tmp_path: Path) -> None:
    """Exercise the HMEQ public schema (including SAS missing values) end-to-end."""
    if str(PUBLIC_PROOF_DIR) not in sys.path:
        sys.path.insert(0, str(PUBLIC_PROOF_DIR))
    from hmeq_reference_oracle import generate_hmeq_baselines
    from run_public_proof import _HMEQDryRunBackend

    inputs_dir = tmp_path / "inputs"
    baselines_dir = tmp_path / "baselines"
    output_dir = tmp_path / "output"
    inputs_dir.mkdir(parents=True)

    # Sample slice following exact official sassoftware/sas-viya-dmml-pipelines hmeq.csv schema
    sample_hmeq = inputs_dir / "hmeq.csv"
    sample_hmeq.write_text(
        "BAD,LOAN,MORTDUE,VALUE,REASON,JOB,YOJ,DEROG,DELINQ,CLAGE,NINQ,CLNO,DEBTINC\n"
        "1,1100,25860,39025,HomeImp,Other,10.5,0,0,94.36666667,1,9,\n"
        "1,1300,70053,68400,HomeImp,Other,7,0,2,121.8333333,0,14,\n"
        "0,15000,65000,140000,DebtCon,ProfExe,12,0,0,210.5,1,24,28.45\n"
        "1,22000,85000,95000,DebtCon,Sales,3,2,1,85.2,3,18,46.12\n"
        "0,8000,.,., , ,.,.,.,.,.,.,.\n",
        encoding="utf-8",
    )

    generate_hmeq_baselines(sample_hmeq, baselines_dir)

    cfg = MigrationConfig(
        project_name="hmeq-unit-proof",
        source_platform="sas",
        target_platform="databricks",
        source_dir=HMEQ_WORKFLOW_DIR,
        output_dir=output_dir,
        golden_inputs_dir=inputs_dir,
        golden_baselines_dir=baselines_dir,
        state_db_path=tmp_path / "state.db",
        dataset_keys={
            "hmeq_clean": ["loan_id"],
            "hmeq_features": ["loan_id"],
            "hmeq_portfolio_summary": ["job_category", "ltv_band"],
        },
    )
    cfg.models.dry_run = True
    cfg.databricks.execution_mode = "local_python"

    source_plugin = registry.get_source("sas")
    target_plugin = registry.get_target("databricks")
    state = StateStore(cfg.state_db_path)

    units = source_plugin.discover(cfg.source_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=cfg.project_name,
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )

    orchestrator = NeonOrchestrator(
        config=cfg,
        source_plugin=source_plugin,
        target_plugin=target_plugin,
        backend=_HMEQDryRunBackend(),
        state=state,
    )
    metrics = await orchestrator.run_migration(plan)

    assert metrics.total_units == 4
    assert metrics.units_verified == 4
    assert metrics.parity_pass_rate == 1.0
    certs = state.list_certificates()
    assert len(certs) == 4
    assert all(c.passed for c in certs)
