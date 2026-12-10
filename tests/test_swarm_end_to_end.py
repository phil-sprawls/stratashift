"""End-to-end tests for Gemini 4 Neon orchestrator + Hydrogen worker swarms."""

from __future__ import annotations

from pathlib import Path

import pytest

from stratashift.agents.gemini_runtime import DryRunDeterministicBackend
from stratashift.agents.neon_orchestrator import NeonOrchestrator
from stratashift.config import MigrationConfig
from stratashift.models import UnitStatus
from stratashift.plugins import DAGWavePlanner, registry
from stratashift.reporting import ReportGenerator
from stratashift.state import StateStore

EXAMPLE_DIR = Path(__file__).resolve().parent.parent / "examples" / "sas_to_databricks"


def _make_temp_config(tmp_path: Path) -> MigrationConfig:
    cfg = MigrationConfig.from_yaml(EXAMPLE_DIR / "migration.yaml")
    cfg.output_dir = tmp_path / "migrated_output"
    cfg.state_db_path = tmp_path / ".stratashift" / "state.db"
    cfg.models.dry_run = True
    return cfg


@pytest.mark.asyncio
async def test_full_sas_to_databricks_migration_reaches_100_percent_parity(tmp_path: Path) -> None:
    cfg = _make_temp_config(tmp_path)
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
        backend=DryRunDeterministicBackend(),
        state=state,
    )

    metrics = await orchestrator.run_migration(plan)

    assert metrics.total_units == 5
    assert metrics.units_verified == 5
    assert metrics.units_failed == 0
    assert metrics.parity_pass_rate == 1.0
    assert metrics.autonomy_rate == 1.0

    # Verify Databricks Asset Bundle and parity certificates were generated
    assert (cfg.output_dir / "databricks.yml").exists()
    assert (cfg.output_dir / "shared" / "sas_compat.py").exists()
    assert (cfg.output_dir / "audit_bundle.json").exists()

    certs = state.list_certificates()
    assert len(certs) == 5
    assert all(c.passed for c in certs)

    # Verify reports render cleanly
    reporter = ReportGenerator(state)
    md = reporter.generate_markdown(cfg.output_dir / "migration_report.md")
    html = reporter.generate_html(cfg.output_dir / "migration_report.html")
    assert "100.0%" in md.read_text(encoding="utf-8")
    assert "PARITY PROVEN" in html.read_text(encoding="utf-8")


@pytest.mark.asyncio
async def test_hydrogen_autonomous_repair_fixes_injected_sas_bugs(tmp_path: Path) -> None:
    """Inject realistic SAS NODUPKEY & MERGE bugs on pass 1 and prove Hydrogen repairs them."""
    cfg = _make_temp_config(tmp_path)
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

    backend = DryRunDeterministicBackend(
        inject_first_pass_bug_for={"01_ingest_customers", "03_risk_scoring"}
    )
    orchestrator = NeonOrchestrator(
        config=cfg,
        source_plugin=source_plugin,
        target_plugin=target_plugin,
        backend=backend,
        state=state,
    )

    metrics = await orchestrator.run_migration(plan)

    assert metrics.units_verified == 5
    assert metrics.units_failed == 0
    assert metrics.units_repaired_by_hydrogen == 2
    assert metrics.units_autonomous_first_pass == 3
    assert metrics.autonomy_rate == 1.0

    for uid in ("01_ingest_customers", "03_risk_scoring"):
        u = state.get_unit(uid)
        assert u is not None
        assert u.status == UnitStatus.PARITY_VERIFIED
        assert u.attempts == 2


@pytest.mark.asyncio
async def test_resume_skips_already_verified_units(tmp_path: Path) -> None:
    cfg = _make_temp_config(tmp_path)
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
        backend=DryRunDeterministicBackend(),
        state=state,
    )

    await orchestrator.run_migration(plan, resume=False)
    resumed_metrics = await orchestrator.run_migration(plan, resume=True)

    assert resumed_metrics.units_verified == 5
    assert resumed_metrics.hydrogen_calls == 0
    assert resumed_metrics.neon_calls == 0
