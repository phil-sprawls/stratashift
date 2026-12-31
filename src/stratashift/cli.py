"""StrataShift CLI — Autonomous Enterprise Data Platform Migration Engine."""

from __future__ import annotations

import asyncio
from pathlib import Path

import typer
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from stratashift import __version__
from stratashift.agent_init import (
    AgentTarget,
    generate_agent_onboarding,
    load_probe_profile,
)
from stratashift.agents.dry_run_backend import DryRunDeterministicBackend
from stratashift.agents.gemini_runtime import AgentBackend, create_backend
from stratashift.agents.neon_orchestrator import NeonOrchestrator
from stratashift.compat.precompiler import SASDeterministicPrecompiler
from stratashift.config import MigrationConfig, ParityConfig, load_local_env
from stratashift.governance import (
    ForensicPruner,
    LineageActionEngine,
    RootSourceCatalog,
    ShadowDualRunTracker,
    TableCutoverRegistry,
    build_orchestration_bridge,
    export_actions_ado_csv,
    export_actions_csv,
    export_actions_github_json,
    export_actions_jira_csv,
    export_actions_markdown,
    export_prune_csv,
    generate_action_board_html,
    generate_compliance_dossier,
    generate_prune_html,
    generate_uat_pack,
    load_ownership_overlay,
    load_runtime_telemetry,
    load_sources_overlay,
    parse_schedule,
    prescreen_estate,
    render_prescreen_markdown,
    sync_uc_routing_views,
)
from stratashift.models import (
    ComplianceFramework,
    MigrationDisposition,
    OrchestrationMode,
    ParityCertificate,
    RootAcquisitionState,
    TableCutoverState,
    UnitStatus,
)
from stratashift.notebook import SelfServiceSession, parse_user_table_mapping
from stratashift.parity.engine import ParityEngine, load_parity_waivers
from stratashift.parity.spark_parity import execute_spark_parity_uc, generate_spark_parity_sql
from stratashift.parity.statistical_parity import StatisticalParityConfig, StatisticalParityEngine
from stratashift.plugins import (
    DAGWavePlanner,
    MPrintDeobfuscator,
    extract_egp,
    generate_mprint_capture_wrapper,
    registry,
)
from stratashift.plugins.excel_bridge import generate_excel_bridge_assets
from stratashift.probe import (
    EnvironmentProber,
    build_adapted_config,
    generate_probe_html,
    run_interactive_probe_wizard,
)
from stratashift.reporting import ReportGenerator, generate_discovery_html
from stratashift.state import StateStore

app = typer.Typer(
    name="stratashift",
    help=(
        "StrataShift — Open-source, model-agnostic SAS-to-Databricks migration, "
        "hazard triage, and auditable 3-tier Data Parity Proof Engine."
    ),
    no_args_is_help=True,
)
console = Console()


@app.callback()
def main_callback(
    env_file: Path | None = typer.Option(
        None,
        "--env-file",
        exists=True,
        help="Opt-in .env file to load before running the command (never auto-loaded at import time).",
    ),
) -> None:
    """Global CLI options for StrataShift."""
    if env_file is not None:
        load_local_env(env_file)


def _load_config(config_path: Path | None, **overrides: object) -> MigrationConfig:
    if config_path is not None:
        cfg = MigrationConfig.from_yaml(config_path)
    else:
        cfg = MigrationConfig()

    for key, val in overrides.items():
        if val is not None:
            setattr(cfg, key, val)
    return cfg


@app.command()
def version() -> None:
    """Display StrataShift version and registered platform plugins."""
    console.print(f"[bold cyan]StrataShift[/bold cyan] v{__version__}")
    console.print(f"  Source plugins : {', '.join(registry.list_sources())}")
    console.print(f"  Target plugins : {', '.join(registry.list_targets())}")


@app.command()
def discover(
    source_dir: Path = typer.Argument(..., help="Directory containing legacy workflow files."),
    source_platform: str = typer.Option("sas", "--source", "-s", help="Source platform plugin."),
    target_platform: str = typer.Option("databricks", "--target", "-t", help="Target platform plugin."),
    project_name: str = typer.Option("enterprise-migration", "--project", "-p"),
    out_json: Path | None = typer.Option(None, "--out", "-o", help="Optional path to save WavePlan JSON."),
    html_out: Path | None = typer.Option(None, "--html-out", help="Optional path to write standalone HTML Estate Assessment Report."),
) -> None:
    """Discover legacy workflows, semantic hazards, lineage edges, and parallel migration waves."""
    source_plugin = registry.get_source(source_platform)
    units = source_plugin.discover(source_dir)
    planner = DAGWavePlanner()
    plan = planner.build_plan(
        project_name=project_name,
        source_platform=source_platform,
        target_platform=target_platform,
        units=units,
    )

    console.print(
        Panel.fit(
            f"[bold cyan]{plan.project_name}[/bold cyan] ({plan.source_platform} -> {plan.target_platform})\n"
            f"Units discovered: [bold]{len(plan.units)}[/bold]  |  "
            f"Lineage edges: [bold]{len(plan.edges)}[/bold]  |  "
            f"Parallel waves: [bold]{len(plan.waves)}[/bold]  |  "
            f"Hazards: [bold yellow]{plan.total_hazards}[/bold yellow]  |  "
            f"Autonomy readiness: [bold green]{plan.estimated_autonomy_readiness * 100:.0f}%[/bold green]",
            title="StrataShift Discovery & Wave Plan",
        )
    )

    table = Table(show_header=True, header_style="bold magenta")
    table.add_column("Wave", justify="center")
    table.add_column("Unit ID")
    table.add_column("Disposition")
    table.add_column("External I/O", justify="center")
    table.add_column("Outputs")
    table.add_column("Complexity", justify="right")
    table.add_column("Hazards")

    disp_colors = {
        MigrationDisposition.TIER_A_AUTONOMOUS: "green",
        MigrationDisposition.TIER_B_REENGINEER: "yellow",
        MigrationDisposition.TIER_C_REPLACE: "red",
        MigrationDisposition.RETIRE_CANDIDATE: "dim",
    }
    for u in plan.units:
        dcol = disp_colors.get(u.disposition, "white")
        table.add_row(
            str(u.wave_index),
            u.unit_id,
            f"[{dcol}]{u.disposition.value}[/{dcol}]",
            str(len(u.external_files)) if u.external_files else "—",
            ", ".join(u.outputs_written) or "—",
            f"{u.complexity_score:.1f}",
            ", ".join(h.code for h in u.hazards) or "None",
        )
    console.print(table)

    if out_json:
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(plan.model_dump_json(indent=2), encoding="utf-8")
        console.print(f"\n[green]Saved wave plan to[/green] {out_json}")

    if html_out:
        report_path = generate_discovery_html(plan, html_out)
        console.print(f"[green]Saved HTML Estate Discovery Report to[/green] {report_path}")


@app.command()
def migrate(
    config: Path = typer.Option(..., "--config", "-c", exists=True, help="Path to migration YAML config."),
    dry_run: bool = typer.Option(False, "--dry-run", help="Run locally using deterministic mock LLM backend (no API key needed)."),
    no_llm: bool = typer.Option(
        False,
        "--no-llm",
        help="Hard Zero-LLM kill-switch: blocks all outbound LLM calls (runs deterministic pre-compiler + offline mode only).",
    ),
    simulate_repair: bool = typer.Option(
        False,
        "--simulate-repair",
        help="With --dry-run, inject a realistic SAS MERGE/NODUPKEY bug on attempt 1 to showcase autonomous Hydrogen repair.",
    ),
    resume: bool = typer.Option(False, "--resume", help="Resume from SQLite checkpoint, skipping parity-verified units."),
    strict_upstream: bool = typer.Option(
        False,
        "--strict-upstream",
        help="Block downstream units if any migrated upstream table lacks a fresh passing ParityCertificate.",
    ),
    max_workers: int | None = typer.Option(None, "--max-workers", "-w", help="Override max concurrent worker subagents."),
) -> None:
    """Run end-to-end wave migration with deterministic 3-tier parity certification."""
    cfg = _load_config(config)
    if no_llm:
        cfg.models.allow_external_llm = False
        cfg.models.dry_run = True
    if dry_run:
        cfg.models.dry_run = True
    if max_workers is not None:
        cfg.swarm.max_parallel_workers = max_workers

    source_plugin = registry.get_source(cfg.source_platform)
    target_plugin = registry.get_target(cfg.target_platform)
    state = StateStore(cfg.state_db_path)

    units = source_plugin.discover(cfg.source_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=cfg.project_name,
        source_platform=cfg.source_platform,
        target_platform=cfg.target_platform,
        units=units,
    )

    backend: AgentBackend
    if cfg.models.dry_run and simulate_repair:
        backend = DryRunDeterministicBackend(
            inject_first_pass_bug_for={"01_ingest_customers", "03_risk_scoring"}
        )
    else:
        backend = create_backend(cfg.models)

    console.print(
        Panel.fit(
            f"Primary Agent : [bold magenta]{cfg.models.primary_model}[/bold magenta] (thinking={cfg.models.primary_thinking_level}, escalation={cfg.models.escalation_thinking_level})\n"
            f"Worker Swarm  : [bold cyan]{cfg.models.worker_model}[/bold cyan] x{cfg.swarm.max_parallel_workers} (thinking={cfg.models.worker_thinking_level})\n"
            f"Mode          : [bold]{'DRY-RUN (offline deterministic)' if cfg.models.dry_run else 'LIVE GEMINI 4 INTERACTIONS API'}[/bold]\n"
            f"Output Dir    : {cfg.output_dir}",
            title=f"StrataShift Autonomous Migration — {cfg.project_name}",
        )
    )

    orchestrator = NeonOrchestrator(
        config=cfg,
        source_plugin=source_plugin,
        target_plugin=target_plugin,
        backend=backend,
        state=state,
        on_progress=lambda msg: console.print(msg),
    )

    metrics = asyncio.run(
        orchestrator.run_migration(plan, resume=resume, strict_upstream=strict_upstream)
    )

    reporter = ReportGenerator(state)
    md_path = reporter.generate_markdown(cfg.output_dir / "migration_report.md")
    html_path = reporter.generate_html(cfg.output_dir / "migration_report.html")

    console.print(
        Panel.fit(
            f"Parity Pass Rate : [bold green]{metrics.parity_pass_rate * 100:.1f}%[/bold green] ({metrics.units_verified}/{metrics.total_units} units)\n"
            f"Autonomy Rate    : [bold cyan]{metrics.autonomy_rate * 100:.1f}%[/bold cyan] "
            f"(1st-pass={metrics.units_autonomous_first_pass}, Hydrogen-repaired={metrics.units_repaired_by_hydrogen}, Neon-escalated={metrics.units_resolved_by_neon})\n"
            f"Elapsed Time     : [bold]{metrics.total_duration_seconds:.2f}s[/bold] ({metrics.mean_seconds_per_unit:.2f}s/unit)\n"
            f"AI Spend (est.)  : [bold]${metrics.estimated_cost_usd:.4f}[/bold]\n"
            f"Scorecards       : {md_path}\n"
            f"                   {html_path}",
            title="Migration Complete",
        )
    )

    if metrics.units_failed > 0:
        raise typer.Exit(code=1)


@app.command()
def verify(
    legacy_file: Path = typer.Argument(..., exists=True, help="Golden legacy dataset (CSV/TSV/Parquet/SAS7BDAT/XPT)."),
    target_file: Path = typer.Argument(..., exists=True, help="Migrated target dataset."),
    keys: str | None = typer.Option(None, "--keys", "-k", help="Comma-separated primary/composite key columns (omit for fast whole-row multiset comparison)."),
    waivers: Path | None = typer.Option(None, "--waivers", help="Optional signed parity_waivers.yaml file."),
    engine: str = typer.Option("auto", "--engine", "-e", help="Parity engine: auto (DuckDB when available), duckdb, or python."),
    comparison_mode: str = typer.Option("fixed_decimals", "--comparison-mode", help="'fixed_decimals' (default) or 'tolerance'."),
    decimals: int | None = typer.Option(6, "--decimals", help="Fixed decimal places when comparison_mode='fixed_decimals' (e.g. 2 for currency, 6 for rates)."),
    sas_date_cols: str | None = typer.Option(None, "--sas-date-cols", help="Comma-separated columns to normalize as SAS day numbers."),
    out_cert: Path | None = typer.Option(None, "--out", "-o", help="Write ParityCertificate JSON to path."),
) -> None:
    """Run standalone multi-tier data parity verification between any two datasets."""
    key_list = [k.strip() for k in keys.split(",") if k.strip()] if keys else None
    date_list = [c.strip() for c in sas_date_cols.split(",") if c.strip()] if sas_date_cols else []
    parity_cfg = ParityConfig(
        engine=engine,  # type: ignore[arg-type]
        comparison_mode=comparison_mode,  # type: ignore[arg-type]
        fixed_decimal_places=decimals,
        sas_date_columns=date_list,
    )
    cert = ParityEngine(parity_cfg).compare_files(
        unit_id="standalone",
        dataset_name=legacy_file.stem,
        legacy_path=legacy_file,
        target_path=target_file,
        key_columns=key_list,
        waivers=load_parity_waivers(waivers),
    )

    verdict = "[bold green]PARITY PROVEN[/bold green]" if cert.passed else "[bold red]PARITY FAILED[/bold red]"
    console.print(
        Panel.fit(
            f"Verdict     : {verdict}\n"
            f"Score       : {cert.overall_score * 100:.2f}%\n"
            f"Rows        : legacy={cert.legacy_row_count}, target={cert.target_row_count}, matched={cert.matched_rows}\n"
            f"Cell Diffs  : {cert.mismatched_cell_count}/{cert.total_cells_compared} (waived={cert.waived_cell_count})\n"
            f"Legacy SHA  : {cert.legacy_checksum_sha256[:16]}\n"
            f"Target SHA  : {cert.target_checksum_sha256[:16]}\n"
            f"Cert SHA    : {cert.certificate_sha256[:16]}\n"
            f"Summary     : {cert.diagnostic_summary}",
            title=f"Parity Certificate — {cert.dataset_name}",
        )
    )

    if out_cert:
        out_cert.parent.mkdir(parents=True, exist_ok=True)
        out_cert.write_text(cert.model_dump_json(indent=2), encoding="utf-8")

    if not cert.passed:
        raise typer.Exit(code=1)


@app.command("excel-bridge")
def excel_bridge(
    source_dir: Path = typer.Argument(..., exists=True, help="Legacy SAS directory to scan for Excel/UNC I/O."),
    out_dir: Path = typer.Option(Path("./excel_bridge_out"), "--out-dir", "-o"),
    catalog: str = typer.Option("enterprise_migration", "--catalog"),
) -> None:
    """Inventory network-drive Excel I/O and generate UC Volume sync manifest & hardened bridge helpers."""
    units = registry.get_source("sas").discover(source_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=source_dir.name,
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    res = generate_excel_bridge_assets(plan=plan, catalog=catalog, output_dir=out_dir)
    console.print(
        Panel.fit(
            f"External File Refs : [bold]{res['total_external_refs']}[/bold] "
            f"(inbound={res['inbound_count']}, outbound={res['outbound_count']})\n"
            f"Inventory JSON     : {res['inventory_path']}\n"
            f"UC Sync Manifest   : {res['manifest_path']}\n"
            f"Bridge Helper Code : {res['bridge_module_path']}",
            title="StrataShift Excel & Network-Drive Bridge Generated",
        )
    )


@app.command("spark-parity-sql")
def spark_parity_sql(
    legacy_table: str = typer.Argument(..., help="Legacy baseline UC table (catalog.schema.table)."),
    target_table: str = typer.Argument(..., help="Target migrated UC table (catalog.schema.table)."),
    keys: str = typer.Option(..., "--keys", "-k", help="Comma-separated primary/composite key columns."),
    columns: str = typer.Option(..., "--columns", "-c", help="Comma-separated columns to compare."),
    numeric: str | None = typer.Option(None, "--numeric", "-n", help="Comma-separated numeric columns."),
    out_sql: Path | None = typer.Option(None, "--out", "-o", help="Write SQL bundle to file."),
) -> None:
    """Generate zero-egress Databricks Spark SQL 3-tier parity proof queries."""
    bundle = generate_spark_parity_sql(
        legacy_table=legacy_table,
        target_table=target_table,
        key_columns=[k.strip() for k in keys.split(",") if k.strip()],
        compare_columns=[c.strip() for c in columns.split(",") if c.strip()],
        numeric_columns=[n.strip() for n in numeric.split(",") if n.strip()] if numeric else None,
    )
    combined = "\n\n".join(
        [
            bundle.tier1_schema_sql,
            bundle.tier2_volume_sql,
            bundle.tier3_row_diff_sql,
            bundle.tier3_checksum_sql,
        ]
    )
    if out_sql:
        out_sql.parent.mkdir(parents=True, exist_ok=True)
        out_sql.write_text(combined + "\n", encoding="utf-8")
        console.print(f"[green]Wrote Spark SQL parity bundle to[/green] {out_sql}")
    else:
        console.print(combined)


@app.command("verify-uc")
def verify_uc(
    legacy_table: str = typer.Argument(..., help="Legacy baseline Unity Catalog table (catalog.schema.table)."),
    target_table: str = typer.Argument(..., help="Target migrated Unity Catalog table (catalog.schema.table)."),
    keys: str = typer.Option(..., "--keys", "-k", help="Comma-separated primary/composite key columns."),
    columns: str = typer.Option(..., "--columns", "-c", help="Comma-separated columns to compare."),
    numeric: str | None = typer.Option(None, "--numeric", "-n", help="Comma-separated numeric columns."),
    host: str | None = typer.Option(None, "--host", help="Databricks workspace URL (or DATABRICKS_HOST)."),
    token: str | None = typer.Option(None, "--token", help="Databricks PAT/OAuth token (or DATABRICKS_TOKEN)."),
    warehouse_id: str | None = typer.Option(None, "--warehouse-id", help="SQL Warehouse ID (or DATABRICKS_WAREHOUSE_ID)."),
    out_cert: Path | None = typer.Option(None, "--out", "-o", help="Write sealed ParityCertificate JSON to path."),
) -> None:
    """Execute zero-egress 3-tier Spark SQL parity on Databricks Unity Catalog & seal a ParityCertificate."""
    cert = execute_spark_parity_uc(
        legacy_table=legacy_table,
        target_table=target_table,
        key_columns=[k.strip() for k in keys.split(",") if k.strip()],
        compare_columns=[c.strip() for c in columns.split(",") if c.strip()],
        numeric_columns=[n.strip() for n in numeric.split(",") if n.strip()] if numeric else None,
        host=host,
        token=token,
        warehouse_id=warehouse_id,
    )
    verdict = "[bold green]UC PARITY PROVEN[/bold green]" if cert.passed else "[bold red]UC PARITY FAILED[/bold red]"
    console.print(
        Panel.fit(
            f"Verdict     : {verdict}\n"
            f"Score       : {cert.overall_score * 100:.2f}%\n"
            f"Rows        : legacy={cert.legacy_row_count}, target={cert.target_row_count}\n"
            f"Legacy SHA  : {cert.legacy_checksum_sha256[:16]}\n"
            f"Target SHA  : {cert.target_checksum_sha256[:16]}\n"
            f"Cert SHA    : {cert.certificate_sha256[:16]}\n"
            f"Summary     : {cert.diagnostic_summary}",
            title=f"Zero-Egress Unity Catalog Parity — {cert.dataset_name}",
        )
    )
    if out_cert:
        out_cert.parent.mkdir(parents=True, exist_ok=True)
        out_cert.write_text(cert.model_dump_json(indent=2), encoding="utf-8")
    if not cert.passed:
        raise typer.Exit(code=1)


@app.command("mcp-serve")
def mcp_serve() -> None:
    """Start StrataShift stdio MCP Server for coding-agent integration (Claude Code, Antigravity, Cursor)."""
    from stratashift.mcp_server import StrataShiftMCPServer

    StrataShiftMCPServer().serve_stdio()


@app.command()
def status(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", help="Path to SQLite state database."),
) -> None:
    """Inspect current status of a running or completed migration from SQLite state."""
    if not state_db.exists():
        console.print(f"[red]State DB not found:[/red] {state_db}")
        raise typer.Exit(code=1)

    store = StateStore(state_db)
    units = store.list_units()
    table = Table(title="StrataShift Migration Status", header_style="bold cyan")
    table.add_column("Wave", justify="center")
    table.add_column("Unit ID")
    table.add_column("Status")
    table.add_column("Attempts", justify="center")
    table.add_column("Neon Esc.", justify="center")
    table.add_column("Last Error")

    for u in units:
        color = "green" if u.status == UnitStatus.PARITY_VERIFIED else ("red" if u.status == UnitStatus.FAILED else "yellow")
        table.add_row(
            str(u.wave_index),
            u.unit_id,
            f"[{color}]{u.status.value}[/{color}]",
            str(u.attempts),
            str(u.neon_escalations),
            (u.last_error or "—")[:80],
        )
    console.print(table)


@app.command()
def report(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    out_dir: Path = typer.Option(Path("./reports"), "--out-dir", "-o"),
) -> None:
    """Regenerate Markdown and HTML Parity Scorecards from a state database."""
    store = StateStore(state_db)
    gen = ReportGenerator(store)
    md = gen.generate_markdown(out_dir / "migration_report.md")
    html_file = gen.generate_html(out_dir / "migration_report.html")
    console.print(f"[green]Generated reports:[/green]\n  - {md}\n  - {html_file}")


# ---------------------------------------------------------------------------
# v0.3.0 Mixed-Estate Control Plane Commands (`registry` & `actions`)
# ---------------------------------------------------------------------------

registry_app = typer.Typer(
    name="registry",
    help="Manage the Mixed-Estate Table Cutover Registry, Pre-Usage Parity Gates & Zero-Rewrite UC Views.",
    no_args_is_help=True,
)
app.add_typer(registry_app, name="registry")


@registry_app.command("init")
def registry_init(
    source_dir: Path = typer.Argument(..., exists=True, help="Legacy SAS source directory."),
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db"),
    catalog: str = typer.Option("enterprise_migration", "--catalog"),
    ownership: Path | None = typer.Option(None, "--ownership", help="Optional ownership.yaml overlay."),
    out_yaml: Path | None = typer.Option(None, "--out-yaml", "-o", help="Export table_registry.yaml."),
) -> None:
    """Seed the mixed-estate table cutover registry from discovered SAS lineage."""
    units = registry.get_source("sas").discover(source_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=source_dir.name,
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    store = StateStore(state_db)
    overlay = load_ownership_overlay(ownership)
    action_eng = LineageActionEngine(ownership=overlay)
    cohort_by_unit = {
        u.unit_id: (action_eng.resolve_cohort(u).name, action_eng.resolve_cohort(u).business_owner)
        for u in plan.units
    }
    reg = TableCutoverRegistry(store, catalog=catalog)
    entries = reg.seed_from_wave_plan(plan, cohort_by_unit=cohort_by_unit)
    console.print(f"[green]Registered {len(entries)} table(s)[/green] in {state_db}")
    if out_yaml:
        reg.export_yaml(out_yaml)
        console.print(f"[green]Exported YAML registry to[/green] {out_yaml}")


@registry_app.command("status")
def registry_status(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
) -> None:
    """Display cutover states and active Unity Catalog routing targets for all tracked tables."""
    store = StateStore(state_db)
    reg = TableCutoverRegistry(store)
    entries = store.list_table_entries()
    table = Table(title="Mixed-Estate Table Cutover Registry", header_style="bold cyan")
    table.add_column("Legacy SAS Table")
    table.add_column("State")
    table.add_column("Active Route")
    table.add_column("Routing View")
    table.add_column("Cert Age (h)", justify="right")
    table.add_column("Cohort")

    state_colors = {
        TableCutoverState.SAS_HYDRATED: "white",
        TableCutoverState.MIGRATED_SHADOW: "yellow",
        TableCutoverState.PARITY_CERTIFIED: "cyan",
        TableCutoverState.CUTOVER_ACTIVE: "green",
    }
    for e in entries:
        active_tbl, decision, age = reg.resolve_active_source(e)
        col = state_colors.get(e.state, "white")
        table.add_row(
            e.legacy_name,
            f"[{col}]{e.state.value}[/{col}]",
            f"{decision} -> {active_tbl}",
            e.routing_view_name,
            f"{age:.1f}" if age is not None else "—",
            e.cohort,
        )
    console.print(table)


@registry_app.command("promote")
def registry_promote(
    legacy_name: str = typer.Argument(..., help="Legacy table name to promote/demote."),
    target_state: TableCutoverState = typer.Option(..., "--state", "-s"),
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    force: bool = typer.Option(False, "--force", help="Bypass parity-certificate guard."),
    notes: str = typer.Option("", "--notes", help="Optional governance note."),
) -> None:
    """Promote or demote a table's cutover lifecycle state."""
    reg = TableCutoverRegistry(StateStore(state_db))
    updated = reg.promote_table(legacy_name, target_state, force=force, notes=notes)
    console.print(
        f"[green]Updated[/green] `{updated.legacy_name}` -> [bold]{updated.state.value}[/bold] "
        f"(routing view `{updated.routing_view_name}`)"
    )


@registry_app.command("gate")
def registry_gate(
    source_dir: Path = typer.Argument(..., exists=True),
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    strict: bool = typer.Option(False, "--strict", help="Exit non-zero if any unit has unproven/stale upstream tables."),
) -> None:
    """Evaluate Pre-Usage Upstream Parity Gates across all discovered units."""
    units = registry.get_source("sas").discover(source_dir)
    reg = TableCutoverRegistry(StateStore(state_db))
    any_blocked = False
    for u in units:
        rep = reg.check_upstream_parity_gate(u, strict=strict)
        badge = "[green]PASS[/green]" if rep.passed else "[red]BLOCKED[/red]"
        console.print(f"{badge} `{u.unit_id}` — {len(rep.resolutions)} upstream input(s)")
        for r in rep.resolutions:
            console.print(f"    - {r.legacy_name}: {r.decision} ({r.reason})")
        if not rep.passed:
            any_blocked = True
    if any_blocked:
        raise typer.Exit(code=1)


@registry_app.command("routing-views")
def registry_routing_views(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    out_sql: Path | None = typer.Option(None, "--out", "-o", help="Write CREATE OR REPLACE VIEW SQL script."),
    execute: bool = typer.Option(False, "--execute", help="Execute routing views live on Databricks via Statement Execution API."),
) -> None:
    """Generate (and optionally apply live) zero-rewrite Unity Catalog routing views."""
    reg = TableCutoverRegistry(StateStore(state_db))
    stmts = reg.generate_uc_routing_views_sql()
    combined = "\n\n".join(stmts) + ("\n" if stmts else "")
    if out_sql:
        out_sql.parent.mkdir(parents=True, exist_ok=True)
        out_sql.write_text(combined, encoding="utf-8")
        console.print(f"[green]Wrote {max(0, len(stmts) - 1)} routing view(s) to[/green] {out_sql}")
    elif not execute:
        console.print(combined or "-- No tables registered.")

    if execute:
        res = sync_uc_routing_views(reg)
        console.print(
            f"[bold green]Synced {res['views_synced']} Unity Catalog routing view(s)[/bold green] "
            f"on warehouse `{res['warehouse_id']}`."
        )


@registry_app.command("grants")
def registry_grants(
    ownership: Path = typer.Option(..., "--ownership", exists=True, help="ownership.yaml mapping cohorts to Entra ID / Azure AD groups."),
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    out_sql: Path = typer.Option(Path("./uc_grants.sql"), "--out", "-o", help="Destination SQL file for Governance PR review."),
    volumes: list[str] | None = typer.Option(
        None,
        "--volume",
        "-v",
        help="Optional promoted Unity Catalog Volume path (e.g. /Volumes/cat/sch/vol) to grant READ/WRITE VOLUME. Repeatable.",
    ),
) -> None:
    """Emit reviewable, idempotent Unity Catalog GRANT DDL for Azure AD / Entra ID groups (never auto-executed)."""
    store = StateStore(state_db)
    reg = TableCutoverRegistry(store)
    overlay = load_ownership_overlay(ownership)
    stmts = reg.generate_uc_grants_sql(overlay, volumes=volumes)
    out_sql.parent.mkdir(parents=True, exist_ok=True)
    out_sql.write_text("\n".join(stmts) + "\n", encoding="utf-8")
    grant_cnt = sum(1 for s in stmts if s.startswith("GRANT "))
    console.print(
        f"[green]Generated {grant_cnt} reviewable Unity Catalog Entra ID GRANT statement(s)[/green] -> [bold]{out_sql}[/bold]"
    )


@app.command("actions")
def actions_cmd(
    source_dir: Path = typer.Argument(..., exists=True, help="Legacy SAS directory to evaluate."),
    ownership: Path | None = typer.Option(None, "--ownership", help="Path to ownership.yaml cohort/owner overlay."),
    sources_yaml: Path | None = typer.Option(None, "--sources-yaml", help="Optional Wave -1 sources.yaml root catalog."),
    state_db: Path | None = typer.Option(None, "--state-db", help="Optional SQLite state DB for live parity/registry context."),
    out_dir: Path = typer.Option(Path("./actions_out"), "--out-dir", "-o"),
    export_format: str = typer.Option("all", "--format", "-f", help="all, csv, jira, ado, github, or markdown."),
    project_name: str = typer.Option("enterprise-migration", "--project", "-p"),
) -> None:
    """Generate deterministic Lineage-Driven Action Items, ticket exports & interactive HTML Blocker Board."""
    units = registry.get_source("sas").discover(source_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=project_name,
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    overlay = load_ownership_overlay(ownership)
    store = StateStore(state_db) if (state_db and state_db.exists()) else None
    tbl_reg = TableCutoverRegistry(store) if store else None

    root_entries = None
    if sources_yaml is not None or store is not None:
        cat_store = store or StateStore(out_dir / ".tmp_sources.db")
        cohort_resolver = LineageActionEngine(ownership=overlay)
        unit_cohorts = {
            u.unit_id: (
                cohort_resolver.resolve_cohort(u).name,
                cohort_resolver.resolve_cohort(u).infra_owner or overlay.default_infra_owner,
            )
            for u in plan.units
        }
        root_cat = RootSourceCatalog(cat_store)
        if sources_yaml is not None:
            root_entries = root_cat.seed_from_wave_plan(
                plan,
                overlay=load_sources_overlay(sources_yaml),
                unit_cohorts=unit_cohorts,
            )
        elif store is not None:
            root_entries = store.list_root_sources() or root_cat.seed_from_wave_plan(
                plan, unit_cohorts=unit_cohorts
            )

    engine = LineageActionEngine(
        ownership=overlay,
        state=store,
        table_registry=tbl_reg,
        root_sources=root_entries,
    )
    items = engine.generate_actions(plan)

    out_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    fmt = export_format.strip().lower()
    if fmt in ("all", "csv"):
        written.append(export_actions_csv(items, out_dir / "actions.csv"))
    if fmt in ("all", "jira"):
        written.append(export_actions_jira_csv(items, out_dir / "actions_jira.csv"))
    if fmt in ("all", "ado"):
        written.append(export_actions_ado_csv(items, out_dir / "actions_ado.csv"))
    if fmt in ("all", "github"):
        written.append(export_actions_github_json(items, out_dir / "actions_github.json"))
    if fmt in ("all", "markdown"):
        written.append(export_actions_markdown(items, out_dir / "actions.md"))

    reg_entries = store.list_table_entries() if store else None
    board_path = generate_action_board_html(
        plan,
        items,
        out_dir / "lineage_blocker_board.html",
        registry_entries=reg_entries,
        root_sources=root_entries,
        state=store,
        ownership=overlay,
    )
    written.append(board_path)

    console.print(
        Panel.fit(
            f"Units Scanned  : [bold]{len(plan.units)}[/bold]  |  Actions Emitted: [bold cyan]{len(items)}[/bold cyan]\n"
            f"Blocker Board  : {board_path}\n"
            f"Exports        : {', '.join(p.name for p in written)}",
            title=f"StrataShift Lineage-Driven Action Engine — {project_name}",
        )
    )


# ---------------------------------------------------------------------------
# v0.4.0 Wave -1 Root Source Catalog (`stratashift sources ...`)
# ---------------------------------------------------------------------------

sources_app = typer.Typer(
    help="Wave -1 External Root Source Catalog, acquisition mapping & Pre-Wave-0 parity gate.",
    no_args_is_help=True,
)
app.add_typer(sources_app, name="sources")


@sources_app.command("init")
def sources_init(
    source_dir: Path = typer.Argument(..., exists=True, help="Legacy SAS directory to scan for external root sources."),
    sources_yaml: Path | None = typer.Option(None, "--sources-yaml", help="Optional declarative sources.yaml overlay."),
    ownership: Path | None = typer.Option(None, "--ownership", help="Optional ownership.yaml overlay."),
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db"),
    catalog: str = typer.Option("enterprise_migration", "--catalog"),
    out_yaml: Path | None = typer.Option(None, "--out-yaml", help="Export discovered starter sources.yaml."),
) -> None:
    """Discover all Wave -1 external root sources and seed the Root Source Catalog."""
    units = registry.get_source("sas").discover(source_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=source_dir.name,
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    overlay_own = load_ownership_overlay(ownership)
    resolver = LineageActionEngine(ownership=overlay_own)
    unit_cohorts = {
        u.unit_id: (
            resolver.resolve_cohort(u).name,
            resolver.resolve_cohort(u).infra_owner or overlay_own.default_infra_owner,
        )
        for u in plan.units
    }
    store = StateStore(state_db)
    root_cat = RootSourceCatalog(store, catalog=catalog)
    entries = root_cat.seed_from_wave_plan(
        plan,
        overlay=load_sources_overlay(sources_yaml),
        unit_cohorts=unit_cohorts,
    )
    console.print(
        f"[green]Seeded {len(entries)} Wave -1 root source(s)[/green] into [bold]{state_db}[/bold]."
    )
    if out_yaml:
        root_cat.export_yaml(out_yaml)
        console.print(f"[green]Exported starter sources.yaml ->[/green] {out_yaml}")


@sources_app.command("status")
def sources_status(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
) -> None:
    """Display Wave -1 external root source acquisition states and Pre-Wave-0 parity verdicts."""
    store = StateStore(state_db)
    entries = store.list_root_sources()
    table = Table(title="Wave -1 External Root Source Catalog", header_style="bold cyan")
    table.add_column("Source ID")
    table.add_column("Engine")
    table.add_column("Acquisition State")
    table.add_column("Databricks Bronze / Bridge")
    table.add_column("Root Parity")
    table.add_column("Consumers", justify="right")

    state_colors = {
        RootAcquisitionState.ALREADY_IN_DATABRICKS: "green",
        RootAcquisitionState.BRIDGE_VIA_SAS_HYDRATED: "yellow",
        RootAcquisitionState.NEEDS_ACQUISITION: "red",
        RootAcquisitionState.UNMAPPED: "magenta",
    }
    for e in entries:
        col = state_colors.get(e.acquisition_state, "white")
        parity_str = (
            "[green]PASS[/green]"
            if e.root_parity_passed is True
            else ("[red]FAIL[/red]" if e.root_parity_passed is False else "—")
        )
        table.add_row(
            e.source_id,
            e.engine.value,
            f"[{col}]{e.acquisition_state.value}[/{col}]",
            e.databricks_bronze_table or e.sas_hydrated_table or "—",
            parity_str,
            str(len(e.consumer_unit_ids)),
        )
    console.print(table)


@sources_app.command("verify")
def sources_verify(
    source_id: str = typer.Argument(..., help="Root source ID from `stratashift sources status`."),
    sas_file: Path | None = typer.Option(None, "--sas-file", help="Local SAS extract file for DuckDB root parity."),
    bronze_file: Path | None = typer.Option(None, "--bronze-file", help="Local Databricks Bronze extract file."),
    uc: bool = typer.Option(False, "--uc", help="Execute zero-egress Unity Catalog root parity inside Databricks."),
    key_cols: str = typer.Option("", "--key-cols", "-k", help="Comma-separated primary key columns."),
    compare_cols: str = typer.Option("", "--compare-cols", help="Comma-separated compare columns (required for --uc)."),
    numeric_cols: str = typer.Option("", "--numeric-cols", help="Comma-separated numeric columns (for --uc)."),
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
) -> None:
    """Run Pre-Wave-0 Root Parity Gate between legacy SAS source and Databricks Bronze."""
    store = StateStore(state_db)
    cat = RootSourceCatalog(store)
    keys = [c.strip() for c in key_cols.split(",") if c.strip()]

    if uc:
        comp = [c.strip() for c in compare_cols.split(",") if c.strip()]
        nums = [c.strip() for c in numeric_cols.split(",") if c.strip()]
        if not keys or not comp:
            console.print("[red]--uc requires --key-cols and --compare-cols.[/red]")
            raise typer.Exit(code=2)
        entry, cert = cat.verify_root_source_uc(
            source_id=source_id,
            key_columns=keys,
            compare_columns=comp,
            numeric_columns=nums or None,
        )
    else:
        if sas_file is None or bronze_file is None:
            console.print("[red]Provide --sas-file and --bronze-file (or pass --uc).[/red]")
            raise typer.Exit(code=2)
        entry, cert = cat.verify_root_source_local(
            source_id=source_id,
            sas_extract_path=sas_file,
            databricks_bronze_path=bronze_file,
            key_columns=keys or None,
        )

    badge = "[bold green]PASS[/bold green]" if cert.passed else "[bold red]FAIL[/bold red]"
    console.print(
        f"Wave -1 Root Parity `{entry.source_id}`: {badge} "
        f"(score={cert.overall_score * 100:.2f}%, cert={cert.certificate_id})"
    )
    if not cert.passed:
        raise typer.Exit(code=1)


@sources_app.command("gate")
def sources_gate(
    source_dir: Path = typer.Argument(..., exists=True),
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    strict: bool = typer.Option(False, "--strict", help="Exit non-zero if any unit has unmapped/unacquired/drifting root sources."),
) -> None:
    """Evaluate Wave -1 Root Source readiness gates across all discovered units."""
    units = registry.get_source("sas").discover(source_dir)
    cat = RootSourceCatalog(StateStore(state_db))
    any_blocked = False
    for u in units:
        rep = cat.check_wave_minus_1_gate(u, strict=strict)
        if not rep.resolutions:
            continue
        badge = "[green]PASS[/green]" if rep.passed else "[red]BLOCKED[/red]"
        console.print(f"{badge} `{u.unit_id}` — {len(rep.resolutions)} external root source(s)")
        for r in rep.resolutions:
            console.print(f"    - {r.source_id} ({r.engine.value}): {r.decision} ({r.reason})")
        if not rep.passed:
            any_blocked = True
    if any_blocked:
        raise typer.Exit(code=1)


# ---------------------------------------------------------------------------
# v0.4.0 Shadow Dual-Run Burn-In & Circuit-Breaker (`stratashift shadow ...`)
# ---------------------------------------------------------------------------

shadow_app = typer.Typer(
    help="Shadow Dual-Run burn-in tracker, cutover readiness gates & Autonomic Parity Circuit-Breaker.",
    no_args_is_help=True,
)
app.add_typer(shadow_app, name="shadow")


@shadow_app.command("record")
def shadow_record(
    legacy_name: str = typer.Argument(..., help="Legacy table name, e.g. 'gold.executive_risk_summary'."),
    business_date: str = typer.Option(..., "--business-date", "-d", help="ISO business date, e.g. 2026-12-31."),
    month_end: bool = typer.Option(False, "--month-end", help="Mark this business date as a month-end close cycle."),
    legacy_file: Path | None = typer.Option(None, "--legacy", help="Legacy SAS output file to compare locally."),
    target_file: Path | None = typer.Option(None, "--target", help="Databricks output file to compare locally."),
    cert_json: Path | None = typer.Option(None, "--cert-json", help="Path to an existing ParityCertificate JSON (e.g. from verify-uc)."),
    key_cols: str = typer.Option("", "--key-cols", "-k", help="Comma-separated primary key columns (local compare)."),
    waivers_path: Path | None = typer.Option(None, "--waivers", help="Optional parity_waivers.yaml."),
    auto_circuit_breaker: bool = typer.Option(True, "--circuit-breaker/--no-circuit-breaker", help="Auto-revert CUTOVER_ACTIVE/PARITY_CERTIFIED tables on drift."),
    execute_rollback: bool = typer.Option(False, "--execute-rollback", help="Execute live Unity Catalog Routing View rollback on drift."),
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db"),
) -> None:
    """Record a shadow dual-run cycle and fire the Autonomic Circuit-Breaker if drift occurs."""
    store = StateStore(state_db)
    reg = TableCutoverRegistry(store)
    tracker = ShadowDualRunTracker(store, reg)

    if cert_json is not None:
        cert = ParityCertificate.model_validate_json(cert_json.read_text(encoding="utf-8"))
    elif legacy_file is not None and target_file is not None:
        keys = [c.strip() for c in key_cols.split(",") if c.strip()] or None
        cert = ParityEngine().compare_files(
            unit_id=f"shadow_{business_date}",
            dataset_name=legacy_name.split(".")[-1],
            legacy_path=legacy_file,
            target_path=target_file,
            key_columns=keys,
            waivers=load_parity_waivers(waivers_path),
        )
    else:
        console.print("[red]Provide either --cert-json OR both --legacy and --target files.[/red]")
        raise typer.Exit(code=2)

    rec = tracker.record_shadow_run(
        legacy_name=legacy_name,
        certificate=cert,
        business_date=business_date,
        is_month_end=month_end,
        auto_circuit_breaker=auto_circuit_breaker,
        execute_uc_rollback=execute_rollback,
    )
    badge = "[bold green]PASS[/bold green]" if rec.passed else "[bold red]DRIFT[/bold red]"
    console.print(
        f"Shadow run `{rec.legacy_name}` ({rec.business_date}{', MONTH-END' if rec.is_month_end else ''}): "
        f"{badge} score={rec.overall_score * 100:.2f}%"
    )
    if rec.circuit_breaker_triggered:
        console.print(
            "[bold red]AUTONOMIC CIRCUIT-BREAKER TRIGGERED:[/bold red] "
            f"reverted `{rec.legacy_name}` -> migrated_shadow (sas_hydrated)."
        )
    if not rec.passed:
        raise typer.Exit(code=1)


@shadow_app.command("status")
def shadow_status(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    required_streak: int = typer.Option(14, "--required-streak", help="Consecutive passing business dates required."),
    required_month_ends: int = typer.Option(1, "--required-month-ends", help="Passing month-end closes required in streak."),
) -> None:
    """Display shadow burn-in streaks, month-end passes, and cutover readiness verdicts."""
    store = StateStore(state_db)
    tracker = ShadowDualRunTracker(store, TableCutoverRegistry(store))
    verdicts = tracker.evaluate_all(
        required_consecutive_passes=required_streak,
        required_month_end_passes=required_month_ends,
    )
    table = Table(title="Shadow Dual-Run Burn-In & Cutover Readiness", header_style="bold cyan")
    table.add_column("Legacy Table")
    table.add_column("State")
    table.add_column("Streak", justify="right")
    table.add_column("Month-Ends", justify="right")
    table.add_column("CB Rollbacks", justify="right")
    table.add_column("Verdict")

    for v in verdicts:
        badge = "[bold green]READY[/bold green]" if v.ready_for_cutover else "[yellow]HOLD[/yellow]"
        table.add_row(
            v.legacy_name,
            v.current_table_state.value,
            f"{v.consecutive_passes}/{v.required_consecutive_passes}",
            f"{v.month_end_passes}/{v.required_month_end_passes}",
            str(v.circuit_breaker_events),
            f"{badge} — {v.summary}",
        )
    console.print(table)


@shadow_app.command("promote")
def shadow_promote(
    legacy_name: str = typer.Argument(..., help="Legacy table to cut over once burn-in streak passes."),
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    required_streak: int = typer.Option(14, "--required-streak"),
    required_month_ends: int = typer.Option(1, "--required-month-ends"),
    execute_flip: bool = typer.Option(False, "--execute-flip", help="Flip live Unity Catalog Routing View immediately."),
    notes: str = typer.Option("", "--notes"),
) -> None:
    """Promote a table to CUTOVER_ACTIVE ONLY if it meets shadow burn-in requirements."""
    store = StateStore(state_db)
    tracker = ShadowDualRunTracker(store, TableCutoverRegistry(store))
    try:
        promoted, verdict, uc_res = tracker.promote_if_ready(
            legacy_name,
            required_consecutive_passes=required_streak,
            required_month_end_passes=required_month_ends,
            notes=notes,
            execute_uc_flip=execute_flip,
        )
    except ValueError as exc:
        console.print(f"[red]{exc}[/red]")
        raise typer.Exit(code=1) from exc

    console.print(
        f"[bold green]CUTOVER ACTIVE:[/bold green] `{promoted.legacy_name}` "
        f"({verdict.consecutive_passes} consecutive passes, {verdict.month_end_passes} month-end close(s))."
    )
    if uc_res:
        console.print(f"Synced {uc_res['views_synced']} UC routing view(s) on `{uc_res['warehouse_id']}`.")


# ---------------------------------------------------------------------------
# v0.4.1 Read-Only Enterprise Environment Probe & Auto-Adapter
# ---------------------------------------------------------------------------


@app.command("probe")
def probe_cmd(
    offline: bool = typer.Option(False, "--offline", help="Skip remote Databricks/network probes (local toolchain & TLS checks only)."),
    interactive: bool = typer.Option(False, "--interactive", "-i", help="Guided enterprise setup wizard: prompts for missing AI Gateway / CA / Databricks creds, tests connectivity, and writes ACL-locked .env + adapted YAML."),
    profile: str | None = typer.Option(None, "--profile", help="Optional ~/.databrickscfg profile name."),
    scan_dir: Path | None = typer.Option(None, "--scan-dir", help="Optional workspace directory to scan for scheduler exports & CI/Git config."),
    catalog: str | None = typer.Option(None, "--catalog", help="Override target Unity Catalog name in adapted YAML."),
    project_name: str = typer.Option("enterprise-migration", "--project", "-p"),
    out_config: Path | None = typer.Option(None, "--out-config", help="Write ready-to-run adapted migration YAML."),
    env_out: Path | None = typer.Option(None, "--env-out", help="Optional .env destination for --interactive (user-ACL protected)."),
    html_out: Path | None = typer.Option(None, "--html-out", help="Write standalone HTML Environment Readiness Report."),
    json_out: Path | None = typer.Option(None, "--json-out", help="Write raw EnvironmentProfile JSON."),
) -> None:
    """Probe local & enterprise Databricks/AI/orchestration capabilities and synthesize an adapted migration.yaml."""
    if interactive:
        setup = run_interactive_probe_wizard(
            prompt_fn=lambda msg, default: str(typer.prompt(msg, default=default, show_default=bool(default))),
            secret_prompt_fn=lambda msg: str(typer.prompt(msg, default="", hide_input=True, show_default=False)),
            out_config=out_config or Path("migration.adapted.yaml"),
            env_out=env_out,
            project_name=project_name,
            scan_dir=scan_dir,
            run_live_checks=not offline,
        )
        env_profile = setup.profile
        if setup.connectivity_checks:
            ctbl = Table(title="Live Pre-Flight Connectivity Checks", header_style="bold cyan")
            ctbl.add_column("Endpoint")
            ctbl.add_column("Diagnosis")
            ctbl.add_column("Details")
            ctbl.add_column("Remediation")
            for c in setup.connectivity_checks:
                st = f"[green]{c.diagnosis}[/green]" if c.ok else f"[bold red]{c.diagnosis}[/bold red]"
                ctbl.add_row(c.target, st, c.message, c.remediation or "—")
            console.print(ctbl)
        console.print(
            Panel.fit(
                f"Adapted Config : [green]{setup.config_file}[/green]\n"
                f"Env File (ACL) : {setup.env_file or 'not written (pass --env-out .env)'}\n"
                f"LLM Transport  : [bold cyan]{setup.profile.recommended_llm_mode}[/bold cyan]\n"
                f"DLP Scrubber   : [bold green]ENABLED[/bold green] (secrets + PII redacted before LLM calls)",
                title="StrataShift Interactive Enterprise Setup Complete",
            )
        )
        if html_out is not None:
            generate_probe_html(env_profile, html_out, adapted_config_path=setup.config_file)
        if json_out is not None:
            json_out.parent.mkdir(parents=True, exist_ok=True)
            json_out.write_text(env_profile.model_dump_json(indent=2), encoding="utf-8")
        return

    prober = EnvironmentProber(offline=offline, databricks_profile=profile, scan_dir=scan_dir)
    env_profile = prober.probe()

    table = Table(title="StrataShift Enterprise Environment Probe", header_style="bold cyan")
    table.add_column("Check")
    table.add_column("Status")
    table.add_column("Finding")
    table.add_column("Remediation")

    colors = {
        "ready": "green",
        "degraded": "yellow",
        "blocked": "red",
        "skipped": "dim",
    }
    for chk in env_profile.checks:
        col = colors.get(chk.status.value, "white")
        table.add_row(
            chk.check_id,
            f"[{col}]{chk.status.value.upper()}[/{col}]",
            chk.summary,
            chk.remediation or "—",
        )
    console.print(table)
    console.print(
        Panel.fit(
            f"Overall Readiness : [bold]{env_profile.overall_readiness}[/bold]\n"
            f"Parity Engine     : [cyan]{env_profile.recommended_parity_engine}[/cyan]  |  "
            f"Execution/Compute : [cyan]{env_profile.recommended_execution_mode} / {env_profile.recommended_compute_mode}[/cyan]\n"
            f"LLM Transport     : [bold green]{env_profile.recommended_llm_mode}[/bold green]  |  "
            f"Databricks Auth   : {env_profile.databricks_auth_mode or 'none'}",
            title="Auto-Adapted Enterprise Profile",
        )
    )

    if out_config is not None:
        adapted = build_adapted_config(
            env_profile,
            project_name=project_name,
            catalog_override=catalog,
        )
        adapted.to_yaml(out_config)
        console.print(f"[green]Wrote adapted config ->[/green] {out_config}")
    if html_out is not None:
        generate_probe_html(env_profile, html_out, adapted_config_path=out_config)
        console.print(f"[green]Wrote HTML readiness report ->[/green] {html_out}")
    if json_out is not None:
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(env_profile.model_dump_json(indent=2), encoding="utf-8")
        console.print(f"[green]Wrote JSON probe profile ->[/green] {json_out}")


# ---------------------------------------------------------------------------
# v0.5.0 MPRINT Dynamic Macro De-Obfuscator (`stratashift mprint ...`)
# ---------------------------------------------------------------------------

mprint_app = typer.Typer(
    help="De-obfuscate dynamic SAS %MACRO / CALL EXECUTE code using runtime MPRINT/MFILE logs.",
    no_args_is_help=True,
)
app.add_typer(mprint_app, name="mprint")


@mprint_app.command("wrapper")
def mprint_wrapper(
    script_path: str = typer.Argument("my_dynamic_job.sas", help="Path to the SAS script to wrap."),
    output_dir: str = typer.Option("/tmp/stratashift_mprint", "--output-dir", "-o"),
) -> None:
    """Print a zero-side-effect SAS OPTIONS MPRINT MFILE capture wrapper snippet."""
    console.print(generate_mprint_capture_wrapper(script_path=script_path, output_dir=output_dir))


@mprint_app.command("expand")
def mprint_expand(
    source_dir: Path = typer.Argument(..., exists=True, help="Directory of raw legacy .sas scripts."),
    out_dir: Path = typer.Option(Path("./expanded_sas"), "--out-dir", "-o", help="Output directory for de-obfuscated .sas scripts."),
    logs_dir: Path | None = typer.Option(None, "--logs-dir", help="Optional separate directory containing .log/.mfile outputs."),
    json_out: Path | None = typer.Option(None, "--json-out", help="Optional JSON report path."),
) -> None:
    """Pair raw SAS scripts with MPRINT/CALL EXECUTE runtime logs to promote Tier B -> Tier A."""
    deob = MPrintDeobfuscator()
    report = deob.expand_estate(source_dir=source_dir, output_dir=out_dir, logs_dir=logs_dir)

    table = Table(title="StrataShift MPRINT Dynamic Macro De-Obfuscation", header_style="bold cyan")
    table.add_column("Unit")
    table.add_column("Disposition")
    table.add_column("MPRINT / CALL EXEC", justify="right")
    table.add_column("New Tables Uncovered")
    table.add_column("Summary")

    for r in report.results:
        disp = (
            f"[bold green]{r.raw_disposition.value} -> {r.expanded_disposition.value}[/bold green]"
            if r.promoted_tier
            else f"{r.raw_disposition.value} -> {r.expanded_disposition.value}"
        )
        new_tbls = ", ".join(r.newly_discovered_inputs + r.newly_discovered_outputs) or "—"
        table.add_row(
            r.unit_id,
            disp,
            f"{r.mprint_lines_captured} / {r.call_execute_lines_captured}",
            new_tbls,
            r.summary,
        )
    console.print(table)
    console.print(
        Panel.fit(
            f"Scanned: [bold]{report.total_scripts_scanned}[/bold]  |  "
            f"Expanded: [bold cyan]{report.scripts_expanded}[/bold cyan]  |  "
            f"Promoted Tier B -> A: [bold green]{report.tier_b_promoted_to_tier_a}[/bold green]  |  "
            f"New Hidden Tables: [bold yellow]{report.total_newly_discovered_tables}[/bold yellow]\n"
            f"Output Estate: {out_dir}",
            title="MPRINT De-Obfuscation Summary",
        )
    )
    if json_out is not None:
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(report.model_dump_json(indent=2), encoding="utf-8")


# ---------------------------------------------------------------------------
# v0.5.0 Kill-Before-Convert Forensic Pruner (`stratashift prune ...`)
# ---------------------------------------------------------------------------


@app.command("prune")
def prune_cmd(
    source_dir: Path = typer.Argument(..., exists=True, help="Legacy SAS directory to audit."),
    run_log: Path = typer.Option(..., "--run-log", "-r", exists=True, help="CSV or JSON scheduler/audit runtime telemetry export."),
    inactive_days: int = typer.Option(365, "--inactive-days", help="Days since last execution to classify as dead."),
    cost_per_unit: float = typer.Option(5000.0, "--cost-per-unit", help="Estimated migration cost per script (USD)."),
    project_name: str = typer.Option("enterprise-migration", "--project", "-p"),
    out_dir: Path = typer.Option(Path("./prune_out"), "--out-dir", "-o"),
) -> None:
    """Intersect static SAS lineage with runtime execution logs to retire dead, duplicate & orphan scripts."""
    units = registry.get_source("sas").discover(source_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=project_name,
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    telemetry = load_runtime_telemetry(run_log)
    pruner = ForensicPruner(
        inactivity_threshold_days=inactive_days,
        cost_per_unit_usd=cost_per_unit,
    )
    report = pruner.evaluate(plan, telemetry)
    pruned_plan = pruner.build_pruned_wave_plan(plan, report)

    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path = export_prune_csv(report, out_dir / "prune_manifest.csv")
    html_path = generate_prune_html(report, out_dir / "forensic_pruning_scorecard.html")
    plan_path = out_dir / "pruned_wave_plan.json"
    plan_path.write_text(pruned_plan.model_dump_json(indent=2), encoding="utf-8")
    report_path = out_dir / "prune_report.json"
    report_path.write_text(report.model_dump_json(indent=2), encoding="utf-8")

    console.print(
        Panel.fit(
            f"Total Units : [bold]{report.total_units}[/bold]  |  "
            f"Keep Active : [bold green]{report.keep_count}[/bold green]  |  "
            f"Prunable : [bold red]{report.prunable_percentage:.1f}%[/bold red] "
            f"(Dead={report.retire_dead_count}, Dup={report.retire_duplicate_count}, "
            f"Orphan={report.retire_orphan_count}, Hold={report.archive_hold_count})\n"
            f"Est. Day-1 Savings : [bold cyan]${report.estimated_total_savings_usd:,.0f}[/bold cyan]\n"
            f"Scorecard HTML     : {html_path}\n"
            f"Pruned Wave Plan   : {plan_path}\n"
            f"Sign-Off CSV       : {csv_path}",
            title=f"StrataShift Kill-Before-Convert Forensic Pruner — {project_name}",
        )
    )


# ---------------------------------------------------------------------------
# v0.6.0 Deterministic SAS Pre-Compiler & Distilled Rules CLI
# ---------------------------------------------------------------------------


@app.command("precompile")
def precompile_cmd(
    source_dir: Path = typer.Argument(..., exists=True, help="Directory of SAS scripts to pre-compile deterministically."),
    out_dir: Path = typer.Option(Path("./precompiled_out"), "--out-dir", "-o"),
    catalog: str = typer.Option("enterprise_migration", "--catalog"),
    schema: str = typer.Option("silver_curated", "--schema"),
    scratch_schema: str | None = typer.Option(
        None,
        "--scratch-schema",
        help="Optional scratch schema where output tables are written instead of --schema.",
    ),
    output_prefix: str = typer.Option(
        "",
        "--output-prefix",
        help="Optional prefix prepended to output table names (e.g. 'dev_' or 'stg_').",
    ),
    module_contract: str = typer.Option(
        "dual_mode",
        "--module-contract",
        help="'dual_mode' (run_databricks + run_local) or 'spark_only' (TABLES/OUTPUTS/PARAMS/UNSUPPORTED + run_databricks).",
    ),
) -> None:
    """Deterministically compile mechanical SAS units (PROC FORMAT/SORT/SQL/DATA subset) for $0 LLM tokens."""
    units = registry.get_source("sas").discover(source_dir)
    compiler = SASDeterministicPrecompiler(
        catalog=catalog,
        default_schema=schema,
        scratch_schema=scratch_schema,
        output_prefix=output_prefix,
        module_contract=module_contract,
    )
    jobs_dir = out_dir / "jobs"
    jobs_dir.mkdir(parents=True, exist_ok=True)

    table = Table(title="StrataShift $0-Token Deterministic SAS Pre-Compiler", header_style="bold cyan")
    table.add_column("Unit")
    table.add_column("Result")
    table.add_column("Patterns / Hand-Off")
    table.add_column("Est. Tokens Saved", justify="right")

    compiled_cnt = 0
    tokens_saved = 0
    for u in units:
        res = compiler.try_precompile(u)
        if res.compiled_deterministically:
            compiled_cnt += 1
            tokens_saved += res.estimated_tokens_saved
            (jobs_dir / f"{u.unit_id}.py").write_text(res.code, encoding="utf-8")
            table.add_row(
                u.unit_id,
                "[bold green]COMPILED ($0)[/bold green]",
                ", ".join(res.patterns_compiled),
                f"{res.estimated_tokens_saved:,}",
            )
        else:
            table.add_row(
                u.unit_id,
                "[yellow]LLM SWARM[/yellow]",
                ", ".join(res.unsupported_constructs),
                "0",
            )
    console.print(table)
    console.print(
        Panel.fit(
            f"Deterministic ($0) : [bold green]{compiled_cnt}/{len(units)}[/bold green] unit(s)  |  "
            f"Est. Tokens Saved: [bold cyan]{tokens_saved:,}[/bold cyan]\n"
            f"Output Dir         : {jobs_dir}",
            title="Deterministic Pre-Compiler Summary",
        )
    )


@app.command("rules")
def rules_cmd(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    json_out: Path | None = typer.Option(None, "--json-out", help="Export distilled enterprise rules as JSON."),
) -> None:
    """List reusable deterministic rules distilled from verified Hydrogen/Neon repairs."""
    store = StateStore(state_db)
    rules = store.list_distilled_rules()
    table = Table(title="Distilled Enterprise SAS Rules", header_style="bold cyan")
    table.add_column("Rule ID")
    table.add_column("Hazard")
    table.add_column("Helper")
    table.add_column("Reuses", justify="right")
    table.add_column("Semantic Invariant")
    for r in rules:
        table.add_row(
            r.rule_id,
            r.hazard_code,
            r.helper_name or "—",
            str(r.reuse_count),
            r.semantic_invariant,
        )
    console.print(table)
    if json_out is not None:
        import json

        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(
            json.dumps([r.model_dump(mode="json") for r in rules], indent=2),
            encoding="utf-8",
        )


# ---------------------------------------------------------------------------
# v0.7.0 Individual Self-Service Databricks Notebook Mode & .egp CLI
# ---------------------------------------------------------------------------

notebook_app = typer.Typer(
    help="Individual Self-Service Databricks Notebook Mode (private .sas & .egp conversion)."
)
app.add_typer(notebook_app, name="notebook")


@app.command("egp-extract")
def egp_extract_cmd(
    egp_path: Path = typer.Argument(..., exists=True, help="SAS Enterprise Guide (.egp) project archive."),
    out_dir: Path = typer.Option(Path("./extracted_egp"), "--out-dir", "-o", help="Directory for ordered .sas files."),
) -> None:
    """Extract embedded SAS programs from a SAS Enterprise Guide (.egp) archive in process-flow order."""
    res = extract_egp(egp_path, output_dir=out_dir)
    table = Table(title=f"Extracted SAS EG Project: {res.project_name}", header_style="bold cyan")
    table.add_column("#", justify="right")
    table.add_column("Label")
    table.add_column("Flow")
    table.add_column("Output File")
    table.add_column("Dependencies")
    for p in res.programs:
        table.add_row(
            str(p.order_index),
            p.label,
            p.process_flow,
            p.relative_filename,
            ", ".join(p.dependencies) or "—",
        )
    console.print(table)
    console.print(
        Panel.fit(
            f"Programs Extracted : [bold green]{len(res.programs)}[/bold green]\n"
            f"Output Directory   : {res.extracted_dir}",
            title="SAS Enterprise Guide (.egp) Extraction",
        )
    )


@notebook_app.command("convert")
def notebook_convert_cmd(
    source_path: Path = typer.Argument(..., exists=True, help="Private .sas script or .egp project archive."),
    out_dir: Path = typer.Option(Path("./notebook_out"), "--out-dir", "-o", help="Output directory for Databricks notebook(s) & HTML card."),
    catalog: str = typer.Option("main", "--catalog"),
    schema: str = typer.Option("default", "--schema"),
    notebook_format: str = typer.Option("databricks_py", "--format", help="'databricks_py' or 'ipynb'."),
    inputs_dir: Path | None = typer.Option(None, "--inputs-dir", help="Optional sample inputs folder for inline parity."),
    baseline_dir: Path | None = typer.Option(None, "--baseline-dir", help="Optional SAS baseline outputs folder for inline parity."),
    central_state_db: Path | None = typer.Option(None, "--central-state-db", help="Optional read-only central state.db for UC auto-binding."),
    sources_yaml: Path | None = typer.Option(None, "--sources", help="Optional read-only sources.yaml for UC auto-binding."),
    table_map: list[str] | None = typer.Option(
        None,
        "--table-map",
        "-t",
        help="User custom source table mapping (`legacy.tbl=cat.sch.tbl` or path to .yaml/.json/.csv). Repeatable.",
    ),
    publish_receipt_to: Path | None = typer.Option(None, "--publish-receipt-to", help="Opt-in metadata-only receipt destination (.db or .jsonl)."),
    user_id: str | None = typer.Option(None, "--user-id"),
) -> None:
    """Convert a single private .sas file or .egp project into runnable Databricks notebook(s) + HTML scorecard."""
    session = SelfServiceSession(
        catalog=catalog,
        schema=schema,
        central_state_db=central_state_db,
        sources_yaml=sources_yaml,
        table_mapping=parse_user_table_mapping(table_map),
        publish_receipt_to=publish_receipt_to,
        user_id=user_id,
        notebook_format=notebook_format,
        auto_display=False,
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    ext = ".ipynb" if notebook_format == "ipynb" else ".py"

    if source_path.suffix.lower() == ".egp":
        results = session.convert_egp(
            source_path,
            output_dir=out_dir,
            inputs_dir=inputs_dir,
            baseline_dir=baseline_dir,
        )
    else:
        nb_out = out_dir / f"{source_path.stem}_notebook{ext}"
        results = [
            session.convert_sas(
                source_path,
                inputs_dir=inputs_dir,
                baseline_dir=baseline_dir,
                output_notebook=nb_out,
            )
        ]

    for idx, res in enumerate(results, start=1):
        card_file = out_dir / f"parity_card_{idx:02d}.html"
        card_file.write_text(res.html_card, encoding="utf-8")

    table = Table(title="StrataShift Self-Service Notebook Conversion", header_style="bold cyan")
    table.add_column("Source")
    table.add_column("Mode")
    table.add_column("UC Auto-Bound", justify="right")
    table.add_column("Parity")
    table.add_column("Output Notebook")
    for res in results:
        mode = "[green]Deterministic ($0)[/green]" if res.compiled_deterministically else res.llm_provider_used
        parity_str = (
            "[bold green]PASS[/bold green]"
            if res.parity_passed is True
            else ("[bold red]FAIL[/bold red]" if res.parity_passed is False else "Not Run")
        )
        table.add_row(
            res.source_name,
            mode,
            str(len(res.resolved_uc_tables)),
            parity_str,
            res.notebook_path or "—",
        )
    console.print(table)


@app.command("receipts")
def receipts_cmd(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True),
    json_out: Path | None = typer.Option(None, "--json-out", help="Export metadata-only receipts as JSON."),
) -> None:
    """List opt-in privacy-preserving self-service migration receipts (metadata-only, zero code)."""
    store = StateStore(state_db)
    receipts = store.list_self_service_receipts()
    table = Table(title="Self-Service Governance Receipts (Metadata-Only)", header_style="bold cyan")
    table.add_column("Receipt ID")
    table.add_column("User")
    table.add_column("Source")
    table.add_column("Legacy Tables Read")
    table.add_column("UC Bound", justify="right")
    table.add_column("Parity")
    for r in receipts:
        p = "PASS" if r.parity_passed is True else ("FAIL" if r.parity_passed is False else "N/A")
        table.add_row(
            r.receipt_id,
            r.user_id,
            r.source_name,
            ", ".join(r.legacy_tables_read) or "—",
            str(len(r.resolved_uc_tables)),
            p,
        )
    console.print(table)
    if json_out is not None:
        import json

        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(
            json.dumps([r.model_dump(mode="json") for r in receipts], indent=2),
            encoding="utf-8",
        )


# ---------------------------------------------------------------------------
# v0.8.0 Tier-C Statistical Parity & SR 11-7 / SOX / FDA Compliance Dossier
# ---------------------------------------------------------------------------


@app.command("verify-stat")
def verify_stat_cmd(
    legacy_file: Path = typer.Argument(..., exists=True, help="SAS baseline statistical output (.csv, .parquet, .sas7bdat)."),
    target_file: Path = typer.Argument(..., exists=True, help="Migrated Databricks/Python statistical output."),
    proc_family: str = typer.Option("PROC LOGISTIC", "--proc-family", help="SAS PROC family label (e.g. PROC LOGISTIC, PROC GLM, PROC MIXED)."),
    unit_id: str = typer.Option("stat_unit", "--unit-id"),
    dataset_name: str | None = typer.Option(None, "--dataset-name"),
    columns: str = typer.Option("", "--columns", help="Comma-separated numeric columns to evaluate (default: auto-detect)."),
    key_columns: str = typer.Option("", "--key-columns", help="Comma-separated key columns for row alignment."),
    score_column: str | None = typer.Option(None, "--score-column", help="Predicted probability/score column for AUC, RMSE & Spearman rho."),
    target_column: str | None = typer.Option(None, "--target-column", help="Binary label column (0/1) for ROC-AUC parity."),
    parameter_key_column: str | None = typer.Option(None, "--parameter-key-column", help="Parameter name column for regression coefficient tables."),
    max_ks: float = typer.Option(0.05, "--max-ks"),
    max_psi: float = typer.Option(0.10, "--max-psi"),
    max_auc_delta: float = typer.Option(0.002, "--max-auc-delta"),
    max_rmse: float = typer.Option(0.01, "--max-rmse"),
    min_rank_corr: float = typer.Option(0.995, "--min-rank-corr"),
    state_db: Path | None = typer.Option(None, "--state-db", help="Optional StateStore DB to persist the sealed statistical certificate."),
    out_json: Path | None = typer.Option(None, "--out-json", help="Optional output path for StatisticalParityCertificate JSON."),
) -> None:
    """Run Tier-C statistical equivalence gates (KS, PSI, quantiles, ROC-AUC, RMSE, Spearman, parameter tolerances)."""
    cfg = StatisticalParityConfig(
        max_ks_stat=max_ks,
        max_psi=max_psi,
        max_auc_delta=max_auc_delta,
        max_rmse=max_rmse,
        min_rank_corr=min_rank_corr,
    )
    engine = StatisticalParityEngine(cfg)
    col_list = [c.strip() for c in columns.split(",") if c.strip()] or None
    key_list = [k.strip() for k in key_columns.split(",") if k.strip()] or None
    cert = engine.compare_files(
        unit_id=unit_id,
        dataset_name=dataset_name or legacy_file.stem,
        legacy_path=legacy_file,
        target_path=target_file,
        proc_family=proc_family,
        numeric_columns=col_list,
        key_columns=key_list,
        score_column=score_column,
        target_column=target_column,
        parameter_key_column=parameter_key_column,
    )

    if state_db is not None:
        StateStore(state_db).save_stat_certificate(cert)
    if out_json is not None:
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(cert.model_dump_json(indent=2), encoding="utf-8")

    table = Table(title=f"Tier-C Statistical Parity ({proc_family}) — {cert.dataset_name}", header_style="bold cyan")
    table.add_column("Column")
    table.add_column("Metric")
    table.add_column("Value", justify="right")
    table.add_column("Threshold", justify="right")
    table.add_column("Status")
    table.add_column("Details")
    for m in cert.metrics:
        status = "[bold green]PASS[/bold green]" if m.passed else "[bold red]FAIL[/bold red]"
        table.add_row(m.column, m.metric_kind, f"{m.statistic:.6f}", f"{m.threshold:.6f}", status, m.note)
    console.print(table)
    console.print(
        Panel.fit(
            f"Verdict     : {'[bold green]PASS[/bold green]' if cert.passed else '[bold red]FAIL[/bold red]'}  |  "
            f"Score: [bold]{cert.overall_score * 100:.1f}%[/bold]\n"
            f"SHA-256 Seal: [cyan]{cert.certificate_sha256}[/cyan]\n"
            f"Summary     : {cert.diagnostic_summary}",
            title=f"StatisticalParityCertificate ({cert.certificate_id})",
        )
    )
    if not cert.passed:
        raise typer.Exit(code=1)


@app.command("dossier")
def dossier_cmd(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True, help="StrataShift SQLite StateStore."),
    framework: str = typer.Option("SR_11_7", "--framework", "-f", help="SR_11_7, SOX_404, FDA_21_CFR_11, or GENERAL_AUDIT."),
    out_dir: Path = typer.Option(Path("./compliance_dossier"), "--out-dir", "-o"),
    project_name: str | None = typer.Option(None, "--project", "-p"),
    waivers_file: Path | None = typer.Option(None, "--waivers", help="Optional parity_waivers.yaml to include."),
) -> None:
    """Compile a regulator-ready SR 11-7 / SOX / FDA Compliance Dossier (HTML + JSON + SHA256SUMS.txt)."""
    try:
        fw = ComplianceFramework(framework.strip().upper())
    except ValueError as exc:
        raise typer.BadParameter(f"Unsupported framework '{framework}'. Choose SR_11_7, SOX_404, FDA_21_CFR_11, or GENERAL_AUDIT.") from exc

    store = StateStore(state_db)
    extra_waivers = load_parity_waivers(waivers_file) if waivers_file else []
    dossier = generate_compliance_dossier(
        store,
        output_dir=out_dir,
        framework=fw,
        project_name=project_name,
        extra_waivers=extra_waivers,
    )

    table = Table(title=f"Compliance Controls — {fw.value}", header_style="bold cyan")
    table.add_column("Control")
    table.add_column("Objective")
    table.add_column("Status")
    table.add_column("Evidence", justify="right")
    table.add_column("Summary")
    for c in dossier.controls:
        st = (
            "[bold green]PASS[/bold green]"
            if c.status == "PASS"
            else ("[yellow]WARN[/yellow]" if c.status == "WARN" else "[bold red]FAIL[/bold red]")
        )
        table.add_row(c.control_id, c.title, st, str(c.evidence_count), c.summary)
    console.print(table)
    console.print(
        Panel.fit(
            f"Readiness      : [bold cyan]{dossier.overall_readiness}[/bold cyan]\n"
            f"HTML Dossier   : {dossier.artifacts['html']}\n"
            f"JSON Evidence  : {dossier.artifacts['json']}\n"
            f"SHA-256 Sums   : {dossier.artifacts['sha256sums']}\n"
            f"Manifest Seal  : {dossier.manifest_sha256}",
            title=f"StrataShift Compliance Dossier ({dossier.dossier_id})",
        )
    )


# ---------------------------------------------------------------------------
# v0.9.0 Dual-Mode Scheduler-Agnostic Orchestration Bridge (`stratashift schedule ...`)
# ---------------------------------------------------------------------------

schedule_app = typer.Typer(
    help="Dual-mode Scheduler-Agnostic Orchestration Bridge (AutoSys, Control-M, Cron, WinTask, Universal CSV/YAML -> DABs & Coexistence)."
)
app.add_typer(schedule_app, name="schedule")


@schedule_app.command("parse")
def schedule_parse_cmd(
    schedule_file: Path = typer.Argument(..., exists=True, help="Schedule export (.jil, Control-M/WinTask .xml, crontab, .yaml, .csv)."),
    platform: str = typer.Option("auto", "--platform", help="auto, autosys, controlm, crontab, windows_task_scheduler, universal_manifest."),
    project_name: str = typer.Option("enterprise-migration", "--project", "-p"),
    json_out: Path | None = typer.Option(None, "--json-out", help="Optional path to write normalized SchedulerGraph JSON."),
) -> None:
    """Parse any supported enterprise schedule export into StrataShift's canonical SchedulerGraph IR."""
    graph = parse_schedule(schedule_file, platform=platform, project_name=project_name)
    table = Table(title=f"SchedulerGraph IR ({graph.platform.value}) — {graph.project_name}", header_style="bold cyan")
    table.add_column("Job ID")
    table.add_column("Type")
    table.add_column("Box/Folder")
    table.add_column("Dependencies")
    table.add_column("Schedule / Watcher")
    table.add_column("SAS Hint")
    for j in graph.jobs:
        sched = j.file_watcher.watch_path if j.file_watcher else (j.cron_expression or "—")
        table.add_row(
            j.job_id,
            j.job_type,
            j.box_or_folder or "—",
            ", ".join(j.dependencies) or "—",
            sched,
            j.sas_script_hint or "—",
        )
    console.print(table)
    if json_out is not None:
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(graph.model_dump_json(indent=2), encoding="utf-8")


@schedule_app.command("bridge")
def schedule_bridge_cmd(
    schedule_file: Path = typer.Argument(..., exists=True, help="Enterprise schedule export file."),
    out_dir: Path = typer.Option(Path("./schedule_bridge_out"), "--out-dir", "-o"),
    platform: str = typer.Option("auto", "--platform"),
    mode: str = typer.Option("both", "--mode", "-m", help="'migrate_to_dabs', 'external_coexistence', or 'both'."),
    source_dir: Path | None = typer.Option(None, "--source-dir", help="Optional SAS source dir to auto-link jobs to MigrationUnits."),
    catalog: str = typer.Option("enterprise_migration", "--catalog"),
    schema: str = typer.Option("bronze_raw", "--schema"),
    project_name: str = typer.Option("enterprise-migration", "--project", "-p"),
) -> None:
    """Emit Serverless Databricks Asset Bundles (Migrate Mode) and/or external scheduler trigger wrappers (Coexistence Mode)."""
    try:
        orch_mode = OrchestrationMode(mode.strip().lower())
    except ValueError as exc:
        raise typer.BadParameter("Invalid mode. Choose 'migrate_to_dabs', 'external_coexistence', or 'both'.") from exc

    units = registry.get_source("sas").discover(source_dir) if source_dir and source_dir.exists() else None
    _, report = build_orchestration_bridge(
        schedule_file,
        output_dir=out_dir,
        platform=platform,
        mode=orch_mode,
        project_name=project_name,
        catalog=catalog,
        schema=schema,
        units=units,
    )
    console.print(
        Panel.fit(
            f"Source Platform : [cyan]{report.source_platform.value}[/cyan]  |  Mode: [bold]{report.mode.value}[/bold]\n"
            f"Jobs Parsed     : [bold]{report.total_jobs}[/bold] (CMD={report.command_jobs}, FW={report.file_watcher_jobs}, Linked SAS Units={report.matched_sas_units})\n"
            f"DABs Bundle     : {report.dabs_bundle_path or '—'}\n"
            f"Coexistence Dir : {report.coexistence_dir or '—'}\n"
            f"Generated Files : {len(report.generated_files)}",
            title=f"StrataShift Orchestration Bridge — {report.project_name}",
        )
    )


@app.command("uat-pack")
def uat_pack_cmd(
    state_db: Path = typer.Option(Path(".stratashift/state.db"), "--state-db", exists=True, help="StrataShift SQLite StateStore."),
    out_dir: Path = typer.Option(Path("./uat_pack"), "--out-dir", "-o", help="Output folder for the owner-scoped UAT pack."),
    ownership: Path | None = typer.Option(None, "--ownership", help="Optional ownership.yaml to resolve cohort & owner filters."),
    owner: str | None = typer.Option(None, "--owner", help="Filter certificates to a specific SAS process owner (email/substring)."),
    cohort: str | None = typer.Option(None, "--cohort", help="Filter certificates to a specific business cohort."),
    unit: str | None = typer.Option(None, "--unit", help="Filter certificates to a specific migration unit_id."),
    table: str | None = typer.Option(None, "--table", help="Filter certificates to a specific dataset/table name."),
    project_name: str | None = typer.Option(None, "--project", "-p"),
    catalog: str = typer.Option("enterprise_migration", "--catalog"),
    waivers: str | None = typer.Option(None, "--waivers", help="Optional parity_waivers.yaml path to embed in CLI reproduction commands."),
) -> None:
    """Build an owner-scoped UAT Sign-Off & Self-Reproducibility Pack (HTML + Databricks SQL + CLI scripts + signoff YAML)."""
    store = StateStore(state_db)
    overlay = load_ownership_overlay(ownership) if ownership else None
    rep = generate_uat_pack(
        store,
        output_dir=out_dir,
        ownership=overlay,
        owner_filter=owner,
        cohort_filter=cohort,
        unit_filter=unit,
        table_filter=table,
        project_name=project_name,
        default_catalog=catalog,
        waivers_file=waivers,
    )
    console.print(
        Panel.fit(
            f"Scope            : [cyan]{rep.scope_label}[/cyan]\n"
            f"Certificates     : [bold]{rep.total_certificates}[/bold] "
            f"(Passed=[green]{rep.passed_certificates}[/green], Drift=[red]{rep.failed_certificates}[/red], Tier-C={rep.statistical_certificates})\n"
            f"UAT Portal HTML  : {rep.artifacts['html']}\n"
            f"Databricks SQL   : {rep.artifacts['sql']}\n"
            f"Local CLI Scripts: {rep.artifacts['ps1']} | {rep.artifacts['sh']}\n"
            f"Sign-Off YAML    : {rep.artifacts['signoff_yaml']}",
            title=f"StrataShift Process-Owner UAT Pack ({rep.pack_id})",
        )
    )


@app.command("init-agent")
def init_agent_cmd(
    target_dir: Path = typer.Option(
        Path("."),
        "--dir",
        "-d",
        help="Workspace directory where coding-agent rules/commands will be scaffolded.",
    ),
    agent: str = typer.Option(
        "claude",
        "--agent",
        "-a",
        help="Target coding agent: 'claude', 'cursor', 'copilot', 'agents', or 'all'.",
    ),
    probe: bool = typer.Option(
        False,
        "--probe",
        help="Run a live read-only EnvironmentProber scan and stamp auto-adapted enterprise guardrails.",
    ),
    offline_probe: bool = typer.Option(
        False,
        "--offline-probe",
        help="When combined with --probe, skip live Databricks/network checks (local toolchain & config only).",
    ),
    from_probe: Path | None = typer.Option(
        None,
        "--from-probe",
        exists=True,
        help="Path to an existing `stratashift probe --json-out` profile JSON to adapt agent rules.",
    ),
    scan_dir: Path | None = typer.Option(
        None,
        "--scan-dir",
        help="Optional directory scanned during --probe to detect Git/CI and scheduler exports.",
    ),
    profile_name: str | None = typer.Option(
        None,
        "--profile",
        help="Optional ~/.databrickscfg profile used during --probe.",
    ),
    catalog: str | None = typer.Option(
        None,
        "--catalog",
        help="Optional default Unity Catalog target name to include in agent rules.",
    ),
    legacy_paths: list[str] | None = typer.Option(
        None,
        "--legacy-paths",
        "-l",
        help="Comma-separated or repeatable workspace paths to older internal migration scripts (marks them read-only reference so the agent won't anchor on them).",
    ),
    mcp: bool = typer.Option(
        False,
        "--mcp",
        help="Also create/merge a `.mcp.json` entry pointing to `stratashift mcp-serve`.",
    ),
    offline_only: bool = typer.Option(
        True,
        "--offline-only/--allow-llm",
        help="Default ON: instruct the coding agent to run StrataShift with STRATASHIFT_OFFLINE_ONLY=1 (coding agent acts as sole LLM).",
    ),
    apply: bool = typer.Option(
        False,
        "--apply",
        help="Write planned project-level files to disk (default is dry-run diff preview + admin snippet for managed enterprises).",
    ),
) -> None:
    """Scaffold non-destructive, project-level StrataShift rules & slash commands (dry-run diff by default; pass --apply to write)."""
    try:
        agent_target = AgentTarget(agent.strip().lower())
    except ValueError as exc:
        raise typer.BadParameter(
            "Invalid agent. Choose 'claude', 'cursor', 'copilot', 'agents', or 'all'."
        ) from exc

    env_profile = None
    if from_probe is not None:
        env_profile = load_probe_profile(from_probe)
    elif probe:
        prober = EnvironmentProber(
            databricks_profile=profile_name,
            offline=offline_probe,
            scan_dir=scan_dir or target_dir,
        )
        env_profile = prober.probe()

    flat_legacy: list[str] = []
    for item in legacy_paths or []:
        for part in item.split(","):
            if part.strip():
                flat_legacy.append(part.strip())

    result = generate_agent_onboarding(
        target_dir=target_dir,
        agent=agent_target,
        profile=env_profile,
        offline_only=offline_only,
        catalog=catalog,
        legacy_paths=flat_legacy,
        include_mcp=mcp,
        dry_run=not apply,
    )

    mode_label = "[bold yellow]DRY-RUN (no files written; pass --apply to write)[/bold yellow]" if result.dry_run else "[bold green]APPLIED (project-level files only)[/bold green]"
    files_list = result.planned_files if result.dry_run else result.files_written
    files_summary = "\n".join(f"  • {f}" for f in files_list)
    steps_summary = "\n".join(f"  {i}. {s}" for i, s in enumerate(result.next_steps, 1))
    console.print(
        Panel.fit(
            f"Mode             : {mode_label}\n"
            f"Target Agent     : [bold cyan]{result.agent.value}[/bold cyan]  |  "
            f"Probe-Adapted : [bold green]{'YES' if result.probe_adapted else 'NO (universal)'}[/bold green]  |  "
            f"Offline-Only : [bold]{'YES' if result.offline_only else 'NO'}[/bold]\n"
            f"Legacy Boundary  : {', '.join(result.legacy_paths) if result.legacy_paths else 'none'}\n"
            f"Project Files ({len(files_list)}):\n{files_summary}\n\n"
            f"[bold]Next Steps:[/bold]\n{steps_summary}",
            title=f"StrataShift Agent Quarterback Onboarding (v{__version__})",
        )
    )
    if result.dry_run:
        for rel_path, diff_txt in result.planned_diffs.items():
            preview_lines = diff_txt.splitlines()[:24]
            suffix = "\n... (truncated)" if len(diff_txt.splitlines()) > 24 else ""
            console.print(
                Panel(
                    "\n".join(preview_lines) + suffix,
                    title=f"Planned Diff: {rel_path}",
                    border_style="dim",
                )
            )
    console.print(
        Panel(
            result.admin_snippet,
            title="Admin Snippet (Copy/Paste for Managed Enterprise Approval)",
            border_style="cyan",
        )
    )


@app.command("prescreen")
def prescreen_cmd(
    source_dir: Path = typer.Argument(..., exists=True, help="Directory of SAS scripts to pre-screen before spending SAS runs."),
    project_name: str = typer.Option("enterprise-migration", "--project", "-p"),
    known_librefs: str | None = typer.Option(
        None,
        "--known-librefs",
        help="Comma-separated pre-configured SAS librefs (e.g. 'bronze,silver,gold') from autoexec.sas.",
    ),
    out_json: Path | None = typer.Option(None, "--out-json", help="Optional path to write PreScreenReport JSON."),
    out_md: Path | None = typer.Option(None, "--out-md", help="Optional path to write Markdown readiness report."),
) -> None:
    """Statically pre-screen SAS code to predict blockers (missing libs, DB writes, logins, periods, report-only) before running SAS."""
    units = registry.get_source("sas").discover(source_dir)
    lib_set = {x.strip().lower() for x in known_librefs.split(",") if x.strip()} if known_librefs else None
    report = prescreen_estate(
        units,
        project_name=project_name,
        workspace_root=source_dir,
        known_librefs=lib_set,
    )

    table = Table(title=f"StrataShift Pre-Screen Readiness — {project_name}", header_style="bold cyan")
    table.add_column("Unit")
    table.add_column("Verdict")
    table.add_column("Blockers")
    table.add_column("Suggested PARAMS")
    for u in report.units:
        v_color = {
            "ready_to_prove": "green",
            "needs_period_params": "yellow",
            "report_only_table_capture": "cyan",
            "blocked_infrastructure": "red",
        }.get(u.verdict.value, "white")
        table.add_row(
            u.unit_id,
            f"[{v_color}]{u.verdict.value}[/{v_color}]",
            ", ".join(b.code.value for b in u.blockers) or "—",
            ", ".join(f"{k}={v}" for k, v in u.suggested_params.items()) or "—",
        )
    console.print(table)
    console.print(
        Panel.fit(
            f"Total Units : [bold]{report.total_units}[/bold]  |  "
            f"Ready : [bold green]{report.ready_count}[/bold green]  |  "
            f"Needs Period Params : [bold yellow]{report.needs_period_params_count}[/bold yellow]  |  "
            f"Report-Only : [bold cyan]{report.report_only_count}[/bold cyan]  |  "
            f"Blocked : [bold red]{report.blocked_count}[/bold red]\n"
            f"Est. Wasted SAS Runs Avoided : [bold magenta]{report.estimated_sas_runs_saved}[/bold magenta]",
            title="Pre-Screen Readiness Summary",
        )
    )
    if out_json is not None:
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(report.model_dump_json(indent=2), encoding="utf-8")
    if out_md is not None:
        out_md.parent.mkdir(parents=True, exist_ok=True)
        out_md.write_text(render_prescreen_markdown(report), encoding="utf-8")


if __name__ == "__main__":
    app()
