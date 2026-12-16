"""StrataShift CLI — Autonomous Enterprise Data Platform Migration Engine."""

from __future__ import annotations

import asyncio
from pathlib import Path

import typer
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from stratashift import __version__
from stratashift.agents.dry_run_backend import DryRunDeterministicBackend
from stratashift.agents.gemini_runtime import AgentBackend, create_backend
from stratashift.agents.neon_orchestrator import NeonOrchestrator
from stratashift.config import MigrationConfig, ParityConfig, load_local_env
from stratashift.models import MigrationDisposition, UnitStatus
from stratashift.parity.engine import ParityEngine, load_parity_waivers
from stratashift.parity.spark_parity import execute_spark_parity_uc, generate_spark_parity_sql
from stratashift.plugins import DAGWavePlanner, registry
from stratashift.plugins.excel_bridge import generate_excel_bridge_assets
from stratashift.reporting import ReportGenerator, generate_discovery_html
from stratashift.state import StateStore

load_local_env()

app = typer.Typer(
    name="stratashift",
    help=(
        "StrataShift — Open-source, model-agnostic SAS-to-Databricks migration, "
        "hazard triage, and auditable 3-tier Data Parity Proof Engine."
    ),
    no_args_is_help=True,
)
console = Console()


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
    simulate_repair: bool = typer.Option(
        False,
        "--simulate-repair",
        help="With --dry-run, inject a realistic SAS MERGE/NODUPKEY bug on attempt 1 to showcase autonomous Hydrogen repair.",
    ),
    resume: bool = typer.Option(False, "--resume", help="Resume from SQLite checkpoint, skipping parity-verified units."),
    max_workers: int | None = typer.Option(None, "--max-workers", "-w", help="Override max concurrent Hydrogen workers."),
) -> None:
    """Run autonomous end-to-end migration orchestrated by Gemini 4 Neon + Hydrogen swarms."""
    cfg = _load_config(config)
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

    metrics = asyncio.run(orchestrator.run_migration(plan, resume=resume))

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
    keys: str | None = typer.Option(None, "--keys", "-k", help="Comma-separated primary/composite key columns."),
    waivers: Path | None = typer.Option(None, "--waivers", help="Optional signed parity_waivers.yaml file."),
    engine: str = typer.Option("auto", "--engine", "-e", help="Parity engine: auto (DuckDB when available), duckdb, or python."),
    out_cert: Path | None = typer.Option(None, "--out", "-o", help="Write ParityCertificate JSON to path."),
) -> None:
    """Run standalone multi-tier data parity verification between any two datasets."""
    key_list = [k.strip() for k in keys.split(",") if k.strip()] if keys else None
    parity_cfg = ParityConfig(engine=engine)  # type: ignore[arg-type]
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


if __name__ == "__main__":
    app()
