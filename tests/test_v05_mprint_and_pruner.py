"""Comprehensive tests for StrataShift v0.5.0:
1. MPRINT Dynamic Macro De-Obfuscator:
   - MPRINT(...) + CALL EXECUTE (`1 + ...`) + SYMBOLGEN parsing
   - Standalone .mfile capture parsing
   - Tier B -> Tier A promotion & hidden dynamic table lineage discovery
   - Capture wrapper generator + CLI (`stratashift mprint wrapper`, `mprint expand`) + MCP tool
2. Kill-Before-Convert Forensic Pruner:
   - Dead code retirement (>365d / 0 runs)
   - Copy-paste normalized code clone detection (`RETIRE_DUPLICATE`)
   - Orphan sink detection (`RETIRE_ORPHAN_SINK`: 0 downstream SAS + 0 BI reads)
   - Regulatory hold protection (`ARCHIVE_REGULATORY_HOLD`)
   - Transitive upstream dependency protection (`KEEP_ACTIVE` for shared macros/ingest feeding active downstream!)
   - CSV/JSON telemetry loaders, pruned WavePlan rebuild, HTML scorecard, CLI (`stratashift prune`) + MCP tool
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from typer.testing import CliRunner

from stratashift.cli import app
from stratashift.governance import (
    ForensicPruner,
    export_prune_csv,
    generate_prune_html,
    load_runtime_telemetry,
)
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import MigrationDisposition, PruneDecision
from stratashift.plugins import (
    DAGWavePlanner,
    MPrintDeobfuscator,
    SASSourcePlugin,
    generate_mprint_capture_wrapper,
    parse_sas_runtime_log,
)

runner = CliRunner(env={"COLUMNS": "240"})


# =========================================================================
# 1. MPRINT Dynamic Macro De-Obfuscator Tests
# =========================================================================


def test_mprint_deobfuscator_promotes_tier_b_and_uncovers_hidden_lineage(tmp_path: Path) -> None:
    src = tmp_path / "raw_sas"
    logs = tmp_path / "logs"
    out = tmp_path / "expanded_sas"
    src.mkdir()
    logs.mkdir()

    # Dynamic CALL EXECUTE + macro script (statically Tier B, hidden input/output table names!)
    (src / "dynamic_loader.sas").write_text(
        """
        %macro load_region(reg);
            data _null_;
                call execute('data silver.claims_' || "&reg." || '; set bronze.raw_' || "&reg." || '; run;');
            run;
        %mend;
        %load_region(east);
        """,
        encoding="utf-8",
    )

    # Companion runtime SAS .log capturing SYMBOLGEN + MPRINT + CALL EXECUTE generated lines!
    (logs / "dynamic_loader.log").write_text(
        """
SYMBOLGEN:  Macro variable REG resolves to east
MPRINT(LOAD_REGION):   data work.prep_east;
MPRINT(LOAD_REGION):   set bronze.raw_east;
MPRINT(LOAD_REGION):   amt_clean = coalesce(amt, 0);
MPRINT(LOAD_REGION):   run;
NOTE: CALL EXECUTE generated line.
1 + data silver.claims_east;
2 +     set work.prep_east;
3 +     region = 'EAST';
4 + run;
NOTE: Character values have been converted to numeric values at the places given by: (Line):(Column).
        """,
        encoding="utf-8",
    )

    # Second script using a standalone .mfile output from `OPTIONS MPRINT MFILE;`
    (src / "macro_mart.sas").write_text(
        "data _null_; call execute('%build_mart'); run;\n",
        encoding="utf-8",
    )
    (logs / "macro_mart.mfile").write_text(
        "data gold.east_summary;\n    set silver.claims_east;\nrun;\n",
        encoding="utf-8",
    )

    # Third script with no log (copied cleanly)
    (src / "static_clean.sas").write_text(
        "data silver.simple; set bronze.simple; run;\n",
        encoding="utf-8",
    )

    parsed = parse_sas_runtime_log(logs / "dynamic_loader.log")
    assert parsed.resolved_symbols["REG"] == "east"
    assert parsed.macros_expanded == ["LOAD_REGION"]
    assert len(parsed.call_execute_lines) == 4

    deob = MPrintDeobfuscator()
    report = deob.expand_estate(source_dir=src, output_dir=out, logs_dir=logs)

    assert report.total_scripts_scanned == 3
    assert report.scripts_with_logs == 2
    assert report.scripts_expanded == 2
    assert report.tier_b_promoted_to_tier_a == 2
    assert report.total_newly_discovered_tables >= 4

    by_uid = {r.unit_id: r for r in report.results}
    dyn = by_uid["dynamic_loader"]
    assert dyn.raw_disposition == MigrationDisposition.TIER_B_REENGINEER
    assert dyn.expanded_disposition == MigrationDisposition.TIER_A_AUTONOMOUS
    assert dyn.promoted_tier is True
    assert "bronze.raw_east" in dyn.newly_discovered_inputs
    assert "silver.claims_east" in dyn.newly_discovered_outputs
    assert dyn.log_anomaly_count == 1

    # Verify the expanded estate now builds a real multi-wave DAG between dynamic_loader -> macro_mart!
    exp_units = SASSourcePlugin().discover(out)
    exp_plan = DAGWavePlanner().build_plan(
        project_name="expanded-proof",
        source_platform="sas",
        target_platform="databricks",
        units=exp_units,
    )
    exp_by_id = {u.unit_id: u for u in exp_plan.units}
    assert "dynamic_loader" in exp_by_id["macro_mart"].dependencies

    # Capture wrapper helper
    wrapper = generate_mprint_capture_wrapper("jobs/dynamic_loader.sas", "/sas/mprint")
    assert "options mprint mfile symbolgen" in wrapper
    assert "dynamic_loader.mfile" in wrapper


# =========================================================================
# 2. Kill-Before-Convert Forensic Pruner Tests
# =========================================================================


def test_forensic_pruner_dead_duplicate_orphan_hold_and_transitive_protection(tmp_path: Path) -> None:
    src = tmp_path / "estate"
    src.mkdir()

    # Shared macro library (NOT scheduled directly -> 0 runs in Autosys, MUST be protected transitively!)
    (src / "macros_common.sas").write_text(
        "%macro norm_id(col); upcase(strip(&col.)) %mend;\n",
        encoding="utf-8",
    )
    # Wave 1 active ingest (also 0 runs in telemetry -> protected by active downstream!)
    (src / "01_ingest.sas").write_text(
        "%include 'macros_common.sas';\ndata silver.cust; set bronze.cust; id=%norm_id(id); run;\n",
        encoding="utf-8",
    )
    # Wave 2 active mart (runs daily!)
    (src / "02_active_mart.sas").write_text(
        "data gold.exec_mart; set silver.cust; run;\n",
        encoding="utf-8",
    )
    # Exact normalized code clone of 02_active_mart with different comments/whitespace
    (src / "02_active_mart_v2_FINAL_bob.sas").write_text(
        "/* Bob's copy */\nDATA   gold.exec_mart ;\n   SET silver.cust;\nRUN;\n",
        encoding="utf-8",
    )
    # Dead ad-hoc script (last ran in 2022)
    (src / "dead_adhoc_2022.sas").write_text(
        "data work.scratch; set bronze.old; run;\n",
        encoding="utf-8",
    )
    # Orphan sink: runs monthly, writes silver.unused_rpt, 0 downstream SAS & 0 BI reads!
    (src / "orphan_monthly.sas").write_text(
        "data silver.unused_rpt; set bronze.raw_x; run;\n",
        encoding="utf-8",
    )
    # Regulatory hold: 0 runs in 12m, but regulatory_hold=true -> ARCHIVE_REGULATORY_HOLD!
    (src / "sox_2024_hold.sas").write_text(
        "data gold.sox_snapshot; set bronze.gl; run;\n",
        encoding="utf-8",
    )

    telemetry_csv = tmp_path / "runs.csv"
    telemetry_csv.write_text(
        "identifier,last_run_date,run_count_12m,downstream_reads_12m,is_regulatory_hold\n"
        "02_active_mart.sas,2026-12-15,365,500,false\n"
        "02_active_mart_v2_FINAL_bob.sas,,0,0,false\n"
        "dead_adhoc_2022.sas,2022-05-01,0,0,false\n"
        "orphan_monthly.sas,2026-11-30,12,0,false\n"
        "sox_2024_hold.sas,2024-12-31,0,0,true\n",
        encoding="utf-8",
    )

    units = SASSourcePlugin().discover(src)
    plan = DAGWavePlanner().build_plan(
        project_name="pruner-test",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    telemetry = load_runtime_telemetry(telemetry_csv)
    pruner = ForensicPruner(
        inactivity_threshold_days=365,
        cost_per_unit_usd=5000.0,
        as_of_date=date(2026, 12, 17),
    )
    report = pruner.evaluate(plan, telemetry)
    verdicts = {v.unit_id: v for v in report.verdicts}

    # Active + transitive upstream dependencies MUST be kept!
    assert verdicts["02_active_mart"].decision == PruneDecision.KEEP_ACTIVE
    assert verdicts["01_ingest"].decision == PruneDecision.KEEP_ACTIVE
    assert "02_active_mart" in verdicts["01_ingest"].protected_by_downstream
    assert verdicts["macros_common"].decision == PruneDecision.KEEP_ACTIVE
    assert "02_active_mart" in verdicts["macros_common"].protected_by_downstream

    # All 4 retirement/archive categories classified accurately!
    assert verdicts["02_active_mart_v2_final_bob"].decision == PruneDecision.RETIRE_DUPLICATE
    assert verdicts["02_active_mart_v2_final_bob"].duplicate_of_unit_id == "02_active_mart"
    assert verdicts["dead_adhoc_2022"].decision == PruneDecision.RETIRE_DEAD
    assert verdicts["orphan_monthly"].decision == PruneDecision.RETIRE_ORPHAN_SINK
    assert verdicts["sox_2024_hold"].decision == PruneDecision.ARCHIVE_REGULATORY_HOLD

    assert report.keep_count == 3
    assert report.retire_dead_count == 1
    assert report.retire_duplicate_count == 1
    assert report.retire_orphan_count == 1
    assert report.archive_hold_count == 1
    assert report.estimated_total_savings_usd == 20000.0

    # Pruned WavePlan contains ONLY the 3 active units!
    pruned_plan = pruner.build_pruned_wave_plan(plan, report)
    assert {u.unit_id for u in pruned_plan.units} == {"macros_common", "01_ingest", "02_active_mart"}

    # CSV & HTML Scorecard exports
    csv_out = export_prune_csv(report, tmp_path / "manifest.csv")
    html_out = generate_prune_html(report, tmp_path / "scorecard.html")
    assert csv_out.exists()
    assert "$20,000" in html_out.read_text(encoding="utf-8")

    # JSON telemetry loader also works
    tel_json = tmp_path / "runs.json"
    tel_json.write_text(
        json.dumps([{"script": "02_active_mart.sas", "run_count_12m": 100, "last_run_date": "2026-12-10"}]),
        encoding="utf-8",
    )
    assert len(load_runtime_telemetry(tel_json)) == 1


# =========================================================================
# 3. CLI (`mprint`, `prune`) & MCP Tools
# =========================================================================


def test_v05_cli_and_mcp_tools(tmp_path: Path) -> None:
    src = tmp_path / "sas_cli"
    src.mkdir()
    (src / "dyn.sas").write_text("data _null_; call execute('data silver.x; set bronze.x; run;'); run;\n", encoding="utf-8")
    (src / "dyn.log").write_text("MPRINT(M1): data silver.x; set bronze.x; run;\n", encoding="utf-8")
    (src / "old_dead.sas").write_text("data work.z; set bronze.z; run;\n", encoding="utf-8")

    r_wrap = runner.invoke(app, ["mprint", "wrapper", "dyn.sas"])
    assert r_wrap.exit_code == 0
    assert "options mprint mfile" in r_wrap.stdout

    exp_dir = tmp_path / "cli_exp"
    exp_json = tmp_path / "exp_rep.json"
    r_exp = runner.invoke(
        app, ["mprint", "expand", str(src), "--out-dir", str(exp_dir), "--json-out", str(exp_json)]
    )
    assert r_exp.exit_code == 0
    assert exp_json.exists()
    assert json.loads(exp_json.read_text(encoding="utf-8"))["tier_b_promoted_to_tier_a"] == 1

    run_csv = tmp_path / "cli_runs.csv"
    run_csv.write_text("script,last_run_date,run_count_12m\ndyn.sas,2026-12-16,300\nold_dead.sas,2021-01-01,0\n", encoding="utf-8")
    prune_out = tmp_path / "cli_prune"
    r_prune = runner.invoke(
        app, ["prune", str(src), "--run-log", str(run_csv), "--out-dir", str(prune_out)]
    )
    assert r_prune.exit_code == 0
    assert (prune_out / "forensic_pruning_scorecard.html").exists()
    assert (prune_out / "pruned_wave_plan.json").exists()

    # MCP server tools
    srv = StrataShiftMCPServer()
    mp_res = srv.handle_tool_call(
        "stratashift_mprint_expand",
        {"source_dir": str(src), "output_dir": str(tmp_path / "mcp_exp")},
    )
    assert mp_res["tier_b_promoted_to_tier_a"] == 1

    pr_res = srv.handle_tool_call(
        "stratashift_forensic_prune",
        {"source_dir": str(src), "run_log": str(run_csv)},
    )
    assert pr_res["keep_count"] == 1
    assert pr_res["retire_dead_count"] == 1
