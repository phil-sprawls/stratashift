"""Comprehensive tests for StrataShift v0.9.0:
1. Expanded read-only Enterprise Stack Probe (orchestration stack, Git/CI-CD, internal pip wheelhouse)
2. Pluggable Scheduler Parsers (AutoSys JIL, Control-M XML, Windows Task XML, Crontab, Universal CSV/YAML)
3. Dual-Mode Orchestration Bridge:
   - Migrate Mode -> Serverless Databricks Asset Bundles (`databricks.yml` + UC Volume `file_arrival`)
   - Coexistence Mode -> Drop-in external scheduler triggers (AutoSys JIL, Airflow DAG, portable CLI wrapper)
4. CLI (`stratashift schedule parse/bridge`, `stratashift probe --scan-dir`) & MCP (`stratashift_schedule_bridge`).
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from stratashift.cli import app
from stratashift.governance.scheduler_bridge import (
    build_orchestration_bridge,
    parse_schedule,
)
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import OrchestrationMode, SchedulerPlatform
from stratashift.plugins import registry
from stratashift.probe import EnvironmentProber, generate_probe_html

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_expanded_probe_detects_schedulers_git_ci_and_redacted_wheelhouse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = tmp_path / "corp_repo"
    (ws / ".git").mkdir(parents=True)
    (ws / ".git" / "config").write_text(
        '[remote "origin"]\n\turl = https://dev.azure.com/bigbank/Risk/_git/sas-estate\n',
        encoding="utf-8",
    )
    (ws / "azure-pipelines.yml").write_text("trigger: [main]\n", encoding="utf-8")
    (ws / "nightly.jil").write_text("insert_job: risk_job\njob_type: CMD\ncommand: sas a.sas\n", encoding="utf-8")

    monkeypatch.setenv("PIP_INDEX_URL", "https://svc_user:supersecret@artifactory.corp.internal/pypi/simple")

    profile = EnvironmentProber(offline=True, scan_dir=ws).probe()
    assert "autosys" in profile.detected_schedulers
    assert profile.recommended_orchestration_mode == "external_trigger_coexistence"
    assert profile.detected_git_provider == "azure_devops"
    assert profile.detected_pip_index_url is not None
    assert "supersecret" not in profile.detected_pip_index_url
    assert "<redacted>@artifactory.corp.internal" in profile.detected_pip_index_url

    html_p = generate_probe_html(profile, tmp_path / "probe.html")
    html_txt = html_p.read_text(encoding="utf-8")
    assert "external_trigger_coexistence" in html_txt
    assert "supersecret" not in html_txt


def test_all_five_scheduler_parsers_normalize_to_scheduler_graph(tmp_path: Path) -> None:
    # 1. AutoSys JIL (example config)
    jil_graph = parse_schedule(REPO_ROOT / "configs" / "schedule_autosys.example.jil")
    assert jil_graph.platform == SchedulerPlatform.AUTOSYS
    assert len(jil_graph.jobs) == 4
    assert "US_NYSE_BUSINESS_DAYS" in jil_graph.calendars
    by_id = {j.job_id: j for j in jil_graph.jobs}
    assert by_id["fw_oracle_extract"].job_type == "file_watcher"
    assert by_id["sas_01_stage_loans"].dependencies == ["fw_oracle_extract"]
    assert by_id["sas_02_score_portfolio"].sas_script_hint == "02_score_portfolio.sas"

    # 2. Control-M XML with INCOND/OUTCOND & ctmfw
    ctm_xml = tmp_path / "controlm.xml"
    ctm_xml.write_text(
        """<?xml version="1.0" encoding="utf-8"?>
<DEFTABLE>
  <FOLDER FOLDER_NAME="FIN_CLOSE">
    <JOB JOBNAME="FW_LEDGER" PARENT_FOLDER="FIN_CLOSE" CMDLINE="ctmfw /landing/gl.dat 0 60">
      <OUTCOND NAME="GL_READY" SIGN="+" />
    </JOB>
    <JOB JOBNAME="RUN_GL_SAS" PARENT_FOLDER="FIN_CLOSE" CMDLINE="sas /prod/01_gl_close.sas" TIMEFROM="0130" DAYS_CAL="FIN_MONTH_END" MAXRERUN="3">
      <INCOND NAME="GL_READY" />
      <OUTCOND NAME="GL_DONE" SIGN="+" />
    </JOB>
    <JOB JOBNAME="RUN_GL_REPORT" PARENT_FOLDER="FIN_CLOSE" CMDLINE="sas /prod/02_gl_report.sas">
      <INCOND NAME="GL_DONE" />
    </JOB>
  </FOLDER>
</DEFTABLE>
""",
        encoding="utf-8",
    )
    ctm_graph = parse_schedule(ctm_xml)
    assert ctm_graph.platform == SchedulerPlatform.CONTROLM
    assert "FIN_MONTH_END" in ctm_graph.calendars
    ctm_map = {j.job_id: j for j in ctm_graph.jobs}
    assert ctm_map["FW_LEDGER"].job_type == "file_watcher"
    assert ctm_map["RUN_GL_SAS"].dependencies == ["FW_LEDGER"]
    assert ctm_map["RUN_GL_REPORT"].dependencies == ["RUN_GL_SAS"]

    # 3. Windows Task Scheduler XML
    win_xml = tmp_path / "win_task.xml"
    win_xml.write_text(
        """<?xml version="1.0" encoding="UTF-16"?>
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo><Author>CORP\\pat</Author><URI>\\Analytics\\NightlyClaims</URI></RegistrationInfo>
  <Triggers><CalendarTrigger><StartBoundary>2026-01-01T04:15:00</StartBoundary></CalendarTrigger></Triggers>
  <Actions><Exec><Command>sas.exe</Command><Arguments>-sysin H:\\claims\\01_claims.sas</Arguments></Exec></Actions>
</Task>
""",
        encoding="utf-8",
    )
    win_graph = parse_schedule(win_xml)
    assert win_graph.platform == SchedulerPlatform.WINDOWS_TASK_SCHEDULER
    assert win_graph.jobs[0].cron_expression == "15 4 * * *"
    assert win_graph.jobs[0].sas_script_hint == "01_claims.sas"

    # 4. Crontab
    cron_f = tmp_path / "crontab"
    cron_f.write_text("# Nightly\n30 1 * * 1-5 /usr/local/bin/sas /opt/sas/01_daily_etl.sas\n", encoding="utf-8")
    cron_graph = parse_schedule(cron_f)
    assert cron_graph.platform == SchedulerPlatform.CRONTAB
    assert cron_graph.jobs[0].cron_expression == "30 1 * * 1-5"
    assert cron_graph.jobs[0].sas_script_hint == "01_daily_etl.sas"

    # 5. Universal YAML & CSV manifests
    yaml_graph = parse_schedule(REPO_ROOT / "configs" / "schedule_universal.example.yaml")
    assert yaml_graph.platform == SchedulerPlatform.UNIVERSAL_MANIFEST
    assert len(yaml_graph.jobs) == 3

    csv_f = tmp_path / "tidal_export.csv"
    csv_f.write_text(
        "job_id,box,command,depends_on,cron,calendar,retries\n"
        "j1,b1,sas /prod/a.sas,,0 5 * * 1-5,US_CAL,2\n"
        "j2,b1,sas /prod/b.sas,j1,,US_CAL,3\n",
        encoding="utf-8",
    )
    csv_graph = parse_schedule(csv_f)
    assert len(csv_graph.jobs) == 2
    assert csv_graph.jobs[1].dependencies == ["j1"]


def test_dual_mode_bridge_emits_serverless_dabs_and_coexistence_wrappers(tmp_path: Path) -> None:
    sas_dir = tmp_path / "sas_src"
    sas_dir.mkdir()
    (sas_dir / "01_stage_loans.sas").write_text("data silver.loans; set bronze.raw; run;\n", encoding="utf-8")
    (sas_dir / "02_score_portfolio.sas").write_text("data gold.scores; set silver.loans; run;\n", encoding="utf-8")
    units = registry.get_source("sas").discover(sas_dir)

    out_dir = tmp_path / "bridge_out"
    _, report = build_orchestration_bridge(
        REPO_ROOT / "configs" / "schedule_autosys.example.jil",
        output_dir=out_dir,
        mode=OrchestrationMode.BOTH,
        project_name="risk-nightly",
        catalog="prod_risk",
        schema="bronze_oracle",
        units=units,
    )

    assert report.matched_sas_units == 2
    assert report.command_jobs == 2
    assert report.file_watcher_jobs == 1

    # Validate Serverless DABs output (Migrate Mode)
    dabs_yml = yaml.safe_load((out_dir / "dabs_bundle" / "databricks.yml").read_text(encoding="utf-8"))
    wf_yml = yaml.safe_load(
        (out_dir / "dabs_bundle" / "resources" / "scheduled_workflows.yml").read_text(encoding="utf-8")
    )
    assert dabs_yml["variables"]["catalog"]["default"] == "prod_risk"
    wf = wf_yml["resources"]["jobs"]["box_risk_nightly"]
    assert wf["trigger"]["file_arrival"]["url"].startswith("/Volumes/prod_risk/bronze_oracle/inbound_landing/")
    assert wf["tags"]["legacy_business_calendar"] == "US_NYSE_BUSINESS_DAYS"
    tasks = {t["task_key"]: t for t in wf["tasks"]}
    assert tasks["sas_02_score_portfolio"]["depends_on"] == [{"task_key": "sas_01_stage_loans"}]
    assert tasks["sas_01_stage_loans"]["spark_python_task"]["python_file"].endswith("01_stage_loans.py")

    # Validate Coexistence Mode artifacts (syntax-checked Python + JIL + Airflow DAG)
    trigger_py = (out_dir / "coexistence" / "trigger_databricks_job.py").read_text(encoding="utf-8")
    ast.parse(trigger_py)
    airflow_py = (out_dir / "coexistence" / "airflow_coexistence_dag.py").read_text(encoding="utf-8")
    ast.parse(airflow_py)
    assert "sas_01_stage_loans >> sas_02_score_portfolio" in airflow_py
    co_jil = (out_dir / "coexistence" / "autosys_coexistence.jil").read_text(encoding="utf-8")
    assert "update_job: sas_02_score_portfolio" in co_jil
    assert "condition: s(sas_01_stage_loans)" in co_jil
    assert (out_dir / "coexistence" / "coexistence_runbook.md").exists()


def test_v09_cli_and_mcp_roundtrip(tmp_path: Path) -> None:
    runner = CliRunner(env={"COLUMNS": "240"})
    jil_path = REPO_ROOT / "configs" / "schedule_autosys.example.jil"

    r_parse = runner.invoke(app, ["schedule", "parse", str(jil_path), "--json-out", str(tmp_path / "g.json")])
    assert r_parse.exit_code == 0, r_parse.stdout
    assert (tmp_path / "g.json").exists()

    r_bridge = runner.invoke(
        app,
        [
            "schedule",
            "bridge",
            str(jil_path),
            "--mode",
            "both",
            "--out-dir",
            str(tmp_path / "cli_bridge"),
        ],
    )
    assert r_bridge.exit_code == 0, r_bridge.stdout
    assert (tmp_path / "cli_bridge" / "dabs_bundle" / "databricks.yml").exists()
    assert (tmp_path / "cli_bridge" / "coexistence" / "trigger_databricks_job.py").exists()

    r_probe = runner.invoke(app, ["probe", "--offline", "--scan-dir", str(REPO_ROOT / "configs")])
    assert r_probe.exit_code == 0, r_probe.stdout
    assert "orchestration_stack" in r_probe.stdout

    mcp = StrataShiftMCPServer()
    m_res = mcp.handle_tool_call(
        "stratashift_schedule_bridge",
        {
            "schedule_path": str(REPO_ROOT / "configs" / "schedule_universal.example.yaml"),
            "output_dir": str(tmp_path / "mcp_bridge"),
            "mode": "both",
        },
    )
    assert m_res["command_jobs"] == 2
    assert m_res["file_watcher_jobs"] == 1
    assert Path(m_res["dabs_bundle_path"]).exists()
