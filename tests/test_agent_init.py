"""Tests for two-layer enterprise-adaptive coding-agent onboarding (`stratashift init-agent`)."""

from __future__ import annotations

import json
from pathlib import Path

from typer.testing import CliRunner

from stratashift.agent_init import (
    BEGIN_MARKER,
    END_MARKER,
    AgentTarget,
    generate_agent_onboarding,
    load_probe_profile,
)
from stratashift.cli import app
from stratashift.mcp_server import MCP_TOOLS, StrataShiftMCPServer
from stratashift.models import EnvironmentProfile


def _sample_probe_profile() -> EnvironmentProfile:
    return EnvironmentProfile(
        os_platform="Linux-6.6",
        python_version="3.12.4",
        overall_readiness="READY",
        recommended_parity_engine="databricks_uc_pushdown",
        recommended_execution_mode="databricks_serverless",
        recommended_compute_mode="serverless",
        recommended_llm_mode="databricks_fmapi",
        detected_ca_bundle="/etc/ssl/certs/corp-root.pem",
        detected_proxy="http://svc_user:SuperSecretPass@proxy.corp.internal:8080",
        databricks_auth_mode="oauth-m2m",
        databricks_host="https://adb-1234567890.12.azuredatabricks.net",
        databricks_warehouse_id="wh_998877",
        databricks_catalogs=["corp_prod", "corp_silver", "main"],
        databricks_fmapi_endpoints=["databricks-claude-3-7-sonnet"],
        detected_schedulers=["controlm", "autosys"],
        recommended_orchestration_mode="both",
        detected_git_provider="azure_devops",
        has_databricks_cli=True,
        detected_pip_index_url="https://ci_bot:Token123@artifactory.corp.internal/pypi/simple",
    )


def test_claude_init_is_nondestructive_and_creates_rules_and_commands(tmp_path: Path) -> None:
    existing_claude = tmp_path / "CLAUDE.md"
    existing_claude.write_text("# Existing Enterprise Instructions\nKeep me intact.\n", encoding="utf-8")

    res = generate_agent_onboarding(
        tmp_path,
        agent=AgentTarget.CLAUDE,
        offline_only=True,
        legacy_paths=["./old_migrator", "./scripts/sas_parser.py"],
    )

    # Existing CLAUDE.md MUST remain untouched
    assert existing_claude.read_text(encoding="utf-8") == "# Existing Enterprise Instructions\nKeep me intact.\n"

    rule_path = tmp_path / ".claude" / "rules" / "stratashift.md"
    assert rule_path.is_file()
    rule_txt = rule_path.read_text(encoding="utf-8")
    assert "Anti-Anchoring Override Table" in rule_txt
    assert "STRATASHIFT_OFFLINE_ONLY=1" in rule_txt
    assert "Legacy Workspace Boundary (Do Not Anchor)" in rule_txt
    assert "`./old_migrator`" in rule_txt
    assert "`./scripts/sas_parser.py`" in rule_txt
    assert "stratashift registry status" not in rule_txt  # slash command detail, not bloated in main rules
    assert "stratashift mprint expand" in rule_txt

    expected_cmds = {
        "stratashift-start.md",
        "stratashift-convert.md",
        "stratashift-verify.md",
        "stratashift-handoff.md",
    }
    actual_cmds = {p.name for p in (tmp_path / ".claude" / "commands").glob("*.md")}
    assert actual_cmds == expected_cmds
    convert_cmd = (tmp_path / ".claude" / "commands" / "stratashift-convert.md").read_text(encoding="utf-8")
    assert "stratashift registry status" in convert_cmd
    assert "stratashift precompile" in convert_cmd
    assert len(res.files_written) == 5
    assert not res.probe_adapted


def test_probe_overlay_adapts_to_any_enterprise_and_redacts_creds(tmp_path: Path) -> None:
    prof = _sample_probe_profile()
    probe_file = tmp_path / "probe_report.json"
    probe_file.write_text(prof.model_dump_json(indent=2), encoding="utf-8")

    loaded = load_probe_profile(probe_file)
    res = generate_agent_onboarding(
        tmp_path,
        agent=AgentTarget.CLAUDE,
        profile=loaded,
        offline_only=True,
        catalog="corp_prod",
    )

    assert res.probe_adapted is True
    txt = (tmp_path / ".claude" / "rules" / "stratashift.md").read_text(encoding="utf-8")
    assert "Detected Enterprise Environment (Auto-Adapted via `stratashift probe`)" in txt
    assert "wh_998877" in txt
    assert "`corp_prod`" in txt
    assert "`controlm`, `autosys`" in txt
    assert "`azure_devops`" in txt
    assert "/etc/ssl/certs/corp-root.pem" in txt
    assert "NEVER** disable TLS verification" in txt
    # Secrets embedded in proxy / wheelhouse URLs MUST be redacted
    assert "SuperSecretPass" not in txt
    assert "Token123" not in txt
    assert "<redacted>@proxy.corp.internal:8080" in txt
    assert "<redacted>@artifactory.corp.internal/pypi/simple" in txt


def test_all_agents_and_idempotent_agents_md_and_mcp_merge(tmp_path: Path) -> None:
    # Pre-existing AGENTS.md and .mcp.json with user content
    agents_md = tmp_path / "AGENTS.md"
    agents_md.write_text("# My Repo Agents\nCustom team rule.\n", encoding="utf-8")

    mcp_json = tmp_path / ".mcp.json"
    mcp_json.write_text(
        json.dumps({"mcpServers": {"internal-jira": {"command": "jira-mcp", "args": []}}}, indent=2),
        encoding="utf-8",
    )

    res1 = generate_agent_onboarding(
        tmp_path,
        agent=AgentTarget.ALL,
        offline_only=True,
        include_mcp=True,
    )
    assert res1.mcp_configured is True
    assert (tmp_path / ".claude" / "rules" / "stratashift.md").is_file()
    assert (tmp_path / ".cursor" / "rules" / "stratashift.mdc").is_file()
    assert (tmp_path / ".github" / "instructions" / "stratashift.instructions.md").is_file()

    cursor_txt = (tmp_path / ".cursor" / "rules" / "stratashift.mdc").read_text(encoding="utf-8")
    assert "alwaysApply: true" in cursor_txt

    copilot_txt = (tmp_path / ".github" / "instructions" / "stratashift.instructions.md").read_text(encoding="utf-8")
    assert 'applyTo: "**"' in copilot_txt

    # Re-run with different catalog to verify idempotent fenced replacement (no duplicate blocks)
    generate_agent_onboarding(
        tmp_path,
        agent=AgentTarget.AGENTS,
        catalog="updated_cat",
        offline_only=False,
        include_mcp=True,
    )
    agents_txt = agents_md.read_text(encoding="utf-8")
    assert "# My Repo Agents\nCustom team rule." in agents_txt
    assert agents_txt.count(BEGIN_MARKER) == 1
    assert agents_txt.count(END_MARKER) == 1
    assert "`updated_cat`" in agents_txt

    merged_mcp = json.loads(mcp_json.read_text(encoding="utf-8"))
    assert "internal-jira" in merged_mcp["mcpServers"]
    assert merged_mcp["mcpServers"]["stratashift"]["command"] == "stratashift"
    assert merged_mcp["mcpServers"]["stratashift"]["args"] == ["mcp-serve"]
    assert "STRATASHIFT_OFFLINE_ONLY" not in merged_mcp["mcpServers"]["stratashift"]["env"]


def test_cli_init_agent_and_mcp_tool(tmp_path: Path) -> None:
    runner = CliRunner()
    ws = tmp_path / "enterprise_ws"

    cli_res = runner.invoke(
        app,
        [
            "init-agent",
            "--dir",
            str(ws),
            "--agent",
            "claude",
            "--probe",
            "--offline-probe",
            "--legacy-paths",
            "./old_sas_tool,./legacy_diff.py",
            "--mcp",
            "--apply",
        ],
    )
    assert cli_res.exit_code == 0, cli_res.output
    assert (ws / ".claude" / "rules" / "stratashift.md").is_file()
    assert (ws / ".mcp.json").is_file()
    rule_txt = (ws / ".claude" / "rules" / "stratashift.md").read_text(encoding="utf-8")
    assert "Detected Enterprise Environment" in rule_txt
    assert "`./old_sas_tool`" in rule_txt
    assert "`./legacy_diff.py`" in rule_txt

    # Invalid agent rejected cleanly
    bad_res = runner.invoke(app, ["init-agent", "--dir", str(ws), "--agent", "unknown_agent"])
    assert bad_res.exit_code != 0

    # Verify MCP registration & tool execution
    tool_names = {t["name"] for t in MCP_TOOLS}
    assert "stratashift_init_agent" in tool_names
    assert len(MCP_TOOLS) == 19

    mcp_ws = tmp_path / "mcp_ws"
    srv = StrataShiftMCPServer()
    out = srv.handle_tool_call(
        "stratashift_init_agent",
        {
            "target_dir": str(mcp_ws),
            "agent": "cursor",
            "probe": True,
            "offline_probe": True,
            "legacy_paths": ["./legacy_v1"],
            "include_mcp": True,
            "dry_run": False,
        },
    )
    assert out["agent"] == "cursor"
    assert out["probe_adapted"] is True
    assert out["mcp_configured"] is True
    assert (mcp_ws / ".cursor" / "rules" / "stratashift.mdc").is_file()
