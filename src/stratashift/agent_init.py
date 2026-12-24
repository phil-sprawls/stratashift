"""Two-layer Enterprise-Adaptive Coding Agent Onboarding (`stratashift init-agent`).

Generates non-destructive, agent-native operating rules, slash commands, and optional
MCP configuration so a human user + coding-agent quarterback (Claude Code, Cursor,
GitHub Copilot, Codex, Antigravity, or generic AGENTS.md agents) immediately use
StrataShift as the authoritative deterministic migration spine instead of re-inventing
ad-hoc parsers, diff scripts, or legacy internal migration tools.

Architecture:
- Layer 1 (Universal Open-Source Core): Cloud-, IAM-, and vendor-agnostic role split,
  anti-anchoring override table, SAS->Databricks semantic invariants, and v0.9.x CLI workflow.
- Layer 2 (Probe-Driven Enterprise Overlay): Optional auto-adapted environment guardrails
  synthesized from `EnvironmentProfile` (`--probe` or `--from-probe`) plus optional
  `--legacy-paths` boundaries so the agent never anchors on older workspace tools.
"""

from __future__ import annotations

import difflib
import json
import re
from enum import Enum
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from stratashift import __version__
from stratashift.models import EnvironmentProfile

BEGIN_MARKER = "<!-- stratashift:begin -->"
END_MARKER = "<!-- stratashift:end -->"

_FORBIDDEN_SETTINGS_NAMES = frozenset(
    {
        "settings.json",
        "settings.local.json",
        "permissions.json",
        "config.json",
    }
)


def _assert_project_only_path(root: Path, dest: Path) -> None:
    """Guarantee `init-agent` writes ONLY project-level files and NEVER agent settings/permission files."""
    resolved_root = root.resolve()
    resolved_dest = dest.resolve()
    try:
        resolved_dest.relative_to(resolved_root)
    except ValueError as exc:
        raise ValueError(f"Refusing to write outside project root: {dest}") from exc
    if resolved_dest.name.lower() in _FORBIDDEN_SETTINGS_NAMES:
        raise ValueError(
            f"Refusing to touch managed agent settings/permission file: {dest.name}"
        )


class AgentTarget(str, Enum):
    """Supported coding-agent ecosystems for `stratashift init-agent`."""

    CLAUDE = "claude"
    CURSOR = "cursor"
    COPILOT = "copilot"
    AGENTS = "agents"
    ALL = "all"


class AgentInitResult(BaseModel):
    """Summary of files planned or written by `stratashift init-agent`."""

    target_dir: str
    agent: AgentTarget
    stratashift_version: str = __version__
    dry_run: bool = False
    probe_adapted: bool = False
    offline_only: bool = True
    legacy_paths: list[str] = Field(default_factory=list)
    files_written: list[str] = Field(default_factory=list)
    planned_files: list[str] = Field(default_factory=list)
    planned_diffs: dict[str, str] = Field(default_factory=dict)
    admin_snippet: str = ""
    mcp_configured: bool = False
    next_steps: list[str] = Field(default_factory=list)


def _redact_inline_creds(value: str) -> str:
    """Defensively strip `user:pass@` or bearer-like tokens from URL strings."""
    if not value:
        return value
    return re.sub(r"(https?://)([^/\s@]+)@", r"\1<redacted>@", value)


def load_probe_profile(probe_json: Path) -> EnvironmentProfile:
    """Load an `EnvironmentProfile` JSON file produced by `stratashift probe --json-out`."""
    raw = json.loads(probe_json.read_text(encoding="utf-8"))
    if isinstance(raw, dict) and "profile" in raw and isinstance(raw["profile"], dict):
        return EnvironmentProfile.model_validate(raw["profile"])
    return EnvironmentProfile.model_validate(raw)


def _render_environment_overlay(
    profile: EnvironmentProfile | None,
    *,
    offline_only: bool,
    catalog: str | None,
    legacy_paths: list[str],
) -> str:
    """Build Layer 2: Auto-adapted enterprise guardrails from probe + workspace options."""
    lines: list[str] = []

    if profile is not None:
        lines.append("## Detected Enterprise Environment (Auto-Adapted via `stratashift probe`)")
        lines.append("")
        lines.append(
            f"- **Readiness:** `{profile.overall_readiness}` "
            f"(`{profile.os_platform}`, Python `{profile.python_version}`)"
        )
        lines.append(
            f"- **Recommended Parity Path:** `{profile.recommended_parity_engine}` "
            f"(execution: `{profile.recommended_execution_mode}`, compute: `{profile.recommended_compute_mode}`)"
        )
        llm_posture = (
            "Zero-LLM deterministic (`STRATASHIFT_OFFLINE_ONLY=1` — coding agent is sole LLM)"
            if offline_only
            else f"`{profile.recommended_llm_mode}`"
        )
        lines.append(f"- **Permitted LLM Posture:** {llm_posture}")

        if profile.databricks_host or profile.databricks_warehouse_id or profile.databricks_catalogs:
            dbx_bits: list[str] = []
            if profile.databricks_auth_mode:
                dbx_bits.append(f"auth=`{profile.databricks_auth_mode}`")
            if profile.databricks_warehouse_id:
                dbx_bits.append(f"warehouse=`{profile.databricks_warehouse_id}`")
            if profile.databricks_catalogs:
                shown = ", ".join(f"`{c}`" for c in profile.databricks_catalogs[:6])
                dbx_bits.append(f"catalogs=[{shown}]")
            if dbx_bits:
                lines.append(f"- **Databricks Workspace:** {', '.join(dbx_bits)}")
                lines.append(
                    "  - Prefer `stratashift verify-uc` zero-egress pushdown SQL for real Unity Catalog tables."
                )

        if profile.databricks_fmapi_endpoints and not offline_only:
            eps = ", ".join(f"`{e}`" for e in profile.databricks_fmapi_endpoints[:4])
            lines.append(f"- **Detected VPC FMAPI Endpoints:** {eps}")

        if profile.detected_schedulers:
            scheds = ", ".join(f"`{s}`" for s in profile.detected_schedulers)
            lines.append(
                f"- **Detected Schedulers:** {scheds} "
                f"(recommended bridge mode: `{profile.recommended_orchestration_mode}` — use `stratashift schedule bridge`)"
            )

        if profile.detected_git_provider:
            lines.append(f"- **Detected Git Provider:** `{profile.detected_git_provider}`")

        sec_guards: list[str] = []
        if profile.detected_ca_bundle:
            sec_guards.append(
                f"Corporate TLS CA bundle detected (`{profile.detected_ca_bundle}`)"
            )
        if profile.detected_proxy:
            sec_guards.append(
                f"Corporate proxy detected (`{_redact_inline_creds(profile.detected_proxy)}`)"
            )
        if profile.detected_pip_index_url:
            sec_guards.append(
                f"Internal Python package index detected (`{_redact_inline_creds(profile.detected_pip_index_url)}`)"
            )
        if sec_guards:
            lines.append(f"- **Corporate Network & Package Guardrails:** {'; '.join(sec_guards)}.")
            lines.append(
                "  - **NEVER** disable TLS verification (`verify=False`, `NODE_TLS_REJECT_UNAUTHORIZED=0`), "
                "bypass proxies, or pull unapproved packages from outside the configured index."
            )
    else:
        lines.append("## Enterprise Environment Adaptation")
        lines.append("")
        if offline_only:
            lines.append(
                "- **LLM Posture:** `STRATASHIFT_OFFLINE_ONLY=1` — the coding agent acts as the sole LLM; "
                "StrataShift executes deterministically with zero external LLM API calls."
            )
        lines.append(
            "- Run `stratashift init-agent --probe` (or `--from-probe probe_report.json`) to stamp "
            "auto-detected Databricks, scheduler, Git/CI, TLS proxy, and parity-engine guardrails into this file."
        )

    if catalog:
        lines.append(f"- **Default Target Unity Catalog:** `{catalog}`")

    if legacy_paths:
        lines.append("")
        lines.append("## Legacy Workspace Boundary (Do Not Anchor)")
        lines.append("")
        lines.append(
            "This workspace contains earlier internal migration scripts/tools. Treat the following paths as "
            "**read-only historical reference only**:"
        )
        for lp in legacy_paths:
            lines.append(f"- `{lp}`")
        lines.append("")
        lines.append(
            "**Hard rule:** Do NOT reuse legacy custom parsers, ad-hoc pandas/Spark diff scripts, or boilerplate "
            "transpilers from those paths for new migrations. Always run the corresponding `stratashift` CLI command "
            "first unless the human explicitly asks you to inspect a legacy script for business-rule context."
        )

    return "\n".join(lines)


def render_universal_rules(
    *,
    profile: EnvironmentProfile | None = None,
    offline_only: bool = True,
    catalog: str | None = None,
    legacy_paths: list[str] | None = None,
    include_header: bool = True,
) -> str:
    """Render the complete two-layer StrataShift operating guide for a coding agent."""
    overlay = _render_environment_overlay(
        profile,
        offline_only=offline_only,
        catalog=catalog,
        legacy_paths=legacy_paths or [],
    )
    offline_env_hint = (
        "Set `STRATASHIFT_OFFLINE_ONLY=1` (or pass `--no-llm`) so StrataShift never makes separate "
        "outbound LLM calls while you act as the sole coding-agent quarterback."
        if offline_only
        else "Use your organization's approved VPC LLM endpoint (configured via `stratashift probe`), "
        "or set `STRATASHIFT_OFFLINE_ONLY=1` when you want zero outbound calls from StrataShift."
    )

    header = (
        f"# StrataShift Operating Rules (v{__version__})\n\n"
        if include_header
        else ""
    )

    return f"""{header}**Golden Rule:** Success is measured strictly by **100% verified data parity on the actual target PySpark/SQL code** — never by code that merely compiles or looks plausible.

## 1. Three-Way Operating Model (Human + Coding Agent + StrataShift)

| Role | Owns | Must NOT Do |
|---|---|---|
| **StrataShift CLI (`stratashift`)** | Deterministic SAS/EGP discovery, Wave -1 external source cataloging, dead-code pruning, `$0` pre-compilation, mixed-estate crosswalk state, 3-tier SHA-256 & statistical parity proof, reviewable UC `GRANT` DDL, UAT packs, and compliance dossiers. | Never auto-executes production `GRANT`s or bypasses human waivers. |
| **Coding Agent (Quarterback)** | Running `stratashift` commands in order, translating complex Tier-B/C SAS blocks left after `precompile`, diagnosing failing `ParityCertificate` diffs, applying surgical fixes using `stratashift.compat.pyspark_sas`, and wiring jobs into Databricks/Git. | Never hand-roll parsers, lineage trackers, or diff scripts that `stratashift` already provides; never mark a unit complete without a passing certificate or signed waiver. |
| **Human Owner** | Approving Wave -1 root-source ownership, signing `parity_waivers.yaml` for genuine legacy SAS bugs, reviewing generated UC `GRANT` DDL, and signing off UAT packs with process owners. | Never forced to audit raw code diffs without a parity certificate. |

> **LLM Boundary:** {offline_env_hint}

---

## 2. Anti-Anchoring Override Table (Never Re-Implement StrataShift)

Before writing custom Python/SQL helper scripts, check this table and call `stratashift` instead:

| If you are tempted to... | Run this `stratashift` command instead |
|---|---|
| Write a custom SAS regex parser or dependency mapper | `stratashift discover <dir> --html-out discovery.html` |
| Inventory Oracle/Teradata/DB2/`INFILE`/UNC/Excel sources manually | `stratashift sources init <dir> --out-yaml sources.yaml` |
| Manually check which SAS scripts are dead or duplicated | `stratashift prune <dir> --run-log <telemetry.csv> --out-dir ./prune_out` |
| Expand dynamic `%MACRO` / `CALL EXECUTE` by guessing | `stratashift mprint expand <dir> --logs-dir <logs> --out-dir ./expanded` |
| Translate a clean SAS script from scratch | `stratashift precompile <dir> --out-dir ./precompiled` first, then edit only flagged complex blocks |
| Write a custom pandas / DuckDB / PySpark diff script | `stratashift verify <legacy> <target> --keys <k1,k2>` (local) or `stratashift verify-uc <leg_tbl> <tgt_tbl> --keys <k1,k2>` (zero-egress Databricks SQL) |
| Judge ML / statistical PROC outputs by eye | `stratashift verify-stat <sas_out> <dbx_out> --proc-family "PROC LOGISTIC" --score-column <col>` |
| Maintain an ad-hoc spreadsheet of migrated tables & cutover state | `stratashift registry ...` and `stratashift shadow ...` (durable SQLite WAL control plane) |
| Hardcode `\\\\server\\share` or `H:\\` network-drive paths | `stratashift excel-bridge <dir>` or `stratashift notebook convert <file>` (individual self-service mode) |
| Convert AutoSys / Control-M / Task Scheduler / Cron jobs by hand | `stratashift schedule bridge <export_file> --mode both --out-dir ./schedule_out` |
| Draft UC table permissions or owner UAT emails by hand | `stratashift registry grants ...` (reviewable DDL) and `stratashift uat-pack ...` |

---

## 3. Standard 4-Stage Workflow

1. **Stage 1 — Assess & Triage (Zero Code Written Yet):**
   - Run `stratashift probe` (once per environment), `stratashift discover <dir> --html-out discovery.html`, and `stratashift sources init <dir> --out-yaml sources.yaml`.
   - If runtime telemetry is available, run `stratashift prune` to retire dead/duplicate scope before converting.
   - Present the wave order, Tier A/B/C breakdown, and Wave -1 root-source blockers to the human before writing target code.
2. **Stage 2 — Convert (`$0` Pre-Compile First, Surgical Agent Second):**
   - Run `stratashift precompile <dir> --out-dir ./precompiled` first.
   - For units that need agent engineering (Tier B/C or unsupported constructs), check the crosswalk (`stratashift registry`) for already-migrated upstream Unity Catalog tables and import verified helpers from `stratashift.compat.pyspark_sas`.
   - For private analyst `.sas` / `.egp` workflows on personal drives, use `stratashift notebook convert` (or `stratashift.notebook.convert_sas` / `convert_egp`) with `--table-map` for custom unmapped tables.
3. **Stage 3 — Prove Parity (Diff-Driven Self-Healing Loop):**
   - Run `stratashift verify` (local CSV/Parquet/SAS7BDAT), `stratashift verify-uc` (zero-egress Databricks SQL pushdown), or `stratashift verify-stat` (Tier-C statistical models).
   - If parity fails, diagnose directly from the structured certificate diff, apply a targeted fix, and re-run until `PASS`.
   - **Never silently alter tolerances or hide genuine legacy SAS bugs** — propose a signed entry in `configs/parity_waivers.yaml` (`waiver_id`, `dataset_name`, `column`/`key_values`, `reason`, `approver`, `ticket_id`) for human approval.
4. **Stage 4 — Govern & Hand Off:**
   - Generate reviewable IAM-group Unity Catalog `GRANT` DDL via `stratashift registry grants` (never auto-execute).
   - Generate an owner-scoped UAT Sign-Off & Self-Reproducibility Pack via `stratashift uat-pack` and (when audited) a compliance bundle via `stratashift dossier`.

---

## 4. Non-Negotiable SAS → Databricks Semantic Invariants

- **Missing values (`.` / `._` / `.A`–`.Z`):** Sort *less than* `-inf` in SAS; `WHERE x < 0` in SAS **includes** missing values, and `SUM(a, b)` ignores `.`. Guard Spark inequalities with `isNull()` / `coalesce()`.
- **`PROC SORT NODUPKEY`:** Keeps the **first** row per BY-key after the full sort order → use `Window.partitionBy(...).orderBy(...)` + `row_number() == 1` (never nondeterministic `dropDuplicates()`).
- **`DATA` step `MERGE`:** Honor `IN=` flags (left/inner/full join) and remember later datasets overwrite shared non-BY columns; inspect SAS `.log` for repeat-BY many-to-many warnings.
- **`RETAIN` + `FIRST.` / `LAST.`:** Translate stateful BY-group accumulators to explicit Spark Window functions or grouped aggregations.
- **Dates, strings & precision:** SAS epoch is `1960-01-01`; `INTCK('MONTH', a, b)` counts calendar month boundaries; preserve 18+ digit IDs and leading-zero codes (ZIP/NDC/account IDs) as strings (never float64); decode legacy Windows-1252/Latin-1 SAS files safely.
- **Zero Production PII/PHI Egress:** Inspect schemas, hazard codes, statistical profiles, and sanitized edge-case samples only; execute production comparisons inside the Databricks VPC via `stratashift verify-uc`.

---

{overlay}
"""


def _render_claude_commands(offline_only: bool) -> dict[str, str]:
    """Generate the 4 Claude Code slash commands for `.claude/commands/`."""
    env_prefix = "STRATASHIFT_OFFLINE_ONLY=1 " if offline_only else ""
    return {
        "stratashift-start.md": f"""---
description: Assess a SAS estate with StrataShift (probe, discover, Wave -1 sources, optional prune) before writing any code.
argument-hint: <sas_source_dir> [--run-log <telemetry.csv>] [--ownership <ownership.yaml>]
---

You are starting a SAS → Databricks migration engagement as the quarterback for **StrataShift**.

**Strict discipline:** Do NOT write custom parsers, lineage scripts, or target PySpark/SQL code in this step. Use `stratashift` deterministically first.

Target arguments: `$ARGUMENTS`

Execute these steps in order:
1. Verify `stratashift` is installed (`{env_prefix}stratashift version`).
2. Run `{env_prefix}stratashift discover <source_dir> --out wave_plan.json --html-out discovery.html`.
3. Run `{env_prefix}stratashift sources init <source_dir> --out-yaml sources.yaml` to catalog Wave -1 external root sources (Oracle, Teradata, DB2, UNC/Excel, owner-only drives).
4. If a `--run-log` was provided, run `{env_prefix}stratashift prune <source_dir> --run-log <run_log> --out-dir ./prune_out` to identify dead/duplicate scope before converting.
5. If an `--ownership` overlay was provided, run `{env_prefix}stratashift actions <source_dir> --ownership <ownership> --out-dir ./actions_out`.
6. Present a concise executive summary to the human:
   - Total units, wave count, and Tier A / B / C breakdown
   - Top semantic hazards and Wave -1 root-source blockers
   - Recommended first wave to convert
   - **STOP and ask the human to confirm the target wave/unit before running `/stratashift-convert`.**
""",
        "stratashift-convert.md": f"""---
description: Convert a SAS script, folder, or .egp project using StrataShift ($0 precompile first, then surgical PySpark/SQL).
argument-hint: <sas_file_or_dir_or_egp> [--catalog <uc_catalog>] [--schema <uc_schema>]
---

You are converting SAS logic to Databricks PySpark/SQL under **StrataShift** governance.

Target arguments: `$ARGUMENTS`

Execute these steps in order:
1. **Check existing crosswalk first:** If `.stratashift/state.db` exists, inspect already-migrated Unity Catalog tables via `{env_prefix}stratashift registry status --state-db .stratashift/state.db` so downstream units bind to certified UC tables rather than duplicating upstream work.
2. **Run `$0` deterministic pre-compilation first:**
   - For `.sas` directories/scripts: run `{env_prefix}stratashift precompile <target> --out-dir ./precompiled` and inspect which units compiled deterministically (`$0`) vs. which constructs require engineering.
   - For private analyst `.egp` or single-file notebooks: use `{env_prefix}stratashift notebook convert <file> --out-dir ./notebook_out` (with `--table-map` for any custom unmapped source tables).
   - If dynamic macros (`%MACRO` / `CALL EXECUTE`) block static analysis and SAS `.log` files exist, run `{env_prefix}stratashift mprint expand <dir> --logs-dir <logs> --out-dir ./expanded` before translating.
3. **Surgically complete remaining Tier-B / Tier-C blocks:**
   - Start from the precompiled skeleton whenever available — do NOT rewrite clean mechanical code from scratch.
   - Import verified helpers from `stratashift.compat.pyspark_sas` rather than hand-rolling SAS date/missing/dedupe logic.
   - Check every SAS semantic invariant (missing `.` < `-inf`, `NODUPKEY` window dedupe, `MERGE` `IN=` & overwrites, `RETAIN`/`FIRST.`/`LAST.`, 18-digit ID / leading-zero string preservation).
4. **Never declare victory yet:** Tell the human what was precompiled vs. engineered and prompt to run `/stratashift-verify` next.
""",
        "stratashift-verify.md": f"""---
description: Prove 3-tier SHA-256, zero-egress Unity Catalog, or Tier-C statistical parity and run diff-driven repair.
argument-hint: <legacy_file_or_uc_table> <target_file_or_uc_table> --keys <k1,k2> [--stat]
---

You are verifying SAS → Databricks data parity using **StrataShift's** authoritative parity engine.

**Strict discipline:** NEVER write a custom pandas/Spark comparison script and NEVER silently loosen tolerances.

Target arguments: `$ARGUMENTS`

Execute these steps:
1. Choose the matching StrataShift parity command:
   - **Local files (`.csv`, `.parquet`, `.sas7bdat`, `.xpt`, `.tsv`, `.jsonl`):**
     `{env_prefix}stratashift verify <legacy> <target> --keys <k1,k2> --out parity_cert.json`
   - **Real Databricks Unity Catalog tables (zero data egress):**
     `{env_prefix}stratashift verify-uc <legacy_cat.sch.tbl> <target_cat.sch.tbl> --keys <k1,k2> --out parity_cert_uc.json`
     (or `{env_prefix}stratashift spark-parity-sql ...` if generating SQL for manual execution)
   - **Tier-C statistical / ML PROCs (`PROC LOGISTIC`, `MIXED`, `GLM`, etc.):**
     `{env_prefix}stratashift verify-stat <legacy> <target> --proc-family "<PROC>" --score-column <col> --out stat_cert.json`
2. Inspect the emitted JSON `ParityCertificate` (SHA-256 digest, row-count delta, schema diff, mismatched cell counts, and diagnostic summary).
3. **If FAIL:**
   - Diagnose the exact SAS semantic mismatch from the certificate diagnostics.
   - Fix the target PySpark/SQL code and re-run the exact same `stratashift verify*` command until `PASS`.
   - If the mismatch is a **genuine legacy SAS bug** (e.g., silent `LENGTH` truncation or undefined `NODUPKEY` tie-breaker), do NOT silently diverge — draft a signed waiver entry for `configs/parity_waivers.yaml` and ask the human to approve it.
4. **If PASS:** Summarize the certificate ID, SHA-256 hash, row/cell counts, and suggest `/stratashift-handoff` when the wave or cohort is ready for process-owner UAT.
""",
        "stratashift-handoff.md": f"""---
description: Generate reviewable UC GRANT DDL, Process-Owner UAT Sign-Off Pack, and Regulatory Compliance Dossier.
argument-hint: [--state-db .stratashift/state.db] [--ownership ownership.yaml] [--owner <email>] [--framework SR_11_7]
---

You are preparing a governed enterprise handoff for **StrataShift** using verified artifacts from the SQLite StateStore.

Target arguments: `$ARGUMENTS`

Execute these steps:
1. **Reviewable Unity Catalog Access DDL (Never Auto-Execute):**
   - If an ownership overlay is available, run:
     `{env_prefix}stratashift registry grants --ownership <ownership.yaml> --state-db <state_db> --out uc_grants.sql`
   - Present the generated `GRANT` statements for IAM/platform admin review; do NOT execute `GRANT` statements automatically.
2. **Process-Owner UAT Sign-Off & Self-Reproducibility Pack:**
   - Run `{env_prefix}stratashift uat-pack --state-db <state_db> --out-dir ./uat_pack` (filtering by `--owner`, `--cohort`, `--unit`, or `--table` when provided).
   - Highlight the clickable UAT HTML portal, copyable `reproduce_in_databricks.sql`, local reproduction scripts, and `uat_signoff.yaml`.
3. **Regulatory Compliance Dossier (when requested or audited):**
   - Run `{env_prefix}stratashift dossier --state-db <state_db> --framework <SR_11_7|SOX_404|FDA_21_CFR_11|INTERNAL_AUDIT> --out-dir ./compliance_dossier`
4. **Scheduler Bridge (if schedule exports exist):**
   - Remind the human they can emit Serverless DABs and/or external scheduler coexistence wrappers via `{env_prefix}stratashift schedule bridge <schedule_file> --mode both`.
5. Deliver a concise handoff summary listing exact output file paths for the human owner.
""",
    }


def _compute_fenced_content(path: Path, body: str) -> str:
    """Compute idempotent fenced StrataShift content without modifying disk."""
    fenced = f"{BEGIN_MARKER}\n{body.rstrip()}\n{END_MARKER}\n"
    if not path.exists():
        return fenced

    existing = path.read_text(encoding="utf-8", errors="replace")
    if BEGIN_MARKER in existing and END_MARKER in existing:
        pattern = re.compile(
            re.escape(BEGIN_MARKER) + r".*?" + re.escape(END_MARKER) + r"\n?",
            flags=re.DOTALL,
        )
        return pattern.sub(lambda _m: fenced, existing, count=1)
    sep = "\n\n---\n\n" if existing.strip() else ""
    return existing.rstrip() + sep + fenced


def _compute_merged_mcp_json(mcp_path: Path, *, offline_only: bool) -> str:
    """Compute safely merged `.mcp.json` content containing `stratashift` without modifying disk."""
    data: dict[str, Any] = {}
    if mcp_path.exists():
        try:
            loaded = json.loads(mcp_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                data = loaded
        except (OSError, json.JSONDecodeError):
            data = {}

    servers = data.get("mcpServers")
    if not isinstance(servers, dict):
        servers = {}
        data["mcpServers"] = servers

    env_block: dict[str, str] = {"PYTHONUNBUFFERED": "1"}
    if offline_only:
        env_block["STRATASHIFT_OFFLINE_ONLY"] = "1"

    servers["stratashift"] = {
        "command": "stratashift",
        "args": ["mcp-serve"],
        "env": env_block,
    }
    return json.dumps(data, indent=2) + "\n"


def _build_unified_diff(path: Path, new_content: str, *, root: Path) -> str:
    rel = str(path.resolve().relative_to(root.resolve())).replace("\\", "/")
    old_lines = (
        path.read_text(encoding="utf-8", errors="replace").splitlines(keepends=True)
        if path.exists()
        else []
    )
    new_lines = new_content.splitlines(keepends=True)
    diff = difflib.unified_diff(
        old_lines,
        new_lines,
        fromfile=f"a/{rel}" if path.exists() else "/dev/null",
        tofile=f"b/{rel}",
        n=2,
    )
    return "".join(diff)


def _render_admin_snippet(
    *,
    agent: AgentTarget,
    include_mcp: bool,
    offline_only: bool,
    legacy_paths: list[str],
    probe_adapted: bool,
) -> str:
    """Produce a concise copy-paste command/config snippet for managed-enterprise admins."""
    flags = [f"--agent {agent.value}", "--apply"]
    if probe_adapted:
        flags.append("--probe")
    if not offline_only:
        flags.append("--allow-llm")
    if legacy_paths:
        flags.append(f"--legacy-paths {','.join(legacy_paths)}")
    if include_mcp:
        flags.append("--mcp")
    cmd = f"stratashift init-agent {' '.join(flags)}"
    lines = [
        "# Managed Enterprise Admin Snippet (project-level files only; touches NO agent settings/permissions)",
        cmd,
    ]
    if include_mcp:
        env_part = ',\n          "STRATASHIFT_OFFLINE_ONLY": "1"' if offline_only else ""
        lines.extend(
            [
                "",
                "# Optional project .mcp.json entry (review & commit via PR):",
                '{',
                '  "mcpServers": {',
                '    "stratashift": {',
                '      "command": "stratashift",',
                '      "args": ["mcp-serve"],',
                '      "env": {',
                f'        "PYTHONUNBUFFERED": "1"{env_part}',
                '      }',
                '    }',
                '  }',
                '}',
            ]
        )
    return "\n".join(lines)


def generate_agent_onboarding(
    target_dir: Path,
    *,
    agent: AgentTarget = AgentTarget.CLAUDE,
    profile: EnvironmentProfile | None = None,
    offline_only: bool = True,
    catalog: str | None = None,
    legacy_paths: list[str] | None = None,
    include_mcp: bool = False,
    dry_run: bool = False,
) -> AgentInitResult:
    """Plan (and when `dry_run=False`, write) non-destructive project-level StrataShift rules & commands.

    Strictly project-level only: never touches user/global agent settings or permission files.
    """
    root = Path(target_dir).resolve()
    if not dry_run:
        root.mkdir(parents=True, exist_ok=True)
    cleaned_legacy = [p.strip() for p in (legacy_paths or []) if p.strip()]

    rules_body = render_universal_rules(
        profile=profile,
        offline_only=offline_only,
        catalog=catalog,
        legacy_paths=cleaned_legacy,
        include_header=True,
    )

    planned: list[tuple[Path, str]] = []
    targets: set[AgentTarget] = (
        {AgentTarget.CLAUDE, AgentTarget.CURSOR, AgentTarget.COPILOT, AgentTarget.AGENTS}
        if agent == AgentTarget.ALL
        else {agent}
    )

    if AgentTarget.CLAUDE in targets:
        planned.append((root / ".claude" / "rules" / "stratashift.md", rules_body))
        cmd_dir = root / ".claude" / "commands"
        for fname, content in _render_claude_commands(offline_only=offline_only).items():
            planned.append((cmd_dir / fname, content))

    if AgentTarget.CURSOR in targets:
        frontmatter = (
            "---\n"
            "description: StrataShift deterministic SAS-to-Databricks migration & parity verification rules\n"
            "alwaysApply: true\n"
            "---\n\n"
        )
        planned.append((root / ".cursor" / "rules" / "stratashift.mdc", frontmatter + rules_body))

    if AgentTarget.COPILOT in targets:
        frontmatter = (
            "---\n"
            'applyTo: "**"\n'
            "---\n\n"
        )
        planned.append(
            (root / ".github" / "instructions" / "stratashift.instructions.md", frontmatter + rules_body)
        )

    if AgentTarget.AGENTS in targets:
        agents_file = root / "AGENTS.md"
        planned.append((agents_file, _compute_fenced_content(agents_file, rules_body)))

    mcp_configured = False
    if include_mcp:
        mcp_path = root / ".mcp.json"
        planned.append((mcp_path, _compute_merged_mcp_json(mcp_path, offline_only=offline_only)))
        mcp_configured = not dry_run

    planned_files: list[str] = []
    planned_diffs: dict[str, str] = {}
    written: list[str] = []

    for dest, new_content in planned:
        _assert_project_only_path(root, dest)
        rel_key = str(dest.resolve().relative_to(root)).replace("\\", "/")
        planned_files.append(str(dest))
        planned_diffs[rel_key] = _build_unified_diff(dest, new_content, root=root)
        if not dry_run:
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(new_content, encoding="utf-8")
            written.append(str(dest))

    admin_snippet = _render_admin_snippet(
        agent=agent,
        include_mcp=include_mcp,
        offline_only=offline_only,
        legacy_paths=cleaned_legacy,
        probe_adapted=profile is not None,
    )

    next_steps: list[str] = []
    if dry_run:
        next_steps.append("Dry-run only: no files were written. Re-run with --apply to write project-level files.")
        next_steps.append("Or hand the printed Admin Snippet to your enterprise repo maintainer / PR workflow.")
    else:
        if AgentTarget.CLAUDE in targets:
            next_steps.append(
                "Launch Claude Code in this directory and run: /stratashift-start <path_to_sas_folder>"
            )
            next_steps.append(
                "Your existing CLAUDE.md and agent settings/permissions were left untouched."
            )
        if AgentTarget.CURSOR in targets:
            next_steps.append(
                "Open this directory in Cursor — .cursor/rules/stratashift.mdc applies automatically."
            )
        if AgentTarget.COPILOT in targets:
            next_steps.append(
                "GitHub Copilot auto-loads .github/instructions/stratashift.instructions.md."
            )
        if AgentTarget.AGENTS in targets:
            next_steps.append(
                "Generic AGENTS.md coding agents (Codex, Antigravity, etc.) will pick up the fenced StrataShift section."
            )
    if profile is None:
        next_steps.append(
            "Re-run with --probe anytime to stamp live Databricks, scheduler, proxy, and Git/CI guardrails."
        )

    return AgentInitResult(
        target_dir=str(root),
        agent=agent,
        dry_run=dry_run,
        probe_adapted=profile is not None,
        offline_only=offline_only,
        legacy_paths=cleaned_legacy,
        files_written=written,
        planned_files=planned_files,
        planned_diffs=planned_diffs,
        admin_snippet=admin_snippet,
        mcp_configured=mcp_configured,
        next_steps=next_steps,
    )
