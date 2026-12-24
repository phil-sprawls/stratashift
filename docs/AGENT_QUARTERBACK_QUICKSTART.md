# Human + Coding Agent Quarterback Quickstart

When you pair a **human migration lead** with an **approved coding agent** (Claude Code, Cursor, GitHub Copilot, Codex, or Antigravity) inside an enterprise workspace, the biggest failure mode is **tool anchoring**: the coding agent sees older scripts in your repo and tries to hand-roll custom SAS parsers, custom pandas/Spark diff scripts, or boilerplate translations from scratch.

StrataShift solves this with a **two-layer onboarding command (`stratashift init-agent`)** that keeps the open-source core 100% vendor-neutral while auto-adapting to *your* enterprise environment via `stratashift probe`.

---

## Step 1: Install & Auto-Adapt to Your Enterprise Workspace (60 Seconds)

Run once in the root of your enterprise migration repository:

```bash
# 1. Install from PyPI (or your internal Artifactory mirror)
pip install "stratashift[parity,sas]"

# 2. (Optional) Probe your enterprise environment once (read-only)
stratashift probe --interactive --out-config migration.adapted.yaml --json-out probe_report.json

# 3. Scaffold non-destructive, probe-adapted rules + slash commands for your coding agent
#    Pass --legacy-paths if your repo has older internal migration tools you don't want the agent anchoring on.
stratashift init-agent \
  --agent claude \
  --from-probe probe_report.json \
  --legacy-paths ./old_migrator,./scripts/legacy_sas_parser \
  --mcp
```

> **Other coding agents:** Swap `--agent claude` for `--agent cursor`, `--agent copilot`, `--agent agents`, or `--agent all`.
> **Non-destructive guarantee:** Your existing `CLAUDE.md` is **never overwritten** (Claude Code automatically loads `.claude/rules/stratashift.md` and `.claude/commands/stratashift-*.md`), and `.mcp.json` is safely merged without removing existing MCP servers.

---

## Step 2: How Work Is Divided (Why This Breaks Through)

| Layer | Who Owns It | Why It Matters |
|---|---|---|
| **Deterministic Engine** | `stratashift` CLI (`STRATASHIFT_OFFLINE_ONLY=1`) | Zero hallucination on discovery, Wave -1 root sources, dead-code pruning, `$0` mechanical pre-compilation, crosswalk state, 3-tier SHA-256 & statistical parity, reviewable `GRANT` DDL, and UAT packs. |
| **Quarterback Reasoning** | Your Coding Agent (Claude Code / Cursor / etc.) | Interprets StrataShift reports, surgically translates only complex Tier-B/C SAS blocks, fixes parity drift directly from JSON diff certificates, and integrates into your Git/Databricks workflow. |
| **Governance Gates** | Human Migration Lead / Process Owner | Approves Wave -1 source ownership, signs `parity_waivers.yaml` for genuine legacy SAS bugs, reviews UC `GRANT` SQL, and signs off UAT packs. |

---

## Step 3: Your First 4 Prompts in Claude Code

Once `stratashift init-agent` has run, open Claude Code in that workspace and drive the full migration lifecycle with four built-in slash commands:

1. **Assess before writing a single line of code:**
   ```text
   /stratashift-start ./sas_estate --run-log ./scheduler_runs.csv
   ```
   Claude Code runs `discover`, `sources init`, and `prune`, then stops with a Wave Plan and Wave -1 blocker summary for your sign-off.

2. **Convert (`$0` deterministic pre-compile first, surgical engineering second):**
   ```text
   /stratashift-convert ./sas_estate/wave_0/monthly_rates.sas --catalog corp_prod --schema silver_finance
   ```
   Claude Code checks the `registry` crosswalk, runs `precompile` first, and only engineers the remaining complex blocks using `stratashift.compat.pyspark_sas`.

3. **Prove parity (never "looks good to me"):**
   ```text
   /stratashift-verify ./baselines/monthly_rates.sas7bdat ./outputs/monthly_rates.parquet --keys account_id,as_of_date
   ```
   *(For real Databricks tables, pass Unity Catalog 3-part names to trigger zero-egress `verify-uc` pushdown; add `--stat` for Tier-C `PROC LOGISTIC`/`MIXED` outputs.)*

4. **Generate process-owner UAT & governance handoff:**
   ```text
   /stratashift-handoff --state-db .stratashift/state.db --ownership ./ownership.yaml --owner finance-lead@corp.example
   ```
   Emits reviewable IAM-group Unity Catalog `GRANT` DDL, a self-reproducible HTML + Databricks SQL UAT Pack, and (optionally) a regulator-ready Compliance Dossier.

---

## Re-Adapting When Your Environment Changes

Whenever you move to a new Databricks workspace, change schedulers, or add an internal wheelhouse, simply re-run:

```bash
stratashift init-agent --agent claude --probe
```

StrataShift idempotently refreshes only its own rule files and detected-environment overlay without touching your repo's custom instructions.
