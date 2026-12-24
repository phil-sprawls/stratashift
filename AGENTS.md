# AGENTS.md — StrataShift Operating Guide for AI Coding Agents

StrataShift is a **deterministic SAS → Databricks migration, mixed-estate control plane, and 3-tier parity-verification engine** designed to be quarterbacked by any approved coding agent (Claude Code, Cursor, GitHub Copilot, Codex, Antigravity, or custom enterprise agents).

**Golden Rule:** Success is measured strictly by **100% verified data parity on the actual target PySpark/SQL code** — never by code that merely compiles.

> **Install StrataShift guardrails into any enterprise repository (non-destructive, probe-adaptive):**
> ```bash
> stratashift init-agent --agent <claude|cursor|copilot|agents|all> --probe
> ```

---

## 1. Anti-Anchoring Rule: Never Re-Implement What StrataShift Computes

- **Discovery & Wave -1 Roots:** Run `stratashift discover` and `stratashift sources init` — never hand-roll SAS regex parsers.
- **Dead-Code Pruning & Dynamic Macros:** Run `stratashift prune` and `stratashift mprint expand` before translating.
- **Conversion:** Always run `stratashift precompile` first for `$0`-token deterministic PySpark, then surgically engineer only flagged Tier-B/C constructs using verified helpers in `stratashift.compat.pyspark_sas`.
- **Parity Proof:** Always verify with `stratashift verify` (local DuckDB), `stratashift verify-uc` (zero-egress Databricks SQL pushdown), or `stratashift verify-stat` (Tier-C statistical parity) — never write ad-hoc pandas/Spark diff scripts.
- **Governance & Handoff:** Track state in `stratashift registry` / `stratashift shadow`, emit reviewable IAM-group `GRANT` DDL via `stratashift registry grants`, and generate owner UAT packs via `stratashift uat-pack` and regulatory bundles via `stratashift dossier`.
- **Private Analyst Workflows:** Use `stratashift notebook convert` (or `stratashift.notebook.convert_sas` / `convert_egp`) with `--table-map` for personal-drive `.sas`/`.egp` files.

---

## 2. Core CLI Workflow (Prefer CLI First; Optional 19-Tool MCP via `stratashift mcp-serve`)

```bash
# 0. Probe enterprise environment & generate agent-native guardrails
stratashift probe --interactive --out-config migration.adapted.yaml --json-out probe_report.json
stratashift init-agent --agent all --from-probe probe_report.json

# 1. Discover, catalog Wave -1 root sources & prune dead/duplicate scope (Zero-LLM)
stratashift discover <source_dir> --project <name> --out wave_plan.json --html-out discovery.html
stratashift sources init <source_dir> --out-yaml sources.yaml
stratashift prune <source_dir> --run-log <telemetry.csv> --out-dir ./prune_out

# 2. Pre-compile mechanical SAS ($0 tokens) or bridge Excel/schedulers
stratashift precompile <source_dir> --out-dir ./precompiled
stratashift excel-bridge <source_dir> --out-dir ./excel_bridge --catalog <uc_catalog>
stratashift schedule bridge <schedule_export> --mode both --out-dir ./schedule_out

# 3. Prove parity (Local DuckDB, Zero-Egress UC Pushdown, or Tier-C Statistical)
stratashift verify <legacy_file> <target_file> --keys <k1,k2> --waivers configs/parity_waivers.yaml --out cert.json
stratashift verify-uc <legacy_cat.sch.tbl> <target_cat.sch.tbl> --keys <k1,k2> --out cert_uc.json
stratashift verify-stat <sas_scores.csv> <dbx_scores.csv> --proc-family "PROC LOGISTIC" --score-column <col>

# 4. Generate reviewable UC GRANT DDL, Process-Owner UAT Pack & Compliance Dossier
stratashift registry grants --ownership configs/ownership.yaml --state-db .stratashift/state.db --out uc_grants.sql
stratashift uat-pack --state-db .stratashift/state.db --ownership configs/ownership.yaml --owner <email> --out-dir ./uat_pack
stratashift dossier --state-db .stratashift/state.db --framework SR_11_7 --out-dir ./compliance_dossier
```

---

## 3. Architectural & Security Guardrails

1. **Zero-LLM Deterministic Spine:** Set `STRATASHIFT_OFFLINE_ONLY=1` (or `--no-llm`) when the coding agent acts as the sole approved LLM.
2. **Never Ship Raw Production PII/PHI to LLMs:** Inspect schemas, hazard codes, statistical profiles, and sanitized edge-case samples only; execute real table comparisons inside Databricks via `stratashift verify-uc`.
3. **Respect Corporate TLS / Proxy / Internal Indexes:** Never disable SSL verification (`verify=False`) or bypass detected corporate proxies or package mirrors.
4. **Govern Fix-Forward Changes Explicitly:** Default to exact parity; record genuine legacy SAS bugs as signed entries in `configs/parity_waivers.yaml` rather than silently diverging.
5. **Respect Triage Tiers:**
   - `tier_a_autonomous`: Clean SQL/DATA/PROC ETL → pre-compile first, certify in parallel waves.
   - `tier_b_reengineer`: Monoliths, `CALL EXECUTE`, `DECLARE HASH`/`POINT=`, repeat-BY `MERGE`, or UNC Excel I/O → run `mprint expand` / decompose into Bronze/Silver/Gold stages.
   - `tier_c_replace`: Statistical/OR PROCs (`PROC LOGISTIC`/`MIXED`/`OPTMODEL`) or OS shellouts → replace with Databricks ML Runtime or Workflows and certify with `stratashift verify-stat`.
