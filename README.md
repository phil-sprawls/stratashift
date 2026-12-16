# StrataShift

**Open-source, model-agnostic SAS → Databricks Migration & Auditable Data Parity Engine** — built on a **100% deterministic discovery, triage, and 3-tier verification spine**, paired with **pluggable AI orchestration** (Gemini, Claude, OpenAI, or any corporate AI gateway) and **SHA-256 Data Parity Certificates**.

> **Zero-LLM Day-1 Value:** Run `stratashift discover`, `stratashift excel-bridge`, `stratashift verify`, and `stratashift verify-uc` immediately in locked-down enterprise environments with **zero API keys and zero data egress**. When you are ready to accelerate code translation, plug in your existing coding agent (Antigravity, Claude Code, Cursor via CLI/MCP) or corporate LLM gateway.

---

## Why StrataShift?

Enterprise SAS-to-Databricks migrations stall on three bottlenecks that neither generic ETL tools nor raw coding agents solve alone:

1. **Messy Legacy Estate Reality:** Real SAS estates are tangled with `.egp` Enterprise Guide projects, dynamic `CALL EXECUTE` macros, `.log` runtime anomalies, and hardcoded `\\server\share\*.xlsx` network-drive Excel sprawl.
2. **Silent SAS → Spark Semantic Drift:** Code that compiles in PySpark frequently produces wrong numbers due to SAS-specific semantics (numeric `.` missing-value sort order `< -inf`, `PROC SORT NODUPKEY` first-row guarantees, `DATA` step `MERGE` column overwrites, `RETAIN`/`FIRST.`/`LAST.`, and `INTCK`/`INTNX` calendar boundaries).
3. **Auditable Cutover Proof:** Regulated teams (healthcare/PBM, banking, insurance, pharma) require deterministic, zero-egress proof that every table matches legacy outputs—plus signed governance waivers when intentionally fixing legacy SAS bugs forward.

### Architecture: Deterministic Spine + Verified Primitives + Self-Healing LLM Loop

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│                 1. 100% DETERMINISTIC DISCOVERY & TRIAGE                     │
│  • Static .sas / .egp / .log parser, lineage DAG & parallel wave planner     │
│  • Tier A (autonomous) / Tier B (re-engineer) / Tier C (ML/workflow replace) │
│  • 10+ SAS→Spark semantic hazard detectors + UNC/Excel → UC Volume bridge    │
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│      2. VERIFIED PRIMITIVES + PLUGGABLE AI SELF-HEALING TRANSLATION          │
│  • Deterministic PySpark `sas_compat` primitives (INTCK/INTNX, NODUPKEY,     │
│    SAS missing guards, PROC FORMAT maps) + Serverless Databricks Asset Bundle│
│  • Pluggable AI layer: Gemini API, Anthropic/OpenAI Enterprise AI Gateways,  │
│    or your existing coding agent (Antigravity / Claude Code / Cursor CLI/MCP)│
└──────────────────────────────────────┬───────────────────────────────────────┘
                                       │
                                       ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│              3. 100% DETERMINISTIC 3-TIER PARITY PROOF ENGINE                │
│  • Tier 1: Schema & Data Type Compatibility                                  │
│  • Tier 2: Volume & Statistical Aggregates (DuckDB local / Spark SQL in UC)  │
│  • Tier 3: Key-Aligned Row/Cell Reconciliation + Signed Governance Waivers   │
│  • Output: Cryptographically Sealed SHA-256 ParityCertificates & Scorecards  │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Capabilities

- **Zero-LLM Estate Discovery & Triage (`discover`):** Parses `.sas`, `.egp`, and companion `.log` files (`MPRINT` / repeat-BY / truncation anomalies), detects SAS→Spark semantic hazards, assigns Tier A/B/C dispositions, and builds a topological migration DAG.
- **Network-Drive Excel Decoupling (`excel-bridge`):** Inventories hardcoded Windows UNC (`\\server\share\*.xlsx`) and drive-letter (`S:\...`) paths and generates Unity Catalog Volume sync manifests plus quarantine-guarded Bronze readers.
- **Verified PySpark `sas_compat` Primitives & Local Spark Verifier:** Provides unit-tested deterministic PySpark helpers (`stratashift.compat.pyspark_sas`) and supports executing generated `run_databricks(spark)` PySpark jobs directly (`execution_mode="pyspark_local"` or `"databricks_live"`) so Parity Certificates verify production Spark logic.
- **High-Scale Local & Zero-Egress Unity Catalog Parity (`verify` & `verify-uc`):**
  - **Local:** DuckDB-accelerated 3-tier parity engine (with automatic pure-Python fallback) supporting `.csv`, `.tsv`, `.parquet`, `.sas7bdat`, `.xpt`, and `.jsonl` plus versioned `parity_waivers.yaml`.
  - **Lakehouse Zero-Egress:** Generates (`spark-parity-sql`) and executes (`verify-uc`) pushdown Spark SQL directly on a Databricks SQL Warehouse (works on both **Databricks Free Edition** and Enterprise workspaces) via the Statement Execution API—no raw rows leave your VPC.
- **Model-Agnostic AI Orchestration & Agent Harness:** Works with Google Gemini (`google-genai`), Anthropic/OpenAI corporate AI gateways (TLS CA bundles, mTLS, chargeback headers, rate limiting), or interactively via CLI/MCP ([AGENTS.md](AGENTS.md), [CLAUDE.md](CLAUDE.md)).
- **Mixed-Estate Table Cutover Registry & Pre-Usage Parity Gate (`registry`):** Tracks every SAS table across `sas_hydrated` → `migrated_shadow` → `parity_certified` → `cutover_active`, enforces upstream parity freshness (`--strict-upstream`), and emits/syncs atomic zero-rewrite Unity Catalog routing views (`CREATE OR REPLACE VIEW`) so downstream jobs flip seamlessly from SAS mirrors to Databricks with zero code rewrites.
- **Lineage-Driven Action Engine & HTML Blocker Board (`actions`):** Maps `ownership.yaml` cohorts, owners, and blackout freeze windows onto the lineage DAG to emit deterministic, idempotent cross-functional action items—exportable to **Jira CSV**, **Azure DevOps CSV**, **GitHub Issues JSON**, **CSV**, **Markdown**, and a standalone client-side filterable **HTML Blocker Board**.
- **Durable SQLite Checkpointing & Executive Scorecards:** Pause/resume large migrations anytime (`--resume`) and emit standalone HTML/Markdown parity scorecards plus Serverless-ready **Databricks Asset Bundles (`databricks.yml`)**.

---

## Quickstart

### 1. Install

```bash
pip install -e ".[dev]"
# Optional extras:
# pip install -e ".[parity,sas,pyspark,databricks,gemini]"
```

### 2. Discover & Triage a SAS Estate (Zero API Keys Required)

```bash
stratashift discover examples/sas_to_databricks/sas_source --source sas --target databricks
stratashift excel-bridge examples/enterprise_messy_sas/sas_source --out-dir ./excel_bridge --catalog my_catalog
```

### 3. Run an End-to-End Dry-Run Demo (Zero API Keys Required)

```bash
stratashift migrate --config examples/sas_to_databricks/migration.yaml --dry-run --simulate-repair
```

### 4. Standalone Local Dataset Parity Verification (DuckDB-Accelerated)

```bash
stratashift verify legacy.csv databricks_export.csv --keys customer_id --waivers configs/parity_waivers.example.yaml --out cert.json
```

### 5. Zero-Egress Databricks Unity Catalog Parity (`verify-uc`)

Works with **Databricks Free Edition** (2X-Small Serverless SQL Warehouse) and Enterprise Databricks workspaces:

```bash
export DATABRICKS_HOST="https://<your-workspace>.cloud.databricks.com"
export DATABRICKS_TOKEN="<pat-or-oauth-token>"
export DATABRICKS_WAREHOUSE_ID="<sql-warehouse-id>"

# Execute Tier 1/2/3 pushdown Spark SQL inside Databricks and write a sealed ParityCertificate locally:
stratashift verify-uc \
  migration_baselines.credit.customers_clean \
  migration_shadow_dev.credit.customers_clean \
  --keys customer_id \
  --columns customer_name,region_name,credit_limit,days_past_due \
  --numeric credit_limit,days_past_due \
  --out cert_uc.json
```

### 6. Run Live with Any Supported LLM Backend

```bash
# Option A: Google Gemini API
export GEMINI_API_KEY="your-gemini-api-key"
stratashift migrate --config examples/sas_to_databricks/migration.yaml --max-workers 6

# Option B: Corporate Enterprise AI Gateway (Anthropic / OpenAI-compatible)
export ENTERPRISE_AI_GATEWAY_TOKEN="your-gateway-token"
stratashift migrate --config configs/enterprise_gateway.example.yaml --max-workers 6
```

### 7. Public Benchmark Harness (PhUSE/CDISC + SAS HMEQ)

Reproducible benchmarks pulling directly from canonical public SAS repositories (`phuse-org/phuse-scripts` and `sassoftware/sas-viya-dmml-pipelines`):

```bash
python benchmarks/public_proof/run_public_proof.py --suite all --dry-run
# Or live with your configured LLM backend:
python benchmarks/public_proof/run_public_proof.py --suite all
```

### 8. Run Tests

```bash
pytest -v
```

---

## Architecture & Extensibility

- `src/stratashift/plugins/`: Pluggable `SourcePlugin` / `TargetPlugin` registry (`base.py`), `DAGWavePlanner`, `SASSourcePlugin`, `sas_log_analyzer.py`, `excel_bridge.py`, and `DatabricksTargetPlugin`.
- `src/stratashift/compat/`: Verified deterministic SAS→PySpark compatibility primitives (`pyspark_sas.py`).
- `src/stratashift/parity/`: Multi-format loaders (`loaders.py`), DuckDB/Python 3-tier `ParityEngine` (`engine.py`), zero-egress Unity Catalog SQL generator & live Statement Execution verifier (`spark_parity.py`), and `ParityVerifier` (`verifier.py`).
- `src/stratashift/agents/`: Model-agnostic `AgentBackend` protocol, Gemini runtime (`gemini_runtime.py`), Enterprise AI Gateway runtime (`gateway_runtime.py`), isolated offline demo backend (`dry_run_backend.py`), parallel worker & orchestrator loops.
- `src/stratashift/state.py` & `src/stratashift/reporting/`: WAL-mode SQLite audit ledger and executive HTML/Markdown parity scorecards.
- `docs/ENTERPRISE_HANDOFF.md`, `AGENTS.md`, `CLAUDE.md`, `SECURITY.md`: Enterprise deployment playbook, coding-agent guides, and zero-egress security guarantees.

See [CONTRIBUTING.md](CONTRIBUTING.md) to contribute new SAS semantic-trap fixtures, source plugins, or target plugins.

## License

Apache License 2.0 — see [LICENSE](LICENSE).
