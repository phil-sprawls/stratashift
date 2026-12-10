# StrataShift

**Autonomous Enterprise Data Platform Migration Engine** orchestrated by **Gemini 4 Neon** managing parallel swarms of **Gemini 4 Hydrogen** subagents — where success is proven by **automated, cryptographically hashed Data Parity Certificates**.

> First-class reference implementation included: **SAS → Databricks (Unity Catalog + Delta Lake + Databricks Asset Bundles)**, built on a clean plugin architecture so teams can add Teradata, Informatica, Netezza, Oracle, Snowflake, or BigQuery.

---

## Why StrataShift?

Traditional enterprise platform migrations stall on two bottlenecks:
1. **Manual translation velocity**: Rewriting hundreds of tangled legacy SAS workflows (`%MACRO`, `PROC FORMAT`, `DATA` step `RETAIN`/`FIRST.`/`LAST.`, `MERGE`, `PROC SORT NODUPKEY`, `INTCK`/`INTNX`, SAS `.` missing-value semantics) takes quarters of manual effort.
2. **Proving parity**: Code that compiles is not a migration. Production cutover requires verifiable proof that every table matches legacy outputs across schemas, aggregates, and every individual row/cell.

StrataShift solves both with a **two-tier Gemini 4 agentic architecture** tightly coupled to a **3-tier deterministic Parity Proof Engine**:

```text
                       ┌───────────────────────────────────────────────┐
                       │         Gemini 4 Neon (Primary Agent)         │
                       │  • 1M-context global estate architecture      │
                       │  • Generates ArchitectureContract & shared    │
                       │    compatibility helpers (shared/sas_compat)  │
                       │  • Wave scheduler & xhigh escalation debugger │
                       └───────────────────────┬───────────────────────┘
                                               │ Topological Waves (DAG)
              ┌────────────────────────────────┼────────────────────────────────┐
              ▼                                ▼                                ▼
┌──────────────────────────┐     ┌──────────────────────────┐     ┌──────────────────────────┐
│  Gemini 4 Hydrogen #1    │     │  Gemini 4 Hydrogen #2    │     │  Gemini 4 Hydrogen #N    │
│  Unit: 01_ingest_cust    │     │  Unit: 02_tx_aggregation │     │  Unit: ...               │
│  Transpile → Run → Diff  │     │  Transpile → Run → Diff  │     │  Transpile → Run → Diff  │
│  Autonomous Repair Loop  │     │  Autonomous Repair Loop  │     │  Autonomous Repair Loop  │
└────────────┬─────────────┘     └────────────┬─────────────┘     └────────────┬─────────────┘
             └────────────────────────────────┼────────────────────────────────┘
                                              ▼
                       ┌───────────────────────────────────────────────┐
                       │     Multi-Tier Deterministic Parity Engine    │
                       │  Tier 1: Schema & Data Type Compatibility     │
                       │  Tier 2: Volume & Statistical Aggregates      │
                       │  Tier 3: Key-Aligned Row/Cell Reconciliation  │
                       │  Output: SHA-256 Sealed Parity Certificates   │
                       └───────────────────────────────────────────────┘
```

---

## Key Capabilities

- **Static Discovery, Hazard Detection & Wave DAG Planning**: Automatically parses `.sas` scripts (`LIBNAME`, `%INCLUDE`, `%MACRO`, `PROC FORMAT`, `DATA` steps, `PROC SQL/SORT/SUMMARY/TRANSPOSE`), detects 10 high-risk SAS→Spark semantic traps, and builds parallel topological migration waves.
- **Gemini 4 Neon + Hydrogen Swarm (Current Interactions API)**: Built natively on `google-genai` `client.interactions.create(...)` with `gemini-4-neon` (`high`/`xhigh` thinking) coordinating bounded concurrent `gemini-4-hydrogen` (`medium`/`high` thinking) worker subagents via stateful tool loops.
- **Autonomous Parity-Driven Repair & Escalation**: Every Hydrogen worker executes its migrated code against golden datasets, inspects structured diff reports (missing keys, extra keys, column profile drift, cell-level deltas), and self-repairs automatically—escalating stubborn semantic discrepancies to Neon (`thinking_level="xhigh"`).
- **Durable SQLite Checkpointing & Resumability**: Pause or recover massive enterprise migrations anytime with `--resume`.
- **Deployable Databricks Output**: Emits dual-mode PySpark + local-parity Python modules, shared `sas_compat.py` utilities, pytest suites, a deployable **Databricks Asset Bundle (`databricks.yml`)**, SHA-256 `ParityCertificate` JSON files, and an **Executive HTML & Markdown Parity Scorecard**.

---

## Quickstart

### 1. Install

```bash
pip install -e ".[dev]"
# Optional extras:
# pip install -e ".[databricks,sas,parity]"
```

### 2. Discover & Plan the Bundled SAS → Databricks Enterprise Example

```bash
stratashift discover examples/sas_to_databricks/sas_source --source sas --target databricks
```

### 3. Run an End-to-End Dry-Run Demo (Zero API Keys Required)

Run the complete 4-wave SAS → Databricks retail credit risk pipeline locally and watch all 5 units reach **100% parity** (or add `--simulate-repair` to inject realistic SAS `NODUPKEY` & `MERGE` bugs on Pass 1 and watch Hydrogen workers self-heal!):

```bash
stratashift migrate --config examples/sas_to_databricks/migration.yaml --dry-run --simulate-repair
```

### 4. Run Live with Gemini 4 Neon + Hydrogen

```bash
export GEMINI_API_KEY="your-gemini-api-key"
stratashift migrate --config examples/sas_to_databricks/migration.yaml --max-workers 6
```

### 5. Standalone Dataset Parity Verification

Compare any legacy dataset (`.csv`, `.tsv`, `.parquet`, `.sas7bdat`, `.jsonl`) against a migrated Databricks export:

```bash
stratashift verify legacy.csv databricks_export.csv --keys customer_id --out cert.json
```

### 6. Prove Against Real Publicly Available SAS Scripts & Data

StrataShift includes a reproducible public benchmark harness ([run_public_proof.py](benchmarks/public_proof/run_public_proof.py)) pulling directly from two canonical open-source SAS repositories:

1. **PhUSE / CDISC Pilot 01 (`phuse-org/phuse-scripts`)** — Real third-party clinical trial `.sas` scripts (`demo_summary.sas`, `demographics_v1.sas`, `ae_v1.sas`, `macros/ae_meddra.sas`) and CDISC ADaM `.xpt` datasets (`adsl.xpt`, `adae.xpt`).
2. **SAS Software Official HMEQ Dataset (`sassoftware/sas-viya-dmml-pipelines`)** — 5,960 real home-equity credit risk rows (`data/hmeq.csv`) with extensive real SAS missing values, proven end-to-end across 4 waves with 3-tier SHA-256 Parity Certificates.

```bash
# Live proof using Gemini 4 Neon + Hydrogen:
export GEMINI_API_KEY="your-gemini-api-key"
python benchmarks/public_proof/run_public_proof.py --suite all

# Zero-API-key proof (still downloads real GitHub scripts & 5,960-row HMEQ CSV and runs full parity checks):
python benchmarks/public_proof/run_public_proof.py --suite all --dry-run
```

### 7. Run Tests

```bash
pytest -v
```

---

## Architecture & Extensibility

- `src/stratashift/agents/`: Gemini 4 Interactions API runtime (`gemini_runtime.py`), workspace toolbelt (`tools.py`), parallel `HydrogenWorker`, and primary `NeonOrchestrator`.
- `src/stratashift/plugins/`: Pluggable `SourcePlugin` / `TargetPlugin` registry (`base.py`), `DAGWavePlanner`, `SASSourcePlugin`, and `DatabricksTargetPlugin`.
- `src/stratashift/parity/`: Multi-format loaders (`loaders.py`), 3-tier `ParityEngine`, and local/Databricks `ParityVerifier`.
- `src/stratashift/state.py`: WAL-mode SQLite checkpoint & audit ledger.
- `src/stratashift/reporting/`: Executive Markdown + standalone dark-mode HTML Parity Scorecard.
- `examples/sas_to_databricks/`: Full 5-script enterprise credit-risk SAS workflow with golden inputs & SAS baseline datasets.

See [CONTRIBUTING.md](CONTRIBUTING.md) to build new source plugins (Teradata, Informatica, Netezza, Oracle) or target plugins (Snowflake, BigQuery, Microsoft Fabric).

## License

Apache License 2.0 — see [LICENSE](LICENSE).
