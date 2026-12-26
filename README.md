# StrataShift

[![CI](https://github.com/phil-sprawls/stratashift/actions/workflows/ci.yml/badge.svg)](https://github.com/phil-sprawls/stratashift/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-blue.svg)](pyproject.toml)
[![PyPI](https://img.shields.io/pypi/v/stratashift.svg)](https://pypi.org/project/stratashift/)
[![Version](https://img.shields.io/badge/version-v0.9.6-emerald.svg)](https://github.com/phil-sprawls/stratashift/releases)

**Open-source, model-agnostic SAS → Databricks Migration Engine, Mixed-Estate Control Plane, and Auditable Data Parity Proof Platform.**

Built on a **100% deterministic discovery, pruning, pre-compilation, and 3-tier verification spine**, paired with **pluggable VPC-safe AI orchestration** (Databricks FMAPI, Azure OpenAI, AWS Bedrock, Google Vertex AI, Enterprise AI Gateways, or BYO MCP coding agents) and **cryptographically sealed SHA-256 Parity Certificates**.

> **Zero-LLM Day-1 Value (Hard Kill-Switch Included):** Run `probe`, `discover`, `sources`, `prune`, `mprint`, `precompile`, `verify`, `verify-uc`, `verify-stat`, `registry`, `shadow`, `actions`, `schedule`, `uat-pack`, and `dossier` with **zero API keys and zero data egress**. Set `STRATASHIFT_OFFLINE_ONLY=1` or `--no-llm` to enforce a hard architectural block against all outbound LLM calls.

---

## Why StrataShift?

Enterprise SAS-to-Databricks programs rarely fail on simple SQL translation—they stall on five realities that generic transpilers and raw coding agents miss:

1. **Wave -1 External Sources & Shadow Network Drives:** Wave 0 SAS scripts pull from Oracle, Teradata, DB2, `CONNECT TO` pass-through SQL, mainframe `INFILE` drops, `.egp` Enterprise Guide archives, and owner-only `H:\` / `\\server\share\*.xlsx` drives.
2. **20–30% Dead & Duplicate Scope:** Translating dead, cloned, or unconsumed scripts wastes millions before Wave 0 even starts.
3. **Silent SAS → Spark Semantic Corruption:** Code that runs cleanly in PySpark routinely produces wrong numbers due to SAS missing-value sort order (`.` $< -\infty$ in `WHERE x < 0` and `PROC SORT`), `NODUPKEY` first-row rules, `RETAIN`/`FIRST.`/`LAST.`, `MERGE` overwrites, `INTCK`/`INTNX` boundaries, CP1252 encoding (`£`/`€`), and IEEE-754 float64 precision loss on 18-digit account IDs or leading-zero ZIP/NDC codes.
4. **Multi-Year Mixed-Estate Coexistence:** Downstream cohorts cut over months before upstream SAS producers retire—requiring freshness-gated routing views, multi-cycle shadow burn-in, and `<1s` rollback circuit-breakers.
5. **Auditor & Process-Owner Proof:** Banking (SR 11-7 / SOX 404) and Pharma (FDA 21 CFR Part 11) teams need zero-egress `BIT_XOR(XXHASH64(*))` reconciliation, Tier-C statistical equivalence (KS/PSI/ROC-AUC/Spearman), Entra ID (`az group`) Unity Catalog `GRANT` DDL, and 1-click self-reproducible UAT packs.

---

## Proven Engineering & Red-Team Verification

| Proof Point | Verified Result | Artifact / Test |
|---|---|---|
| **Live 4-Hop Chained Clinical CDISC Conversion** | **6/6 datasets = 100.0% exact parity** (`4,265/4,265` cells, 0 escalations) across `sdtm_dm/ex/ae → adam_adsl → adam_adae → adam_adtte` | [docs/mrcosta77_lineage_explorer.html](docs/mrcosta77_lineage_explorer.html) |
| **8-Vector Adversarial Red-Team Campaign** | **9 real defects caught & hardened** (18-digit ID & leading-zero ZIP false-positives, SAS `WHERE x < 0` trap, XXE/Zip-Slip, XSS, regulatory-hold precedence, 0-row tables, quoted UNC paths) | [docs/redteam_hardening_report.html](docs/redteam_hardening_report.html) & [tests/test_adversarial_redteam.py](tests/test_adversarial_redteam.py) |
| **Scale & Concurrency Stress** | **100,000-row DuckDB parity** catches 1 corrupted cell at row 77,777 in `<4s`; **8-thread SQLite WAL** concurrency; **100-unit cyclic DAG**; **14-day circuit-breaker rollback** | [tests/test_adversarial_redteam.py](tests/test_adversarial_redteam.py) |
| **Live Databricks Workspace Integration** | Auto-discovered Serverless SQL Warehouse, Unity Catalog catalogs, and 11 live FMAPI endpoints via `stratashift probe` | [src/stratashift/probe.py](src/stratashift/probe.py) |
| **Continuous Integration Matrix** | **105+ passing tests** across Python **3.11, 3.12, 3.13** + **Java 17 live PySpark integration** (`0 ruff`, `0 mypy` across 52 modules) | [.github/workflows/ci.yml](.github/workflows/ci.yml) |

---

## 60-Second Enterprise Quickstart

### 1. Install
```bash
pip install "stratashift[parity,sas]"
# Minimal core CLI (zero optional extras): pip install stratashift
# Full optional extras: pip install "stratashift[parity,sas,databricks,gemini]"
```

### 2. Guided Enterprise Environment Probe & Auto-Adapter
Inspects local toolchains, corporate TLS CA bundles, proxies, Databricks RBAC/warehouses/FMAPI, schedulers, Git/CI, and internal wheelhouses—and interactively configures only what's missing with live connectivity diagnostics:

```bash
stratashift probe --interactive \
  --scan-dir ./my_sas_estate \
  --out-config migration.adapted.yaml \
  --json-out probe_report.json \
  --env-out .env \
  --html-out readiness.html

# Optional: Scaffold non-destructive, probe-adapted rules & slash commands for your coding agent
# (Claude Code, Cursor, GitHub Copilot, Codex/AGENTS.md — works in any enterprise environment)
stratashift init-agent --agent claude --from-probe probe_report.json --mcp
```

### 3. Zero-LLM Phase 0: Discover, Catalog Wave -1 Roots & Prune Dead Scope
```bash
# Discover SAS (.sas, .egp, .log), detect hazards & build topological waves
stratashift discover examples/enterprise_messy_sas/sas_source --html-out discovery.html

# Catalog Wave -1 external sources (Oracle, Teradata, DB2, UNC/Excel, owner-only drives)
stratashift sources init examples/enterprise_messy_sas/sas_source --out-yaml sources.yaml

# Intersect static lineage with 12-month scheduler telemetry to retire 20-30% dead/duplicate scope for $0
stratashift prune examples/enterprise_messy_sas/sas_source \
  --run-log configs/run_telemetry.example.csv --out-dir ./prune_out

# Generate cross-functional Action Board (Jira/ADO/GitHub + Interactive HTML Lineage Explorer)
stratashift actions examples/enterprise_messy_sas/sas_source \
  --ownership configs/ownership.example.yaml --out-dir ./actions_out
```

### 4. Convert ($0-Token Deterministic First, Self-Healing AI Swarm for Complex SAS)
```bash
# Compile mechanical SAS (PROC FORMAT, PROC SORT NODUPKEY, pure PROC SQL CTAS, safe DATA subsets) for $0 tokens
stratashift precompile examples/sas_to_databricks/sas_source --out-dir ./precompiled

# Run end-to-end migration (use --no-llm for hard offline mode, --dry-run for demo, or live VPC LLM)
stratashift migrate --config examples/sas_to_databricks/migration.yaml --dry-run --simulate-repair
```

### 5. Individual Self-Service Databricks Notebook Mode (For Private `H:\` Drive & `.egp` Users)
Import [notebooks/stratashift_self_service_converter.py](notebooks/stratashift_self_service_converter.py) into Databricks—or run in any notebook cell under the analyst's own Entra ID login:

```python
from stratashift.notebook import convert_sas, convert_egp

result = convert_sas(
    "/Volumes/main/my_inbox/monthly_rates.sas",
    central_state_db="/Volumes/shared/stratashift/state.db",   # read-only UC crosswalk
    table_mapping={"bronze.dept_rates": "dept_cat.sandbox.daily_rates"},  # custom unmapped sources
    inputs_dir="/Volumes/main/my_inbox/sample_inputs",
    baseline_dir="/Volumes/main/my_inbox/sas_baselines",
)
# Auto-renders an air-gapped interactive Parity Scorecard via displayHTML()!
```

### 6. Prove Parity, Generate Owner UAT Packs & Export Regulatory Dossiers
```bash
# Local DuckDB-accelerated 3-tier parity (CSV, Parquet, SAS7BDAT, TSV, JSONL)
stratashift verify legacy.csv target.csv --keys customer_id --waivers configs/parity_waivers.example.yaml

# Zero-egress pushdown Spark SQL parity directly inside Databricks SQL Warehouse
stratashift verify-uc corp.sas_hydrated.customers corp.silver_curated.customers --keys customer_id

# Tier-C statistical parity (KS-test, PSI, quantile bands, ROC-AUC, RMSE, Spearman rho, param estimates)
stratashift verify-stat sas_scores.csv dbx_scores.csv --proc-family "PROC LOGISTIC" \
  --score-column pd_score --target-column default_flag --state-db .stratashift/state.db

# Generate reviewable Entra ID (Azure AD) group Unity Catalog GRANT DDL (never auto-executed)
stratashift registry grants --ownership configs/ownership.example.yaml --state-db .stratashift/state.db --out uc_grants.sql

# Build an owner-scoped UAT Sign-Off & Self-Reproducibility Pack (HTML + runnable Databricks SQL + CLI scripts)
stratashift uat-pack --state-db .stratashift/state.db --ownership configs/ownership.example.yaml \
  --owner treasury-vp@corp.example --out-dir ./uat_treasury

# Compile one-click regulator-ready Compliance Dossier (SR_11_7, SOX_404, FDA_21_CFR_11) with SHA256SUMS.txt
stratashift dossier --state-db .stratashift/state.db --framework SR_11_7 --out-dir ./sr117_dossier
```

---

## Enterprise Capability Matrix (Zero-LLM vs. AI-Accelerated)

| Phase | Capabilities | Requires LLM? | Key Commands |
|---|---|---:|---|
| **Setup & Adaptation** | Read-only stack probe, interactive wizard, TLS/proxy/auth diagnostics, scheduler/Git/wheelhouse detection, probe-adaptive coding-agent onboarding | **No** | `probe [--interactive]`, `init-agent` |
| **Wave -1 Roots & Pruning** | External DB/UNC root catalog, owner-only handoff routing, `MPRINT` macro expansion, 12-month forensic pruning | **No** | `sources`, `mprint`, `prune`, `excel-bridge` |
| **Conversion** | `$0` deterministic pre-compiler, rule distillation (`shared/sas_compat.py`), `.egp` unpacker, Notebook Mode, Hydrogen/Neon swarm | Optional (complex SAS only) | `precompile`, `migrate`, `notebook convert`, `egp-extract`, `rules` |
| **Orchestration** | Dual-mode Scheduler Bridge (AutoSys JIL, Control-M XML, WinTask XML, Crontab, Universal CSV/YAML → Serverless DABs & Coexistence wrappers) | **No** | `schedule parse`, `schedule bridge` |
| **Parity & Burn-In** | DuckDB + zero-egress UC `verify-uc` (18-digit ID & leading-zero safe), Tier-C statistical parity, 14-day shadow tracker + `<1s` rollback circuit-breaker | **No** | `verify`, `verify-uc`, `verify-stat`, `shadow` |
| **Governance, UAT & Audit** | Mixed-estate UC routing views, Entra ID `az group` `GRANT` DDL, HTML Lineage Explorer, Process-Owner UAT packs, SR 11-7 / SOX / FDA Compliance Dossiers, zero-code receipts | **No** | `registry`, `actions`, `uat-pack`, `dossier`, `receipts` |

---

## Enterprise Security & Privacy Controls

- **Outbound DLP Prompt Scrubber ([security.py](src/stratashift/security.py)):** Enabled by default across every LLM backend—redacts SAS inline DB passwords (`PASSWORD=`, `PWD=`, `SECRET=`), embedded URL credentials, Bearer/cloud tokens, SSNs, emails, and RFC-1918 internal IPv4 addresses before any prompt leaves your machine.
- **Hard Zero-LLM Kill-Switch:** `STRATASHIFT_OFFLINE_ONLY=1`, `models.allow_external_llm: false`, or `--no-llm` enforces a strict `PermissionError` block at the backend layer.
- **Outbound Network Transparency Ledger (`outbound_audit.jsonl`):** Append-only, metadata-only log of every external LLM endpoint contacted (timestamp, host, model, prompt SHA-256, redaction counts, token usage—never raw prompts or secrets).
- **Zero-Code Self-Service Receipts:** Opt-in decommission receipts log only legacy table names, parity status, and SHA-256 source fingerprints—private analyst SAS code stays inside their personal workspace.
- **Legacy Encoding & XML/Archive Safety:** Native UTF-8 → Windows-1252 (CP1252) → Latin-1 decoding preserves `£`/`€`/accented string literals; `.egp` and scheduler XML parsers enforce Zip-Slip, 50 MB Zip-bomb, and `<!DOCTYPE>`/`<!ENTITY>` XXE protection.
- **Strict Unity Catalog Delegation:** Never stores credentials or bypasses RBAC—operates strictly under caller Service Principal (OAuth M2M) or analyst Entra ID identity, and emits **reviewable** Entra ID `GRANT` SQL rather than mutating permissions silently.

See [SECURITY.md](SECURITY.md) and [docs/ENTERPRISE_HANDOFF.md](docs/ENTERPRISE_HANDOFF.md) for InfoSec review documentation.

---

## Interactive HTML Demos & MCP Server

Explore standalone zero-server HTML reports included in the repository:
- [docs/enterprise_migration_blueprint.html](docs/enterprise_migration_blueprint.html) — Interactive estate simulator & 7-phase enterprise playbook
- [docs/mrcosta77_lineage_explorer.html](docs/mrcosta77_lineage_explorer.html) — Live 4-hop CDISC Lineage Explorer & Blocker Board
- [docs/v04_wave_minus_1_lineage_demo.html](docs/v04_wave_minus_1_lineage_demo.html) — Wave -1 Root Source → Gold lineage graph
- [docs/v05_forensic_pruning_demo.html](docs/v05_forensic_pruning_demo.html) — Kill-Before-Convert CFO Pruning Scorecard
- [docs/redteam_hardening_report.html](docs/redteam_hardening_report.html) — 8-Vector Adversarial Red-Team Hardening Report

### Built-In MCP Server (19 Tools for Claude Code, Cursor & Antigravity)
Launch the zero-dependency JSON-RPC 2.0 stdio MCP server via `stratashift mcp-serve` to expose discovery, SAS log/MPRINT analysis, Excel bridge, parity (`verify`, `spark-parity-sql`, `verify-stat`), root sources, shadow burn-in, forensic pruning, deterministic pre-compilation, self-service notebook conversion, scheduler bridge, Entra ID UC grants, UAT packs, compliance dossiers, and coding-agent onboarding (`stratashift_init_agent`) directly to your approved coding agent. See [docs/AGENT_QUARTERBACK_QUICKSTART.md](docs/AGENT_QUARTERBACK_QUICKSTART.md), [AGENTS.md](AGENTS.md), and [CLAUDE.md](CLAUDE.md).

---

## Contributing & License

- **Tests:** Run `pytest -v` (105+ unit, DuckDB parity, red-team, CLI, and MCP tests) and `ruff check src tests` / `mypy src`.
- **Contributions:** See [CONTRIBUTING.md](CONTRIBUTING.md) to submit anonymized SAS semantic-trap fixtures, scheduler parsers, or platform plugins.
- **License:** [Apache License 2.0](LICENSE) (full verbatim SPDX text).
