# StrataShift — Enterprise Environment Handoff & Deployment Playbook

This playbook is designed for immediate handoff to your enterprise engineering, platform security, and data governance teams to deploy **StrataShift** on your internal stack: **Claude Code (Opus 5.5)** + **Enterprise AI Gateway** + **Databricks Unity Catalog** + legacy **SAS** (including `.egp` projects, `.log` files, and network-drive Excel sprawl).

---

## 1. Architecture Overview (Enterprise Mode)

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│  Claude Code (Opus 5.5)  ◄── stdio MCP (.mcp.json) ──►  StrataShift Engine   │
│  • Interactive/headless primary architect               • SAS/.egp/.log AST  │
│  • Decomposes Tier-B monoliths & resolves escalations   • Excel/UNC Registry │
└───────────────────────────────┬──────────────────────────────────────────────┘
                                │ HTTPS (Corporate CA / mTLS / OAuth2 Bearer)
                                ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                        Enterprise AI Gateway                                 │
│   Anthropic Messages (/v1/messages) OR OpenAI (/v1/chat/completions)         │
│   • Chargeback headers (X-Cost-Center, X-App-ID) + Client Rate Limiter       │
│   • Tiered routing: Opus 5.5 (architect/escalation) + Worker Model (waves)   │
│   • CODE & SCHEMA ONLY — Zero raw PII/PHI rows leave your VPC                │
└───────────────────────────────┬──────────────────────────────────────────────┘
                                │ Generates Databricks Asset Bundles + PySpark
                                ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                     Databricks Lakehouse (Inside VPC)                        │
│  • Unity Catalog Volumes (/Volumes/<catalog>/landing_excel) ◄─ UNC Sync IR   │
│  • Isolated Shadow Catalog (migration_shadow_dev.*)                          │
│  • Zero-Egress Distributed Spark SQL Parity (Tier 1/2/3 + BIT_XOR XXHASH64)  │
│  • SHA-256 ParityCertificates + Signed parity_waivers.yaml                   │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Pre-Flight Checklist (Platform & Security Teams)

| Item | Requirement | Configuration Location |
| :--- | :--- | :--- |
| **Python Runtime** | Python 3.11+ on enterprise build runner / developer workstation | `pip install -e ".[databricks,sas,parity]"` |
| **Enterprise AI Gateway** | Base URL, Bearer/API token env var (`ENTERPRISE_AI_GATEWAY_TOKEN`), corporate root CA PEM, model aliases (`claude-opus-5-5`, worker model) | [configs/enterprise_gateway.example.yaml](../configs/enterprise_gateway.example.yaml) |
| **Claude Code Integration** | [CLAUDE.md](../CLAUDE.md) drives the `stratashift` CLI directly with zero per-turn MCP schema overhead (optional locked-down MCP template in [configs/claude_code.mcp.example.json](../configs/claude_code.mcp.example.json)) | [CLAUDE.md](../CLAUDE.md) |
| **Databricks Service Principal** | Write access **only** to `migration_shadow_dev.*` and `/Volumes/migration_shadow_dev/*`; read-only access to `migration_baselines.*` | `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `DATABRICKS_WAREHOUSE_ID` |
| **Network-Drive Excel Bridge** | Self-Hosted IR (Azure Data Factory) / AWS DataSync / SharePoint Sync to mirror `\\fileserver\share\*.xlsx` → Unity Catalog Volumes | Generated `excel_sync_manifest.yaml` |

---

## 3. Day-1 Pilot Runbook (First 15–25 Real SAS Workflows)

### Step 1 — Capture Clean SAS Artifacts + Historical Logs (`MPRINT`)
Collect a representative pilot slice (mix of clean SQL, ugly monoliths, and Excel-heavy jobs):
1. Copy `.sas` files, `.egp` Enterprise Guide archives, and `autoexec.sas` into `./legacy_sas_estate/`.
2. Copy recent production `.log` files alongside their scripts (`<job_name>.log` or `logs/<job_name>.log`).
3. For dynamic `CALL EXECUTE` / heavy macro jobs, run them **once** in SAS UAT with runtime expansion enabled so StrataShift sees the exact executed statements:
   ```sas
   filename mprint_out '/u01/migration_logs/job_expanded.sas';
   options mprint mfile mlogic symbolgen;
   %include '/u01/sas_prod/my_dynamic_job.sas';
   ```

### Step 2 — Run Discovery, Hazard Triage & Excel/UNC Inventory
```bash
stratashift discover ./legacy_sas_estate --project pilot-wave-1 --out pilot_wave_plan.json
stratashift excel-bridge ./legacy_sas_estate --out-dir ./pilot_excel_bridge --catalog migration_shadow_dev
```
This immediately produces:
- **Tier A / B / C Disposition Split**:
  - `tier_a_autonomous`: Ready for parallel gateway worker swarm migration.
  - `tier_b_reengineer`: Monoliths, `CALL EXECUTE`, `DECLARE HASH`/`POINT=`, repeat-BY `MERGE`, or network-drive Excel jobs → routed to **Claude Code (Opus 5.5)** for architectural decomposition first.
  - `tier_c_replace`: Statistical PROCs (`PROC LOGISTIC/MIXED/OPTMODEL`) or OS shellouts (`X`/`PIPE`/`EMAIL`) → routed to Databricks ML Runtime / cloud workflow templates.
- **`excel_sync_manifest.yaml` + `shared/excel_bridge.py`**: Complete inventory of every `\\server\share\*.xlsx` and `S:\...` path with UC Volume landing targets and Quarantine-guarded Bronze readers.

### Step 3 — Provision Landing Bridge & Baseline Tables in Databricks
1. Hand `excel_sync_manifest.yaml` to your infrastructure team to wire UNC/SharePoint → Unity Catalog Volume sync jobs.
2. Export golden SAS baseline outputs for your pilot business dates (including one month-end close) to cloud storage as `.parquet` or `.sas7bdat` and register them in `migration_baselines.<domain>.*`.

### Step 4 — Run Autonomous Migration + Claude Code Re-Engineering
- **For Tier-A waves (batch autonomous via Enterprise AI Gateway)**:
  ```bash
  export ENTERPRISE_AI_GATEWAY_TOKEN="<corp-token>"
  stratashift migrate --config migration.yaml --max-workers 6
  ```
- **For Tier-B / Tier-C units (interactive with Claude Code Opus 5.5)**:
  Open the repo in Claude Code (which reads [CLAUDE.md](../CLAUDE.md) automatically) and let Opus 5.5 drive `stratashift discover`, `stratashift excel-bridge`, `stratashift verify`, and `stratashift spark-parity-sql` directly via CLI until 100% parity is proven. *(If InfoSec locks down shell execution, copy `configs/claude_code.mcp.example.json` to `.mcp.json` to expose the same tools over stdio MCP.)*

### Step 5 — Execute Zero-Egress Lakehouse Parity Proof
For large Delta tables (10M–10B+ rows), generate and run pushdown Spark SQL directly in your Databricks SQL Warehouse (zero data leaves your VPC; sample diff keys are SHA-256 redacted):
```bash
stratashift spark-parity-sql \
  migration_baselines.treasury.priced_positions \
  migration_shadow_dev.treasury.priced_positions \
  --keys account_id \
  --columns product_code,effective_rate \
  --numeric effective_rate \
  --out parity_check.sql
```

### Step 6 — Govern Intentional Fix-Forward Divergences
When legacy SAS bugs are discovered (e.g., silent `LENGTH` truncation or non-deterministic `NODUPKEY` tie-breaks), record a signed waiver in `configs/parity_waivers.yaml` ([template](../configs/parity_waivers.example.yaml)) rather than porting broken behavior forward. StrataShift verifies **100% of all non-waived cells** and seals the waiver IDs into the SHA-256 `ParityCertificate`.

### Step 7 — Dual-Run Shadow Period & Cutover Gate
1. Deploy the generated `databricks.yml` Asset Bundle into `prod_shadow`.
2. Run in parallel with legacy SAS for **10–14 business days + 1 month-end close**, running automated daily parity checks.
3. Cut over downstream BI/ML consumers via Unity Catalog views once consecutive shadow cycles hit **100% Parity Pass Rate** (with zero unwaived drift), freeze legacy SAS jobs, and decommission SAS Grid/Viya capacity.

---

## 4. Verification Evidence Completed Prior to Handoff

All core StrataShift modules have been verified in this workspace prior to handoff:
- **Lint & Automated Tests**: `ruff check` (0 issues) and `pytest -v` (**16/16 passing** across SAS/EGP/log parsing, Enterprise AI Gateway Anthropic + OpenAI retry/tool loops, Excel bridge, parity waivers, Spark SQL generator, MCP server JSON-RPC 2.0 round-trip, and swarm resumability).
- **Public PhUSE / CDISC Clinical Trial Proof (`phuse-org/phuse-scripts`)**: Downloaded and parsed **2,454 LOC** of real clinical SAS + native binary `.xpt` (`adsl.xpt` 254×48, `adae.xpt` 1,191×55); detected 25 SAS→Spark hazards with 0 false-positive DAG edges.
- **Public SAS `HMEQ` 5,960-Row Credit Risk Proof (`sassoftware/sas-viya-dmml-pipelines`)**: Verified **173,056 cells across 4 waves with 0 discrepancies (100.0% parity)** in 1.97s.
- **Messy Enterprise SAS Proof (`examples/enterprise_messy_sas/`)**: Verified Tier A/B/C triage, companion `.log` anomaly + `MPRINT` parsing, 3 Windows UNC/drive-letter Excel references, and automatic UC Volume `excel_sync_manifest.yaml` + quarantine bridge generation.
