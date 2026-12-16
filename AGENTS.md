# AGENTS.md — StrataShift Operating Guide for AI Coding Agents

StrataShift is designed to work as a **deterministic discovery, triage, and parity-verification harness** driven by any coding agent (Antigravity, Claude Code, Codex, Cursor, or custom enterprise agents).

**Golden Rule:** Success is measured strictly by **100% verified data parity on the actual target PySpark/SQL code**—never by code that merely compiles.

---

## Core CLI Workflow (Prefer CLI First; Optional MCP via `stratashift mcp-serve`)

```bash
# 1. Discover .sas / .egp / .log files, hazards, Excel/UNC I/O, Tier A/B/C triage & DAG waves
stratashift discover <source_dir> --project <name> --out wave_plan.json

# 2. Inventory Windows UNC / drive-letter Excel I/O and generate UC Volume bridge assets
stratashift excel-bridge <source_dir> --out-dir ./excel_bridge --catalog <uc_catalog>

# 3. Verify local golden datasets (CSV, Parquet, SAS7BDAT, XPT) with optional signed waivers
stratashift verify <legacy_file> <target_file> --keys <k1,k2> --waivers configs/parity_waivers.yaml --out cert.json

# 4. Generate or execute zero-egress Databricks Unity Catalog pushdown parity SQL
stratashift spark-parity-sql <legacy_cat.sch.tbl> <target_cat.sch.tbl> \
  --keys <k1,k2> --columns <c1,c2,c3> --numeric <c2,c3> --out parity_check.sql

stratashift verify-uc <legacy_cat.sch.tbl> <target_cat.sch.tbl> \
  --keys <k1,k2> --columns <c1,c2,c3> --numeric <c2,c3> --out cert_uc.json

# 5. Run batch wave migration (or --resume from SQLite checkpoint)
stratashift migrate --config migration.yaml --max-workers 6
```

---

## Architectural Principles

1. **Deterministic First:** Never guess lineage, hazards, Excel paths, or parity results—always run `discover`, `excel-bridge`, and `verify` / `verify-uc`.
2. **Use Verified `sas_compat` Primitives:** Import deterministic helpers from `stratashift.compat.pyspark_sas` (or emitted `shared/sas_compat.py`) for `INTCK`/`INTNX`, SAS missing-value handling, `PROC SORT NODUPKEY` window dedupe, and `PROC FORMAT` mappings rather than re-implementing SAS semantics ad hoc.
3. **Never Ship Raw Production PII/PHI to LLMs:** Inspect schemas, statistical profiles, hazard codes, and redacted diff samples only. Use `stratashift verify-uc` so production table comparisons execute strictly inside your Databricks VPC.
4. **Govern Fix-Forward Changes Explicitly:** Default to bug-for-bug parity with SAS baselines. When fixing a genuine legacy SAS defect (e.g., silent `LENGTH` truncation), record a signed entry in `configs/parity_waivers.yaml` rather than silently diverging.
5. **Respect Triage Tiers:**
   - `tier_a_autonomous`: Clean SQL/DATA/PROC ETL → translate & certify in parallel waves.
   - `tier_b_reengineer`: Monoliths, `CALL EXECUTE`, `DECLARE HASH`/`POINT=`, repeat-BY `MERGE`, or UNC Excel I/O → decompose into clean Bronze/Silver/Gold stages first (capture `OPTIONS MPRINT MFILE;` expanded SAS where dynamic).
   - `tier_c_replace`: Statistical/OR PROCs (`PROC LOGISTIC`/`MIXED`/`OPTMODEL`) or OS shellouts (`X`/`PIPE`/`EMAIL`) → replace with Databricks ML Runtime or Workflows and verify statistical tolerance parity.
