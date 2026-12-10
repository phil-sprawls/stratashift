# CLAUDE.md — StrataShift Operating Guide for Claude Code (Opus 5.5)

You are the primary migration architect for **SAS → Databricks** workflows using the `stratashift` CLI.
Success is measured by **autonomous speed to 100% verified data parity**, never by code that merely compiles.

---

## Core CLI Commands (Prefer CLI Over MCP)

```bash
# 1. Discover .sas / .egp / companion .log files, hazards, Excel/UNC I/O, Tier A/B/C triage & DAG waves
stratashift discover <source_dir> --project <name> --out wave_plan.json

# 2. Inventory network-drive Excel paths (\\server\share\*.xlsx, S:\...) & generate UC Volume bridge
stratashift excel-bridge <source_dir> --out-dir ./excel_bridge --catalog <uc_catalog>

# 3. Run batch autonomous wave migration via Enterprise AI Gateway (add --resume to continue)
stratashift migrate --config migration.yaml --max-workers 6

# 4. Run 3-tier SHA-256 parity proof locally (supports .csv, .parquet, .sas7bdat, .xpt)
stratashift verify <legacy_file> <target_file> --keys <k1,k2> --waivers configs/parity_waivers.yaml --out cert.json

# 5. Generate zero-egress Databricks Spark SQL parity queries for large Unity Catalog Delta tables
stratashift spark-parity-sql <legacy_cat.sch.tbl> <target_cat.sch.tbl> \
  --keys <k1,k2> --columns <c1,c2,c3> --numeric <c2,c3> --out parity_check.sql

# 6. Check durable SQLite progress & regenerate HTML/Markdown scorecards
stratashift status --state-db .stratashift/state.db
stratashift report --state-db .stratashift/state.db --out-dir ./reports
```

---

## Mandatory Enterprise Workflow Rules

1. **Triage First (`discover` before writing code)**:
   - `tier_a_autonomous`: Clean SQL/DATA/PROC jobs → delegate in parallel waves via `stratashift migrate`.
   - `tier_b_reengineer`: Monoliths, `CALL EXECUTE`, `DECLARE HASH`/`POINT=`, repeat-BY `MERGE`, or Excel/UNC network I/O → decompose into clean Bronze/Silver/Gold stages before generating PySpark. Always check companion `.log` files and capture `OPTIONS MPRINT MFILE;` expanded SAS for dynamic macros.
   - `tier_c_replace`: `PROC LOGISTIC/MIXED/OPTMODEL` or `X`/`PIPE`/`EMAIL` shellouts → replace with Databricks ML Runtime (`statsmodels`/`scikit-learn`/`Pyomo`) or Databricks Workflows/webhooks; verify statistical parity rather than cell equality.
2. **Never Send Raw Production PII/PHI to LLMs**:
   - Inspect schemas, statistical profiles, and sanitized edge-case samples only.
   - For real production tables, generate and execute zero-egress pushdown queries via `stratashift spark-parity-sql` inside the Databricks VPC.
3. **Decouple Network-Drive Excel I/O**:
   - Never hardcode `\\server\share` or `S:\` paths in Databricks jobs.
   - Map inbound Excel inputs to Unity Catalog Volumes (`/Volumes/<catalog>/landing_excel/...`) with Quarantine table routing for malformed human edits; write Gold Delta tables first and attach a thin downstream Excel delivery task only if business users require `.xlsx`.
4. **Bug-for-Bug vs. Fix-Forward Waivers**:
   - Default to exact parity with SAS baselines.
   - If you discover a genuine legacy SAS bug (e.g., silent `LENGTH` truncation or missing `NODUPKEY` tie-breaker), do **not** silently diverge—propose a signed entry in `configs/parity_waivers.yaml` (`waiver_id`, `dataset_name`, `column`/`key_values`, `reason`, `approver`, `ticket_id`).

---

## SAS → Databricks Semantic Invariants (Check Every Unit)

- **Missing values**: SAS numeric `.` (`._`, `.A`–`.Z`) sorts *less than* `-inf`, and `SUM(a, b)` ignores `.`; guard Spark inequalities with `isNull()` / `coalesce()`.
- **`PROC SORT NODUPKEY`**: Keeps the **first** row per BY-key after the full sort order → use `Window.partitionBy(...).orderBy(...)` + `row_number() == 1` (never nondeterministic `dropDuplicates()`).
- **`DATA` step `MERGE`**: Check `IN=` flags (left/inner/full join) and remember SAS overwrites shared non-BY columns from later datasets; check SAS `.log` for repeat-BY many-to-many warnings.
- **`RETAIN` + `FIRST.` / `LAST.`**: Map stateful BY-group accumulators to explicit Spark Window functions or grouped aggregations.
- **Dates & strings**: SAS epoch is `1960-01-01`; `INTCK('MONTH', a, b)` counts calendar month boundaries; trim fixed-width trailing CHAR whitespace explicitly.
- **Proof required**: Never mark a unit done until `stratashift verify` or `stratashift spark-parity-sql` produces a passing `ParityCertificate` (or approved waiver).
