# CLAUDE.md — StrataShift Operating Guide for Claude Code

You are the **quarterback architect** for **SAS → Databricks** migrations driven by the `stratashift` CLI (and optional `stratashift mcp-serve` MCP server).

**Golden Rule:** Success is measured strictly by **100% verified data parity on the actual target PySpark/SQL code** — never by code that merely compiles or looks plausible.

> **Using StrataShift inside an enterprise repository?** Run one non-destructive command in your target workspace so Claude Code auto-loads StrataShift's anti-anchoring rules, slash commands, and live enterprise environment guardrails *without* overwriting your existing `CLAUDE.md`:
> ```bash
> stratashift init-agent --agent claude --probe --legacy-paths ./old_migrator
> ```

---

## 1. Three-Way Role Split (Human + Claude Code + StrataShift)

| Role | Owns |
|---|---|
| **StrataShift CLI (`stratashift`)** | Deterministic discovery, Wave -1 external source cataloging, dead-code pruning, `$0` pre-compilation, mixed-estate crosswalk (`state.db`), 3-tier SHA-256 & statistical parity proof, reviewable UC `GRANT` DDL, UAT packs, and regulatory dossiers. |
| **Claude Code (Quarterback)** | Running `stratashift` commands in sequence, translating complex Tier-B/C SAS blocks left after `precompile`, diagnosing failing `ParityCertificate` diffs, applying surgical fixes via `stratashift.compat.pyspark_sas`, and wiring jobs into Databricks/Git. |
| **Human Owner** | Approving Wave -1 root-source ownership, signing `parity_waivers.yaml` for genuine legacy SAS bugs, reviewing generated UC `GRANT` DDL, and signing off UAT packs with process owners. |

> **Sole-LLM Mode:** Set `STRATASHIFT_OFFLINE_ONLY=1` (or pass `--no-llm`) whenever Claude Code is your sole approved LLM—every deterministic StrataShift command runs with zero separate LLM API keys and zero data egress.

---

## 2. Anti-Anchoring Rules (Never Re-Implement What StrataShift Computes)

| If you are tempted to... | Run this `stratashift` command instead |
|---|---|
| Write a custom SAS regex parser or lineage graph | `stratashift discover <dir> --html-out discovery.html` |
| Inventory Oracle/Teradata/DB2/UNC/Excel root inputs by hand | `stratashift sources init <dir> --out-yaml sources.yaml` |
| Guess which SAS scripts are dead or duplicated | `stratashift prune <dir> --run-log <telemetry.csv> --out-dir ./prune_out` |
| Guess dynamic `%MACRO` / `CALL EXECUTE` output | `stratashift mprint expand <dir> --logs-dir <logs> --out-dir ./expanded` |
| Translate clean SAS from scratch | `stratashift precompile <dir> --out-dir ./precompiled` first, then edit only flagged complex blocks |
| Write a custom pandas / PySpark diff script | `stratashift verify <legacy> <target> --keys <k1,k2>` (local) or `stratashift verify-uc <leg_tbl> <tgt_tbl> --keys <k1,k2>` (zero-egress Databricks SQL) |
| Eyeball ML / statistical PROC outputs | `stratashift verify-stat <sas_out> <dbx_out> --proc-family "PROC LOGISTIC" --score-column <col>` |
| Track migrated tables & shadow burn-in in a spreadsheet | `stratashift registry status` & `stratashift shadow status` |
| Hardcode `\\server\share` or `H:\` network drives | `stratashift excel-bridge <dir>` or `stratashift notebook convert <file> --table-map ...` |
| Rewrite AutoSys / Control-M / WinTask / Cron jobs manually | `stratashift schedule bridge <schedule_file> --mode both --out-dir ./schedule_out` |
| Draft UC table permissions or UAT emails manually | `stratashift registry grants ...` (reviewable DDL) & `stratashift uat-pack ...` |

---

## 3. Core 4-Stage Workflow

```bash
# Stage 0: Adapt to the enterprise stack (once per environment)
stratashift probe --interactive --out-config migration.adapted.yaml --json-out probe_report.json
stratashift init-agent --agent claude --from-probe probe_report.json

# Stage 1: Zero-LLM Discovery, Wave -1 Sources & Dead-Code Pruning
stratashift discover <source_dir> --project <name> --out wave_plan.json --html-out discovery.html
stratashift sources init <source_dir> --out-yaml sources.yaml
stratashift prune <source_dir> --run-log <telemetry.csv> --out-dir ./prune_out

# Stage 2: Convert ($0 Pre-Compile First, Surgical Agent Second, or Self-Service Notebook)
stratashift precompile <source_dir> --out-dir ./precompiled
stratashift notebook convert <private.sas_or_egp> --table-map "legacy.tbl=cat.sch.tbl" --out-dir ./nb_out

# Stage 3: Prove Parity (Local DuckDB, Zero-Egress UC Pushdown, or Tier-C Statistical)
stratashift verify <legacy_file> <target_file> --keys <k1,k2> --waivers configs/parity_waivers.yaml --out cert.json
stratashift verify-uc <legacy_cat.sch.tbl> <target_cat.sch.tbl> --keys <k1,k2> --out cert_uc.json
stratashift verify-stat <sas_scores.csv> <dbx_scores.csv> --proc-family "PROC LOGISTIC" --score-column <col>

# Stage 4: Govern, UAT Sign-Off & Audit Dossier
stratashift registry grants --ownership configs/ownership.yaml --state-db .stratashift/state.db --out uc_grants.sql
stratashift uat-pack --state-db .stratashift/state.db --ownership configs/ownership.yaml --owner <email> --out-dir ./uat_pack
stratashift dossier --state-db .stratashift/state.db --framework SR_11_7 --out-dir ./compliance_dossier
```

---

## 4. Non-Negotiable SAS → Databricks Semantic Invariants

- **Missing values (`.` / `._` / `.A`–`.Z`):** Sort *less than* `-inf` in SAS; `WHERE x < 0` in SAS **includes** missing values, and `SUM(a, b)` ignores `.`. Guard Spark inequalities with `isNull()` / `coalesce()`.
- **`PROC SORT NODUPKEY`:** Keeps the **first** row per BY-key after the full sort order → use `Window.partitionBy(...).orderBy(...)` + `row_number() == 1` (never nondeterministic `dropDuplicates()`).
- **`DATA` step `MERGE`:** Honor `IN=` flags (left/inner/full join) and remember later datasets overwrite shared non-BY columns; inspect SAS `.log` for repeat-BY many-to-many warnings.
- **`RETAIN` + `FIRST.` / `LAST.`:** Map stateful BY-group accumulators to explicit Spark Window functions or grouped aggregations.
- **Dates, strings & precision:** SAS epoch is `1960-01-01`; `INTCK('MONTH', a, b)` counts calendar month boundaries; preserve 18+ digit account IDs and leading-zero codes (ZIP/NDC) as strings (never float64); decode CP1252/Latin-1 SAS files cleanly.
- **Bug-for-bug vs. fix-forward waivers:** Default to exact parity. If you uncover a genuine legacy SAS bug (e.g., silent `LENGTH` truncation), do **not** silently diverge—propose a signed entry in `configs/parity_waivers.yaml` for human approval.
- **Never ship raw production PII/PHI to LLMs:** Use schemas, hazard codes, statistical profiles, and zero-egress `stratashift verify-uc` pushdown inside Databricks.
