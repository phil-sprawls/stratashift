# StrataShift Public SAS → Databricks Benchmark & Live Proof Results

Reproducible benchmark runs against canonical public SAS repositories and live **Databricks Free Edition** Unity Catalog tables:
- **PhUSE / CDISC Pilot 01** (`phuse-org/phuse-scripts`): untouched clinical trial `.sas` scripts (2,454 LOC) + native `.xpt` datasets (`adsl.xpt`, `adae.xpt`).
- **SAS HMEQ Credit Risk** (`sassoftware/sas-viya-dmml-pipelines`): 5,960 real rows across 4 migration waves (173,056 cells) verified by StrataShift's DuckDB 3-tier Parity Engine + SHA-256 Parity Certificates.
- **Databricks Free Edition (`verify-uc`)**: Zero-egress pushdown Spark SQL parity executed directly inside a Serverless SQL Warehouse via the Databricks SQL Statement Execution API v2.

---

## 1. SAS HMEQ (5,960 Rows, 4 Waves, 173,056 Cells)

| Date (UTC) | Mode | Provider / Models | Exec Mode | Parity Engine | HMEQ Parity | Unit Resolution (1st-Pass / Worker Repaired / Escalated / Blocked) | Cells Verified | Duration | Est. Cost |
| :--- | :--- | :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| 2026-12-16 | **DRY-RUN** | `dry-run (offline)` | `local_python` | `duckdb` | **100.0% (4/4)** | 4 / 0 / 0 / 0 | 173,056 / 173,056 | 9.41s | $0.00 |
| 2026-12-16 | **LIVE** | `gemini_interactions: gemini-4-neon / gemini-4-hydrogen` | `local_python` | `duckdb` | **100.0% (4/4)** | 2 / 1 / 1 / 0 *(Waves 0–1 resumed)* | 173,056 / 173,056 | 416.08s *(Waves 2–3)* | $0.3825 *(Waves 2–3)* |
| 2026-12-16 | **LIVE** | `gemini_interactions: gemini-3.8-flash` (homogeneous) | `local_python` | `duckdb` | **50.0% (2/4)** | 0 / 2 / 0 / 2 | 95,360 / 173,056 | 2,366.82s | $2.3028 |

### Key Benchmark Insights & Failure Taxonomy (Live Runs)
1. **The "2 Cells Out of 77,480" IEEE 754 Rounding Trap (`02_hmeq_feature_engineering`):** Both configurations hit **99.997%** cell parity (`5,958 / 5,960` rows, `2` bad cells on `loan_id=942` and `loan_id=2925`) due to `pandas.Series.round(4)` (`np.rint(x * 1e4) / 1e4` float64 round-half-to-even) diverging in opposite directions from Python's exact decimal `round(x, 4)` at exact half-points (`3793/4000 = 0.94825`, `3803/4000 = 0.95075`).
   - **`gemini-4-neon` (`thinking_level="xhigh"`)** diagnosed the exact binary64 rounding mechanism on Escalation #1 and hit **100.0% (77,480 / 77,480 cells, 0 bad cells)** (`cert_sha256=4e72ffc277cf345a`).
   - **`gemini-3.8-flash`** failed to diagnose the half-point divergence across all 6 attempts (4 worker + 2 escalation) and was safely blocked for human review by the deterministic DuckDB parity judge.
2. **Tiered Economics (Why Cheaper Models Often Cost More):** Despite much lower per-token pricing, homogeneous `gemini-3.8-flash` burned 4.35M input tokens across 19 repair/escalation attempts (**$2.30**, 39 min, 50% parity), whereas tiered `gemini-4-neon` + `gemini-4-hydrogen` achieved **100% parity** in a fraction of the time and cost.
3. **Failure Modes Observed on Homogeneous Flash:** Missing required `run_local()` entrypoint on early attempts (repaired on Waves 0–1), unresolved `SyntaxError` on Wave 3, and inability to diagnose subtle IEEE 754 float64 rounding semantics without frontier reasoning.

---

## 2. Live Zero-Egress Databricks Unity Catalog Proof (`stratashift verify-uc`)

Executed live against **Databricks Free Edition** (Serverless 2X-Small SQL Warehouse, Unity Catalog schema `workspace.stratashift_proof`, zero raw rows egressed):

| Test Case | Legacy UC Table | Target UC Table | Verdict | Score | Rows | Diff Samples (SHA-256 Redacted) | BIT_XOR(XXHASH64) Match | Certificate SHA-256 |
| :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **Exact Parity** | `workspace.stratashift_proof.hmeq_portfolio_legacy` | `workspace.stratashift_proof.hmeq_portfolio_target` | **PASSED** | `1.0000` | 24 / 24 | 0 | Match (`-1131667778389319557`) | `e8c7448b77934323` |
| **Injected 1-Cell Drift (+125.0)** | `workspace.stratashift_proof.hmeq_portfolio_legacy` | `workspace.stratashift_proof.hmeq_portfolio_drifted` | **FAILED** | `0.9583` | 24 / 24 | 1 | Mismatch (`4903288506462657728`) | Sealed & recorded |

### Zero-Rewrite Unity Catalog Routing View Cutover Proof (`v0.3.0`)
Verified live via `sync_uc_routing_views` on Databricks Free Edition (`workspace.stratashift_routing.gold_hmeq_portfolio_summary`):
- **Phase 1 (`SAS_HYDRATED`):** Atomic view created pointing to `workspace.stratashift_proof.hmeq_portfolio_legacy`.
- **Phase 2 (`PARITY_CERTIFIED`):** After recording passing certificate `cert_uc_hmeq_portfolio_target_a68c45d2`, view atomically flipped to `workspace.stratashift_proof.hmeq_portfolio_target` serving **24 live rows** with zero downstream code changes.

---

## Reproduce Locally

```bash
# 1. Offline zero-API-key proof
python benchmarks/public_proof/run_public_proof.py --suite all --dry-run

# 2. Live LLM proof (requires GEMINI_API_KEY or Enterprise AI Gateway token in .env)
python benchmarks/public_proof/run_public_proof.py --suite all --write-results benchmarks/RESULTS.md

# 3. Live zero-egress Unity Catalog proof (requires DATABRICKS_HOST + DATABRICKS_TOKEN in .env)
stratashift verify-uc <legacy_cat.sch.tbl> <target_cat.sch.tbl> \
  --keys <k1,k2> --columns <c1,c2> --numeric <c2> --out cert_uc.json
```
