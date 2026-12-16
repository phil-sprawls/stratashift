# StrataShift Public SAS → Databricks Benchmark Results

Reproducible benchmark runs against canonical public SAS repositories:
- **PhUSE / CDISC Pilot 01** (`phuse-org/phuse-scripts`): untouched clinical trial `.sas` scripts + `.xpt` datasets.
- **SAS HMEQ Credit Risk** (`sassoftware/sas-viya-dmml-pipelines`): 5,960 real rows across 4 migration waves + 3-tier SHA-256 Parity Certificates.

| Date (UTC) | Mode | Provider / Models | Exec Mode | HMEQ Parity | 1st-Pass / Repaired / Escalated | Cells Verified | Duration | Est. Cost |
| :--- | :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| 2026-12-16 02:32 | **DRY-RUN** | `dry-run (offline)` | `local_python` | 100.0% (4/4) | 4 / 0 / 0 | 173,056 | 9.41s | $0.0256 |
