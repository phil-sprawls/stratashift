"""Public Proof Benchmark Harness for StrataShift.

Downloads REAL publicly available SAS scripts and public datasets from GitHub:
1. `phuse_cdisc` — Official PhUSE / CDISC Pilot 01 clinical trial `.sas` scripts
   and `.xpt` datasets (`phuse-org/phuse-scripts`).
2. `sas_hmeq` — Official SAS Software 5,960-row `hmeq.csv` home-equity credit
   risk dataset (`sassoftware/sas-viya-dmml-pipelines`) paired with a 4-script
   multi-wave SAS ETL + feature engineering + portfolio summary pipeline.

Proves StrataShift end-to-end:
- Static SAS parsing, semantic hazard detection, and topological wave DAG planning
  on untouched third-party public SAS scripts.
- Live Gemini 4 Neon + Hydrogen swarm migration & automated 3-tier SHA-256 Parity
  Certification on 5,960 real rows of public financial data.

Usage:
    # Live proof with Gemini 4 Neon + Hydrogen:
    export GEMINI_API_KEY="your-key"
    python benchmarks/public_proof/run_public_proof.py --suite all

    # Zero-key offline proof (still downloads real public data & proves 3-tier parity):
    python benchmarks/public_proof/run_public_proof.py --suite all --dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import shutil
import sys
import urllib.request
from pathlib import Path
from typing import Any

import yaml

from stratashift.agents.gemini_runtime import AgentBackend, create_backend
from stratashift.agents.neon_orchestrator import NeonOrchestrator
from stratashift.config import MigrationConfig, load_local_env
from stratashift.models import WavePlan
from stratashift.parity.loaders import load_dataset
from stratashift.plugins import DAGWavePlanner, registry
from stratashift.reporting import ReportGenerator
from stratashift.state import StateStore

BENCHMARK_DIR = Path(__file__).resolve().parent
load_local_env(BENCHMARK_DIR.parents[1])
MANIFEST_PATH = BENCHMARK_DIR / "manifest.yaml"


def _download_file(url: str, dest: Path) -> tuple[int, str]:
    """Download a public file over HTTPS and return (size_bytes, sha256)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "StrataShift-PublicProof/0.1 (+https://github.com/stratashift)"},
    )
    with urllib.request.urlopen(req, timeout=45) as resp:
        data = resp.read()
    dest.write_bytes(data)
    return len(data), hashlib.sha256(data).hexdigest()


def run_phuse_cdisc_proof(
    suite_cfg: dict[str, Any],
    work_dir: Path,
) -> dict[str, Any]:
    """Download untouched PhUSE/CDISC public SAS scripts + .xpt data and analyze them."""
    print(f"\n=== Proof Suite 1: {suite_cfg['name']} ===")
    phuse_dir = work_dir / "phuse_cdisc"
    scripts_dir = phuse_dir / "sas_source"
    data_dir = phuse_dir / "public_data"

    downloaded_scripts: list[dict[str, Any]] = []
    for item in suite_cfg.get("scripts", []):
        target = scripts_dir / item["filename"]
        try:
            size, sha = _download_file(item["url"], target)
            downloaded_scripts.append(
                {"filename": item["filename"], "url": item["url"], "bytes": size, "sha256": sha}
            )
            print(f"  [DOWNLOADED] {item['filename']} ({size:,} bytes, sha256={sha[:12]})")
        except Exception as exc:  # noqa: BLE001
            print(f"  [WARN] Could not fetch {item['url']}: {exc}")

    downloaded_data: list[dict[str, Any]] = []
    for item in suite_cfg.get("datasets", []):
        target = data_dir / item["filename"]
        try:
            size, sha = _download_file(item["url"], target)
            row_count = None
            col_count = None
            try:
                ds = load_dataset(target)
                row_count = len(ds.rows)
                col_count = len(ds.columns)
            except ImportError:
                pass
            downloaded_data.append(
                {
                    "filename": item["filename"],
                    "url": item["url"],
                    "bytes": size,
                    "sha256": sha,
                    "rows": row_count,
                    "columns": col_count,
                }
            )
            extra = f", {row_count} rows x {col_count} cols" if row_count is not None else ""
            print(f"  [DOWNLOADED] {item['filename']} ({size:,} bytes{extra}, sha256={sha[:12]})")
        except Exception as exc:  # noqa: BLE001
            print(f"  [WARN] Could not fetch {item['url']}: {exc}")

    plan: WavePlan | None = None
    if downloaded_scripts:
        sas_plugin = registry.get_source("sas")
        units = sas_plugin.discover(scripts_dir)
        plan = DAGWavePlanner().build_plan(
            project_name="phuse-cdisc-public-proof",
            source_platform="sas",
            target_platform="databricks",
            units=units,
        )
        (phuse_dir / "wave_plan.json").write_text(plan.model_dump_json(indent=2), encoding="utf-8")
        print(
            f"  [DISCOVERED] {len(plan.units)} real PhUSE SAS units | "
            f"{len(plan.edges)} edges | {len(plan.waves)} waves | "
            f"{plan.total_hazards} SAS->Spark hazards detected"
        )
        for u in plan.units:
            haz = ", ".join(h.code for h in u.hazards) or "None"
            print(
                f"    - Wave {u.wave_index} | {u.source_path} "
                f"(LOC={u.line_count}, complexity={u.complexity_score:.1f}, hazards=[{haz}])"
            )

    return {
        "suite": "phuse_cdisc",
        "scripts": downloaded_scripts,
        "datasets": downloaded_data,
        "wave_plan": plan.model_dump(mode="json") if plan else None,
    }


async def run_hmeq_credit_proof(
    suite_cfg: dict[str, Any],
    work_dir: Path,
    *,
    dry_run: bool,
    max_workers: int,
    custom_baselines_dir: Path | None = None,
    provider: str = "gemini_interactions",
    primary_model: str | None = None,
    worker_model: str | None = None,
    gateway_url: str | None = None,
    execution_mode: str = "local_python",
    resume: bool = False,
) -> dict[str, Any]:
    """Download official 5,960-row SAS HMEQ dataset and run full parity proof."""
    print(f"\n=== Proof Suite 2: {suite_cfg['name']} ===")
    hmeq_work = work_dir / "sas_hmeq"
    inputs_dir = hmeq_work / "golden_inputs"
    baselines_dir = custom_baselines_dir or (hmeq_work / "golden_baselines")
    output_dir = hmeq_work / "migrated_output"
    state_db = hmeq_work / ".stratashift" / "state.db"

    hmeq_item = suite_cfg["datasets"][0]
    raw_hmeq_path = inputs_dir / hmeq_item["filename"]
    if raw_hmeq_path.exists():
        data = raw_hmeq_path.read_bytes()
        size, sha = len(data), hashlib.sha256(data).hexdigest()
    else:
        size, sha = _download_file(hmeq_item["url"], raw_hmeq_path)
    raw_ds = load_dataset(raw_hmeq_path)
    print(
        f"  [READY] {hmeq_item['filename']} ({size:,} bytes, {len(raw_ds.rows):,} rows x {len(raw_ds.columns)} cols, sha256={sha[:12]})"
    )

    # Generate deterministic SAS reference baselines unless user supplied live SAS exports
    if custom_baselines_dir is None:
        if str(BENCHMARK_DIR) not in sys.path:
            sys.path.insert(0, str(BENCHMARK_DIR))
        from hmeq_reference_oracle import generate_hmeq_baselines

        generated = generate_hmeq_baselines(raw_hmeq_path, baselines_dir)
        print(f"  [BASELINES] Generated {len(generated)} reference golden baselines from real HMEQ CSV.")

    source_dir = (BENCHMARK_DIR / suite_cfg["local_workflow_dir"]).resolve()

    cfg = MigrationConfig(
        project_name="public-proof-sas-hmeq-5960",
        source_platform="sas",
        target_platform="databricks",
        source_dir=source_dir,
        output_dir=output_dir,
        golden_inputs_dir=inputs_dir,
        golden_baselines_dir=baselines_dir,
        state_db_path=state_db,
        dataset_keys=suite_cfg.get("dataset_keys", {}),
    )
    cfg.models.dry_run = dry_run
    cfg.models.gateway.provider = provider  # type: ignore[assignment]
    if primary_model:
        cfg.models.primary_model = primary_model
    if worker_model:
        cfg.models.worker_model = worker_model
    if gateway_url:
        cfg.models.gateway.base_url = gateway_url
    cfg.databricks.execution_mode = execution_mode  # type: ignore[assignment]
    cfg.swarm.max_parallel_workers = max_workers

    source_plugin = registry.get_source("sas")
    target_plugin = registry.get_target("databricks")
    state = StateStore(cfg.state_db_path)

    units = source_plugin.discover(cfg.source_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=cfg.project_name,
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )

    backend: AgentBackend
    if dry_run:
        backend = _HMEQDryRunBackend()
    else:
        backend = create_backend(cfg.models)

    orchestrator = NeonOrchestrator(
        config=cfg,
        source_plugin=source_plugin,
        target_plugin=target_plugin,
        backend=backend,
        state=state,
        on_progress=lambda msg: print(msg),
    )

    metrics = await orchestrator.run_migration(plan, resume=resume)

    reporter = ReportGenerator(state)
    md_path = reporter.generate_markdown(output_dir / "migration_report.md")
    html_path = reporter.generate_html(output_dir / "migration_report.html")
    certs = state.list_certificates()

    print(
        f"\n  [RESULT] Parity Pass Rate: {metrics.parity_pass_rate * 100:.1f}% "
        f"({metrics.units_verified}/{metrics.total_units} units) | "
        f"Autonomy: {metrics.autonomy_rate * 100:.1f}% | "
        f"Duration: {metrics.total_duration_seconds:.2f}s"
    )
    for c in certs:
        status = "PROVEN" if c.passed else "FAILED"
        print(
            f"    - {c.dataset_name}: {status} "
            f"(rows={c.legacy_row_count}/{c.target_row_count}, "
            f"cells={c.total_cells_compared:,}, bad_cells={c.mismatched_cell_count}, "
            f"cert_sha256={c.certificate_sha256[:16]})"
        )
    print(f"  [REPORTS] {md_path}\n            {html_path}")

    return {
        "suite": "sas_hmeq",
        "dataset_sha256": sha,
        "input_rows": len(raw_ds.rows),
        "metrics": metrics.model_dump(mode="json"),
        "certificates": [c.model_dump(mode="json") for c in certs],
        "report_md": str(md_path),
        "report_html": str(html_path),
    }


class _HMEQDryRunBackend:
    """Offline deterministic backend for proving the 5,960-row public HMEQ suite without API keys."""

    async def run_agent(
        self,
        *,
        model: str,
        thinking_level: str,
        system_instruction: str,
        prompt: str,
        tools: Any = None,
        max_turns: int = 12,
        context: dict[str, Any] | None = None,
    ) -> Any:
        import json
        import time

        from stratashift.agents.gemini_runtime import AgentResponse

        del thinking_level, system_instruction, tools, max_turns
        started = time.perf_counter()
        ctx = context or {}
        role = ctx.get("role", "")
        unit_id = str(ctx.get("unit_id", ""))

        if role == "neon_architecture_contract":
            payload = {
                "naming_conventions": {
                    "catalog": "enterprise_migration",
                    "bronze_schema": "bronze_raw",
                    "silver_schema": "silver_curated",
                    "gold_schema": "gold_analytics",
                },
                "shared_utilities_module": "shared/sas_compat.py",
                "shared_utilities_code": _HMEQ_COMPAT_CODE,
                "semantic_rules": [
                    "Capture missingness indicator flags BEFORE imputing missing numeric values to 0.",
                    "Map SAS PROC FORMAT ltv_band_fmt and dti_band_fmt with explicit missing branches.",
                    "Preserve SAS _N_ 1-based row sequence for loan_id surrogate keys.",
                ],
                "table_mapping": {
                    "silver.hmeq_clean": "enterprise_migration.silver_curated.hmeq_clean",
                    "silver.hmeq_features": "enterprise_migration.silver_curated.hmeq_features",
                    "gold.hmeq_portfolio_summary": "enterprise_migration.gold_analytics.hmeq_portfolio_summary",
                },
                "wave_notes": {"0": "Shared formats", "1": "Cleanse/Impute", "2": "Features", "3": "Summary"},
            }
        else:
            code = _HMEQ_UNIT_TEMPLATES.get(unit_id, _HMEQ_FALLBACK_CODE)
            payload = {
                "code": code,
                "test_code": f"def test_{unit_id}_placeholder() -> None:\n    assert True\n",
                "translation_notes": [f"Deterministic dry-run translation for {unit_id}."],
                "hazards_addressed": list(ctx.get("hazard_codes", [])),
            }

        text = json.dumps(payload, indent=2)
        return AgentResponse(
            text=text,
            model=model,
            interaction_id=f"dryrun_hmeq_{unit_id}",
            input_tokens=max(200, len(prompt) // 4),
            output_tokens=max(200, len(text) // 4),
            duration_ms=(time.perf_counter() - started) * 1000.0,
        )


_HMEQ_COMPAT_CODE = '''"""Shared HMEQ SAS-to-Databricks compatibility helpers."""

from __future__ import annotations

from typing import Any


def is_sas_missing(val: Any) -> bool:
    if val is None:
        return True
    return str(val).strip() in ("", ".", "NA", "NaN", "nan", "null", "NULL")


def to_float_or_none(val: Any) -> float | None:
    return None if is_sas_missing(val) else float(str(val).strip())


def format_ltv_band(cltv: float | None) -> str:
    if cltv is None:
        return "UNKNOWN"
    if cltv < 0.60:
        return "LOW_LTV"
    if cltv < 0.85:
        return "MODERATE_LTV"
    return "HIGH_LTV"


def format_dti_band(dti: float | None) -> str:
    if dti is None:
        return "MISSING_DTI"
    if dti < 30.0:
        return "HEALTHY"
    if dti < 43.0:
        return "ELEVATED"
    return "STRESSED"
'''

_HMEQ_FALLBACK_CODE = '''"""Migrated HMEQ macro/format utility module."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from shared.sas_compat import format_dti_band, format_ltv_band


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    del inputs_dir, outputs_dir
    return {}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    from pyspark.sql.types import StringType

    spark.udf.register("sas_ltv_band_fmt", format_ltv_band, StringType())
    spark.udf.register("sas_dti_band_fmt", format_dti_band, StringType())
    _ = catalog
'''

_HMEQ_UNIT_TEMPLATES: dict[str, str] = {
    "macros__hmeq_formats": _HMEQ_FALLBACK_CODE,
    "01_hmeq_cleanse_impute": '''"""Migrated Databricks job: 01_hmeq_cleanse_impute.sas -> silver_curated.hmeq_clean."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from shared.sas_compat import is_sas_missing, to_float_or_none


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    src = inputs_dir / "hmeq.csv"
    outputs_dir.mkdir(parents=True, exist_ok=True)
    dest = outputs_dir / "hmeq_clean.csv"

    rows: list[dict[str, Any]] = []
    with src.open("r", encoding="utf-8", newline="") as f:
        for idx, raw in enumerate(csv.DictReader(f), start=1):
            row = {k.strip().upper(): v for k, v in raw.items()}
            bad = int(float(row["BAD"])) if not is_sas_missing(row.get("BAD")) else 0
            debtinc = to_float_or_none(row.get("DEBTINC"))
            derog_raw = to_float_or_none(row.get("DEROG"))
            rows.append(
                {
                    "loan_id": idx,
                    "bad": bad,
                    "loan": round(to_float_or_none(row.get("LOAN")) or 0.0, 2),
                    "mortdue": round(to_float_or_none(row.get("MORTDUE")) or 0.0, 2),
                    "value": round(to_float_or_none(row.get("VALUE")) or 0.0, 2),
                    "reason": str(row.get("REASON") or "").strip().upper() or "OTHER",
                    "job": str(row.get("JOB") or "").strip().upper() or "OTHER",
                    "yoj": to_float_or_none(row.get("YOJ")) or 0.0,
                    "derog": derog_raw or 0.0,
                    "delinq": to_float_or_none(row.get("DELINQ")) or 0.0,
                    "clage": round(to_float_or_none(row.get("CLAGE")) or 0.0, 2),
                    "ninq": to_float_or_none(row.get("NINQ")) or 0.0,
                    "clno": to_float_or_none(row.get("CLNO")) or 0.0,
                    "debtinc": round(debtinc, 4) if debtinc is not None else "",
                    "debtinc_missing_flag": 1 if debtinc is None else 0,
                    "derog_missing_flag": 1 if derog_raw is None else 0,
                }
            )

    with dest.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    return {"hmeq_clean": dest}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    df = spark.table(f"{catalog}.bronze_raw.hmeq")
    w = Window.orderBy(F.monotonically_increasing_id())
    out = (
        df.withColumn("loan_id", F.row_number().over(w))
        .withColumn("debtinc_missing_flag", F.when(F.col("DEBTINC").isNull(), 1).otherwise(0))
        .withColumn("derog_missing_flag", F.when(F.col("DEROG").isNull(), 1).otherwise(0))
        .withColumn("reason", F.coalesce(F.nullif(F.upper(F.trim(F.col("REASON"))), F.lit("")), F.lit("OTHER")))
        .withColumn("job", F.coalesce(F.nullif(F.upper(F.trim(F.col("JOB"))), F.lit("")), F.lit("OTHER")))
        .withColumn("loan", F.round(F.coalesce(F.col("LOAN").cast("double"), F.lit(0.0)), 2))
        .withColumn("mortdue", F.round(F.coalesce(F.col("MORTDUE").cast("double"), F.lit(0.0)), 2))
        .withColumn("value", F.round(F.coalesce(F.col("VALUE").cast("double"), F.lit(0.0)), 2))
        .withColumn("yoj", F.coalesce(F.col("YOJ").cast("double"), F.lit(0.0)))
        .withColumn("derog", F.coalesce(F.col("DEROG").cast("double"), F.lit(0.0)))
        .withColumn("delinq", F.coalesce(F.col("DELINQ").cast("double"), F.lit(0.0)))
        .withColumn("clage", F.round(F.coalesce(F.col("CLAGE").cast("double"), F.lit(0.0)), 2))
        .withColumn("ninq", F.coalesce(F.col("NINQ").cast("double"), F.lit(0.0)))
        .withColumn("clno", F.coalesce(F.col("CLNO").cast("double"), F.lit(0.0)))
        .withColumn("debtinc", F.round(F.col("DEBTINC").cast("double"), 4))
        .select(
            "loan_id", F.col("BAD").cast("int").alias("bad"), "loan", "mortdue", "value",
            "reason", "job", "yoj", "derog", "delinq", "clage", "ninq", "clno",
            "debtinc", "debtinc_missing_flag", "derog_missing_flag",
        )
    )
    out.write.mode("overwrite").format("delta").saveAsTable(f"{catalog}.silver_curated.hmeq_clean")
''',
    "02_hmeq_feature_engineering": '''"""Migrated Databricks job: 02_hmeq_feature_engineering.sas -> silver_curated.hmeq_features."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from shared.sas_compat import format_dti_band, format_ltv_band, to_float_or_none


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    del inputs_dir
    src = outputs_dir / "hmeq_clean.csv"
    dest = outputs_dir / "hmeq_features.csv"

    rows: list[dict[str, Any]] = []
    with src.open("r", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            loan = float(r["loan"])
            mortdue = float(r["mortdue"])
            value = float(r["value"])
            derog = float(r["derog"])
            delinq = float(r["delinq"])
            debtinc = to_float_or_none(r.get("debtinc"))

            cltv = round((loan + mortdue) / value, 4) if value > 0 else None
            rows.append(
                {
                    "loan_id": int(r["loan_id"]),
                    "bad": int(r["bad"]),
                    "job_category": r["job"],
                    "reason": r["reason"],
                    "loan": loan,
                    "mortdue": mortdue,
                    "value": value,
                    "cltv_ratio": cltv if cltv is not None else "",
                    "ltv_band": format_ltv_band(cltv),
                    "debtinc": round(debtinc, 4) if debtinc is not None else "",
                    "dti_band": format_dti_band(debtinc),
                    "severe_credit_event": 1 if (derog >= 2.0 or delinq >= 2.0) else 0,
                    "debtinc_missing_flag": int(r["debtinc_missing_flag"]),
                }
            )

    with dest.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    return {"hmeq_features": dest}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    from pyspark.sql import functions as F

    df = spark.table(f"{catalog}.silver_curated.hmeq_clean")
    cltv = F.when(F.col("value") > 0, F.round((F.col("loan") + F.col("mortdue")) / F.col("value"), 4))
    out = (
        df.withColumn("cltv_ratio", cltv)
        .withColumn(
            "ltv_band",
            F.when(F.col("cltv_ratio").isNull(), "UNKNOWN")
            .when(F.col("cltv_ratio") < 0.60, "LOW_LTV")
            .when(F.col("cltv_ratio") < 0.85, "MODERATE_LTV")
            .otherwise("HIGH_LTV"),
        )
        .withColumn(
            "dti_band",
            F.when(F.col("debtinc").isNull(), "MISSING_DTI")
            .when(F.col("debtinc") < 30.0, "HEALTHY")
            .when(F.col("debtinc") < 43.0, "ELEVATED")
            .otherwise("STRESSED"),
        )
        .withColumn(
            "severe_credit_event",
            F.when((F.col("derog") >= 2) | (F.col("delinq") >= 2), 1).otherwise(0),
        )
        .select(
            "loan_id", "bad", F.col("job").alias("job_category"), "reason",
            "loan", "mortdue", "value", "cltv_ratio", "ltv_band",
            "debtinc", "dti_band", "severe_credit_event", "debtinc_missing_flag",
        )
    )
    out.write.mode("overwrite").format("delta").saveAsTable(f"{catalog}.silver_curated.hmeq_features")
''',
    "03_hmeq_portfolio_summary": '''"""Migrated Databricks job: 03_hmeq_portfolio_summary.sas -> gold_analytics.hmeq_portfolio_summary."""

from __future__ import annotations

import csv
from collections import defaultdict
from pathlib import Path
from typing import Any


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    del inputs_dir
    src = outputs_dir / "hmeq_features.csv"
    dest = outputs_dir / "hmeq_portfolio_summary.csv"

    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    with src.open("r", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            grouped[(r["job_category"], r["ltv_band"])].append(r)

    summary: list[dict[str, Any]] = []
    for (job_cat, ltv_b) in sorted(grouped.keys()):
        grp = grouped[(job_cat, ltv_b)]
        cnt = len(grp)
        defaults = sum(int(r["bad"]) for r in grp)
        vol = sum(float(r["loan"]) for r in grp)
        severe = sum(int(r["severe_credit_event"]) for r in grp)
        miss_dti = sum(int(r["debtinc_missing_flag"]) for r in grp)
        summary.append(
            {
                "job_category": job_cat,
                "ltv_band": ltv_b,
                "loan_count": cnt,
                "default_count": defaults,
                "default_rate": round(defaults / cnt, 4),
                "total_loan_volume": round(vol, 2),
                "avg_loan_amount": round(vol / cnt, 2),
                "severe_event_loans": severe,
                "missing_dti_loans": miss_dti,
            }
        )

    with dest.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(summary[0].keys()))
        writer.writeheader()
        writer.writerows(summary)
    return {"hmeq_portfolio_summary": dest}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    from pyspark.sql import functions as F

    df = spark.table(f"{catalog}.silver_curated.hmeq_features")
    summary = (
        df.groupBy("job_category", "ltv_band")
        .agg(
            F.count("*").alias("loan_count"),
            F.sum("bad").alias("default_count"),
            F.round(F.sum("bad") / F.count("*"), 4).alias("default_rate"),
            F.round(F.sum("loan"), 2).alias("total_loan_volume"),
            F.round(F.avg("loan"), 2).alias("avg_loan_amount"),
            F.sum("severe_credit_event").alias("severe_event_loans"),
            F.sum("debtinc_missing_flag").alias("missing_dti_loans"),
        )
        .orderBy("job_category", "ltv_band")
    )
    summary.write.mode("overwrite").format("delta").saveAsTable(
        f"{catalog}.gold_analytics.hmeq_portfolio_summary"
    )
''',
}


def _write_benchmark_results_md(
    dest: Path,
    *,
    mode_label: str,
    provider: str,
    primary_model: str,
    worker_model: str,
    execution_mode: str,
    hmeq_res: dict[str, Any] | None,
    phuse_res: dict[str, Any] | None,
) -> Path:
    """Write or append a structured Markdown row to `benchmarks/RESULTS.md`."""
    from datetime import UTC, datetime

    header = (
        "# StrataShift Public SAS → Databricks Benchmark Results\n\n"
        "Reproducible benchmark runs against canonical public SAS repositories:\n"
        "- **PhUSE / CDISC Pilot 01** (`phuse-org/phuse-scripts`): untouched clinical trial `.sas` scripts + `.xpt` datasets.\n"
        "- **SAS HMEQ Credit Risk** (`sassoftware/sas-viya-dmml-pipelines`): 5,960 real rows across 4 migration waves + 3-tier SHA-256 Parity Certificates.\n\n"
        "| Date (UTC) | Mode | Provider / Models | Exec Mode | HMEQ Parity | 1st-Pass / Repaired / Escalated | Cells Verified | Duration | Est. Cost |\n"
        "| :--- | :--- | :--- | :--- | :---: | :---: | :---: | :---: | :---: |\n"
    )
    if not dest.exists():
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(header, encoding="utf-8")

    ts = datetime.now(UTC).strftime("%Y-%m-%d %H:%M")
    if hmeq_res:
        m = hmeq_res["metrics"]
        certs = hmeq_res["certificates"]
        latest_by_ds: dict[tuple[str, str], dict[str, Any]] = {}
        for c in certs:
            latest_by_ds[(str(c.get("unit_id", "")), str(c.get("dataset_name", "")))] = c
        cells = sum(int(c.get("total_cells_compared", 0)) for c in latest_by_ds.values())
        parity_str = f"{m['parity_pass_rate'] * 100:.1f}% ({m['units_verified']}/{m['total_units']})"
        res_str = f"{m['units_autonomous_first_pass']} / {m['units_repaired_by_hydrogen']} / {m['units_resolved_by_neon']}"
        dur_str = f"{m['total_duration_seconds']:.2f}s"
        cost_str = f"${m['estimated_cost_usd']:.4f}"
    else:
        cells = 0
        parity_str = "—"
        res_str = "—"
        dur_str = "—"
        cost_str = "$0.0000"

    model_desc = "dry-run (offline)" if mode_label == "DRY-RUN" else f"{provider}: {primary_model} / {worker_model}"
    row = (
        f"| {ts} | **{mode_label}** | `{model_desc}` | `{execution_mode}` | "
        f"{parity_str} | {res_str} | {cells:,} | {dur_str} | {cost_str} |\n"
    )
    with dest.open("a", encoding="utf-8") as f:
        f.write(row)
    _ = phuse_res
    return dest


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Prove StrataShift against publicly available SAS scripts and datasets."
    )
    parser.add_argument(
        "--suite",
        choices=["all", "phuse", "hmeq"],
        default="all",
        help="Which public benchmark suite to execute.",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=BENCHMARK_DIR / "artifacts",
        help="Directory where downloaded public datasets, scripts, and proof outputs are stored.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Use offline deterministic backend instead of live LLM API calls.",
    )
    parser.add_argument(
        "--provider",
        choices=["gemini_interactions", "anthropic_gateway", "openai_gateway"],
        default="gemini_interactions",
        help="LLM backend provider for live runs.",
    )
    parser.add_argument("--primary-model", default=None, help="Override primary orchestrator model name.")
    parser.add_argument("--worker-model", default=None, help="Override parallel worker model name.")
    parser.add_argument("--gateway-url", default=None, help="Base URL when using anthropic_gateway or openai_gateway.")
    parser.add_argument(
        "--execution-mode",
        choices=["local_python", "local_duckdb", "pyspark_local"],
        default="local_python",
        help="Verification execution mode.",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=4,
        help="Max concurrent worker subagents per wave.",
    )
    parser.add_argument(
        "--baselines-dir",
        type=Path,
        default=None,
        help="Optional directory of live SAS-exported baselines for HMEQ instead of the Python reference oracle.",
    )
    parser.add_argument(
        "--write-results",
        type=Path,
        default=None,
        help="Optional Markdown file (e.g., benchmarks/RESULTS.md) to append benchmark summary metrics.",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Resume from existing SQLite checkpoint, skipping already parity-verified units.",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="Remove previous benchmark artifacts before running.",
    )
    args = parser.parse_args()

    manifest = yaml.safe_load(MANIFEST_PATH.read_text(encoding="utf-8"))
    work_dir = args.work_dir.resolve()
    if args.clean and work_dir.exists():
        shutil.rmtree(work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)

    phuse_res = None
    hmeq_res = None
    if args.suite in ("all", "phuse"):
        phuse_res = run_phuse_cdisc_proof(manifest["suites"]["phuse_cdisc"], work_dir)

    if args.suite in ("all", "hmeq"):
        hmeq_res = asyncio.run(
            run_hmeq_credit_proof(
                manifest["suites"]["sas_hmeq"],
                work_dir,
                dry_run=args.dry_run,
                max_workers=args.max_workers,
                custom_baselines_dir=args.baselines_dir,
                provider=args.provider,
                primary_model=args.primary_model,
                worker_model=args.worker_model,
                gateway_url=args.gateway_url,
                execution_mode=args.execution_mode,
                resume=args.resume,
            )
        )

    if args.write_results:
        cfg_defaults = MigrationConfig()
        out = _write_benchmark_results_md(
            args.write_results,
            mode_label="DRY-RUN" if args.dry_run else "LIVE",
            provider=args.provider,
            primary_model=args.primary_model or cfg_defaults.models.primary_model,
            worker_model=args.worker_model or cfg_defaults.models.worker_model,
            execution_mode=args.execution_mode,
            hmeq_res=hmeq_res,
            phuse_res=phuse_res,
        )
        print(f"  [BENCHMARK TABLE] Appended results to {out}")


if __name__ == "__main__":
    main()
