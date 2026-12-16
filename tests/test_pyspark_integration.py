"""Real PySpark integration tests for `stratashift.compat.pyspark_sas` and `pyspark_local` verifier.

Automatically skipped on local dev machines without Java/PySpark installed;
runs live in GitHub Actions (`pyspark-integration` job on Ubuntu + Java 17).
"""

from __future__ import annotations

import csv
import importlib.util
import shutil
from pathlib import Path
from typing import Any

import pytest

_HAS_PYSPARK = importlib.util.find_spec("pyspark") is not None and shutil.which("java") is not None

pytestmark = pytest.mark.skipif(
    not _HAS_PYSPARK,
    reason="Requires both `pyspark` and a local `java` runtime (runs live in GitHub Actions CI).",
)


@pytest.fixture(scope="module")
def spark_session() -> Any:
    from pyspark.sql import SparkSession  # type: ignore[import-not-found]

    spark = (
        SparkSession.builder.master("local[2]")
        .appName("stratashift-ci-pyspark")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def test_real_pyspark_sas_compat_primitives(spark_session: Any) -> None:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    from stratashift.compat.pyspark_sas import (
        spark_apply_format,
        spark_intck_months,
        spark_nodupkey,
        spark_sas_date_from_days,
        spark_sas_lt,
        spark_sas_merge,
        spark_sas_missing_to_null,
        spark_sas_sum,
    )

    df = spark_session.createDataFrame(
        [
            ("C1", "2026-01-31", "2026-02-01", "2026-02-10", "ne", ".", 10.0, None, 0),
            ("C1", "2026-01-31", "2026-02-01", "2026-01-01", "mw", "5.0", 20.0, 5.0, 10),
            ("C2", "2025-12-31", "2026-01-01", "2026-02-01", "so", "._", None, None, 366),
        ],
        ["id", "d1", "d2", "updated_at", "reg", "raw_num", "a", "b", "sas_days"],
    )

    res = (
        df.withColumn("months", spark_intck_months("d1", "d2"))
        .withColumn("region_name", spark_apply_format("reg", {"NE": "Northeast", "MW": "Midwest"}))
        .withColumn("norm_num", spark_sas_missing_to_null("raw_num"))
        .withColumn("s_sum", spark_sas_sum("a", "b"))
        .withColumn("lt_zero", spark_sas_lt("a", 0))
        .withColumn("py_date", spark_sas_date_from_days("sas_days"))
    )
    deduped = spark_nodupkey(res, by_cols=["id"], order_cols=[F.col("updated_at").desc()])
    rows = {r["id"]: r for r in deduped.collect()}

    assert len(rows) == 2
    assert rows["C1"]["updated_at"] == "2026-02-10"
    assert rows["C1"]["months"] == 1
    assert rows["C1"]["region_name"] == "Northeast"
    assert rows["C1"]["norm_num"] is None
    assert rows["C1"]["s_sum"] == pytest.approx(10.0)
    assert rows["C1"]["lt_zero"] is False
    assert str(rows["C1"]["py_date"]) == "1960-01-01"

    assert rows["C2"]["region_name"] == "Unknown"
    assert rows["C2"]["s_sum"] is None
    assert rows["C2"]["lt_zero"] is True  # SAS missing < 0 evaluates True
    assert str(rows["C2"]["py_date"]) == "1961-01-01"

    # SAS MERGE right-hand column overwrite semantics
    left_df = spark_session.createDataFrame([("K1", "old", 1), ("K2", "keep", 2)], ["k", "shared", "l_only"])
    right_df = spark_session.createDataFrame([("K1", "new", 99)], ["k", "shared", "r_only"])
    merged = {r["k"]: r for r in spark_sas_merge(left_df, right_df, by_cols=["k"], how="left").collect()}
    assert merged["K1"]["shared"] == "new"
    assert merged["K2"]["shared"] == "keep"
    assert merged["K1"]["r_only"] == 99


def test_real_pyspark_local_verifier_end_to_end(spark_session: Any, tmp_path: Path) -> None:
    from stratashift.config import MigrationConfig
    from stratashift.models import GeneratedArtifact, MigrationUnit
    from stratashift.parity.verifier import ParityVerifier

    inputs_dir = tmp_path / "inputs"
    baselines_dir = tmp_path / "baselines"
    out_dir = tmp_path / "out"
    jobs_dir = out_dir / "jobs"
    inputs_dir.mkdir()
    baselines_dir.mkdir()
    jobs_dir.mkdir(parents=True)

    with (inputs_dir / "raw_accounts.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["acct_id", "updated_at", "region_code", "balance"])
        w.writeheader()
        w.writerows(
            [
                {"acct_id": "A1", "updated_at": "2026-01-01", "region_code": "NE", "balance": "100.0"},
                {"acct_id": "A1", "updated_at": "2026-02-01", "region_code": "NE", "balance": "250.5"},
                {"acct_id": "A2", "updated_at": "2026-01-15", "region_code": "MW", "balance": "50.0"},
            ]
        )

    with (baselines_dir / "accounts_clean.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["acct_id", "region_name", "balance"])
        w.writeheader()
        w.writerows(
            [
                {"acct_id": "A1", "region_name": "Northeast", "balance": "250.5"},
                {"acct_id": "A2", "region_name": "Midwest", "balance": "50.0"},
            ]
        )

    job_code = '''
from pyspark.sql import functions as F
from stratashift.compat.pyspark_sas import spark_apply_format, spark_nodupkey


def run_databricks(spark, catalog="enterprise_migration"):
    raw = spark.table(f"{catalog}.bronze_raw.raw_accounts")
    deduped = spark_nodupkey(raw, by_cols=["acct_id"], order_cols=[F.col("updated_at").desc()])
    cleaned = deduped.select(
        "acct_id",
        spark_apply_format("region_code", {"NE": "Northeast", "MW": "Midwest"}).alias("region_name"),
        F.round(F.col("balance").cast("double"), 2).alias("balance"),
    )
    cleaned.write.mode("overwrite").format("delta").saveAsTable(
        f"{catalog}.silver_curated.accounts_clean"
    )
'''
    (jobs_dir / "accounts_job.py").write_text(job_code, encoding="utf-8")

    cfg = MigrationConfig(
        project_name="real-pyspark-proof",
        output_dir=out_dir,
        golden_inputs_dir=inputs_dir,
        golden_baselines_dir=baselines_dir,
        dataset_keys={"accounts_clean": ["acct_id"]},
    )
    cfg.databricks.execution_mode = "pyspark_local"

    verifier = ParityVerifier(cfg, spark_session=spark_session)
    unit = MigrationUnit(
        unit_id="accounts_job",
        source_path="accounts_job.sas",
        absolute_path=str(tmp_path / "accounts_job.sas"),
    )
    artifact = GeneratedArtifact(unit_id="accounts_job", target_path="jobs/accounts_job.py", code=job_code)

    certs = verifier.execute_and_verify_unit(unit=unit, artifact=artifact)
    assert len(certs) == 1
    assert certs[0].passed is True
    assert certs[0].matched_rows == 2
