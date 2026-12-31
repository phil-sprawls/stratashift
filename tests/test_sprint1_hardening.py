"""Sprint 1 OSS hardening tests: sas_compat, DuckDB parity, pyspark_local, verify-uc, Serverless DABs."""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path
from typing import Any

import pytest
import yaml

from stratashift.compat import (
    SAS_EPOCH,
    python_to_sas_date,
    sas_apply_format,
    sas_compress,
    sas_date_to_python,
    sas_intck,
    sas_intnx,
    sas_is_missing,
    sas_numeric_sort_key,
    sas_sum,
)
from stratashift.config import MigrationConfig, ParityConfig
from stratashift.models import (
    ArchitectureContract,
    GeneratedArtifact,
    MigrationUnit,
    ParityWaiver,
    WavePlan,
)
from stratashift.parity.engine import ParityEngine
from stratashift.parity.spark_parity import DatabricksStatementExecutor, execute_spark_parity_uc
from stratashift.parity.verifier import ParityVerifier
from stratashift.plugins.databricks_plugin import DatabricksTargetPlugin

# ---------------------------------------------------------------------------
# 1. Deterministic SAS -> PySpark compatibility primitives
# ---------------------------------------------------------------------------


def test_sas_compat_missing_and_sort_order() -> None:
    assert sas_is_missing(None) is True
    assert sas_is_missing(".") is True
    assert sas_is_missing("._") is True
    assert sas_is_missing(".A") is True
    assert sas_is_missing("   ") is True
    assert sas_is_missing(0.0) is False
    assert sas_is_missing(-99999.0) is False

    # SAS missing values sort strictly BEFORE negative infinity
    vals = [10, -1000, ".", None, 0, ".Z"]
    ordered = sorted(vals, key=sas_numeric_sort_key)
    assert ordered[-3:] == [-1000, 0, 10]
    assert all(sas_is_missing(v) for v in ordered[:3])

    # SAS SUM ignores missing values; None only if all missing
    assert sas_sum(10, ".", None, 5.5) == pytest.approx(15.5)
    assert sas_sum(".", None, ".A") is None


def test_sas_compat_dates_intck_intnx_compress_format() -> None:
    assert date(1960, 1, 1) == SAS_EPOCH
    assert sas_date_to_python(0) == date(1960, 1, 1)
    assert python_to_sas_date("1960-01-11") == 10
    assert sas_date_to_python(".") is None

    # INTCK counts calendar boundaries (Jan 31 -> Feb 1 crosses 1 MONTH boundary!)
    assert sas_intck("MONTH", "2026-01-31", "2026-02-01") == 1
    assert sas_intck("DAY", "2026-01-31", "2026-02-01") == 1
    assert sas_intck("QTR", "2026-03-31", "2026-04-01") == 1
    assert sas_intck("YEAR", "2025-12-31", "2026-01-01") == 1
    assert sas_intck("WEEK", "2026-01-03", "2026-01-04") == 1  # Sat -> Sun

    # INTNX alignments (B, E, S)
    assert sas_intnx("MONTH", "2026-01-31", 1, "B") == date(2026, 2, 1)
    assert sas_intnx("MONTH", "2026-01-31", 1, "E") == date(2026, 2, 28)
    assert sas_intnx("MONTH", "2026-01-31", 1, "S") == date(2026, 2, 28)
    assert sas_intnx("QTR", "2026-02-15", 1, "B") == date(2026, 4, 1)

    # COMPRESS with keep/alpha/digit modifiers
    assert sas_compress("C-001 / ab!") == "C-001/ab!"
    assert sas_compress("C-001 / ab!", "", "kd") == "001"
    assert sas_compress("C-001 / ab!", "", "kad") == "C001ab"

    # PROC FORMAT lookup
    assert sas_apply_format(" ne ", {"NE": "Northeast", "MW": "Midwest"}) == "Northeast"
    assert sas_apply_format(".", {"NE": "Northeast"}) == "Unknown"


# ---------------------------------------------------------------------------
# 2. DuckDB vs Python parity engine equivalence & waivers
# ---------------------------------------------------------------------------


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def test_duckdb_parity_matches_python_engine_and_handles_waivers(tmp_path: Path) -> None:
    leg = tmp_path / "legacy.csv"
    tgt = tmp_path / "target.csv"
    fields = ["id", "name", "amount", "note"]

    _write_csv(
        leg,
        fields,
        [
            {"id": "1", "name": "ALICE  ", "amount": "100.00", "note": "."},
            {"id": "2", "name": "BOB", "amount": "250.50", "note": "OK"},
            {"id": "3", "name": "CHARLIE", "amount": ".", "note": "._"},
        ],
    )
    _write_csv(
        tgt,
        fields,
        [
            {"id": "3", "name": "CHARLIE", "amount": "", "note": "._"},
            {"id": "1", "name": "ALICE", "amount": "100.0000001", "note": ""},
            {"id": "2", "name": "BOB", "amount": "250.50", "note": "OK"},
        ],
    )

    duck_cert = ParityEngine(ParityConfig(engine="duckdb")).compare_files(
        unit_id="u1",
        dataset_name="customers",
        legacy_path=leg,
        target_path=tgt,
        key_columns=["id"],
    )
    py_cert = ParityEngine(ParityConfig(engine="python")).compare_files(
        unit_id="u1",
        dataset_name="customers",
        legacy_path=leg,
        target_path=tgt,
        key_columns=["id"],
    )

    assert duck_cert.passed is True
    assert py_cert.passed is True
    assert duck_cert.matched_rows == py_cert.matched_rows == 3
    assert duck_cert.legacy_checksum_sha256 == py_cert.legacy_checksum_sha256
    assert duck_cert.target_checksum_sha256 == py_cert.target_checksum_sha256

    # Introduce a cell drift and confirm DuckDB catches it, then passes with signed waiver
    tgt_drift = tmp_path / "target_drift.csv"
    _write_csv(
        tgt_drift,
        fields,
        [
            {"id": "1", "name": "ALICE_FIXED", "amount": "100.00", "note": ""},
            {"id": "2", "name": "BOB", "amount": "250.50", "note": "OK"},
            {"id": "3", "name": "CHARLIE", "amount": "", "note": "._"},
        ],
    )
    fail_cert = ParityEngine(ParityConfig(engine="duckdb")).compare_files(
        unit_id="u1",
        dataset_name="customers",
        legacy_path=leg,
        target_path=tgt_drift,
        key_columns=["id"],
    )
    assert fail_cert.passed is False
    assert fail_cert.mismatched_cell_count == 1

    waiver = ParityWaiver(
        waiver_id="W-001",
        dataset_name="customers",
        column="name",
        key_values={"id": "1.000000"},
        reason="Fixed legacy SAS LENGTH truncation on customer name.",
        approver="data-gov@corp.example",
    )
    waived_cert = ParityEngine(ParityConfig(engine="duckdb")).compare_files(
        unit_id="u1",
        dataset_name="customers",
        legacy_path=leg,
        target_path=tgt_drift,
        key_columns=["id"],
        waivers=[waiver],
    )
    assert waived_cert.passed is True
    assert waived_cert.waived_cell_count == 1


# ---------------------------------------------------------------------------
# 3. Real `pyspark_local` verifier executing `run_databricks(spark)` directly
# ---------------------------------------------------------------------------


class _FakeSparkDF:
    def __init__(self, columns: list[str], rows: list[dict[str, Any]]) -> None:
        self.columns = columns
        self._rows = rows

    def collect(self) -> list[dict[str, Any]]:
        return list(self._rows)

    def with_doubled_amount(self) -> _FakeSparkDF:
        new_rows = [
            {**r, "amount": round(float(r["amount"]) * 2.0, 2)} for r in self._rows
        ]
        return _FakeSparkDF(self.columns, new_rows)


class _FakeSparkReader:
    def option(self, _k: str, _v: Any) -> _FakeSparkReader:
        return self

    def csv(self, path: str) -> _FakeSparkDF:
        with Path(path).open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            return _FakeSparkDF(list(reader.fieldnames or []), list(reader))


class _FakeSparkSession:
    def __init__(self) -> None:
        self.read = _FakeSparkReader()


def test_pyspark_local_executes_run_databricks_without_run_local(tmp_path: Path) -> None:
    inputs_dir = tmp_path / "inputs"
    baselines_dir = tmp_path / "baselines"
    out_dir = tmp_path / "out"
    jobs_dir = out_dir / "jobs"
    inputs_dir.mkdir()
    baselines_dir.mkdir()
    jobs_dir.mkdir(parents=True)

    _write_csv(inputs_dir / "raw_orders.csv", ["order_id", "amount"], [{"order_id": "O1", "amount": "12.5"}])
    _write_csv(baselines_dir / "orders_clean.csv", ["order_id", "amount"], [{"order_id": "O1", "amount": "25.0"}])

    # Notice: NO run_local() defined at all — proves ParityVerifier runs `run_databricks(spark)`!
    job_code = '''
def run_databricks(spark, catalog="enterprise_migration"):
    df = spark.table(f"{catalog}.bronze_raw.raw_orders")
    transformed = df.with_doubled_amount()
    transformed.write.mode("overwrite").format("delta").saveAsTable(
        f"{catalog}.silver_curated.orders_clean"
    )
'''
    (jobs_dir / "orders_job.py").write_text(job_code, encoding="utf-8")

    cfg = MigrationConfig(
        project_name="pyspark-local-test",
        output_dir=out_dir,
        golden_inputs_dir=inputs_dir,
        golden_baselines_dir=baselines_dir,
        dataset_keys={"orders_clean": ["order_id"]},
    )
    cfg.databricks.execution_mode = "pyspark_local"

    verifier = ParityVerifier(cfg, spark_session=_FakeSparkSession())
    unit = MigrationUnit(
        unit_id="orders_job",
        source_path="orders_job.sas",
        absolute_path=str(tmp_path / "orders_job.sas"),
    )
    artifact = GeneratedArtifact(unit_id="orders_job", target_path="jobs/orders_job.py", code=job_code)

    certs = verifier.execute_and_verify_unit(unit=unit, artifact=artifact)
    assert len(certs) == 1
    assert certs[0].passed is True
    assert certs[0].dataset_name == "orders_clean"
    assert certs[0].matched_rows == 1


# ---------------------------------------------------------------------------
# 4. Live Zero-Egress Unity Catalog Statement Execution (`verify-uc`)
# ---------------------------------------------------------------------------


class _FakeHTTPResponse:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, Any]:
        return self._payload


class _FakeDatabricksSession:
    def __init__(self, responses: list[dict[str, Any]], poll_responses: list[dict[str, Any]] | None = None) -> None:
        self._responses = list(responses)
        self._poll_responses = list(poll_responses or [])
        self.posted_statements: list[str] = []

    def post(self, _url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: int) -> _FakeHTTPResponse:
        assert headers["Authorization"].startswith("Bearer ")
        self.posted_statements.append(str(json["statement"]))
        return _FakeHTTPResponse(self._responses.pop(0))

    def get(self, _url: str, *, headers: dict[str, str], timeout: int) -> _FakeHTTPResponse:
        assert headers["Authorization"].startswith("Bearer ")
        return _FakeHTTPResponse(self._poll_responses.pop(0))


def test_execute_spark_parity_uc_passes_with_polling() -> None:
    fake_session = _FakeDatabricksSession(
        responses=[
            # Tier 1 returns PENDING -> polled once to SUCCEEDED
            {"statement_id": "stmt-1", "status": {"state": "PENDING"}},
            # Tier 2 inline SUCCEEDED
            {
                "statement_id": "stmt-2",
                "status": {"state": "SUCCEEDED"},
                "manifest": {
                    "schema": {
                        "columns": [
                            {"name": "side"},
                            {"name": "row_count"},
                            {"name": "amount__nulls"},
                            {"name": "amount__sum"},
                        ]
                    }
                },
                "result": {
                    "data_array": [
                        ["legacy", "1000", "0", "45000.50"],
                        ["target", "1000", "0", "45000.50"],
                    ]
                },
            },
            # Tier 3A zero diff rows
            {
                "statement_id": "stmt-3a",
                "status": {"state": "SUCCEEDED"},
                "manifest": {
                    "schema": {
                        "columns": [
                            {"name": "account_id_sha256"},
                            {"name": "diff_kind"},
                            {"name": "mismatched_columns"},
                        ]
                    }
                },
                "result": {"data_array": []},
            },
            # Tier 3B matching BIT_XOR(XXHASH64(*)) checksums
            {
                "statement_id": "stmt-3b",
                "status": {"state": "SUCCEEDED"},
                "manifest": {
                    "schema": {
                        "columns": [
                            {"name": "side"},
                            {"name": "row_count"},
                            {"name": "canonical_xor_checksum"},
                        ]
                    }
                },
                "result": {
                    "data_array": [
                        ["legacy", "1000", "9876543210123"],
                        ["target", "1000", "9876543210123"],
                    ]
                },
            },
        ],
        poll_responses=[
            {
                "statement_id": "stmt-1",
                "status": {"state": "SUCCEEDED"},
                "manifest": {
                    "schema": {
                        "columns": [
                            {"name": "column_name"},
                            {"name": "legacy_type"},
                            {"name": "target_type"},
                            {"name": "schema_status"},
                        ]
                    }
                },
                "result": {
                    "data_array": [
                        ["account_id", "STRING", "STRING", "MATCH"],
                        ["amount", "DOUBLE", "DOUBLE", "MATCH"],
                    ]
                },
            }
        ],
    )

    executor = DatabricksStatementExecutor(
        host="https://dbc-free.cloud.databricks.com",
        token="dapi-test-token",
        warehouse_id="wh-123",
        poll_interval_seconds=0.0,
        session=fake_session,  # type: ignore[arg-type]
    )
    cert = execute_spark_parity_uc(
        legacy_table="mig_base.credit.positions",
        target_table="mig_dev.credit.positions",
        key_columns=["account_id"],
        compare_columns=["amount"],
        numeric_columns=["amount"],
        executor=executor,
    )

    assert cert.passed is True
    assert cert.legacy_row_count == 1000
    assert cert.target_row_count == 1000
    assert len(fake_session.posted_statements) == 4
    assert cert.certificate_sha256


# ---------------------------------------------------------------------------
# 5. Serverless Databricks Asset Bundle (Free Edition + Enterprise Serverless)
# ---------------------------------------------------------------------------


def test_databricks_plugin_emits_serverless_bundle_by_default(tmp_path: Path) -> None:
    cfg = MigrationConfig(project_name="free-tier-proof")
    assert cfg.databricks.compute_mode == "serverless"

    plan = WavePlan(
        project_name="free-tier-proof",
        source_platform="sas",
        target_platform="databricks",
        units=[
            MigrationUnit(
                unit_id="01_load",
                source_path="01_load.sas",
                absolute_path=str(tmp_path / "01_load.sas"),
                wave_index=0,
            )
        ],
    )
    contract = ArchitectureContract(project_name="free-tier-proof")

    written = DatabricksTargetPlugin().emit_orchestration_bundle(
        plan=plan,
        contract=contract,
        config=cfg,
        output_dir=tmp_path,
    )
    bundle_path = tmp_path / "databricks.yml"
    assert bundle_path in written
    bundle = yaml.safe_load(bundle_path.read_text(encoding="utf-8"))
    job = bundle["resources"]["jobs"]["sas_migrated_workflows_pipeline"]
    assert "environments" in job
    assert job["tasks"][0]["environment_key"] == "default"
    assert "job_clusters" not in job


def test_discovery_html_report_renders_triage_hazards_and_excel(tmp_path: Path) -> None:
    from stratashift.plugins import DAGWavePlanner, registry
    from stratashift.reporting import generate_discovery_html

    src_dir = Path(__file__).resolve().parents[1] / "examples" / "enterprise_messy_sas" / "sas_source"
    units = registry.get_source("sas").discover(src_dir)
    plan = DAGWavePlanner().build_plan(
        project_name="messy-estate-audit",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    out_html = generate_discovery_html(plan, tmp_path / "estate_report.html")
    assert out_html.exists()
    content = out_html.read_text(encoding="utf-8")
    assert "StrataShift Estate Discovery" in content
    assert "tier_b_reengineer" in content
    assert "tier_c_replace" in content
    assert "Network-Drive &amp; Excel I/O Inventory" in content


def test_load_local_env_strips_utf8_bom(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from stratashift.config import load_local_env

    env_path = tmp_path / ".env"
    # Simulate Windows PowerShell 5.1 Set-Content -Encoding UTF8 (writes UTF-8 BOM)
    env_path.write_bytes("\ufeffSTRATASHIFT_TEST_BOM_KEY=hello_world\n".encode("utf-8"))
    monkeypatch.delenv("STRATASHIFT_TEST_BOM_KEY", raising=False)

    found = load_local_env(tmp_path)
    assert found == env_path
    import os

    assert os.environ.get("STRATASHIFT_TEST_BOM_KEY") == "hello_world"


def test_databricks_executor_auto_discovers_warehouse_id() -> None:
    class _WarehouseSession:
        def get(self, url: str, *, headers: dict[str, str], timeout: int) -> _FakeHTTPResponse:
            assert url.endswith("/api/2.0/sql/warehouses")
            assert headers["Authorization"] == "Bearer tok"
            return _FakeHTTPResponse(
                {
                    "warehouses": [
                        {"id": "wh-stopped", "state": "STOPPED", "enable_serverless_compute": False},
                        {"id": "wh-serverless", "state": "RUNNING", "enable_serverless_compute": True},
                    ]
                }
            )

    ex = DatabricksStatementExecutor(
        host="https://dbc-test.cloud.databricks.com",
        token="tok",
        warehouse_id=None,
        session=_WarehouseSession(),  # type: ignore[arg-type]
    )
    assert ex.warehouse_id == "wh-serverless"


def test_report_generator_separates_final_verdicts_from_audit_history(tmp_path: Path) -> None:
    from datetime import UTC, datetime, timedelta

    from stratashift.models import ParityCertificate
    from stratashift.reporting import ReportGenerator
    from stratashift.state import StateStore

    store = StateStore(tmp_path / "state.db")
    t0 = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)
    store.save_certificate(
        ParityCertificate(
            certificate_id="c1",
            unit_id="u1",
            dataset_name="hmeq_features",
            passed=False,
            overall_score=0.9997,
            mismatched_cell_count=2,
            verified_at=t0,
            diagnostic_summary="2 rounding diffs",
        )
    )
    store.save_certificate(
        ParityCertificate(
            certificate_id="c2",
            unit_id="u1",
            dataset_name="hmeq_features",
            passed=True,
            overall_score=1.0,
            mismatched_cell_count=0,
            verified_at=t0 + timedelta(minutes=2),
            diagnostic_summary="PARITY PROVEN",
        )
    )

    gen = ReportGenerator(store)
    md = gen.generate_markdown(tmp_path / "report.md").read_text(encoding="utf-8")
    html_out = gen.generate_html(tmp_path / "report.html").read_text(encoding="utf-8")

    assert "## Final Cryptographic Parity Certificates" in md
    assert "## Verification Attempt Audit Log (1 prior attempt(s))" in md
    assert "Verification Attempt Audit Log (1 prior attempt(s))" in html_out
    assert "<details" in html_out
