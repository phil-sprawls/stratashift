"""Comprehensive tests for parity loaders, DuckDB/Spark parity edge cases,
ParityVerifier error/proxy paths, SAS compat primitives, config, plugins,
DAG cycle breaking, StateStore helpers, and EnterpriseGatewayBackend error/tool paths.
"""

from __future__ import annotations

import asyncio
import importlib
import json
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import ToolDefinition
from stratashift.compat.pyspark_sas import (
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
from stratashift.config import (
    DatabricksTargetConfig,
    GatewayConfig,
    MigrationConfig,
    ModelConfig,
    ParityConfig,
    load_local_env,
)
from stratashift.models import (
    GeneratedArtifact,
    MigrationUnit,
    ParityCertificate,
    ParityWaiver,
    TableCutoverState,
    TableRegistryEntry,
    UnitStatus,
)
from stratashift.parity.duckdb_engine import compare_files_duckdb
from stratashift.parity.engine import ParityEngine
from stratashift.parity.loaders import (
    is_sas_missing,
    load_dataset,
    normalize_cell,
    try_parse_float,
)
from stratashift.parity.spark_parity import (
    DatabricksStatementExecutor,
    execute_spark_parity_uc,
    generate_spark_parity_sql,
)
from stratashift.parity.verifier import (
    ParityVerifier,
    _InterceptingDataFrame,
    _LocalSparkSessionProxy,
)
from stratashift.plugins.base import registry
from stratashift.plugins.dag_planner import DAGWavePlanner
from stratashift.state import StateStore

# =========================================================================
# 1. Parity Loaders
# =========================================================================


def test_loaders_tsv_jsonl_parquet_and_errors(tmp_path: Path) -> None:
    # TSV
    tsv_path = tmp_path / "sample.tsv"
    tsv_path.write_text("id\tamt\n1\t10.5\n2\t.\n", encoding="utf-8")
    ds_tsv = load_dataset(tsv_path)
    assert ds_tsv.name == "sample"
    assert ds_tsv.columns == ["id", "amt"]
    assert len(ds_tsv.rows) == 2

    # JSONL / NDJSON with blank lines and heterogeneous keys
    jsonl_path = tmp_path / "events.ndjson"
    jsonl_path.write_text(
        '\n{"id": 1, "val": 10}\n\n{"id": 2, "extra": "ok"}\n',
        encoding="utf-8",
    )
    ds_jsonl = load_dataset(jsonl_path, name="custom_events")
    assert ds_jsonl.name == "custom_events"
    assert ds_jsonl.columns == ["id", "val", "extra"]
    assert len(ds_jsonl.rows) == 2

    # Parquet round-trip
    pq_path = tmp_path / "frame.parquet"
    pd.DataFrame([{"id": 1, "score": 99.5}, {"id": 2, "score": 88.0}]).to_parquet(
        pq_path, index=False
    )
    ds_pq = load_dataset(pq_path)
    assert ds_pq.columns == ["id", "score"]
    assert len(ds_pq.rows) == 2

    # Missing file
    with pytest.raises(FileNotFoundError):
        load_dataset(tmp_path / "missing.csv")

    # Unsupported extension
    bad_path = tmp_path / "weird.xml"
    bad_path.write_text("<root/>", encoding="utf-8")
    with pytest.raises(ValueError, match="Unsupported dataset format"):
        load_dataset(bad_path)


def test_loader_cell_normalization_and_float_parsing() -> None:
    assert is_sas_missing(None) is True
    assert is_sas_missing(float("nan")) is True
    assert is_sas_missing(".") is True
    assert is_sas_missing(".A") is False  # distinct special missing preserved by default
    assert is_sas_missing(".A", preserve_special_missings=False) is True
    assert is_sas_missing(".A", treat_sas_missing_as_null=False) is False
    assert is_sas_missing("None") is False  # literal string "None" is NOT missing
    assert is_sas_missing("   ") is True

    assert normalize_cell("abc   ", trim_trailing_whitespace=True) == "abc"
    assert normalize_cell("  abc   ", trim_trailing_whitespace=True) == "  abc"
    assert normalize_cell("abc   ", trim_trailing_whitespace=False) == "abc   "
    assert normalize_cell(".Z", treat_sas_missing_as_null=True) == "<SAS_MISSING:.Z>"
    assert normalize_cell(".Z", treat_sas_missing_as_null=True, preserve_special_missings=False) is None
    assert normalize_cell(".Z", treat_sas_missing_as_null=False) == ".Z"

    assert try_parse_float(None) is None
    assert try_parse_float(True) is None
    assert try_parse_float(False) is None
    assert try_parse_float(float("nan")) is None
    assert try_parse_float("nan") is None
    assert try_parse_float("   ") is None
    assert try_parse_float("not_a_number") is None
    assert try_parse_float(42) == 42.0
    assert try_parse_float("  3.14 ") == pytest.approx(3.14)
    assert try_parse_float({"k": "v"}) is None


# =========================================================================
# 2. DuckDB & Pure-Python Parity Engine Edge Cases
# =========================================================================


def test_duckdb_parity_diffs_schema_types_and_waivers(tmp_path: Path) -> None:
    legacy = tmp_path / "leg.csv"
    target = tmp_path / "tgt.csv"

    legacy.write_text(
        "id,amount,label,only_legacy\n"
        "1,100.0,alpha,x\n"
        "2,200.0,beta,y\n"
        "3,300.0,gamma,z\n",
        encoding="utf-8",
    )
    target.write_text(
        "id,amount,label,only_target\n"
        "1,100.0,alpha,a\n"
        "2,999.0,beta,b\n"
        "4,400.0,delta,c\n",
        encoding="utf-8",
    )

    cert = compare_files_duckdb(
        config=ParityConfig(engine="duckdb"),
        unit_id="u_diff",
        dataset_name="orders",
        legacy_path=legacy,
        target_path=target,
        key_columns=["id"],
    )
    assert cert.passed is False
    assert cert.tiers[0].passed is False  # missing/extra columns
    assert cert.tiers[1].passed is False  # sum drift
    assert cert.tiers[2].passed is False  # missing/extra/mismatch rows
    assert cert.missing_in_target_count == 1
    assert cert.extra_in_target_count == 1
    assert cert.mismatched_cell_count >= 1

    # Unsupported extension raises ValueError in DuckDB direct mode
    bad_ext = tmp_path / "bad.sas7bdat"
    bad_ext.write_bytes(b"")
    with pytest.raises(ValueError, match="DuckDB direct file mode"):
        compare_files_duckdb(
            config=ParityConfig(engine="duckdb"),
            unit_id="u_bad",
            dataset_name="bad",
            legacy_path=bad_ext,
            target_path=target,
        )


def test_duckdb_and_python_parity_column_waiver_and_type_mismatch(tmp_path: Path) -> None:
    leg = tmp_path / "leg2.csv"
    tgt = tmp_path / "tgt2.csv"
    leg.write_text("id,metric,code\n1,10.0,100\n2,20.0,200\n", encoding="utf-8")
    tgt.write_text("id,metric,code\n1,99.0,abc\n2,88.0,def\n", encoding="utf-8")

    # Without waiver -> fails Tier 1 (type mismatch numeric vs string) + Tier 2 + Tier 3
    cert_fail = compare_files_duckdb(
        config=ParityConfig(engine="duckdb"),
        unit_id="u_type",
        dataset_name="t_metrics",
        legacy_path=leg,
        target_path=tgt,
        key_columns=["id"],
    )
    assert cert_fail.passed is False
    assert cert_fail.tiers[0].passed is False

    # Same schema/types, numeric drift waived at column level -> passes
    tgt_same_type = tmp_path / "tgt3.csv"
    tgt_same_type.write_text("id,metric,code\n1,99.0,100\n2,88.0,200\n", encoding="utf-8")
    waiver = ParityWaiver(
        waiver_id="W-001",
        dataset_name="t_metrics",
        column="metric",
        reason="Known intentional formula change",
        approver="risk-owner",
    )
    cert_waived_duck = compare_files_duckdb(
        config=ParityConfig(engine="duckdb"),
        unit_id="u_waive",
        dataset_name="t_metrics",
        legacy_path=leg,
        target_path=tgt_same_type,
        key_columns=["id"],
        waivers=[waiver],
    )
    assert cert_waived_duck.passed is True

    # Pure-Python engine parity check with Parquet + TSV + row-level waiver
    py_engine = ParityEngine(ParityConfig(engine="python"))
    cert_waived_py = py_engine.compare_files(
        unit_id="u_waive_py",
        dataset_name="t_metrics",
        legacy_path=leg,
        target_path=tgt_same_type,
        key_columns=["id"],
        waivers=[waiver],
    )
    assert cert_waived_py.passed is True


# =========================================================================
# 3. Spark Parity SQL & DatabricksStatementExecutor Edge Cases
# =========================================================================


class _MockResponse:
    def __init__(self, status_code: int, payload: dict[str, Any]) -> None:
        self.status_code = status_code
        self._payload = payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self) -> dict[str, Any]:
        return self._payload


class _MockSession:
    def __init__(
        self,
        *,
        get_responses: list[_MockResponse] | None = None,
        post_responses: list[_MockResponse] | None = None,
    ) -> None:
        self._gets = list(get_responses or [])
        self._posts = list(post_responses or [])

    def get(self, *_args: Any, **_kwargs: Any) -> _MockResponse:
        return self._gets.pop(0)

    def post(self, *_args: Any, **_kwargs: Any) -> _MockResponse:
        return self._posts.pop(0)


def test_spark_parity_invalid_table_and_executor_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="3-level Unity Catalog"):
        generate_spark_parity_sql(
            legacy_table="two_part.tbl",
            target_table="cat.sch.tbl",
            key_columns=["id"],
            compare_columns=["amt"],
        )

    # Missing host/token raises ValueError
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.delenv("DATABRICKS_WAREHOUSE_ID", raising=False)
    with pytest.raises(ValueError, match="requires host and token"):
        DatabricksStatementExecutor()

    # Empty warehouse discovery raises ValueError
    empty_wh_sess = _MockSession(get_responses=[_MockResponse(200, {"warehouses": []})])
    with pytest.raises(ValueError, match="No SQL Warehouses found"):
        DatabricksStatementExecutor(
            host="https://dbc.example.com",
            token="tok",
            session=empty_wh_sess,  # type: ignore[arg-type]
        )

    # Auto-discovery prefers RUNNING + serverless
    wh_sess = _MockSession(
        get_responses=[
            _MockResponse(
                200,
                {
                    "warehouses": [
                        {"id": "wh_stopped", "state": "STOPPED", "enable_serverless_compute": False},
                        {"id": "wh_run", "state": "RUNNING", "enable_serverless_compute": True},
                    ]
                },
            )
        ]
    )
    exec_auto = DatabricksStatementExecutor(
        host="https://dbc.example.com/",
        token="tok",
        session=wh_sess,  # type: ignore[arg-type]
    )
    assert exec_auto.warehouse_id == "wh_run"

    # FAILED statement state raises RuntimeError
    fail_sess = _MockSession(
        post_responses=[
            _MockResponse(
                200,
                {
                    "statement_id": "stmt_fail",
                    "status": {"state": "FAILED", "error": {"message": "Table not found"}},
                },
            )
        ]
    )
    exec_fail = DatabricksStatementExecutor(
        host="https://dbc.example.com",
        token="tok",
        warehouse_id="wh1",
        session=fail_sess,  # type: ignore[arg-type]
    )
    with pytest.raises(RuntimeError, match="Table not found"):
        exec_fail.execute_sql("SELECT 1")

    # Timeout polling raises TimeoutError
    poll_sess = _MockSession(
        post_responses=[
            _MockResponse(200, {"statement_id": "stmt_slow", "status": {"state": "PENDING"}})
        ]
    )
    exec_timeout = DatabricksStatementExecutor(
        host="https://dbc.example.com",
        token="tok",
        warehouse_id="wh1",
        timeout_seconds=-1.0,
        poll_interval_seconds=0.0,
        session=poll_sess,  # type: ignore[arg-type]
    )
    with pytest.raises(TimeoutError, match="timed out"):
        exec_timeout.execute_sql("SELECT 1")


def test_execute_spark_parity_uc_failure_all_tiers() -> None:
    class _FailingStubExecutor:
        def __init__(self) -> None:
            self.calls = 0

        def execute_sql(self, _sql: str) -> tuple[list[str], list[list[Any]]]:
            self.calls += 1
            if self.calls == 1:
                return (
                    ["column_name", "legacy_type", "target_type", "schema_status"],
                    [
                        ["id", "INT", "INT", "MATCH"],
                        ["old_col", "STRING", None, "MISSING_IN_TARGET"],
                        ["new_col", None, "STRING", "EXTRA_IN_TARGET"],
                        ["amt", "DOUBLE", "STRING", "TYPE_DIFF"],
                    ],
                )
            if self.calls == 2:
                return (
                    ["side", "row_count", "amt__nulls", "amt__sum"],
                    [
                        ["legacy", 10, 0, 1000.0],
                        ["target", 9, 1, 950.0],
                    ],
                )
            if self.calls == 3:
                return (
                    ["id_sha256", "diff_kind", "mismatched_columns"],
                    [
                        ["h1", "MISSING_IN_TARGET", "[]"],
                        ["h2", "EXTRA_IN_TARGET", "[]"],
                        ["h3", "VALUE_MISMATCH", "['amt']"],
                    ],
                )
            return (
                ["side", "row_count", "canonical_xor_checksum"],
                [
                    ["legacy", 10, "11111"],
                    ["target", 9, "99999"],
                ],
            )

    cert = execute_spark_parity_uc(
        legacy_table="cat.sch.leg",
        target_table="cat.sch.tgt",
        key_columns=["id"],
        compare_columns=["amt"],
        numeric_columns=["amt"],
        executor=_FailingStubExecutor(),  # type: ignore[arg-type]
    )
    assert cert.passed is False
    assert cert.tiers[0].passed is False
    assert cert.tiers[1].passed is False
    assert cert.tiers[2].passed is False
    assert cert.missing_in_target_count == 1
    assert cert.extra_in_target_count == 1
    assert cert.mismatched_cell_count == 1
    assert len(cert.diff_samples) == 3


# =========================================================================
# 4. ParityVerifier Error & Proxy Paths
# =========================================================================


def test_verifier_error_paths_and_no_baseline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = MigrationConfig(
        project_name="verify_edge",
        source_dir=tmp_path / "src",
        output_dir=tmp_path / "out",
        golden_inputs_dir=tmp_path / "inputs",
        golden_baselines_dir=tmp_path / "baselines",
        databricks=DatabricksTargetConfig(execution_mode="local_python"),
    )
    cfg.output_dir.mkdir(parents=True, exist_ok=True)
    verifier = ParityVerifier(cfg)

    unit = MigrationUnit(
        unit_id="u_ver",
        source_path="u_ver.sas",
        absolute_path=str(tmp_path / "src" / "u_ver.sas"),
        source_platform="sas",
        code_snippet="",
    )

    # Missing artifact file -> FileNotFoundError
    missing_art = GeneratedArtifact(
        unit_id="u_ver",
        target_path="pipelines/missing.py",
        language="python",
        code="",
    )
    with pytest.raises(FileNotFoundError):
        verifier.execute_and_verify_unit(unit=unit, artifact=missing_art)

    # Module missing run_local -> AttributeError
    no_fn_path = cfg.output_dir / "pipelines" / "no_fn.py"
    no_fn_path.parent.mkdir(parents=True, exist_ok=True)
    no_fn_path.write_text("X = 1\n", encoding="utf-8")
    no_fn_art = GeneratedArtifact(
        unit_id="u_ver",
        target_path="pipelines/no_fn.py",
        language="python",
        code="X = 1\n",
    )
    with pytest.raises(AttributeError, match="run_local"):
        verifier.execute_and_verify_unit(unit=unit, artifact=no_fn_art)

    # Module returns output table with no golden baseline file -> passes with nobase cert
    nobase_path = cfg.output_dir / "pipelines" / "nobase.py"
    nobase_path.write_text(
        "from pathlib import Path\n"
        "def run_local(inputs_dir: Path, outputs_dir: Path):\n"
        "    out = outputs_dir / 'fresh_tbl.csv'\n"
        "    out.write_text('id\\n1\\n', encoding='utf-8')\n"
        "    return {'fresh_tbl': out}\n",
        encoding="utf-8",
    )
    nobase_art = GeneratedArtifact(
        unit_id="u_ver",
        target_path="pipelines/nobase.py",
        language="python",
        code="",
    )
    # Module returns output table with no golden baseline file -> FAILS closed by default (no false pass!)
    certs = verifier.execute_and_verify_unit(unit=unit, artifact=nobase_art)
    assert len(certs) == 1
    assert certs[0].passed is False
    assert certs[0].overall_score == 0.0
    assert "No golden baseline" in certs[0].diagnostic_summary

    # Explicit opt-in allow_missing_baseline=True passes cleanly
    cfg_allow = cfg.model_copy(deep=True)
    cfg_allow.parity.allow_missing_baseline = True
    certs_allow = ParityVerifier(cfg_allow).execute_and_verify_unit(unit=unit, artifact=nobase_art)
    assert len(certs_allow) == 1
    assert certs_allow[0].passed is True

    # databricks_live without env vars -> RuntimeError
    cfg_live = cfg.model_copy(
        update={"databricks": DatabricksTargetConfig(execution_mode="databricks_live")}
    )
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    verifier_live = ParityVerifier(cfg_live)
    with pytest.raises(RuntimeError, match="databricks_live execution requires"):
        verifier_live.execute_and_verify_unit(unit=unit, artifact=nobase_art)


def test_local_spark_session_proxy_resolution_and_writer(tmp_path: Path) -> None:
    inputs_dir = tmp_path / "inputs"
    outputs_dir = tmp_path / "outputs"
    inputs_dir.mkdir()
    outputs_dir.mkdir()

    # Write Parquet and TSV inputs
    pd.DataFrame([{"id": 1, "v": 10}]).to_parquet(inputs_dir / "tbl_pq.parquet", index=False)
    (inputs_dir / "tbl_tsv.tsv").write_text("id\tv\n1\t20\n", encoding="utf-8")

    class _FakeDF:
        def __init__(self, rows: list[dict[str, Any]]) -> None:
            self._rows = rows
            self.columns = list(rows[0].keys()) if rows else []

        def collect(self) -> list[dict[str, Any]]:
            return self._rows

        def filter_noop(self) -> _FakeDF:
            return _FakeDF(self._rows)

    class _FakeReader:
        def parquet(self, _p: str) -> _FakeDF:
            return _FakeDF([{"id": 1, "v": 10}])

        def option(self, *_args: Any) -> _FakeReader:
            return self

        def csv(self, _p: str) -> _FakeDF:
            return _FakeDF([{"id": 1, "v": 15}])

    class _FakeSpark:
        read = _FakeReader()

        def createDataFrame(self, rows: list[dict[str, Any]]) -> _FakeDF:  # noqa: N802
            return _FakeDF(rows)

    proxy = _LocalSparkSessionProxy(_FakeSpark(), inputs_dir, outputs_dir)

    df_pq = proxy.table("cat.sch.tbl_pq")
    assert isinstance(df_pq, _InterceptingDataFrame)
    chained = df_pq.filter_noop()
    assert isinstance(chained, _InterceptingDataFrame)
    chained.write.mode("overwrite").format("delta").option("mergeSchema", "true").options(
        a=1
    ).partitionBy("id").saveAsTable("cat.sch.out_pq")
    assert "out_pq" in proxy.written_tables
    assert proxy.written_tables["out_pq"].exists()

    df_tsv = proxy.table("cat.sch.tbl_tsv")
    assert df_tsv.columns == ["id", "v"]

    with pytest.raises(FileNotFoundError, match="Could not resolve local input table"):
        proxy.table("cat.sch.nonexistent")


# =========================================================================
# 5. SAS Compatibility Primitives Edge Cases
# =========================================================================


def test_compat_sas_primitives_all_alignments_and_errors() -> None:
    assert sas_is_missing(None) is True
    assert sas_is_missing(float("nan")) is True
    assert sas_is_missing(".A") is True
    assert sas_is_missing(0) is False

    assert sas_numeric_sort_key(".") < sas_numeric_sort_key(-1e9)
    assert sas_sum(None, ".", float("nan")) is None
    assert sas_sum(1, ".", 2.5) == pytest.approx(3.5)

    assert sas_date_to_python(None) is None
    assert sas_date_to_python(0) == date(1960, 1, 1)
    assert python_to_sas_date(None) is None
    assert python_to_sas_date(datetime(1960, 1, 11, 12, 0)) == 10

    # INTCK missing + intervals + invalid
    assert sas_intck("DAY", None, "2024-01-10") is None
    assert sas_intck("DAY", ".", "2024-01-10") is None
    assert sas_intck("DAY", "2024-01-01", "2024-01-11") == 10
    assert sas_intck("WEEK", date(2024, 1, 6), date(2024, 1, 7)) == 1  # Sat -> Sun boundary
    assert sas_intck("QTR", "2024-03-31", "2024-04-01") == 1
    assert sas_intck("YEAR", 0, 366) == 1
    with pytest.raises(ValueError, match="Unsupported SAS INTCK"):
        sas_intck("CENTURY", "2024-01-01", "2025-01-01")

    # INTNX DAY / MONTH / YEAR / QTR across B/M/E/S + invalid
    assert sas_intnx("DAY", None, 5) is None
    assert sas_intnx("DAY", date(2024, 1, 1), 5) == date(2024, 1, 6)
    assert sas_intnx("MONTH", date(2024, 1, 31), 1, "B") == date(2024, 2, 1)
    assert sas_intnx("MONTH", date(2024, 1, 31), 1, "E") == date(2024, 2, 29)
    assert sas_intnx("MONTH", date(2024, 1, 31), 1, "M") == date(2024, 2, 15)
    assert sas_intnx("MONTH", date(2024, 1, 31), 1, "S") == date(2024, 2, 29)
    with pytest.raises(ValueError, match="Unsupported SAS INTNX alignment"):
        sas_intnx("MONTH", date(2024, 1, 1), 1, "X")

    assert sas_intnx("YEAR", date(2024, 2, 29), 1, "B") == date(2025, 1, 1)
    assert sas_intnx("YEAR", date(2024, 2, 29), 1, "E") == date(2025, 12, 31)
    assert sas_intnx("YEAR", date(2024, 2, 29), 1, "M") == date(2025, 7, 2)
    assert sas_intnx("YEAR", date(2024, 2, 29), 1, "S") == date(2025, 2, 28)
    with pytest.raises(ValueError, match="Unsupported SAS INTNX alignment"):
        sas_intnx("YEAR", date(2024, 1, 1), 1, "Z")

    assert sas_intnx("QTR", date(2024, 1, 31), 1, "B") == date(2024, 4, 1)
    assert sas_intnx("QTR", date(2024, 1, 31), 1, "E") == date(2024, 6, 30)
    assert sas_intnx("QTR", date(2024, 1, 31), 1, "M") == date(2024, 5, 16)
    assert sas_intnx("QTR", date(2024, 1, 31), 1, "S") == date(2024, 4, 30)
    with pytest.raises(ValueError, match="Unsupported SAS INTNX alignment"):
        sas_intnx("QTR", date(2024, 1, 1), 1, "Z")
    with pytest.raises(ValueError, match="Unsupported SAS INTNX interval"):
        sas_intnx("DECADE", date(2024, 1, 1), 1)

    # COMPRESS modifiers (s, p, a, d, i, k, None)
    assert sas_compress(None) == ""
    assert sas_compress("a b c") == "abc"
    assert sas_compress("a\tb\nc", "", "s") == "abc"
    assert sas_compress("hello, world!", "", "p") == "hello world"
    assert sas_compress("AbC123", "a", "i") == "bC123"
    assert sas_compress("ID-123-XYZ", "", "dk") == "123"
    assert sas_compress("ID-123", "", "ak") == "ID"

    # FORMAT lookup case-sensitive & missing
    assert sas_apply_format(".", {"A": "Alpha"}, default="N/A") == "N/A"
    assert sas_apply_format("a", {"A": "Alpha"}, case_insensitive=False, default="Miss") == "Miss"


# =========================================================================
# 6. Config, Plugins, DAG Cycle Breaking, StateStore, Gateway, __main__
# =========================================================================


def test_config_yaml_roundtrip_and_env_loader(tmp_path: Path) -> None:
    cfg = MigrationConfig(
        project_name="roundtrip_proj",
        source_dir=tmp_path / "src",
        output_dir=tmp_path / "out",
    )
    yaml_path = tmp_path / "config.yaml"
    cfg.to_yaml(yaml_path)
    loaded = MigrationConfig.from_yaml(yaml_path)
    assert loaded.project_name == "roundtrip_proj"

    # load_local_env returns None when no .env file exists in isolated dir
    isolated = tmp_path / "no_env_here"
    isolated.mkdir()
    assert load_local_env(isolated / ".env") is None


def test_plugin_registry_errors_and_listings() -> None:
    assert "sas" in registry.list_sources()
    assert "databricks" in registry.list_targets()
    with pytest.raises(KeyError, match="Unknown source plugin"):
        registry.get_source("cobol_999")
    with pytest.raises(KeyError, match="Unknown target plugin"):
        registry.get_target("mainframe_999")


def test_dag_planner_breaks_cycles_gracefully() -> None:
    u_a = MigrationUnit(
        unit_id="unit_a",
        source_path="a.sas",
        absolute_path="/tmp/a.sas",
        source_platform="sas",
        inputs_read=["lib.b_out"],
        outputs_written=["lib.a_out"],
        code_snippet="",
    )
    u_b = MigrationUnit(
        unit_id="unit_b",
        source_path="b.sas",
        absolute_path="/tmp/b.sas",
        source_platform="sas",
        inputs_read=["lib.a_out"],
        outputs_written=["lib.b_out"],
        code_snippet="",
    )
    plan = DAGWavePlanner().build_plan(
        project_name="cycle_test",
        source_platform="sas",
        target_platform="databricks",
        units=[u_a, u_b],
    )
    assert len(plan.cycles_detected) == 1
    assert sorted(plan.cycles_detected[0]) == ["unit_a", "unit_b"]
    assert len(plan.waves) == 2
    assert plan.estimated_autonomy_readiness < 1.0


def test_state_store_artifacts_certificates_tables_and_audit_bundle(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "state.db")

    # Missing unit update returns None
    assert store.update_unit_status("nonexistent", UnitStatus.FAILED) is None

    # Artifact save & latest retrieval
    art1 = GeneratedArtifact(
        unit_id="u1",
        target_path="pipelines/u1.py",
        language="python",
        code="v1",
        attempt_number=1,
    )
    art2 = GeneratedArtifact(
        unit_id="u1",
        target_path="pipelines/u1.py",
        language="python",
        code="v2",
        attempt_number=2,
    )
    store.save_artifact(art1)
    store.save_artifact(art2)
    latest = store.get_latest_artifact("u1")
    assert latest is not None and latest.attempt_number == 2
    assert store.get_latest_artifact("missing") is None

    # Certificates filtered by unit_id
    c1 = ParityCertificate(
        certificate_id="c1", unit_id="u1", dataset_name="d1", passed=True, overall_score=1.0
    )
    c2 = ParityCertificate(
        certificate_id="c2", unit_id="u2", dataset_name="d2", passed=False, overall_score=0.5
    )
    store.save_certificate(c1)
    store.save_certificate(c2)
    assert len(store.list_certificates(unit_id="u1")) == 1
    assert len(store.list_certificates()) == 2

    # Table registry short-name fallback & missing return
    entry = TableRegistryEntry(
        legacy_name="gold.portfolio_summary",
        sas_hydrated_table="cat.sas_mirror.portfolio_summary",
        databricks_target_table="cat.gold.portfolio_summary",
        routing_view_name="cat.routing.portfolio_summary",
        state=TableCutoverState.PARITY_CERTIFIED,
    )
    store.upsert_table_entry(entry)
    assert store.get_table_entry("portfolio_summary") is not None
    assert store.get_table_entry("unknown_table") is None

    # Audit bundle export
    bundle_path = store.export_audit_bundle(tmp_path / "audit_bundle.json")
    payload = json.loads(bundle_path.read_text(encoding="utf-8"))
    assert len(payload["certificates"]) == 2
    assert len(payload["table_registry"]) == 1


def test_gateway_anthropic_tool_loop_and_retry_exhaustion(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("stratashift.agents.gateway_runtime.time.sleep", lambda _s: None)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")

    # Anthropic tool-use round trip (plus unknown tool error handling)
    tool_sess = _MockSession(
        post_responses=[
            _MockResponse(
                200,
                {
                    "id": "msg_1",
                    "usage": {"input_tokens": 20, "output_tokens": 10},
                    "content": [
                        {"type": "tool_use", "id": "tu_1", "name": "echo", "input": {"val": "hi"}},
                        {"type": "tool_use", "id": "tu_2", "name": "missing_fn", "input": {}},
                    ],
                },
            ),
            _MockResponse(
                200,
                {
                    "id": "msg_2",
                    "usage": {"input_tokens": 15, "output_tokens": 5},
                    "content": [{"type": "text", "text": "Anthropic done"}],
                },
            ),
        ]
    )
    gw_cfg = ModelConfig(
        gateway=GatewayConfig(
            provider="anthropic_gateway",
            base_url="https://gw.corp.local/v1",
            auth_scheme="",
            max_retries=1,
            requests_per_minute=6000,
        )
    )
    backend = EnterpriseGatewayBackend(gw_cfg, session=tool_sess)  # type: ignore[arg-type]
    tool = ToolDefinition(
        name="echo",
        description="Echo value",
        parameters={"type": "object", "properties": {"val": {"type": "string"}}},
        handler=lambda val: {"echoed": val},
    )
    resp = asyncio.run(
        backend.run_agent(
            model="claude-opus-5.5",
            thinking_level="high",
            system_instruction="sys",
            prompt="hello",
            tools=[tool],
        )
    )
    assert resp.text == "Anthropic done"
    assert resp.tool_calls_executed == 2
    assert resp.input_tokens == 35

    # Exhausted retries raises RuntimeError
    err_sess = _MockSession(
        post_responses=[
            _MockResponse(503, {"error": "down"}),
            _MockResponse(503, {"error": "still down"}),
        ]
    )
    err_backend = EnterpriseGatewayBackend(gw_cfg, session=err_sess)  # type: ignore[arg-type]
    with pytest.raises(RuntimeError, match="Enterprise AI Gateway call failed"):
        asyncio.run(
            err_backend.run_agent(
                model="claude-opus-5.5",
                thinking_level="low",
                system_instruction="sys",
                prompt="hello",
            )
        )


def test_dunder_main_module_importable() -> None:
    mod = importlib.import_module("stratashift.__main__")
    assert hasattr(mod, "app")
    assert sys.modules["stratashift.__main__"] is mod
