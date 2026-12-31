"""Execution & parity verification harness for migrated units.

Supports:
1. `pyspark_local`: Executes the actual generated `run_databricks(spark, catalog=...)`
   PySpark code locally via a local `SparkSession` with transparent Unity Catalog
   table-to-file resolution (so Parity Certificates verify production Spark logic).
2. `local_python` / `local_duckdb`: Fast local execution via `run_local(inputs_dir, outputs_dir)`.
3. `databricks_live`: Validates Databricks workspace connectivity and executes either
   remote Unity Catalog verification (`verify-uc`) or local PySpark/module fallback.
"""

from __future__ import annotations

import csv
import importlib
import importlib.util
import inspect
import os
import sys
import uuid
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from stratashift.config import MigrationConfig
from stratashift.models import GeneratedArtifact, MigrationUnit, ParityCertificate
from stratashift.parity.engine import ParityEngine, load_parity_waivers
from stratashift.parity.loaders import load_dataset


@runtime_checkable
class Verifier(Protocol):
    """Pluggable parity verifier protocol (`parity.verifier: 'local' | '<module>:<factory>'`)."""

    def verify(
        self,
        unit: MigrationUnit,
        module_code: str,
    ) -> list[ParityCertificate]:
        ...


def _redact_execution_error(diagnostic_summary: str) -> str:
    """Return a privacy-safe execution error summary with zero raw data/row/cell text.

    0-row schema smoke-run errors never read any data values, so their structural
    syntax/column diagnostics can safely pass through.
    """
    if diagnostic_summary.startswith("Execution error during 0-row smoke run:"):
        return diagnostic_summary
    import re as _re

    m = _re.search(r":\s*([A-Za-z_][A-Za-z0-9_]*(?:Error|Exception))\b", diagnostic_summary)
    exc_name = m.group(1) if m else "ExecutionError"
    return (
        f"Execution error ({exc_name}): raw exception details redacted in privacy mode "
        "(inspect local execution logs for full traceback)."
    )


def sanitize_certificate_for_prompt(
    cert: ParityCertificate,
    *,
    share_data_samples: bool = False,
    key_columns: list[str] | None = None,
) -> dict[str, Any]:
    """Serialize a ParityCertificate for LLM repair prompts with strict privacy controls.

    When `share_data_samples` is False (default), ZERO row/cell/key/min/max/raw-exception
    data values are emitted — only counts, key column names, schema/type mismatches, and
    the exact names of ALL failing columns (both aggregate and cell-level diffs).
    """
    sample_diff_cols = sorted(
        {s.column for s in cert.diff_samples if s.column}
    )
    diff_by_col: dict[str, int] = {}
    for s in cert.diff_samples:
        if s.column:
            diff_by_col[s.column] = diff_by_col.get(s.column, 0) + 1

    if not share_data_samples:
        failing_cols: list[dict[str, Any]] = []
        seen_cols: set[str] = set()
        for c in cert.column_diffs:
            cell_mm = c.mismatched_cells or diff_by_col.get(c.column, 0)
            if (not c.passed) or (cell_mm > 0):
                seen_cols.add(c.column)
                failing_cols.append(
                    {
                        "column": c.column,
                        "legacy_dtype": c.legacy_dtype,
                        "target_dtype": c.target_dtype,
                        "dtype_compatible": c.dtype_compatible,
                        "legacy_nulls": c.legacy_nulls,
                        "target_nulls": c.target_nulls,
                        "null_count_delta": c.target_nulls - c.legacy_nulls,
                        "mismatched_cells": cell_mm,
                    }
                )
        for col_name in sample_diff_cols:
            if col_name not in seen_cols:
                seen_cols.add(col_name)
                failing_cols.append(
                    {
                        "column": col_name,
                        "mismatched_cells": diff_by_col.get(col_name, 0),
                    }
                )
        failing_col_names = [fc["column"] for fc in failing_cols]

        if cert.diagnostic_summary.startswith("Execution error"):
            safe_summary = _redact_execution_error(cert.diagnostic_summary)
        else:
            safe_summary = (
                f"rows legacy={cert.legacy_row_count} target={cert.target_row_count}; "
                f"missing_in_target={cert.missing_in_target_count}; "
                f"extra_in_target={cert.extra_in_target_count}; "
                f"mismatched_cells={cert.mismatched_cell_count}; "
                f"failing_columns={failing_col_names}"
            )
        return {
            "dataset": cert.dataset_name,
            "privacy_mode": True,
            "overall_score": cert.overall_score,
            "key_columns": list(key_columns or cert.key_columns or []),
            "legacy_rows": cert.legacy_row_count,
            "target_rows": cert.target_row_count,
            "missing_in_target": cert.missing_in_target_count,
            "extra_in_target": cert.extra_in_target_count,
            "mismatched_cells": cert.mismatched_cell_count,
            "failing_column_names": failing_col_names,
            "failing_columns": failing_cols,
            "summary": safe_summary,
        }

    failing_col_objs = [
        c.model_dump(mode="json")
        for c in cert.column_diffs
        if (not c.passed) or (c.mismatched_cells > 0) or (c.column in diff_by_col)
    ]
    seen_full = {c["column"] for c in failing_col_objs}
    for col_name in sample_diff_cols:
        if col_name not in seen_full:
            failing_col_objs.append({"column": col_name, "mismatched_cells": diff_by_col.get(col_name, 0)})
    return {
        "dataset": cert.dataset_name,
        "privacy_mode": False,
        "overall_score": cert.overall_score,
        "key_columns": list(key_columns or cert.key_columns or []),
        "legacy_rows": cert.legacy_row_count,
        "target_rows": cert.target_row_count,
        "missing_in_target": cert.missing_in_target_count,
        "extra_in_target": cert.extra_in_target_count,
        "mismatched_cells": cert.mismatched_cell_count,
        "summary": cert.diagnostic_summary,
        "failing_column_names": [c["column"] for c in failing_col_objs],
        "failing_columns": failing_col_objs,
        "sample_diffs": [s.model_dump(mode="json") for s in cert.diff_samples[:10]],
    }


def resolve_verifier(
    config: MigrationConfig,
    *,
    spark_session: Any | None = None,
) -> Verifier:
    """Resolve `parity.verifier`: `'local'` or `'<module>:<factory>'`."""
    spec = (config.parity.verifier or "local").strip()
    if spec == "local":
        return ParityVerifier(config=config, spark_session=spark_session)
    if ":" not in spec:
        raise ValueError(
            f"Invalid parity.verifier '{spec}'. Expected 'local' or '<module>:<factory>'."
        )
    mod_name, attr_path = spec.split(":", 1)
    module = importlib.import_module(mod_name.strip())
    factory: Any = module
    for part in attr_path.strip().split("."):
        factory = getattr(factory, part)

    if callable(factory):
        sig = inspect.signature(factory)
        positional = [
            p
            for p in sig.parameters.values()
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in sig.parameters.values())
        instance = factory(config) if (positional or has_varargs) else factory()
    else:
        instance = factory

    if not hasattr(instance, "verify") or not callable(instance.verify):
        raise TypeError(
            f"Verifier factory '{spec}' must return an object implementing `verify(unit, module_code)`."
        )
    return instance  # type: ignore[no-any-return]


class _InterceptingDataFrameWriter:
    """Intercepts `df.write.mode(...).format('delta').saveAsTable(name)` for local PySpark verification."""

    def __init__(self, df: Any, outputs_dir: Path, written_registry: dict[str, Path]) -> None:
        self._df = df
        self._outputs_dir = outputs_dir
        self._written_registry = written_registry

    def mode(self, _save_mode: str) -> _InterceptingDataFrameWriter:
        return self

    def format(self, _source: str) -> _InterceptingDataFrameWriter:
        return self

    def option(self, _key: str, _value: Any) -> _InterceptingDataFrameWriter:
        return self

    def options(self, **_kwargs: Any) -> _InterceptingDataFrameWriter:
        return self

    def partitionBy(self, *_cols: str) -> _InterceptingDataFrameWriter:  # noqa: N802
        return self

    def saveAsTable(self, table_name: str) -> None:  # noqa: N802
        short = table_name.split(".")[-1].strip("`")
        self._outputs_dir.mkdir(parents=True, exist_ok=True)
        dest = self._outputs_dir / f"{short}.csv"

        columns = list(self._df.columns)
        rows = self._df.collect()
        with dest.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=columns)
            writer.writeheader()
            for row in rows:
                if isinstance(row, dict):
                    row_dict = row
                elif hasattr(row, "asDict"):
                    row_dict = row.asDict(recursive=False)
                else:
                    row_dict = dict(zip(columns, row, strict=False))
                writer.writerow({c: ("" if row_dict.get(c) is None else row_dict.get(c)) for c in columns})

        self._written_registry[short] = dest


class _InterceptingDataFrame:
    """Thin proxy around a Spark DataFrame that intercepts `.write` while preserving all Spark ops."""

    def __init__(self, inner: Any, outputs_dir: Path, written_registry: dict[str, Path]) -> None:
        self._inner = inner
        self._outputs_dir = outputs_dir
        self._written_registry = written_registry

    @property
    def write(self) -> _InterceptingDataFrameWriter:
        return _InterceptingDataFrameWriter(self._inner, self._outputs_dir, self._written_registry)

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._inner, name)
        if not callable(attr):
            return attr

        def _wrapped(*args: Any, **kwargs: Any) -> Any:
            unwrapped_args = [
                a._inner if isinstance(a, _InterceptingDataFrame) else a for a in args
            ]
            unwrapped_kwargs = {
                k: (v._inner if isinstance(v, _InterceptingDataFrame) else v)
                for k, v in kwargs.items()
            }
            res = attr(*unwrapped_args, **unwrapped_kwargs)
            if type(res) is type(self._inner):
                return _InterceptingDataFrame(res, self._outputs_dir, self._written_registry)
            return res

        return _wrapped


class _LocalSparkSessionProxy:
    """Proxies `spark.table('cat.sch.tbl')` & `df.write.saveAsTable(...)` to local golden/output files."""

    def __init__(self, spark: Any, inputs_dir: Path, outputs_dir: Path) -> None:
        self._spark = spark
        self._inputs_dir = inputs_dir
        self._outputs_dir = outputs_dir
        self.written_tables: dict[str, Path] = {}

    def _resolve_table_path(self, table_name: str) -> Path:
        short = table_name.split(".")[-1].strip("`")
        for search_dir in (self._outputs_dir, self._inputs_dir):
            if not search_dir.exists():
                continue
            for candidate_name in (short, short.lower()):
                for ext in (".parquet", ".csv", ".tsv", ".sas7bdat", ".xpt", ".jsonl"):
                    candidate = search_dir / f"{candidate_name}{ext}"
                    if candidate.exists():
                        return candidate
        raise FileNotFoundError(
            f"Could not resolve local input table '{table_name}' in {self._outputs_dir} or {self._inputs_dir}."
        )

    def table(self, table_name: str) -> _InterceptingDataFrame:
        path = self._resolve_table_path(table_name)
        ext = path.suffix.lower()
        if ext == ".parquet" and hasattr(self._spark, "read"):
            df = self._spark.read.parquet(str(path))
        elif ext == ".csv" and hasattr(self._spark, "read"):
            df = self._spark.read.option("header", True).option("inferSchema", True).csv(str(path))
        else:
            ds = load_dataset(path)
            df = self._spark.createDataFrame(ds.rows)
        return _InterceptingDataFrame(df, self._outputs_dir, self.written_tables)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._spark, name)


class ParityVerifier:
    """Executes a migrated unit and verifies all produced datasets against baselines."""

    def __init__(self, config: MigrationConfig, *, spark_session: Any | None = None) -> None:
        self.config = config
        self.engine = ParityEngine(config.parity)
        self._spark_session = spark_session

    def _find_baseline_file(self, dataset_name: str) -> Path | None:
        base_dir = self.config.golden_baselines_dir
        if base_dir is None or not base_dir.exists():
            return None
        short = dataset_name.split(".")[-1]
        for candidate_name in (short, short.lower(), dataset_name):
            for ext in (".csv", ".tsv", ".parquet", ".sas7bdat", ".xpt", ".jsonl"):
                candidate = base_dir / f"{candidate_name}{ext}"
                if candidate.exists():
                    return candidate
        return None

    def _load_generated_module(self, artifact: GeneratedArtifact) -> Any:
        out_root = self.config.output_dir.resolve()
        if str(out_root) not in sys.path:
            sys.path.insert(0, str(out_root))

        for mod_name in list(sys.modules.keys()):
            if mod_name == "shared" or mod_name.startswith("shared."):
                del sys.modules[mod_name]

        module_path = (out_root / artifact.target_path).resolve()
        if not module_path.exists():
            raise FileNotFoundError(f"Generated artifact missing at {module_path}")

        unique_mod_name = f"stratashift_exec_{artifact.unit_id}_{uuid.uuid4().hex[:6]}"
        spec = importlib.util.spec_from_file_location(unique_mod_name, str(module_path))
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Unable to load Python module spec from {module_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def _resolve_io_dirs(self) -> tuple[Path, Path]:
        out_root = self.config.output_dir.resolve()
        inputs_dir = (
            self.config.golden_inputs_dir.resolve()
            if self.config.golden_inputs_dir
            else (out_root / "inputs")
        )
        local_outputs_dir = (out_root / "local_outputs").resolve()
        local_outputs_dir.mkdir(parents=True, exist_ok=True)
        return inputs_dir, local_outputs_dir

    def _execute_local_module(
        self,
        artifact: GeneratedArtifact,
    ) -> dict[str, Path]:
        module = self._load_generated_module(artifact)
        run_local = getattr(module, "run_local", None)
        if run_local is None:
            raise AttributeError(
                f"Migrated module {artifact.target_path} must expose `run_local(inputs_dir, outputs_dir)`."
            )
        inputs_dir, local_outputs_dir = self._resolve_io_dirs()
        result = run_local(inputs_dir, local_outputs_dir)
        return {str(k): Path(v) for k, v in (result or {}).items()}

    def _get_or_create_local_spark(self) -> tuple[Any, bool]:
        """Return `(spark_session, created_locally)` for `pyspark_local` verification."""
        if self._spark_session is not None:
            return self._spark_session, False
        try:
            from pyspark.sql import SparkSession  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ImportError(
                "execution_mode='pyspark_local' requires PySpark (`pip install 'stratashift[databricks]'`) "
                "and a local Java runtime."
            ) from exc

        spark = (
            SparkSession.builder.master("local[2]")
            .appName(f"stratashift-parity-{self.config.project_name}")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        return spark, False

    def _execute_pyspark_local(self, artifact: GeneratedArtifact) -> dict[str, Path]:
        """Execute the actual generated `run_databricks(...)` against local files."""
        module = self._load_generated_module(artifact)
        run_databricks = getattr(module, "run_databricks", None)
        if run_databricks is None:
            raise AttributeError(
                f"Migrated module {artifact.target_path} must expose `run_databricks(...)`."
            )
        inputs_dir, local_outputs_dir = self._resolve_io_dirs()
        spark, _ = self._get_or_create_local_spark()
        proxy = _LocalSparkSessionProxy(spark, inputs_dir, local_outputs_dir)
        sig = inspect.signature(run_databricks)
        params = set(sig.parameters.keys())
        target_schema = self.config.databricks.scratch_schema or self.config.databricks.silver_schema
        if {"schema", "tables", "outputs", "params"}.issubset(params):
            ret = run_databricks(
                proxy,
                catalog=self.config.databricks.catalog,
                schema=target_schema,
                tables=getattr(module, "TABLES", {}),
                outputs=getattr(module, "OUTPUTS", []),
                params=getattr(module, "PARAMS", {}),
            )
            if isinstance(ret, dict):
                for work_key, df_obj in ret.items():
                    if hasattr(df_obj, "columns") and hasattr(df_obj, "collect"):
                        short = str(work_key).split(".")[-1].lower()
                        if short not in proxy.written_tables:
                            writer = _InterceptingDataFrameWriter(df_obj, local_outputs_dir, proxy.written_tables)
                            writer.saveAsTable(short)
        elif "schema" in params:
            run_databricks(proxy, catalog=self.config.databricks.catalog, schema=target_schema)
        else:
            run_databricks(proxy, catalog=self.config.databricks.catalog)
        return dict(proxy.written_tables)

    def _execute_databricks_live(self, artifact: GeneratedArtifact) -> dict[str, Path]:
        """Validate Databricks connectivity and execute migrated module verification."""
        host = os.environ.get(self.config.databricks.workspace_host_env)
        token = os.environ.get(self.config.databricks.token_env)
        if not host or not token:
            raise RuntimeError(
                "databricks_live execution requires "
                f"{self.config.databricks.workspace_host_env} and {self.config.databricks.token_env}."
            )
        try:
            from databricks.sdk import WorkspaceClient  # type: ignore[import-not-found,import-untyped]
        except ImportError as exc:
            raise ImportError(
                "Install Databricks extras first: pip install 'stratashift[databricks]'"
            ) from exc

        client = WorkspaceClient(host=host, token=token)
        _ = client.current_user.me()
        if self._spark_session is not None:
            return self._execute_pyspark_local(artifact)
        return self._execute_local_module(artifact)

    def _persist_certificate(self, cert: ParityCertificate) -> None:
        cert_dir = self.config.output_dir / "certificates"
        cert_dir.mkdir(parents=True, exist_ok=True)
        cert_file = cert_dir / f"{cert.unit_id}__{cert.dataset_name}.parity.json"
        cert_file.write_text(cert.model_dump_json(indent=2), encoding="utf-8")

    def verify(
        self,
        unit: MigrationUnit,
        module_code: str,
    ) -> list[ParityCertificate]:
        """Verifier protocol entrypoint: persist `module_code` if needed and verify `unit`."""
        safe = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in unit.unit_id)
        rel_path = f"jobs/{safe}.py"
        disk_path = self.config.output_dir / rel_path
        disk_path.parent.mkdir(parents=True, exist_ok=True)
        if module_code and (not disk_path.exists() or disk_path.read_text(encoding="utf-8") != module_code):
            disk_path.write_text(module_code, encoding="utf-8")
        artifact = GeneratedArtifact(
            unit_id=unit.unit_id,
            target_path=rel_path,
            language="python",
            code=module_code,
        )
        return self.execute_and_verify_unit(unit=unit, artifact=artifact)

    def execute_and_verify_unit(
        self,
        *,
        unit: MigrationUnit,
        artifact: GeneratedArtifact,
    ) -> list[ParityCertificate]:
        """Run the migrated unit and verify every output dataset against golden baselines."""
        mode = self.config.databricks.execution_mode
        if mode == "pyspark_local":
            produced = self._execute_pyspark_local(artifact)
        elif mode == "databricks_live":
            produced = self._execute_databricks_live(artifact)
        else:
            produced = self._execute_local_module(artifact)

        # Fail closed when nothing was produced unless this is explicitly a macro/utility library with no outputs.
        if not produced:
            is_library = unit.unit_type == "macro_library" and not unit.outputs_written
            if is_library:
                cert = ParityCertificate(
                    certificate_id=f"cert_{unit.unit_id}_module_ok_{uuid.uuid4().hex[:6]}",
                    unit_id=unit.unit_id,
                    dataset_name="(library_module)",
                    passed=True,
                    overall_score=1.0,
                    diagnostic_summary="Utility/macro library compiled and executed cleanly.",
                )
            else:
                expected_label = ", ".join(unit.outputs_written) if unit.outputs_written else unit.unit_id
                cert = ParityCertificate(
                    certificate_id=f"cert_{unit.unit_id}_no_output_{uuid.uuid4().hex[:6]}",
                    unit_id=unit.unit_id,
                    dataset_name=unit.outputs_written[0].split(".")[-1] if unit.outputs_written else unit.unit_id,
                    passed=False,
                    overall_score=0.0,
                    diagnostic_summary=(
                        f"Module produced 0 output datasets (false pass blocked); expected: {expected_label}."
                    ),
                )
            self._persist_certificate(cert)
            return [cert]

        certificates: list[ParityCertificate] = []
        produced_shorts: set[str] = set()
        for ds_name, target_path in produced.items():
            short_name = ds_name.split(".")[-1]
            produced_shorts.add(short_name.lower())
            baseline_path = self._find_baseline_file(short_name)
            if baseline_path is None:
                allow_missing = self.config.parity.allow_missing_baseline
                cert = ParityCertificate(
                    certificate_id=f"cert_{unit.unit_id}_{short_name}_nobase_{uuid.uuid4().hex[:6]}",
                    unit_id=unit.unit_id,
                    dataset_name=short_name,
                    passed=allow_missing,
                    overall_score=1.0 if allow_missing else 0.0,
                    diagnostic_summary=(
                        f"Executed cleanly -> {target_path.name} (baseline check bypassed via allow_missing_baseline=True)."
                        if allow_missing
                        else f"No golden baseline file found for output '{short_name}' (false pass blocked)."
                    ),
                )
                self._persist_certificate(cert)
                certificates.append(cert)
                continue

            keys = (
                self.config.dataset_keys.get(short_name)
                or self.config.dataset_keys.get(ds_name)
                or None
            )
            cert = self.engine.compare_files(
                unit_id=unit.unit_id,
                dataset_name=short_name,
                legacy_path=baseline_path,
                target_path=target_path,
                key_columns=keys,
                waivers=load_parity_waivers(self.config.waivers_path),
            )
            self._persist_certificate(cert)
            certificates.append(cert)

        # Also fail if an expected persistent output from the unit was silently omitted
        for expected_out in unit.outputs_written:
            exp_short = expected_out.split(".")[-1]
            if exp_short.lower() not in produced_shorts and self._find_baseline_file(exp_short) is not None:
                missing_cert = ParityCertificate(
                    certificate_id=f"cert_{unit.unit_id}_{exp_short}_missing_{uuid.uuid4().hex[:6]}",
                    unit_id=unit.unit_id,
                    dataset_name=exp_short,
                    passed=False,
                    overall_score=0.0,
                    diagnostic_summary=(
                        f"Expected output '{exp_short}' has a golden baseline but was not produced by the module."
                    ),
                )
                self._persist_certificate(missing_cert)
                certificates.append(missing_cert)

        return certificates
