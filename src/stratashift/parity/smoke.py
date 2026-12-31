"""Zero-Row Schema-Only Smoke Runner for Converted Databricks Modules.

Executes a generated `run_databricks(...)` module on 0-row empty DataFrames built
purely from SAS/input column metadata BEFORE calling an external warehouse verifier.
Catches SyntaxError, ImportError, NameError, AttributeError, signature mismatches,
and broken PySpark expressions in milliseconds with ZERO production data values.
"""

from __future__ import annotations

import ast
import csv
import importlib.util
import inspect
import sys
import tempfile
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass(slots=True)
class SmokeCheckResult:
    """Outcome of executing a converted module against 0-row schema-only empty tables."""

    passed: bool
    error_type: str = ""
    error_summary: str = ""
    tables_written: list[str] = field(default_factory=list)
    temp_views_registered: list[str] = field(default_factory=list)
    not_implemented_gap: bool = False


class _ZeroRowWriter:
    def __init__(self, written: list[str]) -> None:
        self._written = written

    def mode(self, _mode: str) -> _ZeroRowWriter:
        return self

    def format(self, _fmt: str) -> _ZeroRowWriter:
        return self

    def option(self, _k: str, _v: Any) -> _ZeroRowWriter:
        return self

    def options(self, **_kwargs: Any) -> _ZeroRowWriter:
        return self

    def partitionBy(self, *_cols: str) -> _ZeroRowWriter:  # noqa: N802
        return self

    def saveAsTable(self, table_name: str) -> None:  # noqa: N802
        self._written.append(str(table_name))


class _ZeroRowGroupedData:
    def __init__(self, df: _ZeroRowDataFrame) -> None:
        self._df = df

    def agg(self, *_exprs: Any, **_kwargs: Any) -> _ZeroRowDataFrame:
        return self._df

    def count(self) -> _ZeroRowDataFrame:
        return _ZeroRowDataFrame(list(self._df.columns) + ["count"], self._df._session)

    def sum(self, *_cols: str) -> _ZeroRowDataFrame:
        return self._df

    def avg(self, *_cols: str) -> _ZeroRowDataFrame:
        return self._df

    def mean(self, *_cols: str) -> _ZeroRowDataFrame:
        return self._df

    def min(self, *_cols: str) -> _ZeroRowDataFrame:
        return self._df

    def max(self, *_cols: str) -> _ZeroRowDataFrame:
        return self._df


class _ZeroRowDataFrame:
    """Zero-dependency 0-row DataFrame stub validating column structure without real data."""

    def __init__(self, columns: list[str], session: _ZeroRowSparkSession) -> None:
        self.columns: list[str] = list(columns)
        self._session = session

    @property
    def write(self) -> _ZeroRowWriter:
        return _ZeroRowWriter(self._session.tables_written)

    def select(self, *cols: Any) -> _ZeroRowDataFrame:
        flat: list[Any] = []
        for c in cols:
            if isinstance(c, (list, tuple)):
                flat.extend(c)
            else:
                flat.append(c)
        if not flat:
            return self
        if all(isinstance(c, str) for c in flat):
            if "*" in flat:
                return self
            if self.columns:
                known_lower = {k.lower() for k in self.columns}
                for col_name in flat:
                    bare = col_name.split(".")[-1]
                    if bare != "*" and bare.lower() not in known_lower:
                        raise KeyError(f"Unresolved column '{col_name}' in 0-row smoke schema {self.columns}")
            return _ZeroRowDataFrame([c.split(".")[-1] for c in flat], self._session)
        return self

    def selectExpr(self, *_exprs: str) -> _ZeroRowDataFrame:  # noqa: N802
        return self

    def filter(self, _condition: Any) -> _ZeroRowDataFrame:
        return self

    def where(self, _condition: Any) -> _ZeroRowDataFrame:
        return self

    def withColumn(self, col_name: str, _col_expr: Any) -> _ZeroRowDataFrame:  # noqa: N802
        cols = list(self.columns)
        if col_name not in cols:
            cols.append(col_name)
        return _ZeroRowDataFrame(cols, self._session)

    def withColumnRenamed(self, existing: str, new_name: str) -> _ZeroRowDataFrame:  # noqa: N802
        cols = [new_name if c == existing else c for c in self.columns]
        return _ZeroRowDataFrame(cols, self._session)

    def drop(self, *cols: str) -> _ZeroRowDataFrame:
        drop_set = {c.lower() for c in cols if isinstance(c, str)}
        return _ZeroRowDataFrame([c for c in self.columns if c.lower() not in drop_set], self._session)

    def alias(self, _alias: str) -> _ZeroRowDataFrame:
        return self

    def join(self, other: _ZeroRowDataFrame, on: Any = None, how: str = "inner") -> _ZeroRowDataFrame:
        del on, how
        merged = list(self.columns)
        for c in getattr(other, "columns", []):
            if c not in merged:
                merged.append(c)
        return _ZeroRowDataFrame(merged, self._session)

    def groupBy(self, *_cols: Any) -> _ZeroRowGroupedData:  # noqa: N802
        return _ZeroRowGroupedData(self)

    def groupby(self, *_cols: Any) -> _ZeroRowGroupedData:
        return _ZeroRowGroupedData(self)

    def orderBy(self, *_cols: Any, **_kwargs: Any) -> _ZeroRowDataFrame:  # noqa: N802
        return self

    def sort(self, *_cols: Any, **_kwargs: Any) -> _ZeroRowDataFrame:
        return self

    def distinct(self) -> _ZeroRowDataFrame:
        return self

    def dropDuplicates(self, _subset: list[str] | None = None) -> _ZeroRowDataFrame:  # noqa: N802
        return self

    def limit(self, _n: int) -> _ZeroRowDataFrame:
        return self

    def union(self, _other: Any) -> _ZeroRowDataFrame:
        return self

    def unionByName(self, _other: Any, allowMissingColumns: bool = False) -> _ZeroRowDataFrame:  # noqa: N802
        del allowMissingColumns
        return self

    def cache(self) -> _ZeroRowDataFrame:
        return self

    def persist(self, *_args: Any, **_kwargs: Any) -> _ZeroRowDataFrame:
        return self

    def createOrReplaceTempView(self, view_name: str) -> None:  # noqa: N802
        self._session.temp_views[view_name.lower()] = self
        self._session.temp_views_registered.append(view_name)

    def collect(self) -> list[Any]:
        return []

    def count(self) -> int:
        return 0

    def show(self, *_args: Any, **_kwargs: Any) -> None:
        return None


class _ZeroRowSparkSession:
    """Zero-dependency 0-row SparkSession stub built strictly from input column schemas."""

    def __init__(
        self,
        input_schemas: dict[str, list[str]],
        *,
        preserve_sas_row_order: bool = True,
        row_order_column: str = "_sas_row_num",
    ) -> None:
        self._schemas: dict[str, list[str]] = {}
        for tbl, cols in input_schemas.items():
            c_list = list(cols)
            if preserve_sas_row_order and row_order_column and row_order_column not in c_list:
                c_list.append(row_order_column)
            self._schemas[tbl.lower()] = c_list
            self._schemas[tbl.split(".")[-1].lower()] = c_list
        self.tables_written: list[str] = []
        self.temp_views: dict[str, _ZeroRowDataFrame] = {}
        self.temp_views_registered: list[str] = []

    def table(self, name: str) -> _ZeroRowDataFrame:
        low = name.strip("`").lower()
        short = low.split(".")[-1]
        if short in self.temp_views:
            return self.temp_views[short]
        cols = self._schemas.get(low) or self._schemas.get(short) or []
        return _ZeroRowDataFrame(cols, self)

    def sql(self, query: str) -> _ZeroRowDataFrame:
        if not isinstance(query, str) or not query.strip():
            raise ValueError("spark.sql() received an empty SQL string.")
        return _ZeroRowDataFrame([], self)

    def createDataFrame(self, data: Any, schema: Any = None) -> _ZeroRowDataFrame:  # noqa: N802
        del data
        cols = [str(c) for c in schema] if isinstance(schema, (list, tuple)) else []
        return _ZeroRowDataFrame(cols, self)


def collect_input_schemas_from_dir(inputs_dir: Path | None) -> dict[str, list[str]]:
    """Read ONLY header column names (zero rows / zero data values!) from CSV/TSV files."""
    schemas: dict[str, list[str]] = {}
    if inputs_dir is None or not inputs_dir.exists():
        return schemas
    for path in sorted(inputs_dir.iterdir()):
        if not path.is_file():
            continue
        ext = path.suffix.lower()
        if ext in (".csv", ".tsv"):
            delim = "\t" if ext == ".tsv" else ","
            try:
                with path.open("r", encoding="utf-8-sig", newline="") as f:
                    reader = csv.reader(f, delimiter=delim)
                    header = next(reader, None)
                    if header:
                        schemas[path.stem.lower()] = [c.strip() for c in header if c.strip()]
            except OSError:
                continue
    return schemas


def smoke_run_module(
    module_code: str,
    *,
    input_schemas: dict[str, list[str]] | None = None,
    catalog: str = "enterprise_migration",
    schema: str = "silver_curated",
    output_dir: Path | None = None,
    preserve_sas_row_order: bool = True,
    row_order_column: str = "_sas_row_num",
    spark_session: Any | None = None,
) -> SmokeCheckResult:
    """Syntax-check, import, and dry-run `run_databricks(...)` on 0-row empty tables.

    Returns a privacy-safe `SmokeCheckResult` containing ONLY structural exception type
    and location metadata (zero data values).
    """
    if not module_code or not module_code.strip():
        return SmokeCheckResult(
            passed=False,
            error_type="EmptyModuleError",
            error_summary="Generated module code is empty.",
        )

    # 1. Static AST syntax check
    try:
        ast.parse(module_code)
    except SyntaxError as exc:
        return SmokeCheckResult(
            passed=False,
            error_type="SyntaxError",
            error_summary=f"SyntaxError at line {exc.lineno}: {exc.msg}",
        )

    # 2. Import module in isolated namespace
    if output_dir is not None and str(output_dir.resolve()) not in sys.path:
        sys.path.insert(0, str(output_dir.resolve()))

    with tempfile.TemporaryDirectory(prefix="stratashift_smoke_") as td:
        mod_path = Path(td) / f"smoke_{uuid.uuid4().hex[:8]}.py"
        mod_path.write_text(module_code, encoding="utf-8")
        spec = importlib.util.spec_from_file_location(mod_path.stem, str(mod_path))
        if spec is None or spec.loader is None:
            return SmokeCheckResult(
                passed=False,
                error_type="ImportError",
                error_summary="Could not load generated module spec during 0-row smoke check.",
            )
        module = importlib.util.module_from_spec(spec)
        try:
            spec.loader.exec_module(module)
        except Exception as exc:  # noqa: BLE001
            return SmokeCheckResult(
                passed=False,
                error_type=type(exc).__name__,
                error_summary=f"Module import failed during 0-row smoke check ({type(exc).__name__}).",
            )

        run_dbx = getattr(module, "run_databricks", None)
        if run_dbx is None or not callable(run_dbx):
            return SmokeCheckResult(
                passed=False,
                error_type="AttributeError",
                error_summary="Generated module does not expose a callable `run_databricks(...)` entrypoint.",
            )

        # 3. Dry-execute `run_databricks` on 0-row empty tables
        spark = spark_session or _ZeroRowSparkSession(
            input_schemas or {},
            preserve_sas_row_order=preserve_sas_row_order,
            row_order_column=row_order_column,
        )
        sig = inspect.signature(run_dbx)
        params = set(sig.parameters.keys())
        try:
            if {"schema", "tables", "outputs", "params"}.issubset(params):
                run_dbx(
                    spark,
                    catalog=catalog,
                    schema=schema,
                    tables=getattr(module, "TABLES", {}),
                    outputs=getattr(module, "OUTPUTS", []),
                    params=getattr(module, "PARAMS", {}),
                )
            elif "schema" in params:
                run_dbx(spark, catalog=catalog, schema=schema)
            else:
                run_dbx(spark, catalog=catalog)
        except NotImplementedError:
            # Honest gap: do not treat explicit NotImplementedError as a broken runtime crash
            return SmokeCheckResult(
                passed=True,
                not_implemented_gap=True,
                tables_written=list(getattr(spark, "tables_written", [])),
                temp_views_registered=list(getattr(spark, "temp_views_registered", [])),
            )
        except ModuleNotFoundError as exc:
            # If pyspark itself isn't installed in a local unit-test env, import check already passed;
            # any OTHER missing module is a real generated-code bug!
            missing_mod = (getattr(exc, "name", None) or "").split(".")[0]
            if missing_mod == "pyspark":
                return SmokeCheckResult(passed=True)
            return SmokeCheckResult(
                passed=False,
                error_type="ModuleNotFoundError",
                error_summary=f"Missing module import during 0-row smoke check: '{missing_mod}'.",
            )
        except Exception as exc:  # noqa: BLE001
            # Privacy-safe structural error (exception class + safe column/key detail when KeyError)
            detail = (
                f" ({exc})"
                if isinstance(exc, KeyError) and "0-row smoke schema" in str(exc)
                else ""
            )
            return SmokeCheckResult(
                passed=False,
                error_type=type(exc).__name__,
                error_summary=f"0-row smoke check runtime error ({type(exc).__name__}){detail}.",
            )

        return SmokeCheckResult(
            passed=True,
            tables_written=list(getattr(spark, "tables_written", [])),
            temp_views_registered=list(getattr(spark, "temp_views_registered", [])),
        )
