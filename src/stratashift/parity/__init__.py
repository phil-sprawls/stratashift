"""Multi-tier automated parity proof engine and execution verifier."""

from stratashift.parity.duckdb_engine import compare_files_duckdb, duckdb_available
from stratashift.parity.engine import ParityEngine
from stratashift.parity.loaders import TabularDataset, load_dataset
from stratashift.parity.spark_parity import (
    DatabricksStatementExecutor,
    execute_spark_parity_uc,
    generate_spark_parity_sql,
)
from stratashift.parity.verifier import ParityVerifier

__all__ = [
    "DatabricksStatementExecutor",
    "ParityEngine",
    "ParityVerifier",
    "TabularDataset",
    "compare_files_duckdb",
    "duckdb_available",
    "execute_spark_parity_uc",
    "generate_spark_parity_sql",
    "load_dataset",
]
