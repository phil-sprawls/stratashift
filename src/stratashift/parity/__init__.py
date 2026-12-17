"""Multi-tier automated parity proof engine and execution verifier."""

from stratashift.parity.duckdb_engine import compare_files_duckdb, duckdb_available
from stratashift.parity.engine import ParityEngine
from stratashift.parity.loaders import TabularDataset, load_dataset
from stratashift.parity.spark_parity import (
    DatabricksStatementExecutor,
    execute_spark_parity_uc,
    generate_spark_parity_sql,
)
from stratashift.parity.statistical_parity import (
    StatisticalParityConfig,
    StatisticalParityEngine,
    compute_ks_2samp,
    compute_psi,
    compute_quantile_diffs,
    compute_roc_auc,
    compute_spearman,
)
from stratashift.parity.verifier import ParityVerifier

__all__ = [
    "DatabricksStatementExecutor",
    "ParityEngine",
    "ParityVerifier",
    "StatisticalParityConfig",
    "StatisticalParityEngine",
    "TabularDataset",
    "compare_files_duckdb",
    "compute_ks_2samp",
    "compute_psi",
    "compute_quantile_diffs",
    "compute_roc_auc",
    "compute_spearman",
    "duckdb_available",
    "execute_spark_parity_uc",
    "generate_spark_parity_sql",
    "load_dataset",
]
