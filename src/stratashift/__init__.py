"""StrataShift — Open-source, model-agnostic SAS-to-Databricks migration & parity proof engine."""

from stratashift.config import MigrationConfig, ModelConfig, ParityConfig, SwarmConfig
from stratashift.models import (
    ArchitectureContract,
    MigrationMetrics,
    MigrationUnit,
    ParityCertificate,
    UnitStatus,
    WavePlan,
)

__version__ = "0.4.1"

__all__ = [
    "__version__",
    "ArchitectureContract",
    "MigrationConfig",
    "MigrationMetrics",
    "MigrationUnit",
    "ModelConfig",
    "ParityCertificate",
    "ParityConfig",
    "SwarmConfig",
    "UnitStatus",
    "WavePlan",
]
