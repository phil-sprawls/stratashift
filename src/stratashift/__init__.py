"""StrataShift — Autonomous Enterprise Data Platform Migration Engine.

Orchestrated by Gemini 4 Neon (primary architect & swarm coordinator) managing
swarms of Gemini 4 Hydrogen subagents, with automated multi-tier parity proof.
"""

from stratashift.config import MigrationConfig, ModelConfig, ParityConfig, SwarmConfig
from stratashift.models import (
    ArchitectureContract,
    MigrationMetrics,
    MigrationUnit,
    ParityCertificate,
    UnitStatus,
    WavePlan,
)

__version__ = "0.1.0"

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
