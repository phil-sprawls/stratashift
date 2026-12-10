"""Abstract plugin contracts and global registry for source and target platforms.

Open-source contributors can add new legacy sources (Teradata, Informatica, Netezza,
Oracle PL/SQL, Ab Initio) or modern targets (Databricks, Snowflake, BigQuery, Fabric)
by implementing `SourcePlugin` or `TargetPlugin` and registering them on `registry`.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

from stratashift.config import MigrationConfig
from stratashift.models import ArchitectureContract, MigrationUnit, WavePlan


class SourcePlugin(ABC):
    """Discovers and statically analyzes legacy data platform workflows."""

    name: str
    file_extensions: tuple[str, ...]

    @abstractmethod
    def discover(self, source_dir: Path) -> list[MigrationUnit]:
        """Scan `source_dir` and return parsed MigrationUnits with lineage & hazards."""


class TargetPlugin(ABC):
    """Generates target-platform guidelines and deployment orchestration bundles."""

    name: str

    @abstractmethod
    def render_target_guidelines(self, config: MigrationConfig) -> str:
        """Return target-platform engineering guidelines injected into Hydrogen prompts."""

    @abstractmethod
    def emit_orchestration_bundle(
        self,
        *,
        plan: WavePlan,
        contract: ArchitectureContract,
        config: MigrationConfig,
        output_dir: Path,
    ) -> list[Path]:
        """Emit target-platform workflow deployment files (e.g. Databricks Asset Bundle)."""


class PluginRegistry:
    """Central registry for StrataShift source and target platform plugins."""

    def __init__(self) -> None:
        self._sources: dict[str, SourcePlugin] = {}
        self._targets: dict[str, TargetPlugin] = {}

    def register_source(self, plugin: SourcePlugin) -> None:
        self._sources[plugin.name.lower()] = plugin

    def register_target(self, plugin: TargetPlugin) -> None:
        self._targets[plugin.name.lower()] = plugin

    def get_source(self, name: str) -> SourcePlugin:
        key = name.lower()
        if key not in self._sources:
            avail = ", ".join(sorted(self._sources))
            raise KeyError(f"Unknown source plugin '{name}'. Available: {avail}")
        return self._sources[key]

    def get_target(self, name: str) -> TargetPlugin:
        key = name.lower()
        if key not in self._targets:
            avail = ", ".join(sorted(self._targets))
            raise KeyError(f"Unknown target plugin '{name}'. Available: {avail}")
        return self._targets[key]

    def list_sources(self) -> list[str]:
        return sorted(self._sources)

    def list_targets(self) -> list[str]:
        return sorted(self._targets)


registry = PluginRegistry()
