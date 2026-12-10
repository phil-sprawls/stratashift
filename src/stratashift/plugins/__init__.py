"""Extensible source and target platform plugin registry."""

from stratashift.plugins.base import PluginRegistry, SourcePlugin, TargetPlugin, registry
from stratashift.plugins.dag_planner import DAGWavePlanner
from stratashift.plugins.databricks_plugin import DatabricksTargetPlugin
from stratashift.plugins.sas_plugin import SASSourcePlugin

# Register built-in first-class plugins
registry.register_source(SASSourcePlugin())
registry.register_target(DatabricksTargetPlugin())

__all__ = [
    "DAGWavePlanner",
    "DatabricksTargetPlugin",
    "PluginRegistry",
    "SASSourcePlugin",
    "SourcePlugin",
    "TargetPlugin",
    "registry",
]
