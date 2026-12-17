"""Extensible source and target platform plugin registry."""

from stratashift.plugins.base import PluginRegistry, SourcePlugin, TargetPlugin, registry
from stratashift.plugins.dag_planner import DAGWavePlanner
from stratashift.plugins.databricks_plugin import DatabricksTargetPlugin
from stratashift.plugins.egp_extractor import extract_egp
from stratashift.plugins.mprint_deobfuscator import (
    MPrintDeobfuscator,
    generate_mprint_capture_wrapper,
    parse_sas_runtime_log,
)
from stratashift.plugins.sas_plugin import SASSourcePlugin

# Register built-in first-class plugins
registry.register_source(SASSourcePlugin())
registry.register_target(DatabricksTargetPlugin())

__all__ = [
    "DAGWavePlanner",
    "DatabricksTargetPlugin",
    "MPrintDeobfuscator",
    "PluginRegistry",
    "SASSourcePlugin",
    "SourcePlugin",
    "TargetPlugin",
    "extract_egp",
    "generate_mprint_capture_wrapper",
    "parse_sas_runtime_log",
    "registry",
]
