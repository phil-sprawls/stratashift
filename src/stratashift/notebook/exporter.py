"""Databricks Notebook Source (.py) & Jupyter (.ipynb) Exporter.

Transforms StrataShift-converted Python modules (`run_databricks` + helpers +
governed Unity Catalog table bindings) into clean, idiomatic Databricks notebooks
(`# Databricks notebook source` / `# COMMAND ----------`) ready to run immediately
in an analyst's private Databricks workspace folder.
"""

from __future__ import annotations

import json
from typing import Any

from stratashift.models import SemanticHazard


def _md_cell_lines(md_lines: list[str]) -> list[str]:
    return ["# MAGIC %md"] + [f"# MAGIC {line}" if line else "# MAGIC" for line in md_lines]


def render_databricks_notebook_source(
    *,
    title: str,
    source_name: str,
    python_code: str,
    catalog: str = "main",
    schema: str = "default",
    resolved_uc_tables: dict[str, str] | None = None,
    unresolved_tables: list[str] | None = None,
    hazards: list[SemanticHazard] | None = None,
    compiled_deterministically: bool = False,
    llm_provider_used: str = "none",
) -> str:
    """Render a runnable `# Databricks notebook source` `.py` file with widgets and UC bindings."""
    resolved = resolved_uc_tables or {}
    unresolved = unresolved_tables or []
    hazard_list = hazards or []

    mode_badge = (
        "$0-Token Deterministic Pre-Compiler"
        if compiled_deterministically
        else f"Self-Service LLM ({llm_provider_used})"
    )

    md_header = [
        f"# {title}",
        "",
        f"- **Legacy Source:** `{source_name}`",
        f"- **Conversion Mode:** `{mode_badge}`",
        f"- **Governed UC Tables Auto-Bound:** `{len(resolved)}`",
    ]
    if resolved:
        md_header.append("")
        md_header.append("### Auto-Bound Unity Catalog Tables (Read-Only Governance Registry)")
        md_header.append("| Legacy SAS Reference | Governed Unity Catalog Table |")
        md_header.append("|---|---|")
        for legacy, uc_tbl in sorted(resolved.items()):
            md_header.append(f"| `{legacy}` | `{uc_tbl}` |")

    if unresolved:
        md_header.append("")
        md_header.append("### Unresolved / Local Tables (Verify Before Production)")
        for tbl in sorted(unresolved):
            md_header.append(f"- `{tbl}`")

    if hazard_list:
        md_header.append("")
        md_header.append("### Detected SAS Semantic Hazards")
        for hz in hazard_list:
            md_header.append(f"- **[{hz.severity.value.upper()}] `{hz.code}`** — {hz.title}: {hz.mitigation_hint}")

    cells: list[str] = []
    cells.append("\n".join(_md_cell_lines(md_header)))

    # Cell 2: Widgets & UC Table Binding Map
    uc_map_repr = repr(dict(sorted(resolved.items())))
    cell_params = "\n".join(
        [
            "# Parameter widgets (safe to run interactively or via Databricks Workflows)",
            "try:",
            f"    dbutils.widgets.text('catalog', {catalog!r}, 'Target Unity Catalog')",
            f"    dbutils.widgets.text('schema', {schema!r}, 'Target Schema')",
            "    CATALOG = dbutils.widgets.get('catalog')",
            "    SCHEMA = dbutils.widgets.get('schema')",
            "except NameError:",
            f"    CATALOG = {catalog!r}",
            f"    SCHEMA = {schema!r}",
            "",
            "# Auto-bound Unity Catalog table map from central governance registry (read-only)",
            f"UC_TABLE_MAP: dict[str, str] = {uc_map_repr}",
            "",
            "def resolve_table(legacy_ref: str, default_fqn: str) -> str:",
            "    key = legacy_ref.strip().lower()",
            "    return UC_TABLE_MAP.get(key) or UC_TABLE_MAP.get(key.split('.')[-1]) or default_fqn",
        ]
    )
    cells.append(cell_params)

    # Cell 3: Converted transformation logic
    cells.append(python_code.strip())

    # Cell 4: Execution trigger
    cell_exec = "\n".join(
        [
            "# Execute on Databricks Spark (no-op if imported as a module outside Spark)",
            "if 'spark' in globals():",
            "    run_databricks(spark, catalog=CATALOG)",
            "    print(f'StrataShift notebook completed successfully in catalog={CATALOG}')",
        ]
    )
    cells.append(cell_exec)

    return "# Databricks notebook source\n" + "\n\n# COMMAND ----------\n\n".join(cells) + "\n"


def render_ipynb_json(
    *,
    title: str,
    source_name: str,
    python_code: str,
    catalog: str = "main",
    schema: str = "default",
    resolved_uc_tables: dict[str, str] | None = None,
    unresolved_tables: list[str] | None = None,
    hazards: list[SemanticHazard] | None = None,
    compiled_deterministically: bool = False,
    llm_provider_used: str = "none",
) -> str:
    """Render a standard `.ipynb` (nbformat 4) JSON notebook importable into Databricks or Jupyter."""
    resolved = resolved_uc_tables or {}
    unresolved = unresolved_tables or []
    hazard_list = hazards or []

    md_lines = [
        f"# {title}\n",
        f"- **Legacy Source:** `{source_name}`\n",
        f"- **Conversion Mode:** `{'Deterministic ($0-token)' if compiled_deterministically else llm_provider_used}`\n",
        f"- **Governed UC Tables Auto-Bound:** `{len(resolved)}`\n",
    ]
    if unresolved:
        md_lines.append("\n**Unresolved tables:** " + ", ".join(f"`{t}`" for t in sorted(unresolved)) + "\n")
    if hazard_list:
        md_lines.append("\n**Hazards:** " + ", ".join(f"`{h.code}`" for h in hazard_list) + "\n")

    uc_map_repr = repr(dict(sorted(resolved.items())))
    param_src = (
        f"CATALOG = {catalog!r}\n"
        f"SCHEMA = {schema!r}\n"
        f"UC_TABLE_MAP = {uc_map_repr}\n"
    )
    exec_src = (
        "if 'spark' in globals():\n"
        "    run_databricks(spark, catalog=CATALOG)\n"
    )

    nb: dict[str, Any] = {
        "nbformat": 4,
        "nbformat_minor": 5,
        "metadata": {
            "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python", "version": "3.12"},
            "stratashift": {
                "source_name": source_name,
                "compiled_deterministically": compiled_deterministically,
                "resolved_uc_tables": resolved,
            },
        },
        "cells": [
            {"cell_type": "markdown", "metadata": {}, "source": md_lines},
            {
                "cell_type": "code",
                "execution_count": None,
                "metadata": {},
                "outputs": [],
                "source": param_src.splitlines(keepends=True),
            },
            {
                "cell_type": "code",
                "execution_count": None,
                "metadata": {},
                "outputs": [],
                "source": (python_code.strip() + "\n").splitlines(keepends=True),
            },
            {
                "cell_type": "code",
                "execution_count": None,
                "metadata": {},
                "outputs": [],
                "source": exec_src.splitlines(keepends=True),
            },
        ],
    }
    return json.dumps(nb, indent=2) + "\n"
