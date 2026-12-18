"""Individual Self-Service Databricks Notebook Mode for StrataShift."""

from stratashift.notebook.exporter import (
    render_databricks_notebook_source,
    render_ipynb_json,
)
from stratashift.notebook.html_card import render_notebook_parity_html
from stratashift.notebook.session import (
    DatabricksNotebookContext,
    SelfServiceSession,
    apply_uc_table_bindings,
    build_self_service_receipt,
    convert_egp,
    convert_sas,
    detect_databricks_notebook_context,
    parse_user_table_mapping,
    publish_self_service_receipt,
    resolve_uc_tables_readonly,
)

__all__ = [
    "DatabricksNotebookContext",
    "SelfServiceSession",
    "apply_uc_table_bindings",
    "build_self_service_receipt",
    "convert_egp",
    "convert_sas",
    "detect_databricks_notebook_context",
    "parse_user_table_mapping",
    "publish_self_service_receipt",
    "render_databricks_notebook_source",
    "render_ipynb_json",
    "render_notebook_parity_html",
    "resolve_uc_tables_readonly",
]
