# Databricks notebook source
# MAGIC %md
# MAGIC # StrataShift — Self-Service Individual SAS / `.egp` Converter
# MAGIC
# MAGIC **For analysts migrating private SAS scripts or SAS Enterprise Guide (`.egp`) projects directly inside Databricks.**
# MAGIC
# MAGIC - **Private by Default:** Runs 100% inside your own Databricks workspace using Databricks FMAPI (zero external egress, no API keys needed). Your SAS source code never leaves your personal folder or UC Volume.
# MAGIC - **$0-Token Deterministic First:** Simple `PROC FORMAT`, `PROC SORT`, `PROC SQL`, and `DATA` steps compile deterministically in milliseconds before touching any LLM.
# MAGIC - **Auto-Bound Unity Catalog Tables:** Optionally points your converted notebook at official governed Unity Catalog tables from your organization's read-only registry.
# MAGIC - **Optional Metadata-Only Receipt:** Keep `publish_metadata_receipt = false` for a 100% private run, or set to `true` to log *only* table references & parity pass/fail metadata (never your code) so IT knows when legacy SAS servers can be retired.

# COMMAND ----------

# MAGIC %pip install -q stratashift

# COMMAND ----------

# Configure widgets (edit values in the widget bar above this notebook)
dbutils.widgets.text("input_path", "/Volumes/main/default/my_sas_inbox/my_script.sas", "1. Path to .sas or .egp file")
dbutils.widgets.text("output_dir", "/Volumes/main/default/my_sas_inbox/converted", "2. Output folder for Databricks notebook(s)")
dbutils.widgets.text("catalog", "main", "3. Target Unity Catalog")
dbutils.widgets.text("schema", "default", "4. Target Schema")
dbutils.widgets.text("inputs_dir", "", "5. (Optional) Sample inputs folder for inline parity")
dbutils.widgets.text("baseline_dir", "", "6. (Optional) SAS baseline outputs folder for inline parity")
dbutils.widgets.text("central_state_db", "", "7. (Optional) Read-only central state.db for UC auto-binding")
dbutils.widgets.text("sources_yaml", "", "8. (Optional) Read-only sources.yaml for UC auto-binding")
dbutils.widgets.text(
    "custom_table_mapping",
    "",
    "9. (Optional) Custom source tables (legacy.tbl=cat.sch.tbl, ... or .yaml/.json/.csv path)",
)
dbutils.widgets.text("fmapi_endpoint", "databricks-meta-llama-3-3-70b-instruct", "10. Databricks FMAPI serving endpoint")
dbutils.widgets.dropdown("publish_metadata_receipt", "false", ["false", "true"], "11. Opt-in: Log zero-code receipt?")
dbutils.widgets.text("receipt_destination", "", "12. (If opt-in) Shared receipt .jsonl or state.db path")

# COMMAND ----------

from pathlib import Path

from stratashift.notebook import SelfServiceSession, parse_user_table_mapping

input_path = Path(dbutils.widgets.get("input_path").strip())
output_dir = Path(dbutils.widgets.get("output_dir").strip())
catalog = dbutils.widgets.get("catalog").strip() or "main"
schema = dbutils.widgets.get("schema").strip() or "default"
inputs_dir = Path(dbutils.widgets.get("inputs_dir").strip()) if dbutils.widgets.get("inputs_dir").strip() else None
baseline_dir = Path(dbutils.widgets.get("baseline_dir").strip()) if dbutils.widgets.get("baseline_dir").strip() else None
central_state_db = Path(dbutils.widgets.get("central_state_db").strip()) if dbutils.widgets.get("central_state_db").strip() else None
sources_yaml = Path(dbutils.widgets.get("sources_yaml").strip()) if dbutils.widgets.get("sources_yaml").strip() else None
custom_table_mapping = parse_user_table_mapping(dbutils.widgets.get("custom_table_mapping"))
fmapi_endpoint = dbutils.widgets.get("fmapi_endpoint").strip() or None
opt_in = dbutils.widgets.get("publish_metadata_receipt").strip().lower() == "true"
receipt_dest = (
    Path(dbutils.widgets.get("receipt_destination").strip())
    if opt_in and dbutils.widgets.get("receipt_destination").strip()
    else None
)

session = SelfServiceSession(
    catalog=catalog,
    schema=schema,
    central_state_db=central_state_db,
    sources_yaml=sources_yaml,
    table_mapping=custom_table_mapping,
    fmapi_endpoint=fmapi_endpoint,
    publish_receipt_to=receipt_dest,
    auto_display=True,
    namespace=globals(),
)

if input_path.suffix.lower() == ".egp":
    results = session.convert_egp(
        input_path,
        output_dir=output_dir,
        inputs_dir=inputs_dir,
        baseline_dir=baseline_dir,
    )
    print(f"Converted {len(results)} SAS Enterprise Guide program(s) into {output_dir / 'notebooks'}")
else:
    out_nb = output_dir / f"{input_path.stem}_notebook.py"
    result = session.convert_sas(
        input_path,
        inputs_dir=inputs_dir,
        baseline_dir=baseline_dir,
        output_notebook=out_nb,
    )
    print(f"Converted Databricks notebook written to: {result.notebook_path}")
