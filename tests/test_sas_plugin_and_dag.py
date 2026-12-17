"""Tests for SAS static analyzer, semantic hazard detection, and DAG wave planner."""

from __future__ import annotations

from pathlib import Path

from stratashift.plugins import DAGWavePlanner, SASSourcePlugin

EXAMPLE_SAS_DIR = (
    Path(__file__).resolve().parent.parent
    / "examples"
    / "sas_to_databricks"
    / "sas_source"
)


def test_sas_discovery_extracts_lineage_and_hazards() -> None:
    plugin = SASSourcePlugin()
    units = plugin.discover(EXAMPLE_SAS_DIR)
    by_id = {u.unit_id: u for u in units}

    assert set(by_id.keys()) == {
        "macros__common_utils",
        "01_ingest_customers",
        "02_tx_aggregation",
        "03_risk_scoring",
        "04_executive_summary",
    }

    macros_unit = by_id["macros__common_utils"]
    assert macros_unit.unit_type == "macro_library"
    assert {m.name for m in macros_unit.macros_defined} == {
        "standardize_id",
        "calc_delinquency_bucket",
    }
    assert set(macros_unit.formats_defined) == {"$region_fmt", "risk_band"}

    ingest = by_id["01_ingest_customers"]
    assert "silver.customers_clean" in ingest.outputs_written
    ingest_hazards = {h.code for h in ingest.hazards}
    assert {"SAS_NODUPKEY_ORDER", "SAS_DATE_FUNCTIONS", "SAS_MISSING_COMPARISON"} <= ingest_hazards

    tx = by_id["02_tx_aggregation"]
    assert "silver.tx_summary" in tx.outputs_written
    assert "SAS_RETAIN_BY_GROUP" in {h.code for h in tx.hazards}

    risk = by_id["03_risk_scoring"]
    assert "silver.customer_risk_scores" in risk.outputs_written
    risk_hazards = {h.code for h in risk.hazards}
    assert {"SAS_MERGE_SEMANTICS", "SAS_ARRAY_DO_LOOP", "SAS_CUSTOM_FORMAT"} <= risk_hazards

    exec_sum = by_id["04_executive_summary"]
    assert "gold.executive_risk_summary" in exec_sum.outputs_written
    assert "SAS_PROC_TRANSPOSE" in {h.code for h in exec_sum.hazards}


def test_dag_planner_builds_parallel_topological_waves() -> None:
    units = SASSourcePlugin().discover(EXAMPLE_SAS_DIR)
    plan = DAGWavePlanner().build_plan(
        project_name="test-credit-risk",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )

    assert plan.cycles_detected == []
    # Wave 0: shared macros/formats
    # Wave 1: 01_ingest_customers & 02_tx_aggregation run IN PARALLEL!
    # Wave 2: 03_risk_scoring (depends on both Wave 1 units)
    # Wave 3: 04_executive_summary (depends on Wave 2)
    assert plan.waves == [
        ["macros__common_utils"],
        ["01_ingest_customers", "02_tx_aggregation"],
        ["03_risk_scoring"],
        ["04_executive_summary"],
    ]
    assert plan.total_hazards >= 10


def test_sas_plugin_filters_post_write_audits_and_system_views() -> None:
    plugin = SASSourcePlugin()
    code = """
    proc sort data=sdtm.dm out=work.dm_sorted; by USUBJID; run;
    proc sort data=sdtm.ex out=work.ex_sorted; by USUBJID; run;
    data work.adsl_draft;
        merge work.dm_sorted work.ex_sorted;
        by USUBJID;
    run;
    proc sort data=work.adsl_draft out=adam.adsl; by USUBJID; run;
    /* Post-write visual audit & system catalog inspection must NOT appear as upstream inputs */
    proc print data=adam.adsl(obs=10); run;
    proc sql;
        select name from dictionary.columns where libname='ADAM';
    quit;
    """
    unit = plugin.analyze_source_text(
        raw_text=code,
        rel_path="programs/adam_adsl.sas",
        absolute_path="/tmp/adam_adsl.sas",
    )
    assert unit.outputs_written == ["adam.adsl"]
    assert unit.inputs_read == ["sdtm.dm", "sdtm.ex"]

    # Genuine in-place mutation (`data lib.master; set lib.master; run;`) MUST still be kept
    inplace = plugin.analyze_source_text(
        raw_text="data lib.master; set lib.master; x = x + 1; run;",
        rel_path="programs/update_master.sas",
        absolute_path="/tmp/update_master.sas",
    )
    assert "lib.master" in inplace.outputs_written
    assert "lib.master" in inplace.inputs_read
