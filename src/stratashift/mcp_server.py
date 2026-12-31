"""Zero-dependency JSON-RPC 2.0 stdio MCP Server for Claude Code (Opus 5.5).

Allows Claude Code (or any MCP-compatible enterprise agent) to invoke
StrataShift's deterministic migration, discovery, Excel-bridge, Spark SQL
parity, and SHA-256 verification engines directly as native tools.

Launch via:
    stratashift mcp-serve
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from stratashift import __version__
from stratashift.agent_init import (
    AgentTarget,
    generate_agent_onboarding,
    load_probe_profile,
)
from stratashift.compat.precompiler import SASDeterministicPrecompiler
from stratashift.governance import (
    ForensicPruner,
    ShadowDualRunTracker,
    TableCutoverRegistry,
    build_orchestration_bridge,
    generate_compliance_dossier,
    generate_uat_pack,
    load_ownership_overlay,
    load_runtime_telemetry,
    prescreen_estate,
)
from stratashift.models import ComplianceFramework, EnvironmentProfile, OrchestrationMode
from stratashift.notebook import SelfServiceSession, parse_user_table_mapping
from stratashift.parity.engine import ParityEngine, load_parity_waivers
from stratashift.parity.loaders import load_dataset
from stratashift.parity.spark_parity import generate_spark_parity_sql
from stratashift.parity.statistical_parity import StatisticalParityConfig, StatisticalParityEngine
from stratashift.plugins import DAGWavePlanner, MPrintDeobfuscator, registry
from stratashift.plugins.excel_bridge import generate_excel_bridge_assets
from stratashift.plugins.sas_log_analyzer import analyze_sas_log, extract_mprint_code
from stratashift.probe import EnvironmentProber, build_adapted_config
from stratashift.state import StateStore

MCP_TOOLS: list[dict[str, Any]] = [
    {
        "name": "stratashift_discover",
        "description": (
            "Discover legacy SAS workflows (.sas, .egp, companion .log), detect semantic hazards, "
            "catalog Excel/network-drive I/O, classify Tier A/B/C migration dispositions, and build parallel DAG waves."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_dir": {"type": "string", "description": "Directory containing legacy SAS files."},
                "project_name": {"type": "string", "default": "enterprise-migration"},
                "source_platform": {"type": "string", "default": "sas"},
                "target_platform": {"type": "string", "default": "databricks"},
            },
            "required": ["source_dir"],
        },
    },
    {
        "name": "stratashift_analyze_sas_log",
        "description": (
            "Analyze a historical SAS .log file for latent semantic anomalies (implicit char->num coercion, "
            "repeat-BY MERGE warnings, string truncation) and optionally extract MPRINT expanded runtime code."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "log_path": {"type": "string", "description": "Path to SAS .log file."},
                "extract_mprint": {"type": "boolean", "default": True},
            },
            "required": ["log_path"],
        },
    },
    {
        "name": "stratashift_generate_excel_bridge",
        "description": (
            "Inventory all Excel and Windows UNC/drive-letter file references across a SAS estate and generate "
            "a Unity Catalog Volume sync manifest + hardened Bronze Excel quarantine reader & Gold delivery helper."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_dir": {"type": "string"},
                "output_dir": {"type": "string"},
                "catalog": {"type": "string", "default": "enterprise_migration"},
                "project_name": {"type": "string", "default": "enterprise-migration"},
            },
            "required": ["source_dir", "output_dir"],
        },
    },
    {
        "name": "stratashift_verify_parity",
        "description": (
            "Run 3-tier deterministic Data Parity Proof (Schema, Statistical Aggregates, Key-Aligned Row/Cell Diff + "
            "SHA-256 Certificate) between a legacy baseline file and a target file, honoring signed parity_waivers.yaml."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "legacy_file": {"type": "string"},
                "target_file": {"type": "string"},
                "key_columns": {"type": "array", "items": {"type": "string"}},
                "waivers_path": {"type": "string"},
            },
            "required": ["legacy_file", "target_file"],
        },
    },
    {
        "name": "stratashift_spark_parity_sql",
        "description": (
            "Generate zero-egress Databricks Spark SQL parity proof queries (Tier 1 Schema, Tier 2 Aggregates, "
            "Tier 3 FULL OUTER JOIN + BIT_XOR(XXHASH64) checksums) for two Unity Catalog Delta tables."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "legacy_table": {"type": "string", "description": "3-level UC table: catalog.schema.table"},
                "target_table": {"type": "string", "description": "3-level UC table: catalog.schema.table"},
                "key_columns": {"type": "array", "items": {"type": "string"}},
                "compare_columns": {"type": "array", "items": {"type": "string"}},
                "numeric_columns": {"type": "array", "items": {"type": "string"}},
                "redact_key_samples": {"type": "boolean", "default": True},
            },
            "required": ["legacy_table", "target_table", "key_columns", "compare_columns"],
        },
    },
    {
        "name": "stratashift_status",
        "description": "Query SQLite migration state DB for unit progress, escalations, and Parity Certificates.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "state_db": {"type": "string", "description": "Path to .stratashift/state.db"},
            },
            "required": ["state_db"],
        },
    },
    {
        "name": "stratashift_root_sources",
        "description": (
            "Query Wave -1 External Root Source Catalog from SQLite state DB (Oracle, Teradata, DB2, UNC/Excel, "
            "acquisition states, Bronze mappings, and Pre-Wave-0 root parity verdicts)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "state_db": {"type": "string", "description": "Path to .stratashift/state.db"},
            },
            "required": ["state_db"],
        },
    },
    {
        "name": "stratashift_shadow_status",
        "description": (
            "Evaluate Shadow Dual-Run burn-in streaks, month-end passes, circuit-breaker rollbacks, "
            "and cutover readiness verdicts across tracked legacy tables."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "state_db": {"type": "string", "description": "Path to .stratashift/state.db"},
                "required_consecutive_passes": {"type": "integer", "default": 14},
                "required_month_end_passes": {"type": "integer", "default": 1},
            },
            "required": ["state_db"],
        },
    },
    {
        "name": "stratashift_probe_environment",
        "description": (
            "Read-only enterprise environment probe: inspects local toolchain, corporate proxy/TLS CA bundle, "
            "Databricks auth/SQL Warehouses/Unity Catalog/FMAPI, and returns an auto-adapted migration config."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "offline": {"type": "boolean", "default": False},
                "profile": {"type": "string", "description": "Optional ~/.databrickscfg profile name."},
                "out_config": {"type": "string", "description": "Optional path to write adapted migration YAML."},
            },
        },
    },
    {
        "name": "stratashift_mprint_expand",
        "description": (
            "De-obfuscate dynamic SAS %MACRO / CALL EXECUTE scripts by pairing them with MPRINT/MFILE/SYMBOLGEN "
            "runtime logs, uncovering hidden table lineage and promoting Tier B units to Tier A."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_dir": {"type": "string"},
                "output_dir": {"type": "string"},
                "logs_dir": {"type": "string"},
            },
            "required": ["source_dir", "output_dir"],
        },
    },
    {
        "name": "stratashift_forensic_prune",
        "description": (
            "Kill-Before-Convert Forensic Pruner: intersect static SAS DAG lineage with scheduler/audit runtime "
            "telemetry (CSV/JSON) to flag dead code, copy-paste clones, orphan sinks & regulatory holds while "
            "protecting transitive upstream dependencies."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_dir": {"type": "string"},
                "run_log": {"type": "string"},
                "inactivity_threshold_days": {"type": "integer", "default": 365},
                "cost_per_unit_usd": {"type": "number", "default": 5000.0},
                "project_name": {"type": "string", "default": "enterprise-migration"},
            },
            "required": ["source_dir", "run_log"],
        },
    },
    {
        "name": "stratashift_precompile",
        "description": (
            "Attempt $0-token deterministic compilation of mechanical SAS scripts (PROC FORMAT, PROC SORT NODUPKEY, "
            "pure PROC SQL CTAS, simple DATA subset/filter) into runnable Databricks PySpark + DuckDB Python."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_dir": {"type": "string"},
                "catalog": {"type": "string", "default": "enterprise_migration"},
                "schema": {"type": "string", "default": "silver_curated"},
            },
            "required": ["source_dir"],
        },
    },
    {
        "name": "stratashift_notebook_convert",
        "description": (
            "Individual Self-Service Databricks Notebook Mode: convert a private .sas script or SAS Enterprise Guide "
            "(.egp) project into runnable Databricks notebook(s) with read-only Unity Catalog auto-binding, optional "
            "inline parity verification, interactive HTML scorecard, and opt-in metadata-only governance receipt."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_path": {"type": "string", "description": "Path to private .sas or .egp file."},
                "out_dir": {"type": "string", "description": "Optional output directory for generated notebook(s)."},
                "catalog": {"type": "string", "default": "main"},
                "schema": {"type": "string", "default": "default"},
                "notebook_format": {"type": "string", "default": "databricks_py"},
                "inputs_dir": {"type": "string"},
                "baseline_dir": {"type": "string"},
                "central_state_db": {"type": "string"},
                "sources_yaml": {"type": "string"},
                "table_mapping": {
                    "description": "Optional user custom source table mappings (object, inline 'legacy=uc' string, or .yaml/.json/.csv path).",
                },
                "publish_receipt_to": {"type": "string"},
                "user_id": {"type": "string"},
            },
            "required": ["source_path"],
        },
    },
    {
        "name": "stratashift_verify_statistical_parity",
        "description": (
            "Run Tier-C statistical equivalence verification (KS-test, PSI, quantile bands, ROC-AUC, RMSE, "
            "Spearman rank correlation, and regression parameter tolerances) for SAS statistical PROC outputs."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "legacy_file": {"type": "string"},
                "target_file": {"type": "string"},
                "proc_family": {"type": "string", "default": "PROC LOGISTIC"},
                "unit_id": {"type": "string", "default": "stat_unit"},
                "dataset_name": {"type": "string"},
                "numeric_columns": {"type": "array", "items": {"type": "string"}},
                "key_columns": {"type": "array", "items": {"type": "string"}},
                "score_column": {"type": "string"},
                "target_column": {"type": "string"},
                "parameter_key_column": {"type": "string"},
                "max_ks_stat": {"type": "number", "default": 0.05},
                "max_psi": {"type": "number", "default": 0.10},
                "max_auc_delta": {"type": "number", "default": 0.002},
                "state_db": {"type": "string"},
            },
            "required": ["legacy_file", "target_file"],
        },
    },
    {
        "name": "stratashift_generate_compliance_dossier",
        "description": (
            "Compile a regulator-ready SR 11-7 / SOX 404 / FDA 21 CFR Part 11 Compliance Dossier "
            "(HTML + JSON evidence bundle + SHA256SUMS.txt manifest) from a StrataShift StateStore."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "state_db": {"type": "string"},
                "output_dir": {"type": "string"},
                "framework": {"type": "string", "default": "SR_11_7"},
                "project_name": {"type": "string"},
                "waivers_file": {"type": "string"},
            },
            "required": ["state_db", "output_dir"],
        },
    },
    {
        "name": "stratashift_schedule_bridge",
        "description": (
            "Parse any supported enterprise schedule export (AutoSys JIL, Control-M XML, Windows Task XML, "
            "Crontab, or Universal CSV/YAML manifest) and emit Serverless Databricks Asset Bundles (Migrate Mode) "
            "and/or external scheduler trigger wrappers (Coexistence Mode)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "schedule_path": {"type": "string"},
                "output_dir": {"type": "string"},
                "platform": {"type": "string", "default": "auto"},
                "mode": {"type": "string", "default": "both"},
                "source_dir": {"type": "string"},
                "catalog": {"type": "string", "default": "enterprise_migration"},
                "schema": {"type": "string", "default": "bronze_raw"},
                "project_name": {"type": "string", "default": "enterprise-migration"},
            },
            "required": ["schedule_path", "output_dir"],
        },
    },
    {
        "name": "stratashift_generate_uc_grants",
        "description": (
            "Emit reviewable, idempotent Unity Catalog GRANT SQL for Azure AD / Entra ID groups mapped "
            "per cohort in ownership.yaml (never executes grants automatically)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "state_db": {"type": "string"},
                "ownership_yaml": {"type": "string"},
                "out_sql": {"type": "string"},
                "volumes": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["state_db", "ownership_yaml"],
        },
    },
    {
        "name": "stratashift_generate_uat_pack",
        "description": (
            "Generate a Process-Owner UAT Sign-Off & Self-Reproducibility Pack (HTML UAT portal with copyable "
            "Databricks SQL & CLI commands, reproduce_in_databricks.sql, reproduce_local.ps1/.sh, uat_signoff.yaml) "
            "scoped by owner, cohort, unit, or table."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "state_db": {"type": "string"},
                "output_dir": {"type": "string"},
                "ownership_yaml": {"type": "string"},
                "owner": {"type": "string"},
                "cohort": {"type": "string"},
                "unit": {"type": "string"},
                "table": {"type": "string"},
                "project_name": {"type": "string"},
                "catalog": {"type": "string", "default": "enterprise_migration"},
            },
            "required": ["state_db", "output_dir"],
        },
    },
    {
        "name": "stratashift_init_agent",
        "description": (
            "Scaffold non-destructive, probe-adaptive StrataShift operating rules, slash commands, and optional "
            ".mcp.json into a workspace for Claude Code, Cursor, GitHub Copilot, or generic AGENTS.md coding agents."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "target_dir": {"type": "string", "description": "Workspace directory to initialize."},
                "agent": {
                    "type": "string",
                    "default": "claude",
                    "description": "'claude', 'cursor', 'copilot', 'agents', or 'all'.",
                },
                "probe": {"type": "boolean", "default": False},
                "offline_probe": {"type": "boolean", "default": True},
                "from_probe": {"type": "string", "description": "Optional probe JSON file path."},
                "catalog": {"type": "string"},
                "legacy_paths": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Older workspace migration script paths to mark read-only reference.",
                },
                "include_mcp": {"type": "boolean", "default": False},
                "offline_only": {"type": "boolean", "default": True},
                "dry_run": {"type": "boolean", "default": True, "description": "Default True: preview diffs & admin snippet without writing files."},
            },
            "required": ["target_dir"],
        },
    },
    {
        "name": "stratashift_prescreen",
        "description": (
            "Static pre-screen readiness classifier: predicts SAS validation blockers (MISSING_LIBRARY, DB_WRITE, "
            "EXTERNAL_LOGIN, HARDCODED_PERIOD, REPORT_ONLY, MISSING_INCLUDE), extracts period PARAMS, and emits "
            "ODS OUTPUT capture plans before spending a single SAS run."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_dir": {"type": "string", "description": "Directory containing legacy SAS scripts."},
                "project_name": {"type": "string", "default": "enterprise-migration"},
                "known_librefs": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["source_dir"],
        },
    },
]


class StrataShiftMCPServer:
    """Handles MCP JSON-RPC 2.0 requests cleanly over stdio or direct dispatch."""

    def handle_tool_call(self, name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if name == "stratashift_discover":
            src_plugin = registry.get_source(arguments.get("source_platform", "sas"))
            units = src_plugin.discover(Path(arguments["source_dir"]))
            plan = DAGWavePlanner().build_plan(
                project_name=arguments.get("project_name", "enterprise-migration"),
                source_platform=arguments.get("source_platform", "sas"),
                target_platform=arguments.get("target_platform", "databricks"),
                units=units,
            )
            return {
                "project_name": plan.project_name,
                "unit_count": len(plan.units),
                "waves": plan.waves,
                "total_hazards": plan.total_hazards,
                "disposition_summary": {
                    disp: sum(1 for u in plan.units if u.disposition.value == disp)
                    for disp in sorted({u.disposition.value for u in plan.units})
                },
                "external_excel_or_network_refs": sum(len(u.external_files) for u in plan.units),
                "units": [u.model_dump(mode="json") for u in plan.units],
            }

        if name == "stratashift_analyze_sas_log":
            log_path = Path(arguments["log_path"])
            anomalies = analyze_sas_log(log_path)
            out: dict[str, Any] = {
                "log_path": str(log_path),
                "anomaly_count": len(anomalies),
                "anomalies": [a.model_dump(mode="json") for a in anomalies],
            }
            if arguments.get("extract_mprint", True):
                out["mprint_expanded_sas"] = extract_mprint_code(log_path)
            return out

        if name == "stratashift_generate_excel_bridge":
            units = registry.get_source("sas").discover(Path(arguments["source_dir"]))
            plan = DAGWavePlanner().build_plan(
                project_name=arguments.get("project_name", "enterprise-migration"),
                source_platform="sas",
                target_platform="databricks",
                units=units,
            )
            return generate_excel_bridge_assets(
                plan=plan,
                catalog=arguments.get("catalog", "enterprise_migration"),
                output_dir=Path(arguments["output_dir"]),
            )

        if name == "stratashift_verify_parity":
            leg = load_dataset(Path(arguments["legacy_file"]))
            tgt = load_dataset(Path(arguments["target_file"]))
            waivers_file = Path(arguments["waivers_path"]) if arguments.get("waivers_path") else None
            cert = ParityEngine().compare(
                unit_id="mcp_verify",
                dataset_name=leg.name,
                legacy=leg,
                target=tgt,
                key_columns=arguments.get("key_columns"),
                waivers=load_parity_waivers(waivers_file),
            )
            return cert.model_dump(mode="json")

        if name == "stratashift_spark_parity_sql":
            bundle = generate_spark_parity_sql(
                legacy_table=arguments["legacy_table"],
                target_table=arguments["target_table"],
                key_columns=arguments["key_columns"],
                compare_columns=arguments["compare_columns"],
                numeric_columns=arguments.get("numeric_columns"),
                redact_key_samples=bool(arguments.get("redact_key_samples", True)),
            )
            return bundle.as_dict()

        if name == "stratashift_status":
            store = StateStore(Path(arguments["state_db"]))
            metrics = store.load_metrics()
            return {
                "metrics": metrics.model_dump(mode="json") if metrics else None,
                "units": [
                    {
                        "unit_id": u.unit_id,
                        "wave": u.wave_index,
                        "status": u.status.value,
                        "disposition": u.disposition.value,
                        "attempts": u.attempts,
                    }
                    for u in store.list_units()
                ],
                "certificates": [
                    {
                        "unit_id": c.unit_id,
                        "dataset": c.dataset_name,
                        "passed": c.passed,
                        "score": c.overall_score,
                        "cert_sha256": c.certificate_sha256,
                    }
                    for c in store.list_certificates()
                ],
            }

        if name == "stratashift_root_sources":
            store = StateStore(Path(arguments["state_db"]))
            roots = store.list_root_sources()
            return {
                "count": len(roots),
                "root_sources": [r.model_dump(mode="json") for r in roots],
            }

        if name == "stratashift_shadow_status":
            store = StateStore(Path(arguments["state_db"]))
            tracker = ShadowDualRunTracker(store, TableCutoverRegistry(store))
            verdicts = tracker.evaluate_all(
                required_consecutive_passes=int(arguments.get("required_consecutive_passes", 14)),
                required_month_end_passes=int(arguments.get("required_month_end_passes", 1)),
            )
            return {
                "count": len(verdicts),
                "verdicts": [v.model_dump(mode="json") for v in verdicts],
            }

        if name == "stratashift_probe_environment":
            prober = EnvironmentProber(
                offline=bool(arguments.get("offline", False)),
                databricks_profile=arguments.get("profile"),
            )
            env_profile = prober.probe()
            adapted = build_adapted_config(env_profile)
            out_cfg = arguments.get("out_config")
            if out_cfg:
                adapted.to_yaml(Path(out_cfg))
            return {
                "profile": env_profile.model_dump(mode="json"),
                "adapted_config": adapted.model_dump(mode="json"),
            }

        if name == "stratashift_mprint_expand":
            deob = MPrintDeobfuscator()
            report = deob.expand_estate(
                source_dir=Path(arguments["source_dir"]),
                output_dir=Path(arguments["output_dir"]),
                logs_dir=Path(arguments["logs_dir"]) if arguments.get("logs_dir") else None,
            )
            return report.model_dump(mode="json")

        if name == "stratashift_forensic_prune":
            units = registry.get_source("sas").discover(Path(arguments["source_dir"]))
            plan = DAGWavePlanner().build_plan(
                project_name=arguments.get("project_name", "enterprise-migration"),
                source_platform="sas",
                target_platform="databricks",
                units=units,
            )
            tel = load_runtime_telemetry(Path(arguments["run_log"]))
            pruner = ForensicPruner(
                inactivity_threshold_days=int(arguments.get("inactivity_threshold_days", 365)),
                cost_per_unit_usd=float(arguments.get("cost_per_unit_usd", 5000.0)),
            )
            rep = pruner.evaluate(plan, tel)
            return rep.model_dump(mode="json")

        if name == "stratashift_precompile":
            units = registry.get_source("sas").discover(Path(arguments["source_dir"]))
            compiler = SASDeterministicPrecompiler(
                catalog=arguments.get("catalog", "enterprise_migration"),
                default_schema=arguments.get("schema", "silver_curated"),
            )
            results = [compiler.try_precompile(u).model_dump(mode="json") for u in units]
            compiled_cnt = sum(1 for r in results if r["compiled_deterministically"])
            return {
                "total_units": len(results),
                "compiled_deterministically": compiled_cnt,
                "estimated_tokens_saved": sum(r["estimated_tokens_saved"] for r in results),
                "results": results,
            }

        if name == "stratashift_notebook_convert":
            src_path = Path(arguments["source_path"])
            out_dir = Path(arguments["out_dir"]) if arguments.get("out_dir") else None
            nb_fmt = str(arguments.get("notebook_format", "databricks_py"))
            session = SelfServiceSession(
                catalog=str(arguments.get("catalog", "main")),
                schema=str(arguments.get("schema", "default")),
                central_state_db=Path(arguments["central_state_db"]) if arguments.get("central_state_db") else None,
                sources_yaml=Path(arguments["sources_yaml"]) if arguments.get("sources_yaml") else None,
                table_mapping=parse_user_table_mapping(arguments.get("table_mapping")),
                publish_receipt_to=Path(arguments["publish_receipt_to"]) if arguments.get("publish_receipt_to") else None,
                user_id=arguments.get("user_id"),
                notebook_format=nb_fmt,
                auto_display=False,
            )
            inputs_dir = Path(arguments["inputs_dir"]) if arguments.get("inputs_dir") else None
            baseline_dir = Path(arguments["baseline_dir"]) if arguments.get("baseline_dir") else None
            if src_path.suffix.lower() == ".egp":
                conv_list = session.convert_egp(
                    src_path,
                    output_dir=out_dir,
                    inputs_dir=inputs_dir,
                    baseline_dir=baseline_dir,
                )
            else:
                ext = ".ipynb" if nb_fmt == "ipynb" else ".py"
                nb_out = (out_dir / f"{src_path.stem}_notebook{ext}") if out_dir else None
                conv_list = [
                    session.convert_sas(
                        src_path,
                        inputs_dir=inputs_dir,
                        baseline_dir=baseline_dir,
                        output_notebook=nb_out,
                    )
                ]
            return {
                "converted_count": len(conv_list),
                "results": [
                    {
                        "source_name": r.source_name,
                        "source_kind": r.source_kind,
                        "compiled_deterministically": r.compiled_deterministically,
                        "llm_provider_used": r.llm_provider_used,
                        "notebook_path": r.notebook_path,
                        "resolved_uc_tables": r.resolved_uc_tables,
                        "unresolved_tables": r.unresolved_tables,
                        "parity_passed": r.parity_passed,
                        "receipt": r.receipt.model_dump(mode="json") if r.receipt else None,
                    }
                    for r in conv_list
                ],
            }

        if name == "stratashift_verify_statistical_parity":
            cfg = StatisticalParityConfig(
                max_ks_stat=float(arguments.get("max_ks_stat", 0.05)),
                max_psi=float(arguments.get("max_psi", 0.10)),
                max_auc_delta=float(arguments.get("max_auc_delta", 0.002)),
            )
            stat_eng = StatisticalParityEngine(cfg)
            leg_p = Path(arguments["legacy_file"])
            tgt_p = Path(arguments["target_file"])
            scert = stat_eng.compare_files(
                unit_id=str(arguments.get("unit_id", "stat_unit")),
                dataset_name=str(arguments.get("dataset_name") or leg_p.stem),
                legacy_path=leg_p,
                target_path=tgt_p,
                proc_family=str(arguments.get("proc_family", "PROC LOGISTIC")),
                numeric_columns=arguments.get("numeric_columns"),
                key_columns=arguments.get("key_columns"),
                score_column=arguments.get("score_column"),
                target_column=arguments.get("target_column"),
                parameter_key_column=arguments.get("parameter_key_column"),
            )
            if arguments.get("state_db"):
                StateStore(Path(arguments["state_db"])).save_stat_certificate(scert)
            return scert.model_dump(mode="json")

        if name == "stratashift_generate_compliance_dossier":
            store = StateStore(Path(arguments["state_db"]))
            fw = ComplianceFramework(str(arguments.get("framework", "SR_11_7")).upper())
            extra_w = load_parity_waivers(Path(arguments["waivers_file"])) if arguments.get("waivers_file") else []
            dossier = generate_compliance_dossier(
                store,
                output_dir=Path(arguments["output_dir"]),
                framework=fw,
                project_name=arguments.get("project_name"),
                extra_waivers=extra_w,
            )
            return dossier.model_dump(mode="json")

        if name == "stratashift_schedule_bridge":
            src_dir = Path(arguments["source_dir"]) if arguments.get("source_dir") else None
            sched_units = registry.get_source("sas").discover(src_dir) if src_dir and src_dir.exists() else None
            _, bridge_report = build_orchestration_bridge(
                Path(arguments["schedule_path"]),
                output_dir=Path(arguments["output_dir"]),
                platform=str(arguments.get("platform", "auto")),
                mode=OrchestrationMode(str(arguments.get("mode", "both")).lower()),
                project_name=str(arguments.get("project_name", "enterprise-migration")),
                catalog=str(arguments.get("catalog", "enterprise_migration")),
                schema=str(arguments.get("schema", "bronze_raw")),
                units=sched_units,
            )
            return bridge_report.model_dump(mode="json")

        if name == "stratashift_generate_uc_grants":
            store = StateStore(Path(arguments["state_db"]))
            reg = TableCutoverRegistry(store)
            overlay = load_ownership_overlay(Path(arguments["ownership_yaml"]))
            stmts = reg.generate_uc_grants_sql(overlay, volumes=arguments.get("volumes"))
            out_path = ""
            if arguments.get("out_sql"):
                dest = Path(arguments["out_sql"])
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_text("\n".join(stmts) + "\n", encoding="utf-8")
                out_path = str(dest)
            return {
                "grant_statement_count": sum(1 for s in stmts if s.startswith("GRANT ")),
                "out_sql": out_path,
                "statements": stmts,
            }

        if name == "stratashift_generate_uat_pack":
            store = StateStore(Path(arguments["state_db"]))
            uat_overlay = load_ownership_overlay(Path(arguments["ownership_yaml"])) if arguments.get("ownership_yaml") else None
            uat_rep = generate_uat_pack(
                store,
                output_dir=Path(arguments["output_dir"]),
                ownership=uat_overlay,
                owner_filter=arguments.get("owner"),
                cohort_filter=arguments.get("cohort"),
                unit_filter=arguments.get("unit"),
                table_filter=arguments.get("table"),
                project_name=arguments.get("project_name"),
                default_catalog=str(arguments.get("catalog", "enterprise_migration")),
            )
            return uat_rep.model_dump(mode="json")

        if name == "stratashift_init_agent":
            target_dir = Path(arguments["target_dir"])
            agent_target = AgentTarget(str(arguments.get("agent", "claude")).strip().lower())
            init_env_profile: EnvironmentProfile | None = None
            if arguments.get("from_probe"):
                init_env_profile = load_probe_profile(Path(arguments["from_probe"]))
            elif bool(arguments.get("probe", False)):
                init_env_profile = EnvironmentProber(
                    offline=bool(arguments.get("offline_probe", True)),
                    scan_dir=target_dir,
                ).probe()
            init_res = generate_agent_onboarding(
                target_dir=target_dir,
                agent=agent_target,
                profile=init_env_profile,
                offline_only=bool(arguments.get("offline_only", True)),
                catalog=arguments.get("catalog"),
                legacy_paths=list(arguments.get("legacy_paths") or []),
                include_mcp=bool(arguments.get("include_mcp", False)),
                dry_run=bool(arguments.get("dry_run", True)),
            )
            return init_res.model_dump(mode="json")

        if name == "stratashift_prescreen":
            src_dir = Path(arguments["source_dir"])
            ps_units = registry.get_source("sas").discover(src_dir)
            known_libs = {str(x).lower() for x in (arguments.get("known_librefs") or [])} or None
            ps_report = prescreen_estate(
                ps_units,
                project_name=str(arguments.get("project_name", "enterprise-migration")),
                workspace_root=src_dir,
                known_librefs=known_libs,
            )
            return ps_report.model_dump(mode="json")

        raise ValueError(f"Unknown MCP tool: {name}")

    def handle_request(self, req: dict[str, Any]) -> dict[str, Any] | None:
        method = req.get("method", "")
        req_id = req.get("id")
        params = req.get("params") or {}

        # Notifications have no id and require no response
        if method.startswith("notifications/"):
            return None

        if method == "initialize":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "stratashift", "version": __version__},
                },
            }

        if method == "tools/list":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"tools": MCP_TOOLS},
            }

        if method == "tools/call":
            tool_name = str(params.get("name", ""))
            tool_args = dict(params.get("arguments") or {})
            try:
                result = self.handle_tool_call(tool_name, tool_args)
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(result, indent=2)}],
                        "isError": False,
                    },
                }
            except Exception as exc:  # noqa: BLE001
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": f"{type(exc).__name__}: {exc}"}],
                        "isError": True,
                    },
                }

        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    def serve_stdio(self) -> None:
        """Run newline-delimited JSON-RPC 2.0 MCP loop on stdin/stdout."""
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except json.JSONDecodeError as exc:
                err = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
                sys.stdout.write(json.dumps(err) + "\n")
                sys.stdout.flush()
                continue

            resp = self.handle_request(req)
            if resp is not None:
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()
