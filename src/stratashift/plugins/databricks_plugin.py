"""First-class Databricks Target Plugin.

Provides Databricks Unity Catalog / Delta Lake / PySpark engineering guidelines
for Gemini 4 Hydrogen workers, and emits a deployable Databricks Asset Bundle
(`databricks.yml`) plus a local pipeline runner (`run_all_local.py`).
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

from stratashift.config import MigrationConfig
from stratashift.models import ArchitectureContract, WavePlan
from stratashift.plugins.base import TargetPlugin


def _safe_task_key(unit_id: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_-]", "_", unit_id)


def _safe_module_file(unit_id: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_]", "_", unit_id)


class DatabricksTargetPlugin(TargetPlugin):
    """Generates Databricks PySpark conventions and Databricks Asset Bundles."""

    name = "databricks"

    def render_target_guidelines(self, config: MigrationConfig) -> str:
        db = config.databricks
        if db.execution_mode in ("local_python", "local_duckdb"):
            entry_req = (
                "- Every job module MUST implement BOTH:\n"
                "  1. `run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]` (REQUIRED for active "
                f"`execution_mode='{db.execution_mode}'` golden parity verification — read inputs from `inputs_dir` or "
                "upstream wave CSVs in `outputs_dir`, write CSVs to `outputs_dir`, and return `{dataset_name: path}`).\n"
                "  2. `run_databricks(spark, catalog: str = ...)` using idiomatic PySpark DataFrames and Spark SQL.\n"
            )
        else:
            entry_req = (
                "- Every job module MUST implement `run_databricks(spark, catalog: str = ...)` using idiomatic PySpark "
                f"(primary verified artifact under `execution_mode='{db.execution_mode}'`).\n"
            )
        return (
            f"Target Platform: Databricks Lakehouse (Unity Catalog + Delta Lake, compute={db.compute_mode})\n"
            f"- Default Catalog: `{db.catalog}`\n"
            f"- Medallion Schemas: bronze=`{db.bronze_schema}`, silver=`{db.silver_schema}`, gold=`{db.gold_schema}`\n"
            f"- Preferred Style: `{db.preferred_style}`\n"
            "- Prefer deterministic Catalyst primitives from `stratashift.compat.pyspark_sas` "
            "(e.g., `spark_nodupkey`, `spark_intck_months`, `spark_sas_lt`, `spark_sas_sum`, `spark_apply_format`, `spark_sas_merge`) "
            "and `shared.sas_compat` rather than re-implementing SAS edge cases ad hoc.\n"
            "- Write Delta tables with `.write.mode('overwrite').format('delta').saveAsTable('<catalog>.<schema>.<table>')`.\n"
            f"{entry_req}"
            "- Ensure deterministic sorting, explicit NULL/missing handling, and exact rounding to match legacy outputs."
        )

    def emit_orchestration_bundle(
        self,
        *,
        plan: WavePlan,
        contract: ArchitectureContract,
        config: MigrationConfig,
        output_dir: Path,
    ) -> list[Path]:
        output_dir.mkdir(parents=True, exist_ok=True)
        written: list[Path] = []
        is_serverless = config.databricks.compute_mode == "serverless"

        # 1. Emit Databricks Asset Bundle (databricks.yml)
        tasks = []
        for unit in plan.units:
            task_key = _safe_task_key(unit.unit_id)
            mod_file = _safe_module_file(unit.unit_id)
            task: dict[str, object] = {
                "task_key": task_key,
                "description": f"Migrated from {unit.source_path} (Wave {unit.wave_index})",
                "spark_python_task": {
                    "python_file": f"./jobs/{mod_file}.py",
                    "parameters": ["--catalog", "${var.catalog}"],
                },
            }
            if is_serverless:
                task["environment_key"] = "default"
            if unit.dependencies:
                task["depends_on"] = [
                    {"task_key": _safe_task_key(dep)} for dep in unit.dependencies
                ]
            tasks.append(task)

        job_def: dict[str, object] = {
            "name": f"[StrataShift] {plan.project_name} ({plan.source_platform} -> databricks)",
            "tasks": tasks,
            "tags": {
                "migrated_by": "stratashift",
                "compute_mode": config.databricks.compute_mode,
                "primary_agent": config.models.primary_model,
                "worker_swarm": config.models.worker_model,
            },
        }
        if is_serverless:
            job_def["environments"] = [
                {
                    "environment_key": "default",
                    "spec": {
                        "client": "2",
                    },
                }
            ]

        bundle = {
            "bundle": {
                "name": config.databricks.bundle_name,
            },
            "variables": {
                "catalog": {
                    "description": "Target Unity Catalog name",
                    "default": config.databricks.catalog,
                }
            },
            "resources": {
                "jobs": {
                    f"{config.databricks.bundle_name}_pipeline": job_def,
                }
            },
            "targets": {
                "dev": {
                    "mode": "development",
                    "default": True,
                },
                "prod": {
                    "mode": "production",
                },
            },
        }

        bundle_path = output_dir / "databricks.yml"
        bundle_path.write_text(yaml.safe_dump(bundle, sort_keys=False), encoding="utf-8")
        written.append(bundle_path)

        # 2. Emit standalone local wave runner (`run_all_local.py`)
        ordered_modules = [_safe_module_file(u.unit_id) for u in plan.units]
        runner_code = f'''"""Execute all migrated workflows locally in topological wave order."""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

ORDERED_JOBS = {ordered_modules!r}


def main(inputs_dir: Path, outputs_dir: Path) -> None:
    outputs_dir.mkdir(parents=True, exist_ok=True)
    for mod_name in ORDERED_JOBS:
        mod = importlib.import_module(f"jobs.{{mod_name}}")
        produced = mod.run_local(inputs_dir, outputs_dir)
        print(f"[OK] {{mod_name}} -> {{list(produced.keys())}}")


if __name__ == "__main__":
    in_dir = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "inputs"
    out_dir = Path(sys.argv[2]) if len(sys.argv) > 2 else ROOT / "local_outputs"
    main(in_dir, out_dir)
'''
        runner_path = output_dir / "run_all_local.py"
        runner_path.write_text(runner_code, encoding="utf-8")
        written.append(runner_path)

        # 3. Emit Architecture Contract manifest for auditability
        contract_path = output_dir / "architecture_contract.json"
        contract_path.write_text(contract.model_dump_json(indent=2), encoding="utf-8")
        written.append(contract_path)

        # 4. If any legacy unit references Excel or network-drive paths, emit the UC Volume Excel bridge
        if any(u.external_files for u in plan.units):
            from stratashift.plugins.excel_bridge import generate_excel_bridge_assets

            bridge = generate_excel_bridge_assets(
                plan=plan,
                catalog=config.databricks.catalog,
                output_dir=output_dir,
            )
            written.extend(
                [
                    Path(bridge["inventory_path"]),
                    Path(bridge["manifest_path"]),
                    Path(bridge["bridge_module_path"]),
                ]
            )

        return written
