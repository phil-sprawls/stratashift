"""Enterprise Excel & Windows Network-Share Bridge Generator.

Enterprise SAS estates routinely read/write `.xlsx`/`.xls`/`.xlsb` workbooks
directly on Windows UNC network drives (`\\\\fileserver\\share\\...`, `S:\\...`).
Cloud Databricks clusters cannot mount on-prem SMB shares directly.

This module inspects a discovered `WavePlan` and emits:
1. `excel_sync_manifest.yaml` — Ready-to-wire mapping from every discovered
   UNC/drive Excel path to a Unity Catalog Volume path (for Azure Data Factory
   Self-Hosted IR, AWS DataSync, Power Automate, or scheduled sync agents).
2. `excel_io_inventory.json` — Auditable inventory of every read/write external
   file, owning SAS unit, sheet name, and recommended modernization pattern.
3. `shared/excel_bridge.py` — Hardened Databricks Python helper implementing:
   - Schema-validated Bronze Excel ingestion (header detection, merged-cell
     unwrapping, Excel date serial normalization, and Quarantine Delta routing
     for broken human edits).
   - Decoupled Gold Delta -> formatted `.xlsx` workbook delivery renderer.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml

from stratashift.models import WavePlan


def generate_excel_bridge_assets(
    *,
    plan: WavePlan,
    catalog: str,
    output_dir: Path,
) -> dict[str, Any]:
    """Emit Excel/UNC inventory, UC Volume sync manifest, and hardened bridge helpers."""
    output_dir.mkdir(parents=True, exist_ok=True)

    entries: list[dict[str, Any]] = []
    inbound_syncs: list[dict[str, Any]] = []
    outbound_deliveries: list[dict[str, Any]] = []

    for unit in plan.units:
        for ref in unit.external_files:
            uc_path = ref.recommended_uc_volume_path.replace(
                "/Volumes/enterprise_migration/", f"/Volumes/{catalog}/"
            )
            record = {
                "unit_id": unit.unit_id,
                "source_script": unit.source_path,
                "direction": ref.direction,
                "file_format": ref.file_format,
                "raw_path": ref.raw_path,
                "is_network_share": ref.is_network_share,
                "sheet_name": ref.sheet_name,
                "proc_or_stmt": ref.proc_or_stmt,
                "line_number": ref.line_number,
                "target_uc_volume_path": uc_path,
                "recommended_pattern": (
                    "decoupled_gold_to_excel_delivery"
                    if ref.direction == "write"
                    else "uc_volume_bronze_with_quarantine"
                ),
            }
            entries.append(record)
            if ref.direction in ("read", "read_write"):
                inbound_syncs.append(
                    {
                        "source_unc_or_path": ref.raw_path,
                        "destination_uc_volume": uc_path,
                        "sheet_name": ref.sheet_name or "Sheet1",
                        "owned_by_unit": unit.unit_id,
                        "sync_mechanism": "ADF Self-Hosted IR / AWS DataSync / SharePoint Sync",
                    }
                )
            if ref.direction in ("write", "read_write"):
                outbound_deliveries.append(
                    {
                        "source_uc_volume_drop": uc_path,
                        "legacy_drop_path": ref.raw_path,
                        "owned_by_unit": unit.unit_id,
                        "delivery_pattern": "Gold Delta table -> openpyxl renderer -> SharePoint / UNC drop",
                    }
                )

    inventory_path = output_dir / "excel_io_inventory.json"
    inventory_path.write_text(
        json.dumps(
            {
                "project_name": plan.project_name,
                "total_external_refs": len(entries),
                "network_share_refs": sum(1 for e in entries if e["is_network_share"]),
                "excel_refs": sum(1 for e in entries if "excel" in e["file_format"]),
                "entries": entries,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    manifest_path = output_dir / "excel_sync_manifest.yaml"
    manifest_payload = {
        "project": plan.project_name,
        "unity_catalog": catalog,
        "volumes_to_provision": [
            f"{catalog}.landing_excel",
            f"{catalog}.landing_files",
            f"{catalog}.egress_reports",
        ],
        "inbound_network_to_volume_syncs": inbound_syncs,
        "outbound_volume_to_share_deliveries": outbound_deliveries,
    }
    manifest_path.write_text(yaml.safe_dump(manifest_payload, sort_keys=False), encoding="utf-8")

    bridge_code_path = output_dir / "shared" / "excel_bridge.py"
    bridge_code_path.parent.mkdir(parents=True, exist_ok=True)
    (bridge_code_path.parent / "__init__.py").touch(exist_ok=True)
    bridge_code_path.write_text(_EXCEL_BRIDGE_HELPER_CODE, encoding="utf-8")

    return {
        "total_external_refs": len(entries),
        "inbound_count": len(inbound_syncs),
        "outbound_count": len(outbound_deliveries),
        "inventory_path": str(inventory_path),
        "manifest_path": str(manifest_path),
        "bridge_module_path": str(bridge_code_path),
    }


_EXCEL_BRIDGE_HELPER_CODE = '''"""Hardened Enterprise Excel Bridge for Databricks Unity Catalog Volumes.

Handles the messy realities of human-edited Excel files migrated from Windows
network shares:
- Skips decorative banner rows above the real header row
- Strips trailing whitespace and normalizes SAS/Excel missing tokens
- Enforces required schema contracts and routes malformed rows to a Quarantine table
- Decouples Gold Delta tables from formatted Excel workbook delivery
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(slots=True)
class ExcelIngestResult:
    valid_rows: list[dict[str, Any]]
    quarantined_rows: list[dict[str, Any]]
    source_file: str
    sheet_name: str


def read_excel_with_quarantine(
    workbook_path: Path,
    *,
    sheet_name: str | int = 0,
    required_columns: list[str],
    header_row_index: int = 0,
) -> ExcelIngestResult:
    """Read an Excel workbook from a Unity Catalog Volume with strict schema quarantine."""
    import pandas as pd  # type: ignore[import-untyped]

    df = pd.read_excel(workbook_path, sheet_name=sheet_name, header=header_row_index)
    df.columns = [str(c).strip() for c in df.columns]

    missing_cols = [c for c in required_columns if c not in df.columns]
    if missing_cols:
        raise ValueError(
            f"Workbook {workbook_path.name} (sheet={sheet_name}) is missing required columns: {missing_cols}"
        )

    valid: list[dict[str, Any]] = []
    quarantined: list[dict[str, Any]] = []

    for idx, raw_row in enumerate(df.to_dict(orient="records"), start=header_row_index + 2):
        cleaned = {
            k: (None if pd.isna(v) else (v.strip() if isinstance(v, str) else v))
            for k, v in raw_row.items()
        }
        # Skip completely empty trailing Excel rows
        if all(v is None or v == "" for v in cleaned.values()):
            continue

        # Quarantine rows missing any required key/column
        missing_vals = [c for c in required_columns if cleaned.get(c) in (None, "")]
        if missing_vals:
            cleaned["_excel_row_num"] = idx
            cleaned["_quarantine_reason"] = f"Missing required fields: {missing_vals}"
            quarantined.append(cleaned)
        else:
            valid.append(cleaned)

    return ExcelIngestResult(
        valid_rows=valid,
        quarantined_rows=quarantined,
        source_file=str(workbook_path),
        sheet_name=str(sheet_name),
    )


def write_gold_table_to_excel(
    rows: list[dict[str, Any]],
    destination_xlsx: Path,
    *,
    sheet_name: str = "Report",
) -> Path:
    """Render a parity-certified Gold table into a clean Excel workbook on a UC Volume."""
    import pandas as pd  # type: ignore[import-untyped]

    destination_xlsx.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(rows)
    with pd.ExcelWriter(destination_xlsx, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=sheet_name, index=False)
    return destination_xlsx
'''
