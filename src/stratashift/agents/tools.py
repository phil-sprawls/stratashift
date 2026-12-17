"""Workspace-scoped toolbelt exposed to Gemini 4 Neon and Hydrogen subagents."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from stratashift.agents.gemini_runtime import ToolDefinition


class WorkspaceToolbelt:
    """Safe, sandboxed file & dataset inspection tools for Neon and Hydrogen agents."""

    def __init__(
        self,
        *,
        source_dir: Path,
        output_dir: Path,
        golden_inputs_dir: Path | None = None,
        golden_baselines_dir: Path | None = None,
    ) -> None:
        self.source_dir = source_dir.resolve()
        self.output_dir = output_dir.resolve()
        self.golden_inputs_dir = golden_inputs_dir.resolve() if golden_inputs_dir else None
        self.golden_baselines_dir = golden_baselines_dir.resolve() if golden_baselines_dir else None

    @staticmethod
    def _safe_resolve(root: Path, relative_path: str) -> Path:
        candidate = (root / relative_path).resolve()
        try:
            candidate.relative_to(root)
        except ValueError as exc:
            raise ValueError(f"Path traversal blocked: {relative_path}") from exc
        return candidate

    def read_legacy_file(self, relative_path: str) -> dict[str, Any]:
        target = self._safe_resolve(self.source_dir, relative_path)
        if not target.exists():
            return {"error": f"Legacy file not found: {relative_path}"}
        content = target.read_text(encoding="utf-8", errors="replace")
        return {
            "path": relative_path,
            "line_count": len(content.splitlines()),
            "content": content,
        }

    def list_legacy_files(self) -> dict[str, Any]:
        files = [
            str(p.relative_to(self.source_dir)).replace("\\", "/")
            for p in sorted(self.source_dir.rglob("*"))
            if p.is_file()
        ]
        return {"files": files}

    def read_migrated_file(self, relative_path: str) -> dict[str, Any]:
        target = self._safe_resolve(self.output_dir, relative_path)
        if not target.exists():
            return {"error": f"Migrated file not found: {relative_path}"}
        return {
            "path": relative_path,
            "content": target.read_text(encoding="utf-8", errors="replace"),
        }

    def inspect_dataset_sample(self, dataset_name: str, kind: str = "input", limit: int = 5) -> dict[str, Any]:
        base = self.golden_inputs_dir if kind == "input" else self.golden_baselines_dir
        if base is None or not base.exists():
            return {"error": f"No {kind} directory configured."}
        clean = dataset_name.split(".")[-1]
        for suffix in (".csv", ".tsv"):
            candidate = base / f"{clean}{suffix}"
            if candidate.exists():
                delimiter = "\t" if suffix == ".tsv" else ","
                with candidate.open("r", encoding="utf-8", newline="") as f:
                    reader = csv.DictReader(f, delimiter=delimiter)
                    rows = []
                    for idx, row in enumerate(reader):
                        if idx >= limit:
                            break
                        rows.append(dict(row))
                    return {
                        "dataset": clean,
                        "kind": kind,
                        "columns": reader.fieldnames or [],
                        "sample_rows": rows,
                    }
        return {"error": f"Dataset '{clean}' not found in {kind} directory."}

    def build_tools(self) -> list[ToolDefinition]:
        """Return Gemini Interactions API tool definitions for agent tool loops."""
        return [
            ToolDefinition(
                name="read_legacy_file",
                description="Read a legacy source file (e.g., SAS script or macro library) relative to the source root.",
                parameters={
                    "type": "object",
                    "properties": {
                        "relative_path": {
                            "type": "string",
                            "description": "Relative path inside legacy source directory, e.g. 'macros/common_utils.sas'.",
                        }
                    },
                    "required": ["relative_path"],
                },
                handler=self.read_legacy_file,
            ),
            ToolDefinition(
                name="list_legacy_files",
                description="List all files discovered inside the legacy source workspace.",
                parameters={"type": "object", "properties": {}},
                handler=self.list_legacy_files,
            ),
            ToolDefinition(
                name="read_migrated_file",
                description="Read an already-generated target artifact (e.g. shared/sas_compat.py or upstream job module).",
                parameters={
                    "type": "object",
                    "properties": {
                        "relative_path": {
                            "type": "string",
                            "description": "Relative path inside migrated output directory.",
                        }
                    },
                    "required": ["relative_path"],
                },
                handler=self.read_migrated_file,
            ),
            ToolDefinition(
                name="inspect_dataset_sample",
                description="Inspect schema columns and sample rows from golden input or baseline datasets.",
                parameters={
                    "type": "object",
                    "properties": {
                        "dataset_name": {
                            "type": "string",
                            "description": "Dataset name (with or without libname prefix).",
                        },
                        "kind": {
                            "type": "string",
                            "enum": ["input", "baseline"],
                            "description": "Inspect 'input' source data or 'baseline' legacy output.",
                        },
                        "limit": {
                            "type": "integer",
                            "description": "Maximum sample rows to return (default 5).",
                        },
                    },
                    "required": ["dataset_name"],
                },
                handler=self.inspect_dataset_sample,
            ),
        ]
