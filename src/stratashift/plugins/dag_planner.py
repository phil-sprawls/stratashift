"""Dependency Graph (DAG) builder and topological wave scheduler."""

from __future__ import annotations

from collections import defaultdict
from pathlib import PurePosixPath

from stratashift.models import DependencyEdge, HazardSeverity, MigrationUnit, UnitStatus, WavePlan


def _normalize_dataset(name: str) -> str:
    """Normalize `lib.table` or `table` to lowercase short table name for lineage matching."""
    cleaned = name.strip().strip('"').strip("'").lower()
    if "." in cleaned:
        return cleaned.split(".")[-1]
    return cleaned


class DAGWavePlanner:
    """Builds a cross-unit lineage DAG and partitions units into parallel migration waves."""

    def build_plan(
        self,
        *,
        project_name: str,
        source_platform: str,
        target_platform: str,
        units: list[MigrationUnit],
    ) -> WavePlan:
        unit_by_id = {u.unit_id: u for u in units}
        path_to_unit: dict[str, str] = {}
        basename_to_units: dict[str, list[str]] = defaultdict(list)
        dataset_producers: dict[str, list[str]] = defaultdict(list)
        macro_producers: dict[str, list[str]] = defaultdict(list)
        format_producers: dict[str, list[str]] = defaultdict(list)

        for u in units:
            rel_posix = u.source_path.replace("\\", "/").lower()
            path_to_unit[rel_posix] = u.unit_id
            basename_to_units[PurePosixPath(rel_posix).name].append(u.unit_id)

            for ds in u.outputs_written:
                # Only persisted two-level datasets (lib.table, non-work) create cross-script DAG edges;
                # single-level SAS names are session-local WORK tables.
                ds_low = ds.strip().lower()
                if "." not in ds_low or ds_low.startswith("work."):
                    continue
                norm = _normalize_dataset(ds)
                if norm and not norm.startswith("_"):
                    dataset_producers[norm].append(u.unit_id)

            for m in u.macros_defined:
                macro_producers[m.name.lower()].append(u.unit_id)

            for fmt in u.formats_defined:
                format_producers[fmt.lower().lstrip("$")].append(u.unit_id)

        edges: list[DependencyEdge] = []
        edge_keys: set[tuple[str, str, str]] = set()

        def _add_edge(src_id: str, dst_id: str, reason: str, artifact: str) -> None:
            if src_id == dst_id or src_id not in unit_by_id or dst_id not in unit_by_id:
                return
            key = (src_id, dst_id, artifact)
            if key not in edge_keys:
                edge_keys.add(key)
                edges.append(
                    DependencyEdge(
                        source_unit_id=src_id,
                        target_unit_id=dst_id,
                        reason=reason,
                        artifact_name=artifact,
                    )
                )

        # Resolve all 4 lineage edge types: %INCLUDE, macros, formats, and datasets
        for u in units:
            for inc in u.includes:
                inc_norm = inc.replace("\\", "/").lower().lstrip("./")
                if inc_norm in path_to_unit:
                    _add_edge(path_to_unit[inc_norm], u.unit_id, "include", inc)
                else:
                    bname = PurePosixPath(inc_norm).name
                    for prod in basename_to_units.get(bname, []):
                        _add_edge(prod, u.unit_id, "include", inc)

            for call in u.macros_called:
                for prod in macro_producers.get(call.name.lower(), []):
                    _add_edge(prod, u.unit_id, "macro", call.name)

            for fmt in u.formats_used:
                for prod in format_producers.get(fmt.lower().lstrip("$"), []):
                    _add_edge(prod, u.unit_id, "format", fmt)

            for ds in u.inputs_read:
                norm = _normalize_dataset(ds)
                for prod in dataset_producers.get(norm, []):
                    _add_edge(prod, u.unit_id, "dataset", ds)

        # Build adjacency + in-degree maps
        outgoing: dict[str, set[str]] = {u.unit_id: set() for u in units}
        incoming: dict[str, set[str]] = {u.unit_id: set() for u in units}
        for e in edges:
            outgoing[e.source_unit_id].add(e.target_unit_id)
            incoming[e.target_unit_id].add(e.source_unit_id)

        for u in units:
            u.dependencies = sorted(incoming[u.unit_id])

        # Kahn's layered topological sort into parallel waves
        in_degree = {uid: len(deps) for uid, deps in incoming.items()}
        remaining = set(unit_by_id.keys())
        waves: list[list[str]] = []
        cycles_detected: list[list[str]] = []

        while remaining:
            ready = sorted(uid for uid in remaining if in_degree[uid] == 0)
            if not ready:
                # Cycle detected: record cycle members and break on lowest in-degree node
                cycle_nodes = sorted(remaining)
                cycles_detected.append(cycle_nodes)
                min_deg = min(in_degree[uid] for uid in remaining)
                ready = [sorted(uid for uid in remaining if in_degree[uid] == min_deg)[0]]

            wave_idx = len(waves)
            waves.append(ready)
            for uid in ready:
                remaining.remove(uid)
                unit_by_id[uid].wave_index = wave_idx
                unit_by_id[uid].status = UnitStatus.PLANNED
                for nxt in outgoing[uid]:
                    if nxt in remaining:
                        in_degree[nxt] = max(0, in_degree[nxt] - 1)

        total_hazards = sum(len(u.hazards) for u in units)
        critical_hazards = sum(
            1
            for u in units
            for h in u.hazards
            if h.severity == HazardSeverity.CRITICAL
        )
        # Heuristic readiness score penalized by cycles and critical hazards
        penalty = min(0.55, 0.08 * len(cycles_detected) + 0.03 * critical_hazards)
        readiness = round(max(0.4, 1.0 - penalty), 3)

        ordered_units = sorted(units, key=lambda u: (u.wave_index, u.unit_id))
        return WavePlan(
            project_name=project_name,
            source_platform=source_platform,
            target_platform=target_platform,
            units=ordered_units,
            edges=edges,
            waves=waves,
            cycles_detected=cycles_detected,
            total_hazards=total_hazards,
            estimated_autonomy_readiness=readiness,
        )
