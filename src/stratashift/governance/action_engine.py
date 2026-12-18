"""Lineage-Driven Action Engine & Standalone HTML Blocker Board.

Maps static SAS estate lineage (`WavePlan`), ownership overlays (`ownership.yaml`),
parity state (`StateStore`), and mixed-estate table cutover state (`TableCutoverRegistry`)
into deterministic, deduplicated cross-functional action items—exportable directly to
Jira, Azure DevOps, GitHub Issues, CSV, Markdown, or a zero-server filterable HTML board.
"""

from __future__ import annotations

import csv
import fnmatch
import hashlib
import html
import json
from collections import Counter, defaultdict, deque
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

from stratashift.governance.table_registry import TableCutoverRegistry
from stratashift.models import (
    ActionItem,
    ActionPriority,
    MigrationDisposition,
    MigrationUnit,
    RootAcquisitionState,
    RootSourceEntry,
    TableRegistryEntry,
    UnitStatus,
    WavePlan,
)
from stratashift.state import StateStore


class BlackoutWindow(BaseModel):
    """Business freeze window (e.g., bid-season or year-end close) when cutovers are blocked."""

    name: str
    start: str
    end: str


class CohortOwnership(BaseModel):
    """Maps a slice of the legacy estate to business, tech, infra, and governance owners."""

    name: str
    path_globs: list[str] = Field(default_factory=list)
    libnames: list[str] = Field(default_factory=list)
    business_owner: str = ""
    tech_owner: str = ""
    infra_owner: str = ""
    governance_owner: str = ""
    reader_ad_groups: list[str] = Field(
        default_factory=list,
        description="Entra ID / Azure AD groups granted SELECT on this cohort's UC routing views & target tables.",
    )
    writer_ad_groups: list[str] = Field(
        default_factory=list,
        description="Entra ID / Azure AD groups or Service Principals granted MODIFY/SELECT on target tables.",
    )
    volume_ad_groups: list[str] = Field(
        default_factory=list,
        description="Entra ID / Azure AD groups granted READ/WRITE VOLUME on promoted UC Volumes replacing network shares.",
    )
    target_cutoff_date: str = ""
    blackout_windows: list[BlackoutWindow] = Field(default_factory=list)


class OwnershipOverlay(BaseModel):
    """Top-level `ownership.yaml` schema mapping estate cohorts and default owners."""

    default_cohort: str = "core"
    default_business_owner: str = "unassigned-business"
    default_tech_owner: str = "unassigned-engineering"
    default_infra_owner: str = "platform-infra"
    default_governance_owner: str = "data-governance"
    default_reader_ad_groups: list[str] = Field(default_factory=list)
    default_writer_ad_groups: list[str] = Field(default_factory=list)
    cohorts: list[CohortOwnership] = Field(default_factory=list)


def load_ownership_overlay(path: Path | None) -> OwnershipOverlay:
    """Load an `ownership.yaml` overlay file, or return sensible defaults."""
    if path is None or not path.exists():
        return OwnershipOverlay()
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return OwnershipOverlay.model_validate(raw)


def _deterministic_action_id(rule_id: str, unit_id: str, discriminator: str = "") -> str:
    payload = f"{rule_id}|{unit_id}|{discriminator}".encode()
    return f"ACT-{hashlib.sha256(payload).hexdigest()[:10].upper()}"


def compute_downstream_impact(plan: WavePlan) -> dict[str, list[str]]:
    """Compute transitive downstream dependent unit IDs for every unit in a WavePlan."""
    adj: dict[str, list[str]] = defaultdict(list)
    for edge in plan.edges:
        adj[edge.source_unit_id].append(edge.target_unit_id)

    impact: dict[str, list[str]] = {}
    for unit in plan.units:
        visited: set[str] = set()
        q: deque[str] = deque(adj.get(unit.unit_id, []))
        while q:
            nxt = q.popleft()
            if nxt in visited or nxt == unit.unit_id:
                continue
            visited.add(nxt)
            for child in adj.get(nxt, []):
                if child not in visited:
                    q.append(child)
        impact[unit.unit_id] = sorted(visited)
    return impact


class LineageActionEngine:
    """Evaluates deterministic node-criteria rules over a WavePlan to emit cross-functional actions."""

    def __init__(
        self,
        *,
        ownership: OwnershipOverlay | None = None,
        state: StateStore | None = None,
        table_registry: TableCutoverRegistry | None = None,
        root_sources: list[RootSourceEntry] | None = None,
        critical_fanout_threshold: int = 1,
    ) -> None:
        self.ownership = ownership or OwnershipOverlay()
        self.state = state
        self.table_registry = table_registry
        self.root_sources = root_sources
        self.critical_fanout_threshold = critical_fanout_threshold

    def resolve_cohort(self, unit: MigrationUnit) -> CohortOwnership:
        """Match a unit to its owning enterprise cohort via path globs or SAS libnames/table prefixes."""
        norm_path = unit.source_path.replace("\\", "/").lower()
        unit_libs = {k.lower() for k in unit.libnames}
        for ds in (*unit.inputs_read, *unit.outputs_written):
            if "." in ds:
                unit_libs.add(ds.split(".", 1)[0].lower())

        for cohort in self.ownership.cohorts:
            if any(fnmatch.fnmatch(norm_path, g.lower()) for g in cohort.path_globs):
                return cohort
            if any(lib.lower() in unit_libs for lib in cohort.libnames):
                return cohort

        return CohortOwnership(
            name=self.ownership.default_cohort,
            business_owner=self.ownership.default_business_owner,
            tech_owner=self.ownership.default_tech_owner,
            infra_owner=self.ownership.default_infra_owner,
            governance_owner=self.ownership.default_governance_owner,
        )

    def generate_actions(self, plan: WavePlan) -> list[ActionItem]:
        """Deterministically evaluate every node in `plan` and return sorted, deduplicated ActionItems."""
        downstream_map = compute_downstream_impact(plan)
        actions: list[ActionItem] = []

        for unit in plan.units:
            cohort = self.resolve_cohort(unit)
            downstream = downstream_map.get(unit.unit_id, [])
            blast = len(downstream)
            haz_codes = {h.code for h in unit.hazards}

            # Rule 1: Network-drive / Excel I/O decoupling -> Infra owner
            if unit.external_files:
                net_refs = [f for f in unit.external_files if f.is_network_share]
                paths = [f.raw_path for f in unit.external_files]
                prio = ActionPriority.CRITICAL if (net_refs and blast > 0) else ActionPriority.HIGH
                actions.append(
                    ActionItem(
                        action_id=_deterministic_action_id("UNC_EXCEL_BRIDGE", unit.unit_id),
                        rule_id="UNC_EXCEL_BRIDGE",
                        priority=prio,
                        owner_role="Infra",
                        assignee=cohort.infra_owner or self.ownership.default_infra_owner,
                        cohort=cohort.name,
                        unit_id=unit.unit_id,
                        wave_index=unit.wave_index,
                        title=f"[{cohort.name}] Provision UC Volume bridge for {len(unit.external_files)} external file(s) in {unit.unit_id}",
                        description=(
                            f"Unit `{unit.source_path}` references {len(unit.external_files)} external Excel/file path(s) "
                            f"({len(net_refs)} network share/drive-letter). Configure Self-Hosted IR / SharePoint sync into "
                            f"Unity Catalog Volumes and attach quarantine table validation before cutover."
                        ),
                        blocking_downstream_count=blast,
                        downstream_units=downstream,
                        related_paths=paths,
                        labels=["stratashift", "infra", "excel-bridge", f"cohort:{cohort.name}"],
                    )
                )
                if net_refs:
                    vol_groups = cohort.volume_ad_groups or cohort.reader_ad_groups or self.ownership.default_reader_ad_groups
                    grp_note = f" (Entra ID group(s): {', '.join(vol_groups)})" if vol_groups else ""
                    actions.append(
                        ActionItem(
                            action_id=_deterministic_action_id("OWNER_ONLY_SOURCE_HANDOFF", unit.unit_id),
                            rule_id="OWNER_ONLY_SOURCE_HANDOFF",
                            priority=prio,
                            owner_role="SAS Process Owner",
                            assignee=cohort.business_owner or self.ownership.default_business_owner,
                            cohort=cohort.name,
                            unit_id=unit.unit_id,
                            wave_index=unit.wave_index,
                            title=f"[{cohort.name}] Owner-only network drive handoff for {unit.unit_id} ({len(net_refs)} share/drive ref(s))",
                            description=(
                                f"Central migration SPs typically cannot read owner-only network drives ({', '.join(f.raw_path for f in net_refs[:3])}). "
                                f"Process owner chooses: (A) Promote source into a team Unity Catalog Volume{grp_note}, OR "
                                "(B) Run Individual Databricks Notebook Mode (`notebooks/stratashift_self_service_converter.py`) under your own Entra ID login "
                                "and bind personal sandbox tables via widget `custom_table_mapping`."
                            ),
                            blocking_downstream_count=blast,
                            downstream_units=downstream,
                            related_paths=[f.raw_path for f in net_refs],
                            labels=["stratashift", "owner-handoff", "network-drive", f"cohort:{cohort.name}"],
                        )
                    )

            # Rule 2: Tier-C statistical/shellout replacement -> Data Science / Platform
            if unit.disposition == MigrationDisposition.TIER_C_REPLACE:
                actions.append(
                    ActionItem(
                        action_id=_deterministic_action_id("TIER_C_REPLACEMENT", unit.unit_id),
                        rule_id="TIER_C_REPLACEMENT",
                        priority=ActionPriority.HIGH,
                        owner_role="Data Science / Platform",
                        assignee=cohort.tech_owner or self.ownership.default_tech_owner,
                        cohort=cohort.name,
                        unit_id=unit.unit_id,
                        wave_index=unit.wave_index,
                        title=f"[{cohort.name}] Approve ML Runtime / Workflow replacement for Tier-C unit {unit.unit_id}",
                        description=(
                            f"Unit `{unit.source_path}` is classified `tier_c_replace` "
                            f"({'; '.join(unit.disposition_reasons) or 'statistical PROC / OS shellout'}). "
                            "Define Databricks ML Runtime (`statsmodels`/`scikit-learn`) or Workflows replacement and "
                            "statistical parity tolerances."
                        ),
                        blocking_downstream_count=blast,
                        downstream_units=downstream,
                        related_paths=[unit.source_path],
                        labels=["stratashift", "tier-c", "data-science", f"cohort:{cohort.name}"],
                    )
                )

            # Rule 3: Critical-path Tier-B monolith decomposition -> Architecture
            if unit.disposition == MigrationDisposition.TIER_B_REENGINEER and (
                blast >= self.critical_fanout_threshold or unit.complexity_score >= 10.0
            ):
                prio = ActionPriority.CRITICAL if blast > 0 else ActionPriority.HIGH
                actions.append(
                    ActionItem(
                        action_id=_deterministic_action_id("CRITICAL_PATH_MONOLITH", unit.unit_id),
                        rule_id="CRITICAL_PATH_MONOLITH",
                        priority=prio,
                        owner_role="Architecture",
                        assignee=cohort.tech_owner or self.ownership.default_tech_owner,
                        cohort=cohort.name,
                        unit_id=unit.unit_id,
                        wave_index=unit.wave_index,
                        title=f"[{cohort.name}] Decompose Tier-B unit {unit.unit_id} (blocks {blast} downstream unit(s))",
                        description=(
                            f"Unit `{unit.source_path}` (complexity={unit.complexity_score:.1f}) requires architectural "
                            f"decomposition into Bronze/Silver/Gold stages before autonomous wave conversion. "
                            f"Reasons: {'; '.join(unit.disposition_reasons) or 'complex hazards'}."
                        ),
                        blocking_downstream_count=blast,
                        downstream_units=downstream,
                        related_paths=[unit.source_path],
                        labels=["stratashift", "tier-b", "critical-path", f"cohort:{cohort.name}"],
                    )
                )

            # Rule 4: Dynamic macro expansion (`CALL EXECUTE`) -> SAS Admin / Engineering
            if any(c in haz_codes for c in ("SAS_CALL_EXECUTE_DYNAMIC", "SAS_CALL_EXECUTE")):
                actions.append(
                    ActionItem(
                        action_id=_deterministic_action_id("DYNAMIC_MACRO_MPRINT", unit.unit_id),
                        rule_id="DYNAMIC_MACRO_MPRINT",
                        priority=ActionPriority.HIGH,
                        owner_role="SAS Admin / Engineering",
                        assignee=cohort.tech_owner or self.ownership.default_tech_owner,
                        cohort=cohort.name,
                        unit_id=unit.unit_id,
                        wave_index=unit.wave_index,
                        title=f"[{cohort.name}] Capture OPTIONS MPRINT MFILE expanded SAS log for {unit.unit_id}",
                        description=(
                            f"Unit `{unit.source_path}` uses dynamic `CALL EXECUTE` code generation. "
                            "Run once in SAS UAT with `OPTIONS MPRINT MFILE MLOGIC;` and attach the expanded "
                            "`.sas`/`.log` artifact so static lineage and conversion capture runtime statements."
                        ),
                        blocking_downstream_count=blast,
                        downstream_units=downstream,
                        related_paths=[unit.source_path],
                        labels=["stratashift", "mprint", "sas-admin", f"cohort:{cohort.name}"],
                    )
                )

            # Rule 5: Parity failure / waiver governance review -> Governance / Business Owner
            if self.state is not None:
                stored = self.state.get_unit(unit.unit_id)
                if stored is not None and stored.status == UnitStatus.FAILED:
                    actions.append(
                        ActionItem(
                            action_id=_deterministic_action_id("PARITY_WAIVER_REVIEW", unit.unit_id),
                            rule_id="PARITY_WAIVER_REVIEW",
                            priority=ActionPriority.CRITICAL,
                            owner_role="Governance / Business",
                            assignee=cohort.governance_owner or cohort.business_owner or self.ownership.default_governance_owner,
                            cohort=cohort.name,
                            unit_id=unit.unit_id,
                            wave_index=unit.wave_index,
                            title=f"[{cohort.name}] Resolve parity failure or sign waiver for {unit.unit_id}",
                            description=(
                                f"Migrated unit `{unit.unit_id}` failed parity verification "
                                f"({stored.last_error or 'see ParityCertificate'}). Fix target logic or record an "
                                "approved fix-forward entry in `configs/parity_waivers.yaml`."
                            ),
                            blocking_downstream_count=blast,
                            downstream_units=downstream,
                            related_paths=[unit.source_path],
                            labels=["stratashift", "parity-blocker", "governance", f"cohort:{cohort.name}"],
                        )
                    )

            # Rule 6: Unproven / stale upstream table dependency -> Migration Engineering
            if self.table_registry is not None:
                gate = self.table_registry.check_upstream_parity_gate(unit, strict=False)
                if gate.warnings:
                    actions.append(
                        ActionItem(
                            action_id=_deterministic_action_id("UPSTREAM_UNPROVEN_ROUTE", unit.unit_id),
                            rule_id="UPSTREAM_UNPROVEN_ROUTE",
                            priority=ActionPriority.MEDIUM,
                            owner_role="Migration Engineering",
                            assignee=cohort.tech_owner or self.ownership.default_tech_owner,
                            cohort=cohort.name,
                            unit_id=unit.unit_id,
                            wave_index=unit.wave_index,
                            title=f"[{cohort.name}] Verify upstream parity / SAS-hydrated routing for {unit.unit_id}",
                            description=" ".join(gate.warnings),
                            blocking_downstream_count=blast,
                            downstream_units=downstream,
                            related_paths=[unit.source_path],
                            labels=["stratashift", "upstream-gate", f"cohort:{cohort.name}"],
                        )
                    )

            # Rule 7: Cohort blackout / freeze scheduling guard -> Program Management
            if cohort.blackout_windows:
                win_desc = ", ".join(f"{w.name} ({w.start} to {w.end})" for w in cohort.blackout_windows)
                actions.append(
                    ActionItem(
                        action_id=_deterministic_action_id("BLACKOUT_FREEZE_GUARD", unit.unit_id),
                        rule_id="BLACKOUT_FREEZE_GUARD",
                        priority=ActionPriority.LOW,
                        owner_role="Program Mgmt",
                        assignee=cohort.business_owner or self.ownership.default_business_owner,
                        cohort=cohort.name,
                        unit_id=unit.unit_id,
                        wave_index=unit.wave_index,
                        title=f"[{cohort.name}] Align {unit.unit_id} cutover outside blackout window(s)",
                        description=(
                            f"Cohort `{cohort.name}` enforces blackout window(s): {win_desc}. "
                            f"Target cutoff: {cohort.target_cutoff_date or 'TBD'}. Schedule shadow dual-run and "
                            "Unity Catalog view flip outside freeze dates."
                        ),
                        blocking_downstream_count=blast,
                        downstream_units=downstream,
                        related_paths=[unit.source_path],
                        labels=["stratashift", "program-mgmt", "blackout-guard", f"cohort:{cohort.name}"],
                    )
                )

        # Rule 6 & 7: Wave -1 External Root Source Acquisition & Pre-Wave-0 Parity Drift
        effective_roots = (
            self.root_sources
            if self.root_sources is not None
            else (self.state.list_root_sources() if self.state is not None else [])
        )
        for root in effective_roots:
            impacted_set: set[str] = set(root.consumer_unit_ids)
            for cid in root.consumer_unit_ids:
                impacted_set.update(downstream_map.get(cid, []))
            impacted = sorted(impacted_set)
            blast = len(impacted)
            anchor_unit = root.consumer_unit_ids[0] if root.consumer_unit_ids else root.source_id

            if root.acquisition_state == RootAcquisitionState.OWNER_ONLY_HANDOFF:
                prio = ActionPriority.CRITICAL if blast >= 2 else ActionPriority.HIGH
                actions.append(
                    ActionItem(
                        action_id=_deterministic_action_id("OWNER_ONLY_SOURCE_HANDOFF", root.source_id),
                        rule_id="OWNER_ONLY_SOURCE_HANDOFF",
                        priority=prio,
                        owner_role="SAS Process Owner",
                        assignee=root.owner or self.ownership.default_business_owner,
                        cohort=root.cohort or self.ownership.default_cohort,
                        unit_id=anchor_unit,
                        wave_index=-1,
                        title=f"[Wave -1] Owner-only source handoff for `{root.source_id}` (feeds {blast} unit(s))",
                        description=(
                            f"External/sandbox source `{root.legacy_ref}` ({root.engine.value}) is accessible only by the SAS process owner. "
                            "Option A: Upload or sync into a governed Unity Catalog Volume/table with Entra ID group grants. "
                            "Option B: Convert privately using Individual Databricks Notebook Mode under your own Entra ID login "
                            "with `custom_table_mapping`."
                        ),
                        blocking_downstream_count=blast,
                        downstream_units=impacted,
                        related_paths=[root.legacy_ref or root.source_id],
                        labels=["stratashift", "wave-minus-1", "owner-handoff", f"engine:{root.engine.value}"],
                    )
                )
            elif root.acquisition_state in (
                RootAcquisitionState.NEEDS_ACQUISITION,
                RootAcquisitionState.UNMAPPED,
            ):
                prio = ActionPriority.CRITICAL if blast >= 2 else ActionPriority.HIGH
                actions.append(
                    ActionItem(
                        action_id=_deterministic_action_id("ROOT_SOURCE_ACQUISITION", root.source_id),
                        rule_id="ROOT_SOURCE_ACQUISITION",
                        priority=prio,
                        owner_role="Infra",
                        assignee=root.owner or self.ownership.default_infra_owner,
                        cohort=root.cohort or self.ownership.default_cohort,
                        unit_id=anchor_unit,
                        wave_index=-1,
                        title=(
                            f"[Wave -1] Acquire/map external {root.engine.value.upper()} root source "
                            f"`{root.legacy_ref}` ({root.acquisition_state.value})"
                        ),
                        description=(
                            f"External root source `{root.source_id}` ({root.engine.value}) feeds "
                            f"{len(root.consumer_unit_ids)} Wave 0 unit(s) and impacts {blast} total "
                            f"downstream unit(s). Map to an existing Databricks Bronze table in "
                            f"`sources.yaml` or provision ingestion ({root.connector_type or 'Lakeflow Connect / ADF / UC Volume'})."
                        ),
                        blocking_downstream_count=blast,
                        downstream_units=impacted,
                        related_paths=[root.legacy_ref],
                        labels=[
                            "stratashift",
                            "wave-minus-1",
                            "root-source",
                            f"engine:{root.engine.value}",
                            f"cohort:{root.cohort or self.ownership.default_cohort}",
                        ],
                    )
                )
            elif (
                root.acquisition_state == RootAcquisitionState.ALREADY_IN_DATABRICKS
                and root.root_parity_passed is False
            ):
                actions.append(
                    ActionItem(
                        action_id=_deterministic_action_id("ROOT_SOURCE_PARITY_DRIFT", root.source_id),
                        rule_id="ROOT_SOURCE_PARITY_DRIFT",
                        priority=ActionPriority.CRITICAL,
                        owner_role="Data Engineering",
                        assignee=root.owner or self.ownership.default_tech_owner,
                        cohort=root.cohort or self.ownership.default_cohort,
                        unit_id=anchor_unit,
                        wave_index=-1,
                        title=(
                            f"[Wave -1] Resolve Pre-Wave-0 root source parity drift on `{root.legacy_ref}`"
                        ),
                        description=(
                            f"Pre-Wave-0 parity check ({root.root_parity_certificate_id}) FAILED between "
                            f"SAS source `{root.sas_hydrated_table}` and Databricks Bronze "
                            f"`{root.databricks_bronze_table}`. Fix ingestion timezone/CDC/type drift "
                            f"before converting {blast} downstream unit(s)."
                        ),
                        blocking_downstream_count=blast,
                        downstream_units=impacted,
                        related_paths=[root.databricks_bronze_table or root.legacy_ref],
                        labels=[
                            "stratashift",
                            "wave-minus-1",
                            "root-parity-drift",
                            f"cohort:{root.cohort or self.ownership.default_cohort}",
                        ],
                    )
                )

        prio_rank = {
            ActionPriority.CRITICAL: 0,
            ActionPriority.HIGH: 1,
            ActionPriority.MEDIUM: 2,
            ActionPriority.LOW: 3,
        }
        actions.sort(
            key=lambda a: (
                prio_rank[a.priority],
                -a.blocking_downstream_count,
                a.wave_index,
                a.unit_id,
                a.rule_id,
            )
        )
        return actions


# ---------------------------------------------------------------------------
# Idempotent Exporters (CSV, Jira, Azure DevOps, GitHub Issues, Markdown)
# ---------------------------------------------------------------------------


def export_actions_csv(actions: list[ActionItem], destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "action_id",
        "priority",
        "rule_id",
        "cohort",
        "owner_role",
        "assignee",
        "wave_index",
        "unit_id",
        "blocking_downstream_count",
        "title",
        "description",
        "labels",
    ]
    with destination.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for a in actions:
            w.writerow(
                {
                    "action_id": a.action_id,
                    "priority": a.priority.value,
                    "rule_id": a.rule_id,
                    "cohort": a.cohort,
                    "owner_role": a.owner_role,
                    "assignee": a.assignee,
                    "wave_index": a.wave_index,
                    "unit_id": a.unit_id,
                    "blocking_downstream_count": a.blocking_downstream_count,
                    "title": a.title,
                    "description": a.description,
                    "labels": ";".join(a.labels),
                }
            )
    return destination


def export_actions_jira_csv(actions: list[ActionItem], destination: Path) -> Path:
    """Export Jira Bulk CSV format keyed by External ID (`action_id`) for idempotent re-imports."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    jira_prio = {
        ActionPriority.CRITICAL: "Highest",
        ActionPriority.HIGH: "High",
        ActionPriority.MEDIUM: "Medium",
        ActionPriority.LOW: "Low",
    }
    fields = ["External ID", "Issue Type", "Summary", "Priority", "Assignee", "Component", "Labels", "Description"]
    with destination.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for a in actions:
            w.writerow(
                {
                    "External ID": a.action_id,
                    "Issue Type": "Task",
                    "Summary": a.title,
                    "Priority": jira_prio[a.priority],
                    "Assignee": a.assignee,
                    "Component": a.owner_role,
                    "Labels": " ".join(a.labels),
                    "Description": (
                        f"{a.description}\n\n"
                        f"*Wave:* {a.wave_index} | *Unit:* `{a.unit_id}` | "
                        f"*Downstream Impact:* {a.blocking_downstream_count} unit(s)"
                    ),
                }
            )
    return destination


def export_actions_ado_csv(actions: list[ActionItem], destination: Path) -> Path:
    """Export Azure DevOps Boards CSV import format."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    ado_prio = {
        ActionPriority.CRITICAL: 1,
        ActionPriority.HIGH: 2,
        ActionPriority.MEDIUM: 3,
        ActionPriority.LOW: 4,
    }
    fields = ["Work Item Type", "Title", "Priority", "Assigned To", "Tags", "Description"]
    with destination.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for a in actions:
            w.writerow(
                {
                    "Work Item Type": "Task",
                    "Title": f"[{a.action_id}] {a.title}",
                    "Priority": ado_prio[a.priority],
                    "Assigned To": a.assignee,
                    "Tags": "; ".join(a.labels),
                    "Description": a.description,
                }
            )
    return destination


def export_actions_github_json(actions: list[ActionItem], destination: Path) -> Path:
    """Export idempotent GitHub Issues JSON payload with `stratashift-action-id` body markers."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    issues = [
        {
            "external_id": a.action_id,
            "title": a.title,
            "labels": a.labels,
            "assignees": [a.assignee] if a.assignee and "@" not in a.assignee else [],
            "body": (
                f"<!-- stratashift-action-id: {a.action_id} -->\n"
                f"**Priority:** `{a.priority.value.upper()}` | **Owner Role:** `{a.owner_role}` | "
                f"**Cohort:** `{a.cohort}` | **Wave:** `{a.wave_index}`\n\n"
                f"{a.description}\n\n"
                f"- **Unit:** `{a.unit_id}`\n"
                f"- **Downstream units impacted:** {a.blocking_downstream_count}"
                + (f" (`{', '.join(a.downstream_units)}`)" if a.downstream_units else "")
            ),
        }
        for a in actions
    ]
    destination.write_text(json.dumps({"issues": issues}, indent=2), encoding="utf-8")
    return destination


def export_actions_markdown(actions: list[ActionItem], destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "# StrataShift Lineage-Driven Action Ledger\n",
        "| Action ID | Priority | Cohort | Owner Role | Assignee | Wave | Unit | Blast Radius | Title |",
        "| :--- | :---: | :--- | :--- | :--- | :---: | :--- | :---: | :--- |",
    ]
    for a in actions:
        lines.append(
            f"| `{a.action_id}` | **{a.priority.value.upper()}** | `{a.cohort}` | {a.owner_role} | "
            f"`{a.assignee or '—'}` | {a.wave_index} | `{a.unit_id}` | {a.blocking_downstream_count} | {a.title} |"
        )
    destination.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return destination


# ---------------------------------------------------------------------------
# Standalone Zero-Server Interactive HTML Lineage & Blocker Board
# ---------------------------------------------------------------------------


def build_lineage_graph_data(
    plan: WavePlan,
    actions: list[ActionItem],
    *,
    registry_entries: list[TableRegistryEntry] | None = None,
    root_sources: list[RootSourceEntry] | None = None,
    state: StateStore | None = None,
    ownership: OwnershipOverlay | None = None,
) -> dict[str, Any]:
    """Build a unified Script + Table lineage graph payload for interactive UI tracing."""
    reg_by_name: dict[str, TableRegistryEntry] = {}
    for entry in registry_entries or []:
        norm = entry.legacy_name.strip().lower()
        reg_by_name[norm] = entry
        short = norm.split(".")[-1]
        reg_by_name.setdefault(short, entry)

    actions_by_unit: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for act in actions:
        actions_by_unit[act.unit_id].append(
            {
                "action_id": act.action_id,
                "rule_id": act.rule_id,
                "priority": act.priority.value,
                "owner_role": act.owner_role,
                "assignee": act.assignee,
                "title": act.title,
            }
        )

    cohort_resolver = LineageActionEngine(ownership=ownership)
    nodes: dict[str, dict[str, Any]] = {}
    edges: list[dict[str, str]] = []
    seen_edges: set[tuple[str, str, str]] = set()

    def _add_edge(src: str, dst: str, kind: str) -> None:
        key = (src, dst, kind)
        if src != dst and key not in seen_edges:
            seen_edges.add(key)
            edges.append({"source": src, "target": dst, "kind": kind})

    def _ensure_table_node(raw_name: str) -> str | None:
        norm = raw_name.strip().lower()
        if not norm or norm.startswith("work."):
            return None
        tid = f"table:{norm}"
        if tid in nodes:
            return tid

        entry = reg_by_name.get(norm) or reg_by_name.get(norm.split(".")[-1])
        if entry is not None:
            st = entry.state.value
            active = (
                entry.databricks_target_table
                if st in ("parity_certified", "cutover_active")
                else entry.sas_hydrated_table
            )
            nodes[tid] = {
                "id": tid,
                "kind": "table",
                "label": entry.legacy_name,
                "subtitle": entry.routing_view_name,
                "status": st,
                "cohort": entry.cohort,
                "owner": entry.owner,
                "active_source": active,
                "sas_hydrated_table": entry.sas_hydrated_table,
                "databricks_target_table": entry.databricks_target_table,
                "routing_view": entry.routing_view_name,
                "last_certificate_id": entry.last_certificate_id or "",
                "wave": None,
                "actions": [],
            }
        else:
            nodes[tid] = {
                "id": tid,
                "kind": "table",
                "label": norm,
                "subtitle": "Unregistered source/target dataset",
                "status": "sas_hydrated",
                "cohort": "unassigned",
                "owner": "",
                "active_source": norm,
                "sas_hydrated_table": norm,
                "databricks_target_table": "",
                "routing_view": "",
                "last_certificate_id": "",
                "wave": None,
                "actions": [],
            }
        return tid

    # 1. Add all script nodes + script<->table edges
    for unit in plan.units:
        sid = f"script:{unit.unit_id}"
        stored = state.get_unit(unit.unit_id) if state is not None else None
        live_status = stored.status.value if stored is not None else unit.status.value
        last_error = (stored.last_error if stored is not None else unit.last_error) or ""
        cohort = cohort_resolver.resolve_cohort(unit)

        in_tables: list[str] = []
        out_tables: list[str] = []
        for raw_in in unit.inputs_read:
            tid = _ensure_table_node(raw_in)
            if tid:
                in_tables.append(tid)
                _add_edge(tid, sid, "reads")
        for raw_out in unit.outputs_written:
            tid = _ensure_table_node(raw_out)
            if tid:
                out_tables.append(tid)
                _add_edge(sid, tid, "writes")

        nodes[sid] = {
            "id": sid,
            "kind": "script",
            "label": unit.unit_id,
            "subtitle": unit.source_path,
            "status": live_status,
            "disposition": unit.disposition.value,
            "wave": unit.wave_index,
            "cohort": cohort.name,
            "owner": cohort.tech_owner or cohort.business_owner,
            "complexity": round(unit.complexity_score, 1),
            "line_count": unit.line_count,
            "hazards": [h.code for h in unit.hazards],
            "external_files": [f.raw_path for f in unit.external_files],
            "last_error": last_error,
            "inputs": sorted(set(in_tables)),
            "outputs": sorted(set(out_tables)),
            "actions": actions_by_unit.get(unit.unit_id, []),
        }

    # 2. Add direct script->script edges (e.g., %include / macro library dependencies)
    for edge in plan.edges:
        src_sid = f"script:{edge.source_unit_id}"
        dst_sid = f"script:{edge.target_unit_id}"
        if src_sid in nodes and dst_sid in nodes:
            if edge.reason in ("macro", "include", "format"):
                _add_edge(src_sid, dst_sid, edge.reason)
            else:
                # If no intermediate table bridged src_sid -> dst_sid, connect directly
                src_outs = set(nodes[src_sid].get("outputs", []))
                dst_ins = set(nodes[dst_sid].get("inputs", []))
                if not (src_outs & dst_ins):
                    _add_edge(src_sid, dst_sid, edge.reason)

    # Ensure any registered tables not directly referenced in plan still appear searchable
    for entry in registry_entries or []:
        _ensure_table_node(entry.legacy_name)

    # 3. Add Wave -1 External Root Source nodes + root_source -> script edges
    effective_roots = (
        root_sources
        if root_sources is not None
        else (state.list_root_sources() if state is not None else [])
    )
    for root in effective_roots:
        rid = f"root:{root.source_id}"
        nodes[rid] = {
            "id": rid,
            "kind": "root_source",
            "label": root.legacy_ref or root.source_id,
            "subtitle": f"{root.engine.value.upper()} -> {root.databricks_bronze_table or root.sas_hydrated_table or 'unmapped'}",
            "status": root.acquisition_state.value,
            "engine": root.engine.value,
            "cohort": root.cohort,
            "owner": root.owner,
            "active_source": root.databricks_bronze_table or root.sas_hydrated_table,
            "databricks_bronze_table": root.databricks_bronze_table,
            "sas_hydrated_table": root.sas_hydrated_table,
            "root_parity_passed": root.root_parity_passed,
            "last_certificate_id": root.root_parity_certificate_id or "",
            "wave": -1,
            "actions": [],
        }
        for cid in root.consumer_unit_ids:
            sid = f"script:{cid}"
            if sid in nodes:
                _add_edge(rid, sid, "feeds")

    kind_order = {"root_source": 0, "script": 1, "table": 2}
    sorted_nodes = sorted(
        nodes.values(),
        key=lambda n: (kind_order.get(n["kind"], 9), n.get("wave") if n.get("wave") is not None else 999, n["label"]),
    )
    return {"nodes": sorted_nodes, "edges": edges}


def generate_action_board_html(
    plan: WavePlan,
    actions: list[ActionItem],
    destination: Path,
    *,
    registry_entries: list[TableRegistryEntry] | None = None,
    root_sources: list[RootSourceEntry] | None = None,
    state: StateStore | None = None,
    ownership: OwnershipOverlay | None = None,
) -> Path:
    """Render a standalone, client-side filterable HTML Lineage Explorer, Action & Cutover Board."""
    project_name = html.escape(plan.project_name)
    prio_counts = Counter(a.priority for a in actions)
    cohorts = sorted({a.cohort for a in actions})
    roles = sorted({a.owner_role for a in actions})
    waves = sorted({a.wave_index for a in actions})

    lineage_data = build_lineage_graph_data(
        plan,
        actions,
        registry_entries=registry_entries,
        root_sources=root_sources,
        state=state,
        ownership=ownership,
    )
    root_count = sum(1 for n in lineage_data["nodes"] if n["kind"] == "root_source")
    script_count = sum(1 for n in lineage_data["nodes"] if n["kind"] == "script")
    table_count = sum(1 for n in lineage_data["nodes"] if n["kind"] == "table")
    # Safe JSON embedding for <script> tag (blocks </script> and HTML comment breakouts)
    lineage_json = json.dumps(lineage_data).replace("</", "<\\/").replace("<!--", "<\\!--")

    def _opts(vals: list[Any], prefix: str = "") -> str:
        return "".join(
            f"<option value='{html.escape(str(v))}'>{html.escape(prefix + str(v))}</option>"
            for v in vals
        )

    action_rows: list[str] = []
    for a in actions:
        p = a.priority.value
        action_rows.append(
            f"<tr class='action-row' data-cohort='{html.escape(a.cohort)}' "
            f"data-role='{html.escape(a.owner_role)}' data-priority='{html.escape(p)}' "
            f"data-wave='{a.wave_index}'>"
            f"<td><code>{html.escape(a.action_id)}</code></td>"
            f"<td><span class='badge badge-{html.escape(p)}'>{html.escape(p.upper())}</span></td>"
            f"<td>{html.escape(a.cohort)}</td>"
            f"<td>{html.escape(a.owner_role)}</td>"
            f"<td><code>{html.escape(a.assignee or '—')}</code></td>"
            f"<td>Wave {a.wave_index}</td>"
            f"<td><button class='jump-link' data-node='script:{html.escape(a.unit_id)}' title='Trace in Lineage Explorer'><code>{html.escape(a.unit_id)}</code></button></td>"
            f"<td><strong>{a.blocking_downstream_count}</strong></td>"
            f"<td><strong>{html.escape(a.title)}</strong><div class='desc'>{html.escape(a.description)}</div></td>"
            f"</tr>"
        )
    if not action_rows:
        action_rows.append("<tr><td colspan='9'>No open cross-functional actions detected.</td></tr>")

    reg_rows: list[str] = []
    for e in registry_entries or []:
        st = e.state.value
        active = e.databricks_target_table if st in ("parity_certified", "cutover_active") else e.sas_hydrated_table
        norm_tbl = e.legacy_name.strip().lower()
        reg_rows.append(
            f"<tr>"
            f"<td><button class='jump-link' data-node='table:{html.escape(norm_tbl)}' title='Trace in Lineage Explorer'><code>{html.escape(e.legacy_name)}</code></button></td>"
            f"<td><span class='badge badge-state-{html.escape(st)}'>{html.escape(st)}</span></td>"
            f"<td><code>{html.escape(e.routing_view_name)}</code></td>"
            f"<td><code>{html.escape(active)}</code></td>"
            f"<td><code>{html.escape(e.last_certificate_id or '—')}</code></td>"
            f"</tr>"
        )
    reg_section = (
        f"""
    <h2>Mixed-Estate Table Cutover Registry ({len(registry_entries or [])} tables)</h2>
    <table>
      <thead>
        <tr>
          <th>Legacy SAS Table (Click to Trace)</th><th>Cutover State</th><th>Zero-Rewrite UC Routing View</th>
          <th>Active Source Table</th><th>Latest Parity Cert</th>
        </tr>
      </thead>
      <tbody>{"".join(reg_rows)}</tbody>
    </table>"""
        if registry_entries
        else ""
    )

    doc = f"""<!doctype html>
<html lang="en" data-theme="dark">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>StrataShift Lineage Explorer &amp; Blocker Board — {project_name}</title>
  <style>
    :root {{
      --bg: #080d1a; --panel: #11192e; --soft: #17223d; --border: #253457;
      --text: #eef2ff; --muted: #8ea1c8; --accent: #2dd4bf;
      --crit: #fb7185; --high: #fbbf24; --med: #38bdf8; --low: #94a3b8; --ok: #34d399; --violet: #a78bfa;
      --code-bg: #0a1020; --svg-bg: #0a1122;
    }}
    [data-theme="light"] {{
      --bg: #f8fafc; --panel: #ffffff; --soft: #f1f5f9; --border: #cbd5e1;
      --text: #0f172a; --muted: #475569; --accent: #0d9488;
      --crit: #e11d48; --high: #d97706; --med: #0284c7; --low: #64748b; --ok: #059669; --violet: #7c3aed;
      --code-bg: #f1f5f9; --svg-bg: #f8fafc;
    }}
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); padding: 24px 28px 60px; line-height: 1.45; }}
    .container {{ max-width: 1440px; margin: 0 auto; }}
    .topbar {{ display: flex; justify-content: space-between; align-items: flex-start; flex-wrap: wrap; gap: 16px; margin-bottom: 18px; }}
    h1 {{ margin: 0 0 4px; font-size: 25px; letter-spacing: -0.02em; }}
    .subtitle {{ color: var(--muted); font-size: 13.5px; }}
    .btn {{ cursor: pointer; font-family: inherit; font-size: 12.5px; font-weight: 600; padding: 7px 13px; border-radius: 8px; border: 1px solid var(--border); background: var(--panel); color: var(--text); }}
    .btn:hover {{ border-color: var(--accent); color: var(--accent); }}
    .view-tabs {{ display: flex; gap: 8px; margin-bottom: 18px; flex-wrap: wrap; }}
    .view-tab {{ cursor: pointer; font-family: inherit; font-size: 13.5px; font-weight: 700; padding: 9px 16px; border-radius: 10px; border: 1px solid var(--border); background: var(--panel); color: var(--muted); }}
    .view-tab.active {{ background: rgba(45,212,191,0.14); border-color: var(--accent); color: var(--accent); }}
    .view-panel {{ display: none; }}
    .view-panel.active {{ display: block; }}
    .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; margin-bottom: 20px; }}
    .card {{ background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px; }}
    .card-label {{ font-size: 11px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.06em; font-weight: 700; }}
    .card-value {{ font-size: 25px; font-weight: 800; margin-top: 4px; color: var(--accent); }}
    .filters {{ display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 16px; background: var(--panel); padding: 12px 14px; border: 1px solid var(--border); border-radius: 10px; }}
    select, input {{ background: var(--code-bg); color: var(--text); border: 1px solid var(--border); border-radius: 7px; padding: 7px 10px; font-size: 13px; }}
    h2 {{ margin: 26px 0 10px; font-size: 17px; }}
    table {{ width: 100%; border-collapse: collapse; background: var(--panel); border: 1px solid var(--border); border-radius: 12px; overflow: hidden; font-size: 13px; }}
    th, td {{ padding: 10px 12px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }}
    th {{ background: var(--soft); color: var(--muted); font-weight: 700; text-transform: uppercase; font-size: 11px; }}
    code {{ background: var(--code-bg); padding: 2px 6px; border-radius: 5px; font-size: 12px; color: var(--text); }}
    .desc {{ color: var(--muted); font-size: 12px; margin-top: 4px; }}
    .jump-link {{ cursor: pointer; background: none; border: none; padding: 0; color: inherit; text-align: left; }}
    .jump-link code {{ color: var(--accent); border: 1px solid rgba(45,212,191,0.3); }}
    .jump-link:hover code {{ background: rgba(45,212,191,0.16); }}
    .badge {{ display: inline-block; padding: 2px 8px; border-radius: 999px; font-weight: 700; font-size: 10.5px; letter-spacing: 0.03em; }}
    .badge-critical, .badge-failed {{ background: rgba(251,113,133,0.18); color: var(--crit); border: 1px solid rgba(251,113,133,0.4); }}
    .badge-high, .badge-migrated_shadow, .badge-repairing, .badge-tier_b_reengineer {{ background: rgba(251,191,36,0.18); color: var(--high); border: 1px solid rgba(251,191,36,0.4); }}
    .badge-medium, .badge-parity_certified, .badge-planned, .badge-discovered {{ background: rgba(56,189,248,0.18); color: var(--med); border: 1px solid rgba(56,189,248,0.4); }}
    .badge-low, .badge-sas_hydrated, .badge-state-sas_hydrated {{ background: rgba(148,163,184,0.18); color: var(--low); border: 1px solid rgba(148,163,184,0.35); }}
    .badge-ok, .badge-parity_verified, .badge-cutover_active, .badge-state-cutover_active {{ background: rgba(52,211,153,0.18); color: var(--ok); border: 1px solid rgba(52,211,153,0.4); }}
    .badge-state-migrated_shadow {{ background: rgba(251,191,36,0.18); color: var(--high); }}
    .badge-state-parity_certified {{ background: rgba(56,189,248,0.18); color: var(--med); }}
    .badge-script {{ background: rgba(167,139,250,0.18); color: var(--violet); }}
    .badge-table {{ background: rgba(45,212,191,0.18); color: var(--accent); }}

    /* Lineage Explorer Layout */
    .lin-shell {{ display: grid; grid-template-columns: 320px 1fr; gap: 16px; align-items: start; }}
    @media (max-width: 1024px) {{ .lin-shell {{ grid-template-columns: 1fr; }} }}
    .lin-sidebar {{ background: var(--panel); border: 1px solid var(--border); border-radius: 14px; padding: 14px; }}
    .lin-search {{ width: 100%; margin-bottom: 10px; }}
    .kind-pills {{ display: flex; gap: 6px; flex-wrap: wrap; margin-bottom: 10px; }}
    .kind-pill {{ cursor: pointer; font-size: 11.5px; font-weight: 700; padding: 4px 10px; border-radius: 999px; border: 1px solid var(--border); background: var(--soft); color: var(--muted); }}
    .kind-pill.active {{ border-color: var(--accent); color: var(--accent); background: rgba(45,212,191,0.12); }}
    .node-list {{ max-height: 620px; overflow-y: auto; display: flex; flex-direction: column; gap: 6px; }}
    .node-item {{ cursor: pointer; text-align: left; width: 100%; padding: 9px 11px; border-radius: 10px; border: 1px solid var(--border); background: var(--soft); color: var(--text); transition: border-color 0.12s; }}
    .node-item:hover, .node-item.selected {{ border-color: var(--accent); background: rgba(45,212,191,0.10); }}
    .node-item-top {{ display: flex; justify-content: space-between; align-items: center; gap: 6px; margin-bottom: 3px; }}
    .node-item-name {{ font-weight: 700; font-size: 13px; word-break: break-all; }}
    .node-item-sub {{ font-size: 11px; color: var(--muted); word-break: break-all; }}

    .lin-main {{ display: flex; flex-direction: column; gap: 14px; }}
    .lin-svg-wrap {{ background: var(--panel); border: 1px solid var(--border); border-radius: 14px; padding: 14px; }}
    .lin-svg-head {{ display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px; margin-bottom: 10px; }}
    .lin-svg-canvas {{ width: 100%; overflow-x: auto; background: var(--svg-bg); border: 1px solid var(--border); border-radius: 10px; }}
    .lin-svg-canvas svg {{ display: block; min-width: 720px; width: 100%; height: auto; }}
    .health-banner {{ padding: 10px 14px; border-radius: 10px; font-size: 13px; font-weight: 600; border: 1px solid var(--border); background: var(--soft); }}
    .health-ok {{ border-color: rgba(52,211,153,0.45); background: rgba(52,211,153,0.10); color: var(--ok); }}
    .health-warn {{ border-color: rgba(251,191,36,0.45); background: rgba(251,191,36,0.10); color: var(--high); }}
    .health-bad {{ border-color: rgba(251,113,133,0.45); background: rgba(251,113,133,0.12); color: var(--crit); }}

    .trace-cols {{ display: grid; grid-template-columns: 1fr 1.25fr 1fr; gap: 14px; align-items: start; }}
    @media (max-width: 1100px) {{ .trace-cols {{ grid-template-columns: 1fr; }} }}
    .trace-col {{ background: var(--panel); border: 1px solid var(--border); border-radius: 14px; padding: 14px; }}
    .trace-col-title {{ font-size: 12px; font-weight: 800; text-transform: uppercase; letter-spacing: 0.06em; color: var(--muted); margin-bottom: 10px; display: flex; justify-content: space-between; }}
    .dep-card {{ cursor: pointer; width: 100%; text-align: left; padding: 9px 11px; margin-bottom: 8px; border-radius: 10px; border: 1px solid var(--border); background: var(--soft); color: var(--text); }}
    .dep-card:hover {{ border-color: var(--accent); }}
    .hop-lbl {{ font-size: 10.5px; font-weight: 800; color: var(--muted); text-transform: uppercase; margin: 10px 0 6px; }}
    .kv-grid {{ display: grid; grid-template-columns: 115px 1fr; gap: 6px 10px; font-size: 12.5px; margin-top: 10px; }}
    .kv-k {{ color: var(--muted); font-weight: 600; }}
    .mini-action {{ padding: 8px 10px; border-radius: 8px; border: 1px solid var(--border); background: var(--soft); margin-top: 8px; font-size: 12px; }}
  </style>
</head>
<body>
  <div class="container">
    <div class="topbar">
      <div>
        <h1>StrataShift Lineage Explorer &amp; Action Control Plane</h1>
        <div class="subtitle">Project: <strong>{project_name}</strong> &middot; {root_count} Root Sources &middot; {script_count} Scripts &middot; {table_count} Tables &middot; {len(plan.waves)} Waves &middot; Zero-Server Interactive View</div>
      </div>
      <button class="btn" id="theme-btn">Light Mode</button>
    </div>

    <div class="kpis">
      <div class="card"><div class="card-label">Roots / Scripts / Tables</div><div class="card-value">{root_count} / {script_count} / {table_count}</div></div>
      <div class="card"><div class="card-label">Action Items</div><div class="card-value" id="visible-count">{len(actions)}</div></div>
      <div class="card"><div class="card-label">Critical Blockers</div><div class="card-value" style="color:var(--crit)">{prio_counts[ActionPriority.CRITICAL]}</div></div>
      <div class="card"><div class="card-label">High Priority</div><div class="card-value" style="color:var(--high)">{prio_counts[ActionPriority.HIGH]}</div></div>
      <div class="card"><div class="card-label">Cohorts / Roles</div><div class="card-value">{len(cohorts)} / {len(roles)}</div></div>
    </div>

    <div class="view-tabs">
      <button class="view-tab active" data-view="lineage">Lineage Explorer (Search &amp; Trace)</button>
      <button class="view-tab" data-view="actions">Action &amp; Blocker Board ({len(actions)})</button>
    </div>

    <!-- VIEW 1: INTERACTIVE LINEAGE EXPLORER -->
    <section class="view-panel active" id="view-lineage">
      <div class="lin-shell">
        <aside class="lin-sidebar">
          <input class="lin-search" id="lin-search" type="text" placeholder="Search script or table name..." />
          <div class="kind-pills" id="lin-kind-pills">
            <button class="kind-pill active" data-kind="all">All ({root_count + script_count + table_count})</button>
            <button class="kind-pill" data-kind="root_source">Root Sources ({root_count})</button>
            <button class="kind-pill" data-kind="script">Scripts ({script_count})</button>
            <button class="kind-pill" data-kind="table">Tables ({table_count})</button>
            <button class="kind-pill" data-kind="attention">Needs Attention</button>
          </div>
          <div class="node-list" id="lin-node-list"></div>
        </aside>

        <div class="lin-main">
          <div class="lin-svg-wrap">
            <div class="lin-svg-head">
              <strong id="lin-graph-title">Select a script or table to trace dependencies</strong>
              <span class="subtitle">Click any node in the graph or lists below to re-center the trace</span>
            </div>
            <div class="lin-svg-canvas" id="lin-svg-canvas"></div>
          </div>

          <div class="health-banner" id="lin-health-banner">Select a node on the left to inspect upstream readiness and downstream blast radius.</div>

          <div class="trace-cols">
            <div class="trace-col">
              <div class="trace-col-title"><span>&larr; Upstream Dependencies</span><span id="up-count">0</span></div>
              <div id="lin-upstream"></div>
            </div>
            <div class="trace-col" style="border-color:var(--accent)">
              <div class="trace-col-title"><span style="color:var(--accent)">Selected Focus Node</span><span id="focus-kind"></span></div>
              <div id="lin-focus"></div>
            </div>
            <div class="trace-col">
              <div class="trace-col-title"><span>Downstream Impact &rarr;</span><span id="down-count">0</span></div>
              <div id="lin-downstream"></div>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- VIEW 2: ACTION BOARD & TABLE REGISTRY -->
    <section class="view-panel" id="view-actions">
      <div class="filters">
        <select id="f-cohort"><option value="">All Cohorts</option>{_opts(cohorts)}</select>
        <select id="f-role"><option value="">All Owner Roles</option>{_opts(roles)}</select>
        <select id="f-priority">
          <option value="">All Priorities</option>
          <option value="critical">CRITICAL</option>
          <option value="high">HIGH</option>
          <option value="medium">MEDIUM</option>
          <option value="low">LOW</option>
        </select>
        <select id="f-wave"><option value="">All Waves</option>{_opts(waves, "Wave ")}</select>
        <input id="f-search" type="text" placeholder="Search unit, title, path..." style="min-width:240px;" />
      </div>

      <table>
        <thead>
          <tr>
            <th>Action ID</th><th>Priority</th><th>Cohort</th><th>Owner Role</th>
            <th>Assignee</th><th>Wave</th><th>Unit (Click to Trace)</th><th>Blast Radius</th><th>Action &amp; Context</th>
          </tr>
        </thead>
        <tbody id="actions-body">
          {"".join(action_rows)}
        </tbody>
      </table>

      {reg_section}
    </section>
  </div>

  <script>
    const LINEAGE_DATA = {lineage_json};

    (function() {{
      // Theme toggle
      const themeBtn = document.getElementById('theme-btn');
      themeBtn.addEventListener('click', () => {{
        const next = document.documentElement.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
        document.documentElement.setAttribute('data-theme', next);
        themeBtn.textContent = next === 'dark' ? 'Light Mode' : 'Dark Mode';
      }});

      // Top View Switcher
      const viewTabs = document.querySelectorAll('.view-tab');
      function switchView(viewName) {{
        viewTabs.forEach(t => t.classList.toggle('active', t.dataset.view === viewName));
        document.getElementById('view-lineage').classList.toggle('active', viewName === 'lineage');
        document.getElementById('view-actions').classList.toggle('active', viewName === 'actions');
      }}
      viewTabs.forEach(t => t.addEventListener('click', () => switchView(t.dataset.view)));

      // Action Board Filtering
      const els = ['f-cohort','f-role','f-priority','f-wave','f-search'].map(id => document.getElementById(id));
      function applyActionFilters() {{
        const [cohort, role, prio, wave, q] = els.map(e => e.value.toLowerCase());
        let visible = 0;
        document.querySelectorAll('tr.action-row').forEach(tr => {{
          const ok =
            (!cohort || tr.dataset.cohort.toLowerCase() === cohort) &&
            (!role || tr.dataset.role.toLowerCase() === role) &&
            (!prio || tr.dataset.priority.toLowerCase() === prio) &&
            (!wave || tr.dataset.wave === wave) &&
            (!q || tr.innerText.toLowerCase().includes(q));
          tr.style.display = ok ? '' : 'none';
          if (ok) visible++;
        }});
        document.getElementById('visible-count').textContent = String(visible);
      }}
      els.forEach(e => {{ e.addEventListener('input', applyActionFilters); e.addEventListener('change', applyActionFilters); }});

      // Lineage Graph Indexes
      const nodeMap = new Map();
      const outAdj = new Map();
      const inAdj = new Map();
      LINEAGE_DATA.nodes.forEach(n => {{
        nodeMap.set(n.id, n);
        outAdj.set(n.id, []);
        inAdj.set(n.id, []);
      }});
      LINEAGE_DATA.edges.forEach(e => {{
        if (outAdj.has(e.source) && inAdj.has(e.target)) {{
          outAdj.get(e.source).push(e.target);
          inAdj.get(e.target).push(e.source);
        }}
      }});

      function esc(s) {{
        return String(s ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
      }}

      function statusColor(st) {{
        if (['parity_verified','cutover_active','already_in_databricks'].includes(st)) return '#34d399';
        if (['parity_certified'].includes(st)) return '#38bdf8';
        if (['failed','needs_acquisition'].includes(st)) return '#fb7185';
        if (['migrated_shadow','repairing','bridge_via_sas_hydrated','unmapped'].includes(st)) return '#fbbf24';
        return '#94a3b8';
      }}

      function needsAttention(n) {{
        if (['failed','migrated_shadow','repairing','needs_acquisition','unmapped'].includes(n.status)) return true;
        if (n.kind === 'root_source' && n.root_parity_passed === false) return true;
        if (n.kind === 'script' && (n.actions || []).length > 0) return true;
        if (n.kind === 'script' && ['tier_b_reengineer','tier_c_replace'].includes(n.disposition)) return true;
        return false;
      }}

      function bfs(startId, adj) {{
        const dist = new Map();
        const q = [[startId, 0]];
        const visited = new Set([startId]);
        while (q.length) {{
          const [cur, d] = q.shift();
          for (const nxt of (adj.get(cur) || [])) {{
            if (!visited.has(nxt)) {{
              visited.add(nxt);
              dist.set(nxt, d + 1);
              q.push([nxt, d + 1]);
            }}
          }}
        }}
        return dist;
      }}

      let selectedId = LINEAGE_DATA.nodes.length ? LINEAGE_DATA.nodes[0].id : null;
      let kindFilter = 'all';
      let searchQuery = '';

      function renderSidebar() {{
        const listEl = document.getElementById('lin-node-list');
        const q = searchQuery.trim().toLowerCase();
        const filtered = LINEAGE_DATA.nodes.filter(n => {{
          if (kindFilter === 'root_source' && n.kind !== 'root_source') return false;
          if (kindFilter === 'script' && n.kind !== 'script') return false;
          if (kindFilter === 'table' && n.kind !== 'table') return false;
          if (kindFilter === 'attention' && !needsAttention(n)) return false;
          if (!q) return true;
          return (
            n.label.toLowerCase().includes(q) ||
            (n.subtitle || '').toLowerCase().includes(q) ||
            (n.status || '').toLowerCase().includes(q) ||
            (n.cohort || '').toLowerCase().includes(q)
          );
        }});
        if (!filtered.length) {{
          listEl.innerHTML = '<div class="desc" style="padding:10px;">No matching scripts or tables.</div>';
          return;
        }}
        listEl.innerHTML = filtered.map(n => `
          <button class="node-item ${{n.id === selectedId ? 'selected' : ''}}" data-id="${{esc(n.id)}}">
            <div class="node-item-top">
              <span class="badge badge-${{esc(n.kind)}}">${{n.kind.toUpperCase()}}</span>
              <span class="badge badge-${{esc(n.status)}}">${{esc(n.status)}}</span>
            </div>
            <div class="node-item-name">${{esc(n.label)}}</div>
            <div class="node-item-sub">${{esc(n.subtitle || n.cohort || '')}}</div>
          </button>
        `).join('');
        listEl.querySelectorAll('.node-item').forEach(btn => {{
          btn.addEventListener('click', () => selectNode(btn.dataset.id));
        }});
      }}

      function renderDepList(containerId, distMap) {{
        const el = document.getElementById(containerId);
        if (!distMap.size) {{
          el.innerHTML = '<div class="desc">None (leaf/root node in lineage).</div>';
          return;
        }}
        const byHop = new Map();
        for (const [id, hop] of distMap.entries()) {{
          if (!byHop.has(hop)) byHop.set(hop, []);
          byHop.get(hop).push(nodeMap.get(id));
        }}
        const hops = Array.from(byHop.keys()).sort((a,b) => a - b);
        el.innerHTML = hops.map(h => {{
          const cards = byHop.get(h).map(n => `
            <button class="dep-card" data-id="${{esc(n.id)}}">
              <div class="node-item-top">
                <span class="badge badge-${{esc(n.kind)}}">${{n.kind.toUpperCase()}}</span>
                <span class="badge badge-${{esc(n.status)}}">${{esc(n.status)}}</span>
              </div>
              <div class="node-item-name">${{esc(n.label)}}</div>
              <div class="node-item-sub">${{n.kind === 'table' ? esc(n.active_source || '') : esc('Wave ' + n.wave + ' · ' + (n.disposition || ''))}}</div>
            </button>
          `).join('');
          return `<div class="hop-lbl">Hop ${{h}} (${{byHop.get(h).length}})</div>` + cards;
        }}).join('');
        el.querySelectorAll('.dep-card').forEach(btn => {{
          btn.addEventListener('click', () => selectNode(btn.dataset.id));
        }});
      }}

      function renderMiniSvg(focus, upMap, downMap) {{
        const canvas = document.getElementById('lin-svg-canvas');
        const directUp = Array.from(upMap.entries()).filter(([,h]) => h === 1).map(([id]) => nodeMap.get(id));
        const farUp = Array.from(upMap.entries()).filter(([,h]) => h > 1).map(([id]) => nodeMap.get(id));
        const directDown = Array.from(downMap.entries()).filter(([,h]) => h === 1).map(([id]) => nodeMap.get(id));
        const farDown = Array.from(downMap.entries()).filter(([,h]) => h > 1).map(([id]) => nodeMap.get(id));

        const cols = [];
        if (farUp.length) cols.push({{ title: 'Upstream (2+ hops)', nodes: farUp.slice(0, 6) }});
        if (directUp.length) cols.push({{ title: 'Direct Upstream', nodes: directUp.slice(0, 6) }});
        cols.push({{ title: 'Selected Focus', nodes: [focus], isFocus: true }});
        if (directDown.length) cols.push({{ title: 'Direct Downstream', nodes: directDown.slice(0, 6) }});
        if (farDown.length) cols.push({{ title: 'Downstream (2+ hops)', nodes: farDown.slice(0, 6) }});

        const colW = 215, gapX = 48, boxW = 190, boxH = 54, gapY = 14, padX = 24, padY = 38;
        const maxRows = Math.max(...cols.map(c => c.nodes.length), 1);
        const svgW = Math.max(720, padX * 2 + cols.length * colW + (cols.length - 1) * gapX);
        const svgH = Math.max(165, padY + maxRows * (boxH + gapY) + 22);

        const pos = new Map();
        let headersSvg = '';
        let boxesSvg = '';

        cols.forEach((col, ci) => {{
          const x = padX + ci * (colW + gapX);
          headersSvg += `<text x="${{x + boxW/2}}" y="22" text-anchor="middle" fill="#8ea1c8" font-size="11" font-weight="700">${{esc(col.title.toUpperCase())}}</text>`;
          const totalH = col.nodes.length * boxH + (col.nodes.length - 1) * gapY;
          const startY = padY + ((svgH - padY - 16) - totalH) / 2;
          col.nodes.forEach((n, ri) => {{
            const y = startY + ri * (boxH + gapY);
            pos.set(n.id, {{ x, y, cx: x + boxW / 2, cy: y + boxH / 2 }});
            const stroke = col.isFocus ? '#2dd4bf' : statusColor(n.status);
            const sw = col.isFocus ? 2.5 : 1.7;
            const shortLbl = n.label.length > 24 ? n.label.slice(0, 22) + '...' : n.label;
            boxesSvg += `
              <g class="svg-node" data-id="${{esc(n.id)}}" style="cursor:pointer;">
                <rect x="${{x}}" y="${{y}}" width="${{boxW}}" height="${{boxH}}" rx="10" fill="#131c33" stroke="${{stroke}}" stroke-width="${{sw}}" />
                <text x="${{x + 10}}" y="${{y + 20}}" fill="${{n.kind === 'root_source' ? '#f59e0b' : (n.kind === 'script' ? '#a78bfa' : '#2dd4bf')}}" font-size="9.5" font-weight="800">${{n.kind.replace('_',' ').toUpperCase()}} &middot; ${{esc(n.status).toUpperCase()}}</text>
                <text x="${{x + 10}}" y="${{y + 39}}" fill="#eef2ff" font-size="12" font-weight="700">${{esc(shortLbl)}}</text>
              </g>
            `;
          }});
        }});

        let edgesSvg = '';
        LINEAGE_DATA.edges.forEach(e => {{
          const a = pos.get(e.source);
          const b = pos.get(e.target);
          if (!a || !b) return;
          const x1 = a.x + boxW;
          const y1 = a.cy;
          const x2 = b.x;
          const y2 = b.cy;
          const mx = (x1 + x2) / 2;
          edgesSvg += `<path d="M ${{x1}} ${{y1}} C ${{mx}} ${{y1}}, ${{mx}} ${{y2}}, ${{x2}} ${{y2}}" fill="none" stroke="#475569" stroke-width="1.8" marker-end="url(#lin-arr)" />`;
        }});

        canvas.innerHTML = `
          <svg viewBox="0 0 ${{svgW}} ${{svgH}}" xmlns="http://www.w3.org/2000/svg">
            <defs>
              <marker id="lin-arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="#64748b" />
              </marker>
            </defs>
            ${{headersSvg}}
            ${{edgesSvg}}
            ${{boxesSvg}}
          </svg>
        `;
        canvas.querySelectorAll('.svg-node').forEach(g => {{
          g.addEventListener('click', () => selectNode(g.getAttribute('data-id')));
        }});
      }}

      function selectNode(id) {{
        if (!nodeMap.has(id)) return;
        selectedId = id;
        const focus = nodeMap.get(id);
        const upMap = bfs(id, inAdj);
        const downMap = bfs(id, outAdj);

        document.getElementById('lin-graph-title').textContent = `Lineage Trace: ${{focus.label}} (${{focus.kind}})`;
        document.getElementById('up-count').textContent = String(upMap.size);
        document.getElementById('down-count').textContent = String(downMap.size);
        document.getElementById('focus-kind').innerHTML = `<span class="badge badge-${{esc(focus.kind)}}">${{focus.kind.toUpperCase()}}</span>`;

        // Upstream Health Banner
        const upNodes = Array.from(upMap.keys()).map(nid => nodeMap.get(nid));
        const badUp = upNodes.filter(n => ['failed','migrated_shadow','repairing'].includes(n.status));
        const sasUp = upNodes.filter(n => n.status === 'sas_hydrated');
        const banner = document.getElementById('lin-health-banner');
        banner.className = 'health-banner';
        if (badUp.length) {{
          banner.classList.add('health-bad');
          banner.textContent = `Upstream Attention: ${{badUp.length}} upstream node(s) are failed/unproven (${{badUp.map(n => n.label).join(', ')}}). Downstream parity should remain gated or routed via sas_hydrated.`;
        }} else if (sasUp.length) {{
          banner.classList.add('health-warn');
          banner.textContent = `Mixed-Estate Active: ${{sasUp.length}} upstream table(s) still originate in SAS (${{sasUp.map(n => n.label).join(', ')}}) and route via sas_hydrated mirrors.`;
        }} else {{
          banner.classList.add('health-ok');
          banner.textContent = upNodes.length
            ? `Upstream Healthy: All ${{upNodes.length}} upstream dependency node(s) are verified/certified.`
            : `Root Node: No upstream dependencies; downstream blast radius covers ${{downMap.size}} node(s).`;
        }}

        // Focus Card Details
        const focusEl = document.getElementById('lin-focus');
        if (focus.kind === 'script') {{
          const actsHtml = (focus.actions || []).length
            ? '<div class="hop-lbl">Open Action Items (' + focus.actions.length + ')</div>' +
              focus.actions.map(a => `
                <div class="mini-action">
                  <span class="badge badge-${{esc(a.priority)}}">${{esc(a.priority.toUpperCase())}}</span>
                  <code>${{esc(a.action_id)}}</code> &middot; <strong>${{esc(a.owner_role)}}</strong>
                  <div style="margin-top:3px;">${{esc(a.title)}}</div>
                </div>
              `).join('')
            : '<div class="desc" style="margin-top:10px;">No open action items on this script.</div>';
          focusEl.innerHTML = `
            <div style="font-size:16px;font-weight:800;margin-bottom:6px;">${{esc(focus.label)}}</div>
            <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:8px;">
              <span class="badge badge-${{esc(focus.status)}}">${{esc(focus.status)}}</span>
              <span class="badge badge-${{esc(focus.disposition)}}">${{esc(focus.disposition)}}</span>
            </div>
            <div class="kv-grid">
              <div class="kv-k">Source Path</div><div><code>${{esc(focus.subtitle)}}</code></div>
              <div class="kv-k">Wave</div><div>Wave ${{esc(focus.wave)}}</div>
              <div class="kv-k">Cohort</div><div>${{esc(focus.cohort)}}</div>
              <div class="kv-k">Owner</div><div><code>${{esc(focus.owner || '—')}}</code></div>
              <div class="kv-k">LOC / Compl.</div><div>${{esc(focus.line_count)}} LOC / ${{esc(focus.complexity)}}</div>
              <div class="kv-k">Hazards</div><div>${{(focus.hazards || []).length ? focus.hazards.map(h => '<code>'+esc(h)+'</code>').join(' ') : 'None'}}</div>
              ${{focus.last_error ? '<div class="kv-k">Last Error</div><div style="color:var(--crit)">'+esc(focus.last_error)+'</div>' : ''}}
            </div>
            ${{actsHtml}}
          `;
        }} else {{
          focusEl.innerHTML = `
            <div style="font-size:16px;font-weight:800;margin-bottom:6px;">${{esc(focus.label)}}</div>
            <div style="margin-bottom:8px;"><span class="badge badge-${{esc(focus.status)}}">${{esc(focus.status)}}</span></div>
            <div class="kv-grid">
              <div class="kv-k">Active Route</div><div><code>${{esc(focus.active_source || '—')}}</code></div>
              <div class="kv-k">Routing View</div><div><code>${{esc(focus.routing_view || '—')}}</code></div>
              <div class="kv-k">SAS Mirror</div><div><code>${{esc(focus.sas_hydrated_table || '—')}}</code></div>
              <div class="kv-k">Databricks Tgt</div><div><code>${{esc(focus.databricks_target_table || '—')}}</code></div>
              <div class="kv-k">Latest Cert</div><div><code>${{esc(focus.last_certificate_id || '—')}}</code></div>
              <div class="kv-k">Cohort</div><div>${{esc(focus.cohort)}}</div>
            </div>
          `;
        }}

        renderDepList('lin-upstream', upMap);
        renderDepList('lin-downstream', downMap);
        renderMiniSvg(focus, upMap, downMap);
        renderSidebar();
      }}

      // Wire search & filter pills
      document.getElementById('lin-search').addEventListener('input', e => {{
        searchQuery = e.target.value;
        renderSidebar();
      }});
      document.querySelectorAll('#lin-kind-pills .kind-pill').forEach(btn => {{
        btn.addEventListener('click', () => {{
          kindFilter = btn.dataset.kind;
          document.querySelectorAll('#lin-kind-pills .kind-pill').forEach(p => p.classList.toggle('active', p === btn));
          renderSidebar();
        }});
      }});

      // Click-to-trace links inside Action Board and Table Registry
      document.querySelectorAll('.jump-link').forEach(btn => {{
        btn.addEventListener('click', () => {{
          const targetId = btn.dataset.node;
          if (nodeMap.has(targetId)) {{
            switchView('lineage');
            selectNode(targetId);
          }}
        }});
      }});

      if (selectedId) selectNode(selectedId);
      else renderSidebar();
    }})();
  </script>
</body>
</html>
"""
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(doc, encoding="utf-8")
    return destination
