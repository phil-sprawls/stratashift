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
    target_cutoff_date: str = ""
    blackout_windows: list[BlackoutWindow] = Field(default_factory=list)


class OwnershipOverlay(BaseModel):
    """Top-level `ownership.yaml` schema mapping estate cohorts and default owners."""

    default_cohort: str = "core"
    default_business_owner: str = "unassigned-business"
    default_tech_owner: str = "unassigned-engineering"
    default_infra_owner: str = "platform-infra"
    default_governance_owner: str = "data-governance"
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
        critical_fanout_threshold: int = 1,
    ) -> None:
        self.ownership = ownership or OwnershipOverlay()
        self.state = state
        self.table_registry = table_registry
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


def generate_action_board_html(
    plan: WavePlan,
    actions: list[ActionItem],
    destination: Path,
    *,
    registry_entries: list[TableRegistryEntry] | None = None,
) -> Path:
    """Render a standalone, client-side filterable HTML Lineage, Action & Cutover Board."""
    project_name = html.escape(plan.project_name)
    prio_counts = Counter(a.priority for a in actions)
    cohorts = sorted({a.cohort for a in actions})
    roles = sorted({a.owner_role for a in actions})
    waves = sorted({a.wave_index for a in actions})

    def _opts(vals: list[Any], prefix: str = "") -> str:
        return "".join(f"<option value='{html.escape(str(v))}'>{html.escape(prefix + str(v))}</option>" for v in vals)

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
            f"<td><code>{html.escape(a.unit_id)}</code></td>"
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
        reg_rows.append(
            f"<tr>"
            f"<td><code>{html.escape(e.legacy_name)}</code></td>"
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
          <th>Legacy SAS Table</th><th>Cutover State</th><th>Zero-Rewrite UC Routing View</th>
          <th>Active Source Table</th><th>Latest Parity Cert</th>
        </tr>
      </thead>
      <tbody>{"".join(reg_rows)}</tbody>
    </table>"""
        if registry_entries
        else ""
    )

    doc = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>StrataShift Lineage &amp; Blocker Board — {project_name}</title>
  <style>
    :root {{
      --bg: #0b1020; --panel: #131b31; --border: #24304f;
      --text: #e6ecff; --muted: #93a4cc; --accent: #5eead4;
      --crit: #ef4444; --high: #f59e0b; --med: #38bdf8; --low: #94a3b8; --ok: #22c55e;
    }}
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); padding: 28px; line-height: 1.45; }}
    .container {{ max-width: 1360px; margin: 0 auto; }}
    h1 {{ margin: 0 0 6px; font-size: 26px; }}
    .subtitle {{ color: var(--muted); margin-bottom: 22px; }}
    .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 14px; margin-bottom: 22px; }}
    .card {{ background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 15px 18px; }}
    .card-label {{ font-size: 11px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.06em; }}
    .card-value {{ font-size: 26px; font-weight: 700; margin-top: 4px; color: var(--accent); }}
    .filters {{ display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 16px; background: var(--panel); padding: 12px 14px; border: 1px solid var(--border); border-radius: 10px; }}
    select, input {{ background: #0f172a; color: var(--text); border: 1px solid var(--border); border-radius: 7px; padding: 7px 10px; font-size: 13px; }}
    h2 {{ margin: 26px 0 10px; font-size: 18px; }}
    table {{ width: 100%; border-collapse: collapse; background: var(--panel); border: 1px solid var(--border); border-radius: 12px; overflow: hidden; font-size: 13px; }}
    th, td {{ padding: 10px 12px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }}
    th {{ background: #18223e; color: var(--muted); font-weight: 600; text-transform: uppercase; font-size: 11px; }}
    code {{ background: #0f172a; padding: 2px 6px; border-radius: 5px; font-size: 12px; color: #cbd5f5; }}
    .desc {{ color: var(--muted); font-size: 12px; margin-top: 4px; }}
    .badge {{ display: inline-block; padding: 2px 8px; border-radius: 999px; font-weight: 600; font-size: 11px; }}
    .badge-critical {{ background: rgba(239,68,68,0.2); color: #fca5a5; border: 1px solid rgba(239,68,68,0.4); }}
    .badge-high {{ background: rgba(245,158,11,0.2); color: #fcd34d; border: 1px solid rgba(245,158,11,0.4); }}
    .badge-medium {{ background: rgba(56,189,248,0.2); color: #7dd3fc; border: 1px solid rgba(56,189,248,0.4); }}
    .badge-low {{ background: rgba(148,163,184,0.2); color: #cbd5e1; border: 1px solid rgba(148,163,184,0.4); }}
    .badge-state-sas_hydrated {{ background: rgba(148,163,184,0.2); color: #cbd5e1; }}
    .badge-state-migrated_shadow {{ background: rgba(245,158,11,0.2); color: #fcd34d; }}
    .badge-state-parity_certified {{ background: rgba(56,189,248,0.2); color: #7dd3fc; }}
    .badge-state-cutover_active {{ background: rgba(34,197,94,0.2); color: #86efac; }}
  </style>
</head>
<body>
  <div class="container">
    <h1>StrataShift Lineage &amp; Cross-Functional Blocker Board</h1>
    <div class="subtitle">Project: <strong>{project_name}</strong> &middot; {len(plan.units)} Units &middot; {len(plan.waves)} Waves &middot; Deterministic Action Engine</div>

    <div class="kpis">
      <div class="card"><div class="card-label">Total Action Items</div><div class="card-value" id="visible-count">{len(actions)}</div></div>
      <div class="card"><div class="card-label">Critical Blockers</div><div class="card-value" style="color:var(--crit)">{prio_counts[ActionPriority.CRITICAL]}</div></div>
      <div class="card"><div class="card-label">High Priority</div><div class="card-value" style="color:var(--high)">{prio_counts[ActionPriority.HIGH]}</div></div>
      <div class="card"><div class="card-label">Cohorts Involved</div><div class="card-value">{len(cohorts)}</div></div>
      <div class="card"><div class="card-label">Owner Roles</div><div class="card-value">{len(roles)}</div></div>
    </div>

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
          <th>Assignee</th><th>Wave</th><th>Unit</th><th>Blast Radius</th><th>Action &amp; Context</th>
        </tr>
      </thead>
      <tbody id="actions-body">
        {"".join(action_rows)}
      </tbody>
    </table>

    {reg_section}
  </div>

  <script>
    (function() {{
      const els = ['f-cohort','f-role','f-priority','f-wave','f-search'].map(id => document.getElementById(id));
      function applyFilters() {{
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
      els.forEach(e => e.addEventListener('input', applyFilters));
      els.forEach(e => e.addEventListener('change', applyFilters));
    }})();
  </script>
</body>
</html>
"""
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(doc, encoding="utf-8")
    return destination
