"""Kill-Before-Convert Forensic Pruner (Phase 0 Estate Scope Compression).

In a typical 5,000-script enterprise SAS estate, 20-30% of scripts are dead,
copy-paste shadow duplicates, or orphan sinks whose outputs nobody reads.
Retiring them BEFORE Wave 0 saves millions with zero migration risk.

This module intersects a static `WavePlan` DAG with runtime execution/access
telemetry exports (Autosys, Control-M, LSF, SAS Audit logs) and applies:
1. Transitive upstream dependency protection (never retire a macro/table feeding an active job)
2. Normalized SAS code clone detection (retire copy-paste `_v2_FINAL` duplicates)
3. Dead-code & orphan-sink classification with regulatory-hold cold archiving
4. Pruned `WavePlan` emission, CSV sign-off manifest, and interactive HTML CFO Scorecard
"""

from __future__ import annotations

import csv
import hashlib
import html
import json
import re
from collections import defaultdict, deque
from datetime import date, datetime
from pathlib import Path
from typing import Any

from stratashift.encoding import read_legacy_text
from stratashift.models import (
    MigrationUnit,
    PruneDecision,
    PruneReport,
    PruneUnitVerdict,
    RuntimeTelemetryEntry,
    WavePlan,
)
from stratashift.plugins.dag_planner import DAGWavePlanner


def _parse_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    return str(val or "").strip().lower() in ("1", "true", "yes", "y", "hold")


def _parse_int(val: Any, default: int = 0) -> int:
    if val is None or str(val).strip() == "":
        return default
    try:
        return int(float(str(val).strip()))
    except ValueError:
        return default


def _parse_opt_int(val: Any) -> int | None:
    if val is None or str(val).strip() == "":
        return None
    try:
        return int(float(str(val).strip()))
    except ValueError:
        return None


def _parse_iso_date(val: str | None) -> date | None:
    if not val or not str(val).strip():
        return None
    s = str(val).strip()[:10]
    try:
        return datetime.strptime(s, "%Y-%m-%d").date()
    except ValueError:
        return None


def load_runtime_telemetry(path: Path) -> list[RuntimeTelemetryEntry]:
    """Load runtime execution telemetry from a CSV or JSON scheduler/audit export."""
    resolved = Path(path).resolve()
    if not resolved.exists():
        raise FileNotFoundError(f"Runtime telemetry file not found: {resolved}")

    raw_rows: list[dict[str, Any]]
    if resolved.suffix.lower() == ".json":
        payload = json.loads(resolved.read_text(encoding="utf-8-sig"))
        raw_rows = payload if isinstance(payload, list) else payload.get("runs", [])
    else:
        with resolved.open("r", encoding="utf-8-sig", newline="") as f:
            raw_rows = [dict(r) for r in csv.DictReader(f)]

    entries: list[RuntimeTelemetryEntry] = []
    for row in raw_rows:
        norm = {str(k).strip().lower(): v for k, v in row.items()}
        ident = str(
            norm.get("identifier")
            or norm.get("unit_id")
            or norm.get("source_path")
            or norm.get("script_path")
            or norm.get("script")
            or norm.get("program")
            or ""
        ).strip()
        if not ident:
            continue
        last_run = str(
            norm.get("last_run_date") or norm.get("last_executed") or norm.get("last_run") or ""
        ).strip() or None
        entries.append(
            RuntimeTelemetryEntry(
                identifier=ident,
                last_run_date=last_run,
                run_count_12m=_parse_int(norm.get("run_count_12m") or norm.get("runs_12m") or norm.get("run_count"), 0),
                avg_runtime_sec=float(str(norm.get("avg_runtime_sec") or 0.0).strip() or 0.0),
                downstream_reads_12m=_parse_opt_int(
                    norm.get("downstream_reads_12m") or norm.get("table_reads_12m")
                ),
                is_regulatory_hold=_parse_bool(
                    norm.get("is_regulatory_hold") or norm.get("regulatory_hold")
                ),
                scheduler_job_name=str(norm.get("scheduler_job_name") or norm.get("job_name") or "").strip(),
                notes=str(norm.get("notes") or "").strip(),
            )
        )
    return entries


def _normalized_code_fingerprint(unit: MigrationUnit) -> str:
    """Compute a comment- and whitespace-insensitive SHA-256 clone fingerprint for a SAS script."""
    p = Path(unit.absolute_path)
    if p.is_file():
        raw = read_legacy_text(p)
    else:
        raw = unit.content_sha256 or unit.unit_id
    # Strip /* ... */ comments and * ...; full-line comments, collapse whitespace, lowercase
    no_block = re.sub(r"/\*.*?\*/", " ", raw, flags=re.DOTALL)
    no_line = re.sub(r"(?m)^\s*\*[^;]*;", " ", no_block)
    compact = re.sub(r"\s+", " ", no_line).strip().lower()
    compact = re.sub(r"\s*([;(),=])\s*", r"\1", compact)
    return hashlib.sha256(compact.encode("utf-8")).hexdigest()


class ForensicPruner:
    """Intersects static lineage with runtime execution logs to prune dead, duplicate & orphan scripts."""

    def __init__(
        self,
        *,
        inactivity_threshold_days: int = 365,
        cost_per_unit_usd: float = 5000.0,
        as_of_date: date | None = None,
    ) -> None:
        self.inactivity_threshold_days = inactivity_threshold_days
        self.cost_per_unit_usd = cost_per_unit_usd
        self.as_of_date = as_of_date or date.today()

    @staticmethod
    def _match_telemetry(
        unit: MigrationUnit,
        by_key: dict[str, RuntimeTelemetryEntry],
    ) -> RuntimeTelemetryEntry | None:
        rel = unit.source_path.replace("\\", "/").lower()
        stem = Path(rel).stem.lower()
        fname = Path(rel).name.lower()
        for cand in (unit.unit_id.lower(), rel, fname, stem):
            if cand in by_key:
                return by_key[cand]
        return None

    def evaluate(
        self,
        plan: WavePlan,
        telemetry: list[RuntimeTelemetryEntry],
    ) -> PruneReport:
        """Classify every unit in `plan` into KEEP_ACTIVE, RETIRE_*, or ARCHIVE_REGULATORY_HOLD."""
        by_key: dict[str, RuntimeTelemetryEntry] = {}
        for entry in telemetry:
            norm_id = entry.identifier.replace("\\", "/").strip().lower()
            by_key[norm_id] = entry
            by_key.setdefault(Path(norm_id).name, entry)
            by_key.setdefault(Path(norm_id).stem, entry)

        # Build reverse (downstream -> upstream) & forward (upstream -> downstream) adjacency
        upstream_of: dict[str, set[str]] = defaultdict(set)
        downstream_of: dict[str, set[str]] = defaultdict(set)
        for edge in plan.edges:
            upstream_of[edge.target_unit_id].add(edge.source_unit_id)
            downstream_of[edge.source_unit_id].add(edge.target_unit_id)

        # 1. Detect normalized code clone groups
        fp_groups: dict[str, list[MigrationUnit]] = defaultdict(list)
        for u in plan.units:
            fp_groups[_normalized_code_fingerprint(u)].append(u)

        duplicate_of: dict[str, str] = {}
        for group in fp_groups.values():
            if len(group) < 2:
                continue

            def _clone_rank(u: MigrationUnit) -> tuple[int, str, int]:
                t = self._match_telemetry(u, by_key)
                runs = t.run_count_12m if t else 0
                lrd = (t.last_run_date or "") if t else ""
                return (runs, lrd, -len(u.source_path))

            ranked = sorted(group, key=_clone_rank, reverse=True)
            canonical = ranked[0]
            for dup in ranked[1:]:
                # Only mark duplicate if no downstream unit explicitly depends on this duplicate copy
                if not downstream_of.get(dup.unit_id):
                    duplicate_of[dup.unit_id] = canonical.unit_id

        # 2. Identify directly active units from telemetry
        directly_active: set[str] = set()
        days_since_map: dict[str, int | None] = {}
        tel_map: dict[str, RuntimeTelemetryEntry | None] = {}
        for u in plan.units:
            t = self._match_telemetry(u, by_key)
            tel_map[u.unit_id] = t
            lrd = _parse_iso_date(t.last_run_date) if t else None
            days_ago = max(0, (self.as_of_date - lrd).days) if lrd else None
            days_since_map[u.unit_id] = days_ago

            if u.unit_id in duplicate_of:
                continue
            is_recent = days_ago is not None and days_ago <= self.inactivity_threshold_days
            has_runs = t is not None and t.run_count_12m > 0
            # Orphan sink check: runs exist, writes tables, 0 downstream SAS consumers, AND telemetry confirms 0 external reads
            is_orphan_sink = (
                (has_runs or is_recent)
                and bool(u.outputs_written)
                and not downstream_of.get(u.unit_id)
                and t is not None
                and t.downstream_reads_12m == 0
                and not t.is_regulatory_hold
            )
            if (has_runs or is_recent) and not is_orphan_sink:
                directly_active.add(u.unit_id)

        # 3. Transitive upstream protection: any upstream dependency of an active unit MUST be kept!
        protected_by: dict[str, set[str]] = defaultdict(set)
        for active_uid in directly_active:
            visited: set[str] = set()
            q: deque[str] = deque(upstream_of.get(active_uid, set()))
            while q:
                up = q.popleft()
                if up in visited:
                    continue
                visited.add(up)
                protected_by[up].add(active_uid)
                for parent in upstream_of.get(up, set()):
                    if parent not in visited:
                        q.append(parent)

        # 4. Emit deterministic verdicts for every unit
        verdicts: list[PruneUnitVerdict] = []
        counts = {d: 0 for d in PruneDecision}
        total_savings = 0.0

        for u in plan.units:
            t = tel_map[u.unit_id]
            days_ago = days_since_map[u.unit_id]
            runs_12m = t.run_count_12m if t else 0
            lrd_str = t.last_run_date if t else None
            prot_list = sorted(protected_by.get(u.unit_id, set()))

            if t is not None and t.is_regulatory_hold and u.unit_id not in directly_active and not prot_list:
                decision = PruneDecision.ARCHIVE_REGULATORY_HOLD
                reason = (
                    f"Inactive ({runs_12m} runs, last run {lrd_str or 'never'}), but flagged "
                    f"regulatory_hold=true — archive to cold storage instead of retiring or migrating."
                )
            elif u.unit_id in duplicate_of:
                decision = PruneDecision.RETIRE_DUPLICATE
                reason = (
                    f"Exact normalized code clone of canonical unit `{duplicate_of[u.unit_id]}` "
                    f"with 0 unique downstream dependents."
                )
            elif u.unit_id in directly_active:
                decision = PruneDecision.KEEP_ACTIVE
                reason = f"Active in production ({runs_12m} run(s) in 12m, last run {lrd_str or 'recent'})."
            elif prot_list:
                decision = PruneDecision.KEEP_ACTIVE
                reason = (
                    f"Protected transitive upstream dependency of {len(prot_list)} active unit(s): "
                    f"{', '.join(prot_list[:4])}."
                )
            elif (
                (runs_12m > 0 or (days_ago is not None and days_ago <= self.inactivity_threshold_days))
                and bool(u.outputs_written)
                and not downstream_of.get(u.unit_id)
                and t is not None
                and t.downstream_reads_12m == 0
            ):
                decision = PruneDecision.RETIRE_ORPHAN_SINK
                reason = (
                    f"Orphan sink: ran {runs_12m}x producing {', '.join(u.outputs_written[:3])}, "
                    "but has 0 downstream SAS consumers and 0 BI/external table reads in 12m."
                )
            else:
                decision = PruneDecision.RETIRE_DEAD
                age_note = f"{days_ago}d ago" if days_ago is not None else "no execution record"
                reason = (
                    f"Dead code: 0 runs in last {self.inactivity_threshold_days}d ({age_note}) "
                    "and 0 active downstream consumers."
                )

            saved = 0.0 if decision == PruneDecision.KEEP_ACTIVE else self.cost_per_unit_usd
            counts[decision] += 1
            total_savings += saved

            verdicts.append(
                PruneUnitVerdict(
                    unit_id=u.unit_id,
                    source_path=u.source_path,
                    wave_index=u.wave_index,
                    decision=decision,
                    reason=reason,
                    last_run_date=lrd_str,
                    days_since_last_run=days_ago,
                    run_count_12m=runs_12m,
                    duplicate_of_unit_id=duplicate_of.get(u.unit_id),
                    protected_by_downstream=prot_list,
                    estimated_cost_saved_usd=saved,
                )
            )

        total = len(plan.units)
        prunable = total - counts[PruneDecision.KEEP_ACTIVE]
        pct = round((prunable / total) * 100.0, 1) if total else 0.0

        return PruneReport(
            project_name=plan.project_name,
            as_of_date=self.as_of_date.isoformat(),
            inactivity_threshold_days=self.inactivity_threshold_days,
            cost_per_unit_usd=self.cost_per_unit_usd,
            total_units=total,
            keep_count=counts[PruneDecision.KEEP_ACTIVE],
            retire_dead_count=counts[PruneDecision.RETIRE_DEAD],
            retire_duplicate_count=counts[PruneDecision.RETIRE_DUPLICATE],
            retire_orphan_count=counts[PruneDecision.RETIRE_ORPHAN_SINK],
            archive_hold_count=counts[PruneDecision.ARCHIVE_REGULATORY_HOLD],
            prunable_percentage=pct,
            estimated_total_savings_usd=round(total_savings, 2),
            verdicts=verdicts,
        )

    @staticmethod
    def build_pruned_wave_plan(plan: WavePlan, report: PruneReport) -> WavePlan:
        """Rebuild a clean topological `WavePlan` containing ONLY `KEEP_ACTIVE` units."""
        keep_ids = {v.unit_id for v in report.verdicts if v.decision == PruneDecision.KEEP_ACTIVE}
        kept_units = [u.model_copy(deep=True) for u in plan.units if u.unit_id in keep_ids]
        return DAGWavePlanner().build_plan(
            project_name=f"{plan.project_name} (pruned)",
            source_platform=plan.source_platform,
            target_platform=plan.target_platform,
            units=kept_units,
        )


def export_prune_csv(report: PruneReport, destination: Path) -> Path:
    """Export business-owner sign-off manifest of all prune/keep decisions as CSV."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        "unit_id",
        "source_path",
        "wave_index",
        "decision",
        "run_count_12m",
        "last_run_date",
        "days_since_last_run",
        "duplicate_of_unit_id",
        "protected_by_downstream",
        "estimated_cost_saved_usd",
        "reason",
    ]
    with destination.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for v in report.verdicts:
            w.writerow(
                {
                    "unit_id": v.unit_id,
                    "source_path": v.source_path,
                    "wave_index": v.wave_index,
                    "decision": v.decision.value,
                    "run_count_12m": v.run_count_12m,
                    "last_run_date": v.last_run_date or "",
                    "days_since_last_run": "" if v.days_since_last_run is None else v.days_since_last_run,
                    "duplicate_of_unit_id": v.duplicate_of_unit_id or "",
                    "protected_by_downstream": ";".join(v.protected_by_downstream),
                    "estimated_cost_saved_usd": f"{v.estimated_cost_saved_usd:.0f}",
                    "reason": v.reason,
                }
            )
    return destination


def generate_prune_html(report: PruneReport, destination: Path) -> Path:
    """Render a standalone, filterable HTML Forensic Pruning & Scope Compression Scorecard."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    badge = {
        PruneDecision.KEEP_ACTIVE: ("#34d399", "rgba(52,211,153,0.14)", "KEEP ACTIVE"),
        PruneDecision.RETIRE_DEAD: ("#fb7185", "rgba(251,113,133,0.14)", "RETIRE DEAD"),
        PruneDecision.RETIRE_DUPLICATE: ("#f59e0b", "rgba(245,158,11,0.14)", "RETIRE DUPLICATE"),
        PruneDecision.RETIRE_ORPHAN_SINK: ("#c084fc", "rgba(192,132,252,0.14)", "RETIRE ORPHAN"),
        PruneDecision.ARCHIVE_REGULATORY_HOLD: ("#38bdf8", "rgba(56,189,248,0.14)", "ARCHIVE HOLD"),
    }

    rows: list[str] = []
    for v in report.verdicts:
        fg, bg, lbl = badge[v.decision]
        rows.append(
            f"<tr class='p-row' data-dec='{html.escape(v.decision.value)}'>"
            f"<td><code>{html.escape(v.unit_id)}</code><div style='font-size:12px;color:#93a6c8'>{html.escape(v.source_path)}</div></td>"
            f"<td><span style='color:{fg};background:{bg};padding:3px 9px;border-radius:999px;font-weight:700;font-size:11px;white-space:nowrap'>{lbl}</span></td>"
            f"<td style='text-align:right'>{v.run_count_12m}</td>"
            f"<td>{html.escape(v.last_run_date or '—')}</td>"
            f"<td style='text-align:right;font-weight:700;color:#34d399'>${v.estimated_cost_saved_usd:,.0f}</td>"
            f"<td style='color:#cdd9ee'>{html.escape(v.reason)}</td>"
            f"</tr>"
        )

    keep_pct = round((report.keep_count / report.total_units) * 100.0, 1) if report.total_units else 0.0
    doc = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>StrataShift Forensic Pruning Scorecard — {html.escape(report.project_name)}</title>
<style>
  body {{ margin:0; font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Inter,sans-serif; background:#0b1120; color:#e6edf7; line-height:1.5; }}
  .wrap {{ max-width:1180px; margin:0 auto; padding:32px 24px 64px; }}
  h1 {{ margin:8px 0 6px; font-size:28px; }}
  .sub {{ color:#93a6c8; font-size:14px; margin-bottom:24px; }}
  .kpis {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(190px,1fr)); gap:12px; margin-bottom:22px; }}
  .kpi {{ background:#111a2e; border:1px solid #233354; border-radius:12px; padding:16px; }}
  .kpi-l {{ font-size:11px; text-transform:uppercase; letter-spacing:0.08em; color:#93a6c8; }}
  .kpi-v {{ font-size:26px; font-weight:800; margin-top:4px; }}
  .bar {{ display:flex; height:26px; border-radius:9px; overflow:hidden; border:1px solid #233354; margin-bottom:22px; }}
  .filters {{ display:flex; gap:8px; flex-wrap:wrap; margin-bottom:14px; }}
  .pill {{ background:#152038; color:#e6edf7; border:1px solid #233354; border-radius:8px; padding:6px 12px; font-size:12.5px; font-weight:700; cursor:pointer; }}
  .pill.active {{ border-color:#38bdf8; color:#38bdf8; background:rgba(56,189,248,0.14); }}
  .card {{ background:#111a2e; border:1px solid #233354; border-radius:14px; overflow-x:auto; }}
  table {{ width:100%; border-collapse:collapse; font-size:13.5px; }}
  th, td {{ padding:12px 14px; text-align:left; border-bottom:1px solid #233354; vertical-align:top; }}
  th {{ font-size:11px; text-transform:uppercase; letter-spacing:0.07em; color:#93a6c8; }}
  tr:last-child td {{ border-bottom:none; }}
  code {{ background:#182442; padding:2px 6px; border-radius:5px; font-size:12.5px; }}
</style>
</head>
<body>
<div class="wrap">
  <span style="color:#34d399;font-size:11px;font-weight:800;letter-spacing:0.1em;text-transform:uppercase">StrataShift v0.5.0 · Kill-Before-Convert Forensic Pruner</span>
  <h1>Estate Scope Compression &amp; Forensic Pruning Scorecard</h1>
  <div class="sub">Project: <strong>{html.escape(report.project_name)}</strong> &middot; As-of {html.escape(report.as_of_date)} &middot; Inactivity threshold: {report.inactivity_threshold_days} days &middot; Est. unit cost: ${report.cost_per_unit_usd:,.0f}</div>

  <div class="kpis">
    <div class="kpi"><div class="kpi-l">Total Scanned</div><div class="kpi-v">{report.total_units}</div></div>
    <div class="kpi"><div class="kpi-l">Keep Active</div><div class="kpi-v" style="color:#34d399">{report.keep_count}</div></div>
    <div class="kpi"><div class="kpi-l">Prunable Scope</div><div class="kpi-v" style="color:#fb7185">{report.prunable_percentage:.1f}%</div></div>
    <div class="kpi"><div class="kpi-l">Est. Day-1 Savings</div><div class="kpi-v" style="color:#38bdf8">${report.estimated_total_savings_usd:,.0f}</div></div>
  </div>

  <div class="bar">
    <div style="width:{keep_pct}%;background:#34d399;color:#052e16;font-weight:800;font-size:12px;display:flex;align-items:center;justify-content:center">Keep {keep_pct}%</div>
    <div style="width:{report.prunable_percentage}%;background:#fb7185;color:#fff;font-weight:800;font-size:12px;display:flex;align-items:center;justify-content:center">Prune / Archive {report.prunable_percentage}%</div>
  </div>

  <div class="filters">
    <button class="pill active" data-f="all">All ({report.total_units})</button>
    <button class="pill" data-f="keep_active">Keep ({report.keep_count})</button>
    <button class="pill" data-f="retire_dead">Dead ({report.retire_dead_count})</button>
    <button class="pill" data-f="retire_duplicate">Duplicates ({report.retire_duplicate_count})</button>
    <button class="pill" data-f="retire_orphan_sink">Orphan Sinks ({report.retire_orphan_count})</button>
    <button class="pill" data-f="archive_regulatory_hold">Regulatory Hold ({report.archive_hold_count})</button>
  </div>

  <div class="card">
    <table>
      <thead><tr><th>Unit / Script</th><th>Verdict</th><th style="text-align:right">Runs (12m)</th><th>Last Run</th><th style="text-align:right">Est. Saved</th><th>Forensic Evidence</th></tr></thead>
      <tbody>{"".join(rows)}</tbody>
    </table>
  </div>
</div>
<script>
  document.querySelectorAll('.pill').forEach(btn => {{
    btn.addEventListener('click', () => {{
      document.querySelectorAll('.pill').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      const f = btn.dataset.f;
      document.querySelectorAll('tr.p-row').forEach(tr => {{
        tr.style.display = (f === 'all' || tr.dataset.dec === f) ? '' : 'none';
      }});
    }});
  }});
</script>
</body>
</html>
"""
    destination.write_text(doc, encoding="utf-8")
    return destination
