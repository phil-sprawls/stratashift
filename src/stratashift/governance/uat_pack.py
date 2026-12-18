"""Process-Owner UAT Sign-Off & Self-Reproducibility Pack (`stratashift uat-pack`).

Solves the two real UAT friction points for business process owners:
1. Scopes parity evidence strictly to *their* scripts, tables, cohort, or owner email
   instead of forcing them to dig through a 5,000-script master migration report.
2. Bundles runnable **Databricks SQL** (`reproduce_in_databricks.sql`) and **CLI scripts**
   (`reproduce_local.ps1` / `reproduce_local.sh`) alongside every certificate so skeptical
   process owners can independently re-run parity on today's data under their own Entra ID
   login and sign off via `uat_signoff.yaml`.
"""

from __future__ import annotations

import html
import uuid
from pathlib import Path
from typing import Any

import yaml

from stratashift.governance.action_engine import LineageActionEngine, OwnershipOverlay
from stratashift.models import (
    MigrationUnit,
    ParityCertificate,
    StatisticalParityCertificate,
    TableRegistryEntry,
    UATCertificateEntry,
    UATPackReport,
)
from stratashift.parity.spark_parity import generate_spark_parity_sql
from stratashift.state import StateStore


def _build_reproduce_databricks_sql(
    *,
    sas_table: str,
    target_table: str,
    key_columns: list[str],
    compare_columns: list[str],
    numeric_columns: list[str],
) -> str:
    keys = key_columns or (compare_columns[:1] if compare_columns else ["id"])
    cols = compare_columns or keys
    bundle = generate_spark_parity_sql(
        legacy_table=sas_table,
        target_table=target_table,
        key_columns=keys,
        compare_columns=cols,
        numeric_columns=numeric_columns,
        redact_key_samples=False,
    )
    return "\n\n".join(
        [
            "-- =============================================================",
            f"-- Independent UAT Parity Verification: {sas_table} vs {target_table}",
            "-- Run in Databricks SQL Editor or a Notebook under your own Entra ID login.",
            "-- =============================================================",
            "-- [Tier 1] Schema & Column Compatibility",
            bundle.tier1_schema_sql.strip(),
            "-- [Tier 2] Volume, Nulls & Numeric Totals",
            bundle.tier2_volume_sql.strip(),
            "-- [Tier 3A] Order-Independent Row Checksum (BIT_XOR(XXHASH64(*)))",
            bundle.tier3_checksum_sql.strip(),
            "-- [Tier 3B] Top Row-Level Discrepancies (0 rows = 100% Exact Parity)",
            bundle.tier3_row_diff_sql.strip(),
        ]
    )


def _lookup_table_meta(
    dataset_name: str,
    entries_by_full: dict[str, TableRegistryEntry],
    entries_by_short: dict[str, TableRegistryEntry],
    *,
    default_catalog: str,
) -> tuple[str, str, str, str, str]:
    """Return `(sas_hydrated_tbl, target_tbl, routing_view, cohort, owner)`."""
    norm = dataset_name.strip().lower()
    short = norm.split(".")[-1]
    reg = entries_by_full.get(norm) or entries_by_short.get(short)
    if reg is not None:
        return (
            reg.sas_hydrated_table,
            reg.databricks_target_table,
            reg.routing_view_name,
            reg.cohort or "unassigned",
            reg.owner or "",
        )
    return (
        f"{default_catalog}.sas_hydrated.{short}",
        f"{default_catalog}.silver_curated.{short}",
        f"{default_catalog}.mig_routing.{short}",
        "unassigned",
        "",
    )


def _dedup_latest_det_certs(certs: list[ParityCertificate]) -> list[ParityCertificate]:
    """Keep the most recent certificate per `(unit_id, short_dataset_name)`."""
    ordered = sorted(certs, key=lambda c: (c.verified_at, 1 if c.passed else 0), reverse=True)
    seen: set[tuple[str, str]] = set()
    kept: list[ParityCertificate] = []
    for c in ordered:
        key = (c.unit_id.lower(), c.dataset_name.split(".")[-1].lower())
        if key in seen:
            continue
        seen.add(key)
        kept.append(c)
    return kept


def _dedup_latest_stat_certs(certs: list[StatisticalParityCertificate]) -> list[StatisticalParityCertificate]:
    ordered = sorted(certs, key=lambda c: (c.verified_at, 1 if c.passed else 0), reverse=True)
    seen: set[tuple[str, str]] = set()
    kept: list[StatisticalParityCertificate] = []
    for c in ordered:
        key = (c.unit_id.lower(), c.dataset_name.split(".")[-1].lower())
        if key in seen:
            continue
        seen.add(key)
        kept.append(c)
    return kept


def _render_uat_html(report: UATPackReport) -> str:
    esc = html.escape

    cards_html: list[str] = []
    for idx, e in enumerate(report.entries, start=1):
        status_cls = "pass" if e.passed else "fail"
        status_lbl = "PASS (100% CERTIFIED)" if (e.passed and e.overall_score >= 0.999999) else ("PASS (WAIVED)" if e.passed else "DRIFT DETECTED")
        kind_badge = "TIER-C STATISTICAL" if e.kind == "statistical" else "EXACT CELL PARITY"

        # Column profiles table (deterministic certs)
        profile_block = ""
        if e.column_profiles:
            prows = "".join(
                f"<tr>"
                f"<td><code>{esc(str(p.get('column', '')))}</code></td>"
                f"<td>{esc(str(p.get('legacy_dtype', '')))} / {esc(str(p.get('target_dtype', '')))}</td>"
                f"<td>{esc(str(p.get('legacy_nulls', 0)))} / {esc(str(p.get('target_nulls', 0)))}</td>"
                f"<td>{esc(str(p.get('legacy_sum') if p.get('legacy_sum') is not None else '—'))} / {esc(str(p.get('target_sum') if p.get('target_sum') is not None else '—'))}</td>"
                f"<td>{esc(str(p.get('legacy_min') or '—'))} .. {esc(str(p.get('legacy_max') or '—'))}</td>"
                f"<td><span class='badge badge-{'pass' if p.get('passed') else 'fail'}'>{'OK' if p.get('passed') else 'DIFF'}</span> {esc(str(p.get('note', '')))}</td>"
                f"</tr>"
                for p in e.column_profiles
            )
            profile_block = (
                "<h4>Column-by-Column Reconciliation (SAS vs. Databricks)</h4>"
                "<table><thead><tr><th>Column</th><th>Types (SAS/DBX)</th><th>Nulls (SAS/DBX)</th>"
                "<th>Sum (SAS/DBX)</th><th>Range</th><th>Check</th></tr></thead>"
                f"<tbody>{prows}</tbody></table>"
            )

        # Tier-C Statistical metrics table
        stat_block = ""
        if e.stat_metrics:
            srows = "".join(
                f"<tr>"
                f"<td><code>{esc(str(m.get('column', '')))}</code></td>"
                f"<td><code>{esc(str(m.get('metric_kind', '')))}</code></td>"
                f"<td>{m.get('statistic', 0):.6f}</td>"
                f"<td>{m.get('threshold', 0):.6f}</td>"
                f"<td><span class='badge badge-{'pass' if m.get('passed') else 'fail'}'>{'PASS' if m.get('passed') else 'FAIL'}</span></td>"
                f"<td>{esc(str(m.get('note', '')))}</td>"
                f"</tr>"
                for m in e.stat_metrics
            )
            stat_block = (
                f"<h4>Tier-C Statistical Equivalence Gates ({esc(e.proc_family or 'STAT')})</h4>"
                "<table><thead><tr><th>Column</th><th>Metric</th><th>Observed</th><th>Threshold</th><th>Status</th><th>Details</th></tr></thead>"
                f"<tbody>{srows}</tbody></table>"
            )

        waiver_block = ""
        if e.waivers:
            wrows = "".join(
                f"<li><code>{esc(str(w.get('waiver_id', '')))}</code> ({esc(str(w.get('column') or '*'))}): "
                f"{esc(str(w.get('reason', '')))} — Approved by <strong>{esc(str(w.get('approver', '')))}</strong> "
                f"({esc(str(w.get('ticket_id') or 'no ticket'))})</li>"
                for w in e.waivers
            )
            waiver_block = f"<div class='waiver-box'><strong>Signed Fix-Forward Waivers Applied:</strong><ul>{wrows}</ul></div>"

        sql_id = f"sql_{idx}"
        cli_id = f"cli_{idx}"
        cards_html.append(
            f"<div class='cert-card' data-status='{status_cls}' data-search='{esc((e.dataset_name + ' ' + e.unit_id + ' ' + e.cohort + ' ' + e.owner).lower())}'>"
            "<div class='cert-head'>"
            "<div>"
            f"<div class='cert-title'><code>{esc(e.dataset_name)}</code> <span class='sub-tag'>{kind_badge}</span></div>"
            f"<div class='cert-meta'>Unit: <code>{esc(e.unit_id)}</code> &middot; Cohort: <strong>{esc(e.cohort)}</strong> &middot; "
            f"Owner: <code>{esc(e.owner or 'unassigned')}</code> &middot; Cert ID: <code>{esc(e.certificate_id)}</code></div>"
            "</div>"
            f"<div class='cert-right'><span class='badge badge-{status_cls}'>{status_lbl}</span>"
            f"<div class='score'>{e.overall_score * 100:.2f}%</div></div>"
            "</div>"
            "<div class='tbl-bar'>"
            f"<div><span>Legacy SAS Source:</span> <code>{esc(e.sas_source_table)}</code></div>"
            f"<div><span>Databricks Target:</span> <code>{esc(e.databricks_target_table)}</code></div>"
            f"<div><span>Rows (SAS / DBX):</span> <strong>{e.legacy_row_count:,} / {e.target_row_count:,}</strong> &middot; "
            f"Mismatched Cells: <strong>{e.mismatched_cell_count}</strong> &middot; Waived: <strong>{e.waived_cell_count}</strong></div>"
            "</div>"
            f"<div class='diag'>{esc(e.diagnostic_summary)}</div>"
            f"{profile_block}{stat_block}{waiver_block}"
            "<div class='repro-box'>"
            "<div class='repro-head'>"
            "<strong>Independently Reproduce This Parity Check Yourself</strong>"
            "<div class='btn-row'>"
            f"<button class='btn' onclick=\"copyBlock('{sql_id}', this)\">Copy Databricks SQL</button>"
            f"<button class='btn btn-alt' onclick=\"copyBlock('{cli_id}', this)\">Copy Local CLI Command</button>"
            "</div></div>"
            f"<pre id='{cli_id}' class='cmd-pre'>{esc(e.reproduce_cli_cmd)}</pre>"
            f"<details><summary>Inspect Runnable Databricks SQL (runs under your Entra ID login)</summary>"
            f"<pre id='{sql_id}' class='sql-pre'>{esc(e.reproduce_databricks_sql)}</pre></details>"
            "</div>"
            f"<div class='seal-line'>SHA-256 Certificate Seal: <code>{esc(e.certificate_sha256 or 'unsealed')}</code></div>"
            "</div>"
        )

    body_cards = "\n".join(cards_html) if cards_html else (
        "<div class='cert-card'><p style='margin:0;color:#94a3b8'>No parity certificates matched this UAT filter scope.</p></div>"
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>StrataShift UAT Sign-Off &amp; Reproducibility Pack — {esc(report.project_name)}</title>
<style>
  :root {{ --bg:#080e1c; --card:#101a30; --soft:#15223d; --line:#223458; --fg:#f1f5f9; --muted:#94a3b8; --blue:#38bdf8; --green:#34d399; --red:#fb7185; --amber:#fbbf24; }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; padding:28px 22px 64px; font-family:system-ui,-apple-system,Segoe UI,Inter,sans-serif; background:var(--bg); color:var(--fg); line-height:1.45; }}
  .wrap {{ max-width:1160px; margin:0 auto; }}
  .hero {{ background:linear-gradient(135deg,#0f172a,#1e293b 65%,#172554); border:1px solid #334155; border-radius:16px; padding:24px 28px; display:flex; justify-content:space-between; align-items:flex-start; flex-wrap:wrap; gap:14px; }}
  .eyebrow {{ color:var(--blue); font-size:11px; font-weight:800; letter-spacing:0.12em; text-transform:uppercase; }}
  h1 {{ margin:4px 0 6px; font-size:26px; }}
  h4 {{ margin:14px 0 6px; font-size:13px; color:#cbd5e1; }}
  .sub {{ color:#cbd5e1; font-size:13.5px; }}
  .kpis {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(160px,1fr)); gap:12px; margin:18px 0 22px; }}
  .kpi {{ background:var(--card); border:1px solid var(--line); border-radius:12px; padding:14px 16px; }}
  .kpi-l {{ font-size:11px; color:var(--muted); text-transform:uppercase; letter-spacing:0.07em; font-weight:700; }}
  .kpi-v {{ font-size:24px; font-weight:800; margin-top:4px; }}
  .toolbar {{ display:flex; gap:10px; flex-wrap:wrap; margin-bottom:16px; align-items:center; }}
  .search {{ flex:1; min-width:220px; background:var(--card); border:1px solid var(--line); border-radius:10px; padding:9px 14px; color:var(--fg); font-size:13.5px; }}
  .pill {{ background:var(--card); border:1px solid var(--line); color:#cbd5e1; border-radius:999px; padding:7px 14px; font-size:12px; font-weight:700; cursor:pointer; }}
  .pill.active {{ background:rgba(56,189,248,0.16); border-color:var(--blue); color:var(--blue); }}
  .cert-card {{ background:var(--card); border:1px solid var(--line); border-radius:14px; padding:18px 20px; margin-bottom:18px; }}
  .cert-head {{ display:flex; justify-content:space-between; align-items:flex-start; flex-wrap:wrap; gap:10px; }}
  .cert-title {{ font-size:17px; font-weight:700; }}
  .sub-tag {{ font-size:10.5px; font-weight:800; color:var(--blue); background:rgba(56,189,248,0.12); padding:2px 8px; border-radius:999px; margin-left:6px; vertical-align:middle; }}
  .cert-meta {{ font-size:12.5px; color:var(--muted); margin-top:4px; }}
  .cert-right {{ text-align:right; }}
  .score {{ font-size:20px; font-weight:800; margin-top:4px; color:var(--blue); }}
  .tbl-bar {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(240px,1fr)); gap:8px 14px; background:var(--soft); border:1px solid var(--line); border-radius:10px; padding:10px 14px; margin-top:12px; font-size:12.5px; }}
  .tbl-bar span {{ color:var(--muted); }}
  .diag {{ margin-top:10px; font-size:12.5px; color:#cbd5e1; }}
  table {{ width:100%; border-collapse:collapse; font-size:12px; margin-top:6px; background:#0b1325; border:1px solid var(--line); border-radius:8px; overflow:hidden; }}
  th {{ text-align:left; background:#16233e; color:var(--muted); padding:7px 9px; font-size:11px; text-transform:uppercase; }}
  td {{ padding:7px 9px; border-top:1px solid var(--line); }}
  code {{ font-family:ui-monospace,SFMono-Regular,Consolas,monospace; color:#7dd3fc; font-size:12px; }}
  .badge {{ display:inline-block; padding:3px 9px; border-radius:999px; font-size:11px; font-weight:800; }}
  .badge-pass {{ background:rgba(52,211,153,0.16); color:var(--green); }}
  .badge-fail {{ background:rgba(251,113,133,0.16); color:var(--red); }}
  .waiver-box {{ margin-top:12px; background:rgba(251,191,36,0.08); border:1px solid rgba(251,191,36,0.35); border-radius:10px; padding:10px 14px; font-size:12.5px; color:#fde68a; }}
  .waiver-box ul {{ margin:6px 0 0 18px; padding:0; }}
  .repro-box {{ margin-top:14px; background:#0a1122; border:1px solid #2b416c; border-radius:10px; padding:12px 14px; }}
  .repro-head {{ display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; margin-bottom:8px; font-size:13px; }}
  .btn-row {{ display:flex; gap:8px; flex-wrap:wrap; }}
  .btn {{ background:#0284c7; color:#fff; border:none; border-radius:8px; padding:6px 12px; font-size:12px; font-weight:700; cursor:pointer; }}
  .btn:hover {{ background:#0369a1; }}
  .btn-alt {{ background:#334155; }}
  .btn-alt:hover {{ background:#475569; }}
  .cmd-pre, .sql-pre {{ margin:6px 0 0; padding:10px 12px; background:#050a14; border:1px solid #1e293b; border-radius:8px; font-size:11.5px; color:#e2e8f0; overflow-x:auto; white-space:pre-wrap; word-break:break-word; }}
  details {{ margin-top:8px; font-size:12px; color:var(--blue); cursor:pointer; }}
  .seal-line {{ margin-top:10px; font-size:11.5px; color:var(--muted); }}
  @media print {{ body {{ background:#fff; color:#111; }} .hero, .kpi, .cert-card, .tbl-bar, .repro-box {{ background:#fff; border-color:#ccc; color:#111; }} .btn-row, .toolbar {{ display:none; }} code {{ color:#0369a1; }} }}
</style>
</head>
<body>
<div class="wrap">
  <div class="hero">
    <div>
      <div class="eyebrow">StrataShift Process-Owner UAT Portal &middot; Self-Reproducible Parity Proof</div>
      <h1>UAT Sign-Off &amp; Verification Pack</h1>
      <div class="sub">
        Project: <strong>{esc(report.project_name)}</strong> &middot;
        Scope: <code>{esc(report.scope_label)}</code> &middot;
        Pack ID: <code>{esc(report.pack_id)}</code> &middot;
        Generated: {esc(report.generated_at.isoformat())}
      </div>
    </div>
    <div style="font-size:12.5px;color:#cbd5e1;text-align:right">
      Companion files in this folder:<br/>
      <code>reproduce_in_databricks.sql</code> &middot; <code>reproduce_local.ps1</code> &middot; <code>uat_signoff.yaml</code>
    </div>
  </div>

  <div class="kpis">
    <div class="kpi"><div class="kpi-l">Certificates in Scope</div><div class="kpi-v" style="color:var(--blue)">{report.total_certificates}</div></div>
    <div class="kpi"><div class="kpi-l">Passed Parity</div><div class="kpi-v" style="color:var(--green)">{report.passed_certificates}</div></div>
    <div class="kpi"><div class="kpi-l">Drift / Action Needed</div><div class="kpi-v" style="color:var(--red)">{report.failed_certificates}</div></div>
    <div class="kpi"><div class="kpi-l">With Signed Waivers</div><div class="kpi-v" style="color:var(--amber)">{report.waived_certificates}</div></div>
    <div class="kpi"><div class="kpi-l">Tier-C Statistical</div><div class="kpi-v" style="color:#c084fc">{report.statistical_certificates}</div></div>
  </div>

  <div class="toolbar">
    <input id="uatSearch" class="search" type="text" placeholder="Filter by table, script unit, cohort, or owner..." />
    <button class="pill active" data-f="all">All ({report.total_certificates})</button>
    <button class="pill" data-f="pass">Passed ({report.passed_certificates})</button>
    <button class="pill" data-f="fail">Drift ({report.failed_certificates})</button>
  </div>

  {body_cards}
</div>

<script>
function copyBlock(id, btn) {{
  const el = document.getElementById(id);
  if (!el) return;
  const txt = el.innerText;
  if (navigator.clipboard && navigator.clipboard.writeText) {{
    navigator.clipboard.writeText(txt).then(() => {{
      const orig = btn.textContent;
      btn.textContent = 'Copied!';
      setTimeout(() => btn.textContent = orig, 1500);
    }});
  }}
}}

let activeFilter = 'all';
function applyFilter() {{
  const q = (document.getElementById('uatSearch').value || '').toLowerCase();
  document.querySelectorAll('.cert-card').forEach(card => {{
    const st = card.dataset.status || 'all';
    const hay = card.dataset.search || '';
    const ok = (activeFilter === 'all' || st === activeFilter) && (!q || hay.includes(q));
    card.style.display = ok ? '' : 'none';
  }});
}}
document.getElementById('uatSearch').addEventListener('input', applyFilter);
document.querySelectorAll('.pill').forEach(p => {{
  p.addEventListener('click', () => {{
    document.querySelectorAll('.pill').forEach(x => x.classList.remove('active'));
    p.classList.add('active');
    activeFilter = p.dataset.f;
    applyFilter();
  }});
}});
</script>
</body>
</html>
"""


def generate_uat_pack(
    state: StateStore,
    *,
    output_dir: Path,
    ownership: OwnershipOverlay | None = None,
    owner_filter: str | None = None,
    cohort_filter: str | None = None,
    unit_filter: str | None = None,
    table_filter: str | None = None,
    project_name: str | None = None,
    default_catalog: str = "enterprise_migration",
    baselines_dir: str = "./baselines",
    outputs_dir: str = "./outputs",
    waivers_file: str | None = None,
) -> UATPackReport:
    """Build a self-contained, owner-scoped UAT Sign-Off & Self-Reproducibility Pack."""
    out_root = Path(output_dir)
    out_root.mkdir(parents=True, exist_ok=True)

    plan = state.load_wave_plan()
    eff_project = project_name or (plan.project_name if plan else "enterprise-migration")
    units_by_id: dict[str, MigrationUnit] = {u.unit_id: u for u in state.list_units()}
    reg_entries = state.list_table_entries()
    entries_by_full = {e.legacy_name.strip().lower(): e for e in reg_entries}
    entries_by_short = {e.legacy_name.strip().lower().split(".")[-1]: e for e in reg_entries}
    resolver = LineageActionEngine(ownership=ownership) if ownership is not None else None

    def _resolve_cohort_owner(unit_id: str, ds_name: str) -> tuple[str, str, str, str, str]:
        sas_t, dbx_t, rview, cohort, owner = _lookup_table_meta(
            ds_name, entries_by_full, entries_by_short, default_catalog=default_catalog
        )
        if resolver is not None and unit_id in units_by_id:
            coh_obj = resolver.resolve_cohort(units_by_id[unit_id])
            if cohort == "unassigned":
                cohort = coh_obj.name
            if not owner:
                owner = coh_obj.business_owner or coh_obj.tech_owner
        return sas_t, dbx_t, rview, cohort, owner

    def _matches_scope(unit_id: str, ds_name: str, cohort: str, owner: str) -> bool:
        if owner_filter and owner_filter.strip().lower() not in owner.lower():
            return False
        if cohort_filter and cohort_filter.strip().lower() != cohort.lower():
            return False
        if unit_filter and unit_filter.strip().lower() not in unit_id.lower():
            return False
        return not (table_filter and table_filter.strip().lower() not in ds_name.lower())

    uat_entries: list[UATCertificateEntry] = []

    # 1. Latest deterministic parity certificates
    for cert in _dedup_latest_det_certs(state.list_certificates()):
        sas_t, dbx_t, rview, cohort, owner = _resolve_cohort_owner(cert.unit_id, cert.dataset_name)
        if not _matches_scope(cert.unit_id, cert.dataset_name, cohort, owner):
            continue

        compare_cols = [c.column for c in cert.column_diffs]
        num_cols = [c.column for c in cert.column_diffs if c.legacy_dtype == "numeric"]
        sql_script = _build_reproduce_databricks_sql(
            sas_table=sas_t,
            target_table=dbx_t,
            key_columns=cert.key_columns,
            compare_columns=compare_cols,
            numeric_columns=num_cols,
        )
        short = cert.dataset_name.split(".")[-1].lower()
        keys_flag = f" --keys {','.join(cert.key_columns)}" if cert.key_columns else ""
        waiv_flag = f" --waivers {waivers_file}" if waivers_file else ""
        cli_cmd = (
            f"stratashift verify {baselines_dir}/{short}.csv {outputs_dir}/{short}.csv"
            f"{keys_flag}{waiv_flag}"
        )

        uat_entries.append(
            UATCertificateEntry(
                kind="deterministic",
                certificate_id=cert.certificate_id,
                unit_id=cert.unit_id,
                dataset_name=cert.dataset_name,
                cohort=cohort,
                owner=owner,
                passed=cert.passed,
                overall_score=cert.overall_score,
                verified_at=cert.verified_at,
                legacy_row_count=cert.legacy_row_count,
                target_row_count=cert.target_row_count,
                mismatched_cell_count=cert.mismatched_cell_count,
                waived_cell_count=cert.waived_cell_count,
                sas_source_table=sas_t,
                databricks_target_table=dbx_t,
                routing_view_name=rview,
                key_columns=list(cert.key_columns),
                compare_columns=compare_cols,
                numeric_columns=num_cols,
                certificate_sha256=cert.certificate_sha256,
                diagnostic_summary=cert.diagnostic_summary,
                reproduce_databricks_sql=sql_script,
                reproduce_cli_cmd=cli_cmd,
                column_profiles=[c.model_dump(mode="json") for c in cert.column_diffs],
                waivers=[w.model_dump(mode="json") for w in cert.applied_waivers],
                diff_samples=[d.model_dump(mode="json") for d in cert.diff_samples],
            )
        )

    # 2. Latest Tier-C statistical parity certificates
    for scert in _dedup_latest_stat_certs(state.list_stat_certificates()):
        sas_t, dbx_t, rview, cohort, owner = _resolve_cohort_owner(scert.unit_id, scert.dataset_name)
        if not _matches_scope(scert.unit_id, scert.dataset_name, cohort, owner):
            continue

        short = scert.dataset_name.split(".")[-1].lower()
        cols_flag = f" --columns {','.join(scert.columns_evaluated)}" if scert.columns_evaluated else ""
        cli_cmd = (
            f'stratashift verify-stat {baselines_dir}/{short}.csv {outputs_dir}/{short}.csv '
            f'--proc-family "{scert.proc_family}"{cols_flag}'
        )
        sql_script = (
            f"-- Tier-C Statistical Parity Summary Check ({scert.proc_family})\n"
            f"-- Compare percentile distributions for `{scert.dataset_name}` in Databricks SQL:\n"
            f"SELECT 'SAS_HYDRATED' AS src, COUNT(*) AS n_rows FROM {sas_t}\n"
            f"UNION ALL\n"
            f"SELECT 'DATABRICKS' AS src, COUNT(*) AS n_rows FROM {dbx_t};"
        )
        uat_entries.append(
            UATCertificateEntry(
                kind="statistical",
                certificate_id=scert.certificate_id,
                unit_id=scert.unit_id,
                dataset_name=scert.dataset_name,
                proc_family=scert.proc_family,
                cohort=cohort,
                owner=owner,
                passed=scert.passed,
                overall_score=scert.overall_score,
                verified_at=scert.verified_at,
                legacy_row_count=scert.legacy_row_count,
                target_row_count=scert.target_row_count,
                sas_source_table=sas_t,
                databricks_target_table=dbx_t,
                routing_view_name=rview,
                compare_columns=list(scert.columns_evaluated),
                numeric_columns=list(scert.columns_evaluated),
                certificate_sha256=scert.certificate_sha256,
                diagnostic_summary=scert.diagnostic_summary,
                reproduce_databricks_sql=sql_script,
                reproduce_cli_cmd=cli_cmd,
                stat_metrics=[m.model_dump(mode="json") for m in scert.metrics],
            )
        )

    scope_parts: list[str] = []
    if owner_filter:
        scope_parts.append(f"owner={owner_filter}")
    if cohort_filter:
        scope_parts.append(f"cohort={cohort_filter}")
    if unit_filter:
        scope_parts.append(f"unit={unit_filter}")
    if table_filter:
        scope_parts.append(f"table={table_filter}")
    scope_label = ", ".join(scope_parts) if scope_parts else "all"

    report = UATPackReport(
        pack_id=f"uat_{uuid.uuid4().hex[:10]}",
        project_name=eff_project,
        scope_label=scope_label,
        total_certificates=len(uat_entries),
        passed_certificates=sum(1 for e in uat_entries if e.passed),
        failed_certificates=sum(1 for e in uat_entries if not e.passed),
        waived_certificates=sum(1 for e in uat_entries if e.waivers),
        statistical_certificates=sum(1 for e in uat_entries if e.kind == "statistical"),
        entries=uat_entries,
    )

    html_path = out_root / "uat_signoff_report.html"
    sql_path = out_root / "reproduce_in_databricks.sql"
    ps1_path = out_root / "reproduce_local.ps1"
    sh_path = out_root / "reproduce_local.sh"
    signoff_path = out_root / "uat_signoff.yaml"
    json_path = out_root / "uat_pack.json"

    html_path.write_text(_render_uat_html(report), encoding="utf-8")

    sql_blocks = [
        f"-- StrataShift UAT Self-Reproducibility SQL Pack ({report.pack_id})\n"
        f"-- Project: {eff_project} | Scope: {scope_label}\n"
    ] + [e.reproduce_databricks_sql for e in uat_entries]
    sql_path.write_text("\n\n".join(sql_blocks) + "\n", encoding="utf-8")

    ps1_lines = [
        f"# StrataShift UAT Local Reproduction Script (PowerShell) — {eff_project} ({scope_label})",
        "$ErrorActionPreference = 'Stop'",
        "",
    ] + [f"Write-Host 'Reproducing {e.dataset_name} ({e.certificate_id})...'\n{e.reproduce_cli_cmd}" for e in uat_entries]
    ps1_path.write_text("\n".join(ps1_lines) + "\n", encoding="utf-8")

    sh_lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        f"# StrataShift UAT Local Reproduction Script — {eff_project} ({scope_label})",
        "",
    ] + [f"echo 'Reproducing {e.dataset_name} ({e.certificate_id})...'\n{e.reproduce_cli_cmd}" for e in uat_entries]
    sh_path.write_text("\n".join(sh_lines) + "\n", encoding="utf-8")

    signoff_doc: dict[str, Any] = {
        "uat_pack_id": report.pack_id,
        "project_name": eff_project,
        "scope": scope_label,
        "approved_by": "",
        "approver_role": "SAS Process Owner",
        "uat_date": "",
        "decision": "PENDING",  # Set to APPROVED or REJECTED
        "comments": "",
        "verified_certificates": [
            {
                "certificate_id": e.certificate_id,
                "unit_id": e.unit_id,
                "dataset_name": e.dataset_name,
                "kind": e.kind,
                "passed": e.passed,
                "overall_score": e.overall_score,
                "certificate_sha256": e.certificate_sha256,
                "owner_reproduced": False,
            }
            for e in uat_entries
        ],
    }
    signoff_path.write_text(yaml.safe_dump(signoff_doc, sort_keys=False), encoding="utf-8")

    report.artifacts = {
        "html": str(html_path),
        "sql": str(sql_path),
        "ps1": str(ps1_path),
        "sh": str(sh_path),
        "signoff_yaml": str(signoff_path),
        "json": str(json_path),
    }
    json_path.write_text(report.model_dump_json(indent=2), encoding="utf-8")
    return report
