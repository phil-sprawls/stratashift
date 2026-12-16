"""Generates executive Markdown and standalone HTML Migration & Parity Scorecards."""

from __future__ import annotations

import html
from collections import Counter
from pathlib import Path

from stratashift.models import (
    MigrationDisposition,
    MigrationMetrics,
    ParityCertificate,
    UnitStatus,
    WavePlan,
)
from stratashift.state import StateStore


class ReportGenerator:
    """Renders auditable executive scorecards from the StrataShift SQLite state store."""

    def __init__(self, state: StateStore) -> None:
        self.state = state

    @staticmethod
    def _partition_certificates(
        certs: list[ParityCertificate],
    ) -> tuple[list[ParityCertificate], list[ParityCertificate]]:
        """Split certificates into `(final_verdicts, historical_attempts)` by latest timestamp per dataset."""
        # If a unit has a verified `(library_module)` cert, treat earlier unit-name error placeholders as history
        verified_library_units = {
            c.unit_id for c in certs if c.passed and c.dataset_name == "(library_module)"
        }
        grouped: dict[tuple[str, str], list[ParityCertificate]] = {}
        for cert in certs:
            short_ds = cert.dataset_name.split(".")[-1].strip().lower()
            if cert.unit_id in verified_library_units and short_ds == cert.unit_id.lower():
                short_ds = "(library_module)"
            grouped.setdefault((cert.unit_id, short_ds), []).append(cert)

        finals: list[ParityCertificate] = []
        history: list[ParityCertificate] = []
        for key in sorted(grouped.keys()):
            bucket = sorted(
                grouped[key],
                key=lambda c: (c.verified_at, 1 if c.passed else 0, c.overall_score),
            )
            finals.append(bucket[-1])
            history.extend(bucket[:-1])
        return finals, history

    def generate_markdown(self, destination: Path) -> Path:
        plan = self.state.load_wave_plan()
        metrics = self.state.load_metrics()
        units = self.state.list_units()
        certs = self.state.list_certificates()

        lines: list[str] = []
        title = plan.project_name if plan else "StrataShift Migration"
        lines.append(f"# StrataShift Migration & Parity Proof Report — `{title}`\n")

        if metrics:
            lines.append("## Executive KPIs\n")
            lines.append("| Metric | Value |")
            lines.append("| :--- | :--- |")
            lines.append(f"| **Run ID** | `{metrics.run_id}` |")
            lines.append(f"| **Parity Pass Rate** | **{metrics.parity_pass_rate * 100:.1f}%** ({metrics.units_verified}/{metrics.total_units} units) |")
            lines.append(f"| **Autonomous Resolution Rate** | **{metrics.autonomy_rate * 100:.1f}%** |")
            lines.append(f"| **First-Pass Autonomous / Hydrogen Repaired / Neon Escalated** | {metrics.units_autonomous_first_pass} / {metrics.units_repaired_by_hydrogen} / {metrics.units_resolved_by_neon} |")
            lines.append(f"| **Total Wall-Clock Duration** | {metrics.total_duration_seconds:.2f}s ({metrics.mean_seconds_per_unit:.2f}s/unit) |")
            lines.append(f"| **Neon Orchestrator Calls / Tokens** | {metrics.neon_calls} calls ({metrics.neon_input_tokens:,} in / {metrics.neon_output_tokens:,} out) |")
            lines.append(f"| **Hydrogen Swarm Calls / Tokens** | {metrics.hydrogen_calls} calls ({metrics.hydrogen_input_tokens:,} in / {metrics.hydrogen_output_tokens:,} out) |")
            lines.append(f"| **Estimated AI Spend** | ${metrics.estimated_cost_usd:.4f} |")
            lines.append("")

        lines.append("## Wave Execution & Unit Status\n")
        lines.append("| Wave | Unit ID | Source | Status | Complexity | Hazards | Attempts | Neon Esc. |")
        lines.append("| :---: | :--- | :--- | :--- | :---: | :---: | :---: | :---: |")
        for u in units:
            badge = "PASS" if u.status == UnitStatus.PARITY_VERIFIED else u.status.value.upper()
            lines.append(
                f"| {u.wave_index} | `{u.unit_id}` | `{u.source_path}` | **{badge}** | "
                f"{u.complexity_score:.1f} | {len(u.hazards)} | {u.attempts} | {u.neon_escalations} |"
            )
        lines.append("")

        final_certs, prior_certs = self._partition_certificates(certs)

        lines.append("## Final Cryptographic Parity Certificates\n")
        lines.append("| Unit | Dataset | Verdict | Score | Legacy Rows | Target Rows | Mismatched Cells | Target SHA-256 |")
        lines.append("| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :--- |")
        for c in final_certs:
            verdict = "PROVEN" if c.passed else "FAILED"
            sha_short = c.target_checksum_sha256[:12] if c.target_checksum_sha256 else "—"
            lines.append(
                f"| `{c.unit_id}` | `{c.dataset_name}` | **{verdict}** | {c.overall_score * 100:.2f}% | "
                f"{c.legacy_row_count} | {c.target_row_count} | {c.mismatched_cell_count} | `{sha_short}` |"
            )
        lines.append("")

        if prior_certs:
            lines.append(f"## Verification Attempt Audit Log ({len(prior_certs)} prior attempt(s))\n")
            lines.append("| Unit | Dataset | Verdict | Score | Mismatched Cells | Diagnostic Summary |")
            lines.append("| :--- | :--- | :---: | :---: | :---: | :--- |")
            for c in prior_certs:
                verdict = "PROVEN" if c.passed else "FAILED"
                lines.append(
                    f"| `{c.unit_id}` | `{c.dataset_name}` | {verdict} | {c.overall_score * 100:.2f}% | "
                    f"{c.mismatched_cell_count} | {c.diagnostic_summary} |"
                )
            lines.append("")

        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text("\n".join(lines), encoding="utf-8")
        return destination

    def generate_html(self, destination: Path) -> Path:
        plan: WavePlan | None = self.state.load_wave_plan()
        metrics: MigrationMetrics | None = self.state.load_metrics()
        units = self.state.list_units()
        certs: list[ParityCertificate] = self.state.list_certificates()

        project_name = html.escape(plan.project_name if plan else "StrataShift Migration")
        parity_pct = f"{(metrics.parity_pass_rate * 100):.1f}%" if metrics else "—"
        autonomy_pct = f"{(metrics.autonomy_rate * 100):.1f}%" if metrics else "—"
        duration_str = f"{metrics.total_duration_seconds:.2f}s" if metrics else "—"
        cost_str = f"${metrics.estimated_cost_usd:.4f}" if metrics else "—"

        unit_rows_html = []
        for u in units:
            ok = u.status == UnitStatus.PARITY_VERIFIED
            cls = "badge-pass" if ok else "badge-fail"
            hazards_list = ", ".join(h.code for h in u.hazards) or "None"
            unit_rows_html.append(
                f"<tr>"
                f"<td>Wave {u.wave_index}</td>"
                f"<td><code>{html.escape(u.unit_id)}</code></td>"
                f"<td><code>{html.escape(u.source_path)}</code></td>"
                f"<td><span class='badge {cls}'>{html.escape(u.status.value)}</span></td>"
                f"<td>{u.complexity_score:.1f}</td>"
                f"<td>{html.escape(hazards_list)}</td>"
                f"<td>{u.attempts}</td>"
                f"<td>{u.neon_escalations}</td>"
                f"</tr>"
            )

        final_certs, prior_certs = self._partition_certificates(certs)

        def _render_cert_rows(items: list[ParityCertificate]) -> list[str]:
            out: list[str] = []
            for c in items:
                cls = "badge-pass" if c.passed else "badge-fail"
                verdict = "PARITY PROVEN" if c.passed else "MISMATCH"
                out.append(
                    f"<tr>"
                    f"<td><code>{html.escape(c.unit_id)}</code></td>"
                    f"<td><code>{html.escape(c.dataset_name)}</code></td>"
                    f"<td><span class='badge {cls}'>{verdict}</span></td>"
                    f"<td>{c.overall_score * 100:.2f}%</td>"
                    f"<td>{c.legacy_row_count} / {c.target_row_count}</td>"
                    f"<td>{c.mismatched_cell_count}</td>"
                    f"<td><code>{html.escape(c.certificate_sha256[:16] or '—')}</code></td>"
                    f"<td>{html.escape(c.diagnostic_summary)}</td>"
                    f"</tr>"
                )
            return out

        cert_rows_html = _render_cert_rows(final_certs)
        prior_rows_html = _render_cert_rows(prior_certs)
        audit_log_html = (
            f"""
    <details style="margin-top:24px;">
      <summary style="cursor:pointer;color:var(--muted);font-weight:600;padding:8px 0;">
        Verification Attempt Audit Log ({len(prior_certs)} prior attempt(s))
      </summary>
      <table style="margin-top:10px;">
        <thead>
          <tr>
            <th>Unit</th><th>Dataset</th><th>Verdict</th><th>Score</th>
            <th>Rows (Leg/Tgt)</th><th>Bad Cells</th><th>Cert SHA-256</th><th>Diagnostic Summary</th>
          </tr>
        </thead>
        <tbody>
          {"".join(prior_rows_html)}
        </tbody>
      </table>
    </details>"""
            if prior_certs
            else ""
        )

        doc = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>StrataShift Parity Scorecard — {project_name}</title>
  <style>
    :root {{
      --bg: #0b1020;
      --panel: #131b31;
      --border: #24304f;
      --text: #e6ecff;
      --muted: #93a4cc;
      --accent: #5eead4;
      --neon: #a78bfa;
      --pass: #22c55e;
      --fail: #ef4444;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      padding: 32px;
      line-height: 1.5;
    }}
    .container {{ max-width: 1220px; margin: 0 auto; }}
    h1 {{ margin: 0 0 6px; font-size: 28px; letter-spacing: -0.02em; }}
    .subtitle {{ color: var(--muted); margin-bottom: 28px; }}
    .kpis {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 16px;
      margin-bottom: 28px;
    }}
    .card {{
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 18px 20px;
    }}
    .card-label {{ font-size: 12px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.06em; }}
    .card-value {{ font-size: 28px; font-weight: 700; margin-top: 6px; color: var(--accent); }}
    .card-value.neon {{ color: var(--neon); }}
    h2 {{ margin-top: 32px; font-size: 19px; }}
    table {{
      width: 100%;
      border-collapse: collapse;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 12px;
      overflow: hidden;
      font-size: 13px;
    }}
    th, td {{ padding: 11px 14px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }}
    th {{ background: #18223e; color: var(--muted); font-weight: 600; text-transform: uppercase; font-size: 11px; }}
    code {{ background: #0f172a; padding: 2px 6px; border-radius: 5px; font-size: 12px; color: #cbd5f5; }}
    .badge {{ display: inline-block; padding: 2px 9px; border-radius: 999px; font-weight: 600; font-size: 11px; }}
    .badge-pass {{ background: rgba(34,197,94,0.18); color: #86efac; border: 1px solid rgba(34,197,94,0.35); }}
    .badge-fail {{ background: rgba(239,68,68,0.18); color: #fca5a5; border: 1px solid rgba(239,68,68,0.35); }}
  </style>
</head>
<body>
  <div class="container">
    <h1>StrataShift Migration &amp; Parity Proof Scorecard</h1>
    <div class="subtitle">Project: <strong>{project_name}</strong> &middot; Deterministic 3-Tier Parity Certification</div>

    <div class="kpis">
      <div class="card">
        <div class="card-label">Parity Pass Rate</div>
        <div class="card-value">{parity_pct}</div>
      </div>
      <div class="card">
        <div class="card-label">Autonomous Resolution</div>
        <div class="card-value neon">{autonomy_pct}</div>
      </div>
      <div class="card">
        <div class="card-label">End-to-End Duration</div>
        <div class="card-value">{duration_str}</div>
      </div>
      <div class="card">
        <div class="card-label">Estimated AI Spend</div>
        <div class="card-value">{cost_str}</div>
      </div>
    </div>

    <h2>Topological Wave Execution &amp; Semantic Hazards</h2>
    <table>
      <thead>
        <tr>
          <th>Wave</th><th>Unit ID</th><th>Legacy Source</th><th>Status</th>
          <th>Complexity</th><th>Hazards Mitigated</th><th>Attempts</th><th>Neon Esc.</th>
        </tr>
      </thead>
      <tbody>
        {"".join(unit_rows_html)}
      </tbody>
    </table>

    <h2>Final Cryptographic Parity Certificates</h2>
    <table>
      <thead>
        <tr>
          <th>Unit</th><th>Dataset</th><th>Verdict</th><th>Score</th>
          <th>Rows (Leg/Tgt)</th><th>Bad Cells</th><th>Cert SHA-256</th><th>Diagnostic Summary</th>
        </tr>
      </thead>
      <tbody>
        {"".join(cert_rows_html)}
      </tbody>
    </table>
    {audit_log_html}
  </div>
</body>
</html>
"""
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(doc, encoding="utf-8")
        return destination


def generate_discovery_html(plan: WavePlan, destination: Path) -> Path:
    """Render a standalone, zero-server HTML Estate Assessment Report from a WavePlan."""
    project_name = html.escape(plan.project_name)
    total_units = len(plan.units)
    total_loc = sum(u.line_count for u in plan.units)
    total_ext = sum(len(u.external_files) for u in plan.units)

    disp_counts = Counter(u.disposition for u in plan.units)
    tier_a = disp_counts.get(MigrationDisposition.TIER_A_AUTONOMOUS, 0)
    tier_b = disp_counts.get(MigrationDisposition.TIER_B_REENGINEER, 0)
    tier_c = disp_counts.get(MigrationDisposition.TIER_C_REPLACE, 0)
    retire = disp_counts.get(MigrationDisposition.RETIRE_CANDIDATE, 0)

    hazard_counts = Counter(h.code for u in plan.units for h in u.hazards)
    hazard_rows = [
        f"<tr><td><code>{html.escape(code)}</code></td><td>{cnt}</td></tr>"
        for code, cnt in hazard_counts.most_common()
    ] or ["<tr><td colspan='2'>No SAS semantic hazards detected.</td></tr>"]

    ext_rows = []
    for u in plan.units:
        for ref in u.external_files:
            ext_rows.append(
                f"<tr>"
                f"<td><code>{html.escape(u.unit_id)}</code></td>"
                f"<td>{html.escape(ref.direction)}</td>"
                f"<td><code>{html.escape(ref.raw_path)}</code></td>"
                f"<td>{html.escape(ref.file_format)}</td>"
                f"</tr>"
            )
    if not ext_rows:
        ext_rows.append("<tr><td colspan='4'>No network-drive / Excel external file references detected.</td></tr>")

    disp_css = {
        MigrationDisposition.TIER_A_AUTONOMOUS: "badge-a",
        MigrationDisposition.TIER_B_REENGINEER: "badge-b",
        MigrationDisposition.TIER_C_REPLACE: "badge-c",
        MigrationDisposition.RETIRE_CANDIDATE: "badge-r",
    }
    unit_rows = []
    for u in plan.units:
        cls = disp_css.get(u.disposition, "badge-r")
        haz = ", ".join(h.code for h in u.hazards) or "None"
        outs = ", ".join(u.outputs_written) or "—"
        unit_rows.append(
            f"<tr>"
            f"<td>Wave {u.wave_index}</td>"
            f"<td><code>{html.escape(u.unit_id)}</code></td>"
            f"<td><code>{html.escape(u.source_path)}</code></td>"
            f"<td><span class='badge {cls}'>{html.escape(u.disposition.value)}</span></td>"
            f"<td>{u.line_count:,}</td>"
            f"<td>{u.complexity_score:.1f}</td>"
            f"<td>{len(u.external_files)}</td>"
            f"<td><code>{html.escape(outs)}</code></td>"
            f"<td>{html.escape(haz)}</td>"
            f"</tr>"
        )

    doc = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>StrataShift Estate Discovery Report — {project_name}</title>
  <style>
    :root {{
      --bg: #0b1020; --panel: #131b31; --border: #24304f;
      --text: #e6ecff; --muted: #93a4cc; --accent: #5eead4;
      --a: #22c55e; --b: #f59e0b; --c: #ef4444; --r: #64748b;
    }}
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: var(--bg); color: var(--text); padding: 32px; line-height: 1.5; }}
    .container {{ max-width: 1280px; margin: 0 auto; }}
    h1 {{ margin: 0 0 6px; font-size: 28px; }}
    .subtitle {{ color: var(--muted); margin-bottom: 26px; }}
    .kpis {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 14px; margin-bottom: 24px; }}
    .card {{ background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 16px 18px; }}
    .card-label {{ font-size: 11px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.06em; }}
    .card-value {{ font-size: 26px; font-weight: 700; margin-top: 4px; color: var(--accent); }}
    .split {{ display: grid; grid-template-columns: 1fr 1.6fr; gap: 18px; margin-bottom: 24px; }}
    h2 {{ margin: 26px 0 10px; font-size: 18px; }}
    table {{ width: 100%; border-collapse: collapse; background: var(--panel); border: 1px solid var(--border); border-radius: 12px; overflow: hidden; font-size: 13px; }}
    th, td {{ padding: 10px 12px; border-bottom: 1px solid var(--border); text-align: left; vertical-align: top; }}
    th {{ background: #18223e; color: var(--muted); font-weight: 600; text-transform: uppercase; font-size: 11px; }}
    code {{ background: #0f172a; padding: 2px 6px; border-radius: 5px; font-size: 12px; color: #cbd5f5; }}
    .badge {{ display: inline-block; padding: 2px 9px; border-radius: 999px; font-weight: 600; font-size: 11px; }}
    .badge-a {{ background: rgba(34,197,94,0.18); color: #86efac; border: 1px solid rgba(34,197,94,0.35); }}
    .badge-b {{ background: rgba(245,158,11,0.18); color: #fcd34d; border: 1px solid rgba(245,158,11,0.35); }}
    .badge-c {{ background: rgba(239,68,68,0.18); color: #fca5a5; border: 1px solid rgba(239,68,68,0.35); }}
    .badge-r {{ background: rgba(100,116,139,0.2); color: #cbd5e1; border: 1px solid rgba(100,116,139,0.4); }}
    @media (max-width: 900px) {{ .split {{ grid-template-columns: 1fr; }} }}
  </style>
</head>
<body>
  <div class="container">
    <h1>StrataShift Estate Discovery &amp; Triage Report</h1>
    <div class="subtitle">Project: <strong>{project_name}</strong> &middot; {html.escape(plan.source_platform)} &rarr; {html.escape(plan.target_platform)} &middot; Zero-LLM Static Assessment</div>

    <div class="kpis">
      <div class="card"><div class="card-label">Units Discovered</div><div class="card-value">{total_units}</div></div>
      <div class="card"><div class="card-label">Total Legacy LOC</div><div class="card-value">{total_loc:,}</div></div>
      <div class="card"><div class="card-label">Autonomy Readiness</div><div class="card-value">{plan.estimated_autonomy_readiness * 100:.0f}%</div></div>
      <div class="card"><div class="card-label">Parallel Waves / Edges</div><div class="card-value">{len(plan.waves)} / {len(plan.edges)}</div></div>
      <div class="card"><div class="card-label">Semantic Hazards</div><div class="card-value">{plan.total_hazards}</div></div>
      <div class="card"><div class="card-label">Excel / UNC Refs</div><div class="card-value">{total_ext}</div></div>
    </div>

    <div class="kpis">
      <div class="card"><div class="card-label">Tier A (Autonomous)</div><div class="card-value" style="color:var(--a)">{tier_a}</div></div>
      <div class="card"><div class="card-label">Tier B (Re-Engineer)</div><div class="card-value" style="color:var(--b)">{tier_b}</div></div>
      <div class="card"><div class="card-label">Tier C (ML / Workflow Replace)</div><div class="card-value" style="color:var(--c)">{tier_c}</div></div>
      <div class="card"><div class="card-label">Retire Candidates</div><div class="card-value" style="color:var(--r)">{retire}</div></div>
    </div>

    <div class="split">
      <div>
        <h2>Top SAS &rarr; Spark Semantic Hazards</h2>
        <table>
          <thead><tr><th>Hazard Code</th><th>Occurrences</th></tr></thead>
          <tbody>{"".join(hazard_rows)}</tbody>
        </table>
      </div>
      <div>
        <h2>Network-Drive &amp; Excel I/O Inventory</h2>
        <table>
          <thead><tr><th>Unit</th><th>Direction</th><th>Raw Path</th><th>Kind</th></tr></thead>
          <tbody>{"".join(ext_rows)}</tbody>
        </table>
      </div>
    </div>

    <h2>Topological Migration Waves &amp; Unit Triage</h2>
    <table>
      <thead>
        <tr>
          <th>Wave</th><th>Unit ID</th><th>Source Path</th><th>Disposition</th>
          <th>LOC</th><th>Complexity</th><th>Ext I/O</th><th>Outputs</th><th>Hazards</th>
        </tr>
      </thead>
      <tbody>{"".join(unit_rows)}</tbody>
    </table>
  </div>
</body>
</html>
"""
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(doc, encoding="utf-8")
    return destination
