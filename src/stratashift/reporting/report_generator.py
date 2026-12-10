"""Generates executive Markdown and standalone HTML Migration & Parity Scorecards."""

from __future__ import annotations

import html
from pathlib import Path

from stratashift.models import MigrationMetrics, ParityCertificate, UnitStatus, WavePlan
from stratashift.state import StateStore


class ReportGenerator:
    """Renders auditable executive scorecards from the StrataShift SQLite state store."""

    def __init__(self, state: StateStore) -> None:
        self.state = state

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

        lines.append("## Cryptographic Parity Certificates\n")
        lines.append("| Unit | Dataset | Verdict | Score | Legacy Rows | Target Rows | Mismatched Cells | Target SHA-256 |")
        lines.append("| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :--- |")
        for c in certs:
            verdict = "PROVEN" if c.passed else "FAILED"
            sha_short = c.target_checksum_sha256[:12] if c.target_checksum_sha256 else "—"
            lines.append(
                f"| `{c.unit_id}` | `{c.dataset_name}` | **{verdict}** | {c.overall_score * 100:.2f}% | "
                f"{c.legacy_row_count} | {c.target_row_count} | {c.mismatched_cell_count} | `{sha_short}` |"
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

        cert_rows_html = []
        for c in certs:
            cls = "badge-pass" if c.passed else "badge-fail"
            verdict = "PARITY PROVEN" if c.passed else "MISMATCH"
            cert_rows_html.append(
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
    <h1>StrataShift Autonomous Migration &amp; Parity Scorecard</h1>
    <div class="subtitle">Project: <strong>{project_name}</strong> &middot; Primary Orchestrator: <code>gemini-4-neon</code> &middot; Parallel Swarm: <code>gemini-4-hydrogen</code></div>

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

    <h2>Cryptographic Parity Certificates</h2>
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
  </div>
</body>
</html>
"""
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(doc, encoding="utf-8")
        return destination
