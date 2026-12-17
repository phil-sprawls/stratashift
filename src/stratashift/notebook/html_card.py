"""Self-contained interactive HTML Parity Scorecard for Databricks `displayHTML()` & Jupyter."""

from __future__ import annotations

import html

from stratashift.models import NotebookConversionResult


def render_notebook_parity_html(result: NotebookConversionResult) -> str:
    """Render an air-gapped, high-contrast HTML scorecard for notebook cell output."""
    esc = html.escape

    mode_pill = (
        '<span style="background:#065f46;color:#d1fae5;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:600;">$0-TOKEN DETERMINISTIC</span>'
        if result.compiled_deterministically
        else f'<span style="background:#1e3a8a;color:#dbeafe;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:600;">LLM: {esc(result.llm_provider_used.upper())}</span>'
    )

    if result.parity_passed is True:
        parity_pill = '<span style="background:#14532d;color:#86efac;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:700;">PARITY CERTIFIED</span>'
    elif result.parity_passed is False:
        parity_pill = '<span style="background:#7f1d1d;color:#fecaca;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:700;">PARITY DRIFT DETECTED</span>'
    else:
        parity_pill = '<span style="background:#334155;color:#e2e8f0;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:600;">PARITY NOT RUN (NO BASELINE)</span>'

    receipt_pill = (
        '<span style="background:#312e81;color:#e0e7ff;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:600;">METADATA-ONLY RECEIPT LOGGED</span>'
        if result.receipt is not None
        else '<span style="background:#1e293b;color:#94a3b8;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:600;">PRIVATE LOCAL SESSION</span>'
    )

    avg_score = (
        f"{(sum(c.overall_score for c in result.parity_certificates) / len(result.parity_certificates)) * 100:.2f}%"
        if result.parity_certificates
        else "N/A"
    )

    uc_rows = ""
    for legacy, uc_fqn in sorted(result.resolved_uc_tables.items()):
        uc_rows += (
            "<tr>"
            f"<td style='padding:6px 10px;border-bottom:1px solid #334155;font-family:monospace;color:#cbd5e1;'>{esc(legacy)}</td>"
            f"<td style='padding:6px 10px;border-bottom:1px solid #334155;font-family:monospace;color:#86efac;'>{esc(uc_fqn)}</td>"
            "<td style='padding:6px 10px;border-bottom:1px solid #334155;color:#86efac;font-weight:600;'>Auto-Bound</td>"
            "</tr>"
        )
    for tbl in sorted(result.unresolved_tables):
        uc_rows += (
            "<tr>"
            f"<td style='padding:6px 10px;border-bottom:1px solid #334155;font-family:monospace;color:#cbd5e1;'>{esc(tbl)}</td>"
            "<td style='padding:6px 10px;border-bottom:1px solid #334155;color:#fbbf24;'>Default catalog/schema</td>"
            "<td style='padding:6px 10px;border-bottom:1px solid #334155;color:#fbbf24;'>Unmapped</td>"
            "</tr>"
        )
    if not uc_rows:
        uc_rows = "<tr><td colspan='3' style='padding:8px 10px;color:#94a3b8;'>No external legacy tables referenced.</td></tr>"

    parity_section = ""
    if result.parity_certificates:
        cert_rows = ""
        for cert in result.parity_certificates:
            badge_bg = "#14532d" if cert.passed else "#7f1d1d"
            badge_fg = "#86efac" if cert.passed else "#fecaca"
            status_txt = "PASS" if cert.passed else "FAIL"
            cert_rows += (
                "<tr>"
                f"<td style='padding:6px 10px;border-bottom:1px solid #334155;font-family:monospace;color:#f8fafc;'>{esc(cert.dataset_name)}</td>"
                f"<td style='padding:6px 10px;border-bottom:1px solid #334155;'><span style='background:{badge_bg};color:{badge_fg};padding:2px 8px;border-radius:6px;font-size:11px;font-weight:700;'>{status_txt}</span></td>"
                f"<td style='padding:6px 10px;border-bottom:1px solid #334155;color:#e2e8f0;'>{cert.overall_score * 100:.2f}%</td>"
                f"<td style='padding:6px 10px;border-bottom:1px solid #334155;color:#cbd5e1;'>{cert.legacy_row_count} / {cert.target_row_count}</td>"
                f"<td style='padding:6px 10px;border-bottom:1px solid #334155;color:#cbd5e1;'>{cert.mismatched_cell_count}</td>"
                f"<td style='padding:6px 10px;border-bottom:1px solid #334155;color:#94a3b8;font-size:12px;'>{esc(cert.diagnostic_summary)}</td>"
                "</tr>"
            )
        parity_section = (
            "<div style='margin-top:14px;'>"
            "<div style='font-size:13px;font-weight:700;color:#e2e8f0;margin-bottom:6px;'>Data Parity Verification</div>"
            "<table style='width:100%;border-collapse:collapse;font-size:12px;background:#0f172a;border-radius:8px;overflow:hidden;'>"
            "<thead><tr style='background:#1e293b;color:#94a3b8;text-align:left;'>"
            "<th style='padding:7px 10px;'>Dataset</th><th style='padding:7px 10px;'>Status</th>"
            "<th style='padding:7px 10px;'>Score</th><th style='padding:7px 10px;'>Rows (SAS/DBX)</th>"
            "<th style='padding:7px 10px;'>Mismatched Cells</th><th style='padding:7px 10px;'>Summary</th>"
            "</tr></thead>"
            f"<tbody>{cert_rows}</tbody></table></div>"
        )

    hazard_section = ""
    if result.hazards:
        items = "".join(
            f"<li style='margin:4px 0;color:#fde68a;'><strong>[{esc(h.severity.value.upper())}] {esc(h.code)}</strong> — {esc(h.title)}: <span style='color:#cbd5e1;'>{esc(h.mitigation_hint)}</span></li>"
            for h in result.hazards
        )
        hazard_section = (
            "<div style='margin-top:14px;background:#1e1b2e;border:1px solid #4c1d95;border-radius:8px;padding:10px 14px;'>"
            "<div style='font-size:13px;font-weight:700;color:#ddd6fe;margin-bottom:4px;'>SAS Semantic Hazards Guarded</div>"
            f"<ul style='margin:4px 0 0 18px;padding:0;font-size:12px;'>{items}</ul></div>"
        )

    warn_section = ""
    if result.warnings:
        w_items = "".join(f"<li style='margin:2px 0;'>{esc(w)}</li>" for w in result.warnings)
        warn_section = (
            "<div style='margin-top:12px;background:#451a03;border:1px solid #b45309;border-radius:8px;padding:8px 12px;font-size:12px;color:#fde68a;'>"
            f"<strong>Notes:</strong><ul style='margin:4px 0 0 18px;padding:0;'>{w_items}</ul></div>"
        )

    out_note = (
        f"<div style='margin-top:10px;font-size:12px;color:#94a3b8;'>Output Notebook: <code style='color:#38bdf8;'>{esc(result.notebook_path)}</code></div>"
        if result.notebook_path
        else ""
    )

    return (
        "<div style='font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:#0b1120;color:#f8fafc;"
        "border:1px solid #1e293b;border-radius:12px;padding:16px 20px;max-width:960px;'>"
        "<div style='display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;'>"
        f"<div><div style='font-size:16px;font-weight:700;color:#f8fafc;'>StrataShift Self-Service Notebook Conversion</div>"
        f"<div style='font-size:12px;color:#94a3b8;'>Source: <code style='color:#38bdf8;'>{esc(result.source_name)}</code> ({esc(result.source_kind)})</div></div>"
        f"<div style='display:flex;gap:6px;flex-wrap:wrap;'>{mode_pill}{parity_pill}{receipt_pill}</div>"
        "</div>"
        "<div style='display:grid;grid-template-columns:repeat(4,minmax(120px,1fr));gap:10px;margin-top:14px;'>"
        f"<div style='background:#111827;border:1px solid #1f2937;border-radius:8px;padding:10px;'><div style='font-size:11px;color:#94a3b8;'>TABLES READ</div><div style='font-size:20px;font-weight:700;color:#f8fafc;'>{len(result.legacy_tables_read)}</div></div>"
        f"<div style='background:#111827;border:1px solid #1f2937;border-radius:8px;padding:10px;'><div style='font-size:11px;color:#94a3b8;'>UC AUTO-BOUND</div><div style='font-size:20px;font-weight:700;color:#4ade80;'>{len(result.resolved_uc_tables)}</div></div>"
        f"<div style='background:#111827;border:1px solid #1f2937;border-radius:8px;padding:10px;'><div style='font-size:11px;color:#94a3b8;'>SAS HAZARDS</div><div style='font-size:20px;font-weight:700;color:#fbbf24;'>{len(result.hazards)}</div></div>"
        f"<div style='background:#111827;border:1px solid #1f2937;border-radius:8px;padding:10px;'><div style='font-size:11px;color:#94a3b8;'>PARITY SCORE</div><div style='font-size:20px;font-weight:700;color:#38bdf8;'>{esc(avg_score)}</div></div>"
        "</div>"
        "<div style='margin-top:14px;'>"
        "<div style='font-size:13px;font-weight:700;color:#e2e8f0;margin-bottom:6px;'>Governed Unity Catalog Table Resolution (Read-Only)</div>"
        "<table style='width:100%;border-collapse:collapse;font-size:12px;background:#0f172a;border-radius:8px;overflow:hidden;'>"
        "<thead><tr style='background:#1e293b;color:#94a3b8;text-align:left;'>"
        "<th style='padding:7px 10px;'>Legacy SAS Reference</th><th style='padding:7px 10px;'>Resolved Databricks UC Table</th><th style='padding:7px 10px;'>Binding</th>"
        "</tr></thead>"
        f"<tbody>{uc_rows}</tbody></table></div>"
        f"{parity_section}{hazard_section}{warn_section}{out_note}"
        "<div style='margin-top:14px;padding-top:10px;border-top:1px solid #1e293b;font-size:11px;color:#64748b;'>"
        "Privacy Guarantee: Your SAS source code stays inside your private workspace. "
        "Optional governance receipts log only table names, parity pass/fail metadata, and a SHA-256 fingerprint—never code."
        "</div></div>"
    )
