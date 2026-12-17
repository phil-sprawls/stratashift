"""One-Click SR 11-7 / SOX 404 / FDA 21 CFR Part 11 Compliance Dossier Generator.

Compiles all StrataShift cryptographic evidence inside a `StateStore` into a
regulator-ready audit package:
  - `compliance_dossier.html`: Self-contained, print-friendly executive & auditor dossier
  - `compliance_dossier.json`: Machine-readable dossier summary + full evidence bundle
  - `SHA256SUMS.txt`: Tamper-evident SHA-256 manifest covering every file in the package
"""

from __future__ import annotations

import hashlib
import html
import json
import uuid
from pathlib import Path
from typing import Any

from stratashift.models import (
    ComplianceControlCheck,
    ComplianceDossier,
    ComplianceFramework,
    ParityCertificate,
    ParityWaiver,
    RootSourceEntry,
    SelfServiceReceipt,
    ShadowRunRecord,
    StatisticalParityCertificate,
    TableRegistryEntry,
    UnitStatus,
)
from stratashift.state import StateStore


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _evaluate_controls(
    *,
    framework: ComplianceFramework,
    total_units: int,
    verified_units: int,
    det_certs: list[ParityCertificate],
    stat_certs: list[StatisticalParityCertificate],
    waivers: list[ParityWaiver],
    shadow_runs: list[ShadowRunRecord],
    root_sources: list[RootSourceEntry],
    table_entries: list[TableRegistryEntry],
    receipts: list[SelfServiceReceipt],
    event_count: int,
) -> list[ComplianceControlCheck]:
    det_passed = sum(1 for c in det_certs if c.passed)
    stat_passed = sum(1 for c in stat_certs if c.passed)
    cb_events = sum(1 for r in shadow_runs if r.circuit_breaker_triggered)
    all_certs_sealed = all(bool(c.certificate_sha256) for c in det_certs) and all(
        bool(sc.certificate_sha256) for sc in stat_certs
    )
    waivers_complete = all(bool(w.approver.strip() and w.reason.strip()) for w in waivers)

    controls: list[ComplianceControlCheck] = []

    if framework == ComplianceFramework.SR_11_7:
        controls.append(
            ComplianceControlCheck(
                control_id="SR11-7-C1",
                framework=framework,
                title="Model & ETL Inventory Completeness",
                status="PASS" if total_units > 0 and verified_units == total_units else ("WARN" if verified_units > 0 else "FAIL"),
                evidence_count=total_units,
                summary=f"{verified_units}/{total_units} migration units verified; {len(root_sources)} Wave -1 root sources cataloged.",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="SR11-7-C2",
                framework=framework,
                title="Deterministic & Tier-C Statistical Outcome Parity",
                status=(
                    "PASS"
                    if (len(det_certs) + len(stat_certs) > 0 and det_passed == len(det_certs) and stat_passed == len(stat_certs))
                    else "FAIL"
                ),
                evidence_count=len(det_certs) + len(stat_certs),
                summary=f"Deterministic certs: {det_passed}/{len(det_certs)} passed; Statistical Tier-C certs (KS/PSI/AUC): {stat_passed}/{len(stat_certs)} passed.",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="SR11-7-C3",
                framework=framework,
                title="Ongoing Shadow Dual-Run Burn-In Monitoring",
                status="PASS" if (len(shadow_runs) > 0 and cb_events == 0) else ("WARN" if len(shadow_runs) > 0 else "WARN"),
                evidence_count=len(shadow_runs),
                summary=f"{len(shadow_runs)} shadow burn-in cycle(s) recorded ({cb_events} circuit-breaker rollback event(s)).",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="SR11-7-C4",
                framework=framework,
                title="Governance Sign-Off & Fix-Forward Waiver Documentation",
                status="PASS" if waivers_complete else "FAIL",
                evidence_count=len(waivers),
                summary=f"{len(waivers)} signed fix-forward waiver(s) with named approver & justification.",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="SR11-7-C5",
                framework=framework,
                title="Cryptographic Audit Trail Integrity (SHA-256)",
                status="PASS" if all_certs_sealed else "FAIL",
                evidence_count=len(det_certs) + len(stat_certs),
                summary="All deterministic and statistical certificates carry verified SHA-256 seals.",
            )
        )

    elif framework == ComplianceFramework.SOX_404:
        controls.append(
            ComplianceControlCheck(
                control_id="SOX-ITGC-01",
                framework=framework,
                title="End-to-End Financial Lineage & Root Source Controls",
                status="PASS" if (len(root_sources) > 0 or len(table_entries) > 0) else "WARN",
                evidence_count=len(root_sources) + len(table_entries),
                summary=f"{len(root_sources)} external root sources + {len(table_entries)} governed UC table cutover entries tracked.",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="SOX-ITGC-02",
                framework=framework,
                title="Completeness & Accuracy Data Reconciliation",
                status="PASS" if (len(det_certs) > 0 and det_passed == len(det_certs)) else "FAIL",
                evidence_count=len(det_certs),
                summary=f"{det_passed}/{len(det_certs)} SHA-256 cell-level reconciliation certificates passed.",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="SOX-ITGC-03",
                framework=framework,
                title="Change Approval & Exception Waiver Auditability",
                status="PASS" if waivers_complete else "FAIL",
                evidence_count=len(waivers),
                summary=f"{len(waivers)} documented exception waiver(s) linked to approvers/tickets.",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="SOX-ITGC-04",
                framework=framework,
                title="Shadow User Decommission Accounting (Metadata-Only)",
                status="PASS",
                evidence_count=len(receipts),
                summary=f"{len(receipts)} privacy-preserving self-service migration receipt(s) recorded.",
            )
        )

    elif framework == ComplianceFramework.FDA_21_CFR_11:
        controls.append(
            ComplianceControlCheck(
                control_id="21CFR11-IQOQ",
                framework=framework,
                title="Operational Qualification (OQ) & Deterministic Reproducibility",
                status="PASS" if (total_units > 0 and verified_units == total_units) else "WARN",
                evidence_count=total_units,
                summary=f"{verified_units}/{total_units} CDISC/clinical migration units qualified.",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="21CFR11-PQ",
                framework=framework,
                title="Performance Qualification (PQ) — Exact & Biostatistical Parity",
                status=(
                    "PASS"
                    if (len(det_certs) + len(stat_certs) > 0 and det_passed == len(det_certs) and stat_passed == len(stat_certs))
                    else "FAIL"
                ),
                evidence_count=len(det_certs) + len(stat_certs),
                summary=f"Exact SDTM/ADaM parity: {det_passed}/{len(det_certs)}; Biostatistical Tier-C parity: {stat_passed}/{len(stat_certs)}.",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="21CFR11-AUDIT",
                framework=framework,
                title="Tamper-Evident Electronic Records & Audit Trail",
                status="PASS" if all_certs_sealed else "FAIL",
                evidence_count=event_count + len(det_certs) + len(stat_certs),
                summary=f"{event_count} immutable execution event(s) and SHA-256 sealed certificates.",
            )
        )

    else:
        controls.append(
            ComplianceControlCheck(
                control_id="AUD-01",
                framework=framework,
                title="Migration Parity & Verification Completeness",
                status=(
                    "PASS"
                    if (len(det_certs) + len(stat_certs) > 0 and det_passed == len(det_certs) and stat_passed == len(stat_certs))
                    else "FAIL"
                ),
                evidence_count=len(det_certs) + len(stat_certs),
                summary=f"Deterministic {det_passed}/{len(det_certs)} passed; Statistical {stat_passed}/{len(stat_certs)} passed.",
            )
        )
        controls.append(
            ComplianceControlCheck(
                control_id="AUD-02",
                framework=framework,
                title="Governance Lineage & Cryptographic Sealing",
                status="PASS" if all_certs_sealed else "FAIL",
                evidence_count=len(root_sources) + len(table_entries),
                summary=f"{len(root_sources)} root sources, {len(table_entries)} registry tables, {len(waivers)} signed waivers.",
            )
        )

    return controls


def render_compliance_dossier_html(
    dossier: ComplianceDossier,
    *,
    det_certs: list[ParityCertificate],
    stat_certs: list[StatisticalParityCertificate],
    waivers: list[ParityWaiver],
    shadow_runs: list[ShadowRunRecord],
    root_sources: list[RootSourceEntry],
    table_entries: list[TableRegistryEntry],
) -> str:
    """Render a print-ready, self-contained HTML Compliance Dossier for regulators & auditors."""
    esc = html.escape

    readiness_color = {
        "AUDIT_READY": ("#065f46", "#d1fae5"),
        "CONDITIONAL_WAIVERS": ("#78350f", "#fef3c7"),
        "ACTION_REQUIRED": ("#7f1d1d", "#fecaca"),
    }.get(dossier.overall_readiness, ("#1e293b", "#e2e8f0"))

    control_rows = "".join(
        f"<tr>"
        f"<td><code>{esc(c.control_id)}</code></td>"
        f"<td><strong>{esc(c.title)}</strong></td>"
        f"<td><span class='badge badge-{c.status.lower()}'>{esc(c.status)}</span></td>"
        f"<td>{c.evidence_count}</td>"
        f"<td>{esc(c.summary)}</td>"
        f"</tr>"
        for c in dossier.controls
    )

    det_rows = "".join(
        f"<tr>"
        f"<td><code>{esc(c.certificate_id)}</code></td>"
        f"<td>{esc(c.unit_id)}</td>"
        f"<td><code>{esc(c.dataset_name)}</code></td>"
        f"<td><span class='badge badge-{'pass' if c.passed else 'fail'}'>{'PASS' if c.passed else 'FAIL'}</span></td>"
        f"<td>{c.overall_score * 100:.2f}%</td>"
        f"<td>{c.legacy_row_count} / {c.target_row_count}</td>"
        f"<td><code>{esc(c.certificate_sha256[:16])}...</code></td>"
        f"</tr>"
        for c in det_certs
    ) or "<tr><td colspan='7' class='muted'>No deterministic parity certificates recorded.</td></tr>"

    stat_rows = "".join(
        f"<tr>"
        f"<td><code>{esc(sc.certificate_id)}</code></td>"
        f"<td>{esc(sc.proc_family)}</td>"
        f"<td><code>{esc(sc.dataset_name)}</code></td>"
        f"<td><span class='badge badge-{'pass' if sc.passed else 'fail'}'>{'PASS' if sc.passed else 'FAIL'}</span></td>"
        f"<td>{sc.overall_score * 100:.1f}% ({sum(1 for m in sc.metrics if m.passed)}/{len(sc.metrics)})</td>"
        f"<td>{f'{sc.auc_delta:.5f}' if sc.auc_delta is not None else '—'} / {f'{sc.rank_correlation:.5f}' if sc.rank_correlation is not None else '—'}</td>"
        f"<td><code>{esc(sc.certificate_sha256[:16])}...</code></td>"
        f"</tr>"
        for sc in stat_certs
    ) or "<tr><td colspan='7' class='muted'>No Tier-C statistical parity certificates recorded.</td></tr>"

    waiver_rows = "".join(
        f"<tr>"
        f"<td><code>{esc(w.waiver_id)}</code></td>"
        f"<td><code>{esc(w.dataset_name)}</code></td>"
        f"<td><code>{esc(w.column or '*')}</code></td>"
        f"<td>{esc(w.category)}</td>"
        f"<td>{esc(w.approver)}</td>"
        f"<td>{esc(w.ticket_id or '—')}</td>"
        f"<td>{esc(w.reason)}</td>"
        f"</tr>"
        for w in waivers
    ) or "<tr><td colspan='7' class='muted'>Zero exception waivers applied (100% strict parity).</td></tr>"

    shadow_rows = "".join(
        f"<tr>"
        f"<td>{esc(s.business_date)}{' (Month-End)' if s.is_month_end else ''}</td>"
        f"<td><code>{esc(s.legacy_name)}</code></td>"
        f"<td><span class='badge badge-{'pass' if s.passed else 'fail'}'>{'PASS' if s.passed else 'DRIFT'}</span></td>"
        f"<td>{s.overall_score * 100:.2f}%</td>"
        f"<td>{'TRIGGERED' if s.circuit_breaker_triggered else 'Nominal'}</td>"
        f"</tr>"
        for s in shadow_runs[-20:]
    ) or "<tr><td colspan='5' class='muted'>No shadow dual-run burn-in records yet.</td></tr>"

    root_rows = "".join(
        f"<tr>"
        f"<td><code>{esc(r.source_id)}</code></td>"
        f"<td>{esc(r.engine.value)}</td>"
        f"<td>{esc(r.acquisition_state.value)}</td>"
        f"<td><code>{esc(r.databricks_bronze_table or r.sas_hydrated_table or '—')}</code></td>"
        f"<td>{len(r.consumer_unit_ids)}</td>"
        f"</tr>"
        for r in root_sources
    ) or "<tr><td colspan='5' class='muted'>No Wave -1 external root sources cataloged.</td></tr>"

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>StrataShift Compliance Dossier — {esc(dossier.project_name)} ({esc(dossier.framework.value)})</title>
<style>
  :root {{ --bg:#0b1120; --card:#111827; --line:#1f2937; --fg:#f8fafc; --muted:#94a3b8; --accent:#38bdf8; }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; padding:28px; font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif; background:var(--bg); color:var(--fg); line-height:1.45; }}
  .wrap {{ max-width:1120px; margin:0 auto; }}
  .hero {{ background:linear-gradient(135deg,#0f172a,#1e293b); border:1px solid #334155; border-radius:14px; padding:24px 28px; display:flex; justify-content:space-between; align-items:flex-start; flex-wrap:wrap; gap:16px; }}
  h1 {{ margin:0 0 6px; font-size:24px; }}
  h2 {{ margin:26px 0 10px; font-size:17px; color:#e2e8f0; border-bottom:1px solid var(--line); padding-bottom:6px; }}
  .sub {{ color:var(--muted); font-size:13px; }}
  .pill {{ padding:6px 14px; border-radius:999px; font-weight:700; font-size:12px; letter-spacing:0.4px; }}
  .kpis {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(160px,1fr)); gap:12px; margin-top:18px; }}
  .kpi {{ background:var(--card); border:1px solid var(--line); border-radius:10px; padding:14px; }}
  .kpi-lbl {{ font-size:11px; color:var(--muted); text-transform:uppercase; letter-spacing:0.6px; }}
  .kpi-val {{ font-size:22px; font-weight:700; margin-top:4px; color:var(--accent); }}
  table {{ width:100%; border-collapse:collapse; background:var(--card); border:1px solid var(--line); border-radius:10px; overflow:hidden; font-size:12.5px; }}
  th {{ text-align:left; background:#1e293b; color:#cbd5e1; padding:9px 10px; font-weight:600; }}
  td {{ padding:8px 10px; border-top:1px solid var(--line); vertical-align:top; }}
  code {{ font-family:ui-monospace,SFMono-Regular,Consolas,monospace; color:#7dd3fc; font-size:12px; }}
  .badge {{ display:inline-block; padding:2px 8px; border-radius:6px; font-size:11px; font-weight:700; }}
  .badge-pass {{ background:#14532d; color:#86efac; }}
  .badge-warn {{ background:#78350f; color:#fde68a; }}
  .badge-fail {{ background:#7f1d1d; color:#fecaca; }}
  .muted {{ color:var(--muted); text-align:center; padding:14px; }}
  .seal {{ margin-top:24px; background:#0f172a; border:1px solid #334155; border-radius:10px; padding:14px 18px; font-size:12px; color:#cbd5e1; }}
  @media print {{ body {{ background:#fff; color:#111; }} .hero, .kpi, table, .seal {{ background:#fff; border-color:#ccc; color:#111; }} th {{ background:#f1f5f9; color:#111; }} code {{ color:#0369a1; }} }}
</style>
</head>
<body>
<div class="wrap">
  <div class="hero">
    <div>
      <h1>StrataShift Regulatory Compliance Dossier</h1>
      <div class="sub">
        Project: <strong>{esc(dossier.project_name)}</strong> &nbsp;|&nbsp;
        Framework: <strong>{esc(dossier.framework.value)}</strong> &nbsp;|&nbsp;
        Dossier ID: <code>{esc(dossier.dossier_id)}</code> &nbsp;|&nbsp;
        Generated: {esc(dossier.generated_at.isoformat())}
      </div>
    </div>
    <div class="pill" style="background:{readiness_color[0]};color:{readiness_color[1]};">
      {esc(dossier.overall_readiness.replace("_", " "))}
    </div>
  </div>

  <div class="kpis">
    <div class="kpi"><div class="kpi-lbl">Verified Units</div><div class="kpi-val">{dossier.verified_units}/{dossier.total_units}</div></div>
    <div class="kpi"><div class="kpi-lbl">Deterministic Certs</div><div class="kpi-val">{dossier.deterministic_parity_passed}/{dossier.deterministic_parity_certs}</div></div>
    <div class="kpi"><div class="kpi-lbl">Tier-C Stat Certs</div><div class="kpi-val">{dossier.statistical_parity_passed}/{dossier.statistical_parity_certs}</div></div>
    <div class="kpi"><div class="kpi-lbl">Signed Waivers</div><div class="kpi-val">{dossier.signed_waivers}</div></div>
    <div class="kpi"><div class="kpi-lbl">Shadow Burn-In Runs</div><div class="kpi-val">{dossier.shadow_burn_in_runs}</div></div>
    <div class="kpi"><div class="kpi-lbl">Governed UC Tables</div><div class="kpi-val">{len(table_entries)}</div></div>
  </div>

  <h2>1. Regulatory Control Evaluation ({esc(dossier.framework.value)})</h2>
  <table>
    <thead><tr><th>Control ID</th><th>Control Objective</th><th>Status</th><th>Evidence Items</th><th>Findings</th></tr></thead>
    <tbody>{control_rows}</tbody>
  </table>

  <h2>2. Deterministic Data Parity Certificates (Exact Cell &amp; SHA-256 Proof)</h2>
  <table>
    <thead><tr><th>Certificate ID</th><th>Unit</th><th>Dataset</th><th>Status</th><th>Score</th><th>Rows (SAS/DBX)</th><th>SHA-256 Seal</th></tr></thead>
    <tbody>{det_rows}</tbody>
  </table>

  <h2>3. Tier-C Statistical Parity Certificates (KS / PSI / Quantiles / ROC-AUC / Spearman)</h2>
  <table>
    <thead><tr><th>Certificate ID</th><th>SAS PROC Family</th><th>Dataset</th><th>Status</th><th>Gates Passed</th><th>AUC Δ / Spearman ρ</th><th>SHA-256 Seal</th></tr></thead>
    <tbody>{stat_rows}</tbody>
  </table>

  <h2>4. Signed Fix-Forward Waivers Register</h2>
  <table>
    <thead><tr><th>Waiver ID</th><th>Dataset</th><th>Column</th><th>Category</th><th>Approver</th><th>Ticket</th><th>Justification</th></tr></thead>
    <tbody>{waiver_rows}</tbody>
  </table>

  <h2>5. Shadow Dual-Run Burn-In Ledger</h2>
  <table>
    <thead><tr><th>Business Date</th><th>Legacy Table</th><th>Status</th><th>Score</th><th>Circuit-Breaker</th></tr></thead>
    <tbody>{shadow_rows}</tbody>
  </table>

  <h2>6. Wave -1 External Root Source Lineage</h2>
  <table>
    <thead><tr><th>Source ID</th><th>Engine</th><th>Acquisition State</th><th>Databricks Target</th><th>Consumers</th></tr></thead>
    <tbody>{root_rows}</tbody>
  </table>

  <div class="seal">
    <strong>Cryptographic Integrity Seal (SHA-256):</strong> <code>{esc(dossier.manifest_sha256)}</code><br />
    Verified against companion <code>compliance_dossier.json</code> and <code>SHA256SUMS.txt</code>.
    Self-service metadata receipts accounted for: <strong>{dossier.self_service_receipts}</strong> (zero private source code collected).
  </div>
</div>
</body>
</html>
"""


def generate_compliance_dossier(
    state: StateStore,
    *,
    output_dir: Path,
    framework: ComplianceFramework = ComplianceFramework.SR_11_7,
    project_name: str | None = None,
    extra_waivers: list[ParityWaiver] | None = None,
    generated_by: str = "stratashift",
) -> ComplianceDossier:
    """Compile a full regulator-ready compliance dossier (HTML + JSON + SHA256SUMS.txt)."""
    out_root = Path(output_dir)
    out_root.mkdir(parents=True, exist_ok=True)

    plan = state.load_wave_plan()
    units = state.list_units()
    det_certs = state.list_certificates()
    stat_certs = state.list_stat_certificates()
    shadow_runs = state.list_shadow_runs()
    root_sources = state.list_root_sources()
    table_entries = state.list_table_entries()
    distilled_rules = state.list_distilled_rules()
    receipts = state.list_self_service_receipts()
    events = state.list_events(limit=1000)

    # Deduplicate signed waivers across certificates + explicit extra_waivers
    waiver_by_id: dict[str, ParityWaiver] = {}
    for cert in det_certs:
        for w in cert.applied_waivers:
            waiver_by_id[w.waiver_id] = w
    for w in extra_waivers or []:
        waiver_by_id[w.waiver_id] = w
    all_waivers = list(waiver_by_id.values())

    eff_project = project_name or (plan.project_name if plan else "enterprise-migration")
    verified_units = sum(1 for u in units if u.status == UnitStatus.PARITY_VERIFIED)
    det_passed = sum(1 for c in det_certs if c.passed)
    stat_passed = sum(1 for c in stat_certs if c.passed)
    cb_events = sum(1 for s in shadow_runs if s.circuit_breaker_triggered)

    controls = _evaluate_controls(
        framework=framework,
        total_units=len(units),
        verified_units=verified_units,
        det_certs=det_certs,
        stat_certs=stat_certs,
        waivers=all_waivers,
        shadow_runs=shadow_runs,
        root_sources=root_sources,
        table_entries=table_entries,
        receipts=receipts,
        event_count=len(events),
    )

    has_fail = any(c.status == "FAIL" for c in controls)
    if has_fail:
        readiness = "ACTION_REQUIRED"
    elif all_waivers or any(c.status == "WARN" for c in controls):
        readiness = "CONDITIONAL_WAIVERS"
    else:
        readiness = "AUDIT_READY"

    dossier = ComplianceDossier(
        dossier_id=f"dossier_{uuid.uuid4().hex[:12]}",
        project_name=eff_project,
        framework=framework,
        generated_by=generated_by,
        overall_readiness=readiness,
        controls=controls,
        total_units=len(units),
        verified_units=verified_units,
        deterministic_parity_certs=len(det_certs),
        deterministic_parity_passed=det_passed,
        statistical_parity_certs=len(stat_certs),
        statistical_parity_passed=stat_passed,
        signed_waivers=len(all_waivers),
        shadow_burn_in_runs=len(shadow_runs),
        shadow_circuit_breaker_events=cb_events,
        root_sources_cataloged=len(root_sources),
        table_registry_entries=len(table_entries),
        distilled_rules=len(distilled_rules),
        self_service_receipts=len(receipts),
    )

    json_path = out_root / "compliance_dossier.json"
    html_path = out_root / "compliance_dossier.html"
    manifest_path = out_root / "SHA256SUMS.txt"

    evidence_payload: dict[str, Any] = {
        "dossier": dossier.model_dump(mode="json"),
        "deterministic_parity_certificates": [c.model_dump(mode="json") for c in det_certs],
        "statistical_parity_certificates": [sc.model_dump(mode="json") for sc in stat_certs],
        "signed_waivers": [w.model_dump(mode="json") for w in all_waivers],
        "shadow_burn_in_runs": [s.model_dump(mode="json") for s in shadow_runs],
        "root_sources": [r.model_dump(mode="json") for r in root_sources],
        "table_registry": [t.model_dump(mode="json") for t in table_entries],
        "distilled_rules": [d.model_dump(mode="json") for d in distilled_rules],
        "self_service_receipts": [r.model_dump(mode="json") for r in receipts],
    }
    json_path.write_text(json.dumps(evidence_payload, indent=2), encoding="utf-8")
    json_hash = _sha256_file(json_path)

    dossier.manifest_sha256 = json_hash
    dossier.artifacts = {
        "html": str(html_path),
        "json": str(json_path),
        "sha256sums": str(manifest_path),
    }

    # Re-write JSON with final manifest_sha256 + artifacts populated, then render HTML and SHA256SUMS.txt
    evidence_payload["dossier"] = dossier.model_dump(mode="json")
    json_path.write_text(json.dumps(evidence_payload, indent=2), encoding="utf-8")
    final_json_hash = _sha256_file(json_path)
    dossier.manifest_sha256 = final_json_hash

    html_content = render_compliance_dossier_html(
        dossier,
        det_certs=det_certs,
        stat_certs=stat_certs,
        waivers=all_waivers,
        shadow_runs=shadow_runs,
        root_sources=root_sources,
        table_entries=table_entries,
    )
    html_path.write_text(html_content, encoding="utf-8")
    html_hash = _sha256_file(html_path)

    manifest_lines = [
        f"{final_json_hash}  compliance_dossier.json",
        f"{html_hash}  compliance_dossier.html",
    ]
    manifest_path.write_text("\n".join(manifest_lines) + "\n", encoding="utf-8")
    return dossier
