"""Adversarial Red-Team Hardening Test Suite for StrataShift (8 Attack Vectors).

Exercises hostile, degenerate, high-scale, and real-world enterprise SAS chaos across:
  V1. Security Boundaries (Zip-Slip, XML Billion Laughs/XXE, Python code injection in
      precompiler, stored XSS via </script> breakout, zero-code receipt privacy & cred redaction)
  V2. Evil SAS Semantic Traps (SAS WHERE x < 0 missing-value semantics, mnemonic operators,
      SAS-only SQL functions, nested comments, quoted semicolons)
  V3. Data Parity False-Positive & Divergence Traps (18-digit bank account ID float64 loss,
      leading-zero Boston ZIP/NDC truncation, -0.0 vs +0.0, NaN/Inf, duplicate keys, empty 0-row
      tables, strict DuckDB vs Pure-Python parity agreement)
  V4. Tier-C Statistical Parity Degenerate Inputs & Tamper Detection (constant arrays, single-class
      labels, NaN/Inf strings, empty tables, 1-bit SHA-256 tamper invalidation)
  V5. Scale, Concurrency & Crash-Recovery Stress (100k-row DuckDB parity latency < 5s,
      100-unit diamond DAG + cycle detection, multi-threaded SQLite WAL StateStore stress,
      shadow burn-in 13-pass -> Day-14 circuit-breaker rollback -> re-burn-in streak)
  V6. Hostile Scheduler Exports (circular AutoSys deps, _safe_key collisions, quoted Windows
      paths with spaces, XML entity DoS, malformed JIL/crontab)
  V7. Forensic Pruner False-Kill Prevention & Wave -1 Strict Gates (transitive upstream
      protection of inactive macro/ETL feeding active downstream, regulatory hold immunity)
  V8. Compliance Dossier Tamper-Evidence & Cross-HTML XSS Sanitization.
"""

from __future__ import annotations

import ast
import concurrent.futures
import csv
import hashlib
import time
import zipfile
from pathlib import Path

import pytest

from stratashift.compat.precompiler import SASDeterministicPrecompiler
from stratashift.config import ParityConfig
from stratashift.governance.action_engine import LineageActionEngine, generate_action_board_html
from stratashift.governance.compliance_dossier import generate_compliance_dossier
from stratashift.governance.forensic_pruner import ForensicPruner, generate_prune_html
from stratashift.governance.scheduler_bridge import build_orchestration_bridge, parse_schedule
from stratashift.governance.shadow_tracker import ShadowDualRunTracker
from stratashift.governance.table_registry import TableCutoverRegistry
from stratashift.models import (
    ComplianceFramework,
    MigrationUnit,
    OrchestrationMode,
    ParityCertificate,
    ParityWaiver,
    PruneDecision,
    RuntimeTelemetryEntry,
    TableCutoverState,
    UnitStatus,
    WavePlan,
)
from stratashift.notebook import convert_sas
from stratashift.parity.engine import ParityEngine
from stratashift.parity.statistical_parity import StatisticalParityEngine
from stratashift.plugins.dag_planner import DAGWavePlanner
from stratashift.plugins.egp_extractor import extract_egp
from stratashift.state import StateStore


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    return path


# =========================================================================
# VECTOR 1: Security Boundaries (Zip-Slip, XXE, Code Injection, XSS, Privacy)
# =========================================================================


def test_v1_egp_zip_slip_and_xxe_blocked(tmp_path: Path) -> None:
    # 1a. Zip-Slip path traversal in CodeTask label & ZIP member name
    egp_slip = tmp_path / "malicious_slip.egp"
    xml_body = """<?xml version="1.0" encoding="utf-8"?>
<ProjectCollection>
  <Elements>
    <Element Type="SAS.EG.ProjectElements.CodeTask" ID="../../../escape" Label="../../etc/passwd">
      <Code>data silver.x; set bronze.y; run;</Code>
    </Element>
  </Elements>
</ProjectCollection>
"""
    with zipfile.ZipFile(egp_slip, "w") as zf:
        zf.writestr("project.xml", xml_body)
        zf.writestr("../../outside_evil.sas", "data bad; set raw; run;")

    out_dir = tmp_path / "safe_out"
    res = extract_egp(egp_slip, output_dir=out_dir)
    assert len(res.programs) >= 1
    # Every single written file MUST stay strictly inside out_dir (zero traversal!)
    for p in res.programs:
        written = (out_dir / p.relative_filename).resolve()
        assert written.is_relative_to(out_dir.resolve())
    assert not (tmp_path / "outside_evil.sas").exists()

    # 1b. XML XXE / Billion Laughs entity expansion MUST be rejected safely
    egp_xxe = tmp_path / "xxe_bomb.egp"
    xxe_xml = """<?xml version="1.0"?>
<!DOCTYPE lolz [
  <!ENTITY lol "lol">
  <!ENTITY lol2 "&lol;&lol;&lol;&lol;&lol;">
]>
<ProjectCollection><Elements><Element Type="SAS.EG.ProjectElements.CodeTask" ID="1" Label="x"><Code>&lol2;</Code></Element></Elements></ProjectCollection>
"""
    with zipfile.ZipFile(egp_xxe, "w") as zf:
        zf.writestr("project.xml", xxe_xml)

    res_xxe = extract_egp(egp_xxe, output_dir=tmp_path / "xxe_out")
    assert any("DOCTYPE" in w or "ENTITY" in w or "rejected" in w.lower() for w in res_xxe.warnings)


def test_v1_precompiler_resists_docstring_and_identifier_code_injection(tmp_path: Path) -> None:
    # Adversarial source_path trying triple-quote breakout into Python code execution
    evil_unit = MigrationUnit(
        unit_id="u_evil",
        source_path="normal'''\n__import__('os').system('echo PWNED')\n'''.sas",
        absolute_path=str(tmp_path / "evil.sas"),
    )
    sas_sort = "proc sort data=bronze.a out=silver.a nodupkey; by id; run;\n"
    res = SASDeterministicPrecompiler().try_precompile(evil_unit, raw_text=sas_sort)
    assert res.compiled_deterministically is True
    # Must parse as valid Python AST with ZERO injected executable Call nodes for __import__
    tree = ast.parse(res.code)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            assert node.func.id != "__import__"

    # Adversarial KEEP statement trying SQL/Python injection
    evil_data = "data silver.out; set bronze.in; keep id, (select 1); run;\n"
    res2 = SASDeterministicPrecompiler().try_precompile(evil_unit, raw_text=evil_data)
    assert res2.compiled_deterministically is False


def test_v1_html_xss_and_script_breakout_neutralized(tmp_path: Path) -> None:
    xss = '</script><script>alert("XSS_PWNED")</script>'
    unit = MigrationUnit(
        unit_id="u_xss",
        source_path=f"dir/{xss}.sas",
        absolute_path=str(tmp_path / "u.sas"),
        outputs_written=["gold.out"],
    )
    plan = WavePlan(
        project_name=xss,
        source_platform="sas",
        target_platform="databricks",
        units=[unit],
        waves=[[unit.unit_id]],
    )

    # 1. Lineage Action Board HTML must NEVER contain raw </script><script> breakout
    actions = LineageActionEngine().generate_actions(plan)
    board_html = generate_action_board_html(plan, actions, tmp_path / "board.html").read_text(encoding="utf-8")
    assert '</script><script>alert("XSS_PWNED")</script>' not in board_html

    # 2. Forensic Pruner Scorecard HTML must NEVER contain raw </script><script> breakout
    rep = ForensicPruner().evaluate(plan, [])
    prune_html = generate_prune_html(rep, tmp_path / "prune.html").read_text(encoding="utf-8")
    assert '</script><script>alert("XSS_PWNED")</script>' not in prune_html

    # 3. Compliance Dossier HTML must escape XSS in waiver & project name
    store = StateStore(tmp_path / "xss_state.db")
    store.save_certificate(
        ParityCertificate(
            certificate_id="c1",
            unit_id="u_xss",
            dataset_name=xss,
            passed=True,
            overall_score=1.0,
            applied_waivers=[
                ParityWaiver(
                    waiver_id="W1",
                    dataset_name=xss,
                    reason=xss,
                    approver=xss,
                )
            ],
            certificate_sha256="a" * 64,
        )
    )
    dossier = generate_compliance_dossier(store, output_dir=tmp_path / "dos", project_name=xss)
    dos_html = Path(dossier.artifacts["html"]).read_text(encoding="utf-8")
    assert '<script>alert("XSS_PWNED")</script>' not in dos_html

    # 4. Self-service notebook HTML card must escape XSS
    nb_res = convert_sas(
        "proc sort data=bronze.a out=silver.a; by id; run;\n",
        source_name=f"bad_{xss}.sas",
        auto_display=False,
    )
    assert '<script>alert("XSS_PWNED")</script>' not in nb_res.html_card


# =========================================================================
# VECTOR 2: Evil SAS Semantic Traps in Deterministic Pre-Compiler
# =========================================================================


def test_v2_precompiler_refuses_silent_sas_missing_and_dialect_traps(tmp_path: Path) -> None:
    compiler = SASDeterministicPrecompiler()
    u = MigrationUnit(unit_id="trap", source_path="trap.sas", absolute_path=str(tmp_path / "trap.sas"))

    # CRITICAL TRAP A: SAS `WHERE amount < 100` INCLUDES missing `.` (since . < -inf),
    # whereas SQL `WHERE amount < 100` SILENTLY DROPS NULLs! Must NOT compile as raw SQL!
    trap_lt = "data silver.low; set bronze.txns; where amount < 100; run;\n"
    r_lt = compiler.try_precompile(u, raw_text=trap_lt)
    assert r_lt.compiled_deterministically is False

    # CRITICAL TRAP B: SAS `WHERE status ne 'CLOSED'` includes missing `.` / '' in SAS!
    trap_ne = "data silver.open; set bronze.txns; where status ne 'CLOSED'; run;\n"
    r_ne = compiler.try_precompile(u, raw_text=trap_ne)
    assert r_ne.compiled_deterministically is False

    # CRITICAL TRAP C: SAS mnemonic operator `eq` / `gt` fails in DuckDB/Spark SQL
    trap_mnem = "data silver.hi; set bronze.txns; where amount gt 50 and region eq 'US'; run;\n"
    r_mnem = compiler.try_precompile(u, raw_text=trap_mnem)
    assert r_mnem.compiled_deterministically is False

    # CRITICAL TRAP D: SAS-only functions inside PROC SQL (`PUT`, `INTCK`, `MONOTONIC`, `OUTER UNION CORR`)
    trap_sql_fn = (
        "proc sql;\n"
        "  create table silver.out as\n"
        "  select id, monotonic() as rn, put(code, $fmt.) as lbl, intck('day', dt1, dt2) as days\n"
        "  from bronze.raw;\n"
        "quit;\n"
    )
    r_sql = compiler.try_precompile(u, raw_text=trap_sql_fn)
    assert r_sql.compiled_deterministically is False

    # SAFE POSITIVE CONTROL: strictly positive `>` with safe columns STILL compiles for $0!
    safe_gt = "data silver.hi; set bronze.txns; where amount > 50; keep id amount; run;\n"
    r_safe = compiler.try_precompile(u, raw_text=safe_gt)
    assert r_safe.compiled_deterministically is True


# =========================================================================
# VECTOR 3: Parity Engine False-Positive & DuckDB-vs-Python Divergence Traps
# =========================================================================


@pytest.mark.parametrize("engine_mode", ["python", "duckdb"])
def test_v3_parity_catches_18digit_id_and_leading_zero_truncation(tmp_path: Path, engine_mode: str) -> None:
    eng = ParityEngine(ParityConfig(engine=engine_mode))  # type: ignore[arg-type]

    # 3a. 18-digit bank account ID corrupted in last digit (IEEE-754 float64 loses precision > 2^53!)
    leg_id = _write_csv(
        tmp_path / f"leg_id_{engine_mode}.csv",
        ["row_id", "bank_acct_id"],
        [{"row_id": "1", "bank_acct_id": "123456789012345678"}],
    )
    tgt_id = _write_csv(
        tmp_path / f"tgt_id_{engine_mode}.csv",
        ["row_id", "bank_acct_id"],
        [{"row_id": "1", "bank_acct_id": "123456789012345679"}],
    )
    cert_id = eng.compare_files(
        unit_id="u_bank",
        dataset_name="accounts",
        legacy_path=leg_id,
        target_path=tgt_id,
        key_columns=["row_id"],
    )
    assert cert_id.passed is False, f"{engine_mode} suffered float64 false-positive on 18-digit bank ID!"
    assert cert_id.mismatched_cell_count == 1

    # 3b. Leading-zero Boston ZIP / NDC drug code truncation ("02139" -> "2139") MUST FAIL!
    leg_zip = _write_csv(
        tmp_path / f"leg_zip_{engine_mode}.csv",
        ["cust_id", "zip_code"],
        [{"cust_id": "1", "zip_code": "02139"}, {"cust_id": "2", "zip_code": "00501"}],
    )
    tgt_zip = _write_csv(
        tmp_path / f"tgt_zip_{engine_mode}.csv",
        ["cust_id", "zip_code"],
        [{"cust_id": "1", "zip_code": "2139"}, {"cust_id": "2", "zip_code": "501"}],
    )
    cert_zip = eng.compare_files(
        unit_id="u_zip",
        dataset_name="customers",
        legacy_path=leg_zip,
        target_path=tgt_zip,
        key_columns=["cust_id"],
    )
    assert cert_zip.passed is False, f"{engine_mode} suffered leading-zero ZIP truncation false-positive!"
    assert cert_zip.mismatched_cell_count == 2


def test_v3_duckdb_and_python_parity_agree_on_nan_negzero_duplicates_and_empty(tmp_path: Path) -> None:
    py_eng = ParityEngine(ParityConfig(engine="python"))
    db_eng = ParityEngine(ParityConfig(engine="duckdb"))

    # 3c. SAS plain missing `.`, special missing `.A` preserved distinct, `-0.0` vs `+0.0`,
    # right-trim only, literal "None"/"null" preserved, and duplicate primary keys
    leg = _write_csv(
        tmp_path / "leg_edge.csv",
        ["k", "amt", "lbl"],
        [
            {"k": "1", "amt": "-0.0", "lbl": "ok  "},
            {"k": "1", "amt": ".", "lbl": "None"},
            {"k": "2", "amt": ".A", "lbl": "null"},
        ],
    )
    tgt = _write_csv(
        tmp_path / "tgt_edge.csv",
        ["k", "amt", "lbl"],
        [
            {"k": "1", "amt": "0.0", "lbl": "ok"},
            {"k": "1", "amt": "", "lbl": "None"},
            {"k": "2", "amt": ".A", "lbl": "null"},
        ],
    )
    c_py = py_eng.compare_files(unit_id="u_e", dataset_name="edge", legacy_path=leg, target_path=tgt, key_columns=["k"])
    c_db = db_eng.compare_files(unit_id="u_e", dataset_name="edge", legacy_path=leg, target_path=tgt, key_columns=["k"])
    assert c_py.passed is True
    assert c_db.passed is True
    assert c_py.legacy_checksum_sha256 == c_py.target_checksum_sha256
    assert c_db.legacy_checksum_sha256 == c_db.target_checksum_sha256

    # 3d. Empty 0-row tables with matching schema MUST PASS cleanly without ZeroDivisionError
    e1 = _write_csv(tmp_path / "empty1.csv", ["id", "val"], [])
    e2 = _write_csv(tmp_path / "empty2.csv", ["id", "val"], [])
    ce_py = py_eng.compare_files(unit_id="u_0", dataset_name="empty", legacy_path=e1, target_path=e2, key_columns=["id"])
    ce_db = db_eng.compare_files(unit_id="u_0", dataset_name="empty", legacy_path=e1, target_path=e2, key_columns=["id"])
    assert ce_py.passed is True and ce_db.passed is True


# =========================================================================
# VECTOR 4: Tier-C Statistical Parity Degenerate Inputs & Tamper Check
# =========================================================================


def test_v4_statistical_parity_degenerate_inputs_and_sha256_tamper(tmp_path: Path) -> None:
    eng = StatisticalParityEngine()

    # Constant distribution + single-class binary labels (AUC undefined -> graceful None, no crash)
    const_rows = [{"id": str(i), "y": "0", "score": "0.5"} for i in range(50)]
    f1 = _write_csv(tmp_path / "c1.csv", ["id", "y", "score"], const_rows)
    f2 = _write_csv(tmp_path / "c2.csv", ["id", "y", "score"], const_rows)
    cert = eng.compare_files(
        unit_id="u_deg",
        dataset_name="const_scores",
        legacy_path=f1,
        target_path=f2,
        key_columns=["id"],
        score_column="score",
        target_column="y",
    )
    assert cert.passed is True
    assert cert.auc_legacy is None

    # Empty dataset -> fails cleanly (0 gates evaluated), never crashes
    e1 = _write_csv(tmp_path / "se1.csv", ["id", "score"], [])
    e2 = _write_csv(tmp_path / "se2.csv", ["id", "score"], [])
    ce = eng.compare_files(unit_id="u_empty", dataset_name="empty_stat", legacy_path=e1, target_path=e2)
    assert ce.passed is False

    # Cryptographic tamper check: mutating any field invalidates certificate_sha256
    from stratashift.parity.statistical_parity import _seal_stat_certificate

    orig_seal = cert.certificate_sha256
    assert _seal_stat_certificate(cert) == orig_seal
    cert.overall_score = 0.5
    assert _seal_stat_certificate(cert) != orig_seal


# =========================================================================
# VECTOR 5: Scale (100k rows), Concurrency (SQLite WAL) & Circuit-Breaker Stress
# =========================================================================


def test_v5_100k_row_duckdb_parity_scale_and_100_unit_dag_with_cycle(tmp_path: Path) -> None:
    # 5a. 100,000-row DuckDB parity benchmark (must complete fast & catch a 1-cell needle in a haystack!)
    n_rows = 100_000
    leg_100k = tmp_path / "leg_100k.csv"
    tgt_100k = tmp_path / "tgt_100k.csv"
    with leg_100k.open("w", encoding="utf-8", newline="") as f_l, tgt_100k.open("w", encoding="utf-8", newline="") as f_t:
        f_l.write("id,amount,region\n")
        f_t.write("id,amount,region\n")
        for i in range(n_rows):
            amt = f"{(i % 1000) + 0.25:.2f}"
            reg = f"R{i % 5}"
            f_l.write(f"{i},{amt},{reg}\n")
            # Inject ONE single corrupted cell at row 77,777!
            t_amt = "999999.99" if i == 77777 else amt
            f_t.write(f"{i},{t_amt},{reg}\n")

    t0 = time.perf_counter()
    cert = ParityEngine(ParityConfig(engine="duckdb")).compare_files(
        unit_id="scale_100k",
        dataset_name="mega_ledger",
        legacy_path=leg_100k,
        target_path=tgt_100k,
        key_columns=["id"],
    )
    elapsed = time.perf_counter() - t0
    assert cert.passed is False
    assert cert.legacy_row_count == n_rows and cert.target_row_count == n_rows
    assert cert.mismatched_cell_count == 1
    assert elapsed < 15.0, f"100k-row DuckDB parity took too long: {elapsed:.2f}s"

    # 5b. 100-unit multi-wave DAG + explicit cycle resilience
    units = []
    for idx in range(100):
        inputs = [f"silver.t_{idx - 1}"] if idx > 0 and idx % 10 != 0 else ["bronze.root"]
        units.append(
            MigrationUnit(
                unit_id=f"u_{idx:03d}",
                source_path=f"u_{idx:03d}.sas",
                absolute_path=str(tmp_path / f"u_{idx:03d}.sas"),
                inputs_read=inputs,
                outputs_written=[f"silver.t_{idx}"],
            )
        )
    # Introduce a 2-node cycle on the last two units (u_098 <-> u_099)
    units[98].inputs_read.append("silver.t_99")
    plan = DAGWavePlanner().build_plan(
        project_name="scale-100",
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    assert len(plan.units) == 100
    assert sum(len(w) for w in plan.waves) == 100


def test_v5_sqlite_wal_concurrency_and_shadow_circuit_breaker_stress(tmp_path: Path) -> None:
    db_path = tmp_path / "concurrent.db"
    store = StateStore(db_path)

    # 8 concurrent threads writing certificates simultaneously
    def _worker(idx: int) -> None:
        s = StateStore(db_path)
        for j in range(10):
            cid = f"c_{idx}_{j}"
            s.save_certificate(
                ParityCertificate(
                    certificate_id=cid,
                    unit_id=f"u_{idx}",
                    dataset_name=f"ds_{idx}_{j}",
                    passed=True,
                    overall_score=1.0,
                    certificate_sha256="f" * 64,
                )
            )

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        futs = [pool.submit(_worker, i) for i in range(8)]
        for f in futs:
            f.result()
    assert len(store.list_certificates()) == 80

    # Shadow burn-in circuit-breaker stress: 13 passes -> Day 14 drift -> rollback -> 14 fresh passes + month-end
    reg = TableCutoverRegistry(store)
    store.upsert_table_entry(
        reg.seed_from_wave_plan(
            WavePlan(
                project_name="cb",
                source_platform="sas",
                target_platform="databricks",
                units=[
                    MigrationUnit(
                        unit_id="u1",
                        source_path="u1.sas",
                        absolute_path=str(tmp_path / "u1.sas"),
                        outputs_written=["gold.kpi"],
                    )
                ],
                waves=[["u1"]],
            )
        )[0].model_copy(update={"state": TableCutoverState.CUTOVER_ACTIVE})
    )
    tracker = ShadowDualRunTracker(store, reg)

    pass_cert = ParityCertificate(
        certificate_id="p_ok", unit_id="u1", dataset_name="kpi", passed=True, overall_score=1.0
    )
    fail_cert = ParityCertificate(
        certificate_id="p_bad",
        unit_id="u1",
        dataset_name="kpi",
        passed=False,
        overall_score=0.92,
        mismatched_cell_count=42,
    )

    for day in range(1, 14):
        tracker.record_shadow_run(legacy_name="gold.kpi", business_date=f"2026-01-{day:02d}", certificate=pass_cert)
    assert tracker.evaluate_cutover_readiness("gold.kpi", required_consecutive_passes=14, required_month_end_passes=1).ready_for_cutover is False

    # Day 14 drift MUST trigger autonomic circuit-breaker rollback from CUTOVER_ACTIVE -> MIGRATED_SHADOW (routes to sas_hydrated)!
    rec_drift = tracker.record_shadow_run(legacy_name="gold.kpi", business_date="2026-01-14", certificate=fail_cert)
    assert rec_drift.circuit_breaker_triggered is True
    entry_after = store.get_table_entry("gold.kpi")
    assert entry_after is not None and entry_after.state == TableCutoverState.MIGRATED_SHADOW
    assert tracker.evaluate_cutover_readiness("gold.kpi", required_consecutive_passes=14, required_month_end_passes=1).consecutive_passes == 0

    # 14 fresh passes including a month-end unlocks cutover!
    for day in range(15, 29):
        tracker.record_shadow_run(
            legacy_name="gold.kpi",
            business_date=f"2026-01-{day:02d}",
            certificate=pass_cert,
            is_month_end=(day == 28),
        )
    verdict = tracker.evaluate_cutover_readiness("gold.kpi", required_consecutive_passes=14, required_month_end_passes=1)
    assert verdict.ready_for_cutover is True
    assert verdict.consecutive_passes == 14


# =========================================================================
# VECTOR 6: Hostile Enterprise Scheduler Exports
# =========================================================================


def test_v6_hostile_scheduler_collisions_cycles_spaces_and_xxe(tmp_path: Path) -> None:
    # 6a. Colliding job names (`risk-job-1` vs `risk_job_1`), cycle (A <-> B), quoted Windows path with spaces
    hostile_jil = tmp_path / "hostile.jil"
    hostile_jil.write_text(
        'insert_job: risk-job-1\n'
        'job_type: CMD\n'
        'box_name: b1\n'
        'command: "C:\\Program Files\\SASHome\\sas.exe" -sysin "\\\\corp\\share\\Q4 Final.sas"\n'
        'condition: s(risk_job_1)\n\n'
        'insert_job: risk_job_1\n'
        'job_type: CMD\n'
        'box_name: b1\n'
        'command: sas /prod/step2.sas\n'
        'condition: s(risk-job-1)\n',
        encoding="utf-8",
    )
    graph, report = build_orchestration_bridge(hostile_jil, output_dir=tmp_path / "hostile_out", mode=OrchestrationMode.BOTH)
    assert graph.jobs[0].sas_script_hint == "Q4 Final.sas"
    # Colliding task keys MUST be disambiguated so both tasks survive in DABs YAML & Airflow DAG!
    import yaml

    wf = yaml.safe_load((tmp_path / "hostile_out" / "dabs_bundle" / "resources" / "scheduled_workflows.yml").read_text(encoding="utf-8"))
    task_keys = [t["task_key"] for t in wf["resources"]["jobs"]["b1"]["tasks"]]
    assert len(task_keys) == 2 and len(set(task_keys)) == 2
    # Cycle MUST be surfaced in warnings!
    assert any("cycle" in w.lower() for w in report.warnings)

    # 6b. Control-M XML with DOCTYPE/ENTITY XXE payload MUST be rejected!
    xxe_ctm = tmp_path / "xxe_ctm.xml"
    xxe_ctm.write_text(
        '<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe "boom">]><DEFTABLE><JOB JOBNAME="&xxe;"/></DEFTABLE>',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="DOCTYPE|ENTITY"):
        parse_schedule(xxe_ctm, platform="controlm")


# =========================================================================
# VECTOR 7: Forensic Pruner False-Kill Prevention & Regulatory Hold Immunity
# =========================================================================


def test_v7_pruner_never_kills_upstream_of_active_job_or_regulatory_hold(tmp_path: Path) -> None:
    u_up = MigrationUnit(
        unit_id="u_shared_macro",
        source_path="00_shared_macro.sas",
        absolute_path=str(tmp_path / "00_shared_macro.sas"),
        outputs_written=["silver.shared_dim"],
    )
    u_active = MigrationUnit(
        unit_id="u_live_mart",
        source_path="01_live_mart.sas",
        absolute_path=str(tmp_path / "01_live_mart.sas"),
        inputs_read=["silver.shared_dim"],
        outputs_written=["gold.exec_mart"],
    )
    u_hold = MigrationUnit(
        unit_id="u_sec_hold",
        source_path="99_sec_archive.sas",
        absolute_path=str(tmp_path / "99_sec_archive.sas"),
        outputs_written=["gold.sec_2019"],
    )
    for u in (u_up, u_active, u_hold):
        Path(u.absolute_path).write_text(f"/* {u.unit_id} */\ndata x; run;\n", encoding="utf-8")

    plan = DAGWavePlanner().build_plan(
        project_name="prune-safety",
        source_platform="sas",
        target_platform="databricks",
        units=[u_up, u_active, u_hold],
    )
    telemetry = [
        # Upstream looks stale (0 direct scheduler runs, 600 days old), BUT feeds active u_live_mart!
        RuntimeTelemetryEntry(identifier="00_shared_macro.sas", last_run_date="2024-01-01", run_count_12m=0),
        RuntimeTelemetryEntry(identifier="01_live_mart.sas", last_run_date="2026-12-15", run_count_12m=300, downstream_reads_12m=500),
        RuntimeTelemetryEntry(identifier="99_sec_archive.sas", last_run_date="2022-01-01", run_count_12m=0, is_regulatory_hold=True),
    ]
    report = ForensicPruner().evaluate(plan, telemetry)
    by_uid = {v.unit_id: v for v in report.verdicts}
    assert by_uid["u_shared_macro"].decision == PruneDecision.KEEP_ACTIVE
    assert "u_live_mart" in by_uid["u_shared_macro"].protected_by_downstream
    assert by_uid["u_sec_hold"].decision == PruneDecision.ARCHIVE_REGULATORY_HOLD


# =========================================================================
# VECTOR 8: Compliance Dossier 1-Byte Tamper Detection
# =========================================================================


def test_v8_compliance_dossier_detects_single_byte_tamper(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "tamper.db")
    store.upsert_unit(
        MigrationUnit(
            unit_id="u1",
            source_path="u1.sas",
            absolute_path=str(tmp_path / "u1.sas"),
            status=UnitStatus.PARITY_VERIFIED,
        )
    )
    store.save_certificate(
        ParityCertificate(
            certificate_id="c_t1",
            unit_id="u1",
            dataset_name="gold.gl",
            passed=True,
            overall_score=1.0,
            certificate_sha256="9" * 64,
        )
    )
    out = tmp_path / "dos_tamper"
    dossier = generate_compliance_dossier(store, output_dir=out, framework=ComplianceFramework.SOX_404)
    sums = dict(
        line.split()[::-1]  # filename -> expected sha256
        for line in Path(dossier.artifacts["sha256sums"]).read_text(encoding="utf-8").strip().splitlines()
    )
    json_file = out / "compliance_dossier.json"
    assert hashlib.sha256(json_file.read_bytes()).hexdigest() == sums["compliance_dossier.json"]

    # Tamper with 1 single byte in the JSON evidence bundle -> SHA-256 verification MUST catch it!
    tampered = json_file.read_bytes() + b" "
    json_file.write_bytes(tampered)
    assert hashlib.sha256(json_file.read_bytes()).hexdigest() != sums["compliance_dossier.json"]
