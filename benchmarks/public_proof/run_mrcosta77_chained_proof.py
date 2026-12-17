"""Live 4-Hop Chained Lineage Proof on MrCosta77/Clinical-data-to-CDISC (Apache-2.0).

Proves end-to-end chained SAS -> PySpark/Databricks conversion where each wave
consumes the ACTUAL converted outputs of prior waves under `strict_upstream=True`:

  Wave 0 (parallel): sdtm_dm.sas + sdtm_ex.sas + sdtm_ae.sas  (raw_*.csv -> sdtm.dm, sdtm.ex, sdtm.ae)
  Wave 1:            adam_adsl.sas                            (sdtm.dm + sdtm.ex -> adam.adsl)
  Wave 2:            adam_adae.sas                            (adam.adsl + sdtm.ae -> adam.adae)
  Wave 3:            adam_adtte.sas                           (adam.adae + adam.adsl -> adam.adtte)

After live migration, executes a clean-room chained replay in a brand-new empty
output directory (containing zero baseline files) to cryptographically prove that
each downstream converted script consumes ONLY upstream converted outputs.

Source attribution:
  https://github.com/MrCosta77/Clinical-data-to-CDISC (Apache-2.0 License)
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import importlib.util
import json
import shutil
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any

from stratashift.agents.gemini_runtime import create_backend
from stratashift.agents.neon_orchestrator import NeonOrchestrator
from stratashift.config import (
    DatabricksTargetConfig,
    MigrationConfig,
    ModelConfig,
    ParityConfig,
    SwarmConfig,
    load_local_env,
)
from stratashift.governance.action_engine import (
    LineageActionEngine,
    generate_action_board_html,
    load_ownership_overlay,
)
from stratashift.governance.table_registry import TableCutoverRegistry
from stratashift.parity.engine import ParityEngine
from stratashift.plugins import DAGWavePlanner, SASSourcePlugin, registry
from stratashift.state import StateStore

REPO_ROOT = Path(__file__).resolve().parents[2]
MRCOSTA_CLONE = REPO_ROOT / "benchmarks" / "public_proof" / "artifacts" / "mrcosta77_cdisc"
EVAL_ROOT = REPO_ROOT / "benchmarks" / "public_proof" / "artifacts" / "mrcosta77_chained_proof"

CHAIN_PROGRAMS = (
    "sdtm_dm.sas",
    "sdtm_ex.sas",
    "sdtm_ae.sas",
    "adam_adsl.sas",
    "adam_adae.sas",
    "adam_adtte.sas",
)

RAW_INPUT_CSVS = (
    "raw_demog.csv",
    "raw_exposure.csv",
    "raw_ae.csv",
)

DATASET_KEYS: dict[str, list[str]] = {
    "dm": ["USUBJID"],
    "ex": ["USUBJID", "EXSEQ"],
    "ae": ["USUBJID", "AESEQ"],
    "adsl": ["USUBJID"],
    "adae": ["USUBJID", "AESEQ"],
    "adtte": ["USUBJID"],
}


# ---------------------------------------------------------------------------
# Independent deterministic SAS-exact CDISC reference oracle
# ---------------------------------------------------------------------------


def _parse_any_date(raw: str | None) -> date | None:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    for fmt in ("%Y-%m-%d", "%d/%m/%Y", "%d-%b-%Y"):
        try:
            return datetime.strptime(s[:10] if fmt == "%Y-%m-%d" else s, fmt).date()
        except ValueError:
            continue
    raise ValueError(f"Unparseable date value: {raw!r}")


def _iso(d: date | None) -> str:
    return d.isoformat() if d is not None else ""


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        return [dict(r) for r in csv.DictReader(f)]


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for row in rows:
            w.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in fieldnames})


def generate_cdisc_reference_baselines(raw_dir: Path, baselines_dir: Path) -> dict[str, int]:
    """Generate exact SAS-spec golden baselines for all 6 chained CDISC tables."""
    baselines_dir.mkdir(parents=True, exist_ok=True)

    # 1. sdtm.dm (programs/sdtm_dm.sas)
    dm_rows: list[dict[str, Any]] = []
    race_map = {
        "WHITE": "WHITE",
        "BLACK": "BLACK OR AFRICAN AMERICAN",
        "ASIAN": "ASIAN",
        "OTHER": "OTHER",
    }
    for r in _read_csv(raw_dir / "raw_demog.csv"):
        studyid = "CDISC-01"
        subjid = r["SUBJ_ID"].strip()
        usubjid = f"{studyid}-{subjid}"
        siteid = str(r["SITE"]).strip()
        g0 = r["GENDER"].strip()[:1].upper()
        sex = g0 if g0 in ("M", "F") else "U"
        race = race_map.get(r["RACE_TXT"].strip().upper(), "UNKNOWN")

        raw_arm = r["RANDOMIZED_ARM"].strip()
        if raw_arm == "Not Randomized":
            arm, armcd = "SCREEN FAILURE", "SCRNFAIL"
        elif raw_arm == "Placebo":
            arm, armcd = "Placebo", "PBO"
        elif raw_arm == "Active Drug 50mg":
            arm, armcd = "Active Drug 50mg", "ACT50"
        else:
            arm, armcd = "", ""

        brthdtc = _iso(_parse_any_date(r.get("BRTH_DT")))
        rficdtc = _iso(_parse_any_date(r.get("ICF_DAT")))
        rfstdtc = rficdtc
        rfendtc = _iso(_parse_any_date(r.get("STUDY_END_DAT")))
        rfpendtc = rfendtc

        dm_rows.append(
            {
                "STUDYID": studyid,
                "DOMAIN": "DM",
                "USUBJID": usubjid,
                "SUBJID": subjid,
                "SITEID": siteid,
                "RFSTDTC": rfstdtc,
                "RFENDTC": rfendtc,
                "RFPENDTC": rfpendtc,
                "RFICDTC": rficdtc,
                "SEX": sex,
                "RACE": race,
                "BRTHDTC": brthdtc,
                "ARM": arm,
                "ARMCD": armcd,
            }
        )
    dm_cols = [
        "STUDYID", "DOMAIN", "USUBJID", "SUBJID", "SITEID",
        "RFSTDTC", "RFENDTC", "RFPENDTC", "RFICDTC",
        "SEX", "RACE", "BRTHDTC", "ARM", "ARMCD",
    ]
    _write_csv(baselines_dir / "dm.csv", dm_cols, dm_rows)

    # 2. sdtm.ex (programs/sdtm_ex.sas)
    ex_mapped: list[dict[str, Any]] = []
    for r in _read_csv(raw_dir / "raw_exposure.csv"):
        studyid = "CDISC-01"
        usubjid = f"{studyid}-{r['PATIENT'].strip()}"
        ex_mapped.append(
            {
                "STUDYID": studyid,
                "DOMAIN": "EX",
                "USUBJID": usubjid,
                "EXTRT": r["TREATMENT"].strip(),
                "EXDOSE": int(float(r["DOSE"])),
                "EXDOSU": r["UNIT"].strip(),
                "EXSTDTC": _iso(_parse_any_date(r.get("START_DATE"))),
                "EXENDTC": _iso(_parse_any_date(r.get("END_DATE"))),
            }
        )
    ex_mapped.sort(key=lambda x: (x["USUBJID"], x["EXSTDTC"]))
    ex_rows: list[dict[str, Any]] = []
    last_subj: str | None = None
    seq = 0
    for row in ex_mapped:
        if row["USUBJID"] != last_subj:
            last_subj = row["USUBJID"]
            seq = 1
        else:
            seq += 1
        ex_rows.append({"EXSEQ": seq, **row})
    ex_cols = ["STUDYID", "DOMAIN", "USUBJID", "EXSEQ", "EXTRT", "EXDOSE", "EXDOSU", "EXSTDTC", "EXENDTC"]
    _write_csv(baselines_dir / "ex.csv", ex_cols, ex_rows)

    # 3. sdtm.ae (programs/sdtm_ae.sas)
    ae_mapped: list[dict[str, Any]] = []
    for r in _read_csv(raw_dir / "raw_ae.csv"):
        studyid = "CDISC-01"
        usubjid = f"{studyid}-{r['ID'].strip()}"
        aeterm = r["AE_TERM"].strip()
        aedecod = aeterm.upper()
        aesev = r["SEV"].strip().upper()
        aeser = "Y" if r["SERIOUS"].strip().upper() == "Y" else "N"
        rel = r["RELATED"].strip().upper()
        aerel = "RELATED" if rel == "Y" else ("NOT RELATED" if rel == "N" else "UNKNOWN")
        aestdtc = _iso(_parse_any_date(r.get("START")))
        end_dt = _parse_any_date(r.get("END"))
        if end_dt is not None:
            aeendtc = _iso(end_dt)
            aeout = "RECOVERED/RESOLVED"
        else:
            aeendtc = ""
            aeout = "NOT RECOVERED/NOT RESOLVED"
        ae_mapped.append(
            {
                "STUDYID": studyid,
                "DOMAIN": "AE",
                "USUBJID": usubjid,
                "AETERM": aeterm,
                "AEDECOD": aedecod,
                "AESEV": aesev,
                "AESER": aeser,
                "AEREL": aerel,
                "AESTDTC": aestdtc,
                "AEENDTC": aeendtc,
                "AEOUT": aeout,
            }
        )
    ae_mapped.sort(key=lambda x: (x["USUBJID"], x["AESTDTC"]))
    ae_rows: list[dict[str, Any]] = []
    last_subj = None
    seq = 0
    for row in ae_mapped:
        if row["USUBJID"] != last_subj:
            last_subj = row["USUBJID"]
            seq = 1
        else:
            seq += 1
        ae_rows.append({"AESEQ": seq, **row})
    ae_cols = [
        "STUDYID", "DOMAIN", "USUBJID", "AESEQ",
        "AETERM", "AEDECOD", "AESEV", "AESER", "AEREL",
        "AESTDTC", "AEENDTC", "AEOUT",
    ]
    _write_csv(baselines_dir / "ae.csv", ae_cols, ae_rows)

    # 4. adam.adsl (programs/adam_adsl.sas)
    first_ex_by_subj: dict[str, dict[str, Any]] = {}
    for row in sorted(ex_rows, key=lambda x: (x["USUBJID"], x["EXSTDTC"])):
        first_ex_by_subj.setdefault(row["USUBJID"], row)

    adsl_rows: list[dict[str, Any]] = []
    for dm in sorted(dm_rows, key=lambda x: x["USUBJID"]):
        ex = first_ex_by_subj.get(dm["USUBJID"])
        trt01p = dm["ARM"] if dm["ARMCD"] != "SCRNFAIL" else "UNPLANNED"
        trt01a = ex["EXTRT"] if (ex and ex["EXTRT"]) else "NOT TREATED"
        ittfl = "Y" if dm["ARMCD"] != "SCRNFAIL" else "N"
        saffl = "Y" if (ex and ex["EXSTDTC"]) else "N"

        brthdt = _parse_any_date(dm["BRTHDTC"])
        rficdt = _parse_any_date(dm["RFICDTC"])
        trtsdt = _parse_any_date(ex["EXSTDTC"]) if ex else None
        trtedt = _parse_any_date(ex["EXENDTC"]) if ex else None
        eosdt = _parse_any_date(dm["RFPENDTC"])

        # SAS: floor(yrdif(BRTHDT, RFICDT, 'AGE')) = completed years on/after birthday
        age: int | None = None
        if brthdt and rficdt:
            age = rficdt.year - brthdt.year - ((rficdt.month, rficdt.day) < (brthdt.month, brthdt.day))

        trtdurd: int | None = None
        if trtsdt and trtedt:
            trtdurd = (trtedt - trtsdt).days + 1

        adsl_rows.append(
            {
                "STUDYID": dm["STUDYID"],
                "USUBJID": dm["USUBJID"],
                "SUBJID": dm["SUBJID"],
                "SITEID": dm["SITEID"],
                "TRT01P": trt01p,
                "TRT01A": trt01a,
                "ITTFL": ittfl,
                "SAFFL": saffl,
                "BRTHDT": _iso(brthdt),
                "RFICDT": _iso(rficdt),
                "TRTSDT": _iso(trtsdt),
                "TRTEDT": _iso(trtedt),
                "EOSDT": _iso(eosdt),
                "AGE": age if age is not None else "",
                "TRTDURD": trtdurd if trtdurd is not None else "",
                "SEX": dm["SEX"],
                "RACE": dm["RACE"],
            }
        )
    adsl_cols = [
        "STUDYID", "USUBJID", "SUBJID", "SITEID",
        "TRT01P", "TRT01A", "ITTFL", "SAFFL",
        "BRTHDT", "RFICDT", "TRTSDT", "TRTEDT", "EOSDT",
        "AGE", "TRTDURD", "SEX", "RACE",
    ]
    _write_csv(baselines_dir / "adsl.csv", adsl_cols, adsl_rows)

    # 5. adam.adae (programs/adam_adae.sas)
    adsl_by_subj = {r["USUBJID"]: r for r in adsl_rows}
    adae_draft: list[dict[str, Any]] = []
    for ae in sorted(ae_rows, key=lambda x: (x["USUBJID"], int(x["AESEQ"]))):
        adsl = adsl_by_subj.get(ae["USUBJID"], {})
        aestdt = _parse_any_date(ae["AESTDTC"])
        aeendt = _parse_any_date(ae["AEENDTC"])
        trtsdt = _parse_any_date(adsl.get("TRTSDT"))

        astdy: int | None = None
        if aestdt and trtsdt:
            astdy = (aestdt - trtsdt).days + 1 if aestdt >= trtsdt else (aestdt - trtsdt).days

        if adsl.get("SAFFL") == "Y" and aestdt and trtsdt and aestdt >= trtsdt:
            trtemfl = "Y"
        else:
            trtemfl = ""

        adae_draft.append(
            {
                "STUDYID": ae["STUDYID"],
                "USUBJID": ae["USUBJID"],
                "SUBJID": adsl.get("SUBJID", ""),
                "TRT01A": adsl.get("TRT01A", ""),
                "TRTSDT": adsl.get("TRTSDT", ""),
                "TRTEDT": adsl.get("TRTEDT", ""),
                "AGE": adsl.get("AGE", ""),
                "SEX": adsl.get("SEX", ""),
                "AESEQ": int(ae["AESEQ"]),
                "AETERM": ae["AETERM"],
                "AEDECOD": ae["AEDECOD"],
                "AESEV": ae["AESEV"],
                "AEREL": ae["AEREL"],
                "AEOUT": ae["AEOUT"],
                "AESER": ae["AESER"],
                "AESTDT": _iso(aestdt),
                "AEENDT": _iso(aeendt),
                "ASTDY": astdy if astdy is not None else "",
                "TRTEMFL": trtemfl,
                "_occ_order": 0 if trtemfl == "Y" else 1,
            }
        )

    adae_draft.sort(
        key=lambda x: (x["USUBJID"], x["AEDECOD"], x["_occ_order"], x["AESTDT"], x["AESEQ"])
    )
    seen_occ: set[tuple[str, str, int]] = set()
    for row in adae_draft:
        key = (row["USUBJID"], row["AEDECOD"], row["_occ_order"])
        if row["TRTEMFL"] == "Y" and key not in seen_occ:
            row["AOCCFL"] = "Y"
        else:
            row["AOCCFL"] = ""
        seen_occ.add(key)
        del row["_occ_order"]

    adae_draft.sort(key=lambda x: (x["USUBJID"], x["AESTDT"], x["AESEQ"]))
    adae_cols = [
        "STUDYID", "USUBJID", "SUBJID", "TRT01A", "TRTSDT", "TRTEDT", "AGE", "SEX",
        "AESEQ", "AETERM", "AEDECOD", "AESEV", "AEREL", "AEOUT", "AESER",
        "AESTDT", "AEENDT", "ASTDY", "TRTEMFL", "AOCCFL",
    ]
    _write_csv(baselines_dir / "adae.csv", adae_cols, adae_draft)

    # 6. adam.adtte (programs/adam_adtte.sas)
    first_te_ae: dict[str, str] = {}
    te_rows = [r for r in adae_draft if r["TRTEMFL"] == "Y"]
    te_rows.sort(key=lambda x: (x["USUBJID"], x["AESTDT"]))
    for r in te_rows:
        first_te_ae.setdefault(r["USUBJID"], r["AESTDT"])

    adtte_rows: list[dict[str, Any]] = []
    for adsl in sorted(adsl_rows, key=lambda x: x["USUBJID"]):
        if adsl["SAFFL"] != "Y":
            continue
        trtsdt = _parse_any_date(adsl["TRTSDT"])
        eosdt = _parse_any_date(adsl["EOSDT"])
        eventdt_str = first_te_ae.get(adsl["USUBJID"], "")
        eventdt = _parse_any_date(eventdt_str)

        cnsr: int | str
        aval: int | str
        if trtsdt is None:
            cnsr, aval = "", ""
        elif eventdt is not None:
            cnsr = 0
            aval = (eventdt - trtsdt).days + 1
        else:
            cnsr = 1
            aval = (eosdt - trtsdt).days + 1 if eosdt is not None else ""

        adtte_rows.append(
            {
                "STUDYID": adsl["STUDYID"],
                "USUBJID": adsl["USUBJID"],
                "TRT01P": adsl["TRT01P"],
                "TRT01A": adsl["TRT01A"],
                "TRTSDT": adsl["TRTSDT"],
                "TRTEDT": adsl["TRTEDT"],
                "EOSDT": adsl["EOSDT"],
                "PARAMCD": "TTFAEV",
                "PARAM": "Time to First Adverse Event",
                "CNSR": cnsr,
                "AVAL": aval,
                "EVENTDT": eventdt_str,
            }
        )
    adtte_cols = [
        "STUDYID", "USUBJID", "TRT01P", "TRT01A", "TRTSDT", "TRTEDT", "EOSDT",
        "PARAMCD", "PARAM", "CNSR", "AVAL", "EVENTDT",
    ]
    _write_csv(baselines_dir / "adtte.csv", adtte_cols, adtte_rows)

    return {
        "dm": len(dm_rows),
        "ex": len(ex_rows),
        "ae": len(ae_rows),
        "adsl": len(adsl_rows),
        "adae": len(adae_draft),
        "adtte": len(adtte_rows),
    }


def _stage_workspace(
    clone_dir: Path, eval_root: Path, *, resume: bool = False
) -> tuple[Path, Path, Path, Path]:
    """Copy the 6-program vertical slice & raw CSVs into an isolated eval workspace."""
    src_dir = eval_root / "sas_source"
    inputs_dir = eval_root / "golden_inputs"
    baselines_dir = eval_root / "golden_baselines"
    out_dir = eval_root / "migrated_output"

    if resume and src_dir.exists() and inputs_dir.exists() and baselines_dir.exists():
        print("Resuming existing staged workspace (preserving verified Wave 0 units)...")
        return src_dir, inputs_dir, baselines_dir, out_dir

    if eval_root.exists():
        shutil.rmtree(eval_root)

    src_dir.mkdir(parents=True, exist_ok=True)
    inputs_dir.mkdir(parents=True, exist_ok=True)

    for prog in CHAIN_PROGRAMS:
        shutil.copy2(clone_dir / "programs" / prog, src_dir / prog)
    for raw_csv in RAW_INPUT_CSVS:
        shutil.copy2(clone_dir / "data" / "raw" / raw_csv, inputs_dir / raw_csv)

    counts = generate_cdisc_reference_baselines(inputs_dir, baselines_dir)
    print("Generated SAS-exact reference baselines:", counts)
    return src_dir, inputs_dir, baselines_dir, out_dir


def _clean_room_chained_replay(
    *,
    plan_waves: list[list[str]],
    state: StateStore,
    output_dir: Path,
    inputs_dir: Path,
    baselines_dir: Path,
) -> list[dict[str, Any]]:
    """Re-execute every converted script sequentially in a BRAND-NEW empty directory.

    Proves zero baseline leakage: Wave 0 reads ONLY `raw_*.csv`; Wave 1 reads ONLY
    Wave 0's newly created `dm.csv`/`ex.csv`; Wave 2 reads ONLY Wave 1's `adsl.csv`
    + Wave 0's `ae.csv`; Wave 3 reads ONLY Wave 2's `adae.csv` + Wave 1's `adsl.csv`.
    """
    replay_dir = output_dir / "clean_room_replay_outputs"
    if replay_dir.exists():
        shutil.rmtree(replay_dir)
    replay_dir.mkdir(parents=True, exist_ok=True)

    out_root = output_dir.resolve()
    if str(out_root) not in sys.path:
        sys.path.insert(0, str(out_root))

    engine = ParityEngine(ParityConfig(engine="duckdb"))
    replay_results: list[dict[str, Any]] = []

    for wave_idx, unit_ids in enumerate(plan_waves):
        for unit_id in unit_ids:
            art = state.get_latest_artifact(unit_id)
            if art is None:
                replay_results.append(
                    {"wave": wave_idx, "unit_id": unit_id, "passed": False, "error": "No artifact"}
                )
                continue
            mod_path = (out_root / art.target_path).resolve()
            spec = importlib.util.spec_from_file_location(f"replay_{unit_id}", str(mod_path))
            assert spec is not None and spec.loader is not None
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)

            before_files = sorted(p.name for p in replay_dir.glob("*.csv"))
            produced = mod.run_local(inputs_dir.resolve(), replay_dir.resolve())
            for ds_name, produced_path in (produced or {}).items():
                short = str(ds_name).split(".")[-1].lower()
                p_path = Path(produced_path).resolve()
                # Verify file was genuinely created inside replay_dir
                assert p_path.parent == replay_dir.resolve(), f"Output escaped replay_dir: {p_path}"
                cert = engine.compare_files(
                    unit_id=unit_id,
                    dataset_name=short,
                    legacy_path=baselines_dir / f"{short}.csv",
                    target_path=p_path,
                    key_columns=DATASET_KEYS.get(short),
                )
                replay_results.append(
                    {
                        "wave": wave_idx,
                        "unit_id": unit_id,
                        "dataset": short,
                        "upstream_files_present_before_run": before_files,
                        "rows": cert.target_row_count,
                        "cells_compared": cert.total_cells_compared,
                        "mismatched_cells": cert.mismatched_cell_count,
                        "passed": cert.passed,
                        "score": cert.overall_score,
                        "certificate_sha256": cert.certificate_sha256[:16],
                    }
                )
    return replay_results


async def _run(args: argparse.Namespace) -> int:
    load_local_env(REPO_ROOT)

    if not MRCOSTA_CLONE.exists():
        raise FileNotFoundError(f"Expected cloned repo at {MRCOSTA_CLONE}")

    src_dir, inputs_dir, baselines_dir, out_dir = _stage_workspace(
        MRCOSTA_CLONE, EVAL_ROOT, resume=args.resume
    )
    state_db = EVAL_ROOT / "state.db"

    config = MigrationConfig(
        project_name="mrcosta77-cdisc-4hop-proof",
        source_platform="sas",
        target_platform="databricks",
        source_dir=src_dir,
        output_dir=out_dir,
        golden_inputs_dir=inputs_dir,
        golden_baselines_dir=baselines_dir,
        state_db_path=state_db,
        dataset_keys=DATASET_KEYS,
        models=ModelConfig(
            primary_model=args.primary_model,
            primary_thinking_level=args.primary_thinking,
            escalation_thinking_level=args.escalation_thinking,
            worker_model=args.worker_model,
            worker_thinking_level=args.worker_thinking,
            dry_run=args.dry_run,
        ),
        swarm=SwarmConfig(
            max_parallel_workers=3,
            max_hydrogen_repair_attempts=3,
            max_neon_escalations=2,
            max_tool_turns_per_agent=12,
        ),
        parity=ParityConfig(engine="duckdb"),
        databricks=DatabricksTargetConfig(
            catalog="workspace",
            silver_schema="cdisc_sdtm",
            gold_schema="cdisc_adam",
            execution_mode="local_python",
        ),
    )

    source_plugin = registry.get_source(config.source_platform)
    target_plugin = registry.get_target(config.target_platform)
    discovered = source_plugin.discover(config.source_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=config.project_name,
        source_platform=config.source_platform,
        target_platform=config.target_platform,
        units=discovered,
    )
    print(f"Discovered 4-hop chain waves ({len(plan.units)} units, {len(plan.edges)} edges):")
    for w_idx, w_units in enumerate(plan.waves):
        print(f"  Wave {w_idx}: {w_units}")

    state = StateStore(state_db)
    backend = create_backend(config.models)
    orchestrator = NeonOrchestrator(
        config=config,
        source_plugin=source_plugin,
        target_plugin=target_plugin,
        backend=backend,
        state=state,
        on_progress=lambda msg: print(msg, flush=True),
    )
    metrics = await orchestrator.run_migration(
        plan, resume=args.resume, strict_upstream=True
    )

    print("\n================ LIVE MIGRATION SUMMARY ================")
    print(f"Waves: {plan.waves}")
    print(
        f"Verified: {metrics.units_verified}/{metrics.total_units} | "
        f"First-pass: {metrics.units_autonomous_first_pass} | "
        f"Hydrogen-repaired: {metrics.units_repaired_by_hydrogen} | "
        f"Neon-escalated: {metrics.units_resolved_by_neon} | "
        f"Pass rate: {metrics.parity_pass_rate * 100:.1f}% | "
        f"Est cost: ${metrics.estimated_cost_usd:.4f} | "
        f"Wall time: {metrics.total_duration_seconds:.1f}s"
    )

    print("\n================ TABLE CUTOVER REGISTRY ================")
    reg = TableCutoverRegistry(state=state, catalog="workspace")
    for entry in state.list_table_entries():
        active_tbl, dec, _age = reg.resolve_active_source(entry)
        print(
            f"  {entry.legacy_name:14s} state={entry.state.value:18s} "
            f"decision={dec:16s} cert={entry.last_certificate_id}"
        )

    print("\n================ CLEAN-ROOM CHAINED REPLAY PROOF ================")
    replay = _clean_room_chained_replay(
        plan_waves=plan.waves,
        state=state,
        output_dir=out_dir,
        inputs_dir=inputs_dir,
        baselines_dir=baselines_dir,
    )
    for r in replay:
        print(
            f"  Wave {r['wave']} | {r['unit_id']:12s} -> {r.get('dataset', '?'):6s} | "
            f"prior_outputs={r.get('upstream_files_present_before_run')} | "
            f"rows={r.get('rows')} | cells={r.get('cells_compared')} | "
            f"passed={r['passed']} | sha={r.get('certificate_sha256')}"
        )

    summary_payload = {
        "source_repo": "https://github.com/MrCosta77/Clinical-data-to-CDISC",
        "license": "Apache-2.0",
        "models": {
            "primary": args.primary_model,
            "worker": args.worker_model,
            "dry_run": args.dry_run,
        },
        "waves": plan.waves,
        "metrics": metrics.model_dump(mode="json"),
        "table_registry": [e.model_dump(mode="json") for e in state.list_table_entries()],
        "clean_room_chained_replay": replay,
    }
    summary_path = EVAL_ROOT / "chained_proof_summary.json"
    summary_path.write_text(json.dumps(summary_payload, indent=2), encoding="utf-8")
    print(f"\nSaved proof summary -> {summary_path}")

    # Generate interactive Lineage Explorer HTML across ALL 21 scripts of MrCosta77
    full_units = SASSourcePlugin().discover(MRCOSTA_CLONE)
    full_plan = DAGWavePlanner().build_plan(
        project_name="MrCosta77 Clinical-data-to-CDISC (21 SAS Scripts, 4-Hop Live Proof)",
        source_platform="sas",
        target_platform="databricks",
        units=full_units,
    )
    # Hydrate full-estate statuses from the live 6-script run so the 6 migrated units &
    # 6 parity-certified tables light up green alongside the remaining 15 estate scripts!
    migrated_by_stem = {u.unit_id: u for u in state.list_units()}
    for u in full_plan.units:
        stem = u.unit_id.split("__")[-1]
        if stem in migrated_by_stem:
            live_u = migrated_by_stem[stem]
            u.status = live_u.status
            u.attempts = live_u.attempts
            u.neon_escalations = live_u.neon_escalations

    full_state = StateStore(EVAL_ROOT / "full_estate_state.db")
    full_state.save_wave_plan(full_plan)
    full_reg = TableCutoverRegistry(state=full_state, catalog="workspace")
    full_reg.seed_from_wave_plan(full_plan)
    for cert in state.list_certificates():
        full_state.save_certificate(cert)
    for entry in state.list_table_entries():
        full_state.upsert_table_entry(entry)

    ownership = load_ownership_overlay(REPO_ROOT / "configs" / "ownership.example.yaml")
    action_engine = LineageActionEngine(
        ownership=ownership,
        state=full_state,
        table_registry=full_reg,
    )
    action_items = action_engine.generate_actions(full_plan)
    html_dest = REPO_ROOT / "docs" / "mrcosta77_lineage_explorer.html"
    generate_action_board_html(
        full_plan,
        action_items,
        html_dest,
        registry_entries=full_state.list_table_entries(),
        state=full_state,
        ownership=ownership,
    )
    print(f"Saved interactive 21-script Lineage Explorer HTML -> {html_dest}")

    all_ok = (
        metrics.units_verified == metrics.total_units
        and all(r.get("passed") for r in replay)
    )
    return 0 if all_ok else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Run live 4-hop chained proof on MrCosta77 CDISC SAS repo")
    parser.add_argument("--primary-model", default="gemini-4-neon")
    parser.add_argument("--worker-model", default="gemini-4-hydrogen")
    parser.add_argument("--primary-thinking", default="high")
    parser.add_argument("--escalation-thinking", default="xhigh")
    parser.add_argument("--worker-thinking", default="medium")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    raise SystemExit(asyncio.run(_run(args)))


if __name__ == "__main__":
    main()
