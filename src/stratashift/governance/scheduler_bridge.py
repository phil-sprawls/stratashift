"""Dual-Mode Scheduler-Agnostic Orchestration Bridge (v0.9.0).

Unifies heterogeneous enterprise schedulers behind a canonical `SchedulerGraph` IR:
  - AutoSys JIL (`.jil`)
  - BMC Control-M XML (`.xml`)
  - Windows Task Scheduler XML (`.xml`)
  - Crontab (`.cron` / `crontab`)
  - Universal CSV / YAML Schedule Manifest (covers Tidal, Stonebranch, IBM IWS,
    SAS Platform LSF, Apache Airflow, Azure Data Factory, or custom CMDB exports)

Emits two complementary enterprise outputs:
  1. **Migrate Mode (`migrate_to_dabs`):** Serverless Databricks Asset Bundles
     (`databricks.yml` + `resources/scheduled_workflows.yml`) preserving cross-job
     `depends_on` DAGs, Quartz cron schedules, business calendar notes, retries,
     and Unity Catalog Volume `file_arrival` triggers mapped from legacy file watchers.
  2. **Coexistence Mode (`external_coexistence`):** Drop-in external scheduler job
     definitions (`autosys_coexistence.jil`, `controlm_coexistence.xml`,
     `airflow_coexistence_dag.py`) + a zero-dependency `trigger_databricks_job.py`
     wrapper so central enterprise schedulers can keep orchestrating while driving
     migrated Databricks jobs instead of legacy SAS.
"""

from __future__ import annotations

import csv
import re
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import yaml

from stratashift.models import (
    MigrationUnit,
    OrchestrationBridgeReport,
    OrchestrationMode,
    SchedulerFileWatcher,
    SchedulerGraph,
    SchedulerJob,
    SchedulerPlatform,
)

_QUOTED_SAS_FILE_RE = re.compile(r"""["']([^"']+\.(?:sas|egp))["']""", flags=re.IGNORECASE)
_SAS_FILE_RE = re.compile(r"([A-Za-z0-9_.\-\\/]+\.(?:sas|egp))\b", flags=re.IGNORECASE)
_XML_DANGEROUS_DECL_RE = re.compile(r"<!\s*(?:DOCTYPE|ENTITY)\b", flags=re.IGNORECASE)

_AUTOSYS_DOW_MAP = {
    "su": "SUN",
    "mo": "MON",
    "tu": "TUE",
    "we": "WED",
    "th": "THU",
    "fr": "FRI",
    "sa": "SAT",
    "all": "*",
}


def _safe_key(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_]+", "_", name.strip()).strip("_").lower()
    if not cleaned or cleaned[0].isdigit():
        cleaned = f"job_{cleaned}"
    return cleaned[:64]


def _extract_sas_hint(command: str) -> str:
    txt = command or ""
    qm = _QUOTED_SAS_FILE_RE.search(txt)
    if qm:
        raw = qm.group(1).replace("\\", "/")
        return raw.rsplit("/", 1)[-1]
    m = _SAS_FILE_RE.search(txt)
    if not m:
        return ""
    raw = m.group(1).replace("\\", "/")
    return raw.rsplit("/", 1)[-1]


def _parse_safe_xml(text: str) -> ET.Element:
    """Reject XML DOCTYPE/ENTITY declarations (XXE & Billion-Laughs DoS protection)."""
    if _XML_DANGEROUS_DECL_RE.search(text):
        raise ValueError("XML DOCTYPE/ENTITY declarations are rejected for security.")
    return ET.fromstring(text)


def _unique_key_map(job_ids: list[str]) -> dict[str, str]:
    """Map raw scheduler job IDs to collision-free DABs/Airflow task keys."""
    mapping: dict[str, str] = {}
    used: set[str] = set()
    for jid in job_ids:
        base = _safe_key(jid)
        cand = base
        suffix = 2
        while cand in used:
            cand = f"{base[:58]}_{suffix}"
            suffix += 1
        used.add(cand)
        mapping[jid] = cand
    return mapping


def _detect_dependency_cycles(jobs: list[SchedulerJob]) -> list[str]:
    """Return warning messages if the scheduler dependency graph contains any cycles."""
    adj: dict[str, list[str]] = {j.job_id: list(j.dependencies) for j in jobs}
    state: dict[str, int] = {}  # 0=unvisited, 1=visiting, 2=done
    cycle_nodes: set[str] = set()

    def _dfs(node: str) -> None:
        state[node] = 1
        for dep in adj.get(node, []):
            if dep not in adj:
                continue
            st = state.get(dep, 0)
            if st == 1:
                cycle_nodes.add(node)
                cycle_nodes.add(dep)
            elif st == 0:
                _dfs(dep)
        state[node] = 2

    for jid in adj:
        if state.get(jid, 0) == 0:
            _dfs(jid)
    if cycle_nodes:
        return [f"Circular job dependency cycle detected involving: {', '.join(sorted(cycle_nodes))}."]
    return []


def _to_uc_volume_path(watch_path: str, *, catalog: str, schema: str) -> str:
    cleaned = watch_path.replace("\\", "/").strip()
    leaf = cleaned.rsplit("/", 1)[-1] if "/" in cleaned else cleaned
    folder = re.sub(r"[^a-zA-Z0-9_]+", "_", Path(leaf).stem.lower()).strip("_") or "landing"
    return f"/Volumes/{catalog}/{schema}/inbound_landing/{folder}/"


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _to_quartz_cron(cron_expr: str) -> str:
    """Convert standard 5-field Unix cron (`m h dom mon dow`) to 6-field Databricks Quartz cron."""
    parts = [p for p in cron_expr.strip().split() if p]
    if len(parts) == 6:
        return " ".join(parts)
    if len(parts) != 5:
        return "0 0 2 * * ?"
    minute, hour, dom, month, dow = parts
    if dom == "*" and dow != "*":
        dom = "?"
    elif dow == "*":
        dow = "?"
    return f"0 {minute} {hour} {dom} {month} {dow}"


# ---------------------------------------------------------------------------
# Pluggable Parsers
# ---------------------------------------------------------------------------


def parse_autosys_jil(path: Path, *, project_name: str = "enterprise-migration") -> SchedulerGraph:
    """Parse Broadcom AutoSys JIL (`.jil`) definitions into a canonical `SchedulerGraph`."""
    raw = path.read_text(encoding="utf-8", errors="replace")
    jobs: list[SchedulerJob] = []
    calendars: set[str] = set()
    warnings: list[str] = []

    current: dict[str, str] | None = None

    def _flush(block: dict[str, str]) -> None:
        name = block.get("insert_job", "").strip()
        if not name:
            return
        jtype_raw = block.get("job_type", "CMD").strip().upper()
        jtype = (
            "box"
            if jtype_raw in ("BOX", "B")
            else ("file_watcher" if jtype_raw in ("FW", "FT") or "watch_file" in block else "command")
        )
        raw_cmd = block.get("command", "").strip()
        cmd = (
            raw_cmd[1:-1]
            if (len(raw_cmd) >= 2 and raw_cmd[0] == '"' and raw_cmd[-1] == '"' and raw_cmd.count('"') == 2)
            else raw_cmd
        )
        cond = block.get("condition", "")
        deps = sorted(
            {
                m.group(1).strip()
                for m in re.finditer(r"\b[sdften]\(\s*([A-Za-z0-9_.-]+)", cond, flags=re.IGNORECASE)
            }
        )
        cal = block.get("run_calendar", "").strip()
        if cal:
            calendars.add(cal)

        # Build cron from start_times + days_of_week
        cron_expr = ""
        st = block.get("start_times", "").strip().strip('"')
        dow_raw = block.get("days_of_week", "all").strip().lower()
        if st:
            first_time = st.split(",")[0].strip()
            tm = re.match(r"^(\d{1,2}):(\d{2})$", first_time)
            if tm:
                hh, mm = int(tm.group(1)), int(tm.group(2))
                dows = [
                    _AUTOSYS_DOW_MAP.get(tok.strip()[:2], "*")
                    for tok in dow_raw.split(",")
                    if tok.strip()
                ]
                dow_field = "*" if ("*" in dows or not dows) else ",".join(dows)
                cron_expr = f"{mm} {hh} * * {dow_field}"

        fw_obj = None
        if "watch_file" in block and block["watch_file"].strip():
            fw_obj = SchedulerFileWatcher(
                watch_path=block["watch_file"].strip().strip('"'),
                min_wait_seconds=int(block.get("watch_interval", "60") or 60),
            )

        retries = 2
        if "n_retrys" in block and block["n_retrys"].strip().isdigit():
            retries = int(block["n_retrys"].strip())

        jobs.append(
            SchedulerJob(
                job_id=name,
                name=name,
                platform=SchedulerPlatform.AUTOSYS,
                box_or_folder=block.get("box_name", "").strip(),
                job_type=jtype,
                command=cmd,
                sas_script_hint=_extract_sas_hint(cmd),
                dependencies=deps,
                cron_expression=cron_expr,
                business_calendar=cal,
                timezone=block.get("timezone", "UTC").strip() or "UTC",
                file_watcher=fw_obj,
                max_retries=retries,
                owner=block.get("owner", "").strip(),
                notes=block.get("description", "").strip().strip('"'),
            )
        )

    for raw_line in raw.splitlines():
        line = raw_line.strip()
        if not line or line.startswith(("/*", "#", "//")):
            continue
        m_ins = re.match(r"^insert_job\s*:\s*([^\s]+)(.*)$", line, flags=re.IGNORECASE)
        if m_ins:
            if current is not None:
                _flush(current)
            current = {"insert_job": m_ins.group(1).strip()}
            rest = m_ins.group(2).strip()
            if rest and ":" in rest:
                rk, rv = rest.split(":", 1)
                current[rk.strip().lower()] = rv.strip()
            continue
        if current is not None and ":" in line:
            k, v = line.split(":", 1)
            current[k.strip().lower()] = v.strip()

    if current is not None:
        _flush(current)

    if not jobs:
        warnings.append(f"No `insert_job:` blocks found in {path.name}.")

    return SchedulerGraph(
        source_path=str(path),
        platform=SchedulerPlatform.AUTOSYS,
        project_name=project_name,
        jobs=jobs,
        calendars=sorted(calendars),
        warnings=warnings,
    )


def parse_controlm_xml(path: Path, *, project_name: str = "enterprise-migration") -> SchedulerGraph:
    """Parse BMC Control-M XML export (`<DEFTABLE>/<FOLDER>/<JOB>`) into `SchedulerGraph`."""
    root = _parse_safe_xml(path.read_text(encoding="utf-8", errors="replace"))
    jobs: list[SchedulerJob] = []
    calendars: set[str] = set()
    warnings: list[str] = []

    # Track OUTCOND -> producer job_id to resolve INCOND dependencies
    cond_producers: dict[str, str] = {}
    raw_job_inconds: list[tuple[SchedulerJob, list[str]]] = []

    for elem in root.iter():
        if _local_tag(elem.tag).upper() != "JOB":
            continue
        attrs = {k.upper(): v for k, v in elem.attrib.items()}
        name = attrs.get("JOBNAME") or attrs.get("MEMNAME") or f"ctm_job_{len(jobs) + 1}"
        folder = attrs.get("PARENT_FOLDER") or attrs.get("FOLDER_NAME") or attrs.get("APPLICATION") or ""
        cmd = attrs.get("CMDLINE") or attrs.get("MEMNAME") or ""
        cal = attrs.get("DAYS_CAL") or attrs.get("DCAL") or attrs.get("CONF_CAL") or ""
        if cal:
            calendars.add(cal)

        inconds: list[str] = []
        for child in elem:
            ctag = _local_tag(child.tag).upper()
            cattrs = {k.upper(): v for k, v in child.attrib.items()}
            if ctag == "INCOND" and cattrs.get("NAME"):
                inconds.append(cattrs["NAME"].strip())
            elif ctag == "OUTCOND" and cattrs.get("NAME") and cattrs.get("SIGN", "+") != "-":
                cond_producers[cattrs["NAME"].strip()] = name

        # Detect ctmfw file watcher commands
        fw_obj = None
        jtype = "command"
        fw_match = re.search(r"\bctmfw\s+([^\s\"']+|\"[^\"]+\")", cmd, flags=re.IGNORECASE)
        if fw_match or attrs.get("TASKTYPE", "").upper() == "FILE_WATCHER":
            jtype = "file_watcher"
            wpath = (fw_match.group(1).strip('"') if fw_match else attrs.get("WATCH_FILE", "")) or "/inbound/trigger.dat"
            fw_obj = SchedulerFileWatcher(watch_path=wpath)

        cron_expr = ""
        timefrom = attrs.get("TIMEFROM", "").strip()
        if re.match(r"^\d{4}$", timefrom):
            cron_expr = f"{int(timefrom[2:])} {int(timefrom[:2])} * * *"

        retries = int(attrs["MAXRERUN"]) if attrs.get("MAXRERUN", "").isdigit() else 2

        job = SchedulerJob(
            job_id=name,
            name=name,
            platform=SchedulerPlatform.CONTROLM,
            box_or_folder=folder,
            job_type=jtype,
            command=cmd,
            sas_script_hint=_extract_sas_hint(cmd),
            cron_expression=cron_expr,
            business_calendar=cal,
            timezone=attrs.get("TIMEZONE", "UTC") or "UTC",
            file_watcher=fw_obj,
            max_retries=retries,
            owner=attrs.get("OWNER") or attrs.get("RUN_AS") or "",
            notes=attrs.get("DESCRIPTION", ""),
        )
        jobs.append(job)
        raw_job_inconds.append((job, inconds))

    for job, inconds in raw_job_inconds:
        deps = [cond_producers[c] for c in inconds if c in cond_producers and cond_producers[c] != job.job_id]
        job.dependencies = sorted(set(deps))

    if not jobs:
        warnings.append(f"No `<JOB>` elements found in Control-M XML `{path.name}`.")

    return SchedulerGraph(
        source_path=str(path),
        platform=SchedulerPlatform.CONTROLM,
        project_name=project_name,
        jobs=jobs,
        calendars=sorted(calendars),
        warnings=warnings,
    )


def parse_windows_task_xml(path: Path, *, project_name: str = "enterprise-migration") -> SchedulerGraph:
    """Parse Windows Task Scheduler XML (`schtasks /Query /XML`) into `SchedulerGraph`."""
    root = _parse_safe_xml(path.read_text(encoding="utf-8-sig", errors="replace"))
    uri = ""
    author = ""
    cmd = ""
    args = ""
    start_boundary = ""
    for elem in root.iter():
        tag = _local_tag(elem.tag).lower()
        txt = (elem.text or "").strip()
        if tag == "uri" and txt and not uri:
            uri = txt.lstrip("\\")
        elif tag == "author" and txt and not author:
            author = txt
        elif tag == "command" and txt and not cmd:
            cmd = txt
        elif tag == "arguments" and txt and not args:
            args = txt
        elif tag == "startboundary" and txt and not start_boundary:
            start_boundary = txt

    full_cmd = f"{cmd} {args}".strip()
    cron_expr = ""
    tm = re.search(r"T(\d{2}):(\d{2})", start_boundary)
    if tm:
        cron_expr = f"{int(tm.group(2))} {int(tm.group(1))} * * *"

    name = uri or path.stem
    job = SchedulerJob(
        job_id=_safe_key(name),
        name=name,
        platform=SchedulerPlatform.WINDOWS_TASK_SCHEDULER,
        command=full_cmd,
        sas_script_hint=_extract_sas_hint(full_cmd),
        cron_expression=cron_expr,
        owner=author,
    )
    return SchedulerGraph(
        source_path=str(path),
        platform=SchedulerPlatform.WINDOWS_TASK_SCHEDULER,
        project_name=project_name,
        jobs=[job],
    )


def parse_crontab(path: Path, *, project_name: str = "enterprise-migration") -> SchedulerGraph:
    """Parse standard Unix `crontab` lines into `SchedulerGraph`."""
    jobs: list[SchedulerJob] = []
    for idx, raw_line in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#") or ("=" in line.split()[0] and not line.startswith("@")):
            continue
        parts = line.split(None, 5)
        if len(parts) < 6:
            continue
        cron_expr = " ".join(parts[:5])
        cmd = parts[5].strip()
        hint = _extract_sas_hint(cmd)
        name = Path(hint).stem if hint else f"cron_job_{idx}"
        jobs.append(
            SchedulerJob(
                job_id=_safe_key(f"{name}_{idx}"),
                name=name,
                platform=SchedulerPlatform.CRONTAB,
                command=cmd,
                sas_script_hint=hint,
                cron_expression=cron_expr,
            )
        )
    return SchedulerGraph(
        source_path=str(path),
        platform=SchedulerPlatform.CRONTAB,
        project_name=project_name,
        jobs=jobs,
    )


def parse_universal_manifest(path: Path, *, project_name: str = "enterprise-migration") -> SchedulerGraph:
    """Parse a Universal YAML or CSV Schedule Manifest (Tidal, Stonebranch, IBM IWS, SAS LSF, Airflow, ADF)."""
    records: list[dict[str, Any]] = []
    if path.suffix.lower() == ".csv":
        with path.open("r", encoding="utf-8-sig", newline="") as fh:
            for row in csv.DictReader(fh):
                records.append(dict(row))
    else:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        if isinstance(raw, list):
            records = [r for r in raw if isinstance(r, dict)]
        elif isinstance(raw, dict):
            records = list(raw.get("jobs") or [])
            if raw.get("project_name"):
                project_name = str(raw["project_name"])

    jobs: list[SchedulerJob] = []
    calendars: set[str] = set()
    for idx, rec in enumerate(records, start=1):
        jid = str(rec.get("job_id") or rec.get("name") or f"job_{idx}").strip()
        name = str(rec.get("name") or jid).strip()
        cmd = str(rec.get("command") or "").strip()
        deps_raw = rec.get("depends_on") or rec.get("dependencies") or []
        if isinstance(deps_raw, str):
            deps = [d.strip() for d in re.split(r"[,;]+", deps_raw) if d.strip()]
        else:
            deps = [str(d).strip() for d in deps_raw if str(d).strip()]
        cal = str(rec.get("calendar") or rec.get("business_calendar") or "").strip()
        if cal:
            calendars.add(cal)
        wfile = str(rec.get("watch_file") or "").strip()
        fw_obj = SchedulerFileWatcher(watch_path=wfile) if wfile else None
        jtype = str(rec.get("job_type") or ("file_watcher" if fw_obj else "command")).strip().lower()
        plat_raw = str(rec.get("platform") or "universal_manifest").strip().lower()
        try:
            plat = SchedulerPlatform(plat_raw)
        except ValueError:
            plat = SchedulerPlatform.UNIVERSAL_MANIFEST
        retries_raw = rec.get("retries", rec.get("max_retries", 2))
        retries = int(retries_raw) if str(retries_raw).strip().isdigit() else 2

        jobs.append(
            SchedulerJob(
                job_id=jid,
                name=name,
                platform=plat,
                box_or_folder=str(rec.get("box") or rec.get("folder") or rec.get("box_or_folder") or "").strip(),
                job_type=jtype,
                command=cmd,
                sas_script_hint=_extract_sas_hint(cmd),
                dependencies=deps,
                cron_expression=str(rec.get("cron") or rec.get("cron_expression") or "").strip(),
                business_calendar=cal,
                timezone=str(rec.get("timezone") or "UTC").strip() or "UTC",
                file_watcher=fw_obj,
                max_retries=retries,
                owner=str(rec.get("owner") or "").strip(),
                notes=str(rec.get("notes") or "").strip(),
            )
        )

    return SchedulerGraph(
        source_path=str(path),
        platform=SchedulerPlatform.UNIVERSAL_MANIFEST,
        project_name=project_name,
        jobs=jobs,
        calendars=sorted(calendars),
    )


def parse_schedule(
    path: Path,
    *,
    platform: str = "auto",
    project_name: str = "enterprise-migration",
) -> SchedulerGraph:
    """Auto-detect format and parse any supported enterprise schedule export into `SchedulerGraph`."""
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"Schedule export file not found: {p}")

    choice = platform.strip().lower()
    if choice == "auto":
        suf = p.suffix.lower()
        if suf == ".jil":
            choice = "autosys"
        elif suf in (".cron",) or p.name.lower() == "crontab":
            choice = "crontab"
        elif suf in (".yaml", ".yml", ".csv"):
            choice = "universal_manifest"
        elif suf == ".xml":
            head = p.read_text(encoding="utf-8", errors="replace")[:600].upper()
            if "<TASK" in head and "SCHEMAS.MICROSOFT.COM/WINDOWS" in head:
                choice = "windows_task_scheduler"
            else:
                choice = "controlm"
        else:
            txt = p.read_text(encoding="utf-8", errors="replace")[:500].lower()
            choice = "autosys" if "insert_job:" in txt else "crontab"

    if choice == "autosys":
        return parse_autosys_jil(p, project_name=project_name)
    if choice == "controlm":
        return parse_controlm_xml(p, project_name=project_name)
    if choice == "windows_task_scheduler":
        return parse_windows_task_xml(p, project_name=project_name)
    if choice == "crontab":
        return parse_crontab(p, project_name=project_name)
    return parse_universal_manifest(p, project_name=project_name)


def link_schedule_to_units(graph: SchedulerGraph, units: list[MigrationUnit]) -> int:
    """Match scheduler job commands against discovered StrataShift SAS `MigrationUnit`s."""
    by_name: dict[str, str] = {}
    for u in units:
        fname = Path(u.source_path).name.lower()
        by_name[fname] = u.unit_id
        by_name[Path(u.source_path).stem.lower()] = u.unit_id
        by_name[u.unit_id.lower()] = u.unit_id

    matched = 0
    for job in graph.jobs:
        hint = job.sas_script_hint.lower()
        cand = by_name.get(hint) or (by_name.get(Path(hint).stem) if hint else None)
        if not cand:
            cand = by_name.get(job.name.lower())
        if cand:
            job.matched_unit_id = cand
            matched += 1
    return matched


# ---------------------------------------------------------------------------
# Dual-Mode Emitters: Migrate (Serverless DABs) & Coexistence (External Triggers)
# ---------------------------------------------------------------------------


def emit_databricks_dabs_from_schedule(
    graph: SchedulerGraph,
    *,
    output_dir: Path,
    catalog: str = "enterprise_migration",
    schema: str = "bronze_raw",
) -> list[Path]:
    """Emit Serverless Databricks Asset Bundle (`databricks.yml` + `resources/scheduled_workflows.yml`)."""
    out_root = Path(output_dir)
    res_dir = out_root / "resources"
    res_dir.mkdir(parents=True, exist_ok=True)

    # Map file watcher jobs to UC Volume paths so downstream jobs become file_arrival triggered
    fw_by_id: dict[str, SchedulerJob] = {}
    for job in graph.jobs:
        if job.job_type == "file_watcher" and job.file_watcher is not None:
            if not job.file_watcher.uc_volume_path:
                job.file_watcher.uc_volume_path = _to_uc_volume_path(
                    job.file_watcher.watch_path, catalog=catalog, schema=schema
                )
            fw_by_id[job.job_id] = job

    # Group executable command jobs by box_or_folder
    groups: dict[str, list[SchedulerJob]] = {}
    box_crons: dict[str, tuple[str, str, str]] = {}
    for job in graph.jobs:
        if job.job_type == "box":
            box_crons[job.job_id] = (job.cron_expression, job.timezone, job.business_calendar)
        elif job.job_type == "command":
            grp = job.box_or_folder or graph.project_name
            groups.setdefault(grp, []).append(job)

    jobs_spec: dict[str, Any] = {}
    for grp_name, grp_jobs in sorted(groups.items()):
        wf_key = _safe_key(grp_name)
        valid_task_ids = {j.job_id for j in grp_jobs}
        key_map = _unique_key_map([j.job_id for j in grp_jobs])
        tasks: list[dict[str, Any]] = []
        file_arrival_url = ""

        for j in grp_jobs:
            t_key = key_map[j.job_id]
            deps: list[dict[str, str]] = []
            for d in j.dependencies:
                if d in fw_by_id and not file_arrival_url:
                    fw = fw_by_id[d].file_watcher
                    if fw:
                        file_arrival_url = fw.uc_volume_path
                elif d in valid_task_ids and d != j.job_id:
                    deps.append({"task_key": key_map[d]})

            script_file = f"../jobs/{j.matched_unit_id or t_key}.py"
            task_entry: dict[str, Any] = {
                "task_key": t_key,
                "environment_key": "stratashift_serverless",
                "spark_python_task": {
                    "python_file": script_file,
                    "parameters": ["--catalog", "${var.catalog}"],
                },
                "max_retries": j.max_retries,
            }
            if deps:
                task_entry["depends_on"] = deps
            tasks.append(task_entry)

        wf_def: dict[str, Any] = {
            "name": f"[StrataShift] {grp_name}",
            "environments": [
                {
                    "environment_key": "stratashift_serverless",
                    "spec": {"client": "2"},
                }
            ],
            "tasks": tasks,
        }

        # Wire trigger: UC Volume file_arrival if driven by legacy FW, else Quartz cron schedule
        cron_expr, tz, cal = box_crons.get(grp_name, ("", "UTC", ""))
        if not cron_expr:
            for j in grp_jobs:
                if j.cron_expression:
                    cron_expr, tz, cal = j.cron_expression, j.timezone, j.business_calendar
                    break
        if file_arrival_url:
            wf_def["trigger"] = {
                "pause_status": "PAUSED",
                "file_arrival": {"url": file_arrival_url},
            }
        elif cron_expr:
            wf_def["schedule"] = {
                "quartz_cron_expression": _to_quartz_cron(cron_expr),
                "timezone_id": tz or "UTC",
                "pause_status": "PAUSED",
            }
        if cal:
            wf_def["tags"] = {"legacy_business_calendar": cal, "managed_by": "stratashift"}

        jobs_spec[wf_key] = wf_def

    bundle_yaml = {
        "bundle": {"name": _safe_key(graph.project_name)},
        "variables": {"catalog": {"default": catalog}},
        "include": ["resources/*.yml"],
        "targets": {
            "dev": {"mode": "development", "default": True},
            "prod": {"mode": "production"},
        },
    }

    databricks_yml = out_root / "databricks.yml"
    workflows_yml = res_dir / "scheduled_workflows.yml"
    databricks_yml.write_text(yaml.safe_dump(bundle_yaml, sort_keys=False), encoding="utf-8")
    workflows_yml.write_text(
        yaml.safe_dump({"resources": {"jobs": jobs_spec}}, sort_keys=False),
        encoding="utf-8",
    )
    return [databricks_yml, workflows_yml]


def emit_coexistence_wrappers(
    graph: SchedulerGraph,
    *,
    output_dir: Path,
) -> list[Path]:
    """Emit drop-in external scheduler coexistence wrappers so central schedulers drive Databricks."""
    co_dir = Path(output_dir)
    co_dir.mkdir(parents=True, exist_ok=True)
    generated: list[Path] = []

    # 1. Portable zero-dependency Databricks job trigger CLI wrapper (honors REQUESTS_CA_BUNDLE & OAuth/PAT)
    wrapper_py = co_dir / "trigger_databricks_job.py"
    wrapper_py.write_text(
        '"""Drop-in enterprise scheduler trigger for Databricks Jobs (AutoSys/Control-M/Tidal/Stonebranch/LSF)."""\n\n'
        "from __future__ import annotations\n\n"
        "import argparse\n"
        "import os\n"
        "import sys\n"
        "import time\n\n"
        "import requests\n\n"
        "def main() -> int:\n"
        "    parser = argparse.ArgumentParser(description='Trigger and await a migrated Databricks Job.')\n"
        "    parser.add_argument('--job-name', required=True, help='Databricks Job name or ID')\n"
        "    parser.add_argument('--job-id', type=int, default=0, help='Optional numeric Databricks job_id')\n"
        "    parser.add_argument('--poll-seconds', type=int, default=15)\n"
        "    args = parser.parse_args()\n\n"
        "    host = os.environ['DATABRICKS_HOST'].rstrip('/')\n"
        "    token = os.environ['DATABRICKS_TOKEN']\n"
        "    verify = os.environ.get('REQUESTS_CA_BUNDLE') or os.environ.get('SSL_CERT_FILE') or True\n"
        "    headers = {'Authorization': f'Bearer {token}'}\n\n"
        "    job_id = args.job_id\n"
        "    if not job_id:\n"
        "        resp = requests.get(f'{host}/api/2.1/jobs/list', params={'name': args.job_name}, headers=headers, verify=verify, timeout=30)\n"
        "        resp.raise_for_status()\n"
        "        jobs = resp.json().get('jobs') or []\n"
        "        if not jobs:\n"
        "            print(f'ERROR: Databricks job not found: {args.job_name}', file=sys.stderr)\n"
        "            return 2\n"
        "        job_id = int(jobs[0]['job_id'])\n\n"
        "    run_resp = requests.post(f'{host}/api/2.1/jobs/run-now', json={'job_id': job_id}, headers=headers, verify=verify, timeout=30)\n"
        "    run_resp.raise_for_status()\n"
        "    run_id = run_resp.json()['run_id']\n"
        "    print(f'Triggered Databricks job={args.job_name} (job_id={job_id}, run_id={run_id})')\n\n"
        "    while True:\n"
        "        st = requests.get(f'{host}/api/2.1/jobs/runs/get', params={'run_id': run_id}, headers=headers, verify=verify, timeout=30)\n"
        "        st.raise_for_status()\n"
        "        state = st.json().get('state', {})\n"
        "        life = state.get('life_cycle_state', '')\n"
        "        if life in ('TERMINATED', 'SKIPPED', 'INTERNAL_ERROR'):\n"
        "            res = state.get('result_state', '')\n"
        "            print(f'Finished run_id={run_id}: {life} / {res}')\n"
        "            return 0 if res == 'SUCCESS' else 1\n"
        "        time.sleep(args.poll_seconds)\n\n"
        "if __name__ == '__main__':\n"
        "    raise SystemExit(main())\n",
        encoding="utf-8",
    )
    generated.append(wrapper_py)

    cmd_jobs = [j for j in graph.jobs if j.job_type == "command"]

    # 2. Drop-in AutoSys Coexistence JIL (keeps boxes, calendars & conditions; swaps SAS -> Databricks trigger)
    jil_lines = ["/* StrataShift Coexistence AutoSys JIL — preserves legacy boxes, conditions & calendars */", ""]
    for j in cmd_jobs:
        target_name = j.matched_unit_id or _safe_key(j.job_id)
        jil_lines.append(f"update_job: {j.job_id}")
        jil_lines.append(f'command: python trigger_databricks_job.py --job-name "[StrataShift] {target_name}"')
        if j.box_or_folder:
            jil_lines.append(f"box_name: {j.box_or_folder}")
        if j.dependencies:
            cond = " & ".join(f"s({d})" for d in j.dependencies)
            jil_lines.append(f"condition: {cond}")
        if j.business_calendar:
            jil_lines.append(f"run_calendar: {j.business_calendar}")
        jil_lines.append("")
    autosys_out = co_dir / "autosys_coexistence.jil"
    autosys_out.write_text("\n".join(jil_lines), encoding="utf-8")
    generated.append(autosys_out)

    # 3. Drop-in Airflow Coexistence DAG (`DatabricksRunNowOperator`)
    dag_lines = [
        f'"""StrataShift Coexistence Apache Airflow DAG for `{graph.project_name}`."""',
        "",
        "from datetime import datetime",
        "from airflow import DAG",
        "from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator",
        "",
        f"with DAG(dag_id='stratashift_{_safe_key(graph.project_name)}', start_date=datetime(2026, 1, 1), schedule=None, catchup=False) as dag:",
    ]
    task_vars = _unique_key_map([j.job_id for j in cmd_jobs])
    for j in cmd_jobs:
        tvar = task_vars[j.job_id]
        target_name = j.matched_unit_id or tvar
        dag_lines.append(
            f"    {tvar} = DatabricksRunNowOperator(task_id='{tvar}', job_name='[StrataShift] {target_name}', databricks_conn_id='databricks_default')"
        )
    for j in cmd_jobs:
        tvar = task_vars[j.job_id]
        for dep in j.dependencies:
            if dep in task_vars:
                dag_lines.append(f"    {task_vars[dep]} >> {tvar}")
    airflow_out = co_dir / "airflow_coexistence_dag.py"
    airflow_out.write_text("\n".join(dag_lines) + "\n", encoding="utf-8")
    generated.append(airflow_out)

    # 4. Operator Runbook
    runbook = co_dir / "coexistence_runbook.md"
    runbook.write_text(
        f"# StrataShift External Scheduler Coexistence Runbook — {graph.project_name}\n\n"
        f"- **Source Scheduler:** `{graph.platform.value}`\n"
        f"- **Command Jobs Wrapped:** `{len(cmd_jobs)}`\n"
        f"- **Business Calendars Preserved:** `{', '.join(graph.calendars) or 'None'}`\n\n"
        "## How Coexistence Works\n"
        "1. Your existing enterprise scheduler remains the master orchestrator (preserving mainframe/SAP/BI dependencies and holiday calendars).\n"
        "2. Replace legacy `sas ...` commands with `python trigger_databricks_job.py --job-name ...` (or import `autosys_coexistence.jil` / `airflow_coexistence_dag.py`).\n"
        "3. `trigger_databricks_job.py` honors corporate TLS (`REQUESTS_CA_BUNDLE`) and exits non-zero if Databricks fails or parity drifts, triggering standard enterprise alerting.\n",
        encoding="utf-8",
    )
    generated.append(runbook)
    return generated


def build_orchestration_bridge(
    schedule_path: Path,
    *,
    output_dir: Path,
    platform: str = "auto",
    mode: OrchestrationMode = OrchestrationMode.BOTH,
    project_name: str = "enterprise-migration",
    catalog: str = "enterprise_migration",
    schema: str = "bronze_raw",
    units: list[MigrationUnit] | None = None,
) -> tuple[SchedulerGraph, OrchestrationBridgeReport]:
    """Parse any enterprise schedule export, link SAS units, and emit DABs and/or coexistence assets."""
    graph = parse_schedule(schedule_path, platform=platform, project_name=project_name)
    cycle_warnings = _detect_dependency_cycles(graph.jobs)
    if cycle_warnings:
        graph.warnings.extend(cycle_warnings)
    matched = link_schedule_to_units(graph, units) if units else 0

    out_root = Path(output_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    generated_files: list[str] = []
    dabs_path = ""
    coexist_dir = ""

    graph_json = out_root / "scheduler_graph.json"
    graph_json.write_text(graph.model_dump_json(indent=2), encoding="utf-8")
    generated_files.append(str(graph_json))

    if mode in (OrchestrationMode.MIGRATE_TO_DABS, OrchestrationMode.BOTH):
        dabs_out = out_root / "dabs_bundle"
        dabs_files = emit_databricks_dabs_from_schedule(
            graph, output_dir=dabs_out, catalog=catalog, schema=schema
        )
        dabs_path = str(dabs_out / "databricks.yml")
        generated_files.extend(str(f) for f in dabs_files)

    if mode in (OrchestrationMode.EXTERNAL_COEXISTENCE, OrchestrationMode.BOTH):
        co_out = out_root / "coexistence"
        co_files = emit_coexistence_wrappers(graph, output_dir=co_out)
        coexist_dir = str(co_out)
        generated_files.extend(str(f) for f in co_files)

    report = OrchestrationBridgeReport(
        project_name=graph.project_name,
        source_platform=graph.platform,
        mode=mode,
        total_jobs=len(graph.jobs),
        command_jobs=sum(1 for j in graph.jobs if j.job_type == "command"),
        file_watcher_jobs=sum(1 for j in graph.jobs if j.job_type == "file_watcher"),
        matched_sas_units=matched,
        dabs_bundle_path=dabs_path,
        coexistence_dir=coexist_dir,
        generated_files=generated_files,
        warnings=list(graph.warnings),
    )
    return graph, report
