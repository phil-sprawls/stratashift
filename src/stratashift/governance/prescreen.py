"""Static Pre-Screen Readiness Classifier, Hard-Coded Period Parameterizer & Report-Only Table Capture.

Eliminates wasted SAS validation cycles (e.g. 91/100 cohort units failing before reaching comparison)
by statically predicting blockers from SAS code BEFORE spending a single SAS run:
- `MISSING_LIBRARY`: SAS Metadata (`META`) libraries or undefined librefs
- `DB_WRITE`: writes to external RDBMS librefs or `CONNECT TO ... EXECUTE (INSERT/CREATE/UPDATE/DROP)`
- `EXTERNAL_LOGIN`: Oracle / Teradata / DB2 / ODBC / Snowflake logins & `AUTHDOMAIN=`
- `HARDCODED_PERIOD`: dated dataset names (`claims_202301`), hardcoded date literals, `TODAY()`/`DATE()`
- `REPORT_ONLY`: `PROC PRINT` / `PROC FREQ` / `PROC MEANS` scripts producing no output table
- `MISSING_INCLUDE`: `%INCLUDE` pointing to files absent from the workspace

Also extracts ready-to-inject `PARAMS` entries for current-period parity proofs and generates
`ODS OUTPUT` capture wrappers so report-only programs emit comparable summary tables.
"""

from __future__ import annotations

import re
from enum import Enum
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from stratashift.encoding import read_legacy_text
from stratashift.models import MigrationUnit


class BlockerCode(str, Enum):
    MISSING_LIBRARY = "MISSING_LIBRARY"
    DB_WRITE = "DB_WRITE"
    EXTERNAL_LOGIN = "EXTERNAL_LOGIN"
    HARDCODED_PERIOD = "HARDCODED_PERIOD"
    REPORT_ONLY = "REPORT_ONLY"
    MISSING_INCLUDE = "MISSING_INCLUDE"


class ReadinessVerdict(str, Enum):
    READY_TO_PROVE = "ready_to_prove"
    NEEDS_PERIOD_PARAMS = "needs_period_params"
    REPORT_ONLY_TABLE_CAPTURE = "report_only_table_capture"
    BLOCKED_INFRASTRUCTURE = "blocked_infrastructure"


class PeriodParameter(BaseModel):
    """A hard-coded date/period pattern detected in SAS that should become a runtime `PARAMS` input."""

    param_name: str
    kind: str = Field(description="'dated_dataset', 'date_literal', or 'dynamic_clock'")
    raw_match: str
    suggested_default: str
    line_number: int | None = None


class ReportProcCapture(BaseModel):
    """A report-only SAS PROC that can be converted into a comparable summary table."""

    proc_name: str
    input_dataset: str = ""
    ods_table_name: str
    suggested_output_table: str
    ods_snippet: str


class PreScreenBlocker(BaseModel):
    code: BlockerCode
    detail: str
    remediation: str


class PreScreenUnitResult(BaseModel):
    unit_id: str
    source_path: str
    verdict: ReadinessVerdict
    blockers: list[PreScreenBlocker] = Field(default_factory=list)
    period_parameters: list[PeriodParameter] = Field(default_factory=list)
    suggested_params: dict[str, Any] = Field(default_factory=dict)
    report_captures: list[ReportProcCapture] = Field(default_factory=list)
    undefined_librefs: list[str] = Field(default_factory=list)


class PreScreenReport(BaseModel):
    project_name: str
    total_units: int = 0
    ready_count: int = 0
    needs_period_params_count: int = 0
    report_only_count: int = 0
    blocked_count: int = 0
    estimated_sas_runs_saved: int = 0
    blocker_breakdown: dict[str, int] = Field(default_factory=dict)
    units: list[PreScreenUnitResult] = Field(default_factory=list)


_DB_ENGINES = r"(?:oracle|teradata|db2|odbc|sqlsvr|oledb|postgres|redshift|snowflake|netezza|sybase|impala|hive|jdbc)"
_LIBNAME_DEF_RE = re.compile(
    r"\bLIBNAME\s+([A-Za-z_][A-Za-z0-9_]*)\s+([A-Za-z_][A-Za-z0-9_]*)?",
    flags=re.IGNORECASE,
)
_META_LIB_RE = re.compile(
    r"\bLIBNAME\s+([A-Za-z_][A-Za-z0-9_]*)\s+META\b",
    flags=re.IGNORECASE,
)
_DB_LIB_RE = re.compile(
    rf"\bLIBNAME\s+([A-Za-z_][A-Za-z0-9_]*)\s+{_DB_ENGINES}\b",
    flags=re.IGNORECASE,
)
_CONNECT_TO_RE = re.compile(
    rf"\bCONNECT\s+TO\s+{_DB_ENGINES}\b",
    flags=re.IGNORECASE,
)
_DB_EXEC_WRITE_RE = re.compile(
    r"\bEXECUTE\s*\(\s*(?:INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|TRUNCATE|ALTER)\b",
    flags=re.IGNORECASE,
)
_AUTH_RE = re.compile(
    r"\b(?:AUTHDOMAIN|AUTHDB|ORAPW|PASSWORD|PWD)\s*=",
    flags=re.IGNORECASE,
)
_INCLUDE_RE = re.compile(
    r"%INCLUDE\s+['\"]([^'\"]+)['\"]",
    flags=re.IGNORECASE,
)
_DATED_DS_RE = re.compile(
    r"\b([A-Za-z_][A-Za-z0-9_]*\.)?([A-Za-z_][A-Za-z0-9_]*?)_((?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:[0-3]\d)?|(?:19|20)\d{2}[Qq][1-4])\b"
)
_SAS_DATE_LIT_RE = re.compile(
    r"['\"](\d{1,2}[A-Za-z]{3}(?:19|20)\d{2})['\"][dD]\b|['\"]((?:19|20)\d{2}-\d{2}-\d{2})['\"]"
)
_CLOCK_CALL_RE = re.compile(
    r"\b(?:TODAY|DATE|DATETIME)\s*\(\s*\)|&(?:sysdate9?|sysdate)\b",
    flags=re.IGNORECASE,
)
_REPORT_PROC_RE = re.compile(
    r"\bPROC\s+(PRINT|FREQ|MEANS|SUMMARY|TABULATE|REPORT)\b([^;]*);",
    flags=re.IGNORECASE,
)
_BUILTIN_LIBREFS = frozenset({"work", "sashelp", "sasuser", "maps", "mapsgfk", "mapssas"})

_ODS_MAP: dict[str, tuple[str, str]] = {
    "PRINT": ("Print", "work.proc_print_out"),
    "FREQ": ("OneWayFreqs", "work.proc_freq_out"),
    "MEANS": ("Summary", "work.proc_means_out"),
    "SUMMARY": ("Summary", "work.proc_summary_out"),
    "TABULATE": ("Table", "work.proc_tabulate_out"),
    "REPORT": ("Report", "work.proc_report_out"),
}


def _strip_sas_comments(text: str) -> str:
    no_block = re.sub(r"/\*.*?\*/", " ", text, flags=re.DOTALL)
    return re.sub(r"(?m)^\s*\*[^;]*;", " ", no_block)


def _line_of_offset(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def extract_period_parameters(source_code: str) -> list[PeriodParameter]:
    """Extract dated dataset names, hardcoded date literals, and TODAY()/DATE() calls as `PARAMS`."""
    clean = _strip_sas_comments(source_code)
    found: list[PeriodParameter] = []
    seen: set[tuple[str, str]] = set()

    for m in _DATED_DS_RE.finditer(clean):
        suffix = m.group(3)
        full = m.group(0)
        kind_tag = "period_yyyymmdd" if len(suffix) == 8 else ("period_yyyyq" if "q" in suffix.lower() else "period_yyyymm")
        key = (kind_tag, suffix.upper())
        if key not in seen:
            seen.add(key)
            found.append(
                PeriodParameter(
                    param_name=kind_tag,
                    kind="dated_dataset",
                    raw_match=full,
                    suggested_default=suffix.upper(),
                    line_number=_line_of_offset(clean, m.start()),
                )
            )

    lit_idx = 0
    for m in _SAS_DATE_LIT_RE.finditer(clean):
        lit = m.group(1) or m.group(2) or ""
        key = ("date_literal", lit.upper())
        if key not in seen:
            seen.add(key)
            lit_idx += 1
            pname = "as_of_date" if lit_idx == 1 else f"period_date_{lit_idx}"
            found.append(
                PeriodParameter(
                    param_name=pname,
                    kind="date_literal",
                    raw_match=m.group(0),
                    suggested_default=lit,
                    line_number=_line_of_offset(clean, m.start()),
                )
            )

    for m in _CLOCK_CALL_RE.finditer(clean):
        raw = m.group(0)
        key = ("dynamic_clock", "run_date")
        if key not in seen:
            seen.add(key)
            found.append(
                PeriodParameter(
                    param_name="run_date",
                    kind="dynamic_clock",
                    raw_match=raw,
                    suggested_default="CURRENT_DATE",
                    line_number=_line_of_offset(clean, m.start()),
                )
            )

    return found


def build_report_only_capture_plan(source_code: str) -> list[ReportProcCapture]:
    """Identify report-only PROCs (PRINT/FREQ/MEANS/etc.) and emit ODS OUTPUT table-capture snippets."""
    clean = _strip_sas_comments(source_code)
    captures: list[ReportProcCapture] = []
    idx = 0
    for m in _REPORT_PROC_RE.finditer(clean):
        proc = m.group(1).upper()
        opts = m.group(2) or ""
        # Skip PROC MEANS/SUMMARY/FREQ that already writes an explicit OUT= dataset
        if re.search(r"\bOUT\s*=", opts, flags=re.IGNORECASE):
            continue
        idx += 1
        dm = re.search(r"\bDATA\s*=\s*([A-Za-z_][A-Za-z0-9_.]*)", opts, flags=re.IGNORECASE)
        in_ds = dm.group(1).lower() if dm else ""
        ods_tbl, base_out = _ODS_MAP.get(proc, ("Output", f"work.proc_{proc.lower()}_out"))
        out_tbl = base_out if idx == 1 else f"{base_out}_{idx}"
        if proc == "PRINT":
            snippet = (
                f"/* Capture PROC PRINT as comparable table */\n"
                f"data {out_tbl}; set {in_ds or '_LAST_'}; run;"
            )
        else:
            snippet = f"ods output {ods_tbl}={out_tbl}; /* capture PROC {proc} tabular output */"
        captures.append(
            ReportProcCapture(
                proc_name=f"PROC {proc}",
                input_dataset=in_ds,
                ods_table_name=ods_tbl,
                suggested_output_table=out_tbl,
                ods_snippet=snippet,
            )
        )
    return captures


def generate_ods_output_wrapper(source_code: str) -> str:
    """Wrap report-only PROC PRINT/FREQ/MEANS blocks with ODS OUTPUT capture directives."""
    captures = build_report_only_capture_plan(source_code)
    if not captures:
        return source_code
    header_lines = [
        "/* StrataShift Report-Only Table Capture Wrapper */",
        *[c.ods_snippet for c in captures],
        "",
    ]
    return "\n".join(header_lines) + source_code


def prescreen_unit(
    unit: MigrationUnit,
    *,
    source_code: str | None = None,
    workspace_root: Path | None = None,
    known_librefs: set[str] | None = None,
) -> PreScreenUnitResult:
    """Statically pre-screen one SAS unit to predict validation blockers before spending a SAS run."""
    raw = source_code if source_code is not None else read_legacy_text(Path(unit.absolute_path))
    clean = _strip_sas_comments(raw)

    defined_librefs: set[str] = set(_BUILTIN_LIBREFS) | {k.lower() for k in (known_librefs or set())}
    db_librefs: set[str] = set()
    meta_librefs: set[str] = set()

    for m in _LIBNAME_DEF_RE.finditer(clean):
        defined_librefs.add(m.group(1).lower())
    for m in _META_LIB_RE.finditer(clean):
        meta_librefs.add(m.group(1).lower())
    for m in _DB_LIB_RE.finditer(clean):
        db_librefs.add(m.group(1).lower())

    blockers: list[PreScreenBlocker] = []

    # 1. Missing / Metadata libraries
    if meta_librefs:
        blockers.append(
            PreScreenBlocker(
                code=BlockerCode.MISSING_LIBRARY,
                detail=f"Uses SAS Metadata library engine (`LIBNAME ... META`): {sorted(meta_librefs)}",
                remediation="Map metadata librefs to Unity Catalog schemas via sources.yaml or --table-map.",
            )
        )

    referenced_librefs: set[str] = set()
    for ds in list(unit.inputs_read) + list(unit.outputs_written):
        if "." in ds:
            referenced_librefs.add(ds.split(".", 1)[0].lower())
    undefined_librefs = sorted(lib for lib in referenced_librefs if lib not in defined_librefs)
    if undefined_librefs:
        blockers.append(
            PreScreenBlocker(
                code=BlockerCode.MISSING_LIBRARY,
                detail=f"Undefined libref(s) with no LIBNAME declaration: {undefined_librefs}",
                remediation="Provide LIBNAME definitions, autoexec.sas, or explicit catalog.schema mappings.",
            )
        )

    # 2. External DB logins / pass-through
    has_connect = bool(_CONNECT_TO_RE.search(clean))
    has_auth = bool(_AUTH_RE.search(clean))
    if db_librefs or has_connect or has_auth:
        detail_parts = []
        if db_librefs:
            detail_parts.append(f"DB librefs={sorted(db_librefs)}")
        if has_connect:
            detail_parts.append("PROC SQL CONNECT TO pass-through")
        if has_auth:
            detail_parts.append("explicit DB credentials/AUTHDOMAIN")
        blockers.append(
            PreScreenBlocker(
                code=BlockerCode.EXTERNAL_LOGIN,
                detail="Requires external database authentication (" + ", ".join(detail_parts) + ").",
                remediation="Hydrate Wave -1 Bronze inputs into Unity Catalog (`stratashift sources init`) before proving.",
            )
        )

    # 3. Database writes
    db_write_targets = [
        ds for ds in unit.outputs_written if "." in ds and ds.split(".", 1)[0].lower() in db_librefs
    ]
    if db_write_targets or _DB_EXEC_WRITE_RE.search(clean):
        blockers.append(
            PreScreenBlocker(
                code=BlockerCode.DB_WRITE,
                detail=f"Writes directly to external database ({db_write_targets or ['EXECUTE DML/DDL']}).",
                remediation="Redirect writes to Databricks scratch schema (`scratch_schema`) for safe parity validation.",
            )
        )

    # 4. Missing %INCLUDE files
    if workspace_root is not None:
        missing_incs: list[str] = []
        for m in _INCLUDE_RE.finditer(clean):
            inc_raw = m.group(1).strip()
            inc_name = Path(inc_raw.replace("\\", "/")).name
            if not (workspace_root / inc_raw).exists() and not any(workspace_root.rglob(inc_name)):
                missing_incs.append(inc_raw)
        if missing_incs:
            blockers.append(
                PreScreenBlocker(
                    code=BlockerCode.MISSING_INCLUDE,
                    detail=f"Missing %INCLUDE file(s) not present in workspace: {missing_incs}",
                    remediation="Collect missing server macro/include files before attempting conversion.",
                )
            )

    # 5. Hard-coded period inputs
    period_params = extract_period_parameters(raw)
    suggested_params = {p.param_name: p.suggested_default for p in period_params}
    if period_params:
        blockers.append(
            PreScreenBlocker(
                code=BlockerCode.HARDCODED_PERIOD,
                detail=f"Found {len(period_params)} hard-coded period/date reference(s): {[p.raw_match for p in period_params[:4]]}",
                remediation="Parameterize periods into module `PARAMS` so legacy SAS and Databricks can prove on a current period.",
            )
        )

    # 6. Report-only program (PROC PRINT / FREQ / MEANS with no persistent output table)
    report_captures = build_report_only_capture_plan(raw)
    has_persistent_output = any(
        o for o in unit.outputs_written if o.lower() != "_null_" and not o.lower().endswith("._null_")
    )
    if report_captures and not has_persistent_output:
        blockers.append(
            PreScreenBlocker(
                code=BlockerCode.REPORT_ONLY,
                detail=f"Report-only script ({[c.proc_name for c in report_captures]}) produces no output table.",
                remediation="Capture tabular output via ODS OUTPUT (`OneWayFreqs`/`Summary`) or DataFrame summary comparison.",
            )
        )

    # Classify overall readiness verdict
    blocker_codes = {b.code for b in blockers}
    infra_blockers = {
        BlockerCode.MISSING_LIBRARY,
        BlockerCode.DB_WRITE,
        BlockerCode.EXTERNAL_LOGIN,
        BlockerCode.MISSING_INCLUDE,
    }
    if blocker_codes & infra_blockers:
        verdict = ReadinessVerdict.BLOCKED_INFRASTRUCTURE
    elif BlockerCode.REPORT_ONLY in blocker_codes:
        verdict = ReadinessVerdict.REPORT_ONLY_TABLE_CAPTURE
    elif BlockerCode.HARDCODED_PERIOD in blocker_codes:
        verdict = ReadinessVerdict.NEEDS_PERIOD_PARAMS
    else:
        verdict = ReadinessVerdict.READY_TO_PROVE

    return PreScreenUnitResult(
        unit_id=unit.unit_id,
        source_path=unit.source_path,
        verdict=verdict,
        blockers=blockers,
        period_parameters=period_params,
        suggested_params=suggested_params,
        report_captures=report_captures,
        undefined_librefs=undefined_librefs,
    )


def prescreen_estate(
    units: list[MigrationUnit],
    *,
    project_name: str = "enterprise-migration",
    workspace_root: Path | None = None,
    known_librefs: set[str] | None = None,
) -> PreScreenReport:
    """Statically pre-screen an entire SAS estate before spending SAS validation runs."""
    results: list[PreScreenUnitResult] = []
    breakdown: dict[str, int] = {}

    for u in units:
        res = prescreen_unit(u, workspace_root=workspace_root, known_librefs=known_librefs)
        results.append(res)
        for b in res.blockers:
            breakdown[b.code.value] = breakdown.get(b.code.value, 0) + 1

    ready = sum(1 for r in results if r.verdict == ReadinessVerdict.READY_TO_PROVE)
    needs_params = sum(1 for r in results if r.verdict == ReadinessVerdict.NEEDS_PERIOD_PARAMS)
    report_only = sum(1 for r in results if r.verdict == ReadinessVerdict.REPORT_ONLY_TABLE_CAPTURE)
    blocked = sum(1 for r in results if r.verdict == ReadinessVerdict.BLOCKED_INFRASTRUCTURE)

    return PreScreenReport(
        project_name=project_name,
        total_units=len(results),
        ready_count=ready,
        needs_period_params_count=needs_params,
        report_only_count=report_only,
        blocked_count=blocked,
        estimated_sas_runs_saved=blocked + report_only,
        blocker_breakdown=dict(sorted(breakdown.items(), key=lambda kv: (-kv[1], kv[0]))),
        units=results,
    )


def render_prescreen_markdown(report: PreScreenReport) -> str:
    """Render a crisp Markdown pre-screen readiness summary."""
    lines = [
        f"# StrataShift Pre-Screen Readiness Report — {report.project_name}",
        "",
        f"- **Total Units Scanned:** {report.total_units}",
        f"- **Ready to Prove:** {report.ready_count}",
        f"- **Needs Period Parameterization:** {report.needs_period_params_count}",
        f"- **Report-Only (ODS Table Capture):** {report.report_only_count}",
        f"- **Blocked (Infrastructure/Inputs):** {report.blocked_count}",
        f"- **Estimated Wasted SAS Runs Avoided:** {report.estimated_sas_runs_saved}",
        "",
        "## Blocker Breakdown",
        "",
        "| Blocker | Units |",
        "|---|---:|",
    ]
    for code, cnt in report.blocker_breakdown.items():
        lines.append(f"| `{code}` | {cnt} |")
    if not report.blocker_breakdown:
        lines.append("| *(none)* | 0 |")

    lines.extend(["", "## Per-Unit Verdicts", "", "| Unit | Verdict | Blockers | Suggested PARAMS |", "|---|---|---|---|"])
    for u in report.units:
        b_str = ", ".join(b.code.value for b in u.blockers) or "—"
        p_str = ", ".join(f"{k}={v}" for k, v in u.suggested_params.items()) or "—"
        lines.append(f"| `{u.unit_id}` | `{u.verdict.value}` | {b_str} | {p_str} |")
    return "\n".join(lines) + "\n"
