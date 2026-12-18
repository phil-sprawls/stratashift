"""First-class SAS Source Plugin: deep static analyzer, lineage extractor & hazard detector.

Parses enterprise `.sas` programs and macro libraries to extract:
- LIBNAME mappings, %INCLUDE files, %MACRO definitions & calls, PROC FORMAT maps
- Dataset lineage across DATA steps (DATA / SET / MERGE / UPDATE), PROC SQL
  (CREATE TABLE / FROM / JOIN), and core PROCs (SORT, SUMMARY, MEANS, FREQ,
  TRANSPOSE, APPEND, IMPORT, EXPORT)
- High-value SAS-to-Spark semantic hazards (missing-value sort order, RETAIN + FIRST./LAST.,
  MERGE overwrite behavior, NODUPKEY first-row rule, conditional LAG trap, INTCK/INTNX dates)
"""

from __future__ import annotations

import hashlib
import re
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path

from stratashift.encoding import decode_legacy_bytes, read_legacy_text
from stratashift.models import (
    ExternalFileRef,
    HazardSeverity,
    LogAnomaly,
    MacroReference,
    MigrationDisposition,
    MigrationUnit,
    RootSourceEngine,
    RootSourceRef,
    SemanticHazard,
)
from stratashift.plugins.base import SourcePlugin
from stratashift.plugins.sas_log_analyzer import analyze_sas_log

# Built-in SAS macro language keywords that are NOT user-defined macro calls
_BUILTIN_MACROS: frozenset[str] = frozenset(
    {
        "let",
        "macro",
        "mend",
        "include",
        "inc",
        "if",
        "then",
        "else",
        "do",
        "to",
        "by",
        "until",
        "while",
        "end",
        "put",
        "global",
        "local",
        "symdel",
        "sysfunc",
        "str",
        "nrstr",
        "bquote",
        "nrbquote",
        "quote",
        "nrquote",
        "unquote",
        "eval",
        "sysevalf",
        "scan",
        "substr",
        "upcase",
        "lowcase",
        "length",
        "index",
        "superq",
        "return",
        "goto",
        "abort",
        "display",
        "window",
        "copy",
        "syscall",
        "syslput",
        "sysrput",
        "cmpres",
        "qcmpres",
        "left",
        "qleft",
        "trim",
        "qtrim",
        "verify",
        "datatyp",
        "qlowcase",
        "qupcase",
        "qsubstr",
        "qscan",
        "qsysfunc",
    }
)

_IGNORED_DATASETS: frozenset[str] = frozenset(
    {
        "_null_",
        "_last_",
        "_data_",
        "(",
        ")",
        "as",
        "where",
        "if",
        "by",
        "set",
        "end",
    }
)


def _strip_sas_comments_preserve_lines(source: str) -> str:
    """Replace SAS /* ... */ block comments with spaces while keeping newlines intact."""

    def _repl(match: re.Match[str]) -> str:
        return re.sub(r"[^\n]", " ", match.group(0))

    cleaned = re.sub(r"/\*.*?\*/", _repl, source, flags=re.DOTALL)
    # Also blank out classic `* comment ;` statements at line start
    cleaned = re.sub(
        r"(?m)^([ \t]*)\*[^;]*;",
        lambda m: m.group(1) + re.sub(r"[^\n]", " ", m.group(0)[len(m.group(1)) :]),
        cleaned,
    )
    return cleaned


def _line_of_offset(text: str, offset: int) -> int:
    return text.count("\n", 0, offset) + 1


def _clean_dataset_token(token: str) -> str | None:
    tok = token.strip().strip(";").strip()
    if not tok:
        return None
    # Drop dataset options like `work.cust(keep=a b)`
    tok = tok.split("(")[0].strip()
    if not tok or tok.startswith("&") or tok.startswith("%"):
        return None
    if tok.lower() in _IGNORED_DATASETS:
        return None
    if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$", tok):
        return None
    return tok.lower()


def _slugify_relpath(rel_path: str) -> str:
    no_ext = rel_path.replace("\\", "/")
    if no_ext.lower().endswith(".sas"):
        no_ext = no_ext[:-4]
    return re.sub(r"[^a-zA-Z0-9_]+", "__", no_ext).strip("_").lower()


class SASSourcePlugin(SourcePlugin):
    """Static analyzer and dependency discoverer for SAS codebases (.sas, .egp, companion .log)."""

    name = "sas"
    file_extensions = (".sas", ".egp")

    def discover(self, source_dir: Path) -> list[MigrationUnit]:
        root = Path(source_dir).resolve()
        if not root.exists():
            raise FileNotFoundError(f"SAS source directory not found: {root}")

        units: list[MigrationUnit] = []
        for path in sorted(root.rglob("*")):
            if not path.is_file():
                continue
            ext = path.suffix.lower()
            if ext == ".sas":
                units.append(self.analyze_file(root, path))
            elif ext == ".egp":
                units.extend(self.analyze_egp_archive(root, path))
        return units

    def analyze_egp_archive(self, root: Path, egp_path: Path) -> list[MigrationUnit]:
        """Extract embedded SAS code nodes from a SAS Enterprise Guide (.egp) ZIP archive."""
        extracted_units: list[MigrationUnit] = []
        rel_egp = str(egp_path.relative_to(root)).replace("\\", "/")

        with zipfile.ZipFile(egp_path, "r") as zf:
            sas_entries = [n for n in zf.namelist() if n.lower().endswith(".sas")]
            if sas_entries:
                for entry in sorted(sas_entries):
                    code_text = decode_legacy_bytes(zf.read(entry))
                    virtual_rel = f"{rel_egp}::{entry}"
                    extracted_units.append(
                        self.analyze_source_text(
                            raw_text=code_text,
                            rel_path=virtual_rel,
                            absolute_path=str(egp_path.resolve()),
                            companion_log=None,
                        )
                    )
                return extracted_units

            # Fallback: parse inline <Text> blocks from project.xml inside .egp
            xml_names = [n for n in zf.namelist() if n.lower().endswith("project.xml")]
            for xml_name in xml_names:
                xml_bytes = zf.read(xml_name)
                try:
                    tree = ET.fromstring(xml_bytes)
                except ET.ParseError:
                    continue
                for idx, elem in enumerate(tree.iter()):
                    tag = elem.tag.split("}")[-1].lower()
                    if tag in ("code", "program", "codetask") and elem.text and elem.text.strip():
                        label = elem.attrib.get("name") or f"node_{idx + 1}"
                        virtual_rel = f"{rel_egp}::{label}.sas"
                        extracted_units.append(
                            self.analyze_source_text(
                                raw_text=elem.text,
                                rel_path=virtual_rel,
                                absolute_path=str(egp_path.resolve()),
                                companion_log=None,
                            )
                        )
        return extracted_units

    def analyze_file(self, root: Path, file_path: Path) -> MigrationUnit:
        raw_text = read_legacy_text(file_path)
        rel_path = str(file_path.relative_to(root)).replace("\\", "/")

        # Detect optional companion SAS .log file (same folder or sibling logs/ directory)
        companion_log: Path | None = None
        for candidate in (
            file_path.with_suffix(".log"),
            file_path.parent / "logs" / f"{file_path.stem}.log",
            root / "logs" / f"{file_path.stem}.log",
        ):
            if candidate.exists():
                companion_log = candidate
                break

        return self.analyze_source_text(
            raw_text=raw_text,
            rel_path=rel_path,
            absolute_path=str(file_path.resolve()),
            companion_log=companion_log,
        )

    def analyze_source_text(
        self,
        *,
        raw_text: str,
        rel_path: str,
        absolute_path: str,
        companion_log: Path | None = None,
    ) -> MigrationUnit:
        unit_id = _slugify_relpath(rel_path)
        sha = hashlib.sha256(raw_text.encode("utf-8")).hexdigest()
        clean = _strip_sas_comments_preserve_lines(raw_text)

        libnames = self._extract_libnames(clean)
        includes = self._extract_includes(clean)
        macros_defined = self._extract_macro_defs(clean)
        defined_names = {m.name.lower() for m in macros_defined}
        macros_called = self._extract_macro_calls(clean, defined_names)
        formats_defined = self._extract_formats_defined(clean)
        formats_used = self._extract_formats_used(clean)
        procs_used = self._extract_procs(clean)
        inputs_read, outputs_written = self._extract_datasets(clean)
        external_files = self._extract_external_files(raw_text, clean)
        root_sources = self._extract_root_sources(raw_text, clean, inputs_read, external_files)
        hazards = self._detect_hazards(raw_text, clean)
        log_anomalies = analyze_sas_log(companion_log) if companion_log else []

        unit_type = self._classify_unit(
            rel_path=rel_path,
            macros_defined=macros_defined,
            formats_defined=formats_defined,
            inputs_read=inputs_read,
            outputs_written=outputs_written,
            procs_used=procs_used,
        )

        complexity = self._score_complexity(
            line_count=len(raw_text.splitlines()),
            procs_used=procs_used,
            macros_defined=macros_defined,
            hazards=hazards,
        )
        disposition, disposition_reasons = self._classify_disposition(
            line_count=len(raw_text.splitlines()),
            hazards=hazards,
            external_files=external_files,
            log_anomalies=log_anomalies,
            complexity=complexity,
        )

        return MigrationUnit(
            unit_id=unit_id,
            source_path=rel_path,
            absolute_path=absolute_path,
            unit_type=unit_type,
            platform="sas",
            line_count=len(raw_text.splitlines()),
            content_sha256=sha,
            libnames=libnames,
            includes=includes,
            macros_defined=macros_defined,
            macros_called=macros_called,
            formats_defined=formats_defined,
            formats_used=formats_used,
            inputs_read=inputs_read,
            outputs_written=outputs_written,
            procs_used=procs_used,
            hazards=hazards,
            external_files=external_files,
            root_sources=root_sources,
            log_anomalies=log_anomalies,
            disposition=disposition,
            disposition_reasons=disposition_reasons,
            complexity_score=complexity,
        )

    @staticmethod
    def _extract_libnames(text: str) -> dict[str, str]:
        result: dict[str, str] = {}
        for m in re.finditer(
            r"\bLIBNAME\s+([A-Za-z_][A-Za-z0-9_]*)\s+['\"]([^'\"]+)['\"]",
            text,
            flags=re.IGNORECASE,
        ):
            result[m.group(1).lower()] = m.group(2)
        return result

    @staticmethod
    def _extract_root_sources(
        raw_text: str,
        clean_text: str,
        inputs_read: list[str],
        external_files: list[ExternalFileRef],
    ) -> list[RootSourceRef]:
        """Discover Wave -1 external root sources (RDBMS, pass-through SQL, read-only SAS libs, mainframe/UNC files)."""
        engine_map: dict[str, RootSourceEngine] = {
            "oracle": RootSourceEngine.ORACLE,
            "teradata": RootSourceEngine.TERADATA,
            "db2": RootSourceEngine.DB2,
            "snowflake": RootSourceEngine.SNOWFLAKE,
            "postgres": RootSourceEngine.POSTGRES,
            "postgresql": RootSourceEngine.POSTGRES,
            "sqlsvr": RootSourceEngine.SQLSERVER,
            "sqlserver": RootSourceEngine.SQLSERVER,
            "odbc": RootSourceEngine.ODBC,
            "oledb": RootSourceEngine.ODBC,
            "jdbc": RootSourceEngine.ODBC,
        }

        refs: list[RootSourceRef] = []
        seen_ids: set[str] = set()

        def _add_ref(ref: RootSourceRef) -> None:
            key = ref.source_id.strip().lower()
            if key and key not in seen_ids:
                seen_ids.add(key)
                refs.append(ref.model_copy(update={"source_id": key}))

        # 1. Engine-typed RDBMS LIBNAMEs: `LIBNAME ora ORACLE path=... schema=...;`
        rdbms_pattern = (
            r"\bLIBNAME\s+([A-Za-z_][A-Za-z0-9_]*)\s+"
            r"(ORACLE|TERADATA|DB2|SNOWFLAKE|POSTGRES(?:QL)?|SQLSVR|SQLSERVER|ODBC|OLEDB|JDBC)\b([^;]*);"
        )
        rdbms_libs: dict[str, tuple[RootSourceEngine, str, int]] = {}
        for m in re.finditer(rdbms_pattern, clean_text, flags=re.IGNORECASE):
            libref = m.group(1).lower()
            eng = engine_map.get(m.group(2).lower(), RootSourceEngine.OTHER)
            hint = re.sub(r"\s+", " ", m.group(3)).strip()[:120]
            line_no = _line_of_offset(clean_text, m.start())
            rdbms_libs[libref] = (eng, hint, line_no)

            matched_tables = [ds for ds in inputs_read if ds.lower().startswith(f"{libref}.")]
            if matched_tables:
                for ds in matched_tables:
                    _add_ref(
                        RootSourceRef(
                            source_id=f"{eng.value}:{ds.lower()}",
                            engine=eng,
                            libref=libref,
                            object_name=ds.lower(),
                            connection_hint=hint,
                            evidence_line=line_no,
                        )
                    )
            else:
                _add_ref(
                    RootSourceRef(
                        source_id=f"{eng.value}:{libref}",
                        engine=eng,
                        libref=libref,
                        object_name=libref,
                        connection_hint=hint,
                        evidence_line=line_no,
                    )
                )

        # 2. Explicit PROC SQL pass-through: `CONNECT TO ORACLE (path=...); ... FROM CONNECTION TO ORACLE (...)`
        for m in re.finditer(
            r"\bCONNECT\s+TO\s+(ORACLE|TERADATA|DB2|SNOWFLAKE|POSTGRES(?:QL)?|SQLSVR|SQLSERVER|ODBC|OLEDB|JDBC)\b([^;]*);",
            clean_text,
            flags=re.IGNORECASE,
        ):
            eng_tok = m.group(1).lower()
            eng = engine_map.get(eng_tok, RootSourceEngine.OTHER)
            hint = re.sub(r"\s+", " ", m.group(2)).strip()[:120]
            line_no = _line_of_offset(clean_text, m.start())

            # Inspect tables inside `FROM CONNECTION TO <eng> ( ... )`
            pt_tables: list[str] = []
            for pt in re.finditer(
                rf"\bFROM\s+CONNECTION\s+TO\s+{re.escape(eng_tok)}\s*\((.*?)\)",
                clean_text,
                flags=re.IGNORECASE | re.DOTALL,
            ):
                for tm in re.finditer(
                    r"\b(?:FROM|JOIN)\s+([A-Za-z_][A-Za-z0-9_.$]*)",
                    pt.group(1),
                    flags=re.IGNORECASE,
                ):
                    tbl = tm.group(1).strip().lower()
                    if tbl not in pt_tables:
                        pt_tables.append(tbl)

            if pt_tables:
                for tbl in pt_tables:
                    _add_ref(
                        RootSourceRef(
                            source_id=f"{eng.value}:{tbl}",
                            engine=eng,
                            libref=f"passthrough_{eng.value}",
                            object_name=tbl,
                            connection_hint=hint,
                            evidence_line=line_no,
                        )
                    )
            else:
                _add_ref(
                    RootSourceRef(
                        source_id=f"{eng.value}:passthrough_{line_no}",
                        engine=eng,
                        libref=f"passthrough_{eng.value}",
                        object_name="passthrough_sql",
                        connection_hint=hint,
                        evidence_line=line_no,
                    )
                )

        # 3. Cross-domain read-only external SAS libraries (`LIBNAME act '/sasdata/act' access=readonly;`)
        for m in re.finditer(
            r"\bLIBNAME\s+([A-Za-z_][A-Za-z0-9_]*)\s+['\"]([^'\"]+)['\"][^;]*\bACCESS\s*=\s*READONLY\b",
            clean_text,
            flags=re.IGNORECASE,
        ):
            libref = m.group(1).lower()
            if libref in rdbms_libs:
                continue
            path_hint = m.group(2).strip()
            line_no = _line_of_offset(clean_text, m.start())
            matched_tables = [ds for ds in inputs_read if ds.lower().startswith(f"{libref}.")]
            if matched_tables:
                for ds in matched_tables:
                    _add_ref(
                        RootSourceRef(
                            source_id=f"sas_readonly:{ds.lower()}",
                            engine=RootSourceEngine.SAS_READONLY,
                            libref=libref,
                            object_name=ds.lower(),
                            connection_hint=path_hint,
                            evidence_line=line_no,
                        )
                    )
            else:
                _add_ref(
                    RootSourceRef(
                        source_id=f"sas_readonly:{libref}",
                        engine=RootSourceEngine.SAS_READONLY,
                        libref=libref,
                        object_name=libref,
                        connection_hint=path_hint,
                        evidence_line=line_no,
                    )
                )

        # 4. External file drops & mainframe fixed-width INFILE statements
        has_mainframe_opts = bool(re.search(r"\b(?:LRECL|RECFM\s*=\s*F|EBCDIC)\b", raw_text, flags=re.IGNORECASE))
        for ext_ref in external_files:
            if ext_ref.direction == "write":
                continue
            raw_p = ext_ref.raw_path.strip()
            low_p = raw_p.lower()
            slug = re.sub(r"[^a-z0-9_]+", "_", Path(raw_p.replace("\\", "/")).name.lower()).strip("_") or "file"
            if low_p.endswith((".dat", ".ebc", ".ebcdic")) or (
                has_mainframe_opts and ext_ref.file_format in ("flat_file", "delimited", "other")
            ):
                eng = RootSourceEngine.FILE_MAINFRAME
            elif ext_ref.is_network_share or ext_ref.file_format in ("excel", "xlsx", "xls"):
                eng = RootSourceEngine.FILE_UNC
            else:
                eng = RootSourceEngine.FILE_RAW
            _add_ref(
                RootSourceRef(
                    source_id=f"{eng.value}:{slug}",
                    engine=eng,
                    libref="",
                    object_name=raw_p,
                    connection_hint=ext_ref.file_format,
                    evidence_line=ext_ref.line_number,
                )
            )

        return refs

    @staticmethod
    def _extract_includes(text: str) -> list[str]:
        includes: list[str] = []
        for m in re.finditer(
            r"%INC(?:LUDE)?\s+['\"]([^'\"]+)['\"]", text, flags=re.IGNORECASE
        ):
            val = m.group(1).strip()
            if val not in includes:
                includes.append(val)
        return includes

    @staticmethod
    def _extract_macro_defs(text: str) -> list[MacroReference]:
        defs: list[MacroReference] = []
        for m in re.finditer(
            r"%MACRO\s+([A-Za-z_][A-Za-z0-9_]*)(?:\s*\(([^)]*)\))?",
            text,
            flags=re.IGNORECASE,
        ):
            name = m.group(1).lower()
            raw_params = m.group(2) or ""
            params = [
                p.split("=")[0].strip().lower()
                for p in raw_params.split(",")
                if p.strip()
            ]
            defs.append(
                MacroReference(
                    name=name,
                    kind="definition",
                    parameters=params,
                    line_number=_line_of_offset(text, m.start()),
                )
            )
        return defs

    @staticmethod
    def _extract_macro_calls(text: str, locally_defined: set[str]) -> list[MacroReference]:
        calls: list[MacroReference] = []
        seen: set[str] = set()
        for m in re.finditer(r"%([A-Za-z_][A-Za-z0-9_]*)\s*\(", text):
            name = m.group(1).lower()
            if name in _BUILTIN_MACROS or name in locally_defined or name in seen:
                continue
            seen.add(name)
            calls.append(
                MacroReference(
                    name=name,
                    kind="invocation",
                    line_number=_line_of_offset(text, m.start()),
                )
            )
        return calls

    @staticmethod
    def _extract_formats_defined(text: str) -> list[str]:
        fmts: list[str] = []
        for block in re.finditer(
            r"\bPROC\s+FORMAT\b.*?\bRUN\s*;", text, flags=re.IGNORECASE | re.DOTALL
        ):
            for m in re.finditer(
                r"\b(?:IN)?VALUE\s+(\$?[A-Za-z_][A-Za-z0-9_]*)",
                block.group(0),
                flags=re.IGNORECASE,
            ):
                name = m.group(1).lower()
                if name not in fmts:
                    fmts.append(name)
        return fmts

    @staticmethod
    def _extract_formats_used(text: str) -> list[str]:
        used: list[str] = []
        # Match PUT(expr, $fmt.) or PUT(expr, fmt.) excluding standard numeric/date formats
        builtin_fmts = {
            "best",
            "comma",
            "dollar",
            "date",
            "yymmdd",
            "datetime",
            "percent",
            "z",
            "f",
            "w",
            "char",
        }
        for m in re.finditer(
            r"\bPUT\s*\([^,]+,\s*(\$?[A-Za-z_][A-Za-z0-9_]*)\s*\.",
            text,
            flags=re.IGNORECASE,
        ):
            fmt = m.group(1).lower()
            base = re.sub(r"\d+$", "", fmt.lstrip("$"))
            if base not in builtin_fmts and fmt not in used:
                used.append(fmt)
        return used

    @staticmethod
    def _extract_procs(text: str) -> list[str]:
        procs: list[str] = []
        for m in re.finditer(r"\bPROC\s+([A-Za-z_][A-Za-z0-9_]*)", text, flags=re.IGNORECASE):
            name = m.group(1).upper()
            if name not in procs:
                procs.append(name)
        return procs

    @staticmethod
    def _extract_datasets(text: str) -> tuple[list[str], list[str]]:
        inputs: list[str] = []
        outputs: list[str] = []
        first_read_step: dict[str, int] = {}
        first_write_step: dict[str, int] = {}

        # Strip quoted string literals so prose inside TITLE / %PUT / notes never matches SQL/DATA clauses
        no_strings = re.sub(r"'[^']*'|\"[^\"]*\"", " ", text)

        def _is_system_view(ds: str) -> bool:
            return ds.startswith(("dictionary.", "sashelp."))

        def _add_in(tok: str, step_idx: int) -> None:
            cleaned = _clean_dataset_token(tok)
            if not cleaned or _is_system_view(cleaned):
                return
            if cleaned not in inputs:
                inputs.append(cleaned)
            first_read_step.setdefault(cleaned, step_idx)

        def _add_out(tok: str, step_idx: int) -> None:
            cleaned = _clean_dataset_token(tok)
            if not cleaned or _is_system_view(cleaned):
                return
            if cleaned not in outputs:
                outputs.append(cleaned)
            first_write_step.setdefault(cleaned, step_idx)

        # Process step-by-step (separated by RUN;/QUIT;) so post-write self-audits
        # like `proc print data=adam.adsl(obs=10);` are not misclassified as upstream inputs.
        step_chunks = re.split(r"(?i)\b(?:RUN|QUIT)\s*;", no_strings)
        for step_idx, chunk in enumerate(step_chunks):
            if not chunk.strip():
                continue

            # 1. DATA step outputs: `DATA a.b c.d;` at statement start
            for m in re.finditer(r"(?im)(?:^|;)\s*DATA\s+([^;]+);", chunk):
                header = m.group(1)
                for part in re.split(r"\s+", header):
                    if "=" in part or part.startswith("/"):
                        break
                    _add_out(part, step_idx)

            # 2. DATA step inputs: `SET ...;`, `MERGE ...;`, `UPDATE ...;` at statement start
            for m in re.finditer(
                r"(?im)(?:^|;)\s*(?:SET|MERGE|UPDATE)\s+([^;]+);", chunk
            ):
                cleaned_clause = re.sub(r"\([^)]*\)", " ", m.group(1))
                for part in re.split(r"\s+", cleaned_clause):
                    if "=" in part or part.lower() in ("end", "nobs", "key", "point", "open"):
                        continue
                    _add_in(part, step_idx)

            # 3. PROC SQL outputs & inputs
            if re.search(r"\bPROC\s+SQL\b", chunk, flags=re.IGNORECASE):
                sql_start = re.search(r"\bPROC\s+SQL\b", chunk, flags=re.IGNORECASE)
                sql_text = chunk[sql_start.start() :] if sql_start else chunk
                for m in re.finditer(
                    r"\bCREATE\s+(?:TABLE|VIEW)\s+([A-Za-z_][A-Za-z0-9_.]*)",
                    sql_text,
                    flags=re.IGNORECASE,
                ):
                    _add_out(m.group(1), step_idx)

                for m in re.finditer(
                    r"\b(?:FROM|JOIN)\s+([A-Za-z_][A-Za-z0-9_.]*)",
                    sql_text,
                    flags=re.IGNORECASE,
                ):
                    _add_in(m.group(1), step_idx)

            # 4. PROC options: `DATA=ds`, `OUT=ds`
            for m in re.finditer(
                r"\bDATA\s*=\s*([A-Za-z_][A-Za-z0-9_.]*)", chunk, flags=re.IGNORECASE
            ):
                _add_in(m.group(1), step_idx)

            for m in re.finditer(
                r"\bOUT\s*=\s*([A-Za-z_][A-Za-z0-9_.]*)", chunk, flags=re.IGNORECASE
            ):
                _add_out(m.group(1), step_idx)

        def _is_temp_work(ds: str) -> bool:
            # In SAS, single-level names (`foo`) and `work.foo` are session-temporary tables.
            return ds.startswith("work.") or "." not in ds

        # Remove:
        # (a) temporary work datasets written & read inside the same script, and
        # (b) persisted datasets written earlier in the script and only read in later steps
        #     (e.g., `proc print data=sdtm.dm(obs=10);` audit checks after `data sdtm.dm;`).
        out_set = set(outputs)
        external_inputs = [
            ds
            for ds in inputs
            if not (
                ds in out_set
                and (
                    _is_temp_work(ds)
                    or first_read_step.get(ds, -1) > first_write_step.get(ds, 10**9)
                )
            )
        ]
        # Prefer persisted two-level non-work datasets as primary outputs when present
        persisted_outputs = [ds for ds in outputs if not _is_temp_work(ds)]
        final_outputs = persisted_outputs if persisted_outputs else outputs

        return external_inputs, final_outputs

    @staticmethod
    def _detect_hazards(raw_text: str, clean_text: str) -> list[SemanticHazard]:
        raw_lines = raw_text.splitlines()
        hazards: list[SemanticHazard] = []

        def _snippet(line_no: int) -> str:
            if 1 <= line_no <= len(raw_lines):
                return raw_lines[line_no - 1].strip()[:120]
            return ""

        rules: list[tuple[str, HazardSeverity, str, str, str, str]] = [
            (
                "SAS_RETAIN_BY_GROUP",
                HazardSeverity.HIGH,
                "Stateful BY-group RETAIN / FIRST. / LAST. processing",
                r"\bRETAIN\b|\bFIRST\.[A-Za-z_]+|\bLAST\.[A-Za-z_]+",
                "SAS DATA step RETAIN carries state sequentially across observations within a BY-group.",
                "Translate to PySpark Window functions (orderBy + cumulative sum/lag) or grouped aggregations with explicit reset semantics.",
            ),
            (
                "SAS_MERGE_SEMANTICS",
                HazardSeverity.HIGH,
                "SAS DATA step MERGE with BY-group / IN= flags",
                r"\bMERGE\s+[^;]+;",
                "SAS MERGE performs positional many-to-many pairing and silently overwrites shared non-BY columns from later datasets.",
                "Inspect join cardinality and IN= filter flags; use explicit Spark left/inner/full joins and explicit column coalescing.",
            ),
            (
                "SAS_NODUPKEY_ORDER",
                HazardSeverity.MEDIUM,
                "PROC SORT NODUPKEY first-observation deduplication",
                r"\bNODUPKEY\b|\bNODUPREC\b",
                "PROC SORT NODUPKEY retains the FIRST observation per BY key according to the full sort order.",
                "Use `Window.partitionBy(keys).orderBy(...)` with `row_number() == 1` instead of nondeterministic `dropDuplicates()`.",
            ),
            (
                "SAS_MISSING_COMPARISON",
                HazardSeverity.CRITICAL,
                "SAS missing numeric value ('.') comparison hazard",
                r"(?:<=|<|>=|>|=)\s*\.(?!\d)|\bMISSING\s*\(",
                "In SAS, numeric missing `.` evaluates as LESS THAN any negative number, whereas SQL/Spark NULL propagates UNKNOWN.",
                "Guard numeric comparisons explicitly with `coalesce()` or `isNull()` / `isNotNull()` before inequality checks.",
            ),
            (
                "SAS_LAG_CONDITIONAL",
                HazardSeverity.CRITICAL,
                "LAG/DIF function queue semantics",
                r"\b(?:LAG|DIF)\d*\s*\(",
                "SAS LAG/DIF updates an internal FIFO queue ONLY when executed—calling it inside IF/THEN produces subtle shift bugs.",
                "Verify whether LAG is executed unconditionally; map to Spark `F.lag()` over an explicit Window specification.",
            ),
            (
                "SAS_DATE_FUNCTIONS",
                HazardSeverity.MEDIUM,
                "SAS date/interval arithmetic (INTCK / INTNX / MDY)",
                r"\b(?:INTCK|INTNX|MDY|DHMS|DATEPART)\s*\(",
                "SAS epoch is 1960-01-01 and INTCK counts calendar interval boundaries (not elapsed 30-day chunks).",
                "Use calendar-boundary helpers in `shared/sas_compat.py` (e.g., `(year2-year1)*12 + (month2-month1)` for INTCK('MONTH')).",
            ),
            (
                "SAS_CUSTOM_FORMAT",
                HazardSeverity.MEDIUM,
                "PROC FORMAT custom value/range mapping",
                r"\bPROC\s+FORMAT\b|\bPUT\s*\([^,]+,\s*\$?[A-Za-z_][A-Za-z0-9_]*\.",
                "Custom SAS formats encode critical business lookup tables and range bucketing rules.",
                "Centralize lookup dictionaries / range functions in `shared/sas_compat.py` and register as Spark expressions/UDFs.",
            ),
            (
                "SAS_ARRAY_DO_LOOP",
                HazardSeverity.MEDIUM,
                "SAS ARRAY / DO iterative row transformation",
                r"\bARRAY\s+[A-Za-z_][A-Za-z0-9_]*",
                "Row-wise ARRAY/DO loops compute vector expressions or horizontal aggregations across columns.",
                "Vectorize into Spark Column expressions or higher-order array functions (`F.aggregate`, `F.transform`).",
            ),
            (
                "SAS_PROC_TRANSPOSE",
                HazardSeverity.MEDIUM,
                "PROC TRANSPOSE dynamic wide/long pivot",
                r"\bPROC\s+TRANSPOSE\b",
                "PROC TRANSPOSE reshapes datasets dynamically based on ID/VAR values.",
                "Replace with explicit Spark `groupBy().pivot().agg()` or `stack()` / `unpivot()` with deterministic column naming.",
            ),
            (
                "SAS_DYNAMIC_MACRO_VAR",
                HazardSeverity.LOW,
                "SAS macro variable substitution (&var.)",
                r"&[A-Za-z_][A-Za-z0-9_]*\.?",
                "Macro variables parameterize dates, paths, or dynamic SQL clauses at compile time.",
                "Promote macro variables to typed Python module constants or Databricks job parameters (`dbutils.widgets`).",
            ),
            (
                "SAS_EXCEL_NETWORK_IO",
                HazardSeverity.HIGH,
                "External Excel / network-drive file I/O (\\server\\share, S:\\, .xlsx)",
                r"(?:DBMS\s*=\s*(?:XLSX?|EXCEL|EXCELCS)|LIBNAME\s+[A-Za-z_][A-Za-z0-9_]*\s+(?:XLSX|EXCEL|PCFILES)|['\"](?:\\\\[^'\"]+|[A-Za-z]:\\[^'\"]+|[^'\"]+\.(?:xlsx?|xlsb|xlsm))['\"])",
                "Cloud Databricks clusters cannot mount on-prem Windows SMB/UNC network shares or mutate Excel workbooks directly.",
                "Bridge network-share files to Unity Catalog Volumes (ADF Self-Hosted IR / DataSync / SharePoint sync) and decouple Bronze Excel ingestion + quarantine from Gold Delta transforms.",
            ),
            (
                "SAS_CALL_EXECUTE_DYNAMIC",
                HazardSeverity.CRITICAL,
                "Runtime dynamic code generation (CALL EXECUTE / CALL SYMPUTX)",
                r"\bCALL\s+EXECUTE\s*\(|\bCALL\s+SYMPUTX?\s*\(",
                "CALL EXECUTE / CALL SYMPUTX dynamically builds SAS steps from runtime data values, which cannot be statically transpiled 1:1.",
                "Capture expanded runtime code via SAS `OPTIONS MPRINT MFILE;` and re-engineer as metadata-driven Databricks `for_each_task` or parameterized Spark SQL.",
            ),
            (
                "SAS_HASH_OR_POINT_ACCESS",
                HazardSeverity.CRITICAL,
                "Procedural in-memory HASH object, POINT= random access, or MODIFY mutation",
                r"\bDECLARE\s+HASH\b|\bPOINT\s*=\s*[A-Za-z_]|\bMODIFY\s+[A-Za-z_][A-Za-z0-9_.]*\s*;",
                "SAS HASH objects, direct-address POINT= loops, and in-place MODIFY mutations are procedural single-node patterns incompatible with distributed Spark.",
                "Re-engineer into Spark broadcast joins, Window functions, or Delta Lake `MERGE INTO` statements.",
            ),
            (
                "SAS_OS_SHELL_EXEC",
                HazardSeverity.CRITICAL,
                "OS shell execution, PIPE, FTP, or direct SMTP email from SAS",
                r"(?m)(?:^|;)\s*(?:X|SYSTASK)\s+['\"]|\bFILENAME\s+[A-Za-z_][A-Za-z0-9_]*\s+(?:PIPE|EMAIL|FTP|SFTP)\b",
                "Legacy script shells out to OS commands, pipes, FTP, or email directly from the SAS host.",
                "Replace with Databricks Workflows tasks, cloud transfer services, and enterprise notification webhooks.",
            ),
            (
                "SAS_STATISTICAL_OR_PROC",
                HazardSeverity.HIGH,
                "Statistical / econometric / optimization PROC (requires Python ML/Stats replacement)",
                r"\bPROC\s+(?:LOGISTIC|GENMOD|MIXED|GLIMMIX|OPTMODEL|SURVEYSELECT|PHREG|LIFETEST|GLM|REG|ARIMA|NLIN|FACTOR|CLUSTER)\b",
                "Specialized SAS analytical PROCs have no 1:1 Spark SQL equivalent.",
                "Re-engineer on Databricks ML Runtime using governed `statsmodels` / `scikit-learn` / `scipy` / `Pyomo` + MLflow, verified via statistical tolerance parity.",
            ),
            (
                "SAS_ODS_REPORT_DELIVERABLE",
                HazardSeverity.MEDIUM,
                "Formatted ODS report deliverable (ODS EXCEL / PDF / RTF / PROC REPORT)",
                r"\bODS\s+(?:EXCEL|PDF|RTF|TAGSETS\.EXCELXP|POWERPOINT)\b|\bPROC\s+(?:REPORT|TABULATE)\b",
                "Presentation styling is tightly coupled to data logic in legacy SAS.",
                "Decouple: materialize a 100% parity-certified Gold Delta table first, then attach a thin Databricks SQL Dashboard or `openpyxl` template delivery task.",
            ),
        ]

        for code, severity, title, pattern, desc, hint in rules:
            match = re.search(pattern, clean_text, flags=re.IGNORECASE)
            if match:
                line_no = _line_of_offset(clean_text, match.start())
                hazards.append(
                    SemanticHazard(
                        code=code,
                        severity=severity,
                        title=title,
                        description=desc,
                        line_number=line_no,
                        snippet=_snippet(line_no),
                        mitigation_hint=hint,
                    )
                )

        return hazards

    @staticmethod
    def _extract_external_files(raw_text: str, clean_text: str) -> list[ExternalFileRef]:
        """Catalog every Excel, CSV, flat file, ODS report, and Windows UNC network share reference."""
        del raw_text
        refs: list[ExternalFileRef] = []
        seen: set[tuple[str, str]] = set()

        def _classify_format(path_str: str, stmt_hint: str) -> str:
            low = path_str.lower()
            hint = stmt_hint.lower()
            if "ods_excel" in hint:
                return "ods_excel"
            if "ods_pdf" in hint:
                return "ods_pdf"
            if low.endswith((".xlsx", ".xls", ".xlsb", ".xlsm")) or "xlsx" in hint or "excel" in hint:
                return "excel"
            if low.endswith(".csv"):
                return "csv"
            if low.endswith((".sas7bdat", ".xpt")):
                return "sas7bdat"
            if low.endswith((".txt", ".dat", ".tsv", ".fwf")):
                return "text"
            return "unknown"

        def _is_network_path(path_str: str) -> bool:
            return (
                path_str.startswith("\\\\")
                or bool(re.match(r"^[A-Za-z]:\\", path_str))
                or "sharepoint" in path_str.lower()
            )

        def _recommend_uc_path(path_str: str, direction: str, fmt: str) -> str:
            leaf = re.split(r"[\\/]", path_str.strip())[-1] or "file.xlsx"
            slug = re.sub(r"[^a-zA-Z0-9._-]", "_", leaf).lower()
            vol = "egress_reports" if direction == "write" else (
                "landing_excel" if fmt in ("excel", "ods_excel") else "landing_files"
            )
            return f"/Volumes/enterprise_migration/{vol}/{slug}"

        def _add_ref(
            *,
            direction: str,
            raw_path: str,
            proc_or_stmt: str,
            offset: int,
            sheet_name: str | None = None,
            fmt_hint: str = "",
        ) -> None:
            cleaned = raw_path.strip()
            if not cleaned or cleaned.startswith("&") and "/" not in cleaned and "\\" not in cleaned:
                return
            key = (direction, cleaned.lower())
            if key in seen:
                return
            seen.add(key)
            fmt = _classify_format(cleaned, fmt_hint or proc_or_stmt)
            refs.append(
                ExternalFileRef(
                    direction=direction,
                    file_format=fmt,
                    raw_path=cleaned,
                    is_network_share=_is_network_path(cleaned),
                    sheet_name=sheet_name,
                    proc_or_stmt=proc_or_stmt,
                    line_number=_line_of_offset(clean_text, offset),
                    recommended_uc_volume_path=_recommend_uc_path(cleaned, direction, fmt),
                )
            )

        # 1. PROC IMPORT blocks
        for block in re.finditer(
            r"\bPROC\s+IMPORT\b.*?\bRUN\s*;", clean_text, flags=re.IGNORECASE | re.DOTALL
        ):
            btxt = block.group(0)
            pm = re.search(r"\bDATAFILE\s*=\s*['\"]([^'\"]+)['\"]", btxt, flags=re.IGNORECASE)
            sm = re.search(r"\bSHEET\s*=\s*['\"]([^'\"]+)['\"]", btxt, flags=re.IGNORECASE)
            dm = re.search(r"\bDBMS\s*=\s*([A-Za-z0-9_]+)", btxt, flags=re.IGNORECASE)
            if pm:
                _add_ref(
                    direction="read",
                    raw_path=pm.group(1),
                    proc_or_stmt="PROC IMPORT",
                    offset=block.start(),
                    sheet_name=sm.group(1) if sm else None,
                    fmt_hint=dm.group(1) if dm else "",
                )

        # 2. PROC EXPORT blocks
        for block in re.finditer(
            r"\bPROC\s+EXPORT\b.*?\bRUN\s*;", clean_text, flags=re.IGNORECASE | re.DOTALL
        ):
            btxt = block.group(0)
            pm = re.search(r"\bOUTFILE\s*=\s*['\"]([^'\"]+)['\"]", btxt, flags=re.IGNORECASE)
            sm = re.search(r"\bSHEET\s*=\s*['\"]([^'\"]+)['\"]", btxt, flags=re.IGNORECASE)
            dm = re.search(r"\bDBMS\s*=\s*([A-Za-z0-9_]+)", btxt, flags=re.IGNORECASE)
            if pm:
                _add_ref(
                    direction="write",
                    raw_path=pm.group(1),
                    proc_or_stmt="PROC EXPORT",
                    offset=block.start(),
                    sheet_name=sm.group(1) if sm else None,
                    fmt_hint=dm.group(1) if dm else "",
                )

        # 3. LIBNAME <alias> XLSX/EXCEL/PCFILES '<path>'
        for m in re.finditer(
            r"\bLIBNAME\s+[A-Za-z_][A-Za-z0-9_]*\s+(XLSX|EXCEL|PCFILES)\s+['\"]([^'\"]+)['\"]",
            clean_text,
            flags=re.IGNORECASE,
        ):
            _add_ref(
                direction="read_write",
                raw_path=m.group(2),
                proc_or_stmt=f"LIBNAME {m.group(1).upper()}",
                offset=m.start(),
                fmt_hint="excel",
            )

        # 4. ODS EXCEL / PDF / RTF FILE='...'
        for m in re.finditer(
            r"\bODS\s+(EXCEL|PDF|RTF|TAGSETS\.EXCELXP)\b[^;]*?\bFILE\s*=\s*['\"]([^'\"]+)['\"]",
            clean_text,
            flags=re.IGNORECASE | re.DOTALL,
        ):
            ods_kind = m.group(1).upper()
            hint = "ods_excel" if "EXCEL" in ods_kind else "ods_pdf"
            _add_ref(
                direction="write",
                raw_path=m.group(2),
                proc_or_stmt=f"ODS {ods_kind}",
                offset=m.start(),
                fmt_hint=hint,
            )

        # 5. INFILE / FILE direct paths
        for m in re.finditer(
            r"(?im)(?:^|;)\s*(INFILE|FILE)\s+['\"]([^'\"]+)['\"]", clean_text
        ):
            stmt = m.group(1).upper()
            _add_ref(
                direction="read" if stmt == "INFILE" else "write",
                raw_path=m.group(2),
                proc_or_stmt=stmt,
                offset=m.start(),
            )

        return refs

    @staticmethod
    def _classify_disposition(
        *,
        line_count: int,
        hazards: list[SemanticHazard],
        external_files: list[ExternalFileRef],
        log_anomalies: list[LogAnomaly],
        complexity: float,
    ) -> tuple[MigrationDisposition, list[str]]:
        """Classify unit into Tier A (autonomous), Tier B (re-engineer), or Tier C (replace)."""
        codes = {h.code for h in hazards}
        log_codes = {a.code for a in log_anomalies}
        reasons: list[str] = []

        if "SAS_STATISTICAL_OR_PROC" in codes:
            reasons.append("Contains statistical/OR PROC requiring Python ML/Stats replacement on Databricks ML Runtime.")
        if "SAS_OS_SHELL_EXEC" in codes:
            reasons.append("Shells out to OS commands/PIPE/FTP/EMAIL; replace with cloud orchestration & webhooks.")
        if reasons:
            return MigrationDisposition.TIER_C_REPLACE, reasons

        if "SAS_CALL_EXECUTE_DYNAMIC" in codes:
            reasons.append("Dynamic runtime codegen (CALL EXECUTE / CALL SYMPUTX); capture MPRINT log and re-engineer.")
        if "SAS_HASH_OR_POINT_ACCESS" in codes:
            reasons.append("Procedural HASH/POINT=/MODIFY pattern requires set-based Spark/Delta redesign.")
        if "SAS_LOG_MERGE_REPEAT_BY" in log_codes:
            reasons.append("Historical SAS log shows positional many-to-many MERGE; requires explicit join redesign.")
        if any(f.is_network_share or f.file_format in ("excel", "ods_excel") for f in external_files):
            reasons.append("Reads/writes Excel or Windows network-drive paths; requires UC Volume bridge + decoupled delivery.")
        if line_count > 600 or complexity >= 30.0:
            reasons.append(f"Large/complex monolith ({line_count} LOC, complexity {complexity:.1f}); decompose before wave execution.")

        if reasons:
            return MigrationDisposition.TIER_B_REENGINEER, reasons

        return (
            MigrationDisposition.TIER_A_AUTONOMOUS,
            ["Clean SQL/DATA/PROC pipeline suitable for autonomous parallel worker swarm migration."],
        )

    @staticmethod
    def _classify_unit(
        *,
        rel_path: str,
        macros_defined: list[MacroReference],
        formats_defined: list[str],
        inputs_read: list[str],
        outputs_written: list[str],
        procs_used: list[str],
    ) -> str:
        low = rel_path.lower()
        if (macros_defined or formats_defined) and not outputs_written:
            return "macro_library"
        if "ingest" in low or "raw" in low or "IMPORT" in procs_used:
            return "ingestion"
        if "summary" in low or "exec" in low or "mart" in low or "TRANSPOSE" in procs_used:
            return "mart"
        if inputs_read and outputs_written:
            return "transformation"
        return "workflow"

    @staticmethod
    def _score_complexity(
        *,
        line_count: int,
        procs_used: list[str],
        macros_defined: list[MacroReference],
        hazards: list[SemanticHazard],
    ) -> float:
        weights = {
            HazardSeverity.LOW: 0.5,
            HazardSeverity.MEDIUM: 1.5,
            HazardSeverity.HIGH: 3.0,
            HazardSeverity.CRITICAL: 4.5,
        }
        score = 1.0 + (line_count / 40.0) + (0.6 * len(procs_used)) + (1.2 * len(macros_defined))
        score += sum(weights[h.severity] for h in hazards)
        return round(score, 2)
