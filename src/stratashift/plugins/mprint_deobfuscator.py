"""MPRINT Dynamic Macro De-Obfuscator (`OPTIONS MPRINT MFILE SYMBOLGEN`).

Enterprise SAS estates routinely hide table lineage and business rules inside
nested `%MACRO` loops and `CALL EXECUTE` runtime code generation (Tier B).
Rather than forcing an LLM to guess what dynamic macro code expands to at runtime,
this module pairs raw `.sas` scripts with a single normal nightly run's `.log` /
`.mfile` output to:

1. Extract `MPRINT(MACRO_NAME):` expanded runtime SAS statements
2. Extract `NOTE: CALL EXECUTE generated line.` (`1 + ...`, `2 + ...`) runtime code
3. Extract `SYMBOLGEN:` resolved macro variable tables (`&var.` -> literal value)
4. Emit clean, statically transpilable `.sas` files and re-run `SASSourcePlugin`
   to measure Tier B -> Tier A promotions and newly uncovered hidden table lineage.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

from stratashift.models import (
    MigrationDisposition,
    MPrintBatchReport,
    MPrintExpansionResult,
)
from stratashift.plugins.sas_log_analyzer import analyze_sas_log
from stratashift.plugins.sas_plugin import SASSourcePlugin

_MPRINT_LINE_RE = re.compile(r"^\s*MPRINT\(([^)]+)\):\s*(.*)$")
_CALL_EXEC_HEADER_RE = re.compile(r"^\s*NOTE:\s+CALL\s+EXECUTE\s+generated\s+line\.", re.IGNORECASE)
_CALL_EXEC_LINE_RE = re.compile(r"^\s*\d+\s+\+\s*(.*)$")
_SYMBOLGEN_RE = re.compile(
    r"^\s*SYMBOLGEN:\s+Macro\s+variable\s+([A-Za-z_][A-Za-z0-9_]*)\s+resolves\s+to\s+(.*)$",
    re.IGNORECASE,
)


@dataclass(slots=True)
class ParsedRuntimeExpansion:
    """Structured runtime expansion extracted from a SAS `.log` or `.mfile`."""

    mprint_lines: list[tuple[str, str]] = field(default_factory=list)
    call_execute_lines: list[str] = field(default_factory=list)
    resolved_symbols: dict[str, str] = field(default_factory=dict)
    raw_mfile_text: str = ""

    @property
    def macros_expanded(self) -> list[str]:
        seen: list[str] = []
        for macro_name, _ in self.mprint_lines:
            if macro_name not in seen:
                seen.append(macro_name)
        return seen

    def render_expanded_sas(self, *, source_path: str, log_path: str) -> str:
        """Render clean, statically analyzable SAS code from captured runtime statements."""
        if self.raw_mfile_text.strip():
            body = self.raw_mfile_text.strip()
        else:
            parts: list[str] = []
            last_macro: str | None = None
            for macro_name, stmt in self.mprint_lines:
                if macro_name != last_macro:
                    parts.append(f"\n/* --- MPRINT({macro_name}) --- */")
                    last_macro = macro_name
                parts.append(stmt)
            if self.call_execute_lines:
                parts.append("\n/* --- CALL EXECUTE runtime generated statements --- */")
                parts.extend(self.call_execute_lines)
            body = "\n".join(parts).strip()

        header_lines = [
            "/*",
            " * StrataShift MPRINT De-Obfuscated SAS",
            f" * Original Script : {source_path}",
            f" * Runtime Log     : {log_path}",
            f" * Macros Expanded : {', '.join(self.macros_expanded) or '(MFILE)'}",
            f" * CALL EXECUTE    : {len(self.call_execute_lines)} line(s)",
        ]
        if self.resolved_symbols:
            sym_preview = ", ".join(f"{k}={v}" for k, v in list(self.resolved_symbols.items())[:12])
            header_lines.append(f" * Resolved Symbols: {sym_preview}")
        header_lines.append(" */\n")

        # Substitute any leftover &var. references if SYMBOLGEN captured their literal values
        expanded_body = body
        for sym, val in self.resolved_symbols.items():
            expanded_body = re.sub(
                rf"&{re.escape(sym)}\.?",
                val,
                expanded_body,
                flags=re.IGNORECASE,
            )

        return "\n".join(header_lines) + expanded_body + "\n"


def parse_sas_runtime_log(log_path: Path) -> ParsedRuntimeExpansion:
    """Parse `MPRINT(...)`, `CALL EXECUTE`, and `SYMBOLGEN` statements from a SAS `.log` or `.mfile`."""
    text = log_path.read_text(encoding="utf-8", errors="replace")
    ext = log_path.suffix.lower()
    if ext in (".mfile", ".mprint") or log_path.name.lower().endswith(".mprint.sas"):
        return ParsedRuntimeExpansion(raw_mfile_text=text)

    parsed = ParsedRuntimeExpansion()
    in_call_execute_block = False

    for raw_line in text.splitlines():
        m_sym = _SYMBOLGEN_RE.match(raw_line)
        if m_sym:
            var = m_sym.group(1).strip().upper()
            val = m_sym.group(2).strip().rstrip(".")
            parsed.resolved_symbols[var] = val
            in_call_execute_block = False
            continue

        m_mp = _MPRINT_LINE_RE.match(raw_line)
        if m_mp:
            parsed.mprint_lines.append((m_mp.group(1).strip(), m_mp.group(2)))
            in_call_execute_block = False
            continue

        if _CALL_EXEC_HEADER_RE.match(raw_line):
            in_call_execute_block = True
            continue

        if in_call_execute_block:
            m_ce = _CALL_EXEC_LINE_RE.match(raw_line)
            if m_ce:
                parsed.call_execute_lines.append(m_ce.group(1))
                continue
            # Stop collecting CALL EXECUTE block once a normal NOTE/ERROR/blank line resumes
            if raw_line.strip():
                in_call_execute_block = False

    return parsed


def generate_mprint_capture_wrapper(
    script_path: str = "my_dynamic_job.sas",
    output_dir: str = "/tmp/stratashift_mprint",
) -> str:
    """Generate a zero-side-effect SAS capture snippet to record MPRINT/MFILE/SYMBOLGEN in one run."""
    stem = Path(script_path).stem
    return (
        f"/* StrataShift Read-Only MPRINT Capture Wrapper (zero production logic changes) */\n"
        f"filename mprint '{output_dir}/{stem}.mfile';\n"
        f"options mprint mfile symbolgen mlogic;\n"
        f"%include '{script_path}';\n"
        f"options nomprint nomfile nosymbolgen;\n"
        f"filename mprint clear;\n"
    )


class MPrintDeobfuscator:
    """Pairs raw SAS scripts with runtime `.log`/`.mfile` outputs to promote Tier B -> Tier A."""

    def __init__(self, plugin: SASSourcePlugin | None = None) -> None:
        self.plugin = plugin or SASSourcePlugin()

    @staticmethod
    def find_runtime_log(
        sas_file: Path,
        *,
        source_root: Path,
        logs_dir: Path | None = None,
    ) -> Path | None:
        """Locate a companion `.mfile`, `.mprint.sas`, or `.log` file for `sas_file`."""
        stem = sas_file.stem
        rel_parent = sas_file.parent.relative_to(source_root)
        search_dirs = [sas_file.parent, sas_file.parent / "logs", source_root / "logs"]
        if logs_dir is not None:
            search_dirs = [logs_dir / rel_parent, logs_dir, *search_dirs]

        for d in search_dirs:
            if not d.exists():
                continue
            for name in (f"{stem}.mfile", f"{stem}.mprint.sas", f"{stem}.log"):
                cand = d / name
                if cand.is_file():
                    return cand
        return None

    def expand_estate(
        self,
        *,
        source_dir: Path,
        output_dir: Path,
        logs_dir: Path | None = None,
    ) -> MPrintBatchReport:
        """Scan `source_dir`, de-obfuscate scripts with runtime logs into `output_dir`, and measure gains."""
        src_root = source_dir.resolve()
        out_root = output_dir.resolve()
        out_root.mkdir(parents=True, exist_ok=True)

        sas_files = sorted(
            p for p in src_root.rglob("*.sas") if not p.name.lower().endswith(".mprint.sas")
        )
        results: list[MPrintExpansionResult] = []
        scripts_with_logs = 0
        scripts_expanded = 0
        tier_b_promoted = 0
        total_new_tables = 0

        for sas_path in sas_files:
            rel = str(sas_path.relative_to(src_root)).replace("\\", "/")
            raw_unit = self.plugin.analyze_file(src_root, sas_path)
            log_path = self.find_runtime_log(sas_path, source_root=src_root, logs_dir=logs_dir)

            dest_file = out_root / rel
            dest_file.parent.mkdir(parents=True, exist_ok=True)

            if log_path is None:
                # Copy unmodified raw SAS so output_dir is a complete runnable estate
                dest_file.write_text(sas_path.read_text(encoding="utf-8", errors="replace"), encoding="utf-8")
                continue

            scripts_with_logs += 1
            parsed = parse_sas_runtime_log(log_path)
            anomalies = analyze_sas_log(log_path) if log_path.suffix.lower() == ".log" else []

            has_expansion = bool(
                parsed.mprint_lines or parsed.call_execute_lines or parsed.raw_mfile_text.strip()
            )
            if not has_expansion:
                dest_file.write_text(sas_path.read_text(encoding="utf-8", errors="replace"), encoding="utf-8")
                results.append(
                    MPrintExpansionResult(
                        unit_id=raw_unit.unit_id,
                        source_path=rel,
                        log_path=str(log_path),
                        expanded_path=str(dest_file),
                        raw_disposition=raw_unit.disposition,
                        expanded_disposition=raw_unit.disposition,
                        promoted_tier=False,
                        resolved_symbols=parsed.resolved_symbols,
                        log_anomaly_count=len(anomalies),
                        summary="Log found, but contained no MPRINT/CALL EXECUTE statements; kept raw SAS.",
                    )
                )
                continue

            scripts_expanded += 1
            expanded_code = parsed.render_expanded_sas(source_path=rel, log_path=log_path.name)
            dest_file.write_text(expanded_code, encoding="utf-8")

            expanded_unit = self.plugin.analyze_source_text(
                raw_text=expanded_code,
                rel_path=rel,
                absolute_path=str(dest_file),
                companion_log=None,
            )

            raw_ins = {x.lower() for x in raw_unit.inputs_read}
            raw_outs = {x.lower() for x in raw_unit.outputs_written}
            new_ins = sorted(x for x in expanded_unit.inputs_read if x.lower() not in raw_ins)
            new_outs = sorted(x for x in expanded_unit.outputs_written if x.lower() not in raw_outs)
            total_new_tables += len(new_ins) + len(new_outs)

            promoted = (
                raw_unit.disposition == MigrationDisposition.TIER_B_REENGINEER
                and expanded_unit.disposition == MigrationDisposition.TIER_A_AUTONOMOUS
            )
            if promoted:
                tier_b_promoted += 1

            summary = (
                f"Expanded {len(parsed.mprint_lines)} MPRINT + {len(parsed.call_execute_lines)} "
                f"CALL EXECUTE lines across {len(parsed.macros_expanded)} macro(s); "
                f"discovered +{len(new_ins)} input(s), +{len(new_outs)} output(s)."
                + (" PROMOTED Tier B -> Tier A!" if promoted else "")
            )
            results.append(
                MPrintExpansionResult(
                    unit_id=raw_unit.unit_id,
                    source_path=rel,
                    log_path=str(log_path),
                    expanded_path=str(dest_file),
                    raw_disposition=raw_unit.disposition,
                    expanded_disposition=expanded_unit.disposition,
                    promoted_tier=promoted,
                    mprint_lines_captured=len(parsed.mprint_lines),
                    call_execute_lines_captured=len(parsed.call_execute_lines),
                    macros_expanded=parsed.macros_expanded,
                    resolved_symbols=parsed.resolved_symbols,
                    newly_discovered_inputs=new_ins,
                    newly_discovered_outputs=new_outs,
                    log_anomaly_count=len(anomalies),
                    summary=summary,
                )
            )

        return MPrintBatchReport(
            total_scripts_scanned=len(sas_files),
            scripts_with_logs=scripts_with_logs,
            scripts_expanded=scripts_expanded,
            tier_b_promoted_to_tier_a=tier_b_promoted,
            total_newly_discovered_tables=total_new_tables,
            results=results,
        )
