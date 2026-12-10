"""Historical SAS `.log` & `MPRINT` runtime analyzer.

Enterprise SAS scripts frequently rely on silent legacy runtime quirks that
are invisible in static source code alone (implicit char-to-numeric coercions,
silent string truncation, repeat-BY MERGE overwrites, or dynamically generated
macro code via CALL EXECUTE / MPRINT).

This module parses accompanying `.log` files to surface those anomalies and
extract `MPRINT(...)` expanded runtime SAS code.
"""

from __future__ import annotations

import re
from pathlib import Path

from stratashift.models import HazardSeverity, LogAnomaly

_LOG_PATTERNS: list[tuple[str, HazardSeverity, str, str]] = [
    (
        "SAS_LOG_CHAR_TO_NUM",
        HazardSeverity.HIGH,
        r"NOTE:\s+Character values have been converted to numeric values",
        "Legacy SAS silently coerced strings to numbers; cast explicitly with try_cast() and audit malformed strings.",
    ),
    (
        "SAS_LOG_NUM_TO_CHAR",
        HazardSeverity.MEDIUM,
        r"NOTE:\s+Numeric values have been converted to character values",
        "Legacy SAS coerced numbers to right-aligned 12-char strings (BEST12.); format explicitly in Spark.",
    ),
    (
        "SAS_LOG_MERGE_REPEAT_BY",
        HazardSeverity.CRITICAL,
        r"NOTE:\s+MERGE statement has more than one data set with repeats of BY values",
        "Positional many-to-many SAS MERGE detected! SQL/Spark JOIN produces a Cartesian product — requires explicit re-engineering.",
    ),
    (
        "SAS_LOG_LENGTH_TRUNCATION",
        HazardSeverity.HIGH,
        r"WARNING:\s+Multiple lengths were specified for the variable",
        "Legacy SAS silently truncated strings; decide between bug-for-bug truncation vs. fix-forward parity waiver.",
    ),
    (
        "SAS_LOG_INVALID_DATA",
        HazardSeverity.HIGH,
        r"NOTE:\s+Invalid (?:numeric|argument|data)",
        "Malformed source values caused SAS to emit missing `.` — validate Bronze schema handling and quarantine rules.",
    ),
    (
        "SAS_LOG_DIV_BY_ZERO",
        HazardSeverity.MEDIUM,
        r"NOTE:\s+Division by zero detected",
        "SAS converted divide-by-zero to missing `.`; guard with Spark `try_divide()` or `when(denom != 0, ...)`.",
    ),
    (
        "SAS_LOG_UNINITIALIZED_VAR",
        HazardSeverity.MEDIUM,
        r"NOTE:\s+Variable\s+[A-Za-z_][A-Za-z0-9_]*\s+is uninitialized",
        "Legacy script references an uninitialized column (defaults to missing in SAS); confirm if dead code or missing upstream column.",
    ),
    (
        "SAS_LOG_ERROR",
        HazardSeverity.CRITICAL,
        r"^ERROR[:\s]",
        "Historical SAS log recorded an ERROR — verify whether production output was partial or stale before using as parity baseline.",
    ),
]


def analyze_sas_log(log_path: Path) -> list[LogAnomaly]:
    """Scan a historical SAS `.log` file and extract latent semantic anomalies."""
    text = log_path.read_text(encoding="utf-8", errors="replace")
    anomalies: list[LogAnomaly] = []
    seen: set[tuple[str, str]] = set()

    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        for code, severity, pattern, hint in _LOG_PATTERNS:
            if re.search(pattern, line, flags=re.IGNORECASE):
                sig = (code, line[:120])
                if sig not in seen:
                    seen.add(sig)
                    anomalies.append(
                        LogAnomaly(
                            code=code,
                            severity=severity,
                            line_number=line_no,
                            message=line[:220],
                            mitigation_hint=hint,
                        )
                    )
    return anomalies


def extract_mprint_code(log_path: Path) -> str:
    """Extract runtime-expanded SAS statements from `OPTIONS MPRINT;` log lines.

    Turns `MPRINT(MYMACRO):   data out; set in; run;` lines into a clean,
    statically analyzable SAS program reflecting the exact runtime execution.
    """
    text = log_path.read_text(encoding="utf-8", errors="replace")
    extracted: list[str] = []
    for raw_line in text.splitlines():
        m = re.match(r"^\s*MPRINT\([^)]+\):\s*(.*)$", raw_line)
        if m:
            extracted.append(m.group(1))
    return "\n".join(extracted) + ("\n" if extracted else "")
