"""Dataset loaders supporting CSV, TSV, JSONL, Parquet, and SAS7BDAT files."""

from __future__ import annotations

import csv
import json
import math
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

# SAS plain missing '.' vs special missing tokens: '._', '.A' through '.Z'
_SAS_SPECIAL_MISSING_RE = re.compile(r"^\.(?:_|[A-Za-z])$")
_SAS_MISSING_TOKEN_PREFIX = "<SAS_MISSING:"
# Leading-zero identifier strings (ZIP codes like "02139", NDCs, padded account IDs)
_LEADING_ZERO_ID_RE = re.compile(r"^[+-]?0\d+$")
# High-precision 16+ digit integer IDs that lose precision in IEEE-754 float64 (> 2^53)
_LONG_INT_ID_RE = re.compile(r"^[+-]?\d{16,}$")

_SAS_EPOCH_DATE = date(1960, 1, 1)
_SAS_EPOCH_DATETIME = datetime(1960, 1, 1, 0, 0, 0)

_SAS_DATETIME_FMT_RE = re.compile(
    r"^(?:DATETIME|E8601DT|B8601DT|NLDATM|MDYAMPM|IS8601DT)",
    flags=re.IGNORECASE,
)
_SAS_DATE_FMT_RE = re.compile(
    r"^(?:DATE|MMDDYY|DDMMYY|YYMMDD|MONYY|YYMM|WEEKDAT|WORDDAT|JULIAN|NLDATE|E8601DA|B8601DA|YYQ|DATEAMPM|DTDATE)",
    flags=re.IGNORECASE,
)
_SAS_DATE9_RE = re.compile(r"^(\d{1,2})([A-Za-z]{3})(\d{4})$")
_MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}


def is_sas_datetime_format(fmt: str | None) -> bool:
    if not fmt:
        return False
    return bool(_SAS_DATETIME_FMT_RE.match(fmt.strip()))


def is_sas_date_format(fmt: str | None) -> bool:
    if not fmt:
        return False
    cleaned = fmt.strip()
    if is_sas_datetime_format(cleaned):
        return False
    return bool(_SAS_DATE_FMT_RE.match(cleaned))


def normalize_sas_date_to_days(value: Any) -> int | None:
    """Convert a Python date/datetime, ISO/SAS date string, or SAS day number to integer days since 1960-01-01."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        return (value.date() - _SAS_EPOCH_DATE).days
    if isinstance(value, date):
        return (value - _SAS_EPOCH_DATE).days
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        return int(round(float(value)))
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        # Already a numeric SAS day number
        num = try_parse_float(s)
        if num is not None:
            return int(round(num))
        # ISO date / timestamp: YYYY-MM-DD[...]
        iso_part = s[:10]
        if len(iso_part) == 10 and iso_part[4] == "-" and iso_part[7] == "-":
            try:
                return (date.fromisoformat(iso_part) - _SAS_EPOCH_DATE).days
            except ValueError:
                pass
        # SAS DATE9. e.g. 15JAN2025
        m9 = _SAS_DATE9_RE.match(s)
        if m9:
            mon = _MONTH_MAP.get(m9.group(2).upper())
            if mon is not None:
                try:
                    return (date(int(m9.group(3)), mon, int(m9.group(1))) - _SAS_EPOCH_DATE).days
                except ValueError:
                    pass
        # Common slash format MM/DD/YYYY
        for fmt in ("%m/%d/%Y", "%Y/%m/%d"):
            try:
                return (datetime.strptime(s[:10], fmt).date() - _SAS_EPOCH_DATE).days
            except ValueError:
                continue
    return None


def normalize_sas_datetime_to_seconds(value: Any) -> float | None:
    """Convert a datetime/ISO timestamp or SAS datetime number to seconds since 1960-01-01T00:00:00."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        naive = value.replace(tzinfo=None)
        return (naive - _SAS_EPOCH_DATETIME).total_seconds()
    if isinstance(value, date):
        return (datetime(value.year, value.month, value.day) - _SAS_EPOCH_DATETIME).total_seconds()
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        return float(value)
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        num = try_parse_float(s)
        if num is not None:
            return num
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=None)
            return (dt - _SAS_EPOCH_DATETIME).total_seconds()
        except ValueError:
            pass
    return None


@dataclass(slots=True)
class TabularDataset:
    """In-memory normalized tabular dataset used by the parity proof engine."""

    name: str
    columns: list[str]
    rows: list[dict[str, Any]]
    column_formats: dict[str, str] = field(default_factory=dict)


def is_sas_special_missing_token(value: Any) -> bool:
    """Return True if `value` is a canonicalized distinct SAS special missing token (`<SAS_MISSING:.A>`)."""
    return isinstance(value, str) and value.startswith(_SAS_MISSING_TOKEN_PREFIX) and value.endswith(">")


def is_sas_missing(
    value: Any,
    *,
    treat_sas_missing_as_null: bool = True,
    preserve_special_missings: bool = True,
) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    if isinstance(value, str):
        # Trim trailing (right-side) whitespace ONLY — never strip leading spaces from non-empty strings
        r = value.rstrip()
        if r == "":
            return True
        if treat_sas_missing_as_null:
            if r == ".":
                return True
            if not preserve_special_missings and _SAS_SPECIAL_MISSING_RE.match(r):
                return True
    return False


def normalize_cell(
    value: Any,
    *,
    trim_trailing_whitespace: bool = True,
    treat_sas_missing_as_null: bool = True,
    preserve_special_missings: bool = True,
) -> Any:
    if is_sas_missing(
        value,
        treat_sas_missing_as_null=treat_sas_missing_as_null,
        preserve_special_missings=preserve_special_missings,
    ):
        return None
    if isinstance(value, str):
        r = value.rstrip() if trim_trailing_whitespace else value
        if treat_sas_missing_as_null and preserve_special_missings and _SAS_SPECIAL_MISSING_RE.match(r):
            return f"{_SAS_MISSING_TOKEN_PREFIX}{r.upper()}>"
        return r
    return value


def try_parse_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        # Preserve exact equality for integers exceeding IEEE-754 float64 safe integer range (2^53)
        if abs(value) >= 9_007_199_254_740_992:
            return None
        return float(value)
    if isinstance(value, float):
        return None if not math.isfinite(value) else (0.0 if value == 0.0 else value)
    if isinstance(value, str):
        s = value.strip()
        if not s or _LEADING_ZERO_ID_RE.match(s) or _LONG_INT_ID_RE.match(s):
            return None
        try:
            f = float(s)
            if not math.isfinite(f):
                return None
            return 0.0 if f == 0.0 else f
        except ValueError:
            return None
    return None


def load_dataset(path: Path, *, name: str | None = None) -> TabularDataset:
    """Load a dataset from CSV, TSV, JSONL, Parquet, or SAS7BDAT."""
    resolved = Path(path).resolve()
    if not resolved.exists():
        raise FileNotFoundError(f"Dataset file not found: {resolved}")

    ds_name = name or resolved.stem
    suffix = resolved.suffix.lower()

    if suffix in (".csv", ".tsv"):
        delimiter = "\t" if suffix == ".tsv" else ","
        with resolved.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f, delimiter=delimiter)
            columns = list(reader.fieldnames or [])
            rows = [dict(r) for r in reader]
        return TabularDataset(name=ds_name, columns=columns, rows=rows)

    if suffix in (".jsonl", ".ndjson"):
        rows = []
        columns = []
        seen: set[str] = set()
        with resolved.open("r", encoding="utf-8") as f:
            for line in f:
                stripped = line.strip()
                if not stripped:
                    continue
                obj = json.loads(stripped)
                for k in obj:
                    if k not in seen:
                        seen.add(k)
                        columns.append(k)
                rows.append(obj)
        return TabularDataset(name=ds_name, columns=columns, rows=rows)

    if suffix == ".parquet":
        try:
            import pandas as pd  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ImportError(
                "Reading .parquet files requires optional extras: pip install 'stratashift[parity]'"
            ) from exc
        df = pd.read_parquet(resolved)
        return TabularDataset(
            name=ds_name,
            columns=[str(c) for c in df.columns],
            rows=df.to_dict(orient="records"),
        )

    if suffix == ".sas7bdat":
        try:
            import pyreadstat  # type: ignore[import-untyped]
        except ImportError as exc:
            raise ImportError(
                "Reading .sas7bdat files requires optional extras: pip install 'stratashift[sas]'"
            ) from exc
        df, meta = pyreadstat.read_sas7bdat(str(resolved))
        raw_fmts = getattr(meta, "original_variable_types", None) or {}
        col_formats = {str(k): str(v) for k, v in raw_fmts.items() if v}
        return TabularDataset(
            name=ds_name,
            columns=[str(c) for c in df.columns],
            rows=df.to_dict(orient="records"),
            column_formats=col_formats,
        )

    if suffix == ".xpt":
        col_formats_xpt: dict[str, str] = {}
        try:
            import pyreadstat  # type: ignore[import-untyped]

            df, meta = pyreadstat.read_xport(str(resolved))
            raw_fmts = getattr(meta, "original_variable_types", None) or {}
            col_formats_xpt = {str(k): str(v) for k, v in raw_fmts.items() if v}
        except ImportError:
            try:
                import pandas as pd  # type: ignore[import-untyped]

                df = pd.read_sas(resolved, format="xport")
            except ImportError as exc:
                raise ImportError(
                    "Reading .xpt files requires optional extras: pip install 'stratashift[sas]' or 'stratashift[parity]'"
                ) from exc
        return TabularDataset(
            name=ds_name,
            columns=[str(c) for c in df.columns],
            rows=df.to_dict(orient="records"),
            column_formats=col_formats_xpt,
        )

    raise ValueError(f"Unsupported dataset format '{suffix}' for {resolved}")
