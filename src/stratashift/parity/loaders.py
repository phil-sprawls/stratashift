"""Dataset loaders supporting CSV, TSV, JSONL, Parquet, and SAS7BDAT files."""

from __future__ import annotations

import csv
import json
import math
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

# SAS numeric special missing tokens: '.', '._', '.A' through '.Z'
_SAS_MISSING_RE = re.compile(r"^\.(?:_|[A-Za-z])?$")
# Leading-zero identifier strings (ZIP codes like "02139", NDCs, padded account IDs)
_LEADING_ZERO_ID_RE = re.compile(r"^[+-]?0\d+$")
# High-precision 16+ digit integer IDs that lose precision in IEEE-754 float64 (> 2^53)
_LONG_INT_ID_RE = re.compile(r"^[+-]?\d{16,}$")


@dataclass(slots=True)
class TabularDataset:
    """In-memory normalized tabular dataset used by the parity proof engine."""

    name: str
    columns: list[str]
    rows: list[dict[str, Any]]


def is_sas_missing(value: Any, *, treat_sas_missing_as_null: bool = True) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    if isinstance(value, str):
        s = value.strip()
        if s == "":
            return True
        if treat_sas_missing_as_null and (
            _SAS_MISSING_RE.match(s) or s.lower() in ("null", "none", "nan")
        ):
            return True
    return False


def normalize_cell(
    value: Any,
    *,
    trim_trailing_whitespace: bool = True,
    treat_sas_missing_as_null: bool = True,
) -> Any:
    if is_sas_missing(value, treat_sas_missing_as_null=treat_sas_missing_as_null):
        return None
    if isinstance(value, str):
        return value.rstrip() if trim_trailing_whitespace else value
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
        df, _meta = pyreadstat.read_sas7bdat(str(resolved))
        return TabularDataset(
            name=ds_name,
            columns=[str(c) for c in df.columns],
            rows=df.to_dict(orient="records"),
        )

    if suffix == ".xpt":
        try:
            import pyreadstat  # type: ignore[import-untyped]

            df, _meta = pyreadstat.read_xport(str(resolved))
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
        )

    raise ValueError(f"Unsupported dataset format '{suffix}' for {resolved}")
