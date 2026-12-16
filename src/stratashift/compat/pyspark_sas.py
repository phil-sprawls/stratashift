"""Verified deterministic SAS -> PySpark compatibility primitives.

Provides unit-tested, reusable building blocks for the highest-risk SAS semantic
differences so migrated PySpark pipelines call deterministic helpers rather than
re-implementing subtle SAS behaviors ad hoc:

1. SAS Date Epoch (`1960-01-01`), `INTCK`, and `INTNX` (calendar boundary arithmetic)
2. SAS Missing Values (`.`, `._`, `.A`-`.Z` sorting `< -inf` and ignored by `SUM()`)
3. `PROC SORT NODUPKEY` deterministic first-row deduplication (Spark Window `row_number == 1`)
4. `DATA` step `MERGE` right-hand column overwrite semantics
5. `PROC FORMAT` Catalyst-native lookup expressions (zero Python UDF overhead)
6. SAS `COMPRESS` character/modifier filtering
"""

from __future__ import annotations

import calendar
import math
import re
from datetime import date, datetime, timedelta
from typing import Any

SAS_EPOCH = date(1960, 1, 1)
_SAS_MISSING_RE = re.compile(r"^\.(?:_|[A-Za-z])?$")


# ---------------------------------------------------------------------------
# Pure-Python deterministic reference primitives (zero Spark dependency)
# ---------------------------------------------------------------------------


def sas_is_missing(value: Any) -> bool:
    """Return True if value represents a SAS numeric or character missing value."""
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    if isinstance(value, str):
        stripped = value.strip()
        return stripped == "" or bool(_SAS_MISSING_RE.match(stripped))
    return False


def sas_numeric_sort_key(value: Any) -> tuple[int, float]:
    """Sort key preserving SAS numeric missing-value order (missing < -inf)."""
    if sas_is_missing(value):
        return (0, float("-inf"))
    return (1, float(value))


def sas_sum(*values: Any) -> float | None:
    """Equivalent to SAS `SUM(x1, x2, ...)`: ignores missing values; returns None if all missing."""
    nums = [float(v) for v in values if not sas_is_missing(v)]
    if not nums:
        return None
    return sum(nums)


def _coerce_date(value: str | date | datetime | int | float) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, (int, float)):
        return SAS_EPOCH + timedelta(days=int(value))
    return date.fromisoformat(str(value).strip()[:10])


def sas_date_to_python(sas_days: int | float | None) -> date | None:
    """Convert numeric SAS date (days since 1960-01-01) to Python `date`."""
    if sas_days is None or sas_is_missing(sas_days):
        return None
    return SAS_EPOCH + timedelta(days=int(float(sas_days)))


def python_to_sas_date(value: str | date | datetime | None) -> int | None:
    """Convert Python `date` or ISO date string to numeric SAS days since 1960-01-01."""
    if value is None or (isinstance(value, str) and sas_is_missing(value)):
        return None
    return (_coerce_date(value) - SAS_EPOCH).days


def sas_intck(
    interval: str,
    start_date: str | date | datetime | int | float | None,
    end_date: str | date | datetime | int | float | None,
) -> int | None:
    """Equivalent to SAS `INTCK(interval, start, end)` (calendar boundary crossings)."""
    if start_date is None or end_date is None:
        return None
    if (isinstance(start_date, str) and sas_is_missing(start_date)) or (
        isinstance(end_date, str) and sas_is_missing(end_date)
    ):
        return None

    s = _coerce_date(start_date)
    e = _coerce_date(end_date)
    iv = interval.strip().upper()

    if iv == "DAY":
        return (e - s).days
    if iv == "WEEK":
        # SAS default WEEK starts on Sunday (Python weekday: Mon=0..Sun=6 -> Sun-offset = (wd+1)%7)
        s_sun = s - timedelta(days=(s.weekday() + 1) % 7)
        e_sun = e - timedelta(days=(e.weekday() + 1) % 7)
        return (e_sun - s_sun).days // 7
    if iv == "MONTH":
        return (e.year - s.year) * 12 + (e.month - s.month)
    if iv in ("QTR", "QUARTER"):
        s_q = (s.month - 1) // 3
        e_q = (e.month - 1) // 3
        return (e.year - s.year) * 4 + (e_q - s_q)
    if iv == "YEAR":
        return e.year - s.year
    raise ValueError(f"Unsupported SAS INTCK interval: {interval!r}")


def sas_intnx(
    interval: str,
    start_date: str | date | datetime | int | float | None,
    increment: int,
    alignment: str = "B",
) -> date | None:
    """Equivalent to SAS `INTNX(interval, start, increment, alignment)`."""
    if start_date is None or (isinstance(start_date, str) and sas_is_missing(start_date)):
        return None

    s = _coerce_date(start_date)
    iv = interval.strip().upper()
    align = alignment.strip().upper()[:1] or "B"

    if iv == "DAY":
        return s + timedelta(days=increment)

    if iv == "MONTH":
        total_months = (s.year * 12 + (s.month - 1)) + increment
        year, month0 = divmod(total_months, 12)
        month = month0 + 1
        last_day = calendar.monthrange(year, month)[1]
        if align == "B":
            return date(year, month, 1)
        if align == "E":
            return date(year, month, last_day)
        if align == "M":
            return date(year, month, (1 + last_day) // 2)
        if align == "S":
            return date(year, month, min(s.day, last_day))
        raise ValueError(f"Unsupported SAS INTNX alignment: {alignment!r}")

    if iv == "YEAR":
        year = s.year + increment
        if align == "B":
            return date(year, 1, 1)
        if align == "E":
            return date(year, 12, 31)
        if align == "M":
            return date(year, 7, 2)
        if align == "S":
            last_day = calendar.monthrange(year, s.month)[1]
            return date(year, s.month, min(s.day, last_day))
        raise ValueError(f"Unsupported SAS INTNX alignment: {alignment!r}")

    if iv in ("QTR", "QUARTER"):
        q_index = s.year * 4 + ((s.month - 1) // 3) + increment
        year, q0 = divmod(q_index, 4)
        start_month = q0 * 3 + 1
        end_month = start_month + 2
        end_last_day = calendar.monthrange(year, end_month)[1]
        q_start = date(year, start_month, 1)
        q_end = date(year, end_month, end_last_day)
        if align == "B":
            return q_start
        if align == "E":
            return q_end
        if align == "M":
            return q_start + timedelta(days=(q_end - q_start).days // 2)
        if align == "S":
            offset_month = (s.month - 1) % 3
            target_month = start_month + offset_month
            last_day = calendar.monthrange(year, target_month)[1]
            return date(year, target_month, min(s.day, last_day))
        raise ValueError(f"Unsupported SAS INTNX alignment: {alignment!r}")

    raise ValueError(f"Unsupported SAS INTNX interval: {interval!r}")


def sas_compress(
    value: Any,
    chars: str = "",
    modifiers: str = "",
) -> str:
    """Equivalent to SAS `COMPRESS(source, chars, modifiers)`."""
    if value is None:
        return ""
    text = str(value)
    mods = modifiers.lower()

    target_set: set[str] = set(chars)
    if not chars and not mods:
        target_set.add(" ")
    if "a" in mods:
        target_set.update("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")
    if "d" in mods:
        target_set.update("0123456789")
    if "s" in mods:
        target_set.update(" \t\n\r\f\v")
    if "p" in mods:
        target_set.update("!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~")

    ignore_case = "i" in mods
    keep_mode = "k" in mods
    if ignore_case:
        target_set = {c.lower() for c in target_set}

    def _matches(ch: str) -> bool:
        return (ch.lower() in target_set) if ignore_case else (ch in target_set)

    if keep_mode:
        return "".join(ch for ch in text if _matches(ch))
    return "".join(ch for ch in text if not _matches(ch))


def sas_apply_format(
    value: Any,
    mapping: dict[str, str],
    *,
    default: str = "Unknown",
    case_insensitive: bool = True,
) -> str:
    """Deterministic `PROC FORMAT` character lookup helper."""
    if sas_is_missing(value):
        return default
    cleaned = str(value).strip()
    if case_insensitive:
        norm_map = {str(k).strip().upper(): v for k, v in mapping.items()}
        return norm_map.get(cleaned.upper(), default)
    return mapping.get(cleaned, default)


# ---------------------------------------------------------------------------
# Native PySpark Catalyst primitives (deferred pyspark import)
# ---------------------------------------------------------------------------


def _spark_functions() -> Any:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    return F


def _as_col(expr: Any) -> Any:
    F = _spark_functions()
    return F.col(expr) if isinstance(expr, str) else expr


def spark_sas_date_from_days(col_expr: Any) -> Any:
    """Convert SAS numeric date column (days since 1960-01-01) to Spark DateType."""
    F = _spark_functions()
    return F.date_add(F.lit("1960-01-01"), _as_col(col_expr).cast("int"))


def spark_intck_days(start_col: Any, end_col: Any) -> Any:
    """Catalyst-native equivalent of SAS `INTCK('DAY', start, end)`."""
    F = _spark_functions()
    return F.datediff(F.to_date(_as_col(end_col)), F.to_date(_as_col(start_col)))


def spark_intck_months(start_col: Any, end_col: Any) -> Any:
    """Catalyst-native equivalent of SAS `INTCK('MONTH', start, end)`."""
    F = _spark_functions()
    s = F.to_date(_as_col(start_col))
    e = F.to_date(_as_col(end_col))
    return (F.year(e) - F.year(s)) * F.lit(12) + (F.month(e) - F.month(s))


def spark_intck_years(start_col: Any, end_col: Any) -> Any:
    """Catalyst-native equivalent of SAS `INTCK('YEAR', start, end)`."""
    F = _spark_functions()
    return F.year(F.to_date(_as_col(end_col))) - F.year(F.to_date(_as_col(start_col)))


def spark_sas_missing_to_null(col_expr: Any) -> Any:
    """Normalize SAS missing string tokens ('', '.', '._', '.A'-'.Z') to SQL NULL."""
    F = _spark_functions()
    c = F.trim(_as_col(col_expr).cast("string"))
    return F.when(c.isNull() | (c == "") | c.rlike(r"^\.(?:_|[A-Za-z])?$"), F.lit(None)).otherwise(
        _as_col(col_expr)
    )


def spark_sas_lt(col_expr: Any, threshold: float | int) -> Any:
    """SAS-exact `<` comparison where NULL/missing evaluates True (SAS `.` < -inf)."""
    F = _spark_functions()
    c = _as_col(col_expr)
    return c.isNull() | (c < F.lit(threshold))


def spark_sas_sum(*cols: Any) -> Any:
    """Catalyst-native SAS `SUM(c1, c2, ...)`: ignores NULLs; NULL only if all args NULL."""
    F = _spark_functions()
    if not cols:
        raise ValueError("spark_sas_sum requires at least one column.")
    col_objs = [_as_col(c).cast("double") for c in cols]
    all_null = col_objs[0].isNull()
    running = F.coalesce(col_objs[0], F.lit(0.0))
    for c in col_objs[1:]:
        all_null = all_null & c.isNull()
        running = running + F.coalesce(c, F.lit(0.0))
    return F.when(all_null, F.lit(None).cast("double")).otherwise(running)


def spark_nodupkey(
    df: Any,
    by_cols: list[str],
    order_cols: list[Any] | None = None,
) -> Any:
    """Deterministic equivalent of SAS `PROC SORT NODUPKEY` (keeps FIRST row per BY-key).

    Never use Spark's nondeterministic `.dropDuplicates(by_cols)` when tie-breaking matters.
    """
    from pyspark.sql import Window  # type: ignore[import-not-found]

    F = _spark_functions()
    ordering = (
        [_as_col(c) for c in order_cols]
        if order_cols
        else [F.monotonically_increasing_id()]
    )
    window_spec = Window.partitionBy(*by_cols).orderBy(*ordering)
    return df.withColumn("__stratashift_rn", F.row_number().over(window_spec)).filter(
        F.col("__stratashift_rn") == 1
    ).drop("__stratashift_rn")


def spark_apply_format(
    col_expr: Any,
    mapping: dict[str, str],
    *,
    default: str = "Unknown",
    case_insensitive: bool = True,
) -> Any:
    """Catalyst-native `PROC FORMAT` value lookup (no Python UDF overhead)."""
    F = _spark_functions()
    c = F.trim(_as_col(col_expr).cast("string"))
    if case_insensitive:
        c = F.upper(c)
        items = [(str(k).strip().upper(), str(v)) for k, v in mapping.items()]
    else:
        items = [(str(k).strip(), str(v)) for k, v in mapping.items()]

    if not items:
        return F.lit(default)

    expr = F.when(c == F.lit(items[0][0]), F.lit(items[0][1]))
    for k, v in items[1:]:
        expr = expr.when(c == F.lit(k), F.lit(v))
    return expr.otherwise(F.lit(default))


def spark_sas_merge(
    left_df: Any,
    right_df: Any,
    *,
    by_cols: list[str],
    how: str = "full",
    overwrite_shared: bool = True,
) -> Any:
    """Emulate SAS `DATA` step `MERGE left right; BY ...;` semantics.

    When `overwrite_shared=True` (SAS default), non-BY columns present in both datasets
    take the right-hand dataset's value whenever a right-hand match exists.
    """
    F = _spark_functions()
    by_set = {c.lower() for c in by_cols}
    left_cols = list(left_df.columns)
    right_cols = list(right_df.columns)
    left_lower = {c.lower(): c for c in left_cols}

    shared_non_by = [c for c in right_cols if c.lower() in left_lower and c.lower() not in by_set]
    right_only = [c for c in right_cols if c.lower() not in left_lower]

    l_alias = left_df.alias("__l")
    r_alias = right_df.alias("__r")
    join_cond = [F.col(f"__l.`{k}`") == F.col(f"__r.`{k}`") for k in by_cols]
    joined = l_alias.join(r_alias, on=join_cond, how=how)

    select_exprs: list[Any] = []
    for col in left_cols:
        col_low = col.lower()
        if col_low in by_set:
            select_exprs.append(F.coalesce(F.col(f"__l.`{col}`"), F.col(f"__r.`{col}`")).alias(col))
        elif overwrite_shared and any(rc.lower() == col_low for rc in shared_non_by):
            r_col = next(rc for rc in shared_non_by if rc.lower() == col_low)
            select_exprs.append(F.coalesce(F.col(f"__r.`{r_col}`"), F.col(f"__l.`{col}`")).alias(col))
        else:
            select_exprs.append(F.col(f"__l.`{col}`").alias(col))

    for r_col in right_only:
        select_exprs.append(F.col(f"__r.`{r_col}`").alias(r_col))

    return joined.select(*select_exprs)
