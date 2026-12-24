"""Deterministic $0-Token SAS Pre-Compiler (AST/Pattern Compiler Layer).

Compiles mechanical, non-stateful SAS scripts directly into runnable Databricks
PySpark (`run_databricks`) + local DuckDB/Python (`run_local`) modules without
spending a single LLM token:

1. `PROC FORMAT` value lookup libraries -> Python dicts + `sas_apply_format` helpers
2. Pure `PROC SORT [NODUPKEY]` pipelines -> `spark_nodupkey` / deterministic `orderBy`
3. Pure `PROC SQL; CREATE TABLE out AS SELECT ...; QUIT;` -> Spark SQL + DuckDB SQL
4. Simple subset/filter `DATA out; SET in; [WHERE ...;] [KEEP/DROP ...;] RUN;`

Any script containing complex stateful constructs (`RETAIN`, `MERGE`, `FIRST.`/`LAST.`,
`ARRAY`, `CALL EXECUTE`, `%MACRO`, `DO` loops, statistical PROCs) is cleanly handed
off to the Hydrogen/Neon self-healing LLM swarm along with any extracted `PROC FORMAT`
lookup tables as deterministic context.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

from stratashift.encoding import read_legacy_text
from stratashift.models import MigrationUnit, PrecompileResult

_UNSUPPORTED_TOKENS: tuple[tuple[str, str], ...] = (
    ("SAS_RETAIN_OR_BY_FLAG", r"\b(?:RETAIN|FIRST\.[A-Za-z_]+|LAST\.[A-Za-z_]+)\b"),
    ("SAS_MERGE_OR_UPDATE", r"(?:^|;)\s*(?:MERGE|UPDATE)\s+"),
    ("SAS_MACRO_OR_CALL_EXEC", r"%MACRO\b|\bCALL\s+EXECUTE\b|\bCALL\s+SYMPUTX?\b"),
    ("SAS_LOOP_OR_ARRAY", r"\b(?:ARRAY|DO\s+WHILE|DO\s+UNTIL|DO\s+[A-Za-z_]+\s*=)\b"),
    ("SAS_PROC_COMPLEX", r"\bPROC\s+(?:TRANSPOSE|LOGISTIC|MIXED|GLM|GENMOD|LIFETEST|PHREG|REPORT|TABULATE|FREQ|MEANS|SUMMARY|IML|OPTMODEL)\b"),
    ("SAS_HASH_OBJECT", r"\bDECLARE\s+HASH\b"),
    ("SAS_PROC_IMPORT", r"\bPROC\s+IMPORT\b|\bINFILE\b"),
)


def _strip_comments(text: str) -> str:
    no_block = re.sub(r"/\*.*?\*/", " ", text, flags=re.DOTALL)
    return re.sub(r"(?m)^\s*\*[^;]*;", " ", no_block)


def extract_proc_format_maps(raw_text: str) -> dict[str, dict[str, str]]:
    """Deterministically parse `PROC FORMAT; VALUE [$]name 'k'='v' ...; RUN;` blocks."""
    clean = _strip_comments(raw_text)
    maps: dict[str, dict[str, str]] = {}
    for block in re.finditer(r"\bPROC\s+FORMAT\b(.*?)\bRUN\s*;", clean, flags=re.IGNORECASE | re.DOTALL):
        body = block.group(1)
        for vm in re.finditer(
            r"\bVALUE\s+(\$?[A-Za-z_][A-Za-z0-9_]*)\s+(.*?);",
            body,
            flags=re.IGNORECASE | re.DOTALL,
        ):
            fmt_name = vm.group(1).strip().lower()
            entries_str = vm.group(2)
            mapping: dict[str, str] = {}
            for pair in re.finditer(
                r"(?:['\"]([^'\"]+)['\"]|([A-Za-z0-9_.-]+))\s*=\s*['\"]([^'\"]*)['\"]",
                entries_str,
            ):
                key = pair.group(1) if pair.group(1) is not None else (pair.group(2) or "")
                val = pair.group(3)
                if key.lower() != "other":
                    mapping[key] = val
            if mapping:
                maps[fmt_name] = mapping
    return maps


def _short_name(ds: str) -> str:
    return ds.strip().strip("`").split(".")[-1].lower()


def _safe_doc_label(text: str) -> str:
    """Sanitize any file path/label before embedding into a generated Python docstring."""
    cleaned = text.replace("\\", "/").replace("\r", " ").replace("\n", " ")
    return cleaned.replace('"""', "").replace("'''", "").replace("`", "'").strip()


_SAS_DIALECT_SQL_RE = re.compile(
    r"\b(?:CALCULATED|MONOTONIC|PUT|INPUT|INTCK|INTNX|COMPRESS|SCAN|SUBSTR|CATX|CATS|CATQ|TODAY|DATEPART|MDY|OUTER\s+UNION|CORR|EQ|NE|GT|LT|GE|LE)\b|&[A-Za-z_]",
    flags=re.IGNORECASE,
)

# In SAS, missing `.` sorts below -infinity, so `<`, `<=`, `!=`, `^=`, `<>`, `NE`, `LT`, `LE`, `NOT`
# INCLUDE missing rows in SAS whereas SQL silently drops NULLs! Hand off to LLM for explicit NULL guards.
_SAS_MISSING_SENSITIVE_WHERE_RE = re.compile(
    r"<=|<>|!=|\^=|(?<!-)<|\b(?:NE|LT|LE|EQ|GT|GE|NOT|BETWEEN|CONTAINS|MISSING)\b|&[A-Za-z_]",
    flags=re.IGNORECASE,
)

_SAFE_COL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _render_format_library(unit: MigrationUnit, fmt_maps: dict[str, dict[str, str]]) -> str:
    safe_src = _safe_doc_label(unit.source_path)
    lines = [
        f'"""Deterministically pre-compiled SAS PROC FORMAT library from `{safe_src}`."""',
        "",
        "from __future__ import annotations",
        "",
        "from pathlib import Path",
        "from typing import Any",
        "",
        "from stratashift.compat.pyspark_sas import sas_apply_format",
        "",
    ]
    for fmt_name, mapping in sorted(fmt_maps.items()):
        const = re.sub(r"[^A-Za-z0-9_]", "_", fmt_name.lstrip("$")).upper() + "_FORMAT_MAP"
        lines.append(f"{const}: dict[str, str] = {mapping!r}")
        fn_name = "apply_" + re.sub(r"[^a-z0-9_]", "_", fmt_name.lstrip("$").lower())
        lines.extend(
            [
                "",
                f"def {fn_name}(value: Any, default: str = 'Unknown') -> str:",
                f"    return sas_apply_format(value, {const}, default=default)",
                "",
            ]
        )
    lines.extend(
        [
            "def run_databricks(spark: Any, catalog: str = 'enterprise_migration') -> None:",
            "    del spark, catalog",
            "    return None",
            "",
            "def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:",
            "    del inputs_dir, outputs_dir",
            "    return {}",
            "",
        ]
    )
    return "\n".join(lines)


def _render_proc_sort(
    unit: MigrationUnit,
    *,
    in_ds: str,
    out_ds: str,
    by_specs: list[tuple[str, bool]],
    nodupkey: bool,
    catalog_default: str,
    schema_default: str,
    scratch_schema: str | None = None,
    output_prefix: str = "",
    module_contract: str = "dual_mode",
) -> str:
    in_short = _short_name(in_ds)
    out_short = _short_name(out_ds)
    out_schema = scratch_schema or schema_default
    is_work_out = "." not in out_ds or out_ds.lower().startswith("work.")
    target_table_name = f"{output_prefix}{out_short}"
    work_key = f"WORK.{out_short.upper()}"
    order_cols_repr = [(col, desc) for col, desc in by_specs]
    by_names = [col for col, _ in by_specs]
    safe_src = _safe_doc_label(unit.source_path)

    if module_contract == "spark_only":
        tables_dict = {in_ds: f"{catalog_default}.{schema_default}.{in_short}"}
        outputs_list = [work_key] if is_work_out else [target_table_name]
        return f'''"""Deterministically pre-compiled Spark-only SAS PROC SORT from `{safe_src}` ($0 LLM tokens)."""

from __future__ import annotations

from typing import Any

from stratashift.compat.pyspark_sas import spark_nodupkey

TABLES: dict[str, str] = {tables_dict!r}
OUTPUTS: list[str] = {outputs_list!r}
PARAMS: dict[str, Any] = {{"output_prefix": {output_prefix!r}}}
UNSUPPORTED: list[str] = []

ORDER_SPECS: list[tuple[str, bool]] = {order_cols_repr!r}
BY_COLUMNS: list[str] = {by_names!r}
NODUPKEY: bool = {nodupkey!r}


def run_databricks(
    spark: Any,
    catalog: str = {catalog_default!r},
    schema: str = {out_schema!r},
    tables: dict[str, str] | None = None,
    outputs: list[str] | None = None,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    del outputs
    resolved_tables = {{**TABLES, **(tables or {{}})}}
    eff_params = {{**PARAMS, **(params or {{}})}}
    prefix = str(eff_params.get("output_prefix", {output_prefix!r}))
    src_fqn = resolved_tables.get({in_ds!r}, f"{{catalog}}.{schema_default}.{in_short}")
    df = spark.table(src_fqn)
    order_exprs = [
        F.col(col).desc_nulls_last() if desc else F.col(col).asc_nulls_first()
        for col, desc in ORDER_SPECS
    ]
    out_df = spark_nodupkey(df, by_cols=BY_COLUMNS, order_cols=order_exprs) if NODUPKEY else df.orderBy(*order_exprs)
    work_outputs: dict[str, Any] = {{}}
    if {is_work_out!r}:
        out_df.createOrReplaceTempView({out_short!r})
        work_outputs[{work_key!r}] = out_df
    else:
        out_df.write.mode("overwrite").format("delta").saveAsTable(
            f"{{catalog}}.{{schema}}.{{prefix}}{out_short}"
        )
    return work_outputs
'''

    return f'''"""Deterministically pre-compiled SAS PROC SORT from `{safe_src}` ($0 LLM tokens)."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from stratashift.compat.pyspark_sas import sas_is_missing, sas_numeric_sort_key, spark_nodupkey

ORDER_SPECS: list[tuple[str, bool]] = {order_cols_repr!r}
BY_COLUMNS: list[str] = {by_names!r}
NODUPKEY: bool = {nodupkey!r}
OUTPUT_PREFIX: str = {output_prefix!r}
TARGET_SCHEMA: str = {out_schema!r}


def _resolve_input_csv(inputs_dir: Path, outputs_dir: Path, short_name: str) -> Path:
    for base in (outputs_dir, inputs_dir):
        for cand in (f"{{short_name}}.csv", f"{{short_name.lower()}}.csv"):
            p = base / cand
            if p.exists():
                return p
    raise FileNotFoundError(f"Could not find {{short_name}}.csv in {{outputs_dir}} or {{inputs_dir}}")


def _sort_key_for_row(row: dict[str, str], col: str, descending: bool) -> tuple[int, Any]:
    val = row.get(col)
    if sas_is_missing(val):
        return (1, "") if descending else (0, float("-inf"))
    try:
        num = float(str(val).strip())
        return (0, -num) if descending else sas_numeric_sort_key(num)
    except ValueError:
        s = str(val).strip()
        if descending:
            return (0, tuple(-ord(ch) for ch in s))
        return (1, s)


def run_databricks(spark: Any, catalog: str = {catalog_default!r}, schema: str = {out_schema!r}) -> Any:
    from pyspark.sql import functions as F  # type: ignore[import-not-found]

    df = spark.table(f"{{catalog}}.{schema_default}.{in_short}")
    order_exprs = [
        F.col(col).desc_nulls_last() if desc else F.col(col).asc_nulls_first()
        for col, desc in ORDER_SPECS
    ]
    if NODUPKEY:
        out_df = spark_nodupkey(df, by_cols=BY_COLUMNS, order_cols=order_exprs)
    else:
        out_df = df.orderBy(*order_exprs)
    out_df.write.mode("overwrite").format("delta").saveAsTable(
        f"{{catalog}}.{{schema}}.{{OUTPUT_PREFIX}}{out_short}"
    )
    return out_df


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    outputs_dir.mkdir(parents=True, exist_ok=True)
    src = _resolve_input_csv(inputs_dir, outputs_dir, {in_short!r})
    with src.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        fieldnames = list(reader.fieldnames or [])
        rows = [dict(r) for r in reader]

    # Map case-insensitive SAS BY column names to actual CSV header names
    col_lookup = {{c.lower(): c for c in fieldnames}}
    resolved_specs = [(col_lookup.get(c.lower(), c), desc) for c, desc in ORDER_SPECS]

    # Stable multi-pass sort (from least significant key to most significant) preserving SAS order
    for col, desc in reversed(resolved_specs):
        rows.sort(key=lambda r, _c=col, _d=desc: _sort_key_for_row(r, _c, _d))

    if NODUPKEY:
        deduped: list[dict[str, str]] = []
        seen: set[tuple[str, ...]] = set()
        by_resolved = [col for col, _ in resolved_specs]
        for r in rows:
            k = tuple((r.get(c) or "").strip() for c in by_resolved)
            if k not in seen:
                seen.add(k)
                deduped.append(r)
        rows = deduped

    dest = outputs_dir / {f"{out_short}.csv"!r}
    with dest.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return {{{out_ds!r}: dest}}
'''


def _render_proc_sql(
    unit: MigrationUnit,
    *,
    queries: list[tuple[str, str, list[str]]],
    catalog_default: str,
    schema_default: str,
    scratch_schema: str | None = None,
    output_prefix: str = "",
    module_contract: str = "dual_mode",
) -> str:
    """Compile pure `PROC SQL; CREATE TABLE out AS SELECT ...; QUIT;` to Spark SQL (+ optional DuckDB)."""
    serialized = [(out_ds, _short_name(out_ds), sql_select, refs) for out_ds, sql_select, refs in queries]
    out_schema = scratch_schema or schema_default
    safe_src = _safe_doc_label(unit.source_path)

    if module_contract == "spark_only":
        tables_dict: dict[str, str] = {}
        outputs_list: list[str] = []
        for out_ds, out_short, _sel, refs in serialized:
            for ref in refs:
                tables_dict[ref] = f"{catalog_default}.{schema_default}.{_short_name(ref)}"
            if "." not in out_ds or out_ds.lower().startswith("work."):
                outputs_list.append(f"WORK.{out_short.upper()}")
            else:
                outputs_list.append(f"{output_prefix}{out_short}")
        return f'''"""Deterministically pre-compiled Spark-only SAS PROC SQL from `{safe_src}` ($0 LLM tokens)."""

from __future__ import annotations

import re
from typing import Any

TABLES: dict[str, str] = {tables_dict!r}
OUTPUTS: list[str] = {outputs_list!r}
PARAMS: dict[str, Any] = {{"output_prefix": {output_prefix!r}}}
UNSUPPORTED: list[str] = []

QUERIES: list[tuple[str, str, str, list[str]]] = {serialized!r}


def run_databricks(
    spark: Any,
    catalog: str = {catalog_default!r},
    schema: str = {out_schema!r},
    tables: dict[str, str] | None = None,
    outputs: list[str] | None = None,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    del outputs
    resolved_tables = {{**TABLES, **(tables or {{}})}}
    eff_params = {{**PARAMS, **(params or {{}})}}
    prefix = str(eff_params.get("output_prefix", {output_prefix!r}))
    work_outputs: dict[str, Any] = {{}}
    for out_ds, out_short, select_sql, ref_tables in QUERIES:
        rewritten = select_sql
        for ref in ref_tables:
            short = ref.split(".")[-1].lower()
            target_ref = resolved_tables.get(ref, f"{{catalog}}.{schema_default}.{{short}}")
            rewritten = re.sub(
                rf"\\b{{re.escape(ref)}}\\b",
                target_ref,
                rewritten,
                flags=re.IGNORECASE,
            )
        df = spark.sql(rewritten)
        if "." not in out_ds or out_ds.lower().startswith("work."):
            df.createOrReplaceTempView(out_short)
            work_outputs[f"WORK.{{out_short.upper()}}"] = df
        else:
            df.write.mode("overwrite").format("delta").saveAsTable(
                f"{{catalog}}.{{schema}}.{{prefix}}{{out_short}}"
            )
    return work_outputs
'''

    return f'''"""Deterministically pre-compiled SAS PROC SQL from `{safe_src}` ($0 LLM tokens)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

QUERIES: list[tuple[str, str, str, list[str]]] = {serialized!r}
OUTPUT_PREFIX: str = {output_prefix!r}
TARGET_SCHEMA: str = {out_schema!r}


def _resolve_input_csv(inputs_dir: Path, outputs_dir: Path, short_name: str) -> Path:
    for base in (outputs_dir, inputs_dir):
        for cand in (f"{{short_name}}.csv", f"{{short_name.lower()}}.csv"):
            p = base / cand
            if p.exists():
                return p
    raise FileNotFoundError(f"Could not find {{short_name}}.csv in {{outputs_dir}} or {{inputs_dir}}")


def run_databricks(spark: Any, catalog: str = {catalog_default!r}, schema: str = {out_schema!r}) -> Any:
    last_df = None
    for _out_ds, out_short, select_sql, ref_tables in QUERIES:
        rewritten = select_sql
        for ref in ref_tables:
            short = ref.split(".")[-1].lower()
            rewritten = re.sub(
                rf"\\b{{re.escape(ref)}}\\b",
                f"{{catalog}}.{schema_default}.{{short}}",
                rewritten,
                flags=re.IGNORECASE,
            )
        last_df = spark.sql(rewritten)
        last_df.write.mode("overwrite").format("delta").saveAsTable(
            f"{{catalog}}.{{schema}}.{{OUTPUT_PREFIX}}{{out_short}}"
        )
    return last_df


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    import duckdb

    outputs_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")
    produced: dict[str, Path] = {{}}
    created_views: set[str] = set()
    try:
        for out_ds, out_short, select_sql, ref_tables in QUERIES:
            rewritten = select_sql
            for ref in ref_tables:
                short = ref.split(".")[-1].lower()
                if short not in created_views:
                    src_csv = _resolve_input_csv(inputs_dir, outputs_dir, short)
                    safe_path = str(src_csv.resolve()).replace("'", "''")
                    con.execute(
                        f"CREATE OR REPLACE VIEW {{short}} AS SELECT * FROM read_csv_auto('{{safe_path}}', header=true)"
                    )
                    created_views.add(short)
                rewritten = re.sub(
                    rf"\\b{{re.escape(ref)}}\\b",
                    short,
                    rewritten,
                    flags=re.IGNORECASE,
                )
            con.execute(f"CREATE OR REPLACE TABLE {{out_short}} AS {{rewritten}}")
            created_views.add(out_short)
            dest = outputs_dir / f"{{out_short}}.csv"
            safe_dest = str(dest.resolve()).replace("'", "''")
            con.execute(f"COPY {{out_short}} TO '{{safe_dest}}' (HEADER, DELIMITER ',')")
            produced[out_ds] = dest
    finally:
        con.close()
    return produced
'''


class SASDeterministicPrecompiler:
    """Attempts $0-token deterministic compilation of clean mechanical SAS scripts."""

    def __init__(
        self,
        *,
        catalog: str = "enterprise_migration",
        default_schema: str = "silver_curated",
        scratch_schema: str | None = None,
        output_prefix: str = "",
        module_contract: str = "dual_mode",
    ) -> None:
        self.catalog = catalog
        self.default_schema = default_schema
        self.scratch_schema = scratch_schema
        self.output_prefix = output_prefix
        self.module_contract = module_contract

    def try_precompile(self, unit: MigrationUnit, raw_text: str | None = None) -> PrecompileResult:
        """Compile `unit` deterministically if it uses only supported mechanical SAS constructs."""
        source = (
            raw_text
            if raw_text is not None
            else read_legacy_text(Path(unit.absolute_path))
        )
        clean = _strip_comments(source)
        fmt_maps = extract_proc_format_maps(source)

        unsupported: list[str] = []
        for tag, pattern in _UNSUPPORTED_TOKENS:
            if re.search(pattern, clean, flags=re.IGNORECASE | re.MULTILINE):
                unsupported.append(tag)

        # Estimate tokens saved if deterministically compiled (~15 tokens/line + prompt overhead)
        est_tokens = max(1200, len(source.splitlines()) * 35)

        if unsupported:
            return PrecompileResult(
                unit_id=unit.unit_id,
                source_path=unit.source_path,
                compiled_deterministically=False,
                unsupported_constructs=unsupported,
                extracted_formats=fmt_maps,
                summary=f"Handed off to LLM swarm (contains {', '.join(unsupported)}).",
            )

        # Strip LIBNAME / OPTIONS / TITLE / PROC PRINT audit statements when checking step purity
        body = re.sub(r"(?im)^\s*(?:LIBNAME|OPTIONS|TITLE\d?|FOOTNOTE\d?)\b[^;]*;", "", clean)
        body = re.sub(r"\bPROC\s+PRINT\b.*?\bRUN\s*;", "", body, flags=re.IGNORECASE | re.DOTALL)
        body_stripped = body.strip()

        # Pattern 1: Pure PROC FORMAT library
        if fmt_maps and not re.search(r"\b(?:DATA\s+[A-Za-z_]|PROC\s+(?!FORMAT\b))", body_stripped, flags=re.IGNORECASE):
            code = _render_format_library(unit, fmt_maps)
            ast.parse(code)
            return PrecompileResult(
                unit_id=unit.unit_id,
                source_path=unit.source_path,
                compiled_deterministically=True,
                patterns_compiled=["PROC_FORMAT"],
                code=code,
                extracted_formats=fmt_maps,
                estimated_tokens_saved=est_tokens,
                summary=f"Deterministically compiled {len(fmt_maps)} PROC FORMAT lookup map(s) ($0 LLM tokens).",
            )

        # Pattern 2: Pure PROC SORT [NODUPKEY]
        sort_m = re.fullmatch(
            r"\s*PROC\s+SORT\s+([^;]+);\s*BY\s+([^;]+);\s*RUN\s*;\s*",
            body_stripped,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if sort_m:
            opts, by_clause = sort_m.group(1), sort_m.group(2)
            m_in = re.search(r"\bDATA\s*=\s*([A-Za-z_][A-Za-z0-9_.]*)", opts, flags=re.IGNORECASE)
            m_out = re.search(r"\bOUT\s*=\s*([A-Za-z_][A-Za-z0-9_.]*)", opts, flags=re.IGNORECASE)
            nodupkey = bool(re.search(r"\bNODUPKEY\b", opts, flags=re.IGNORECASE))
            if m_in and m_out:
                tokens = [t for t in re.split(r"\s+", by_clause.strip()) if t]
                by_specs: list[tuple[str, bool]] = []
                next_desc = False
                for tok in tokens:
                    if tok.lower() == "descending":
                        next_desc = True
                    else:
                        by_specs.append((tok, next_desc))
                        next_desc = False
                if by_specs:
                    code = _render_proc_sort(
                        unit,
                        in_ds=m_in.group(1).lower(),
                        out_ds=m_out.group(1).lower(),
                        by_specs=by_specs,
                        nodupkey=nodupkey,
                        catalog_default=self.catalog,
                        schema_default=self.default_schema,
                        scratch_schema=self.scratch_schema,
                        output_prefix=self.output_prefix,
                        module_contract=self.module_contract,
                    )
                    ast.parse(code)
                    tag = "PROC_SORT_NODUPKEY" if nodupkey else "PROC_SORT"
                    return PrecompileResult(
                        unit_id=unit.unit_id,
                        source_path=unit.source_path,
                        compiled_deterministically=True,
                        patterns_compiled=[tag],
                        code=code,
                        extracted_formats=fmt_maps,
                        estimated_tokens_saved=est_tokens,
                        summary=f"Deterministically compiled {tag} ({m_in.group(1)} -> {m_out.group(1)}, $0 LLM tokens).",
                    )

        # Pattern 3: Pure PROC SQL CREATE TABLE AS SELECT ... QUIT;
        sql_m = re.fullmatch(
            r"\s*PROC\s+SQL\b[^;]*;\s*(.*?)\s*QUIT\s*;\s*",
            body_stripped,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if sql_m:
            sql_body = sql_m.group(1)
            queries: list[tuple[str, str, list[str]]] = []
            for stmt in [s.strip() for s in sql_body.split(";") if s.strip()]:
                cm = re.match(
                    r"^CREATE\s+TABLE\s+([A-Za-z_][A-Za-z0-9_.]*)\s+AS\s+(SELECT\b.*)$",
                    stmt,
                    flags=re.IGNORECASE | re.DOTALL,
                )
                if not cm:
                    queries = []
                    break
                out_ds = cm.group(1).lower()
                sel_sql = cm.group(2).strip()
                # Reject SAS-specific functions, mnemonic operators, CALCULATED, or macro refs inside SQL
                if _SAS_DIALECT_SQL_RE.search(sel_sql):
                    queries = []
                    break
                refs = sorted(
                    {
                        m.group(1).lower()
                        for m in re.finditer(
                            r"\b(?:FROM|JOIN)\s+([A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*)",
                            sel_sql,
                            flags=re.IGNORECASE,
                        )
                    }
                )
                queries.append((out_ds, sel_sql, refs))
            if queries:
                code = _render_proc_sql(
                    unit,
                    queries=queries,
                    catalog_default=self.catalog,
                    schema_default=self.default_schema,
                    scratch_schema=self.scratch_schema,
                    output_prefix=self.output_prefix,
                    module_contract=self.module_contract,
                )
                ast.parse(code)
                return PrecompileResult(
                    unit_id=unit.unit_id,
                    source_path=unit.source_path,
                    compiled_deterministically=True,
                    patterns_compiled=["PROC_SQL_CTAS"],
                    code=code,
                    extracted_formats=fmt_maps,
                    estimated_tokens_saved=est_tokens,
                    summary=f"Deterministically compiled {len(queries)} PROC SQL CTAS statement(s) ($0 LLM tokens).",
                )

        # Pattern 4: Simple DATA out; SET in; [WHERE ...;] [KEEP ...;] RUN;
        data_m = re.fullmatch(
            r"\s*DATA\s+([A-Za-z_][A-Za-z0-9_.]*)\s*;\s*SET\s+([A-Za-z_][A-Za-z0-9_.]*)\s*;(.*?)RUN\s*;\s*",
            body_stripped,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if data_m:
            out_ds = data_m.group(1).lower()
            in_ds = data_m.group(2).lower()
            inner_stmts = [s.strip() for s in data_m.group(3).split(";") if s.strip()]
            where_clauses: list[str] = []
            keep_cols: list[str] = []
            clean_subset = True
            for st in inner_stmts:
                if re.match(r"^WHERE\s+", st, flags=re.IGNORECASE):
                    where_clauses.append(re.sub(r"^WHERE\s+", "", st, flags=re.IGNORECASE).strip())
                elif re.match(r"^KEEP\s+", st, flags=re.IGNORECASE):
                    raw_cols = [c for c in re.split(r"\s+", re.sub(r"^KEEP\s+", "", st, flags=re.IGNORECASE).strip()) if c]
                    if not raw_cols or not all(_SAFE_COL_IDENT_RE.match(c) for c in raw_cols):
                        clean_subset = False
                        break
                    keep_cols.extend(raw_cols)
                else:
                    clean_subset = False
                    break
            if clean_subset and not any(
                _SAS_MISSING_SENSITIVE_WHERE_RE.search(w) or _SAS_DIALECT_SQL_RE.search(w)
                for w in where_clauses
            ):
                sel_cols = ", ".join(keep_cols) if keep_cols else "*"
                where_sql = f" WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
                sel_sql = f"SELECT {sel_cols} FROM {in_ds}{where_sql}"
                refs = [in_ds] if "." in in_ds else []
                code = _render_proc_sql(
                    unit,
                    queries=[(out_ds, sel_sql, refs)],
                    catalog_default=self.catalog,
                    schema_default=self.default_schema,
                    scratch_schema=self.scratch_schema,
                    output_prefix=self.output_prefix,
                    module_contract=self.module_contract,
                )
                ast.parse(code)
                return PrecompileResult(
                    unit_id=unit.unit_id,
                    source_path=unit.source_path,
                    compiled_deterministically=True,
                    patterns_compiled=["DATA_STEP_SUBSET_FILTER"],
                    code=code,
                    extracted_formats=fmt_maps,
                    estimated_tokens_saved=est_tokens,
                    summary=f"Deterministically compiled DATA subset/filter ({in_ds} -> {out_ds}, $0 LLM tokens).",
                )

        return PrecompileResult(
            unit_id=unit.unit_id,
            source_path=unit.source_path,
            compiled_deterministically=False,
            unsupported_constructs=["COMPLEX_DATA_STEP"],
            extracted_formats=fmt_maps,
            summary="Complex DATA step logic; delegating to Hydrogen/Neon self-healing swarm.",
        )
