"""Gemini 4 Interactions API runtime for Neon orchestrator and Hydrogen subagent swarms.

Built strictly against the current Google GenAI SDK (`from google import genai`)
and the Interactions API `steps` schema:
- Primary orchestrator & escalation debugger: `gemini-4-neon`
- Parallel worker swarm subagents: `gemini-4-hydrogen`
- Controls reasoning depth via `generation_config={"thinking_level": ...}`
- Omits deprecated sampling params (`temperature`, `top_p`, `top_k`)
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

from stratashift.config import ModelConfig

# Pricing approximations (USD per 1M tokens) for telemetry reporting.
# Neon: $3.00 / 1M input, $15.00 / 1M output (per Gemini 4 Neon docs).
# Hydrogen: lower-cost worker tier.
MODEL_PRICING_PER_M: dict[str, tuple[float, float]] = {
    "gemini-4-neon": (3.00, 15.00),
    "gemini-4-hydrogen": (0.75, 4.50),
    "gemini-4-carbon": (6.00, 30.00),
    "claude-opus-5-5": (15.00, 75.00),
    "claude-sonnet-4-5": (3.00, 15.00),
    "claude-haiku-4-5": (0.80, 4.00),
}


@dataclass(slots=True)
class ToolDefinition:
    """Function tool declaration paired with a local Python callable handler."""

    name: str
    description: str
    parameters: dict[str, Any]
    handler: Callable[..., Any]

    def to_interaction_tool(self) -> dict[str, Any]:
        return {
            "type": "function",
            "name": self.name,
            "description": self.description,
            "parameters": self.parameters,
        }


@dataclass(slots=True)
class AgentResponse:
    """Normalized response returned by a single or multi-turn agent invocation."""

    text: str
    model: str
    interaction_id: str = ""
    tool_calls_executed: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    duration_ms: float = 0.0
    tool_trace: list[dict[str, Any]] = field(default_factory=list)


class AgentBackend(Protocol):
    """Protocol implemented by both the live Gemini 4 backend and deterministic dry-run backend."""

    async def run_agent(
        self,
        *,
        model: str,
        thinking_level: str,
        system_instruction: str,
        prompt: str,
        tools: list[ToolDefinition] | None = None,
        max_turns: int = 12,
        context: dict[str, Any] | None = None,
    ) -> AgentResponse:
        ...


def estimate_cost_usd(model: str, input_tokens: int, output_tokens: int) -> float:
    """Estimate USD token spend for a model invocation."""
    in_price, out_price = MODEL_PRICING_PER_M.get(model, (1.50, 7.50))
    return (input_tokens / 1_000_000.0) * in_price + (output_tokens / 1_000_000.0) * out_price


def extract_json_payload(text: str) -> dict[str, Any]:
    """Robustly extract a JSON object from an LLM response (fenced or raw)."""
    stripped = text.strip()
    if stripped.startswith("{") and stripped.endswith("}"):
        try:
            return json.loads(stripped)
        except json.JSONDecodeError:
            pass

    fenced = re.findall(r"```(?:json)?\s*(\{.*?\})\s*```", stripped, flags=re.DOTALL)
    for block in fenced:
        try:
            return json.loads(block)
        except json.JSONDecodeError:
            continue

    first = stripped.find("{")
    last = stripped.rfind("}")
    if first != -1 and last > first:
        try:
            return json.loads(stripped[first : last + 1])
        except json.JSONDecodeError:
            pass

    raise ValueError(f"Could not extract valid JSON object from response: {stripped[:240]!r}")


def extract_code_block(text: str, language: str = "python") -> str:
    """Extract the largest fenced code block for a language, or return trimmed text."""
    pattern = rf"```(?:{re.escape(language)}|py)?\s*\n(.*?)```"
    matches = re.findall(pattern, text, flags=re.DOTALL | re.IGNORECASE)
    if matches:
        return max(matches, key=len).strip() + "\n"
    generic = re.findall(r"```\s*\n(.*?)```", text, flags=re.DOTALL)
    if generic:
        return max(generic, key=len).strip() + "\n"
    return text.strip() + "\n"


class GeminiInteractionsBackend:
    """Live Google GenAI Interactions API backend for Gemini 4 Neon & Hydrogen."""

    def __init__(self, config: ModelConfig) -> None:
        self.config = config
        api_key = os.environ.get(config.api_key_env) or os.environ.get("GOOGLE_API_KEY")
        if not api_key:
            raise RuntimeError(
                f"Missing Gemini API key. Set {config.api_key_env} (or GOOGLE_API_KEY), "
                "or pass --dry-run to execute locally with the deterministic offline backend."
            )
        from google import genai  # Deferred import so dry-run works without SDK init

        self._client = genai.Client(api_key=api_key)

    async def _create_interaction(self, **kwargs: Any) -> Any:
        """Invoke Interactions API asynchronously (uses aio if present, else worker thread)."""
        aio_interactions = getattr(getattr(self._client, "aio", None), "interactions", None)
        if aio_interactions is not None and hasattr(aio_interactions, "create"):
            return await aio_interactions.create(**kwargs)
        return await asyncio.to_thread(self._client.interactions.create, **kwargs)

    @staticmethod
    def _extract_usage(interaction: Any) -> tuple[int, int]:
        usage = getattr(interaction, "usage", None)
        if usage is None:
            return 0, 0
        in_tok = int(
            getattr(usage, "total_input_tokens", None)
            or getattr(usage, "input_tokens", None)
            or 0
        )
        out_tok = int(
            getattr(usage, "total_output_tokens", None)
            or getattr(usage, "output_tokens", None)
            or 0
        )
        return in_tok, out_tok

    async def run_agent(
        self,
        *,
        model: str,
        thinking_level: str,
        system_instruction: str,
        prompt: str,
        tools: list[ToolDefinition] | None = None,
        max_turns: int = 12,
        context: dict[str, Any] | None = None,
    ) -> AgentResponse:
        del context  # Live backend derives everything from prompt + tools
        started = time.perf_counter()

        tool_specs = [t.to_interaction_tool() for t in (tools or [])]
        tool_map = {t.name: t.handler for t in (tools or [])}

        current_input: Any = prompt
        previous_id: str | None = None
        total_in_tokens = 0
        total_out_tokens = 0
        tool_calls_executed = 0
        tool_trace: list[dict[str, Any]] = []
        last_interaction: Any = None

        for _turn in range(max_turns):
            req: dict[str, Any] = {
                "model": model,
                "input": current_input,
                "generation_config": {
                    "thinking_level": thinking_level,
                    "max_output_tokens": self.config.max_output_tokens,
                },
            }
            if previous_id is None:
                req["system_instruction"] = system_instruction
            else:
                req["previous_interaction_id"] = previous_id
            if tool_specs:
                req["tools"] = tool_specs

            last_interaction = await self._create_interaction(**req)
            in_tok, out_tok = self._extract_usage(last_interaction)
            total_in_tokens += in_tok
            total_out_tokens += out_tok

            steps = getattr(last_interaction, "steps", None) or []
            function_results: list[dict[str, Any]] = []

            for step in steps:
                if getattr(step, "type", None) != "function_call":
                    continue
                fn_name = getattr(step, "name", "")
                fn_args = getattr(step, "arguments", None) or {}
                call_id = getattr(step, "id", "")
                handler = tool_map.get(fn_name)
                if handler is None:
                    result_obj: Any = {"error": f"Unknown tool: {fn_name}"}
                else:
                    try:
                        if asyncio.iscoroutinefunction(handler):
                            result_obj = await handler(**fn_args)
                        else:
                            result_obj = await asyncio.to_thread(handler, **fn_args)
                    except Exception as exc:  # noqa: BLE001
                        result_obj = {"error": f"{type(exc).__name__}: {exc}"}

                tool_calls_executed += 1
                tool_trace.append({"tool": fn_name, "arguments": fn_args})
                function_results.append(
                    {
                        "type": "function_result",
                        "name": fn_name,
                        "call_id": call_id,
                        "result": [
                            {
                                "type": "text",
                                "text": json.dumps(result_obj, default=str),
                            }
                        ],
                    }
                )

            if not function_results:
                break

            current_input = function_results
            previous_id = getattr(last_interaction, "id", None)

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        output_text = getattr(last_interaction, "output_text", "") or ""
        return AgentResponse(
            text=output_text,
            model=model,
            interaction_id=str(getattr(last_interaction, "id", "") or ""),
            tool_calls_executed=tool_calls_executed,
            input_tokens=total_in_tokens,
            output_tokens=total_out_tokens,
            duration_ms=elapsed_ms,
            tool_trace=tool_trace,
        )


class DryRunDeterministicBackend:
    """Deterministic offline backend for instant demos, CI testing, and dry-runs.

    Simulates Gemini 4 Neon architectural planning, Hydrogen parallel transpilation,
    and Neon escalation repair without making external API calls. When running
    against the bundled SAS-to-Databricks enterprise example, emits real runnable
    Python/PySpark-compatible transforms that achieve 100% parity on golden datasets.
    """

    def __init__(self, *, inject_first_pass_bug_for: set[str] | None = None) -> None:
        self.inject_first_pass_bug_for = set(inject_first_pass_bug_for or set())
        self._attempt_counter: dict[str, int] = {}

    async def run_agent(
        self,
        *,
        model: str,
        thinking_level: str,
        system_instruction: str,
        prompt: str,
        tools: list[ToolDefinition] | None = None,
        max_turns: int = 12,
        context: dict[str, Any] | None = None,
    ) -> AgentResponse:
        del thinking_level, system_instruction, tools, max_turns
        started = time.perf_counter()
        ctx = context or {}
        role = ctx.get("role", "generic")

        # Yield briefly so asyncio concurrency behavior is exercised realistically.
        await asyncio.sleep(0.01)

        if role == "neon_architecture_contract":
            payload = self._build_dry_run_contract(ctx)
            text = json.dumps(payload, indent=2)
        elif role == "hydrogen_transpile":
            unit_id = str(ctx.get("unit_id", "unit"))
            attempt = self._attempt_counter.get(unit_id, 0) + 1
            self._attempt_counter[unit_id] = attempt
            inject_bug = attempt == 1 and unit_id in self.inject_first_pass_bug_for
            payload = self._build_dry_run_unit(ctx, inject_bug=inject_bug)
            text = json.dumps(payload, indent=2)
        elif role in ("hydrogen_repair", "neon_escalation"):
            payload = self._build_dry_run_unit(ctx, inject_bug=False)
            payload["translation_notes"].append(
                f"Resolved parity discrepancy via {role} ({model})."
            )
            text = json.dumps(payload, indent=2)
        else:
            text = json.dumps({"status": "ok", "note": "dry-run response"})

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        in_tok = max(250, len(prompt) // 4)
        out_tok = max(180, len(text) // 4)
        return AgentResponse(
            text=text,
            model=model,
            interaction_id=f"dryrun_{role}_{int(time.time() * 1000)}",
            tool_calls_executed=0,
            input_tokens=in_tok,
            output_tokens=out_tok,
            duration_ms=elapsed_ms,
        )

    def _build_dry_run_contract(self, ctx: dict[str, Any]) -> dict[str, Any]:
        catalog = ctx.get("catalog", "enterprise_migration")
        silver = ctx.get("silver_schema", "silver_curated")
        gold = ctx.get("gold_schema", "gold_analytics")
        outputs = ctx.get("all_outputs", [])
        table_mapping = {}
        for ds in outputs:
            short = ds.split(".")[-1].lower()
            schema = gold if ("summary" in short or "exec" in short or "mart" in short) else silver
            table_mapping[ds] = f"{catalog}.{schema}.{short}"

        return {
            "naming_conventions": {
                "catalog": catalog,
                "bronze_schema": ctx.get("bronze_schema", "bronze_raw"),
                "silver_schema": silver,
                "gold_schema": gold,
                "module_style": "dual_mode_pyspark_and_local_dataframe",
            },
            "shared_utilities_module": "shared/sas_compat.py",
            "shared_utilities_code": _DEFAULT_SAS_COMPAT_CODE,
            "semantic_rules": [
                "SAS missing numeric values ('.', '._', '.A'-'.Z') sort BEFORE negative infinity; handle explicitly with NULL-first logic.",
                "Trim trailing fixed-width SAS CHAR whitespace via strip() unless exact padding is required.",
                "SAS MERGE with BY-groups overwrites shared non-BY columns from right-hand dataset; emulate explicitly.",
                "SAS DATA step RETAIN persists values across observations within a BY-group; map to Spark Window functions.",
                "SAS date epoch is 1960-01-01; convert INTNX/INTCK explicitly with calendar-aware date arithmetic.",
                "SAS PROC SORT NODUPKEY retains the FIRST observation per BY key.",
            ],
            "table_mapping": table_mapping,
            "wave_notes": {
                "0": "Establish shared formats, macros, and base entity ingestion.",
                "1": "Run independent transaction and feature aggregations in parallel.",
                "2": "Join conformed entities and compute risk scoring marts.",
                "3": "Build executive summary marts and cross-tabulated outputs.",
            },
        }

    def _build_dry_run_unit(self, ctx: dict[str, Any], *, inject_bug: bool) -> dict[str, Any]:
        unit_id = str(ctx.get("unit_id", "unit"))
        outputs = list(ctx.get("outputs_written", []))
        generator = _DRY_RUN_SAS_TEMPLATES.get(unit_id)
        if generator is not None:
            code, notes = generator(inject_bug=inject_bug)
        else:
            code, notes = _generic_databricks_module(unit_id, outputs)

        test_code = _generate_unit_test_stub(unit_id)
        return {
            "code": code,
            "test_code": test_code,
            "translation_notes": notes,
            "hazards_addressed": list(ctx.get("hazard_codes", [])),
        }


def create_backend(config: ModelConfig) -> AgentBackend:
    """Factory returning dry-run, Enterprise AI Gateway (Anthropic/OpenAI), or Gemini 4 backend."""
    if config.dry_run:
        return DryRunDeterministicBackend()
    if config.gateway.provider in ("anthropic_gateway", "openai_gateway"):
        from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend

        return EnterpriseGatewayBackend(config)
    return GeminiInteractionsBackend(config)


# ---------------------------------------------------------------------------
# Deterministic dry-run code templates (dual-mode: local Python parity + PySpark)
# ---------------------------------------------------------------------------

_DEFAULT_SAS_COMPAT_CODE = '''"""Shared SAS-to-Databricks compatibility helpers (generated by StrataShift / Neon).

Encapsulates SAS PROC FORMAT value maps, macro logic, date arithmetic,
string cleansing, and missing-value semantics so all migrated workflows
stay deterministic across local parity runs and Databricks Spark jobs.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

REGION_FORMAT: dict[str, str] = {
    "NE": "Northeast",
    "MW": "Midwest",
    "SO": "South",
    "WE": "West",
}


def format_region(code: Any) -> str:
    """Equivalent to SAS `PUT(region_code, $region_fmt.)`."""
    if code is None:
        return "Unknown"
    cleaned = str(code).strip().upper()
    return REGION_FORMAT.get(cleaned, "Unknown")


def format_risk_band(score: float | None) -> str:
    """Equivalent to SAS `PUT(risk_score, risk_band.)`."""
    if score is None:
        return "UNSCORED"
    if score < 30.0:
        return "LOW"
    if score < 65.0:
        return "MEDIUM"
    return "HIGH"


def calc_delinquency_bucket(days_past_due: float | int | None) -> str:
    """Equivalent to SAS `%calc_delinquency_bucket(days_past_due)` macro."""
    if days_past_due is None:
        return "CURRENT"
    dpd = float(days_past_due)
    if dpd <= 0:
        return "CURRENT"
    if dpd <= 30:
        return "DPD_1_30"
    if dpd <= 60:
        return "DPD_31_60"
    if dpd <= 90:
        return "DPD_61_90"
    return "DPD_90_PLUS"


def standardize_id(raw_id: Any) -> str:
    """Equivalent to SAS `%standardize_id` macro: COMPRESS non-alnum + UPCASE + STRIP."""
    if raw_id is None:
        return ""
    text = str(raw_id).strip().upper()
    return "".join(ch for ch in text if ch.isalnum())


def sas_intck_months(start_date: str | date, end_date: str | date) -> int:
    """Equivalent to SAS `INTCK('MONTH', start_date, end_date)` (interval boundary count)."""
    s = date.fromisoformat(start_date) if isinstance(start_date, str) else start_date
    e = date.fromisoformat(end_date) if isinstance(end_date, str) else end_date
    return (e.year - s.year) * 12 + (e.month - s.month)


def parse_iso_date(value: Any) -> date | None:
    if value is None or str(value).strip() in ("", "."):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value).strip()[:10])
'''


def _tpl_common_utils(*, inject_bug: bool = False) -> tuple[str, list[str]]:
    del inject_bug
    code = '''"""Migrated Databricks shared utility module (from macros/common_utils.sas)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from shared.sas_compat import (
    REGION_FORMAT,
    calc_delinquency_bucket,
    format_region,
    format_risk_band,
    sas_intck_months,
    standardize_id,
)

AS_OF_DATE = "2026-06-30"


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    """Macro/format library produces no standalone tables; validates helper exports."""
    del inputs_dir, outputs_dir
    return {}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    """Register reusable Spark SQL UDFs in Unity Catalog / current session."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    spark.udf.register("sas_format_region", format_region, StringType())
    spark.udf.register("sas_format_risk_band", format_risk_band, StringType())
    spark.udf.register("sas_calc_delinquency_bucket", calc_delinquency_bucket, StringType())
    spark.udf.register("sas_standardize_id", standardize_id, StringType())
    _ = (F, catalog, REGION_FORMAT, sas_intck_months)
'''
    return code, [
        "Converted SAS %LET globals, %MACRO definitions, and PROC FORMAT value maps to Python/Spark UDFs."
    ]


def _tpl_ingest_customers(*, inject_bug: bool = False) -> tuple[str, list[str]]:
    # If inject_bug=True, simulate a classic SAS->Spark bug: keeping LAST row instead of FIRST on NODUPKEY
    dedup_line = (
        "        seen[cid] = rec  # BUG: keeps last instead of SAS NODUPKEY first"
        if inject_bug
        else "        if cid not in seen:\n            seen[cid] = rec"
    )
    code = f'''"""Migrated Databricks workflow: 01_ingest_customers.sas -> silver_curated.customers_clean."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from shared.sas_compat import format_region, sas_intck_months, standardize_id

AS_OF_DATE = "2026-06-30"


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    """Deterministic local execution for fast golden-dataset parity proof."""
    src = inputs_dir / "raw_customers.csv"
    outputs_dir.mkdir(parents=True, exist_ok=True)
    dest = outputs_dir / "customers_clean.csv"

    rows: list[dict[str, Any]] = []
    with src.open("r", encoding="utf-8", newline="") as f:
        for raw in csv.DictReader(f):
            cid = standardize_id(raw.get("customer_id"))
            if not cid:
                continue
            signup = (raw.get("signup_date") or "").strip()
            updated = (raw.get("updated_at") or "").strip()
            credit_raw = (raw.get("credit_limit") or "").strip()
            credit_limit = 0.0 if credit_raw in ("", ".") else float(credit_raw)
            dpd_raw = (raw.get("days_past_due") or "").strip()
            dpd = 0 if dpd_raw in ("", ".") else int(float(dpd_raw))
            rows.append(
                {{
                    "customer_id": cid,
                    "customer_name": (raw.get("customer_name") or "").strip().upper(),
                    "region_name": format_region(raw.get("region_code")),
                    "signup_date": signup,
                    "tenure_months": sas_intck_months(signup, AS_OF_DATE),
                    "credit_limit": round(credit_limit, 2),
                    "days_past_due": dpd,
                    "updated_at": updated,
                }}
            )

    # Equivalent to SAS: PROC SORT DATA=work.cust_stage OUT=silver.customers_clean NODUPKEY;
    #   BY customer_id DESCENDING updated_at;
    # Note: SAS NODUPKEY keeps the FIRST row per BY-key after sorting!
    rows.sort(key=lambda r: (r["customer_id"], r["updated_at"]))
    # Reverse updated_at while preserving ascending customer_id
    rows.sort(key=lambda r: r["updated_at"], reverse=True)
    rows.sort(key=lambda r: r["customer_id"])

    seen: dict[str, dict[str, Any]] = {{}}
    for rec in rows:
        cid = rec["customer_id"]
{dedup_line}

    final_rows = [seen[k] for k in sorted(seen.keys())]
    fieldnames = [
        "customer_id",
        "customer_name",
        "region_name",
        "signup_date",
        "tenure_months",
        "credit_limit",
        "days_past_due",
    ]
    with dest.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for r in final_rows:
            writer.writerow({{k: r[k] for k in fieldnames}})

    return {{"customers_clean": dest}}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    """Production PySpark Delta Lake implementation for Databricks Workflows."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    raw_df = spark.table(f"{{catalog}}.bronze_raw.raw_customers")
    region_expr = (
        F.when(F.upper(F.trim(F.col("region_code"))) == "NE", F.lit("Northeast"))
        .when(F.upper(F.trim(F.col("region_code"))) == "MW", F.lit("Midwest"))
        .when(F.upper(F.trim(F.col("region_code"))) == "SO", F.lit("South"))
        .when(F.upper(F.trim(F.col("region_code"))) == "WE", F.lit("West"))
        .otherwise(F.lit("Unknown"))
    )

    staged = (
        raw_df.withColumn(
            "customer_id",
            F.regexp_replace(F.upper(F.trim(F.col("customer_id"))), r"[^A-Z0-9]", ""),
        )
        .filter(F.length("customer_id") > 0)
        .withColumn("customer_name", F.upper(F.trim(F.col("customer_name"))))
        .withColumn("region_name", region_expr)
        .withColumn(
            "tenure_months",
            (F.year(F.lit(AS_OF_DATE)) - F.year(F.to_date("signup_date"))) * 12
            + (F.month(F.lit(AS_OF_DATE)) - F.month(F.to_date("signup_date"))),
        )
        .withColumn("credit_limit", F.round(F.coalesce(F.col("credit_limit").cast("double"), F.lit(0.0)), 2))
        .withColumn("days_past_due", F.coalesce(F.col("days_past_due").cast("int"), F.lit(0)))
    )

    w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc())
    deduped = (
        staged.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            "customer_id",
            "customer_name",
            "region_name",
            "signup_date",
            "tenure_months",
            "credit_limit",
            "days_past_due",
        )
    )
    deduped.write.mode("overwrite").format("delta").saveAsTable(
        f"{{catalog}}.silver_curated.customers_clean"
    )
'''
    return code, [
        "Translated SAS DATA step + PROC SORT NODUPKEY (BY customer_id DESCENDING updated_at) to Spark Window row_number()==1.",
        "Preserved SAS INTCK('MONTH') boundary semantics and $region_fmt lookup map.",
    ]


def _tpl_tx_aggregation(*, inject_bug: bool = False) -> tuple[str, list[str]]:
    # If inject_bug=True, drop missing-amount rows instead of treating SAS '.' < 0 as zero-impact
    missing_expr = "0.0" if not inject_bug else "-999.0"
    code = f'''"""Migrated Databricks workflow: 02_tx_aggregation.sas -> silver_curated.tx_summary."""

from __future__ import annotations

import csv
from collections import defaultdict
from pathlib import Path
from typing import Any

from shared.sas_compat import standardize_id


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    """Deterministic local execution mirroring SAS BY-group RETAIN + FIRST./LAST. logic."""
    src = inputs_dir / "raw_transactions.csv"
    outputs_dir.mkdir(parents=True, exist_ok=True)
    dest = outputs_dir / "tx_summary.csv"

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    with src.open("r", encoding="utf-8", newline="") as f:
        for raw in csv.DictReader(f):
            cid = standardize_id(raw.get("customer_id"))
            if not cid:
                continue
            status = (raw.get("status") or "").strip().upper()
            if status == "REVERSED":
                continue
            amt_raw = (raw.get("amount") or "").strip()
            # SAS missing '.' is treated as 0 when added via SUM(running_amt, amount)
            amt = None if amt_raw in ("", ".") else float(amt_raw)
            grouped[cid].append(
                {{
                    "tx_date": (raw.get("tx_date") or "").strip(),
                    "amount": amt,
                    "tx_type": (raw.get("tx_type") or "").strip().upper(),
                }}
            )

    summary_rows: list[dict[str, Any]] = []
    for cid in sorted(grouped.keys()):
        txs = sorted(grouped[cid], key=lambda r: r["tx_date"])
        tx_count = 0
        total_spend = 0.0
        max_single_tx = 0.0
        chargeback_count = 0
        last_tx_date = ""

        # Mirrors SAS BY-group RETAIN with FIRST.customer_id reset & LAST.customer_id output
        for tx in txs:
            tx_count += 1
            amt_val = {missing_expr} if tx["amount"] is None else tx["amount"]
            total_spend += amt_val
            if tx["amount"] is not None and tx["amount"] > max_single_tx:
                max_single_tx = tx["amount"]
            if tx["tx_type"] == "CHARGEBACK":
                chargeback_count += 1
            last_tx_date = tx["tx_date"]

        avg_tx = round(total_spend / tx_count, 2) if tx_count > 0 else 0.0
        summary_rows.append(
            {{
                "customer_id": cid,
                "tx_count": tx_count,
                "total_spend": round(total_spend, 2),
                "avg_tx_amount": avg_tx,
                "max_single_tx": round(max_single_tx, 2),
                "chargeback_count": chargeback_count,
                "last_tx_date": last_tx_date,
            }}
        )

    fieldnames = [
        "customer_id",
        "tx_count",
        "total_spend",
        "avg_tx_amount",
        "max_single_tx",
        "chargeback_count",
        "last_tx_date",
    ]
    with dest.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(summary_rows)

    return {{"tx_summary": dest}}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    """Production PySpark implementation of BY-group RETAIN aggregation."""
    from pyspark.sql import functions as F

    raw_tx = spark.table(f"{{catalog}}.bronze_raw.raw_transactions")
    cleaned = (
        raw_tx.withColumn(
            "customer_id",
            F.regexp_replace(F.upper(F.trim(F.col("customer_id"))), r"[^A-Z0-9]", ""),
        )
        .filter((F.length("customer_id") > 0) & (F.upper(F.trim(F.col("status"))) != "REVERSED"))
        .withColumn("amount_num", F.col("amount").cast("double"))
    )

    agg = (
        cleaned.groupBy("customer_id")
        .agg(
            F.count("*").alias("tx_count"),
            F.round(F.sum(F.coalesce(F.col("amount_num"), F.lit(0.0))), 2).alias("total_spend"),
            F.round(
                F.sum(F.coalesce(F.col("amount_num"), F.lit(0.0))) / F.count("*"), 2
            ).alias("avg_tx_amount"),
            F.round(F.coalesce(F.max("amount_num"), F.lit(0.0)), 2).alias("max_single_tx"),
            F.sum(F.when(F.upper(F.trim(F.col("tx_type"))) == "CHARGEBACK", 1).otherwise(0)).alias(
                "chargeback_count"
            ),
            F.max("tx_date").alias("last_tx_date"),
        )
    )
    agg.write.mode("overwrite").format("delta").saveAsTable(f"{{catalog}}.silver_curated.tx_summary")
'''
    return code, [
        "Translated SAS DATA step RETAIN + FIRST./LAST. BY-group accumulators to Spark grouped aggregations.",
        "Preserved SAS SUM() missing-value-as-zero semantics via coalesce(amount, 0.0).",
    ]


def _tpl_risk_scoring(*, inject_bug: bool = False) -> tuple[str, list[str]]:
    # If inject_bug=True, use inner join instead of SAS MERGE `IF in_cust;` left-join semantics
    join_filter = (
        "        if tx is None:\n            continue  # BUG: inner join drops zero-tx customers!"
        if inject_bug
        else "        tx = tx or {}"
    )
    code = f'''"""Migrated Databricks workflow: 03_risk_scoring.sas -> silver_curated.customer_risk_scores."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

from shared.sas_compat import calc_delinquency_bucket, format_risk_band


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    """Deterministic local execution of SAS MERGE (IN=in_cust) + ARRAY/DO scoring."""
    del inputs_dir
    cust_path = outputs_dir / "customers_clean.csv"
    tx_path = outputs_dir / "tx_summary.csv"
    dest = outputs_dir / "customer_risk_scores.csv"

    with cust_path.open("r", encoding="utf-8", newline="") as f:
        customers = list(csv.DictReader(f))
    with tx_path.open("r", encoding="utf-8", newline="") as f:
        tx_map = {{row["customer_id"]: row for row in csv.DictReader(f)}}

    scored: list[dict[str, Any]] = []
    for c in sorted(customers, key=lambda r: r["customer_id"]):
        cid = c["customer_id"]
        tx = tx_map.get(cid)
{join_filter}
        credit_limit = float(c["credit_limit"])
        dpd = int(c["days_past_due"])
        tenure = int(c["tenure_months"])
        total_spend = float(tx.get("total_spend", 0.0))
        chargebacks = int(tx.get("chargeback_count", 0))
        tx_count = int(tx.get("tx_count", 0))

        utilization = (total_spend / credit_limit) if credit_limit > 0 else 0.0
        # SAS ARRAY weights (35.0, 25.0, 20.0, 20.0) over 4 normalized risk factors
        factors = [
            min(utilization, 1.5) / 1.5,
            min(dpd, 120) / 120.0,
            min(chargebacks, 3) / 3.0,
            1.0 if tenure < 12 else (0.4 if tenure < 36 else 0.1),
        ]
        weights = [35.0, 25.0, 20.0, 20.0]
        raw_score = sum(f_val * w_val for f_val, w_val in zip(factors, weights, strict=True))
        risk_score = round(min(100.0, max(0.0, raw_score)), 2)

        scored.append(
            {{
                "customer_id": cid,
                "region_name": c["region_name"],
                "credit_limit": round(credit_limit, 2),
                "total_spend": round(total_spend, 2),
                "tx_count": tx_count,
                "utilization_ratio": round(utilization, 4),
                "delinquency_bucket": calc_delinquency_bucket(dpd),
                "risk_score": risk_score,
                "risk_band": format_risk_band(risk_score),
            }}
        )

    fieldnames = [
        "customer_id",
        "region_name",
        "credit_limit",
        "total_spend",
        "tx_count",
        "utilization_ratio",
        "delinquency_bucket",
        "risk_score",
        "risk_band",
    ]
    with dest.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(scored)

    return {{"customer_risk_scores": dest}}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    """Production PySpark implementation preserving SAS MERGE IN=in_cust left-join semantics."""
    from pyspark.sql import functions as F

    cust = spark.table(f"{{catalog}}.silver_curated.customers_clean")
    tx = spark.table(f"{{catalog}}.silver_curated.tx_summary")

    joined = cust.join(tx, on="customer_id", how="left").fillna(
        {{"total_spend": 0.0, "chargeback_count": 0, "tx_count": 0}}
    )
    util = F.when(F.col("credit_limit") > 0, F.col("total_spend") / F.col("credit_limit")).otherwise(0.0)
    f1 = F.least(util, F.lit(1.5)) / F.lit(1.5)
    f2 = F.least(F.col("days_past_due").cast("double"), F.lit(120.0)) / F.lit(120.0)
    f3 = F.least(F.col("chargeback_count").cast("double"), F.lit(3.0)) / F.lit(3.0)
    f4 = F.when(F.col("tenure_months") < 12, 1.0).when(F.col("tenure_months") < 36, 0.4).otherwise(0.1)

    risk_score = F.round(F.least(F.lit(100.0), F.greatest(F.lit(0.0), f1 * 35.0 + f2 * 25.0 + f3 * 20.0 + f4 * 20.0)), 2)

    out = joined.select(
        "customer_id",
        "region_name",
        F.round("credit_limit", 2).alias("credit_limit"),
        F.round("total_spend", 2).alias("total_spend"),
        F.col("tx_count").cast("int").alias("tx_count"),
        F.round(util, 4).alias("utilization_ratio"),
        F.expr("sas_calc_delinquency_bucket(days_past_due)").alias("delinquency_bucket"),
        risk_score.alias("risk_score"),
        F.expr("sas_format_risk_band(" + "risk_score" + ")").alias("risk_band"),
    )
    out.write.mode("overwrite").format("delta").saveAsTable(
        f"{{catalog}}.silver_curated.customer_risk_scores"
    )
'''
    return code, [
        "Preserved SAS MERGE `IF in_cust;` left-join behavior (retaining zero-transaction customers).",
        "Translated SAS ARRAY/DO weighted scoring loop and PUT(..., risk_band.) format.",
    ]


def _tpl_executive_summary(*, inject_bug: bool = False) -> tuple[str, list[str]]:
    del inject_bug
    code = '''"""Migrated Databricks workflow: 04_executive_summary.sas -> gold_analytics.executive_risk_summary."""

from __future__ import annotations

import csv
from collections import defaultdict
from pathlib import Path
from typing import Any


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    """Deterministic local execution of SAS PROC SUMMARY NWAY + PROC TRANSPOSE."""
    del inputs_dir
    src = outputs_dir / "customer_risk_scores.csv"
    dest = outputs_dir / "executive_risk_summary.csv"

    by_region: dict[str, list[dict[str, Any]]] = defaultdict(list)
    with src.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            by_region[row["region_name"]].append(row)

    summary: list[dict[str, Any]] = []
    for region in sorted(by_region.keys()):
        rows = by_region[region]
        cust_cnt = len(rows)
        total_exposure = sum(float(r["credit_limit"]) for r in rows)
        total_spend = sum(float(r["total_spend"]) for r in rows)
        avg_risk = sum(float(r["risk_score"]) for r in rows) / cust_cnt
        high_cnt = sum(1 for r in rows if r["risk_band"] == "HIGH")
        med_cnt = sum(1 for r in rows if r["risk_band"] == "MEDIUM")
        low_cnt = sum(1 for r in rows if r["risk_band"] == "LOW")
        summary.append(
            {
                "region_name": region,
                "customer_count": cust_cnt,
                "total_credit_exposure": round(total_exposure, 2),
                "total_spend": round(total_spend, 2),
                "avg_risk_score": round(avg_risk, 2),
                "high_risk_customers": high_cnt,
                "medium_risk_customers": med_cnt,
                "low_risk_customers": low_cnt,
            }
        )

    fieldnames = [
        "region_name",
        "customer_count",
        "total_credit_exposure",
        "total_spend",
        "avg_risk_score",
        "high_risk_customers",
        "medium_risk_customers",
        "low_risk_customers",
    ]
    with dest.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(summary)

    return {"executive_risk_summary": dest}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    """Production PySpark implementation of PROC SUMMARY NWAY + pivot/transpose."""
    from pyspark.sql import functions as F

    scores = spark.table(f"{catalog}.silver_curated.customer_risk_scores")
    summary = (
        scores.groupBy("region_name")
        .agg(
            F.count("*").alias("customer_count"),
            F.round(F.sum("credit_limit"), 2).alias("total_credit_exposure"),
            F.round(F.sum("total_spend"), 2).alias("total_spend"),
            F.round(F.avg("risk_score"), 2).alias("avg_risk_score"),
            F.sum(F.when(F.col("risk_band") == "HIGH", 1).otherwise(0)).alias("high_risk_customers"),
            F.sum(F.when(F.col("risk_band") == "MEDIUM", 1).otherwise(0)).alias("medium_risk_customers"),
            F.sum(F.when(F.col("risk_band") == "LOW", 1).otherwise(0)).alias("low_risk_customers"),
        )
        .orderBy("region_name")
    )
    summary.write.mode("overwrite").format("delta").saveAsTable(
        f"{catalog}.gold_analytics.executive_risk_summary"
    )
'''
    return code, [
        "Translated SAS PROC SUMMARY NWAY + PROC TRANSPOSE pivot into a single Spark SQL / DataFrame aggregation."
    ]


_DRY_RUN_SAS_TEMPLATES = {
    "macros__common_utils": _tpl_common_utils,
    "01_ingest_customers": _tpl_ingest_customers,
    "02_tx_aggregation": _tpl_tx_aggregation,
    "03_risk_scoring": _tpl_risk_scoring,
    "04_executive_summary": _tpl_executive_summary,
}


def _generic_databricks_module(unit_id: str, outputs: list[str]) -> tuple[str, list[str]]:
    code = f'''"""Auto-generated Databricks PySpark module for legacy unit `{unit_id}` (dry-run mode)."""

from __future__ import annotations

from pathlib import Path
from typing import Any


def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:
    del inputs_dir, outputs_dir
    return {{}}


def run_databricks(spark: Any, catalog: str = "enterprise_migration") -> None:
    """Databricks execution entry point for `{unit_id}` (outputs: {outputs})."""
    del spark, catalog
'''
    return code, [f"Generated dry-run skeleton for `{unit_id}`."]


def _generate_unit_test_stub(unit_id: str) -> str:
    safe_name = re.sub(r"[^a-zA-Z0-9_]", "_", unit_id)
    return f'''"""Auto-generated smoke test for migrated unit `{unit_id}`."""

from __future__ import annotations

import importlib


def test_{safe_name}_module_importable() -> None:
    mod = importlib.import_module("jobs.{safe_name}")
    assert hasattr(mod, "run_local")
    assert hasattr(mod, "run_databricks")
'''
