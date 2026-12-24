"""Individual Self-Service Databricks Notebook Runtime.

Empowers analysts who keep SAS scripts or SAS Enterprise Guide (`.egp`) projects on
private network drives to self-migrate directly inside their own Databricks workspace:

1. Zero setup & zero egress: auto-detects live Databricks notebook context (`dbutils`,
   `spark`, `displayHTML`, workspace URL, session token, and Databricks FMAPI) when
   running inside Databricks, and works cleanly offline/locally as well.
2. $0-token deterministic pre-compiler runs first, falling back to an in-workspace
   LLM backend only for complex stateful SAS.
3. Read-only Unity Catalog auto-binding maps legacy SAS references to governed UC
   tables from the central `TableCutoverRegistry` / `RootSourceCatalog` / `sources.yaml`.
4. Inline parity verification + air-gapped `displayHTML(...)` interactive scorecard.
5. Strictly opt-in, privacy-preserving `SelfServiceReceipt` logging (metadata only,
   zero source code) so central teams can track SAS decommission readiness.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import csv
import hashlib
import importlib.util
import inspect
import json
import os
import re
import tempfile
import uuid
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

import yaml

from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import (
    AgentBackend,
    extract_code_block,
    extract_code_from_payload,
    extract_json_payload,
)
from stratashift.compat.precompiler import SASDeterministicPrecompiler
from stratashift.config import GatewayConfig, ModelConfig, ParityConfig
from stratashift.encoding import read_legacy_text
from stratashift.governance.root_sources import load_sources_overlay
from stratashift.models import (
    MigrationUnit,
    NotebookConversionResult,
    ParityCertificate,
    RootAcquisitionState,
    SelfServiceReceipt,
    TableCutoverState,
)
from stratashift.notebook.exporter import (
    render_databricks_notebook_source,
    render_ipynb_json,
)
from stratashift.notebook.html_card import render_notebook_parity_html
from stratashift.parity.engine import ParityEngine
from stratashift.plugins.egp_extractor import extract_egp
from stratashift.plugins.sas_plugin import SASSourcePlugin
from stratashift.state import StateStore

_T = TypeVar("_T")

_SELF_SERVICE_SYSTEM_PROMPT = """You are StrataShift Self-Service Databricks Notebook Converter.
Translate the given SAS program into clean, deterministic Python containing:
1. `run_databricks(spark, catalog='main')` using PySpark / Spark SQL and the resolved Unity Catalog tables.
2. Optional `run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]` using DuckDB / Python when local sample verification is desired.
Preserve SAS semantics strictly (missing values sort lowest, SUM() ignores missing, NODUPKEY keeps first row per BY key, SAS epoch 1960-01-01).
Return ONLY valid Python code (or JSON with a `code` field)."""

_SELF_SERVICE_SPARK_ONLY_PROMPT = """You are StrataShift Self-Service Databricks Notebook Converter (Spark-Only Contract).
Translate the given SAS program into clean, deterministic Spark-only Python with:
1. Top-level metadata: `TABLES: dict[str, str]`, `OUTPUTS: list[str]`, `PARAMS: dict[str, Any]`, `UNSUPPORTED: list[str]`.
2. Single entrypoint: `run_databricks(spark, catalog, schema, tables=None, outputs=None, params=None) -> dict[str, Any]` (do NOT emit DuckDB / `run_local`).
3. Write persistent outputs ONLY into the provided scratch `schema`; register final `WORK` tables as temp views (`createOrReplaceTempView`) and return them as `"WORK.<MEMBER>"`.
4. Spark ANSI rules (mandatory): `try_divide`, `try_cast`/`try_to_timestamp`, explicit casts in mixed comparisons, aliased joins, NO `eval`/`exec`.
5. Honest gaps: if a SAS step cannot be faithfully converted, record it in `UNSUPPORTED` and raise `NotImplementedError("<reason>")` instead of guessing.
Return ONLY valid Python code (or JSON with a `code` field)."""


@dataclass
class DatabricksNotebookContext:
    """Detected live Databricks notebook runtime environment (or local fallback)."""

    in_databricks: bool = False
    workspace_url: str = ""
    api_token: str = ""
    user_name: str = ""
    has_spark: bool = False
    has_display_html: bool = False
    display_html_fn: Callable[[str], Any] | None = None


def detect_databricks_notebook_context(
    namespace: dict[str, Any] | None = None,
) -> DatabricksNotebookContext:
    """Safely detect live Databricks notebook objects (`dbutils`, `spark`, `displayHTML`).

    Never raises outside Databricks; inspects `namespace` (if supplied), IPython user_ns,
    or caller globals.
    """
    ns: dict[str, Any] = {}
    if namespace is not None:
        ns.update(namespace)
    else:
        # Check IPython interactive namespace if running inside Databricks/Jupyter
        try:
            import IPython  # type: ignore[import-not-found]

            ip = IPython.get_ipython()
            if ip is not None and isinstance(getattr(ip, "user_ns", None), dict):
                ns.update(ip.user_ns)
        except Exception:
            pass
        # Also inspect caller frame globals as fallback
        frame = inspect.currentframe()
        try:
            caller = frame.f_back if frame else None
            if caller is not None:
                for key in ("dbutils", "spark", "displayHTML"):
                    if key not in ns and key in caller.f_globals:
                        ns[key] = caller.f_globals[key]
        finally:
            del frame

    dbutils = ns.get("dbutils")
    spark = ns.get("spark")
    display_html = ns.get("displayHTML")

    workspace_url = ""
    api_token = ""
    user_name = ""
    in_dbx = bool(os.environ.get("DATABRICKS_RUNTIME_VERSION")) or dbutils is not None

    if dbutils is not None:
        try:
            ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
            url_opt = ctx.apiUrl()
            tok_opt = ctx.apiToken()
            usr_opt = ctx.userName()
            workspace_url = str(url_opt.get() if hasattr(url_opt, "get") else url_opt or "").rstrip("/")
            api_token = str(tok_opt.get() if hasattr(tok_opt, "get") else tok_opt or "")
            user_name = str(usr_opt.get() if hasattr(usr_opt, "get") else usr_opt or "")
            in_dbx = True
        except Exception:
            pass

    if not user_name:
        user_name = os.environ.get("USER") or os.environ.get("USERNAME") or "anonymous"

    return DatabricksNotebookContext(
        in_databricks=in_dbx,
        workspace_url=workspace_url,
        api_token=api_token,
        user_name=user_name,
        has_spark=spark is not None,
        has_display_html=callable(display_html),
        display_html_fn=display_html if callable(display_html) else None,
    )


def _run_coro_sync(coro: Coroutine[Any, Any, _T]) -> _T:
    """Run an async coroutine safely even inside an active Jupyter/Databricks event loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def parse_user_table_mapping(
    spec: str | Path | dict[str, str] | list[str] | None,
) -> dict[str, str]:
    """Parse user-supplied custom table mappings from inline `k=v` pairs, JSON, or a `.yaml`/`.json`/`.csv` file."""
    if spec is None:
        return {}
    if isinstance(spec, dict):
        return {str(k).strip().lower(): str(v).strip() for k, v in spec.items() if str(k).strip() and str(v).strip()}
    if isinstance(spec, list):
        merged: dict[str, str] = {}
        for item in spec:
            merged.update(parse_user_table_mapping(item))
        return merged

    raw = str(spec).strip()
    if not raw:
        return {}

    # 1. File path (.yaml, .yml, .json, .csv)
    if "\n" not in raw and len(raw) < 260 and Path(raw).is_file():
        p = Path(raw)
        suf = p.suffix.lower()
        if suf == ".csv":
            out: dict[str, str] = {}
            with p.open("r", encoding="utf-8-sig", newline="") as fh:
                reader = csv.DictReader(fh)
                for row in reader:
                    norm = {str(k).strip().lower(): str(v or "").strip() for k, v in row.items()}
                    leg = norm.get("legacy_table") or norm.get("legacy") or norm.get("sas_table") or norm.get("source") or ""
                    uc = norm.get("uc_table") or norm.get("databricks_table") or norm.get("target") or norm.get("databricks") or ""
                    if leg and uc:
                        out[leg.lower()] = uc
            return out
        if suf == ".json":
            loaded = json.loads(p.read_text(encoding="utf-8-sig"))
            return parse_user_table_mapping(loaded if isinstance(loaded, dict) else {})
        loaded_yaml = yaml.safe_load(p.read_text(encoding="utf-8-sig")) or {}
        if isinstance(loaded_yaml, dict):
            nested = loaded_yaml.get("table_mapping")
            return parse_user_table_mapping(nested if isinstance(nested, dict) else loaded_yaml)
        return {}

    # 2. Inline JSON object
    if raw.startswith("{") and raw.endswith("}"):
        parsed_json = json.loads(raw)
        if isinstance(parsed_json, dict):
            return parse_user_table_mapping(parsed_json)

    # 3. Inline `legacy.tbl=catalog.schema.uc_tbl` pairs separated by comma, semicolon, or newline
    result: dict[str, str] = {}
    for token in re.split(r"[,;\n]+", raw):
        part = token.strip()
        if not part or "=" not in part:
            continue
        left, right = part.split("=", 1)
        if left.strip() and right.strip():
            result[left.strip().lower()] = right.strip()
    return result


def resolve_uc_tables_readonly(
    legacy_tables: list[str],
    *,
    central_state_db: Path | None = None,
    sources_yaml: Path | None = None,
    table_mapping: dict[str, str] | None = None,
) -> tuple[dict[str, str], list[str]]:
    """Resolve legacy SAS table references against central read-only UC registries.

    Priority:
      1. Explicit `table_mapping` overrides
      2. Central `StateStore` (`table_registry` -> `root_sources`, read-only)
      3. Declarative `sources.yaml` Wave -1 overlay
    """
    resolved: dict[str, str] = {}
    unresolved: list[str] = []

    explicit = {k.strip().lower(): v.strip() for k, v in (table_mapping or {}).items() if v.strip()}

    # Index central StateStore (read-only lookup)
    reg_by_full: dict[str, str] = {}
    reg_by_short: dict[str, str] = {}
    if central_state_db is not None and Path(central_state_db).exists():
        store = StateStore(Path(central_state_db))
        for entry in store.list_table_entries():
            target = (
                entry.databricks_target_table
                if entry.state in (TableCutoverState.PARITY_CERTIFIED, TableCutoverState.CUTOVER_ACTIVE)
                else (entry.routing_view_name or entry.sas_hydrated_table or entry.databricks_target_table)
            )
            if target:
                norm = entry.legacy_name.strip().lower()
                reg_by_full[norm] = target
                reg_by_short[norm.split(".")[-1]] = target
        for rs in store.list_root_sources():
            target = ""
            if rs.acquisition_state == RootAcquisitionState.ALREADY_IN_DATABRICKS:
                target = rs.databricks_bronze_table
            elif rs.acquisition_state == RootAcquisitionState.BRIDGE_VIA_SAS_HYDRATED:
                target = rs.sas_hydrated_table
            if target:
                for key in (rs.source_id.lower(), rs.legacy_ref.lower(), rs.legacy_ref.lower().split(".")[-1]):
                    if key:
                        reg_by_full.setdefault(key, target)
                        reg_by_short.setdefault(key.split(".")[-1], target)

    # Index sources.yaml overlay
    if sources_yaml is not None and Path(sources_yaml).exists():
        ov = load_sources_overlay(Path(sources_yaml))
        for spec in ov.sources:
            target = (
                spec.databricks_bronze_table
                if spec.acquisition_state == RootAcquisitionState.ALREADY_IN_DATABRICKS
                else spec.sas_hydrated_table
            )
            if target:
                for key in (spec.source_id.lower(), spec.legacy_ref.lower()):
                    if key:
                        reg_by_full.setdefault(key, target)
                        reg_by_short.setdefault(key.split(".")[-1], target)

    seen: set[str] = set()
    for raw_ref in legacy_tables:
        norm = raw_ref.strip().lower()
        if not norm or norm in seen or norm.startswith(("work.", "dictionary.", "sashelp.")):
            continue
        seen.add(norm)
        short = norm.split(".")[-1]
        bound = (
            explicit.get(norm)
            or explicit.get(short)
            or reg_by_full.get(norm)
            or reg_by_short.get(short)
        )
        if bound:
            resolved[norm] = bound
        else:
            unresolved.append(norm)

    return resolved, unresolved


def apply_uc_table_bindings(python_code: str, resolved_uc_tables: dict[str, str]) -> str:
    """Rewrite default `spark.table(f'{catalog}.<schema>.<short>')` refs to governed UC tables."""
    if not resolved_uc_tables:
        return python_code

    by_short = {k.split(".")[-1].lower(): v for k, v in resolved_uc_tables.items()}
    updated = python_code
    for short, uc_fqn in by_short.items():
        # Match spark.table(f'{catalog}.anything.<short>') or spark.table(f"{catalog}.anything.<short>")
        pattern = re.compile(
            rf"""spark\.table\(\s*f?(['"])(?:\{{catalog\}}\.)?[A-Za-z0-9_]+\.{re.escape(short)}\1\s*\)""",
            flags=re.IGNORECASE,
        )
        updated = pattern.sub(f"spark.table({uc_fqn!r})", updated)
        # Also replace FROM {catalog}.<schema>.<short> inside Spark SQL strings
        sql_pattern = re.compile(
            rf"""\b(FROM|JOIN)\s+\{{catalog\}}\.[A-Za-z0-9_]+\.{re.escape(short)}\b""",
            flags=re.IGNORECASE,
        )
        updated = sql_pattern.sub(rf"\1 {uc_fqn}", updated)
    return updated


def build_self_service_receipt(
    *,
    sas_code: str,
    result: NotebookConversionResult,
    user_id: str = "anonymous",
) -> SelfServiceReceipt:
    """Create a strictly metadata-only governance receipt (ZERO source or generated code)."""
    digest = hashlib.sha256(sas_code.encode("utf-8")).hexdigest()
    avg_score = (
        round(
            sum(c.overall_score for c in result.parity_certificates) / len(result.parity_certificates),
            6,
        )
        if result.parity_certificates
        else None
    )
    return SelfServiceReceipt(
        receipt_id=f"rcpt_{uuid.uuid4().hex[:12]}",
        user_id=user_id or "anonymous",
        source_name=result.source_name,
        source_kind=result.source_kind,
        source_hash_sha256=digest,
        legacy_tables_read=list(result.legacy_tables_read),
        legacy_tables_written=list(result.legacy_tables_written),
        resolved_uc_tables=dict(result.resolved_uc_tables),
        compiled_deterministically=result.compiled_deterministically,
        llm_provider_used=result.llm_provider_used,
        parity_passed=result.parity_passed,
        parity_score=avg_score,
        hazard_codes=sorted({h.code for h in result.hazards}),
    )


def publish_self_service_receipt(receipt: SelfServiceReceipt, destination: Path) -> Path:
    """Persist a metadata-only `SelfServiceReceipt` to SQLite `StateStore` or an append-only `.jsonl` file."""
    dest = Path(destination)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.suffix.lower() == ".jsonl":
        with dest.open("a", encoding="utf-8") as fh:
            fh.write(receipt.model_dump_json() + "\n")
        return dest
    store = StateStore(dest)
    store.save_self_service_receipt(receipt)
    return dest


def _build_scaffold_python(
    unit: MigrationUnit,
    catalog: str,
    schema: str,
    *,
    module_contract: str = "dual_mode",
    scratch_schema: str | None = None,
) -> str:
    """Safe runnable scaffold emitted when complex SAS runs completely offline without an LLM."""
    eff_schema = scratch_schema or schema
    if module_contract == "spark_only":
        tables_dict = {inp: f"{catalog}.{schema}.{inp.split('.')[-1].lower()}" for inp in unit.inputs_read}
        outputs_list = [
            (f"WORK.{o.split('.')[-1].upper()}" if ("." not in o or o.lower().startswith("work.")) else o.split(".")[-1].lower())
            for o in unit.outputs_written
        ]
        return "\n".join(
            [
                f'"""Spark-only self-service scaffold for `{unit.source_path}` (configure an explicit LLM backend for full transpilation)."""',
                "",
                "from __future__ import annotations",
                "",
                "from typing import Any",
                "",
                f"TABLES: dict[str, str] = {tables_dict!r}",
                f"OUTPUTS: list[str] = {outputs_list!r}",
                "PARAMS: dict[str, Any] = {}",
                f"UNSUPPORTED: list[str] = {[h.code for h in unit.hazards]!r}",
                "",
                "def run_databricks(",
                "    spark: Any,",
                f"    catalog: str = {catalog!r},",
                f"    schema: str = {eff_schema!r},",
                "    tables: dict[str, str] | None = None,",
                "    outputs: list[str] | None = None,",
                "    params: dict[str, Any] | None = None,",
                ") -> dict[str, Any]:",
                "    del spark, catalog, schema, tables, outputs, params",
                f"    raise NotImplementedError('Complex SAS requires an explicitly configured LLM backend to complete transpilation for {unit.source_path}.')",
                "",
            ]
        )
    return "\n".join(
        [
            f'"""Self-Service scaffold for `{unit.source_path}` (configure an explicit LLM backend for full transpilation)."""',
            "",
            "from __future__ import annotations",
            "",
            "from pathlib import Path",
            "from typing import Any",
            "",
            f"def run_databricks(spark: Any, catalog: str = {catalog!r}, schema: str = {eff_schema!r}) -> None:",
            f"    # Detected inputs: {unit.inputs_read!r}",
            f"    # Detected outputs: {unit.outputs_written!r}",
            f"    # Detected hazards: {[h.code for h in unit.hazards]!r}",
            f"    raise NotImplementedError('Complex SAS requires an explicitly configured LLM backend to complete transpilation for {unit.source_path} in {catalog}.{eff_schema}.')",
            "",
            "def run_local(inputs_dir: Path, outputs_dir: Path) -> dict[str, Path]:",
            "    del inputs_dir, outputs_dir",
            "    return {}",
            "",
        ]
    )


class SelfServiceSession:
    """Ergonomic, privacy-first self-service converter for Databricks notebooks & local Python."""

    def __init__(
        self,
        *,
        catalog: str = "main",
        schema: str = "default",
        scratch_schema: str | None = None,
        output_prefix: str = "",
        module_contract: str = "dual_mode",
        central_state_db: Path | None = None,
        sources_yaml: Path | None = None,
        table_mapping: dict[str, str] | None = None,
        llm_backend: AgentBackend | None = None,
        fmapi_endpoint: str | None = None,
        publish_receipt_to: Path | None = None,
        user_id: str | None = None,
        notebook_format: str = "databricks_py",
        auto_display: bool = True,
        allow_llm: bool = True,
        namespace: dict[str, Any] | None = None,
    ) -> None:
        self.catalog = catalog
        self.schema = schema
        self.scratch_schema = scratch_schema
        self.output_prefix = output_prefix
        self.module_contract = module_contract
        self.central_state_db = Path(central_state_db) if central_state_db else None
        self.sources_yaml = Path(sources_yaml) if sources_yaml else None
        self.table_mapping = dict(table_mapping or {})
        self.llm_backend = llm_backend
        self.fmapi_endpoint = fmapi_endpoint
        self.publish_receipt_to = Path(publish_receipt_to) if publish_receipt_to else None
        self.notebook_format = notebook_format
        self.auto_display = auto_display
        self.allow_llm = allow_llm
        self.context = detect_databricks_notebook_context(namespace=namespace)
        self.user_id = user_id or self.context.user_name or "anonymous"
        self._sas_plugin = SASSourcePlugin()
        self._precompiler = SASDeterministicPrecompiler(
            catalog=catalog,
            default_schema=schema,
            scratch_schema=scratch_schema,
            output_prefix=output_prefix,
            module_contract=module_contract,
        )

    def _resolve_backend(self) -> tuple[AgentBackend | None, str]:
        from stratashift.security import is_offline_only_enforced

        if not self.allow_llm or is_offline_only_enforced():
            return None, "none"
        if self.llm_backend is not None:
            return self.llm_backend, type(self.llm_backend).__name__

        # Require EXPLICIT fmapi_endpoint configuration — NEVER silently fall back to
        # Databricks Model Serving just because DATABRICKS_HOST/DATABRICKS_TOKEN exist.
        if self.fmapi_endpoint:
            host = (self.context.workspace_url or os.environ.get("DATABRICKS_HOST", "")).rstrip("/")
            token = self.context.api_token or os.environ.get("DATABRICKS_TOKEN", "")
            if host and token:
                endpoint = self.fmapi_endpoint
                gw = GatewayConfig(
                    provider="databricks_fmapi",
                    base_url=f"{host}/serving-endpoints",
                    extra_headers={"Authorization": f"Bearer {token}"},
                )
                mcfg = ModelConfig(
                    primary_model=endpoint,
                    worker_model=endpoint,
                    gateway=gw,
                    allow_external_llm=True,
                )
                backend = EnterpriseGatewayBackend(mcfg)
                return backend, f"databricks_fmapi:{endpoint}"
        return None, "none"

    def _run_llm_conversion(
        self,
        *,
        backend: AgentBackend,
        provider_label: str,
        unit: MigrationUnit,
        sas_code: str,
        resolved_uc: dict[str, str],
    ) -> str:
        from stratashift.security import scrub_outbound_text

        safe_sas = scrub_outbound_text(sas_code, redact_pii=True).scrubbed_text
        prompt = (
            f"Convert SAS script `{unit.source_path}` into PySpark (`run_databricks`) + local DuckDB/Python (`run_local`).\n\n"
            f"Target catalog: `{self.catalog}`, schema: `{self.schema}`.\n"
            f"Auto-bound Unity Catalog tables (MUST use these exact FQNs in `run_databricks`):\n"
            f"{json.dumps(resolved_uc, indent=2)}\n\n"
            f"Detected SAS semantic hazards: {[f'{h.code}: {h.mitigation_hint}' for h in unit.hazards]}\n\n"
            f"```sas\n{safe_sas}\n```"
        )
        model_name = (
            self.fmapi_endpoint
            or (provider_label.split(":", 1)[1] if ":" in provider_label else "self-service-llm")
        )
        sys_prompt = (
            _SELF_SERVICE_SPARK_ONLY_PROMPT
            if self.module_contract == "spark_only"
            else _SELF_SERVICE_SYSTEM_PROMPT
        )
        response = _run_coro_sync(
            backend.run_agent(
                model=model_name,
                thinking_level="medium",
                system_instruction=sys_prompt,
                prompt=prompt,
                tools=None,
                max_turns=2,
                context={"role": "self_service_notebook", "unit_id": unit.unit_id},
            )
        )
        try:
            payload = extract_json_payload(response.text)
            code, _ = extract_code_from_payload(payload, fallback_text=response.text)
            return code or extract_code_block(response.text)
        except ValueError:
            return extract_code_block(response.text)

    def convert_sas(
        self,
        sas_code_or_path: str | Path,
        *,
        source_name: str | None = None,
        inline: bool = False,
        inputs_dir: Path | None = None,
        baseline_dir: Path | None = None,
        output_notebook: Path | None = None,
        dataset_keys: dict[str, list[str]] | None = None,
    ) -> NotebookConversionResult:
        """Convert inline SAS code or a `.sas` file into a Databricks notebook + inline parity scorecard."""
        warnings: list[str] = []
        if isinstance(sas_code_or_path, Path):
            is_path = True
        elif inline:
            is_path = False
        else:
            # Never treat inline text (e.g. ".", "..", single-line snippets, directories) as a file path!
            raw_str = str(sas_code_or_path)
            is_path = (
                "\n" not in raw_str
                and "\r" not in raw_str
                and ";" not in raw_str
                and len(raw_str) < 260
                and Path(raw_str).is_file()
            )

        with tempfile.TemporaryDirectory(prefix="stratashift_nb_") as tmp_str:
            tmp_root = Path(tmp_str)
            if is_path:
                src_file = Path(sas_code_or_path)
                sas_code = read_legacy_text(src_file)
                effective_name = source_name or src_file.name
                source_kind = "sas_file"
                discover_root = src_file.parent
                target_file = src_file
            else:
                sas_code = str(sas_code_or_path)
                effective_name = source_name or "inline_snippet.sas"
                if not effective_name.lower().endswith(".sas"):
                    effective_name += ".sas"
                source_kind = "inline_sas"
                discover_root = tmp_root
                safe_fname = re.sub(r"[^A-Za-z0-9_.-]+", "_", Path(effective_name).name).strip("_") or "snippet.sas"
                if not safe_fname.lower().endswith(".sas"):
                    safe_fname += ".sas"
                target_file = tmp_root / safe_fname
                target_file.write_text(sas_code, encoding="utf-8")

            # Discover single unit metadata & hazards via SASSourcePlugin
            unit_dir = tmp_root / "unit_scan"
            unit_dir.mkdir(exist_ok=True)
            safe_scan_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", target_file.name).strip("_") or "unit.sas"
            scan_file = unit_dir / safe_scan_name
            scan_file.write_text(sas_code, encoding="utf-8")
            discovered = self._sas_plugin.discover(unit_dir)
            unit = discovered[0] if discovered else MigrationUnit(
                unit_id=Path(effective_name).stem,
                source_path=effective_name,
                absolute_path=str(scan_file),
            )
            unit.source_path = effective_name
            del discover_root

            # 1. Read-only UC auto-binding against central registries
            resolved_uc, unresolved = resolve_uc_tables_readonly(
                unit.inputs_read,
                central_state_db=self.central_state_db,
                sources_yaml=self.sources_yaml,
                table_mapping=self.table_mapping,
            )

            # 2. Try $0-token deterministic pre-compiler first
            pre = self._precompiler.try_precompile(unit)
            compiled_det = pre.compiled_deterministically
            llm_used = "none"
            patterns = list(pre.patterns_compiled)

            if compiled_det and pre.code.strip():
                py_code = pre.code
            else:
                backend, provider_label = self._resolve_backend()
                if backend is not None:
                    py_code = self._run_llm_conversion(
                        backend=backend,
                        provider_label=provider_label,
                        unit=unit,
                        sas_code=sas_code,
                        resolved_uc=resolved_uc,
                    )
                    llm_used = provider_label
                else:
                    py_code = _build_scaffold_python(
                        unit,
                        self.catalog,
                        self.schema,
                        module_contract=self.module_contract,
                        scratch_schema=self.scratch_schema,
                    )
                    warnings.append(
                        f"Deterministic pre-compiler handed off ({', '.join(pre.unsupported_constructs) or 'complex SAS'}) "
                        "and no explicit LLM backend/fmapi_endpoint is configured; emitted runnable scaffold."
                    )

            # Apply governed UC table bindings into Spark code
            py_code = apply_uc_table_bindings(py_code, resolved_uc)

            # 3. Export Databricks notebook (.py or .ipynb)
            title = f"StrataShift Self-Service: {Path(effective_name).stem}"
            if self.notebook_format == "ipynb":
                nb_source = render_ipynb_json(
                    title=title,
                    source_name=effective_name,
                    python_code=py_code,
                    catalog=self.catalog,
                    schema=self.schema,
                    resolved_uc_tables=resolved_uc,
                    unresolved_tables=unresolved,
                    hazards=unit.hazards,
                    compiled_deterministically=compiled_det,
                    llm_provider_used=llm_used,
                )
            else:
                nb_source = render_databricks_notebook_source(
                    title=title,
                    source_name=effective_name,
                    python_code=py_code,
                    catalog=self.catalog,
                    schema=self.schema,
                    resolved_uc_tables=resolved_uc,
                    unresolved_tables=unresolved,
                    hazards=unit.hazards,
                    compiled_deterministically=compiled_det,
                    llm_provider_used=llm_used,
                )

            nb_path_str = ""
            if output_notebook is not None:
                out_nb = Path(output_notebook)
                out_nb.parent.mkdir(parents=True, exist_ok=True)
                out_nb.write_text(nb_source, encoding="utf-8")
                nb_path_str = str(out_nb)

            # 4. Optional inline parity verification against sample inputs + SAS baseline
            certs: list[ParityCertificate] = []
            parity_passed: bool | None = None
            if inputs_dir is not None and baseline_dir is not None:
                in_path = Path(inputs_dir)
                base_path = Path(baseline_dir)
                if in_path.exists() and base_path.exists():
                    mod_file = tmp_root / "converted_module.py"
                    mod_file.write_text(py_code, encoding="utf-8")
                    cand_dir = tmp_root / "candidate_outputs"
                    cand_dir.mkdir(exist_ok=True)
                    outputs_map, exec_err = _run_local_module(mod_file, in_path, cand_dir)
                    if exec_err is None and outputs_map:
                        engine = ParityEngine(ParityConfig())
                        keys_map = dataset_keys or {}
                        for ds_name, cand_file in sorted(outputs_map.items()):
                            baseline_file = _find_baseline_file(base_path, ds_name)
                            if baseline_file is None:
                                warnings.append(f"No baseline file found in `{base_path}` for output dataset `{ds_name}`.")
                                continue
                            cert = engine.compare_files(
                                unit_id=unit.unit_id,
                                dataset_name=ds_name,
                                legacy_path=baseline_file,
                                target_path=cand_file,
                                key_columns=keys_map.get(ds_name),
                            )
                            certs.append(cert)
                        if certs:
                            parity_passed = all(c.passed for c in certs)
                    else:
                        warnings.append(
                            f"Inline parity execution failed: {exec_err or 'no outputs returned'}"
                        )
                        parity_passed = False

            result = NotebookConversionResult(
                source_name=effective_name,
                source_kind=source_kind,
                compiled_deterministically=compiled_det,
                llm_provider_used=llm_used,
                patterns_compiled=patterns,
                notebook_format=self.notebook_format,
                notebook_path=nb_path_str,
                notebook_source=nb_source,
                python_code=py_code,
                legacy_tables_read=list(unit.inputs_read),
                legacy_tables_written=list(unit.outputs_written),
                resolved_uc_tables=resolved_uc,
                unresolved_tables=unresolved,
                hazards=list(unit.hazards),
                parity_certificates=certs,
                parity_passed=parity_passed,
                warnings=warnings,
            )

            # 5. Strictly opt-in metadata-only governance receipt (ZERO source code)
            if self.publish_receipt_to is not None:
                receipt = build_self_service_receipt(
                    sas_code=sas_code,
                    result=result,
                    user_id=self.user_id,
                )
                publish_self_service_receipt(receipt, self.publish_receipt_to)
                result.receipt = receipt

            # 6. Render interactive HTML card & auto-display in Databricks if enabled
            result.html_card = render_notebook_parity_html(result)
            if self.auto_display and self.context.display_html_fn is not None:
                self.context.display_html_fn(result.html_card)

            return result

    def convert_egp(
        self,
        egp_path: Path,
        *,
        output_dir: Path | None = None,
        inputs_dir: Path | None = None,
        baseline_dir: Path | None = None,
        dataset_keys: dict[str, list[str]] | None = None,
    ) -> list[NotebookConversionResult]:
        """Unpack a SAS Enterprise Guide `.egp` archive and convert every embedded SAS program in order."""
        out_root = Path(output_dir) if output_dir else None
        extracted_sas_dir = (out_root / "extracted_sas") if out_root else None
        extraction = extract_egp(Path(egp_path), output_dir=extracted_sas_dir)

        results: list[NotebookConversionResult] = []
        ext = ".ipynb" if self.notebook_format == "ipynb" else ".py"
        for prog in extraction.programs:
            stem = Path(prog.relative_filename).stem if prog.relative_filename else f"{prog.order_index:02d}_{prog.program_id}"
            nb_out = (out_root / "notebooks" / f"{stem}_notebook{ext}") if out_root else None
            res = self.convert_sas(
                prog.code,
                source_name=f"{extraction.project_name}::{prog.relative_filename or prog.label}",
                inputs_dir=inputs_dir,
                baseline_dir=baseline_dir,
                output_notebook=nb_out,
                dataset_keys=dataset_keys,
            )
            res.source_kind = "egp_project"
            if extraction.warnings:
                res.warnings.extend(extraction.warnings)
            res.html_card = render_notebook_parity_html(res)
            results.append(res)
        return results


def _run_local_module(
    module_path: Path,
    inputs_dir: Path,
    outputs_dir: Path,
) -> tuple[dict[str, Path], str | None]:
    """Load a generated module and execute `run_local(inputs_dir, outputs_dir)` safely."""
    try:
        mod_name = f"stratashift_nb_exec_{uuid.uuid4().hex[:8]}"
        spec = importlib.util.spec_from_file_location(mod_name, str(module_path))
        if spec is None or spec.loader is None:
            return {}, f"Unable to load module spec from {module_path}"
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        fn = getattr(mod, "run_local", None)
        if not callable(fn):
            return {}, "Generated module does not expose `run_local(inputs_dir, outputs_dir)`."
        res = fn(inputs_dir, outputs_dir) or {}
        return {str(k): Path(v) for k, v in res.items()}, None
    except Exception as exc:  # noqa: BLE001
        return {}, f"{type(exc).__name__}: {exc}"


def _find_baseline_file(baseline_dir: Path, dataset_name: str) -> Path | None:
    short = dataset_name.split(".")[-1].lower()
    for ext in (".csv", ".parquet", ".sas7bdat", ".tsv", ".json"):
        for candidate in (baseline_dir / f"{dataset_name}{ext}", baseline_dir / f"{short}{ext}"):
            if candidate.exists():
                return candidate
    for p in sorted(baseline_dir.iterdir()):
        if p.is_file() and p.stem.lower() == short:
            return p
    return None


def convert_sas(
    sas_code_or_path: str | Path,
    *,
    source_name: str | None = None,
    inline: bool = False,
    inputs_dir: Path | None = None,
    baseline_dir: Path | None = None,
    output_notebook: Path | None = None,
    catalog: str = "main",
    schema: str = "default",
    scratch_schema: str | None = None,
    output_prefix: str = "",
    module_contract: str = "dual_mode",
    central_state_db: Path | None = None,
    sources_yaml: Path | None = None,
    table_mapping: dict[str, str] | None = None,
    llm_backend: AgentBackend | None = None,
    fmapi_endpoint: str | None = None,
    publish_receipt_to: Path | None = None,
    user_id: str | None = None,
    notebook_format: str = "databricks_py",
    auto_display: bool = True,
    dataset_keys: dict[str, list[str]] | None = None,
    namespace: dict[str, Any] | None = None,
) -> NotebookConversionResult:
    """One-call self-service conversion for Databricks notebooks & local Python."""
    session = SelfServiceSession(
        catalog=catalog,
        schema=schema,
        scratch_schema=scratch_schema,
        output_prefix=output_prefix,
        module_contract=module_contract,
        central_state_db=central_state_db,
        sources_yaml=sources_yaml,
        table_mapping=table_mapping,
        llm_backend=llm_backend,
        fmapi_endpoint=fmapi_endpoint,
        publish_receipt_to=publish_receipt_to,
        user_id=user_id,
        notebook_format=notebook_format,
        auto_display=auto_display,
        namespace=namespace,
    )
    return session.convert_sas(
        sas_code_or_path,
        source_name=source_name,
        inline=inline,
        inputs_dir=inputs_dir,
        baseline_dir=baseline_dir,
        output_notebook=output_notebook,
        dataset_keys=dataset_keys,
    )


def convert_egp(
    egp_path: Path,
    *,
    output_dir: Path | None = None,
    inputs_dir: Path | None = None,
    baseline_dir: Path | None = None,
    catalog: str = "main",
    schema: str = "default",
    central_state_db: Path | None = None,
    sources_yaml: Path | None = None,
    table_mapping: dict[str, str] | None = None,
    llm_backend: AgentBackend | None = None,
    fmapi_endpoint: str | None = None,
    publish_receipt_to: Path | None = None,
    user_id: str | None = None,
    notebook_format: str = "databricks_py",
    auto_display: bool = True,
    dataset_keys: dict[str, list[str]] | None = None,
    namespace: dict[str, Any] | None = None,
) -> list[NotebookConversionResult]:
    """One-call self-service conversion for a SAS Enterprise Guide (`.egp`) project."""
    session = SelfServiceSession(
        catalog=catalog,
        schema=schema,
        central_state_db=central_state_db,
        sources_yaml=sources_yaml,
        table_mapping=table_mapping,
        llm_backend=llm_backend,
        fmapi_endpoint=fmapi_endpoint,
        publish_receipt_to=publish_receipt_to,
        user_id=user_id,
        notebook_format=notebook_format,
        auto_display=auto_display,
        namespace=namespace,
    )
    return session.convert_egp(
        egp_path,
        output_dir=output_dir,
        inputs_dir=inputs_dir,
        baseline_dir=baseline_dir,
        dataset_keys=dataset_keys,
    )
