"""Configuration schema and loader for StrataShift migrations."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


def sanitize_secret(value: str | None) -> str:
    """Strip NUL bytes, UTF-8/UTF-16 BOMs, and line breaks from secret values (e.g. Windows UTF-16 pipes)."""
    if not value:
        return ""
    cleaned = (
        value.replace("\x00", "")
        .replace("\ufeff", "")
        .replace("\ufffe", "")
        .replace("\r", "")
        .replace("\n", "")
    )
    return cleaned.strip()


def load_local_env(start_dir: Path | None = None) -> Path | None:
    """Load key=value pairs from an explicit `.env` file or nearest gitignored `.env` (without overwriting existing vars)."""
    base = (start_dir or Path.cwd()).resolve()
    if base.is_file():
        candidates = [base]
    else:
        candidates = [base / ".env", *[p / ".env" for p in base.parents[:3]]]
    for env_path in candidates:
        if not env_path.is_file():
            continue
        raw_bytes = env_path.read_bytes()
        if raw_bytes.startswith((b"\xff\xfe", b"\xfe\xff")) or b"\x00" in raw_bytes[:128]:
            decoded = raw_bytes.decode("utf-16", errors="replace")
        else:
            decoded = raw_bytes.decode("utf-8-sig", errors="replace")
        for raw_line in decoded.splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = sanitize_secret(key)
            val = sanitize_secret(val).strip('"').strip("'")
            if key and val:
                os.environ.setdefault(key, val)
        return env_path
    return None


class GatewayConfig(BaseModel):
    """Enterprise AI Gateway connectivity, TLS, auth, and rate-limit settings."""

    provider: Literal[
        "none",
        "gemini_interactions",
        "anthropic_gateway",
        "openai_gateway",
        "databricks_fmapi",
        "azure_openai",
        "aws_bedrock",
        "vertex_ai",
    ] = Field(
        default="none",
        description=(
            "Explicit LLM transport backend ('none' disables external LLM calls by default until configured): "
            "'gemini_interactions' (Google GenAI SDK), "
            "'anthropic_gateway' (Anthropic Messages API via Enterprise AI Gateway), "
            "'openai_gateway' (OpenAI Chat Completions-compatible Enterprise AI Gateway), "
            "'databricks_fmapi' (in-VPC Databricks Foundation Model API), "
            "'azure_openai' (Azure OpenAI Service deployment), "
            "'aws_bedrock' (AWS Bedrock Converse API via IAM/PrivateLink), or "
            "'vertex_ai' (Google Cloud Vertex AI via ADC / Workload Identity)."
        ),
    )
    azure_api_version: str = Field(
        default="2024-10-21",
        description="API version query parameter for provider='azure_openai'.",
    )
    azure_deployment: str | None = Field(
        default=None,
        description="Optional Azure OpenAI deployment name (defaults to model name or AZURE_OPENAI_DEPLOYMENT).",
    )
    aws_region: str | None = Field(
        default=None,
        description="AWS region for provider='aws_bedrock' (defaults to AWS_REGION / AWS_DEFAULT_REGION).",
    )
    gcp_project: str | None = Field(
        default=None,
        description="GCP project ID for provider='vertex_ai' (defaults to GOOGLE_CLOUD_PROJECT).",
    )
    gcp_location: str = Field(
        default="us-central1",
        description="GCP region for provider='vertex_ai' (defaults to VERTEX_AI_LOCATION or 'us-central1').",
    )
    base_url: str | None = Field(
        default=None,
        description="Enterprise AI Gateway base URL, e.g. 'https://ai-gateway.corp.internal/v1'.",
    )
    url_template: str | None = Field(
        default=None,
        description=(
            "Optional full URL template supporting `{base_url}`, `{model}`, `{deployment}`, and `{endpoint}` "
            "placeholders for corporate gateways that embed the model name in the URL path."
        ),
    )
    auth_header_name: str = Field(
        default="Authorization",
        description="Header used to pass gateway credentials (e.g. 'Authorization', 'x-api-key', or 'Ocp-Apim-Subscription-Key').",
    )
    api_key_header: str | None = Field(
        default=None,
        description="Optional explicit header name override for raw API keys (e.g. 'x-api-key' or 'api-key').",
    )
    auth_scheme: str = Field(
        default="Bearer",
        description="Prefix before token when using Authorization header (empty string for raw key).",
    )
    token_env: str = Field(
        default="ENTERPRISE_AI_GATEWAY_TOKEN",
        description="Environment variable holding the Enterprise AI Gateway bearer token or API key.",
    )
    token_env_pool: list[str] = Field(
        default_factory=list,
        description=(
            "Optional ordered list of key env var names for fast HTTP 429 failover. "
            "On 429, rotates immediately to the next healthy key honoring Retry-After and retires repeatedly throttled keys."
        ),
    )
    max_429_before_retire: int = Field(
        default=3,
        ge=1,
        le=20,
        description="Number of HTTP 429 responses on a pooled key before retiring it for the remainder of the run.",
    )
    stream: bool = Field(
        default=False,
        description="Enable SSE streaming on gateway requests so long generations avoid corporate gateway idle timeouts.",
    )
    prompt_caching: bool = Field(
        default=False,
        description="Opt-in prompt caching (Anthropic `cache_control: ephemeral` on system prompts & tools) to cut token costs.",
    )
    anthropic_version: str = Field(
        default="2023-06-01",
        description="Anthropic API version header when using provider='anthropic_gateway'.",
    )
    ca_bundle_path: str | None = Field(
        default=None,
        description="Path to corporate root CA bundle PEM file for TLS verification.",
    )
    client_cert_path: str | None = Field(
        default=None,
        description="Optional client certificate path (or cert,key) for mTLS gateways.",
    )
    extra_headers: dict[str, str] = Field(
        default_factory=dict,
        description="Additional gateway headers (e.g., X-Cost-Center, X-App-ID, X-Data-Classification).",
    )
    timeout_seconds: float = Field(default=180.0, ge=5.0, le=900.0)
    requests_per_minute: int = Field(
        default=60,
        ge=1,
        le=6000,
        description="Client-side token-bucket rate limit to protect corporate gateway quotas.",
    )
    max_retries: int = Field(default=4, ge=0, le=10)


class ModelConfig(BaseModel):
    """Multi-model orchestration configuration (Gemini 4 Neon/Hydrogen OR Claude Opus 5.5 via Gateway)."""

    primary_model: str = Field(
        default="gemini-4-neon",
        description="Primary orchestrator and escalation model (e.g. 'gemini-4-neon' or 'claude-opus-5-5').",
    )
    primary_thinking_level: Literal["low", "medium", "high", "xhigh"] = Field(
        default="high",
        description="Reasoning depth for primary architectural planning.",
    )
    escalation_thinking_level: Literal["high", "xhigh"] = Field(
        default="xhigh",
        description="Reasoning depth when the primary model resolves escalated parity diffs.",
    )
    worker_model: str = Field(
        default="gemini-4-hydrogen",
        description="Parallel swarm subagent model (e.g. 'gemini-4-hydrogen' or gateway worker model).",
    )
    worker_thinking_level: Literal["low", "medium", "high", "xhigh"] = Field(
        default="medium",
        description="Reasoning depth for parallel subagent workers.",
    )
    max_output_tokens: int = Field(
        default=32768,
        ge=1024,
        le=1048576,
        description="Maximum output tokens per model interaction.",
    )
    api_key_env: str = Field(
        default="GEMINI_API_KEY",
        description="Environment variable holding the Gemini API key (when using gemini_interactions).",
    )
    gateway: GatewayConfig = Field(default_factory=GatewayConfig)
    dry_run: bool = Field(
        default=False,
        description="Run with deterministic local mock LLM backend (no API calls).",
    )
    allow_external_llm: bool = Field(
        default=False,
        description=(
            "Hard Zero-LLM kill-switch. Defaults to False until an explicit `gateway.provider` is configured "
            "(or set False / STRATASHIFT_OFFLINE_ONLY=1 to block all outbound LLM calls)."
        ),
    )
    share_data_samples: bool = Field(
        default=False,
        description=(
            "Privacy mode (default False): when False, NO data values from golden or candidate datasets ever "
            "reach LLM prompts or tools (`inspect_dataset_sample` returns column names & types only; repair prompts "
            "include counts, key column names, and failing column names only — never `sample_diffs`)."
        ),
    )
    dlp_scrub_prompts: bool = Field(
        default=True,
        description="Automatically scrub hardcoded DB passwords, API keys, and credentials before any LLM call.",
    )
    dlp_redact_pii: bool = Field(
        default=True,
        description="Also scrub SSNs, email addresses, and internal RFC-1918 IPv4 addresses before any LLM call.",
    )
    outbound_audit_log: Path | None = Field(
        default=None,
        description="Optional metadata-only JSONL ledger path recording every outbound LLM call (or set STRATASHIFT_AUDIT_LOG).",
    )

    @model_validator(mode="after")
    def _default_allow_external_llm_from_provider(self) -> ModelConfig:
        # Fail closed when no provider is explicitly configured; automatically enable
        # when a concrete provider was explicitly configured unless the caller explicitly set False.
        if "allow_external_llm" not in self.model_fields_set and self.gateway.provider != "none":
            self.allow_external_llm = True
        return self


class SwarmConfig(BaseModel):
    """Concurrency, retry, escalation, and budget controls for the Hydrogen swarm."""

    max_parallel_workers: int = Field(
        default=6,
        ge=1,
        le=64,
        description="Maximum concurrent Hydrogen subagents per wave.",
    )
    max_hydrogen_repair_attempts: int = Field(
        default=3,
        ge=1,
        le=10,
        description="Repair attempts by a Hydrogen worker before escalating to Neon.",
    )
    max_neon_escalations: int = Field(
        default=2,
        ge=0,
        le=5,
        description="Maximum Neon escalation interventions per unit before marking blocked.",
    )
    max_tool_turns_per_agent: int = Field(
        default=12,
        ge=1,
        le=50,
        description="Hard cap on tool-calling turns per single subagent session.",
    )
    fail_fast: bool = Field(
        default=False,
        description="Stop the entire migration if any unit fails parity.",
    )
    deterministic_precompile: bool = Field(
        default=True,
        description="Attempt $0-token deterministic SAS pre-compilation before invoking LLM agents.",
    )
    enable_rule_distillation: bool = Field(
        default=True,
        description="Distill verified repair helpers & invariants into shared/sas_compat.py for later waves.",
    )
    smoke_run_before_verify: bool = Field(
        default=True,
        description=(
            "Pre-flight execute generated modules on 0-row schema-only empty tables before calling the "
            "external verifier, routing syntax/import/column/runtime errors straight back to repair."
        ),
    )


class ParityConfig(BaseModel):
    """Multi-tier parity verification thresholds and normalization rules."""

    float_abs_tol: float = Field(
        default=1e-6,
        ge=0.0,
        description="Absolute numeric tolerance for floating-point parity checks.",
    )
    float_rel_tol: float = Field(
        default=1e-5,
        ge=0.0,
        description="Relative numeric tolerance for floating-point parity checks.",
    )
    trim_trailing_whitespace: bool = Field(
        default=True,
        description="Normalize SAS fixed-width CHAR trailing spaces during comparison.",
    )
    case_insensitive_columns: bool = Field(
        default=True,
        description="Treat SAS case-insensitive column identifiers as equivalent to Spark names.",
    )
    treat_sas_missing_as_null: bool = Field(
        default=True,
        description="Map plain SAS missing token ('.' and blank trailing-trimmed strings) to NULL without collapsing literal 'None'/'null' strings.",
    )
    preserve_special_missings: bool = Field(
        default=True,
        description=(
            "Keep SAS special missing values (._, .A-.Z) distinct from plain '.' (NULL) and from each other "
            "so .A != .B and .A != NULL during parity comparison."
        ),
    )
    max_diff_samples: int = Field(
        default=25,
        ge=1,
        le=500,
        description="Maximum mismatched row samples attached to repair prompts and certificates.",
    )
    allow_row_order_difference: bool = Field(
        default=True,
        description="Match rows by primary/composite key rather than physical row order.",
    )
    required_pass_rate: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Fraction of cells/rows required to pass parity (1.0 = 100% exact within tolerance).",
    )
    engine: Literal["auto", "duckdb", "python"] = Field(
        default="auto",
        description="Local parity execution engine: 'auto' (DuckDB when available, else Python), 'duckdb', or 'python'.",
    )
    comparison_mode: Literal["fixed_decimals", "tolerance"] = Field(
        default="fixed_decimals",
        description=(
            "Numeric comparison mode: 'fixed_decimals' (default — round numerics to `fixed_decimal_places` via "
            "exact Decimal HALF_UP in both Python and DuckDB) or 'tolerance' (float_abs_tol / float_rel_tol)."
        ),
    )
    fixed_decimal_places: int | None = Field(
        default=6,
        ge=0,
        le=12,
        description=(
            "Fixed decimal places for numeric comparison (default 6: catches large-number drift like 12,345,678.90 "
            "vs 12,345,800 while preserving precision for rates/ratios; set to 2 for currency or None with comparison_mode='tolerance')."
        ),
    )
    sas_date_columns: list[str] = Field(
        default_factory=list,
        description="Optional column names to normalize as SAS date day numbers (days since 1960-01-01) in addition to auto-detected SAS metadata.",
    )
    sas_datetime_columns: list[str] = Field(
        default_factory=list,
        description="Optional column names to normalize as SAS datetime seconds (since 1960-01-01T00:00:00) in addition to auto-detected SAS metadata.",
    )
    allow_missing_baseline: bool = Field(
        default=False,
        description="Fail-closed default False: outputs without a golden baseline fail verification unless explicitly opted in.",
    )
    verifier: str = Field(
        default="local",
        description=(
            "Parity verifier implementation: 'local' (built-in ParityVerifier) or '<module>:<factory>' "
            "returning an object implementing the Verifier protocol (`verify(unit, module_code) -> list[ParityCertificate]`)."
        ),
    )


class DatabricksTargetConfig(BaseModel):
    """Databricks Unity Catalog, Delta Lake, and Asset Bundle conventions."""

    catalog: str = Field(default="enterprise_migration")
    bronze_schema: str = Field(default="bronze_raw")
    silver_schema: str = Field(default="silver_curated")
    gold_schema: str = Field(default="gold_analytics")
    preferred_style: Literal["pyspark", "spark_sql", "hybrid"] = Field(default="pyspark")
    bundle_name: str = Field(default="sas_migrated_workflows")
    compute_mode: Literal["serverless", "classic"] = Field(
        default="serverless",
        description="Compute target for emitted Databricks Asset Bundles ('serverless' works on Free Edition & Enterprise Serverless).",
    )
    workspace_host_env: str = Field(default="DATABRICKS_HOST")
    token_env: str = Field(default="DATABRICKS_TOKEN")
    warehouse_id_env: str = Field(default="DATABRICKS_WAREHOUSE_ID")
    execution_mode: Literal["local_python", "local_duckdb", "pyspark_local", "databricks_live"] = Field(
        default="pyspark_local",
        description=(
            "How migrated artifacts are executed during parity verification: "
            "'pyspark_local' (default for Databricks target) executes `run_databricks(spark)` on local PySpark; "
            "'databricks_live' executes against a Databricks workspace; "
            "'local_python'/'local_duckdb' runs optional `run_local()`."
        ),
    )
    module_contract: Literal["dual_mode", "spark_only"] = Field(
        default="dual_mode",
        description=(
            "Generated module contract: 'dual_mode' (run_databricks + optional run_local) or 'spark_only' "
            "(TABLES/OUTPUTS/PARAMS/UNSUPPORTED + run_databricks(spark, catalog, schema, tables, outputs, params) "
            "with scratch-schema isolation, WORK.<MEMBER> temp views, Spark ANSI rules, and NotImplementedError gaps)."
        ),
    )
    scratch_schema: str | None = Field(
        default=None,
        description="Optional scratch schema where precompiled/generated modules write output tables instead of target schema.",
    )
    output_table_prefix: str = Field(
        default="",
        description="Optional prefix prepended to generated output table names (e.g. 'dev_' or 'stg_').",
    )
    preserve_sas_row_order: bool = Field(
        default=True,
        description=(
            "Carry SAS physical row order via `row_order_column` on input tables so order-dependent SAS logic "
            "(MONOTONIC(), FIRST./LAST., NODUPKEY tie-breaks, hash first-row-wins, INOBS=, summation order) "
            "matches SAS deterministically."
        ),
    )
    row_order_column: str = Field(
        default="_sas_row_num",
        description="Monotonic row-order column name used when `preserve_sas_row_order=True` (dropped before final write).",
    )


class MigrationConfig(BaseSettings):
    """Top-level StrataShift migration project configuration."""

    model_config = SettingsConfigDict(
        env_prefix="STRATASHIFT_",
        env_nested_delimiter="__",
        extra="ignore",
    )

    project_name: str = Field(default="enterprise-migration")
    source_platform: str = Field(default="sas")
    target_platform: str = Field(default="databricks")

    source_dir: Path = Field(default=Path("./legacy_source"))
    output_dir: Path = Field(default=Path("./migrated_output"))
    golden_inputs_dir: Path | None = Field(default=None)
    golden_baselines_dir: Path | None = Field(default=None)
    waivers_path: Path | None = Field(
        default=None,
        description="Optional path to parity_waivers.yaml for approved fix-forward divergences.",
    )
    state_db_path: Path = Field(default=Path("./.stratashift/state.db"))

    dataset_keys: dict[str, list[str]] = Field(
        default_factory=dict,
        description="Mapping of output dataset name -> primary/composite key columns for row-level parity.",
    )
    dataset_to_unit: dict[str, str] = Field(
        default_factory=dict,
        description="Optional explicit mapping of baseline dataset name -> migration unit ID.",
    )

    models: ModelConfig = Field(default_factory=ModelConfig)
    swarm: SwarmConfig = Field(default_factory=SwarmConfig)
    parity: ParityConfig = Field(default_factory=ParityConfig)
    databricks: DatabricksTargetConfig = Field(default_factory=DatabricksTargetConfig)

    @classmethod
    def from_yaml(cls, path: Path) -> MigrationConfig:
        """Load migration config from YAML, resolving relative paths against the YAML file."""
        resolved_path = path.resolve()
        raw = yaml.safe_load(resolved_path.read_text(encoding="utf-8")) or {}
        base_dir = resolved_path.parent

        for key in (
            "source_dir",
            "output_dir",
            "golden_inputs_dir",
            "golden_baselines_dir",
            "waivers_path",
            "state_db_path",
        ):
            if raw.get(key):
                candidate = Path(raw[key])
                if not candidate.is_absolute():
                    raw[key] = str((base_dir / candidate).resolve())

        return cls.model_validate(raw)

    def to_yaml(self, path: Path) -> None:
        """Persist configuration to a clean YAML file."""
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = self.model_dump(mode="json")
        path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
