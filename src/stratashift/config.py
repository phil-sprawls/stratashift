"""Configuration schema and loader for StrataShift migrations."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


def load_local_env(start_dir: Path | None = None) -> Path | None:
    """Load key=value pairs from the nearest gitignored `.env` into `os.environ` (without overwriting existing vars)."""
    base = (start_dir or Path.cwd()).resolve()
    candidates = [base / ".env", *[p / ".env" for p in base.parents[:3]]]
    for env_path in candidates:
        if not env_path.is_file():
            continue
        for raw_line in env_path.read_text(encoding="utf-8-sig").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key and val:
                os.environ.setdefault(key, val)
        return env_path
    return None


class GatewayConfig(BaseModel):
    """Enterprise AI Gateway connectivity, TLS, auth, and rate-limit settings."""

    provider: Literal[
        "gemini_interactions",
        "anthropic_gateway",
        "openai_gateway",
        "databricks_fmapi",
        "azure_openai",
        "aws_bedrock",
        "vertex_ai",
    ] = Field(
        default="gemini_interactions",
        description=(
            "LLM transport backend: 'gemini_interactions' (Google GenAI SDK), "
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
    auth_header_name: str = Field(
        default="Authorization",
        description="Header used to pass gateway credentials (e.g. 'Authorization' or 'x-api-key').",
    )
    auth_scheme: str = Field(
        default="Bearer",
        description="Prefix before token when using Authorization header (empty string for raw key).",
    )
    token_env: str = Field(
        default="ENTERPRISE_AI_GATEWAY_TOKEN",
        description="Environment variable holding the Enterprise AI Gateway bearer token or API key.",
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
        default=True,
        description="Hard Zero-LLM kill-switch. Set False (or STRATASHIFT_OFFLINE_ONLY=1) to block all outbound LLM calls.",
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
        description="Map SAS missing tokens ('.', '._', '.A'-'.Z', empty string) to NULL.",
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
        default="local_python",
        description=(
            "How migrated artifacts are executed during parity verification: "
            "'pyspark_local' executes `run_databricks(spark)` directly on local PySpark; "
            "'databricks_live' executes against a Databricks workspace; "
            "'local_python'/'local_duckdb' runs `run_local()`."
        ),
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
