# Changelog

All notable changes to **StrataShift** are documented in this file.

## [0.9.6] - 2026-12-26
**Fail-closed verifier, keyless whole-row & fixed-decimals parity, differing-column repair feedback, SAS date metadata normalization, gateway truncation/stream-error checks, privacy hardening.**

### Fixed & Improved
- **No false passes (`parity/verifier.py`):** Modules producing zero outputs fail (`passed=False, overall_score=0.0`) unless explicitly a `macro_library` with no outputs; outputs without a golden baseline fail closed by default (opt-in `parity.allow_missing_baseline: false`).
- **Keyless whole-row multiset & fixed-decimals comparison (`parity/engine.py`, `parity/duckdb_engine.py`):** Keyless outputs no longer fall back to keying on column 0—they use whole-row multiset reconciliation. Added `parity.comparison_mode: "fixed_decimals"` and `parity.fixed_decimal_places` (Decimal `ROUND_HALF_UP`) to prevent large-number relative-tolerance drift while preserving configurable precision for rates/ratios.
- **Repair feedback names differing columns (`ColumnProfileDiff.mismatched_cells`, `sanitize_certificate_for_prompt`):** Tier-3 cell mismatches propagate back onto `ColumnProfileDiff` (Python & DuckDB) and `failing_column_names` / `failing_columns` so offsetting value swaps never report `failing_columns=[]`.
- **SAS date/datetime metadata normalization (`parity/loaders.py`, `parity/engine.py`):** Captures `pyreadstat` column format metadata (`DATE`, `MMDDYY`, `YYMMDD`, `DATETIME`, etc.) and optional `parity.sas_date_columns` / `sas_datetime_columns`, normalizing dates to SAS day numbers (days since `1960-01-01`) and datetimes to SAS seconds.
- **Gateway truncation & stream error enforcement (`agents/gateway_runtime.py`):** Fails loudly on Anthropic `stop_reason` (`max_tokens`/`refusal`/`model_context_window_exceeded`), OpenAI `finish_reason` (`length`/`content_filter`), Bedrock `stopReason`, SSE `error` events, and premature stream EOF so truncated modules never look complete.
- **Privacy hardening (`parity/verifier.py`, `agents/gateway_runtime.py`, `agents/gemini_runtime.py`):** Redacts raw execution-error text to exception-type-only in privacy mode (`share_data_samples=False`), and applies DLP `scrub_outbound_text` to all tool results before returning them to LLMs.

## [0.9.5] - 2026-12-24
**Privacy-mode repair loop, pluggable verifier, Databricks-first verification, enterprise gateway backend, fixes.**

### Added
- **Privacy mode for repair diagnostics (`models.share_data_samples`, default `false`):** Repair prompts and Neon escalations emit only row/mismatch counts, key column names, schema/type mismatches, and failing column names (zero `sample_diffs` or data values). `inspect_dataset_sample` returns column names and inferred types only, never rows.
- **Pluggable `Verifier` protocol (`parity.verifier: "local" | "<module>:<factory>"`):** Allows regulated enterprises to wire warehouse-native verifiers directly into the Hydrogen/Neon transpile → verify → repair loop.
- **Verify what ships:** `DatabricksTargetConfig.execution_mode` defaults to `"pyspark_local"` so verification executes `run_databricks` by default; `run_local` (DuckDB) is now optional.
- **Enterprise AI Gateway upgrades:** Configurable `url_template` (supporting model names in URL path), `api_key_header` overrides, Anthropic & OpenAI SSE streaming (`stream=True`) to avoid corporate gateway idle timeouts, fast-failover HTTP 429 API key pools (`token_env_pool`, `Retry-After`, automatic retirement via `max_429_before_retire`), and `sanitize_secret()` stripping NUL bytes, UTF-8/UTF-16 BOMs, and line breaks.
- **Spark-only module contract (`databricks.module_contract: "spark_only"`):** Emits `TABLES` / `OUTPUTS` / `PARAMS` / `UNSUPPORTED` plus `run_databricks(spark, catalog, schema, tables, outputs, params)`, writes persistent outputs to a configurable scratch schema only, registers final `WORK` tables as temp views returned as `WORK.<MEMBER>`, enforces Spark ANSI prompt rules (`try_divide`, `try_cast`/`try_to_timestamp`, explicit casts, aliased joins, no `eval`/`exec`), and raises `NotImplementedError` on honest gaps.

### Fixed
- `SelfServiceSession.convert_sas`: never treats short inline strings (such as `"."` or directories) as file paths.
- `SASDeterministicPrecompiler`: added configurable `scratch_schema` and `output_prefix` (`--scratch-schema`, `--output-prefix`) so precompiled outputs do not overwrite shared target schemas.
- `stratashift.cli`: removed import-time `load_local_env()`; `.env` loading is now strictly opt-in via `--env-file`.
- `ModelConfig` & `GatewayConfig`: external LLM calls default to **off** (`provider="none"`, `allow_external_llm=False`) until a provider is explicitly configured.
- `SelfServiceSession`: removed silent fallback to Databricks Model Serving from `DATABRICKS_TOKEN`; requires explicit `fmapi_endpoint` or `llm_backend`.
- `stratashift init-agent`: defaults to a project-only dry-run unified diff preview + Admin Snippet (pass `--apply` to write); enforces hard guards against modifying agent settings or permission files.

## [0.9.4] - 2026-12-24
- Added two-layer probe-adaptive coding-agent onboarding (`stratashift init-agent` & `stratashift_init_agent` MCP tool) for Claude Code, Cursor, GitHub Copilot, and `AGENTS.md` agents.

## [0.9.3] - 2026-12-21
- Published to PyPI via GitHub Actions OIDC Trusted Publishing with PEP 740 provenance attestations.
