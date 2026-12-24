# Changelog

All notable changes to **StrataShift** are documented in this file.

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
