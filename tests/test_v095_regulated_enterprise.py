"""Acceptance tests for StrataShift v0.9.5 regulated-enterprise features and fixes.

Covers all 5 features & 6 fixes:
1. Privacy mode (`models.share_data_samples=False` default): zero data values in prompts/tools.
2. Pluggable `Verifier` protocol (`parity.verifier: "<module>:<factory>"`): fail -> repair -> pass.
3. Verify what ships (`run_databricks` default for Databricks target; `run_local` optional).
4. Enterprise gateway upgrades (URL templates, custom headers, SSE streaming, 429 key pool, secret cleanup).
5. Spark-only module contract (`TABLES`/`OUTPUTS`/`PARAMS`/`UNSUPPORTED`, scratch schema, `WORK.<MEMBER>`, ANSI rules, `NotImplementedError`).
6. Fixes: inline `convert_sas(".")`, precompiler prefix/scratch schema, opt-in `--env-file`,
   fail-closed external LLM default, no silent Databricks Model Serving fallback, managed-enterprise `init-agent` dry-run diff + admin snippet.
"""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from stratashift.agent_init import _assert_project_only_path
from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import AgentResponse, create_backend
from stratashift.agents.hydrogen_worker import HydrogenWorker
from stratashift.agents.neon_orchestrator import NeonOrchestrator
from stratashift.agents.tools import WorkspaceToolbelt
from stratashift.cli import app
from stratashift.compat.precompiler import SASDeterministicPrecompiler
from stratashift.config import (
    DatabricksTargetConfig,
    GatewayConfig,
    MigrationConfig,
    ModelConfig,
    ParityConfig,
    SwarmConfig,
    sanitize_secret,
)
from stratashift.models import (
    ArchitectureContract,
    ColumnProfileDiff,
    MigrationUnit,
    ParityCertificate,
    RowDiffSample,
    UnitStatus,
)
from stratashift.notebook.session import SelfServiceSession
from stratashift.parity.verifier import ParityVerifier, Verifier, resolve_verifier
from stratashift.plugins import DAGWavePlanner, registry
from stratashift.state import StateStore

# ---------------------------------------------------------------------------
# 1. Privacy Mode: Zero Data Values in Prompts or Tool Outputs
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_privacy_mode_never_leaks_data_values_into_prompts_or_tools(tmp_path: Path) -> None:
    sentinel_key = "CUST_PII_99887766"
    sentinel_name = "JANE_SECRET_DOE"
    sentinel_legacy_val = "777666555.25"
    sentinel_target_val = "111222333.75"

    src_dir = tmp_path / "src"
    out_dir = tmp_path / "out"
    in_dir = tmp_path / "inputs"
    base_dir = tmp_path / "baselines"
    for d in (src_dir, out_dir, in_dir, base_dir):
        d.mkdir(parents=True, exist_ok=True)

    sas_file = src_dir / "score_acct.sas"
    sas_file.write_text("data out.scored; set raw.accounts; run;\n", encoding="utf-8")

    (in_dir / "accounts.csv").write_text(
        f"account_id,customer_name,balance\n{sentinel_key},{sentinel_name},{sentinel_legacy_val}\n",
        encoding="utf-8",
    )
    (base_dir / "scored.csv").write_text(
        f"account_id,customer_name,balance\n{sentinel_key},{sentinel_name},{sentinel_legacy_val}\n",
        encoding="utf-8",
    )

    cfg = MigrationConfig(
        source_dir=src_dir,
        output_dir=out_dir,
        golden_inputs_dir=in_dir,
        golden_baselines_dir=base_dir,
        state_db_path=tmp_path / "state.db",
        dataset_keys={"scored": ["account_id"]},
        models=ModelConfig(dry_run=True),
        swarm=SwarmConfig(max_hydrogen_repair_attempts=2, deterministic_precompile=False),
    )
    assert cfg.models.share_data_samples is False

    # Check toolbelt inspect_dataset_sample returns schema/types ONLY, zero row values
    toolbelt = WorkspaceToolbelt(
        source_dir=src_dir,
        output_dir=out_dir,
        golden_inputs_dir=in_dir,
        golden_baselines_dir=base_dir,
        share_data_samples=cfg.models.share_data_samples,
    )
    sample_out = toolbelt.inspect_dataset_sample("raw.accounts", kind="input")
    sample_json = json.dumps(sample_out)
    assert sample_out["privacy_mode"] is True
    assert "sample_rows" not in sample_out
    assert [c["name"] for c in sample_out["columns"]] == ["account_id", "customer_name", "balance"]
    for secret in (sentinel_key, sentinel_name, sentinel_legacy_val):
        assert secret not in sample_json

    # Capture every prompt sent to the backend across transpile -> fail -> repair
    captured_prompts: list[str] = []

    class _CapturingBackend:
        async def run_agent(
            self,
            *,
            model: str,
            thinking_level: str,
            system_instruction: str,
            prompt: str,
            tools: Any = None,
            max_turns: int = 12,
            context: Any = None,
        ) -> AgentResponse:
            del thinking_level, tools, max_turns, context
            captured_prompts.append(system_instruction + "\n" + prompt)
            payload = {
                "code": "def run_databricks(spark, catalog='main'):\n    return None\n",
                "test_code": "",
                "translation_notes": ["ok"],
                "hazards_addressed": [],
            }
            return AgentResponse(text=json.dumps(payload), model=model)

    call_count = 0

    async def _failing_then_passing_verify(unit: MigrationUnit, _art: Any) -> list[ParityCertificate]:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return [
                ParityCertificate(
                    certificate_id="cert_priv_1",
                    unit_id=unit.unit_id,
                    dataset_name="scored",
                    passed=False,
                    overall_score=0.5,
                    legacy_row_count=1,
                    target_row_count=1,
                    mismatched_cell_count=1,
                    diagnostic_summary=f"Mismatch on {sentinel_key}: {sentinel_legacy_val} != {sentinel_target_val}",
                    column_diffs=[
                        ColumnProfileDiff(
                            column="balance",
                            legacy_dtype="double",
                            target_dtype="double",
                            dtype_compatible=True,
                            legacy_nulls=0,
                            target_nulls=0,
                            legacy_min=sentinel_legacy_val,
                            target_min=sentinel_target_val,
                            legacy_max=sentinel_legacy_val,
                            target_max=sentinel_target_val,
                            passed=False,
                        )
                    ],
                    diff_samples=[
                        RowDiffSample(
                            key_values={"account_id": sentinel_key},
                            diff_kind="value_mismatch",
                            column="balance",
                            legacy_value=sentinel_legacy_val,
                            target_value=sentinel_target_val,
                        )
                    ],
                )
            ]
        return [
            ParityCertificate(
                certificate_id="cert_priv_2",
                unit_id=unit.unit_id,
                dataset_name="scored",
                passed=True,
                overall_score=1.0,
            )
        ]

    unit = MigrationUnit(
        unit_id="score_acct",
        source_path="score_acct.sas",
        absolute_path=str(sas_file),
        inputs_read=["raw.accounts"],
        outputs_written=["out.scored"],
    )
    contract = ArchitectureContract(target_platform="databricks")
    state = StateStore(cfg.state_db_path)
    worker = HydrogenWorker(
        config=cfg,
        backend=_CapturingBackend(),
        state=state,
        toolbelt=toolbelt,
        verify_unit=_failing_then_passing_verify,
    )
    outcome = await worker.execute_unit(unit, contract)
    assert outcome.status == UnitStatus.PARITY_VERIFIED
    assert len(captured_prompts) == 2

    repair_prompt = captured_prompts[1]
    assert "sample_diffs" not in repair_prompt
    assert '"balance"' in repair_prompt
    assert '"account_id"' in repair_prompt
    for secret in (sentinel_key, sentinel_name, sentinel_legacy_val, sentinel_target_val):
        assert secret not in repair_prompt


# ---------------------------------------------------------------------------
# 2. Pluggable Verifier Protocol (`parity.verifier: "<module>:<factory>"`)
# ---------------------------------------------------------------------------


class _FakePluggableVerifier:
    """Fake external verifier driving a unit through fail -> repair -> pass."""

    def __init__(self, config: MigrationConfig) -> None:
        self.config = config
        self.calls: list[tuple[str, str]] = []

    def verify(self, unit: MigrationUnit, module_code: str) -> list[ParityCertificate]:
        self.calls.append((unit.unit_id, module_code))
        if "FIXED_MARKER" in module_code:
            return [
                ParityCertificate(
                    certificate_id=f"plug_pass_{len(self.calls)}",
                    unit_id=unit.unit_id,
                    dataset_name="out_tbl",
                    passed=True,
                    overall_score=1.0,
                    legacy_row_count=10,
                    target_row_count=10,
                    diagnostic_summary="Warehouse verifier: 10/10 rows matched.",
                )
            ]
        return [
            ParityCertificate(
                certificate_id=f"plug_fail_{len(self.calls)}",
                unit_id=unit.unit_id,
                dataset_name="out_tbl",
                passed=False,
                overall_score=0.8,
                legacy_row_count=10,
                target_row_count=10,
                mismatched_cell_count=2,
                column_diffs=[
                    ColumnProfileDiff(
                        column="net_amt",
                        legacy_dtype="double",
                        target_dtype="double",
                        dtype_compatible=True,
                        legacy_nulls=0,
                        target_nulls=0,
                        passed=False,
                    )
                ],
                diagnostic_summary="Warehouse verifier: 2 mismatches on net_amt.",
            )
        ]


def make_fake_verifier(config: MigrationConfig) -> Verifier:
    return _FakePluggableVerifier(config)


@pytest.mark.asyncio
async def test_pluggable_verifier_drives_fail_repair_pass(tmp_path: Path) -> None:
    src_dir = tmp_path / "sas"
    src_dir.mkdir()
    (src_dir / "calc.sas").write_text(
        "data out.out_tbl; set raw.in_tbl; retain run_tot 0; run_tot + amt; run;\n",
        encoding="utf-8",
    )

    cfg = MigrationConfig(
        project_name="pluggable-test",
        source_dir=src_dir,
        output_dir=tmp_path / "migrated",
        state_db_path=tmp_path / "state.db",
        models=ModelConfig(dry_run=True),
        parity=ParityConfig(verifier=f"{__name__}:make_fake_verifier"),
        swarm=SwarmConfig(max_hydrogen_repair_attempts=2, deterministic_precompile=False),
    )

    resolved = resolve_verifier(cfg)
    assert isinstance(resolved, Verifier)

    class _RepairingBackend:
        def __init__(self) -> None:
            self.unit_attempts = 0

        async def run_agent(
            self,
            *,
            model: str,
            thinking_level: str,
            system_instruction: str,
            prompt: str,
            tools: Any = None,
            max_turns: int = 12,
            context: Any = None,
        ) -> AgentResponse:
            del thinking_level, system_instruction, prompt, tools, max_turns
            role = (context or {}).get("role", "")
            if role == "neon_architecture_contract":
                return AgentResponse(
                    text=json.dumps(
                        {
                            "naming_conventions": {"catalog": "main"},
                            "shared_utilities_module": "shared/sas_compat.py",
                            "shared_utilities_code": "# shared\n",
                            "semantic_rules": ["Preserve SAS RETAIN semantics."],
                            "table_mapping": {"out.out_tbl": "main.silver.out_tbl"},
                            "wave_notes": {},
                        }
                    ),
                    model=model,
                )
            self.unit_attempts += 1
            marker = "# FIXED_MARKER\n" if self.unit_attempts >= 2 else "# BUGGY_V1\n"
            code = f"{marker}def run_databricks(spark, catalog='main'):\n    return None\n"
            return AgentResponse(
                text=json.dumps({"code": code, "test_code": "", "translation_notes": [], "hazards_addressed": []}),
                model=model,
            )

    units = registry.get_source("sas").discover(src_dir)
    plan = DAGWavePlanner().build_plan(
        project_name=cfg.project_name,
        source_platform="sas",
        target_platform="databricks",
        units=units,
    )
    orch = NeonOrchestrator(
        config=cfg,
        source_plugin=registry.get_source("sas"),
        target_plugin=registry.get_target("databricks"),
        backend=_RepairingBackend(),
        state=StateStore(cfg.state_db_path),
    )
    metrics = await orch.run_migration(plan)
    assert metrics.units_verified == 1
    assert metrics.units_failed == 0
    assert metrics.units_repaired_by_hydrogen == 1


# ---------------------------------------------------------------------------
# 3. Verify What Ships (`run_databricks` default; `run_local` optional)
# ---------------------------------------------------------------------------


def test_databricks_defaults_to_run_databricks_without_requiring_run_local(tmp_path: Path) -> None:
    assert DatabricksTargetConfig().execution_mode == "pyspark_local"

    cfg = MigrationConfig(
        source_dir=tmp_path,
        output_dir=tmp_path / "out",
        golden_inputs_dir=tmp_path / "in",
        golden_baselines_dir=tmp_path / "base",
        state_db_path=tmp_path / "state.db",
    )
    (tmp_path / "in").mkdir()
    (tmp_path / "base").mkdir()
    (tmp_path / "in" / "src_tbl.csv").write_text("id,val\n1,10\n", encoding="utf-8")
    (tmp_path / "base" / "dst_tbl.csv").write_text("id,val\n1,10\n", encoding="utf-8")

    # Module exposes ONLY run_databricks (NO run_local!)
    mod_code = (
        "TABLES = {'raw.src_tbl': 'enterprise_migration.silver_curated.src_tbl'}\n"
        "OUTPUTS = ['dst_tbl']\n"
        "PARAMS = {}\n"
        "UNSUPPORTED = []\n"
        "def run_databricks(spark, catalog, schema, tables=None, outputs=None, params=None):\n"
        "    df = spark.table(f'{catalog}.silver_curated.src_tbl')\n"
        "    df.write.mode('overwrite').format('delta').saveAsTable(f'{catalog}.{schema}.dst_tbl')\n"
        "    return {}\n"
    )

    class _FakeDF:
        def __init__(self, cols: list[str], rows: list[dict[str, Any]]) -> None:
            self.columns = cols
            self._rows = rows

        def collect(self) -> list[dict[str, Any]]:
            return self._rows

    class _FakeSpark:
        def createDataFrame(self, rows: list[dict[str, Any]]) -> _FakeDF:  # noqa: N802
            cols = list(rows[0].keys()) if rows else []
            return _FakeDF(cols, rows)

    verifier = ParityVerifier(config=cfg, spark_session=_FakeSpark())
    unit = MigrationUnit(unit_id="spark_only_job", source_path="j.sas", absolute_path=str(tmp_path / "j.sas"))
    certs = verifier.verify(unit, mod_code)
    assert len(certs) == 1
    assert certs[0].passed is True

    # Hydrogen default prompt for Databricks no longer requires run_local
    worker = HydrogenWorker(
        config=cfg,
        backend=None,  # type: ignore[arg-type]
        state=StateStore(cfg.state_db_path),
        toolbelt=WorkspaceToolbelt(source_dir=tmp_path, output_dir=tmp_path / "out"),
        verify_unit=None,  # type: ignore[arg-type]
    )
    sys_prompt = worker._system_prompt()
    assert "run_databricks" in sys_prompt
    assert "BOTH:" not in sys_prompt


# ---------------------------------------------------------------------------
# 4. Enterprise Gateway Backend Upgrades (URL Template, SSE Stream, 429 Key Pool, Secret Cleanup)
# ---------------------------------------------------------------------------


def test_secret_cleanup_strips_utf16_nul_bom_and_newlines() -> None:
    dirty = "\ufeffs\x00k\x00-\x00a\x00n\x00t\x00-\x001\x002\x003\x00\r\n"
    assert sanitize_secret(dirty) == "sk-ant-123"


@pytest.mark.asyncio
async def test_gateway_url_template_headers_streaming_and_429_key_pool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GW_KEY_1", "\ufeffkey1\r\n")
    monkeypatch.setenv("GW_KEY_2", "key2\n")

    seen_calls: list[tuple[str, dict[str, str], dict[str, Any], bool]] = []

    class _FakeResp:
        def __init__(
            self,
            status_code: int,
            *,
            headers: dict[str, str] | None = None,
            sse_lines: list[str] | None = None,
        ) -> None:
            self.status_code = status_code
            self.headers = headers or {}
            self._sse_lines = sse_lines or []

        def raise_for_status(self) -> None:
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

        def iter_lines(self, decode_unicode: bool = True) -> Any:
            del decode_unicode
            return iter(self._sse_lines)

    sse_success_lines = [
        'event: message_start',
        'data: {"type":"message_start","message":{"id":"msg_stream_1","usage":{"input_tokens":42}}}',
        'event: content_block_start',
        'data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}',
        'event: content_block_delta',
        'data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello "}}',
        'event: content_block_delta',
        'data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"world"}}',
        'event: message_delta',
        'data: {"type":"message_delta","usage":{"output_tokens":17}}',
        'event: message_stop',
        'data: {"type":"message_stop"}',
    ]

    class _FakeSession:
        def __init__(self) -> None:
            self._k1_hits = 0

        def post(self, url: str, **kwargs: Any) -> _FakeResp:
            hdrs = dict(kwargs.get("headers") or {})
            payload = dict(kwargs.get("json") or {})
            is_stream = bool(kwargs.get("stream", False))
            seen_calls.append((url, hdrs, payload, is_stream))
            if hdrs.get("Ocp-Apim-Subscription-Key") == "key1":
                self._k1_hits += 1
                return _FakeResp(429, headers={"Retry-After": "0"})
            return _FakeResp(200, sse_lines=sse_success_lines)

    cfg = ModelConfig(
        primary_model="claude-sonnet-4-5",
        worker_model="claude-sonnet-4-5",
        gateway=GatewayConfig(
            provider="anthropic_gateway",
            url_template="https://apim.corp.internal/anthropic/models/{model}/messages",
            api_key_header="Ocp-Apim-Subscription-Key",
            token_env_pool=["GW_KEY_1", "GW_KEY_2"],
            max_429_before_retire=1,
            stream=True,
            requests_per_minute=6000,
        ),
    )
    backend = EnterpriseGatewayBackend(cfg, session=_FakeSession())  # type: ignore[arg-type]

    # Call 1: key1 hits 429 -> immediately retired & fails fast to key2 -> streamed SSE succeeds
    r1 = await backend.run_agent(
        model="claude-sonnet-4-5",
        thinking_level="low",
        system_instruction="sys",
        prompt="hi",
    )
    assert r1.text == "hello world"
    assert r1.input_tokens == 42
    assert r1.output_tokens == 17
    assert seen_calls[0][0] == "https://apim.corp.internal/anthropic/models/claude-sonnet-4-5/messages"
    assert seen_calls[0][1]["Ocp-Apim-Subscription-Key"] == "key1"
    assert seen_calls[1][1]["Ocp-Apim-Subscription-Key"] == "key2"
    assert seen_calls[1][2]["stream"] is True
    assert seen_calls[1][3] is True

    # Call 2: key1 is retired for the run, so key2 is used directly on first attempt
    r2 = await backend.run_agent(
        model="claude-sonnet-4-5",
        thinking_level="low",
        system_instruction="sys",
        prompt="second",
    )
    assert r2.text == "hello world"
    assert len(seen_calls) == 3
    assert seen_calls[2][1]["Ocp-Apim-Subscription-Key"] == "key2"


# ---------------------------------------------------------------------------
# 5. Spark-Only Module Contract & Precompiler Scratch Schema / Prefix
# ---------------------------------------------------------------------------


def test_spark_only_contract_precompiler_and_scratch_schema_prefix(tmp_path: Path) -> None:
    sas_sql = tmp_path / "agg.sas"
    sas_sql.write_text(
        "proc sql;\n"
        "  create table work.tmp_stage as select id, amount from bronze.tx;\n"
        "  create table silver.tx_summary as select id, sum(amount) as tot from work.tmp_stage group by id;\n"
        "quit;\n",
        encoding="utf-8",
    )
    unit = MigrationUnit(
        unit_id="agg",
        source_path="agg.sas",
        absolute_path=str(sas_sql),
        inputs_read=["bronze.tx"],
        outputs_written=["work.tmp_stage", "silver.tx_summary"],
    )

    # Spark-only contract with scratch schema and output prefix
    comp = SASDeterministicPrecompiler(
        catalog="corp_cat",
        default_schema="silver_curated",
        scratch_schema="dev_scratch",
        output_prefix="stg_",
        module_contract="spark_only",
    )
    res = comp.try_precompile(unit)
    assert res.compiled_deterministically is True
    ast.parse(res.code)
    assert "TABLES:" in res.code
    assert "OUTPUTS:" in res.code
    assert "PARAMS:" in res.code
    assert "UNSUPPORTED:" in res.code
    assert "def run_databricks(" in res.code
    assert "def run_local(" not in res.code
    assert "WORK.TMP_STAGE" in res.code
    assert "createOrReplaceTempView" in res.code
    assert "'dev_scratch'" in res.code
    assert "'stg_'" in res.code

    # Dual-mode precompiler also respects scratch_schema & output_prefix
    dual_comp = SASDeterministicPrecompiler(
        catalog="corp_cat",
        default_schema="silver_curated",
        scratch_schema="qa_scratch",
        output_prefix="test_",
    )
    dual_res = dual_comp.try_precompile(unit)
    assert dual_res.compiled_deterministically is True
    assert "TARGET_SCHEMA: str = 'qa_scratch'" in dual_res.code
    assert "OUTPUT_PREFIX: str = 'test_'" in dual_res.code

    # Hydrogen Spark-only prompt includes ANSI & honest-gap rules
    cfg = MigrationConfig(
        source_dir=tmp_path,
        output_dir=tmp_path / "out",
        databricks=DatabricksTargetConfig(module_contract="spark_only", scratch_schema="dev_scratch"),
    )
    worker = HydrogenWorker(
        config=cfg,
        backend=None,  # type: ignore[arg-type]
        state=StateStore(tmp_path / "st.db"),
        toolbelt=WorkspaceToolbelt(source_dir=tmp_path, output_dir=tmp_path / "out"),
        verify_unit=None,  # type: ignore[arg-type]
    )
    prompt = worker._system_prompt()
    for token in ("TABLES", "OUTPUTS", "PARAMS", "UNSUPPORTED", "WORK.<MEMBER>", "try_divide", "try_cast", "NotImplementedError"):
        assert token in prompt


# ---------------------------------------------------------------------------
# 6. Fixes: Inline convert_sas("."), No Import-Time .env, Fail-Closed LLM,
#           No Silent FMAPI Fallback, Managed-Enterprise init-agent
# ---------------------------------------------------------------------------


def test_convert_sas_never_treats_short_inline_text_like_dot_as_path(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-example.azuredatabricks.net")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi" + ("0123456789abcdef" * 2))

    # Fix 5: No silent fallback to Databricks Model Serving when fmapi_endpoint is not explicitly configured
    sess = SelfServiceSession(auto_display=False)
    backend, label = sess._resolve_backend()
    assert backend is None and label == "none"

    # Explicit fmapi_endpoint DOES opt in cleanly
    explicit_sess = SelfServiceSession(
        fmapi_endpoint="databricks-claude-sonnet-4",
        auto_display=False,
    )
    exp_backend, exp_label = explicit_sess._resolve_backend()
    assert exp_backend is not None
    assert exp_label == "databricks_fmapi:databricks-claude-sonnet-4"

    # Fix 1: "." (an existing directory on disk!) is treated as inline text, NEVER as a file path
    res = sess.convert_sas(".")
    assert res.source_kind == "inline_sas"

    # Spark-only notebook scaffold emits TABLES/OUTPUTS/PARAMS/UNSUPPORTED and raises NotImplementedError
    spark_sess = SelfServiceSession(module_contract="spark_only", scratch_schema="u_scratch", auto_display=False)
    res_spark = spark_sess.convert_sas("data out.a; set raw.b; retain x 0; x + 1; run;")
    assert "TABLES:" in res_spark.python_code
    assert "NotImplementedError" in res_spark.python_code
    assert "def run_local(" not in res_spark.python_code


def test_external_llm_defaults_off_until_provider_explicitly_configured() -> None:
    default_models = ModelConfig()
    assert default_models.gateway.provider == "none"
    assert default_models.allow_external_llm is False
    with pytest.raises(PermissionError, match="explicit provider"):
        create_backend(default_models)

    # Explicit provider opts in automatically (unless allow_external_llm=False)
    explicit_models = ModelConfig(
        gateway=GatewayConfig(
            provider="anthropic_gateway",
            base_url="https://gw.corp.internal/v1",
        )
    )
    assert explicit_models.allow_external_llm is True
    assert isinstance(create_backend(explicit_models), EnterpriseGatewayBackend)


def test_cli_import_does_not_autoload_dotenv_and_env_file_flag_is_opt_in(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("STRATASHIFT_IMPORT_LEAK_TEST=should_not_load\n", encoding="utf-8")
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            "import os, stratashift.cli; print(os.environ.get('STRATASHIFT_IMPORT_LEAK_TEST', 'UNSET'))",
        ],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stdout.strip() == "UNSET"

    # Explicit --env-file loads the specified file
    custom_env = tmp_path / "explicit.env"
    custom_env.write_text("STRATASHIFT_EXPLICIT_ENV_CHECK=loaded_ok\n", encoding="utf-8")
    runner = CliRunner()
    res = runner.invoke(app, ["--env-file", str(custom_env), "version"])
    assert res.exit_code == 0, res.output
    import os

    assert os.environ.get("STRATASHIFT_EXPLICIT_ENV_CHECK") == "loaded_ok"


def test_init_agent_managed_enterprise_dry_run_default_and_project_only_guard(tmp_path: Path) -> None:
    runner = CliRunner()
    ws = tmp_path / "managed_repo"
    ws.mkdir()

    # Default invocation is dry-run: shows diff & admin snippet, writes ZERO files to disk!
    dry = runner.invoke(app, ["init-agent", "--dir", str(ws), "--agent", "claude", "--mcp"])
    assert dry.exit_code == 0, dry.output
    assert "DRY-RUN" in dry.output
    assert "Admin Snippet" in dry.output
    assert not (ws / ".claude").exists()
    assert not (ws / ".mcp.json").exists()

    # Guard rejects agent settings/permission files and outside-project paths
    with pytest.raises(ValueError, match="settings/permission"):
        _assert_project_only_path(ws, ws / ".claude" / "settings.json")
    with pytest.raises(ValueError, match="settings/permission"):
        _assert_project_only_path(ws, ws / ".claude" / "settings.local.json")
    with pytest.raises(ValueError, match="outside project root"):
        _assert_project_only_path(ws, tmp_path / "outside.md")
