"""Comprehensive tests for StrataShift v0.9.2 Enterprise Pilot Readiness Pack (all 5 upgrades):
1. Interactive Guided Setup (`stratashift probe --interactive`) + Live Connectivity Pre-Flight
2. Outbound DLP Prompt Secret & PII Scrubber (`security.scrub_outbound_text` + backend enforcement)
3. Hard Zero-LLM Kill-Switch (`STRATASHIFT_OFFLINE_ONLY=1`, `allow_external_llm=False`, `--no-llm`)
4. Legacy Windows-1252 / Latin-1 Encoding Preservation (`encoding.read_legacy_text` across SAS engines)
5. Outbound Network Transparency Ledger (`outbound_audit.jsonl` metadata-only audit trail).
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
import requests
from typer.testing import CliRunner

from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import AgentResponse, create_backend
from stratashift.cli import app
from stratashift.compat.precompiler import SASDeterministicPrecompiler
from stratashift.config import GatewayConfig, MigrationConfig, ModelConfig
from stratashift.encoding import decode_legacy_bytes, read_legacy_text
from stratashift.notebook import SelfServiceSession
from stratashift.plugins import registry
from stratashift.probe import check_endpoint_connectivity, run_interactive_probe_wizard
from stratashift.security import DLPGuardedBackend, scrub_outbound_text


def test_dlp_scrubber_and_outbound_audit_ledger_on_gateway_backend(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ENTERPRISE_AI_GATEWAY_TOKEN", "gw-secret-token")
    audit_path = tmp_path / "outbound_audit.jsonl"

    fake_dbx_token = "dapi" + ("0123456789abcdef" * 2)
    raw_sas_prompt = (
        'libname ora oracle user=etl_svc password="UltraSecretDBPassword99!" path=PROD;\n'
        "/* Contact analyst jane.doe@bigbank.com or server 10.42.18.99; sample SSN 123-45-6789 */\n"
        f"/* Token: {fake_dbx_token} and https://svc:pass123@proxy.corp.local */\n"
    )

    # Direct scrubber check
    sc = scrub_outbound_text(raw_sas_prompt, redact_pii=True)
    assert sc.redactions_count >= 6
    for secret in (
        "UltraSecretDBPassword99!",
        "jane.doe@bigbank.com",
        "10.42.18.99",
        "123-45-6789",
        fake_dbx_token,
        "pass123",
    ):
        assert secret not in sc.scrubbed_text

    # End-to-end EnterpriseGatewayBackend enforcement + metadata-only outbound_audit.jsonl
    captured_payloads: list[dict[str, Any]] = []

    class _FakeResp:
        status_code = 200
        headers: dict[str, str] = {}

        def raise_for_status(self) -> None:
            return None

        def json(self) -> dict[str, Any]:
            return {
                "id": "gw-1",
                "choices": [{"message": {"role": "assistant", "content": "OK"}}],
                "usage": {"prompt_tokens": 42, "completion_tokens": 7},
            }

    class _FakeSess:
        def post(self, _url: str, json: dict[str, Any], **_kw: Any) -> _FakeResp:
            captured_payloads.append(json)
            return _FakeResp()

    cfg = ModelConfig(
        primary_model="gpt-4.1",
        gateway=GatewayConfig(
            provider="openai_gateway",
            base_url="https://svc:hdrsecret@ai-gateway.corp.internal/v1",
            requests_per_minute=6000,
        ),
        dlp_scrub_prompts=True,
        dlp_redact_pii=True,
        outbound_audit_log=audit_path,
    )
    backend = create_backend(cfg)
    assert isinstance(backend, EnterpriseGatewayBackend)
    backend._session = _FakeSess()  # type: ignore[assignment]

    resp = asyncio.run(
        backend.run_agent(
            model="gpt-4.1",
            thinking_level="low",
            system_instruction="Translate SAS",
            prompt=raw_sas_prompt,
            context={"role": "hydrogen_transpile"},
        )
    )
    assert resp.text == "OK"

    # Outbound HTTP body MUST contain ZERO leaked secrets/PII
    sent_str = json.dumps(captured_payloads[0])
    assert "UltraSecretDBPassword99!" not in sent_str
    assert "123-45-6789" not in sent_str
    assert "jane.doe@bigbank.com" not in sent_str
    assert "[REDACTED_CREDENTIAL]" in sent_str

    # Audit JSONL MUST exist, contain metadata + SHA-256 + token counts, and NEVER raw prompt or secrets!
    lines = audit_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert entry["provider"] == "openai_gateway"
    assert entry["endpoint_host"] == "https://ai-gateway.corp.internal"
    assert "hdrsecret" not in lines[0]
    assert "UltraSecretDBPassword99!" not in lines[0]
    assert entry["redactions_applied"] >= 6
    assert entry["input_tokens"] == 42 and entry["output_tokens"] == 7
    assert entry["status"] == "ok"


def test_hard_zero_llm_kill_switch_blocks_all_backends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Even when valid API keys exist in the environment, STRATASHIFT_OFFLINE_ONLY=1 MUST hard-block!
    monkeypatch.setenv("GEMINI_API_KEY", "AIza" + "FakeKey" + ("0" * 24))
    monkeypatch.setenv("DATABRICKS_HOST", "https://adb-123.azuredatabricks.net")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi" + ("a1b2c3d4" * 4))
    monkeypatch.setenv("STRATASHIFT_OFFLINE_ONLY", "1")

    with pytest.raises(PermissionError, match="Zero-LLM kill-switch"):
        create_backend(ModelConfig())

    # Self-service notebook mode MUST also stay offline (emits scaffold, never calls FMAPI)
    nb_session = SelfServiceSession(auto_display=False)
    res = nb_session.convert_sas("data a; set b; retain x 0; x + 1; run;\n", source_name="stateful.sas")
    assert res.llm_provider_used == "none"

    # Config-level allow_external_llm=False also blocks even without env var
    monkeypatch.delenv("STRATASHIFT_OFFLINE_ONLY", raising=False)
    with pytest.raises(PermissionError, match="Zero-LLM kill-switch"):
        create_backend(ModelConfig(allow_external_llm=False))

    # DLPGuardedBackend wrapper enforces kill-switch & scrubbing on custom backends too
    class _DummyInner:
        async def run_agent(self, **kw: Any) -> AgentResponse:
            return AgentResponse(text=kw["prompt"], model="dummy")

    guarded_blocked = DLPGuardedBackend(_DummyInner(), provider="custom", allow_external_llm=False)  # type: ignore[arg-type]
    with pytest.raises(PermissionError):
        asyncio.run(guarded_blocked.run_agent(model="m", thinking_level="low", system_instruction="", prompt="hi"))

    guarded_ok = DLPGuardedBackend(
        _DummyInner(),  # type: ignore[arg-type]
        provider="custom",
        audit_log_path=tmp_path / "custom_audit.jsonl",
    )
    out = asyncio.run(
        guarded_ok.run_agent(
            model="m",
            thinking_level="low",
            system_instruction="sys",
            prompt="libname x oracle pwd=TopSecret!; run;",
        )
    )
    assert "TopSecret!" not in out.text
    assert (tmp_path / "custom_audit.jsonl").exists()


def test_windows_1252_legacy_encoding_preservation_across_sas_engines(tmp_path: Path) -> None:
    # Encode authentic Windows-1252 bytes (£ = 0xA3, € = 0x80, é = 0xE9, smart quote = 0x92)
    sas_text = "/* Client’s café FX rule */\ndata silver.fx; set bronze.raw; where ccy = '£' or ccy = '€'; run;\n"
    cp1252_bytes = sas_text.encode("cp1252")
    sas_file = tmp_path / "01_cp1252_fx.sas"
    sas_file.write_bytes(cp1252_bytes)

    decoded = read_legacy_text(sas_file)
    assert "\ufffd" not in decoded
    assert "£" in decoded and "€" in decoded and "café" in decoded
    assert decode_legacy_bytes("héllo".encode("utf-16")) == "héllo"

    # SASSourcePlugin & Precompiler both read CP1252 cleanly without U+FFFD corruption!
    units = registry.get_source("sas").discover(tmp_path)
    assert len(units) == 1
    pre = SASDeterministicPrecompiler().try_precompile(units[0])
    assert pre.compiled_deterministically is True
    assert "£" in pre.code and "€" in pre.code and "\ufffd" not in pre.code


def test_interactive_probe_wizard_and_connectivity_preflight_diagnostics(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Clear env so wizard prompts for missing Enterprise AI Gateway + CA + Databricks
    for k in (
        "DATABRICKS_HOST",
        "DATABRICKS_TOKEN",
        "DATABRICKS_CLIENT_ID",
        "DATABRICKS_CLIENT_SECRET",
        "REQUESTS_CA_BUNDLE",
        "SSL_CERT_FILE",
        "CURL_CA_BUNDLE",
        "ENTERPRISE_AI_GATEWAY_URL",
        "ENTERPRISE_AI_GATEWAY_TOKEN",
        "AZURE_OPENAI_ENDPOINT",
        "GEMINI_API_KEY",
    ):
        monkeypatch.delenv(k, raising=False)

    # 1. Test live connectivity pre-flight diagnoses (OK, TLS_CERT_ERROR, AUTH_401_403, PROXY_OR_DNS_ERROR)
    class _Sess:
        def __init__(self, mode: str) -> None:
            self.mode = mode

        def get(self, _url: str, **_kw: Any) -> Any:
            if self.mode == "ssl":
                raise requests.exceptions.SSLError("CERTIFICATE_VERIFY_FAILED")
            if self.mode == "proxy":
                raise requests.exceptions.ProxyError("407 Proxy Auth Required")

            class _R:
                status_code = 200 if self.mode == "ok" else 401

            return _R()

    assert check_endpoint_connectivity("https://gw.corp/v1/models", session=_Sess("ok")).diagnosis == "OK"  # type: ignore[arg-type]
    assert check_endpoint_connectivity("https://gw.corp/v1/models", session=_Sess("ssl")).diagnosis == "TLS_CERT_ERROR"  # type: ignore[arg-type]
    assert check_endpoint_connectivity("https://gw.corp/v1/models", session=_Sess("401")).diagnosis == "AUTH_401_403"  # type: ignore[arg-type]
    assert check_endpoint_connectivity("https://gw.corp/v1/models", session=_Sess("proxy")).diagnosis == "PROXY_OR_DNS_ERROR"  # type: ignore[arg-type]

    # 2. Test full interactive wizard flow (Enterprise AI Gateway + CA bundle + ACL .env + adapted YAML)
    ca_file = tmp_path / "corp_root_ca.pem"
    ca_file.write_text("-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n", encoding="utf-8")

    answers = iter(
        [
            str(ca_file),  # Corporate Root CA
            "https://adb-corp.azuredatabricks.net",  # Databricks host
            "enterprise_gateway",  # Permitted AI transport
            "https://ai-gateway.corp.internal/v1",  # Gateway base URL
            "claude-opus-5-5",  # Approved model
            "prod_finance",  # Target UC catalog
            str(tmp_path / "audit.jsonl"),  # Outbound audit ledger
        ]
    )
    secrets = iter(["dapi_test_pat_12345", "gw_bearer_secret_67890"])

    out_yaml = tmp_path / "migration.adapted.yaml"
    out_env = tmp_path / ".env"

    setup = run_interactive_probe_wizard(
        prompt_fn=lambda _m, _d: next(answers),
        secret_prompt_fn=lambda _m: next(secrets),
        out_config=out_yaml,
        env_out=out_env,
        project_name="corp-pilot",
        databricks_config_file=tmp_path / "nonexistent_dbxcfg",
        run_live_checks=True,
        session=_Sess("ok"),  # type: ignore[arg-type]
    )

    assert out_yaml.exists() and out_env.exists()
    assert len(setup.connectivity_checks) == 2
    assert all(c.ok for c in setup.connectivity_checks)

    loaded = MigrationConfig.from_yaml(out_yaml)
    assert loaded.models.gateway.provider == "openai_gateway"
    assert loaded.models.gateway.base_url == "https://ai-gateway.corp.internal/v1"
    assert loaded.models.primary_model == "claude-opus-5-5"
    assert loaded.models.dlp_scrub_prompts is True
    assert loaded.databricks.catalog == "prod_finance"

    env_txt = out_env.read_text(encoding="utf-8")
    assert "ENTERPRISE_AI_GATEWAY_URL=https://ai-gateway.corp.internal/v1" in env_txt
    assert "REQUESTS_CA_BUNDLE=" in env_txt

    # 3. CLI interactive smoke test (zero_llm_mcp path)
    runner = CliRunner(env={"COLUMNS": "240"})
    cli_yaml = tmp_path / "cli_adapted.yaml"
    cli_env = tmp_path / "cli.env"
    # Inputs: CA(blank), DBX host(blank), transport(zero_llm_mcp), catalog(default), audit(default)
    res_cli = runner.invoke(
        app,
        [
            "probe",
            "--interactive",
            "--offline",
            "--out-config",
            str(cli_yaml),
            "--env-out",
            str(cli_env),
        ],
        input="\n\nzero_llm_mcp\n\n\n",
    )
    assert res_cli.exit_code == 0, res_cli.stdout
    assert cli_yaml.exists()
    assert "STRATASHIFT_OFFLINE_ONLY=1" in cli_env.read_text(encoding="utf-8")
