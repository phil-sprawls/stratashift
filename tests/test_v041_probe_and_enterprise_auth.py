"""Tests for v0.4.1 Enterprise Environment Probe, Auto-Adapter, OAuth M2M / ~/.databrickscfg,
Databricks Foundation Model API (FMAPI) transport, CLI `stratashift probe`, and MCP tool.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import create_backend
from stratashift.cli import app
from stratashift.config import GatewayConfig, MigrationConfig, ModelConfig
from stratashift.mcp_server import StrataShiftMCPServer
from stratashift.models import ProbeStatus
from stratashift.parity.spark_parity import resolve_databricks_connection
from stratashift.probe import EnvironmentProber, build_adapted_config, generate_probe_html

runner = CliRunner(env={"COLUMNS": "240"})


class _StubResp:
    def __init__(self, status_code: int, payload: dict[str, Any]) -> None:
        self.status_code = status_code
        self._payload = payload
        self.headers: dict[str, str] = {}

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self) -> dict[str, Any]:
        return self._payload


class _StubSession:
    def __init__(self, routes: dict[str, _StubResp]) -> None:
        self._routes = routes
        self.calls: list[tuple[str, str, Any]] = []

    def get(self, url: str, **kwargs: Any) -> _StubResp:
        self.calls.append(("GET", url, kwargs.get("verify")))
        for suffix, resp in self._routes.items():
            if url.endswith(suffix):
                return resp
        return _StubResp(404, {"error": "not found"})

    def post(self, url: str, **kwargs: Any) -> _StubResp:
        self.calls.append(("POST", url, kwargs.get("verify")))
        for suffix, resp in self._routes.items():
            if url.endswith(suffix):
                return resp
        return _StubResp(404, {"error": "not found"})


def test_resolve_databricks_auth_oauth_m2m_and_cli_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    monkeypatch.setenv("DATABRICKS_HOST", "https://corp.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "sp-client-id")
    monkeypatch.setenv("DATABRICKS_CLIENT_SECRET", "sp-secret")

    oauth_sess = _StubSession({"/oidc/v1/token": _StubResp(200, {"access_token": "m2m_jwt_tok"})})
    host, tok, mode = resolve_databricks_connection(session=oauth_sess)  # type: ignore[arg-type]
    assert host == "https://corp.cloud.databricks.com"
    assert tok == "m2m_jwt_tok"
    assert mode == "oauth_m2m"

    # Now clear OAuth & test ~/.databrickscfg INI profile resolution
    monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
    monkeypatch.delenv("DATABRICKS_CLIENT_SECRET", raising=False)
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    cfg_file = tmp_path / ".databrickscfg"
    cfg_file.write_text(
        "[corp-prod]\nhost = https://prod.azuredatabricks.net/\ntoken = dapi_prof_tok\n",
        encoding="utf-8",
    )
    host2, tok2, mode2 = resolve_databricks_connection(
        profile="corp-prod", config_file=cfg_file
    )
    assert host2 == "https://prod.azuredatabricks.net"
    assert tok2 == "dapi_prof_tok"
    assert mode2 == "cli_profile:corp-prod"


def test_databricks_fmapi_gateway_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATABRICKS_HOST", "https://corp.cloud.databricks.com/")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi_test_tok")
    ca_file = Path(__file__).resolve()
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", str(ca_file))

    cfg = ModelConfig(
        primary_model="databricks-claude-sonnet-4",
        gateway=GatewayConfig(provider="databricks_fmapi", requests_per_minute=6000),
    )
    backend = create_backend(cfg)
    assert isinstance(backend, EnterpriseGatewayBackend)

    sess = _StubSession(
        {
            "/serving-endpoints/chat/completions": _StubResp(
                200,
                {
                    "id": "fmapi-1",
                    "choices": [{"message": {"role": "assistant", "content": "FMAPI OK"}}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 4},
                },
            )
        }
    )
    backend._session = sess  # type: ignore[assignment]
    resp = asyncio.run(
        backend.run_agent(
            model="databricks-claude-sonnet-4",
            thinking_level="medium",
            system_instruction="sys",
            prompt="hello",
        )
    )
    assert resp.text == "FMAPI OK"
    assert sess.calls[0][1] == "https://corp.cloud.databricks.com/serving-endpoints/chat/completions"
    # Verify REQUESTS_CA_BUNDLE was honored automatically
    assert sess.calls[0][2] == str(ca_file)


def test_probe_online_fmapi_and_corporate_ca_adaptation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ca_pem = tmp_path / "corp-root.pem"
    ca_pem.write_text("-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n", encoding="utf-8")

    monkeypatch.setenv("REQUESTS_CA_BUNDLE", str(ca_pem))
    monkeypatch.setenv("HTTPS_PROXY", "http://user:pass@proxy.corp.internal:8080")
    monkeypatch.setenv("DATABRICKS_HOST", "https://corp.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi_tok")
    monkeypatch.delenv("DATABRICKS_WAREHOUSE_ID", raising=False)
    monkeypatch.delenv("ENTERPRISE_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)

    sess = _StubSession(
        {
            "/api/2.0/sql/warehouses": _StubResp(
                200,
                {
                    "warehouses": [
                        {
                            "id": "wh_srv_1",
                            "name": "Serverless Prod",
                            "state": "RUNNING",
                            "enable_serverless_compute": True,
                        }
                    ]
                },
            ),
            "/api/2.1/unity-catalog/catalogs": _StubResp(
                200,
                {
                    "catalogs": [
                        {"name": "system"},
                        {"name": "corp_migration"},
                    ]
                },
            ),
            "/api/2.0/serving-endpoints": _StubResp(
                200,
                {
                    "endpoints": [
                        {"name": "databricks-claude-sonnet-4", "task": "llm/v1/chat"},
                    ]
                },
            ),
        }
    )

    prober = EnvironmentProber(offline=False, session=sess)  # type: ignore[arg-type]
    profile = prober.probe()

    assert profile.overall_readiness == "READY"
    assert profile.detected_ca_bundle == str(ca_pem)
    # Proxy credentials MUST be redacted!
    assert profile.detected_proxy == "http://<redacted>@proxy.corp.internal:8080"
    assert profile.databricks_warehouse_id == "wh_srv_1"
    assert profile.databricks_catalogs == ["corp_migration"]
    assert profile.recommended_llm_mode == "databricks_fmapi"
    assert profile.recommended_compute_mode == "serverless"

    adapted = build_adapted_config(profile, project_name="corp-sas-exit")
    assert adapted.databricks.catalog == "corp_migration"
    assert adapted.models.gateway.provider == "databricks_fmapi"
    assert adapted.models.gateway.ca_bundle_path == str(ca_pem)
    assert adapted.models.primary_model == "databricks-claude-sonnet-4"

    # Persist adapted YAML & reload cleanly
    yaml_out = tmp_path / "migration.adapted.yaml"
    adapted.to_yaml(yaml_out)
    reloaded = MigrationConfig.from_yaml(yaml_out)
    assert reloaded.models.gateway.provider == "databricks_fmapi"

    # Generate HTML Readiness Report
    html_out = generate_probe_html(profile, tmp_path / "probe.html", adapted_config_path=yaml_out)
    html_txt = html_out.read_text(encoding="utf-8")
    assert "Enterprise Environment Readiness Report" in html_txt
    assert "databricks_fmapi" in html_txt
    assert "user:pass" not in html_txt  # credentials never leak!


def test_probe_offline_missing_ca_cli_and_mcp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", str(tmp_path / "missing_ca.pem"))
    monkeypatch.delenv("ENTERPRISE_AI_GATEWAY_URL", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)

    out_cfg = tmp_path / "offline.yaml"
    out_html = tmp_path / "offline.html"
    out_json = tmp_path / "offline.json"

    res = runner.invoke(
        app,
        [
            "probe",
            "--offline",
            "--out-config",
            str(out_cfg),
            "--html-out",
            str(out_html),
            "--json-out",
            str(out_json),
        ],
    )
    assert res.exit_code == 0
    assert out_cfg.exists() and out_html.exists() and out_json.exists()
    data = json.loads(out_json.read_text(encoding="utf-8"))
    tls_chk = [c for c in data["checks"] if c["check_id"] == "network_tls_env"][0]
    assert tls_chk["status"] == ProbeStatus.BLOCKED.value
    assert data["recommended_llm_mode"] == "mcp_byo_agent"

    # MCP tool round-trip
    srv = StrataShiftMCPServer()
    mcp_res = srv.handle_tool_call(
        "stratashift_probe_environment",
        {"offline": True, "out_config": str(tmp_path / "mcp_adapted.yaml")},
    )
    assert (tmp_path / "mcp_adapted.yaml").exists()
    assert mcp_res["profile"]["recommended_llm_mode"] == "mcp_byo_agent"
