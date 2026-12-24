"""Read-Only Enterprise Environment Probe & Auto-Adapter (`stratashift probe`).

Inspects local runtime toolchains, corporate TLS/proxy configuration, Databricks
workspace capabilities (auth, SQL Warehouses, Unity Catalog catalogs, Foundation
Model API endpoints), and permitted LLM transports—then synthesizes a ready-to-run
`migration.adapted.yaml` tailored to the enterprise's exact security posture.

Strictly read-only and transparent: never bypasses proxies, firewalls, or IAM.
"""

from __future__ import annotations

import contextlib
import html
import importlib.util
import os
import platform
import shutil
import subprocess
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

import requests

from stratashift.config import (
    DatabricksTargetConfig,
    GatewayConfig,
    MigrationConfig,
    ModelConfig,
    ParityConfig,
)
from stratashift.models import (
    EnvironmentProfile,
    ProbeCheckResult,
    ProbeStatus,
)
from stratashift.parity.spark_parity import resolve_databricks_connection


def _has_module(mod_name: str) -> bool:
    try:
        return importlib.util.find_spec(mod_name) is not None
    except (ImportError, ValueError):
        return False


def _detect_ca_bundle() -> tuple[str | None, bool]:
    """Return `(ca_path, exists_on_disk)` from standard corporate TLS env vars."""
    for env_key in ("REQUESTS_CA_BUNDLE", "SSL_CERT_FILE", "CURL_CA_BUNDLE"):
        val = (os.environ.get(env_key) or "").strip()
        if val:
            return val, Path(val).is_file()
    return None, False


def _redact_url_creds(val: str) -> str:
    if "@" in val and "://" in val:
        scheme, rest = val.split("://", 1)
        return f"{scheme}://<redacted>@{rest.split('@', 1)[1]}"
    return val


def _detect_proxy() -> str | None:
    for env_key in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"):
        val = (os.environ.get(env_key) or "").strip()
        if val:
            return _redact_url_creds(val)
    return None


def _detect_pip_index_url() -> str | None:
    for env_key in ("PIP_INDEX_URL", "UV_INDEX_URL", "PIP_EXTRA_INDEX_URL", "PIP_FIND_LINKS"):
        val = (os.environ.get(env_key) or "").strip()
        if val:
            return _redact_url_creds(val)
    return None


def _detect_git_provider(scan_dir: Path | None) -> tuple[str | None, list[str]]:
    """Read local `.git/config` and CI workflow files (zero network calls)."""
    root = Path(scan_dir) if scan_dir else Path.cwd()
    provider: str | None = None
    ci_systems: list[str] = []

    git_cfg = root / ".git" / "config"
    if git_cfg.is_file():
        try:
            txt = git_cfg.read_text(encoding="utf-8", errors="replace").lower()
            if "dev.azure.com" in txt or "visualstudio.com" in txt:
                provider = "azure_devops"
            elif "gitlab" in txt:
                provider = "gitlab"
            elif "bitbucket" in txt:
                provider = "bitbucket"
            elif "github" in txt:
                provider = "github"
        except OSError:
            pass

    if (root / ".github" / "workflows").is_dir() or os.environ.get("GITHUB_ACTIONS"):
        ci_systems.append("github_actions")
    if (root / "azure-pipelines.yml").is_file() or os.environ.get("TF_BUILD"):
        ci_systems.append("azure_pipelines")
    if (root / ".gitlab-ci.yml").is_file() or os.environ.get("GITLAB_CI"):
        ci_systems.append("gitlab_ci")
    if (root / "Jenkinsfile").is_file() or os.environ.get("JENKINS_URL"):
        ci_systems.append("jenkins")

    return provider, ci_systems


def _detect_orchestration_stack(scan_dir: Path | None) -> list[str]:
    """Read-only detection of enterprise schedulers via CLIs, env vars, or exported files."""
    found: list[str] = []

    def _add(name: str) -> None:
        if name not in found:
            found.append(name)

    if shutil.which("autorep") or shutil.which("sendevent") or os.environ.get("AUTOSERV"):
        _add("autosys")
    if shutil.which("ctm") or shutil.which("ctmorder") or os.environ.get("CONTROLM"):
        _add("controlm")
    if shutil.which("bsub") or shutil.which("bjobs") or os.environ.get("LSF_ENVDIR"):
        _add("sas_lsf")
    if shutil.which("airflow") or _has_module("airflow") or os.environ.get("AIRFLOW_HOME"):
        _add("airflow")
    if os.environ.get("AZURE_DATA_FACTORY_NAME") or os.environ.get("ADF_FACTORY_NAME"):
        _add("azure_data_factory")
    if shutil.which("crontab"):
        _add("crontab")
    if platform.system() == "Windows" and shutil.which("schtasks"):
        _add("windows_task_scheduler")

    if scan_dir is not None and Path(scan_dir).is_dir():
        for p in Path(scan_dir).rglob("*"):
            if not p.is_file():
                continue
            low = p.name.lower()
            if low.endswith(".jil"):
                _add("autosys")
            elif low.endswith(".cron") or low == "crontab":
                _add("crontab")
            elif low.endswith(".xml"):
                try:
                    head = p.read_text(encoding="utf-8", errors="replace")[:600].upper()
                    if "<DEFTABLE" in head or "<FOLDER" in head or "JOBNAME=" in head:
                        _add("controlm")
                    elif "<TASK" in head and "SCHEMAS.MICROSOFT.COM/WINDOWS" in head:
                        _add("windows_task_scheduler")
                except OSError:
                    pass
    return found


class EnvironmentProber:
    """Probes local & enterprise Databricks/AI capabilities and generates an adapted config."""

    def __init__(
        self,
        *,
        offline: bool = False,
        databricks_profile: str | None = None,
        databricks_config_file: Path | None = None,
        scan_dir: Path | None = None,
        timeout_seconds: float = 12.0,
        session: requests.Session | None = None,
    ) -> None:
        self.offline = offline
        self.databricks_profile = databricks_profile
        self.databricks_config_file = databricks_config_file
        self.scan_dir = Path(scan_dir) if scan_dir else None
        self.timeout_seconds = timeout_seconds
        self._session = session or requests.Session()

    def probe(self) -> EnvironmentProfile:
        """Execute all read-only environment checks and synthesize an EnvironmentProfile."""
        checks: list[ProbeCheckResult] = []

        # ------------------------------------------------------------------
        # 1. Local Runtime & Toolchain
        # ------------------------------------------------------------------
        py_ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
        py_ok = sys.version_info >= (3, 11)
        checks.append(
            ProbeCheckResult(
                check_id="python_runtime",
                category="local_toolchain",
                status=ProbeStatus.READY if py_ok else ProbeStatus.BLOCKED,
                summary=f"Python {py_ver} on {platform.system()} {platform.release()}",
                remediation="" if py_ok else "Upgrade to Python 3.11+.",
                details={"python_version": py_ver, "os": platform.platform()},
            )
        )

        has_duckdb = _has_module("duckdb")
        has_pandas = _has_module("pandas")
        has_pyreadstat = _has_module("pyreadstat")
        has_pyspark = _has_module("pyspark")
        has_dbx_sdk = _has_module("databricks.sdk")
        has_genai = _has_module("google.genai")
        java_bin = shutil.which("java")
        has_java = bool(java_bin)

        recommended_parity = "duckdb" if has_duckdb else "python"
        checks.append(
            ProbeCheckResult(
                check_id="parity_toolchain",
                category="local_toolchain",
                status=ProbeStatus.READY if has_duckdb else ProbeStatus.DEGRADED,
                summary=(
                    "DuckDB vectorized parity available"
                    if has_duckdb
                    else "DuckDB not installed; falling back to pure-Python parity engine"
                ),
                remediation=(
                    ""
                    if has_duckdb
                    else "Install optional parity extras: pip install 'stratashift[parity]' (or from internal wheelhouse)."
                ),
                details={
                    "duckdb": has_duckdb,
                    "pandas": has_pandas,
                    "pyreadstat": has_pyreadstat,
                    "databricks_sdk": has_dbx_sdk,
                    "google_genai": has_genai,
                },
            )
        )

        pyspark_ready = has_pyspark and has_java
        checks.append(
            ProbeCheckResult(
                check_id="pyspark_local_runtime",
                category="local_toolchain",
                status=ProbeStatus.READY if pyspark_ready else ProbeStatus.DEGRADED,
                summary=(
                    f"Local PySpark + Java ready ({java_bin})"
                    if pyspark_ready
                    else "Local PySpark/Java unavailable; using local_python or Databricks SQL verify-uc"
                ),
                remediation=(
                    ""
                    if pyspark_ready
                    else "Optional: install Java 17 + pyspark to run Spark locally, or rely on zero-egress `verify-uc` in Databricks."
                ),
                details={"pyspark": has_pyspark, "java_found": has_java},
            )
        )

        # ------------------------------------------------------------------
        # 2. Corporate Proxy & TLS CA Bundle
        # ------------------------------------------------------------------
        ca_bundle, ca_exists = _detect_ca_bundle()
        proxy_url = _detect_proxy()
        no_proxy = os.environ.get("NO_PROXY") or os.environ.get("no_proxy") or ""
        verify_arg: bool | str = ca_bundle if (ca_bundle and ca_exists) else True

        if ca_bundle and not ca_exists:
            checks.append(
                ProbeCheckResult(
                    check_id="network_tls_env",
                    category="network_tls",
                    status=ProbeStatus.BLOCKED,
                    summary=f"Configured CA bundle path does not exist: {ca_bundle}",
                    remediation="Point REQUESTS_CA_BUNDLE / SSL_CERT_FILE to a valid corporate root CA .pem file.",
                    details={"ca_bundle": ca_bundle, "exists": False, "proxy": proxy_url or ""},
                )
            )
        else:
            checks.append(
                ProbeCheckResult(
                    check_id="network_tls_env",
                    category="network_tls",
                    status=ProbeStatus.READY,
                    summary=(
                        f"TLS CA bundle active ({ca_bundle})"
                        if ca_bundle
                        else "Using system default TLS trust store"
                    )
                    + (f"; corporate proxy detected ({proxy_url})" if proxy_url else ""),
                    remediation=(
                        "If HTTPS calls fail with SSL certificate verify failed behind corporate proxy, "
                        "export REQUESTS_CA_BUNDLE=/path/to/corp-root-ca.pem."
                        if not ca_bundle
                        else ""
                    ),
                    details={
                        "ca_bundle": ca_bundle or "",
                        "proxy": proxy_url or "",
                        "no_proxy": no_proxy,
                    },
                )
            )

        # ------------------------------------------------------------------
        # 3. Databricks Workspace & RBAC Probe (Read-Only)
        # ------------------------------------------------------------------
        dbx_host = ""
        dbx_token = ""
        dbx_auth_mode = "none"
        warehouse_id: str | None = (os.environ.get("DATABRICKS_WAREHOUSE_ID") or "").strip() or None
        catalogs: list[str] = []
        fmapi_endpoints: list[str] = []
        recommended_compute = "serverless"
        dbx_reachable = False

        if self.offline:
            checks.append(
                ProbeCheckResult(
                    check_id="databricks_workspace",
                    category="databricks_rbac",
                    status=ProbeStatus.SKIPPED,
                    summary="Skipped remote Databricks probes (--offline mode).",
                    remediation="Re-run without --offline to probe SQL Warehouses, Unity Catalog, and FMAPI.",
                )
            )
        else:
            try:
                dbx_host, dbx_token, dbx_auth_mode = resolve_databricks_connection(
                    profile=self.databricks_profile,
                    config_file=self.databricks_config_file,
                    session=self._session,
                )
            except Exception as exc:  # noqa: BLE001
                checks.append(
                    ProbeCheckResult(
                        check_id="databricks_auth",
                        category="databricks_rbac",
                        status=ProbeStatus.BLOCKED,
                        summary=f"Databricks authentication resolution failed: {type(exc).__name__}: {exc}",
                        remediation="Verify DATABRICKS_HOST + OAuth M2M / PAT / ~/.databrickscfg credentials and TLS CA bundle.",
                    )
                )

            if not dbx_host or not dbx_token:
                if not any(c.check_id == "databricks_auth" for c in checks):
                    checks.append(
                        ProbeCheckResult(
                            check_id="databricks_auth",
                            category="databricks_rbac",
                            status=ProbeStatus.DEGRADED,
                            summary="No Databricks credentials detected (offline local mode available).",
                            remediation=(
                                "Set DATABRICKS_HOST + DATABRICKS_TOKEN, OAuth M2M (DATABRICKS_CLIENT_ID / "
                                "DATABRICKS_CLIENT_SECRET), or configure ~/.databrickscfg to enable zero-egress verify-uc."
                            ),
                        )
                    )
            else:
                headers = {"Authorization": f"Bearer {dbx_token}"}
                checks.append(
                    ProbeCheckResult(
                        check_id="databricks_auth",
                        category="databricks_rbac",
                        status=ProbeStatus.READY,
                        summary=f"Databricks credentials resolved ({dbx_auth_mode}) for {dbx_host}",
                        details={"host": dbx_host, "auth_mode": dbx_auth_mode},
                    )
                )

                # 3a. SQL Warehouses (read-only)
                try:
                    wh_resp = self._session.get(
                        f"{dbx_host}/api/2.0/sql/warehouses",
                        headers=headers,
                        timeout=self.timeout_seconds,
                        verify=verify_arg,
                    )
                    wh_resp.raise_for_status()
                    warehouses = wh_resp.json().get("warehouses", []) or []
                    dbx_reachable = True
                    if warehouses:
                        warehouses.sort(
                            key=lambda w: (
                                0 if w.get("state") == "RUNNING" else 1,
                                0 if w.get("enable_serverless_compute") else 1,
                            )
                        )
                        best = warehouses[0]
                        warehouse_id = warehouse_id or str(best.get("id", "")) or None
                        has_serverless = any(bool(w.get("enable_serverless_compute")) for w in warehouses)
                        recommended_compute = "serverless" if has_serverless else "classic"
                        checks.append(
                            ProbeCheckResult(
                                check_id="databricks_sql_warehouses",
                                category="databricks_rbac",
                                status=ProbeStatus.READY,
                                summary=(
                                    f"Found {len(warehouses)} SQL Warehouse(s); selected "
                                    f"'{best.get('name', warehouse_id)}' (id={warehouse_id}, "
                                    f"serverless={has_serverless})"
                                ),
                                details={
                                    "warehouse_count": len(warehouses),
                                    "selected_warehouse_id": warehouse_id or "",
                                    "serverless_available": has_serverless,
                                },
                            )
                        )
                    else:
                        checks.append(
                            ProbeCheckResult(
                                check_id="databricks_sql_warehouses",
                                category="databricks_rbac",
                                status=ProbeStatus.BLOCKED,
                                summary="Authenticated to Databricks, but 0 accessible SQL Warehouses returned.",
                                remediation="Request CAN USE permission on a Serverless or Pro SQL Warehouse for zero-egress verify-uc.",
                            )
                        )
                except Exception as exc:  # noqa: BLE001
                    checks.append(
                        ProbeCheckResult(
                            check_id="databricks_sql_warehouses",
                            category="databricks_rbac",
                            status=ProbeStatus.BLOCKED,
                            summary=f"SQL Warehouse probe failed: {type(exc).__name__}: {exc}",
                            remediation="Check PrivateLink/proxy allowlist for DATABRICKS_HOST and REQUESTS_CA_BUNDLE.",
                        )
                    )

                # 3b. Unity Catalog Catalogs (read-only)
                try:
                    cat_resp = self._session.get(
                        f"{dbx_host}/api/2.1/unity-catalog/catalogs",
                        headers=headers,
                        timeout=self.timeout_seconds,
                        verify=verify_arg,
                    )
                    cat_resp.raise_for_status()
                    raw_cats = cat_resp.json().get("catalogs", []) or []
                    catalogs = [
                        str(c["name"])
                        for c in raw_cats
                        if c.get("name") and str(c["name"]) not in ("system", "samples")
                    ]
                    dbx_reachable = True
                    checks.append(
                        ProbeCheckResult(
                            check_id="databricks_unity_catalog",
                            category="databricks_rbac",
                            status=ProbeStatus.READY if catalogs else ProbeStatus.DEGRADED,
                            summary=(
                                f"Accessible Unity Catalog catalog(s): {', '.join(catalogs[:6])}"
                                if catalogs
                                else "Unity Catalog reachable, but no non-system catalogs visible to current principal."
                            ),
                            remediation=(
                                ""
                                if catalogs
                                else "Request USE CATALOG + CREATE SCHEMA / CREATE VIEW on your migration catalog."
                            ),
                            details={"catalogs": catalogs[:20]},
                        )
                    )
                except Exception as exc:  # noqa: BLE001
                    checks.append(
                        ProbeCheckResult(
                            check_id="databricks_unity_catalog",
                            category="databricks_rbac",
                            status=ProbeStatus.DEGRADED,
                            summary=f"Unity Catalog listing unavailable: {type(exc).__name__}: {exc}",
                            remediation="Request Unity Catalog metastore read/USE CATALOG privileges.",
                        )
                    )

                # 3c. Databricks Foundation Model API (FMAPI) Endpoints (read-only)
                try:
                    ep_resp = self._session.get(
                        f"{dbx_host}/api/2.0/serving-endpoints",
                        headers=headers,
                        timeout=self.timeout_seconds,
                        verify=verify_arg,
                    )
                    ep_resp.raise_for_status()
                    endpoints = ep_resp.json().get("endpoints", []) or []
                    fmapi_endpoints = [
                        str(ep["name"])
                        for ep in endpoints
                        if ep.get("name")
                        and (
                            "databricks-" in str(ep["name"]).lower()
                            or str(ep.get("task", "")).startswith("llm/")
                        )
                    ]
                    checks.append(
                        ProbeCheckResult(
                            check_id="databricks_fmapi",
                            category="llm_transport",
                            status=ProbeStatus.READY if fmapi_endpoints else ProbeStatus.DEGRADED,
                            summary=(
                                f"In-VPC Databricks FMAPI enabled ({len(fmapi_endpoints)} LLM endpoint(s): "
                                f"{', '.join(fmapi_endpoints[:4])})"
                                if fmapi_endpoints
                                else "No Databricks Foundation Model API endpoints detected in this workspace."
                            ),
                            remediation=(
                                ""
                                if fmapi_endpoints
                                else "Optional: enable Databricks Model Serving FMAPI or configure an Enterprise AI Gateway / MCP."
                            ),
                            details={"endpoints": fmapi_endpoints[:20]},
                        )
                    )
                except Exception as exc:  # noqa: BLE001
                    checks.append(
                        ProbeCheckResult(
                            check_id="databricks_fmapi",
                            category="llm_transport",
                            status=ProbeStatus.DEGRADED,
                            summary=f"FMAPI endpoint probe skipped/unavailable: {type(exc).__name__}",
                            remediation="Optional: verify serving-endpoints permissions if using in-VPC Databricks FMAPI.",
                        )
                    )

        # ------------------------------------------------------------------
        # 4. LLM Transport Selection (Highest Enterprise Trust First)
        # ------------------------------------------------------------------
        gw_url = (os.environ.get("ENTERPRISE_AI_GATEWAY_URL") or "").strip()
        gw_token = (os.environ.get("ENTERPRISE_AI_GATEWAY_TOKEN") or "").strip()
        az_ep = (os.environ.get("AZURE_OPENAI_ENDPOINT") or "").strip()
        az_key = (os.environ.get("AZURE_OPENAI_API_KEY") or "").strip()
        aws_region = (os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "").strip()
        gcp_proj = (os.environ.get("GOOGLE_CLOUD_PROJECT") or "").strip()
        gemini_key = (os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY") or "").strip()

        if gw_url and gw_token:
            recommended_llm = "enterprise_gateway"
            llm_summary = f"Enterprise AI Gateway configured ({gw_url})"
            llm_status = ProbeStatus.READY
            llm_rem = ""
        elif fmapi_endpoints and dbx_host:
            recommended_llm = "databricks_fmapi"
            llm_summary = (
                f"In-VPC Databricks Foundation Model API ready ({fmapi_endpoints[0]}) — zero external AI vendor needed"
            )
            llm_status = ProbeStatus.READY
            llm_rem = ""
        elif az_ep and az_key:
            recommended_llm = "azure_openai"
            llm_summary = f"Enterprise Azure OpenAI Service detected ({az_ep})"
            llm_status = ProbeStatus.READY
            llm_rem = ""
        elif aws_region and _has_module("boto3"):
            recommended_llm = "aws_bedrock"
            llm_summary = f"AWS Bedrock Converse API available via boto3 (region={aws_region})"
            llm_status = ProbeStatus.READY
            llm_rem = ""
        elif gcp_proj and has_genai:
            recommended_llm = "vertex_ai"
            llm_summary = f"Google Cloud Vertex AI available via ADC (project={gcp_proj})"
            llm_status = ProbeStatus.READY
            llm_rem = ""
        elif gemini_key and not self.offline:
            recommended_llm = "gemini_interactions"
            llm_summary = "Direct Gemini API key detected (GEMINI_API_KEY)"
            llm_status = ProbeStatus.READY
            llm_rem = "For restricted corporate VPCs, consider switching to Databricks FMAPI, Azure OpenAI, AWS Bedrock, Vertex AI, or BYO MCP."
        else:
            recommended_llm = "mcp_byo_agent"
            llm_summary = (
                "No direct LLM API keys configured — ready for BYO approved agent via `stratashift mcp-serve` "
                "or 100% offline zero-LLM mode (`discover`, `sources`, `verify`, `actions`, `shadow`)"
            )
            llm_status = ProbeStatus.DEGRADED
            llm_rem = (
                "Connect Claude Code / Cursor / Antigravity to `stratashift mcp-serve`, OR configure "
                "ENTERPRISE_AI_GATEWAY_URL / Databricks FMAPI / Azure OpenAI / AWS Bedrock / Vertex AI."
            )

        checks.append(
            ProbeCheckResult(
                check_id="llm_transport",
                category="llm_transport",
                status=llm_status,
                summary=llm_summary,
                remediation=llm_rem,
                details={
                    "recommended_llm_mode": recommended_llm,
                    "has_enterprise_gateway": bool(gw_url and gw_token),
                    "has_databricks_fmapi": bool(fmapi_endpoints),
                    "has_gemini_key": bool(gemini_key),
                },
            )
        )

        # ------------------------------------------------------------------
        # 5. Enterprise Orchestration, Git/CI-CD & Packaging Stack (Read-Only)
        # ------------------------------------------------------------------
        detected_schedulers = _detect_orchestration_stack(self.scan_dir)
        enterprise_masters = {"autosys", "controlm", "airflow", "azure_data_factory"}
        if any(s in enterprise_masters for s in detected_schedulers):
            recommended_orch = "external_trigger_coexistence"
            orch_summary = (
                f"Detected enterprise scheduler(s): {', '.join(detected_schedulers)} — "
                "recommend Coexistence wrappers or dual-mode `stratashift schedule bridge --mode both`"
            )
        else:
            recommended_orch = "native_databricks_workflows"
            orch_summary = (
                f"Detected local/native scheduler(s): {', '.join(detected_schedulers) or 'none'} — "
                "recommend migrating directly to Serverless Databricks Workflows (DABs)"
            )
        checks.append(
            ProbeCheckResult(
                check_id="orchestration_stack",
                category="orchestration_stack",
                status=ProbeStatus.READY,
                summary=orch_summary,
                remediation=(
                    "Export a JIL / Control-M XML / crontab / universal schedule manifest and run "
                    "`stratashift schedule bridge <file> --mode both`."
                ),
                details={
                    "detected_schedulers": detected_schedulers,
                    "recommended_orchestration_mode": recommended_orch,
                },
            )
        )

        has_dbx_cli = bool(shutil.which("databricks"))
        git_provider, ci_systems = _detect_git_provider(self.scan_dir)
        checks.append(
            ProbeCheckResult(
                check_id="devops_git_ci",
                category="devops_git_ci",
                status=ProbeStatus.READY if has_dbx_cli else ProbeStatus.DEGRADED,
                summary=(
                    f"Databricks CLI: {'installed' if has_dbx_cli else 'not found'}; "
                    f"Git host: {git_provider or 'unlinked'}; "
                    f"CI/CD: {', '.join(ci_systems) or 'none detected'}"
                ),
                remediation=(
                    ""
                    if has_dbx_cli
                    else "Optional: install the Databricks CLI (`databricks bundle validate/deploy`) for CI/CD DABs deployment."
                ),
                details={
                    "has_databricks_cli": has_dbx_cli,
                    "git_provider": git_provider or "",
                    "ci_systems": ci_systems,
                },
            )
        )

        pip_index = _detect_pip_index_url()
        checks.append(
            ProbeCheckResult(
                check_id="python_packaging_airgap",
                category="local_toolchain",
                status=ProbeStatus.READY,
                summary=(
                    f"Internal Python package index configured ({pip_index})"
                    if pip_index
                    else "Default PyPI package index (no PIP_INDEX_URL / wheelhouse override set)"
                ),
                remediation=(
                    "In air-gapped VPCs, mirror `stratashift` wheels to Artifactory/Nexus and set PIP_INDEX_URL."
                    if not pip_index
                    else ""
                ),
                details={"pip_index_url": pip_index or ""},
            )
        )

        # Execution mode selection
        if pyspark_ready:
            recommended_exec = "pyspark_local"
        elif dbx_reachable:
            recommended_exec = "databricks_live"
        else:
            recommended_exec = "local_python"

        # Overall readiness verdict
        has_blocker = any(c.status == ProbeStatus.BLOCKED for c in checks)
        if has_blocker:
            overall = "PARTIAL"
        elif dbx_reachable and recommended_llm != "mcp_byo_agent":
            overall = "READY"
        elif self.offline or not dbx_reachable:
            overall = "OFFLINE_ONLY"
        else:
            overall = "PARTIAL"

        return EnvironmentProfile(
            os_platform=f"{platform.system()} {platform.release()}",
            python_version=py_ver,
            overall_readiness=overall,
            recommended_parity_engine=recommended_parity,
            recommended_execution_mode=recommended_exec,
            recommended_compute_mode=recommended_compute,
            recommended_llm_mode=recommended_llm,
            detected_ca_bundle=ca_bundle if (ca_bundle and ca_exists) else None,
            detected_proxy=proxy_url,
            databricks_auth_mode=dbx_auth_mode,
            databricks_host=dbx_host or None,
            databricks_warehouse_id=warehouse_id,
            databricks_catalogs=catalogs,
            databricks_fmapi_endpoints=fmapi_endpoints,
            detected_schedulers=detected_schedulers,
            recommended_orchestration_mode=recommended_orch,
            detected_git_provider=git_provider,
            has_databricks_cli=has_dbx_cli,
            detected_pip_index_url=pip_index,
            checks=checks,
        )


def build_adapted_config(
    profile: EnvironmentProfile,
    *,
    project_name: str = "enterprise-migration",
    source_dir: Path = Path("./legacy_source"),
    output_dir: Path = Path("./migrated_output"),
    catalog_override: str | None = None,
) -> MigrationConfig:
    """Synthesize a ready-to-run `MigrationConfig` adapted to the probed enterprise environment."""
    chosen_catalog = (
        catalog_override
        or (profile.databricks_catalogs[0] if profile.databricks_catalogs else "enterprise_migration")
    )

    if profile.recommended_llm_mode == "enterprise_gateway":
        gw = GatewayConfig(
            provider="openai_gateway",
            base_url=os.environ.get("ENTERPRISE_AI_GATEWAY_URL") or "https://ai-gateway.corp.internal/v1",
            token_env="ENTERPRISE_AI_GATEWAY_TOKEN",
            ca_bundle_path=profile.detected_ca_bundle,
        )
        models = ModelConfig(gateway=gw)
    elif profile.recommended_llm_mode == "databricks_fmapi":
        primary_ep = (
            profile.databricks_fmapi_endpoints[0]
            if profile.databricks_fmapi_endpoints
            else "databricks-claude-sonnet-4"
        )
        gw = GatewayConfig(
            provider="databricks_fmapi",
            base_url=f"{profile.databricks_host}/serving-endpoints" if profile.databricks_host else None,
            token_env="DATABRICKS_TOKEN",
            ca_bundle_path=profile.detected_ca_bundle,
        )
        models = ModelConfig(
            primary_model=primary_ep,
            worker_model=primary_ep,
            gateway=gw,
        )
    elif profile.recommended_llm_mode == "azure_openai":
        dep = os.environ.get("AZURE_OPENAI_DEPLOYMENT") or "gpt-4.1"
        models = ModelConfig(
            primary_model=dep,
            worker_model=dep,
            gateway=GatewayConfig(
                provider="azure_openai",
                base_url=os.environ.get("AZURE_OPENAI_ENDPOINT"),
                token_env="AZURE_OPENAI_API_KEY",
                azure_deployment=dep,
                ca_bundle_path=profile.detected_ca_bundle,
            ),
        )
    elif profile.recommended_llm_mode == "aws_bedrock":
        models = ModelConfig(
            primary_model="us.anthropic.claude-sonnet-4-20250514-v1:0",
            worker_model="us.anthropic.claude-sonnet-4-20250514-v1:0",
            gateway=GatewayConfig(
                provider="aws_bedrock",
                aws_region=os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1",
                ca_bundle_path=profile.detected_ca_bundle,
            ),
        )
    elif profile.recommended_llm_mode == "vertex_ai":
        models = ModelConfig(
            gateway=GatewayConfig(
                provider="vertex_ai",
                gcp_project=os.environ.get("GOOGLE_CLOUD_PROJECT"),
                gcp_location=os.environ.get("VERTEX_AI_LOCATION") or "us-central1",
                ca_bundle_path=profile.detected_ca_bundle,
            ),
        )
    elif profile.recommended_llm_mode == "gemini_interactions":
        models = ModelConfig(
            gateway=GatewayConfig(
                provider="gemini_interactions",
                ca_bundle_path=profile.detected_ca_bundle,
            )
        )
    else:
        # Zero-LLM / BYO-MCP mode defaults to dry_run=True and provider="none" (fail-closed)
        models = ModelConfig(
            dry_run=True,
            allow_external_llm=False,
            gateway=GatewayConfig(
                provider="none",
                ca_bundle_path=profile.detected_ca_bundle,
            ),
        )

    parity_engine = "duckdb" if profile.recommended_parity_engine == "duckdb" else "python"
    exec_mode = profile.recommended_execution_mode
    if exec_mode not in ("local_python", "local_duckdb", "pyspark_local", "databricks_live"):
        exec_mode = "local_python"
    compute_mode = "serverless" if profile.recommended_compute_mode == "serverless" else "classic"

    return MigrationConfig(
        project_name=project_name,
        source_dir=source_dir,
        output_dir=output_dir,
        models=models,
        parity=ParityConfig(engine=parity_engine),  # type: ignore[arg-type]
        databricks=DatabricksTargetConfig(
            catalog=chosen_catalog,
            compute_mode=compute_mode,  # type: ignore[arg-type]
            execution_mode=exec_mode,  # type: ignore[arg-type]
        ),
    )


def generate_probe_html(
    profile: EnvironmentProfile,
    destination: Path,
    *,
    adapted_config_path: Path | None = None,
) -> Path:
    """Render a standalone, zero-server HTML Enterprise Environment Readiness Report."""
    destination.parent.mkdir(parents=True, exist_ok=True)

    status_badge = {
        ProbeStatus.READY: ("#34d399", "rgba(52,211,153,0.14)", "READY"),
        ProbeStatus.DEGRADED: ("#fbbf24", "rgba(251,191,36,0.14)", "DEGRADED"),
        ProbeStatus.BLOCKED: ("#fb7185", "rgba(251,113,133,0.14)", "BLOCKED"),
        ProbeStatus.SKIPPED: ("#94a3b8", "rgba(148,163,184,0.14)", "SKIPPED"),
    }

    rows_html = []
    remediations_html = []
    for chk in profile.checks:
        fg, bg, lbl = status_badge[chk.status]
        rows_html.append(
            f"<tr>"
            f"<td><code>{html.escape(chk.check_id)}</code></td>"
            f"<td>{html.escape(chk.category)}</td>"
            f"<td><span style='color:{fg};background:{bg};padding:3px 9px;border-radius:999px;font-weight:700;font-size:11px'>{lbl}</span></td>"
            f"<td>{html.escape(chk.summary)}</td>"
            f"<td style='color:#93a6c8'>{html.escape(chk.remediation or '—')}</td>"
            f"</tr>"
        )
        if chk.remediation and chk.status in (ProbeStatus.BLOCKED, ProbeStatus.DEGRADED):
            remediations_html.append(
                f"<li><strong>{html.escape(chk.check_id)}</strong> ({lbl}): {html.escape(chk.remediation)}</li>"
            )

    overall_color = (
        "#34d399"
        if profile.overall_readiness == "READY"
        else ("#fbbf24" if profile.overall_readiness == "PARTIAL" else "#38bdf8")
    )

    doc = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>StrataShift Enterprise Environment Readiness Report</title>
<style>
  body {{ margin:0; font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Inter,sans-serif; background:#0b1120; color:#e6edf7; line-height:1.5; }}
  .wrap {{ max-width:1120px; margin:0 auto; padding:32px 24px 64px; }}
  h1 {{ margin:8px 0 6px; font-size:28px; }}
  .sub {{ color:#93a6c8; font-size:14px; margin-bottom:24px; }}
  .kpis {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(200px,1fr)); gap:12px; margin-bottom:26px; }}
  .kpi {{ background:#111a2e; border:1px solid #233354; border-radius:12px; padding:16px; }}
  .kpi-l {{ font-size:11px; text-transform:uppercase; letter-spacing:0.08em; color:#93a6c8; }}
  .kpi-v {{ font-size:20px; font-weight:800; margin-top:4px; }}
  .card {{ background:#111a2e; border:1px solid #233354; border-radius:14px; overflow:hidden; margin-bottom:22px; }}
  table {{ width:100%; border-collapse:collapse; font-size:13.5px; }}
  th, td {{ padding:12px 14px; text-align:left; border-bottom:1px solid #233354; vertical-align:top; }}
  th {{ font-size:11px; text-transform:uppercase; letter-spacing:0.07em; color:#93a6c8; background:rgba(255,255,255,0.02); }}
  tr:last-child td {{ border-bottom:none; }}
  code {{ background:#182442; padding:2px 6px; border-radius:5px; font-size:12.5px; }}
  .rem {{ background:#152038; border:1px solid #233354; border-radius:14px; padding:18px 22px; }}
  .rem h2 {{ margin:0 0 10px; font-size:17px; }}
  .rem ul {{ margin:0; padding-left:20px; font-size:13.5px; color:#cdd9ee; }}
  .rem li {{ margin-bottom:6px; }}
</style>
</head>
<body>
<div class="wrap">
  <span style="color:#38bdf8;font-size:11px;font-weight:800;letter-spacing:0.1em;text-transform:uppercase">StrataShift v0.9.0 · Read-Only Enterprise Stack Probe &amp; Auto-Adapter</span>
  <h1>Enterprise Environment Readiness Report</h1>
  <div class="sub">Probed: {html.escape(profile.probed_at.isoformat())} &middot; {html.escape(profile.os_platform)} &middot; Python {html.escape(profile.python_version)}</div>

  <div class="kpis">
    <div class="kpi"><div class="kpi-l">Overall Readiness</div><div class="kpi-v" style="color:{overall_color}">{html.escape(profile.overall_readiness)}</div></div>
    <div class="kpi"><div class="kpi-l">Parity Engine</div><div class="kpi-v">{html.escape(profile.recommended_parity_engine)}</div></div>
    <div class="kpi"><div class="kpi-l">Execution / Compute</div><div class="kpi-v">{html.escape(profile.recommended_execution_mode)} / {html.escape(profile.recommended_compute_mode)}</div></div>
    <div class="kpi"><div class="kpi-l">LLM Transport</div><div class="kpi-v" style="color:#38bdf8">{html.escape(profile.recommended_llm_mode)}</div></div>
    <div class="kpi"><div class="kpi-l">Orchestration Strategy</div><div class="kpi-v" style="font-size:15px;color:#c084fc">{html.escape(profile.recommended_orchestration_mode)}</div></div>
  </div>

  <div class="card">
    <table>
      <thead><tr><th>Check</th><th>Category</th><th>Status</th><th>Finding</th><th>Remediation / IT Action</th></tr></thead>
      <tbody>{"".join(rows_html)}</tbody>
    </table>
  </div>

  <div class="rem">
    <h2>Minimal IT / InfoSec Follow-Ups (If Any)</h2>
    {"<ul>" + "".join(remediations_html) + "</ul>" if remediations_html else "<p style='color:#34d399;margin:0'>All probed capabilities are READY — no IT follow-ups required.</p>"}
    {f"<p style='margin:12px 0 0;color:#93a6c8;font-size:13px'>Adapted config written to: <code>{html.escape(str(adapted_config_path))}</code></p>" if adapted_config_path else ""}
  </div>
</div>
</body>
</html>
"""
    destination.write_text(doc, encoding="utf-8")
    return destination


# ---------------------------------------------------------------------------
# v0.9.2 Interactive Guided Enterprise Setup & Live Connectivity Pre-Flight
# ---------------------------------------------------------------------------


@dataclass
class ConnectivityCheckResult:
    """Result of a live pre-flight TLS / Proxy / Auth health check against an enterprise endpoint."""

    target: str
    ok: bool
    diagnosis: str  # 'OK', 'TLS_CERT_ERROR', 'AUTH_401_403', 'PROXY_OR_DNS_ERROR', 'HTTP_ERROR'
    status_code: int | None = None
    message: str = ""
    remediation: str = ""


def check_endpoint_connectivity(
    url: str,
    *,
    headers: dict[str, str] | None = None,
    ca_bundle_path: str | None = None,
    timeout_seconds: float = 10.0,
    session: requests.Session | None = None,
) -> ConnectivityCheckResult:
    """Execute a live read-only GET pre-flight check with actionable corporate TLS/Proxy/Auth diagnosis."""
    sess = session or requests.Session()
    verify: bool | str = (
        ca_bundle_path
        or os.environ.get("REQUESTS_CA_BUNDLE")
        or os.environ.get("SSL_CERT_FILE")
        or True
    )
    try:
        resp = sess.get(url, headers=headers or {}, timeout=timeout_seconds, verify=verify)
        if 200 <= resp.status_code < 400:
            return ConnectivityCheckResult(
                target=url,
                ok=True,
                diagnosis="OK",
                status_code=resp.status_code,
                message=f"Endpoint reachable (HTTP {resp.status_code}).",
            )
        if resp.status_code in (401, 403):
            return ConnectivityCheckResult(
                target=url,
                ok=False,
                diagnosis="AUTH_401_403",
                status_code=resp.status_code,
                message=f"Authentication/RBAC rejected (HTTP {resp.status_code}).",
                remediation="Verify token/PAT/OAuth M2M secret, auth header name, and corporate gateway RBAC scopes.",
            )
        return ConnectivityCheckResult(
            target=url,
            ok=False,
            diagnosis="HTTP_ERROR",
            status_code=resp.status_code,
            message=f"Endpoint returned HTTP {resp.status_code}.",
            remediation="Confirm base URL path and serving endpoint / gateway route.",
        )
    except requests.exceptions.SSLError as exc:
        return ConnectivityCheckResult(
            target=url,
            ok=False,
            diagnosis="TLS_CERT_ERROR",
            message=f"TLS certificate verification failed: {exc}",
            remediation="Set REQUESTS_CA_BUNDLE=/path/to/corp-root-ca.pem (export your corporate proxy root CA).",
        )
    except (requests.exceptions.ProxyError, requests.exceptions.ConnectionError, requests.exceptions.Timeout) as exc:
        return ConnectivityCheckResult(
            target=url,
            ok=False,
            diagnosis="PROXY_OR_DNS_ERROR",
            message=f"Network/Proxy connection failed: {exc}",
            remediation="Verify VPN/PrivateLink connectivity, HTTPS_PROXY, and NO_PROXY allowlists.",
        )
    except Exception as exc:  # noqa: BLE001
        return ConnectivityCheckResult(
            target=url,
            ok=False,
            diagnosis="HTTP_ERROR",
            message=f"{type(exc).__name__}: {exc}",
            remediation="Inspect endpoint URL and network configuration.",
        )


def write_acl_env_file(env_path: Path, entries: dict[str, str]) -> Path:
    """Write a local `.env` file restricted strictly to the current user (0600 on POSIX, icacls on Windows)."""
    dest = Path(env_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    lines = [f"{k}={v}" for k, v in entries.items() if v]
    dest.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    if platform.system() == "Windows":
        username = os.environ.get("USERNAME") or ""
        if username:
            with contextlib.suppress(OSError):
                subprocess.run(
                    ["icacls", str(dest), "/inheritance:r", "/grant:r", f"{username}:(R,W)"],
                    check=False,
                    capture_output=True,
                )
    else:
        with contextlib.suppress(OSError):
            os.chmod(dest, 0o600)
    return dest


@dataclass
class InteractiveSetupResult:
    """Outcome of running `stratashift probe --interactive` guided enterprise setup."""

    profile: EnvironmentProfile
    adapted_config: MigrationConfig
    env_file: Path | None = None
    config_file: Path | None = None
    connectivity_checks: list[ConnectivityCheckResult] = field(default_factory=list)


def run_interactive_probe_wizard(
    *,
    prompt_fn: Callable[[str, str], str],
    secret_prompt_fn: Callable[[str], str],
    out_config: Path = Path("migration.adapted.yaml"),
    env_out: Path | None = Path(".env"),
    project_name: str = "enterprise-migration",
    scan_dir: Path | None = None,
    databricks_config_file: Path | None = None,
    run_live_checks: bool = True,
    session: requests.Session | None = None,
) -> InteractiveSetupResult:
    """Guided enterprise setup: probes first, asks ONLY for missing tools/gateways, tests connectivity, and saves ACL-locked config."""
    prober = EnvironmentProber(
        offline=not run_live_checks,
        scan_dir=scan_dir,
        databricks_config_file=databricks_config_file,
        session=session,
    )
    initial = prober.probe()

    env_updates: dict[str, str] = {}

    # 1. Corporate TLS CA bundle (only prompt if not already active)
    ca_path = initial.detected_ca_bundle or ""
    if not ca_path:
        entered_ca = prompt_fn(
            "Corporate Root CA bundle (.pem) path for SSL inspection (Enter to use system store)",
            "",
        ).strip()
        if entered_ca:
            ca_path = entered_ca
            env_updates["REQUESTS_CA_BUNDLE"] = ca_path

    # 2. Databricks workspace host + auth
    dbx_host = initial.databricks_host or ""
    dbx_token = ""
    if not dbx_host:
        entered_host = prompt_fn(
            "Databricks workspace URL (e.g. https://adb-xxxx.azuredatabricks.net, Enter to skip)",
            "",
        ).strip().rstrip("/")
        if entered_host:
            dbx_host = entered_host
            env_updates["DATABRICKS_HOST"] = dbx_host
            tok = secret_prompt_fn("Databricks PAT token (hidden, Enter to skip / use OAuth M2M)").strip()
            if tok:
                dbx_token = tok
                env_updates["DATABRICKS_TOKEN"] = tok

    # 3. Corporate AI / LLM transport selection
    default_llm = initial.recommended_llm_mode if initial.recommended_llm_mode != "mcp_byo_agent" else "zero_llm_mcp"
    llm_choice = prompt_fn(
        "Permitted AI transport [databricks_fmapi / enterprise_gateway / azure_openai / aws_bedrock / vertex_ai / gemini_interactions / zero_llm_mcp]",
        default_llm,
    ).strip().lower()

    gw_url = ""
    gw_model = ""
    gw_token = ""
    az_ep = ""
    az_dep = ""
    az_key = ""
    aws_region = ""
    gcp_proj = ""

    if llm_choice == "enterprise_gateway":
        gw_url = prompt_fn("Enterprise AI Gateway base URL (e.g. https://ai-gateway.corp.internal/v1)", "").strip().rstrip("/")
        gw_model = prompt_fn("Approved model name on gateway (e.g. claude-opus-5-5 or gpt-4.1)", "gpt-4.1").strip()
        gw_token = secret_prompt_fn("Enterprise AI Gateway API token (hidden, Enter to skip)").strip()
        if gw_url:
            env_updates["ENTERPRISE_AI_GATEWAY_URL"] = gw_url
        if gw_token:
            env_updates["ENTERPRISE_AI_GATEWAY_TOKEN"] = gw_token
    elif llm_choice == "azure_openai":
        az_ep = prompt_fn("Azure OpenAI endpoint URL (e.g. https://corp.openai.azure.com)", "").strip().rstrip("/")
        az_dep = prompt_fn("Azure OpenAI deployment name", "gpt-4.1").strip()
        az_key = secret_prompt_fn("Azure OpenAI API key (hidden, Enter to skip)").strip()
        if az_ep:
            env_updates["AZURE_OPENAI_ENDPOINT"] = az_ep
        if az_dep:
            env_updates["AZURE_OPENAI_DEPLOYMENT"] = az_dep
        if az_key:
            env_updates["AZURE_OPENAI_API_KEY"] = az_key
    elif llm_choice == "aws_bedrock":
        aws_region = prompt_fn("AWS Bedrock region", os.environ.get("AWS_REGION") or "us-east-1").strip()
        env_updates["AWS_REGION"] = aws_region
    elif llm_choice == "vertex_ai":
        gcp_proj = prompt_fn("GCP Project ID for Vertex AI (uses ADC)", os.environ.get("GOOGLE_CLOUD_PROJECT") or "").strip()
        if gcp_proj:
            env_updates["GOOGLE_CLOUD_PROJECT"] = gcp_proj
    elif llm_choice == "gemini_interactions":
        gkey = secret_prompt_fn("GEMINI_API_KEY (hidden, Enter to skip)").strip()
        if gkey:
            env_updates["GEMINI_API_KEY"] = gkey

    # 4. Target catalog + DLP / Audit Log posture
    default_cat = initial.databricks_catalogs[0] if initial.databricks_catalogs else "enterprise_migration"
    chosen_catalog = prompt_fn("Target Unity Catalog name", default_cat).strip() or default_cat
    audit_path_str = prompt_fn(
        "Outbound LLM audit ledger path (metadata-only JSONL, Enter for .stratashift/outbound_audit.jsonl)",
        ".stratashift/outbound_audit.jsonl",
    ).strip()

    # 5. Live connectivity pre-flight checks (strictly read-only GET pings)
    conn_checks: list[ConnectivityCheckResult] = []
    if run_live_checks:
        if dbx_host and (dbx_token or os.environ.get("DATABRICKS_TOKEN")):
            eff_tok = dbx_token or os.environ.get("DATABRICKS_TOKEN", "")
            conn_checks.append(
                check_endpoint_connectivity(
                    f"{dbx_host}/api/2.0/sql/warehouses",
                    headers={"Authorization": f"Bearer {eff_tok}"},
                    ca_bundle_path=ca_path or None,
                    session=session,
                )
            )
        if llm_choice == "enterprise_gateway" and gw_url:
            hdrs = {"Authorization": f"Bearer {gw_token}"} if gw_token else {}
            conn_checks.append(
                check_endpoint_connectivity(
                    f"{gw_url}/models",
                    headers=hdrs,
                    ca_bundle_path=ca_path or None,
                    session=session,
                )
            )
        elif llm_choice == "azure_openai" and az_ep:
            hdrs = {"api-key": az_key} if az_key else {}
            conn_checks.append(
                check_endpoint_connectivity(
                    f"{az_ep}/openai/deployments?api-version=2024-10-21",
                    headers=hdrs,
                    ca_bundle_path=ca_path or None,
                    session=session,
                )
            )

    # 6. Synthesize final adapted MigrationConfig with DLP & Audit Ledger enabled
    updated_profile = initial.model_copy(
        update={
            "detected_ca_bundle": ca_path or initial.detected_ca_bundle,
            "databricks_host": dbx_host or initial.databricks_host,
            "recommended_llm_mode": "mcp_byo_agent" if llm_choice == "zero_llm_mcp" else llm_choice,
        }
    )
    adapted = build_adapted_config(
        updated_profile,
        project_name=project_name,
        catalog_override=chosen_catalog,
    )
    adapted.models.dlp_scrub_prompts = True
    adapted.models.dlp_redact_pii = True
    if audit_path_str:
        adapted.models.outbound_audit_log = Path(audit_path_str)
    if llm_choice == "enterprise_gateway":
        adapted.models.gateway.base_url = gw_url or adapted.models.gateway.base_url
        if gw_model:
            adapted.models.primary_model = gw_model
            adapted.models.worker_model = gw_model
    elif llm_choice == "azure_openai":
        adapted.models.gateway.base_url = az_ep or adapted.models.gateway.base_url
        if az_dep:
            adapted.models.gateway.azure_deployment = az_dep
            adapted.models.primary_model = az_dep
            adapted.models.worker_model = az_dep
    elif llm_choice == "aws_bedrock" and aws_region:
        adapted.models.gateway.aws_region = aws_region
    elif llm_choice == "vertex_ai" and gcp_proj:
        adapted.models.gateway.gcp_project = gcp_proj
    elif llm_choice == "zero_llm_mcp":
        adapted.models.allow_external_llm = False
        adapted.models.dry_run = True
        env_updates["STRATASHIFT_OFFLINE_ONLY"] = "1"

    saved_env: Path | None = None
    if env_out is not None and env_updates:
        saved_env = write_acl_env_file(env_out, env_updates)

    adapted.to_yaml(out_config)
    return InteractiveSetupResult(
        profile=updated_profile,
        adapted_config=adapted,
        env_file=saved_env,
        config_file=out_config,
        connectivity_checks=conn_checks,
    )
