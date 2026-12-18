"""Enterprise AI Gateway backend supporting Claude Opus 5.5 and OpenAI-compatible gateways.

Supports:
- Anthropic Messages API (`/v1/messages`) via corporate AI gateways (e.g., Claude Code / Opus 5.5)
- OpenAI Chat Completions API (`/v1/chat/completions`) via LiteLLM, Kong, Apigee, Azure APIM, Portkey
- Corporate TLS CA bundles (`ca_bundle_path`), mTLS client certs, custom chargeback headers,
  adaptive 429/5xx retry with `Retry-After`, and client-side rate limiting.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from typing import Any

import requests

from stratashift.agents.gemini_runtime import AgentResponse, ToolDefinition
from stratashift.config import ModelConfig

# Map StrataShift thinking levels to Anthropic extended thinking budgets
_THINKING_BUDGETS: dict[str, int] = {
    "low": 2048,
    "medium": 6144,
    "high": 16384,
    "xhigh": 32768,
}


class _AsyncRateLimiter:
    """Simple async token-bucket rate limiter protecting corporate AI gateway quotas."""

    def __init__(self, requests_per_minute: int) -> None:
        self._min_interval = 60.0 / max(1, requests_per_minute)
        self._lock = asyncio.Lock()
        self._last_ts = 0.0

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            wait = self._min_interval - (now - self._last_ts)
            if wait > 0:
                await asyncio.sleep(wait)
            self._last_ts = time.monotonic()


class EnterpriseGatewayBackend:
    """Routes multi-turn agent tool loops through an Enterprise AI Gateway."""

    def __init__(
        self,
        config: ModelConfig,
        *,
        session: requests.Session | None = None,
    ) -> None:
        self.config = config
        self.gw = config.gateway
        resolved_base = self.gw.base_url
        if not resolved_base and self.gw.provider == "databricks_fmapi":
            dbx_host = (os.environ.get("DATABRICKS_HOST") or "").rstrip("/")
            if dbx_host:
                resolved_base = f"{dbx_host}/serving-endpoints"
        elif not resolved_base and self.gw.provider == "azure_openai":
            az_ep = (os.environ.get("AZURE_OPENAI_ENDPOINT") or "").rstrip("/")
            if az_ep:
                resolved_base = az_ep
        elif self.gw.provider == "aws_bedrock":
            region = (
                self.gw.aws_region
                or os.environ.get("AWS_REGION")
                or os.environ.get("AWS_DEFAULT_REGION")
                or "us-east-1"
            )
            resolved_base = resolved_base or f"https://bedrock-runtime.{region}.amazonaws.com"
        if not resolved_base:
            raise ValueError(
                "EnterpriseGatewayBackend requires `models.gateway.base_url` to be configured "
                "(or DATABRICKS_HOST / AZURE_OPENAI_ENDPOINT for cloud presets)."
            )
        self._base_url = resolved_base.rstrip("/")
        self._session = session or requests.Session()
        self._rate_limiter = _AsyncRateLimiter(self.gw.requests_per_minute)
        self._bedrock_client: Any | None = None

    def _build_headers(self) -> dict[str, str]:
        token = (
            os.environ.get(self.gw.token_env)
            or (os.environ.get("DATABRICKS_TOKEN") if self.gw.provider == "databricks_fmapi" else None)
            or (os.environ.get("AZURE_OPENAI_API_KEY") if self.gw.provider == "azure_openai" else None)
            or os.environ.get("ANTHROPIC_API_KEY")
            or os.environ.get("OPENAI_API_KEY")
            or ""
        )
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            **self.gw.extra_headers,
        }
        if token:
            if self.gw.provider == "azure_openai" and self.gw.auth_header_name == "Authorization":
                headers["api-key"] = token
            elif self.gw.auth_scheme:
                headers[self.gw.auth_header_name] = f"{self.gw.auth_scheme} {token}"
            else:
                headers[self.gw.auth_header_name] = token
        if self.gw.provider == "anthropic_gateway":
            headers.setdefault("anthropic-version", self.gw.anthropic_version)
        return headers

    def _post_json_sync(self, endpoint: str, payload: dict[str, Any]) -> dict[str, Any]:
        url = f"{self._base_url}{endpoint}"
        verify: bool | str = (
            self.gw.ca_bundle_path
            or os.environ.get("REQUESTS_CA_BUNDLE")
            or os.environ.get("SSL_CERT_FILE")
            or True
        )
        cert = self.gw.client_cert_path
        headers = self._build_headers()

        last_err: Exception | None = None
        for attempt in range(self.gw.max_retries + 1):
            try:
                resp = self._session.post(
                    url,
                    headers=headers,
                    json=payload,
                    timeout=self.gw.timeout_seconds,
                    verify=verify,
                    cert=cert,
                )
                if resp.status_code in (429, 502, 503, 504) and attempt < self.gw.max_retries:
                    retry_after = resp.headers.get("Retry-After")
                    delay = float(retry_after) if retry_after and retry_after.isdigit() else (2.0**attempt)
                    time.sleep(min(delay, 30.0))
                    continue
                resp.raise_for_status()
                return dict(resp.json())
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                if attempt < self.gw.max_retries:
                    time.sleep(min(2.0**attempt, 20.0))
                    continue
                raise RuntimeError(
                    f"Enterprise AI Gateway call failed ({url}) after {attempt + 1} attempts: {exc}"
                ) from exc

        raise RuntimeError(f"Enterprise AI Gateway call failed: {last_err}")

    async def _post_json(self, endpoint: str, payload: dict[str, Any]) -> dict[str, Any]:
        await self._rate_limiter.acquire()
        return await asyncio.to_thread(self._post_json_sync, endpoint, payload)

    async def _execute_tool(
        self,
        tool_map: dict[str, Any],
        name: str,
        arguments: dict[str, Any],
    ) -> Any:
        handler = tool_map.get(name)
        if handler is None:
            return {"error": f"Unknown tool: {name}"}
        try:
            if asyncio.iscoroutinefunction(handler):
                return await handler(**arguments)
            return await asyncio.to_thread(handler, **arguments)
        except Exception as exc:  # noqa: BLE001
            return {"error": f"{type(exc).__name__}: {exc}"}

    async def _run_anthropic_gateway(
        self,
        *,
        model: str,
        thinking_level: str,
        system_instruction: str,
        prompt: str,
        tools: list[ToolDefinition],
        max_turns: int,
    ) -> AgentResponse:
        started = time.perf_counter()
        tool_map = {t.name: t.handler for t in tools}
        anthropic_tools = [
            {
                "name": t.name,
                "description": t.description,
                "input_schema": t.parameters,
            }
            for t in tools
        ]
        messages: list[dict[str, Any]] = [{"role": "user", "content": prompt}]
        total_in = 0
        total_out = 0
        tool_calls_executed = 0
        tool_trace: list[dict[str, Any]] = []
        last_id = ""
        final_text = ""

        budget = _THINKING_BUDGETS.get(thinking_level, 8192)
        max_tokens = max(self.config.max_output_tokens, budget + 2048)

        for _turn in range(max_turns):
            payload: dict[str, Any] = {
                "model": model,
                "max_tokens": max_tokens,
                "system": system_instruction,
                "messages": messages,
            }
            if thinking_level in ("high", "xhigh"):
                payload["thinking"] = {"type": "enabled", "budget_tokens": budget}
            if anthropic_tools:
                payload["tools"] = anthropic_tools

            data = await self._post_json("/messages", payload)
            last_id = str(data.get("id", ""))
            usage = data.get("usage") or {}
            total_in += int(usage.get("input_tokens", 0))
            total_out += int(usage.get("output_tokens", 0))

            content_blocks = data.get("content") or []
            text_parts = [
                str(b.get("text", ""))
                for b in content_blocks
                if isinstance(b, dict) and b.get("type") == "text"
            ]
            if text_parts:
                final_text = "\n".join(text_parts)

            tool_uses = [
                b for b in content_blocks if isinstance(b, dict) and b.get("type") == "tool_use"
            ]
            if not tool_uses:
                break

            messages.append({"role": "assistant", "content": content_blocks})
            tool_results: list[dict[str, Any]] = []
            for tu in tool_uses:
                fn_name = str(tu.get("name", ""))
                fn_args = dict(tu.get("input") or {})
                result_obj = await self._execute_tool(tool_map, fn_name, fn_args)
                tool_calls_executed += 1
                tool_trace.append({"tool": fn_name, "arguments": fn_args})
                tool_results.append(
                    {
                        "type": "tool_result",
                        "tool_use_id": str(tu.get("id", "")),
                        "content": json.dumps(result_obj, default=str),
                    }
                )
            messages.append({"role": "user", "content": tool_results})

        return AgentResponse(
            text=final_text,
            model=model,
            interaction_id=last_id,
            tool_calls_executed=tool_calls_executed,
            input_tokens=total_in,
            output_tokens=total_out,
            duration_ms=(time.perf_counter() - started) * 1000.0,
            tool_trace=tool_trace,
        )

    async def _run_openai_gateway(
        self,
        *,
        model: str,
        thinking_level: str,
        system_instruction: str,
        prompt: str,
        tools: list[ToolDefinition],
        max_turns: int,
    ) -> AgentResponse:
        del thinking_level
        started = time.perf_counter()
        tool_map = {t.name: t.handler for t in tools}
        openai_tools = [
            {
                "type": "function",
                "function": {
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.parameters,
                },
            }
            for t in tools
        ]
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": system_instruction},
            {"role": "user", "content": prompt},
        ]
        total_in = 0
        total_out = 0
        tool_calls_executed = 0
        tool_trace: list[dict[str, Any]] = []
        last_id = ""
        final_text = ""

        for _turn in range(max_turns):
            payload: dict[str, Any] = {
                "model": model,
                "messages": messages,
                "max_tokens": self.config.max_output_tokens,
            }
            if openai_tools:
                payload["tools"] = openai_tools

            endpoint = "/chat/completions"
            if self.gw.provider == "azure_openai":
                deployment = (
                    self.gw.azure_deployment
                    or os.environ.get("AZURE_OPENAI_DEPLOYMENT")
                    or model
                )
                endpoint = (
                    f"/openai/deployments/{deployment}/chat/completions"
                    f"?api-version={self.gw.azure_api_version}"
                )
            data = await self._post_json(endpoint, payload)
            last_id = str(data.get("id", ""))
            usage = data.get("usage") or {}
            total_in += int(usage.get("prompt_tokens", 0))
            total_out += int(usage.get("completion_tokens", 0))

            choices = data.get("choices") or []
            if not choices:
                break
            msg = choices[0].get("message") or {}
            if msg.get("content"):
                final_text = str(msg["content"])

            tool_calls = msg.get("tool_calls") or []
            if not tool_calls:
                break

            messages.append(msg)
            for tc in tool_calls:
                fn = tc.get("function") or {}
                fn_name = str(fn.get("name", ""))
                raw_args = fn.get("arguments") or "{}"
                fn_args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
                result_obj = await self._execute_tool(tool_map, fn_name, fn_args)
                tool_calls_executed += 1
                tool_trace.append({"tool": fn_name, "arguments": fn_args})
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": str(tc.get("id", "")),
                        "name": fn_name,
                        "content": json.dumps(result_obj, default=str),
                    }
                )

        return AgentResponse(
            text=final_text,
            model=model,
            interaction_id=last_id,
            tool_calls_executed=tool_calls_executed,
            input_tokens=total_in,
            output_tokens=total_out,
            duration_ms=(time.perf_counter() - started) * 1000.0,
            tool_trace=tool_trace,
        )

    async def _run_aws_bedrock(
        self,
        *,
        model: str,
        thinking_level: str,
        system_instruction: str,
        prompt: str,
        tools: list[ToolDefinition],
        max_turns: int,
    ) -> AgentResponse:
        """Invoke AWS Bedrock Converse API via boto3 (IAM / SSO / VPC PrivateLink)."""
        del thinking_level
        started = time.perf_counter()
        if self._bedrock_client is None:
            try:
                import boto3  # type: ignore[import-not-found,import-untyped]
            except ImportError as exc:
                raise ImportError(
                    "provider='aws_bedrock' requires boto3 (`pip install boto3`)."
                ) from exc
            region = (
                self.gw.aws_region
                or os.environ.get("AWS_REGION")
                or os.environ.get("AWS_DEFAULT_REGION")
                or "us-east-1"
            )
            verify_arg: bool | str = (
                self.gw.ca_bundle_path
                or os.environ.get("REQUESTS_CA_BUNDLE")
                or os.environ.get("SSL_CERT_FILE")
                or True
            )
            client_kwargs: dict[str, Any] = {"region_name": region, "verify": verify_arg}
            if self.gw.base_url:
                client_kwargs["endpoint_url"] = self.gw.base_url.rstrip("/")
            self._bedrock_client = boto3.client("bedrock-runtime", **client_kwargs)

        tool_map = {t.name: t.handler for t in tools}
        tool_config = (
            {
                "tools": [
                    {
                        "toolSpec": {
                            "name": t.name,
                            "description": t.description,
                            "inputSchema": {"json": t.parameters},
                        }
                    }
                    for t in tools
                ]
            }
            if tools
            else None
        )
        messages: list[dict[str, Any]] = [{"role": "user", "content": [{"text": prompt}]}]
        total_in = 0
        total_out = 0
        tool_calls_executed = 0
        tool_trace: list[dict[str, Any]] = []
        final_text = ""

        for _turn in range(max_turns):
            await self._rate_limiter.acquire()
            req: dict[str, Any] = {
                "modelId": model,
                "system": [{"text": system_instruction}],
                "messages": messages,
                "inferenceConfig": {"maxTokens": min(self.config.max_output_tokens, 8192)},
            }
            if tool_config:
                req["toolConfig"] = tool_config

            data = await asyncio.to_thread(self._bedrock_client.converse, **req)
            usage = data.get("usage") or {}
            total_in += int(usage.get("inputTokens", 0))
            total_out += int(usage.get("outputTokens", 0))

            assistant_msg = (data.get("output") or {}).get("message") or {}
            content_blocks = assistant_msg.get("content") or []
            text_parts = [str(b["text"]) for b in content_blocks if isinstance(b, dict) and "text" in b]
            if text_parts:
                final_text = "\n".join(text_parts)

            tool_uses = [b["toolUse"] for b in content_blocks if isinstance(b, dict) and "toolUse" in b]
            if not tool_uses:
                break

            messages.append({"role": "assistant", "content": content_blocks})
            result_blocks: list[dict[str, Any]] = []
            for tu in tool_uses:
                fn_name = str(tu.get("name", ""))
                fn_args = dict(tu.get("input") or {})
                result_obj = await self._execute_tool(tool_map, fn_name, fn_args)
                tool_calls_executed += 1
                tool_trace.append({"tool": fn_name, "arguments": fn_args})
                result_blocks.append(
                    {
                        "toolResult": {
                            "toolUseId": str(tu.get("toolUseId", "")),
                            "content": [{"json": result_obj if isinstance(result_obj, dict) else {"result": result_obj}}],
                        }
                    }
                )
            messages.append({"role": "user", "content": result_blocks})

        return AgentResponse(
            text=final_text,
            model=model,
            interaction_id=f"bedrock-{model}",
            tool_calls_executed=tool_calls_executed,
            input_tokens=total_in,
            output_tokens=total_out,
            duration_ms=(time.perf_counter() - started) * 1000.0,
            tool_trace=tool_trace,
        )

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
        import hashlib
        from pathlib import Path

        from stratashift.security import (
            OutboundAuditLogger,
            is_offline_only_enforced,
            scrub_outbound_text,
        )

        if not self.config.allow_external_llm or is_offline_only_enforced():
            raise PermissionError(
                "Outbound LLM call blocked by Zero-LLM kill-switch "
                "(STRATASHIFT_OFFLINE_ONLY=1 or models.allow_external_llm=False)."
            )

        redactions = 0
        redaction_cats: list[str] = []
        if self.config.dlp_scrub_prompts:
            sc_p = scrub_outbound_text(prompt, redact_pii=self.config.dlp_redact_pii)
            sc_s = scrub_outbound_text(system_instruction, redact_pii=self.config.dlp_redact_pii)
            prompt = sc_p.scrubbed_text
            system_instruction = sc_s.scrubbed_text
            redactions = sc_p.redactions_count + sc_s.redactions_count
            redaction_cats = sorted(set(sc_p.categories_found + sc_s.categories_found))

        role = str((context or {}).get("role", ""))
        prompt_hash = hashlib.sha256(prompt.encode("utf-8")).hexdigest()
        env_audit = (os.environ.get("STRATASHIFT_AUDIT_LOG") or "").strip()
        audit_path = self.config.outbound_audit_log or (Path(env_audit) if env_audit else None)
        audit_logger = OutboundAuditLogger(audit_path) if audit_path else None

        tool_list = tools or []
        try:
            if self.gw.provider == "anthropic_gateway":
                resp = await self._run_anthropic_gateway(
                    model=model,
                    thinking_level=thinking_level,
                    system_instruction=system_instruction,
                    prompt=prompt,
                    tools=tool_list,
                    max_turns=max_turns,
                )
            elif self.gw.provider == "aws_bedrock":
                resp = await self._run_aws_bedrock(
                    model=model,
                    thinking_level=thinking_level,
                    system_instruction=system_instruction,
                    prompt=prompt,
                    tools=tool_list,
                    max_turns=max_turns,
                )
            else:
                resp = await self._run_openai_gateway(
                    model=model,
                    thinking_level=thinking_level,
                    system_instruction=system_instruction,
                    prompt=prompt,
                    tools=tool_list,
                    max_turns=max_turns,
                )
            if audit_logger is not None:
                audit_logger.record(
                    provider=self.gw.provider,
                    endpoint=self._base_url,
                    model=resp.model or model,
                    prompt_sha256=prompt_hash,
                    redactions_applied=redactions,
                    redaction_categories=redaction_cats,
                    input_tokens=resp.input_tokens,
                    output_tokens=resp.output_tokens,
                    status="ok",
                    role=role,
                )
            return resp
        except Exception as exc:
            if audit_logger is not None:
                audit_logger.record(
                    provider=self.gw.provider,
                    endpoint=self._base_url,
                    model=model,
                    prompt_sha256=prompt_hash,
                    redactions_applied=redactions,
                    redaction_categories=redaction_cats,
                    status=f"error:{type(exc).__name__}",
                    role=role,
                )
            raise
