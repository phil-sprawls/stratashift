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
from dataclasses import dataclass
from typing import Any

import requests

from stratashift.agents.gemini_runtime import AgentResponse, ToolDefinition
from stratashift.config import ModelConfig, sanitize_secret


@dataclass
class _PooledKey:
    """Tracks rate-limit cooldown and retirement state for one gateway API key env var."""

    env_var: str
    token: str
    cooldown_until: float = 0.0
    count_429: int = 0
    retired: bool = False


class _KeyPool:
    """Fast-failover API key pool honoring HTTP 429 Retry-After and retiring exhausted keys."""

    def __init__(self, entries: list[tuple[str, str]], *, max_429_before_retire: int = 3) -> None:
        self._keys: list[_PooledKey] = [
            _PooledKey(env_var=env, token=tok) for env, tok in entries if tok
        ]
        self._max_429 = max(1, max_429_before_retire)
        self._cursor = 0

    @property
    def size(self) -> int:
        return len(self._keys)

    @property
    def active_keys(self) -> list[_PooledKey]:
        return [k for k in self._keys if not k.retired]

    def acquire(self) -> tuple[_PooledKey | None, float]:
        """Return `(selected_key, sleep_seconds_before_use)`.

        Prefers an immediately available (non-retired, non-cooling) key with zero sleep.
        If all non-retired keys are cooling down, returns the soonest-available key and its wait.
        """
        if not self._keys:
            return None, 0.0
        alive = [k for k in self._keys if not k.retired]
        if not alive:
            raise RuntimeError(
                "All API keys in models.gateway.token_env_pool were retired after repeated HTTP 429 responses."
            )
        now = time.monotonic()
        n = len(self._keys)
        for offset in range(n):
            idx = (self._cursor + offset) % n
            cand = self._keys[idx]
            if not cand.retired and cand.cooldown_until <= now:
                self._cursor = idx
                return cand, 0.0

        # Every live key is cooling down; choose the earliest one
        soonest = min(alive, key=lambda k: k.cooldown_until)
        self._cursor = self._keys.index(soonest)
        return soonest, max(0.0, soonest.cooldown_until - now)

    def mark_429(self, key: _PooledKey | None, *, retry_after_seconds: float) -> None:
        """Record a 429 on `key`, rotate cursor to next key, and retire if threshold exceeded."""
        if key is None:
            return
        key.count_429 += 1
        if key.count_429 >= self._max_429:
            key.retired = True
        else:
            key.cooldown_until = time.monotonic() + max(0.0, retry_after_seconds)
        if self._keys:
            self._cursor = (self._keys.index(key) + 1) % len(self._keys)


def _parse_retry_after(header_value: str | None, default_delay: float) -> float:
    if not header_value:
        return default_delay
    cleaned = header_value.strip()
    try:
        return max(0.0, float(cleaned))
    except ValueError:
        return default_delay


class GatewayStreamError(RuntimeError):
    """Raised when an SSE stream emits an explicit error event or terminates prematurely."""


def _parse_anthropic_sse(resp: Any) -> dict[str, Any]:
    """Assemble a canonical Anthropic Messages dict from an SSE `stream=True` response."""
    msg_id = ""
    input_tokens = 0
    output_tokens = 0
    stop_reason = ""
    saw_message_stop = False
    current_event = ""
    blocks: dict[int, dict[str, Any]] = {}
    tool_json_bufs: dict[int, list[str]] = {}

    for raw_line in resp.iter_lines(decode_unicode=True):
        if raw_line is None:
            continue
        line = raw_line.decode("utf-8", errors="replace") if isinstance(raw_line, bytes) else str(raw_line)
        line = line.strip()
        if not line:
            current_event = ""
            continue
        if line.startswith("event:"):
            current_event = line[6:].strip().lower()
            continue
        if not line.startswith("data:"):
            continue
        payload_str = line[5:].strip()
        if not payload_str or payload_str == "[DONE]":
            continue
        try:
            evt = json.loads(payload_str)
        except json.JSONDecodeError:
            if current_event == "error":
                raise GatewayStreamError(f"Anthropic SSE stream error: {payload_str}") from None
            continue

        evt_type = str(evt.get("type") or current_event or "").lower()
        if evt_type == "error" or current_event == "error" or "error" in evt:
            err_detail = evt.get("error") or evt
            raise GatewayStreamError(f"Anthropic SSE stream error: {err_detail}")
        if evt_type == "message_start":
            msg = evt.get("message") or {}
            msg_id = str(msg.get("id") or msg_id)
            usage = msg.get("usage") or {}
            input_tokens = int(usage.get("input_tokens", input_tokens))
            output_tokens = int(usage.get("output_tokens", output_tokens))
        elif evt_type == "content_block_start":
            idx = int(evt.get("index", len(blocks)))
            cb = dict(evt.get("content_block") or {})
            blocks[idx] = cb
            if cb.get("type") == "tool_use":
                tool_json_bufs[idx] = []
        elif evt_type == "content_block_delta":
            idx = int(evt.get("index", 0))
            delta = evt.get("delta") or {}
            dtype = delta.get("type")
            blk = blocks.setdefault(idx, {"type": "text", "text": ""})
            if dtype == "text_delta":
                blk["text"] = str(blk.get("text", "")) + str(delta.get("text", ""))
            elif dtype == "thinking_delta":
                blk["thinking"] = str(blk.get("thinking", "")) + str(delta.get("thinking", ""))
            elif dtype == "input_json_delta":
                tool_json_bufs.setdefault(idx, []).append(str(delta.get("partial_json", "")))
        elif evt_type == "message_delta":
            delta = evt.get("delta") or {}
            if delta.get("stop_reason"):
                stop_reason = str(delta["stop_reason"])
            usage = evt.get("usage") or {}
            if "output_tokens" in usage:
                output_tokens = int(usage["output_tokens"])
            if "input_tokens" in usage:
                input_tokens = int(usage["input_tokens"])
        elif evt_type == "message_stop":
            saw_message_stop = True

    if not saw_message_stop and not stop_reason:
        raise GatewayStreamError(
            "Anthropic SSE stream ended prematurely without message_stop or stop_reason (truncated response)."
        )

    ordered_blocks: list[dict[str, Any]] = []
    for idx in sorted(blocks.keys()):
        blk = blocks[idx]
        if blk.get("type") == "tool_use" and idx in tool_json_bufs:
            raw_json = "".join(tool_json_bufs[idx]).strip()
            if raw_json:
                try:
                    blk["input"] = json.loads(raw_json)
                except json.JSONDecodeError:
                    blk["input"] = {}
        ordered_blocks.append(blk)

    return {
        "id": msg_id,
        "content": ordered_blocks,
        "stop_reason": stop_reason,
        "usage": {"input_tokens": input_tokens, "output_tokens": output_tokens},
    }


def _parse_openai_sse(resp: Any) -> dict[str, Any]:
    """Assemble a canonical OpenAI Chat Completions dict from an SSE `stream=True` response."""
    resp_id = ""
    text_parts: list[str] = []
    tool_calls_acc: dict[int, dict[str, Any]] = {}
    usage: dict[str, Any] = {}
    finish_reason = ""
    saw_done = False

    for raw_line in resp.iter_lines(decode_unicode=True):
        if raw_line is None:
            continue
        line = raw_line.decode("utf-8", errors="replace") if isinstance(raw_line, bytes) else str(raw_line)
        line = line.strip()
        if not line or not line.startswith("data:"):
            continue
        payload_str = line[5:].strip()
        if not payload_str:
            continue
        if payload_str == "[DONE]":
            saw_done = True
            continue
        try:
            chunk = json.loads(payload_str)
        except json.JSONDecodeError:
            continue

        if "error" in chunk:
            raise GatewayStreamError(f"OpenAI SSE stream error: {chunk['error']}")

        resp_id = str(chunk.get("id") or resp_id)
        if chunk.get("usage"):
            usage = dict(chunk["usage"])
        for ch in chunk.get("choices") or []:
            if ch.get("finish_reason"):
                finish_reason = str(ch["finish_reason"])
            delta = ch.get("delta") or {}
            if delta.get("content"):
                text_parts.append(str(delta["content"]))
            for tc in delta.get("tool_calls") or []:
                idx = int(tc.get("index", 0))
                slot = tool_calls_acc.setdefault(
                    idx,
                    {"id": "", "type": "function", "function": {"name": "", "arguments": ""}},
                )
                if tc.get("id"):
                    slot["id"] = str(tc["id"])
                fn = tc.get("function") or {}
                if fn.get("name"):
                    slot["function"]["name"] += str(fn["name"])
                if fn.get("arguments"):
                    slot["function"]["arguments"] += str(fn["arguments"])

    if not saw_done and not finish_reason:
        raise GatewayStreamError(
            "OpenAI SSE stream ended prematurely without [DONE] or finish_reason (truncated response)."
        )

    msg: dict[str, Any] = {"role": "assistant", "content": "".join(text_parts)}
    if tool_calls_acc:
        msg["tool_calls"] = [tool_calls_acc[i] for i in sorted(tool_calls_acc.keys())]
    return {
        "id": resp_id,
        "choices": [{"message": msg, "finish_reason": finish_reason}],
        "usage": usage,
    }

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
        if not resolved_base and not self.gw.url_template:
            raise ValueError(
                "EnterpriseGatewayBackend requires `models.gateway.base_url` or `models.gateway.url_template` "
                "to be configured (or DATABRICKS_HOST / AZURE_OPENAI_ENDPOINT for cloud presets)."
            )
        self._base_url = (resolved_base or "").rstrip("/")
        self._session = session or requests.Session()
        self._rate_limiter = _AsyncRateLimiter(self.gw.requests_per_minute)
        self._bedrock_client: Any | None = None
        self._key_pool = self._init_key_pool()

    def _init_key_pool(self) -> _KeyPool:
        entries: list[tuple[str, str]] = []
        if self.gw.token_env_pool:
            for env_name in self.gw.token_env_pool:
                tok = sanitize_secret(os.environ.get(env_name))
                if tok:
                    entries.append((env_name, tok))
        else:
            candidates = [self.gw.token_env]
            if self.gw.provider == "databricks_fmapi":
                candidates.append("DATABRICKS_TOKEN")
            elif self.gw.provider == "azure_openai":
                candidates.append("AZURE_OPENAI_API_KEY")
            candidates.extend(["ANTHROPIC_API_KEY", "OPENAI_API_KEY"])
            for env_name in candidates:
                tok = sanitize_secret(os.environ.get(env_name))
                if tok:
                    entries.append((env_name, tok))
                    break
        return _KeyPool(entries, max_429_before_retire=self.gw.max_429_before_retire)

    def _resolve_url(
        self,
        endpoint: str,
        *,
        model: str = "",
        deployment: str = "",
    ) -> str:
        if self.gw.url_template:
            return self.gw.url_template.format(
                base_url=self._base_url,
                model=model,
                deployment=deployment or model,
                endpoint=endpoint.lstrip("/"),
            )
        return f"{self._base_url}{endpoint}"

    def _build_headers(self, *, token_override: str | None = None) -> dict[str, str]:
        if token_override is not None:
            token = sanitize_secret(token_override)
        else:
            token = sanitize_secret(
                os.environ.get(self.gw.token_env)
                or (os.environ.get("DATABRICKS_TOKEN") if self.gw.provider == "databricks_fmapi" else None)
                or (os.environ.get("AZURE_OPENAI_API_KEY") if self.gw.provider == "azure_openai" else None)
                or os.environ.get("ANTHROPIC_API_KEY")
                or os.environ.get("OPENAI_API_KEY")
                or ""
            )
        headers: dict[str, str] = {
            "Content-Type": "application/json",
            **{k: sanitize_secret(v) for k, v in self.gw.extra_headers.items()},
        }
        if token:
            if self.gw.api_key_header:
                headers[self.gw.api_key_header] = token
            elif self.gw.provider == "azure_openai" and self.gw.auth_header_name == "Authorization":
                headers["api-key"] = token
            elif self.gw.auth_scheme:
                headers[self.gw.auth_header_name] = f"{self.gw.auth_scheme} {token}"
            else:
                headers[self.gw.auth_header_name] = token
        if self.gw.provider == "anthropic_gateway":
            headers.setdefault("anthropic-version", self.gw.anthropic_version)
        return headers

    def _post_json_sync(
        self,
        endpoint: str,
        payload: dict[str, Any],
        *,
        model: str = "",
        deployment: str = "",
        stream_format: str | None = None,
    ) -> dict[str, Any]:
        url = self._resolve_url(endpoint, model=model, deployment=deployment)
        verify: bool | str = (
            self.gw.ca_bundle_path
            or os.environ.get("REQUESTS_CA_BUNDLE")
            or os.environ.get("SSL_CERT_FILE")
            or True
        )
        cert = self.gw.client_cert_path
        use_stream = bool(self.gw.stream and stream_format in ("anthropic", "openai"))
        req_payload = {**payload, "stream": True} if use_stream else payload

        # Allow enough total attempts to cycle across a pooled key set on 429s
        max_attempts = max(self.gw.max_retries + 1, self._key_pool.size * (self.gw.max_429_before_retire + 1))
        last_err: Exception | None = None

        for attempt in range(max_attempts):
            pooled_key, wait_sec = self._key_pool.acquire()
            if wait_sec > 0:
                time.sleep(min(wait_sec, 30.0))
            headers = self._build_headers(
                token_override=pooled_key.token if pooled_key is not None else None
            )
            try:
                post_kwargs: dict[str, Any] = {
                    "headers": headers,
                    "json": req_payload,
                    "timeout": self.gw.timeout_seconds,
                    "verify": verify,
                    "cert": cert,
                }
                if use_stream:
                    post_kwargs["stream"] = True
                resp = self._session.post(url, **post_kwargs)

                if resp.status_code == 429:
                    retry_after = _parse_retry_after(
                        resp.headers.get("Retry-After"), default_delay=float(2.0**min(attempt, 5))
                    )
                    if self._key_pool.size > 1:
                        self._key_pool.mark_429(pooled_key, retry_after_seconds=retry_after)
                        # Fail fast to the next healthy key in the pool!
                        if self._key_pool.active_keys and attempt + 1 < max_attempts:
                            continue
                    elif attempt < self.gw.max_retries:
                        time.sleep(min(retry_after, 30.0))
                        continue
                    resp.raise_for_status()

                if resp.status_code in (502, 503, 504) and attempt < self.gw.max_retries:
                    delay = _parse_retry_after(resp.headers.get("Retry-After"), default_delay=float(2.0**attempt))
                    time.sleep(min(delay, 30.0))
                    continue

                resp.raise_for_status()
                if use_stream:
                    if stream_format == "anthropic":
                        return _parse_anthropic_sse(resp)
                    return _parse_openai_sse(resp)
                return dict(resp.json())
            except GatewayStreamError:
                raise
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                if attempt < self.gw.max_retries:
                    time.sleep(min(2.0**attempt, 20.0))
                    continue
                raise RuntimeError(
                    f"Enterprise AI Gateway call failed ({url}) after {attempt + 1} attempts: {exc}"
                ) from exc

        raise RuntimeError(f"Enterprise AI Gateway call failed: {last_err}")

    async def _post_json(
        self,
        endpoint: str,
        payload: dict[str, Any],
        *,
        model: str = "",
        deployment: str = "",
        stream_format: str | None = None,
    ) -> dict[str, Any]:
        await self._rate_limiter.acquire()
        return await asyncio.to_thread(
            self._post_json_sync,
            endpoint,
            payload,
            model=model,
            deployment=deployment,
            stream_format=stream_format,
        )

    def _scrub_tool_json(self, result_obj: Any) -> str:
        raw_text = json.dumps(result_obj, default=str)
        if self.config.dlp_scrub_prompts:
            from stratashift.security import scrub_outbound_text

            raw_text = scrub_outbound_text(
                raw_text, redact_pii=self.config.dlp_redact_pii
            ).scrubbed_text
        return raw_text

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
        total_cache_read = 0
        total_cache_create = 0
        tool_calls_executed = 0
        tool_trace: list[dict[str, Any]] = []
        last_id = ""
        final_text = ""

        budget = _THINKING_BUDGETS.get(thinking_level, 8192)
        max_tokens = max(self.config.max_output_tokens, budget + 2048)

        for _turn in range(max_turns):
            system_payload: Any = (
                [
                    {
                        "type": "text",
                        "text": system_instruction,
                        "cache_control": {"type": "ephemeral"},
                    }
                ]
                if self.gw.prompt_caching
                else system_instruction
            )
            payload: dict[str, Any] = {
                "model": model,
                "max_tokens": max_tokens,
                "system": system_payload,
                "messages": messages,
            }
            if thinking_level in ("high", "xhigh"):
                payload["thinking"] = {"type": "enabled", "budget_tokens": budget}
            if anthropic_tools:
                if self.gw.prompt_caching:
                    cached_tools = [dict(t) for t in anthropic_tools]
                    cached_tools[-1]["cache_control"] = {"type": "ephemeral"}
                    payload["tools"] = cached_tools
                else:
                    payload["tools"] = anthropic_tools

            data = await self._post_json(
                "/messages",
                payload,
                model=model,
                stream_format="anthropic",
            )
            last_id = str(data.get("id", ""))
            stop_reason = str(data.get("stop_reason") or "")
            usage = data.get("usage") or {}
            total_in += int(usage.get("input_tokens", 0))
            total_out += int(usage.get("output_tokens", 0))
            total_cache_read += int(usage.get("cache_read_input_tokens", 0))
            total_cache_create += int(usage.get("cache_creation_input_tokens", 0))

            if stop_reason in ("max_tokens", "model_context_window_exceeded", "refusal"):
                raise RuntimeError(
                    f"Anthropic gateway response truncated/halted (stop_reason={stop_reason!r}); "
                    "refusing to treat incomplete output as a valid module."
                )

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
                        "content": self._scrub_tool_json(result_obj),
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
            stop_reason=stop_reason if "stop_reason" in locals() else "",
            cache_read_input_tokens=total_cache_read,
            cache_creation_input_tokens=total_cache_create,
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
            deployment = ""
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
            data = await self._post_json(
                endpoint,
                payload,
                model=model,
                deployment=deployment,
                stream_format="openai",
            )
            last_id = str(data.get("id", ""))
            usage = data.get("usage") or {}
            total_in += int(usage.get("prompt_tokens", 0))
            total_out += int(usage.get("completion_tokens", 0))

            choices = data.get("choices") or []
            if not choices:
                break
            finish_reason = str(choices[0].get("finish_reason") or "")
            if finish_reason in ("length", "content_filter"):
                raise RuntimeError(
                    f"OpenAI gateway response truncated/filtered (finish_reason={finish_reason!r}); "
                    "refusing to treat incomplete output as a valid module."
                )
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
                        "content": self._scrub_tool_json(result_obj),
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
            stop_reason=finish_reason if "finish_reason" in locals() else "",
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
            br_stop = str(data.get("stopReason") or "")
            if br_stop in ("max_tokens", "guardrail_intervened", "content_filtered"):
                raise RuntimeError(
                    f"AWS Bedrock response truncated/halted (stopReason={br_stop!r}); "
                    "refusing to treat incomplete output as a valid module."
                )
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
                scrubbed_obj = json.loads(self._scrub_tool_json(result_obj))
                result_blocks.append(
                    {
                        "toolResult": {
                            "toolUseId": str(tu.get("toolUseId", "")),
                            "content": [{"json": scrubbed_obj if isinstance(scrubbed_obj, dict) else {"result": scrubbed_obj}}],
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
