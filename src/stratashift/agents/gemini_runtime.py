"""Gemini 4 Interactions API runtime for Neon orchestrator and Hydrogen subagent swarms.

Built strictly against the current Google GenAI SDK (`from google import genai`)
and the Interactions API `steps` schema:
- Primary orchestrator & escalation debugger: `gemini-4-neon`
- Parallel worker swarm subagents: `gemini-4-hydrogen`
- Controls reasoning depth via `generation_config={"thinking_level": ...}`
- Omits deprecated sampling params (`temperature`, `top_p`, `top_k`)
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from stratashift.config import ModelConfig, sanitize_secret

# Pricing approximations (USD per 1M tokens) for telemetry reporting.
# Neon: $3.00 / 1M input, $15.00 / 1M output (per Gemini 4 Neon docs).
# Hydrogen: lower-cost worker tier.
MODEL_PRICING_PER_M: dict[str, tuple[float, float]] = {
    "gemini-4-neon": (3.00, 15.00),
    "gemini-4-hydrogen": (0.75, 4.50),
    "gemini-4-carbon": (6.00, 30.00),
    "gemini-3.8-flash": (0.50, 3.00),
    "claude-opus-5-5": (15.00, 75.00),
    "claude-sonnet-4-5": (3.00, 15.00),
    "claude-haiku-4-5": (0.80, 4.00),
}


@dataclass(slots=True)
class ToolDefinition:
    """Function tool declaration paired with a local Python callable handler."""

    name: str
    description: str
    parameters: dict[str, Any]
    handler: Callable[..., Any]

    def to_interaction_tool(self) -> dict[str, Any]:
        return {
            "type": "function",
            "name": self.name,
            "description": self.description,
            "parameters": self.parameters,
        }


@dataclass(slots=True)
class AgentResponse:
    """Normalized response returned by a single or multi-turn agent invocation."""

    text: str
    model: str
    interaction_id: str = ""
    tool_calls_executed: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    duration_ms: float = 0.0
    tool_trace: list[dict[str, Any]] = field(default_factory=list)
    stop_reason: str = ""
    truncated: bool = False
    cache_read_input_tokens: int = 0
    cache_creation_input_tokens: int = 0


class AgentBackend(Protocol):
    """Protocol implemented by both the live Gemini 4 backend and deterministic dry-run backend."""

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
        ...


def estimate_cost_usd(model: str, input_tokens: int, output_tokens: int) -> float:
    """Estimate USD token spend for a model invocation."""
    in_price, out_price = MODEL_PRICING_PER_M.get(model, (1.50, 7.50))
    return (input_tokens / 1_000_000.0) * in_price + (output_tokens / 1_000_000.0) * out_price


def extract_json_payload(text: str) -> dict[str, Any]:
    """Robustly extract a JSON object from an LLM response (fenced or raw)."""
    stripped = text.strip()
    if stripped.startswith("{") and stripped.endswith("}"):
        try:
            parsed = json.loads(stripped)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass

    fenced = re.findall(r"```(?:json)?\s*(\{.*?\})\s*```", stripped, flags=re.DOTALL)
    for block in fenced:
        try:
            parsed = json.loads(block)
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            continue

    first = stripped.find("{")
    last = stripped.rfind("}")
    if first != -1 and last > first:
        try:
            parsed = json.loads(stripped[first : last + 1])
            if isinstance(parsed, dict):
                return parsed
        except json.JSONDecodeError:
            pass

    raise ValueError(f"Could not extract valid JSON object from response: {stripped[:240]!r}")


def extract_code_block(text: str, language: str = "python") -> str:
    """Extract the largest fenced code block for a language, or return trimmed text."""
    pattern = rf"```(?:{re.escape(language)}|py)?\s*\n(.*?)```"
    matches: list[str] = re.findall(pattern, text, flags=re.DOTALL | re.IGNORECASE)
    if matches:
        return max(matches, key=len).strip() + "\n"
    generic: list[str] = re.findall(r"```\s*\n(.*?)```", text, flags=re.DOTALL)
    if generic:
        return max(generic, key=len).strip() + "\n"
    return text.strip() + "\n"


def extract_code_from_payload(
    data: dict[str, Any],
    *,
    fallback_text: str = "",
) -> tuple[str, str]:
    """Extract `(module_code, test_code)` from any LLM JSON response shape.

    Handles both StrataShift's canonical schema (`{"code": "...", "test_code": "..."}`)
    and nested file-list envelopes (`{"artifacts": [{"path": "...", "content": "..."}]}`
    or `{"files": [...]}`), while refusing to fall back to raw ```json``` fences.
    """
    raw_code = (
        data.get("code")
        or data.get("python_code")
        or data.get("module_code")
        or data.get("content")
        or ""
    )
    code = str(raw_code).strip() if isinstance(raw_code, str) else ""
    raw_test = data.get("test_code") or ""
    test_code = str(raw_test).strip() if isinstance(raw_test, str) else ""

    if not code:
        for list_key in ("artifacts", "files"):
            entries = data.get(list_key)
            if not isinstance(entries, list):
                continue
            for item in entries:
                if not isinstance(item, dict):
                    continue
                item_path = str(item.get("path") or item.get("target_path") or "").lower()
                item_body = (
                    item.get("content")
                    or item.get("code")
                    or item.get("python_code")
                    or ""
                )
                if not isinstance(item_body, str) or not item_body.strip():
                    continue
                if "test_" in item_path or item_path.startswith("tests/"):
                    if not test_code:
                        test_code = item_body.strip()
                elif not code:
                    code = item_body.strip()

    if not code and fallback_text:
        # Only accept an explicit ```python / ```py block — never raw ```json envelopes
        py_matches: list[str] = re.findall(
            r"```(?:python|py)\s*\n(.*?)```",
            fallback_text,
            flags=re.DOTALL | re.IGNORECASE,
        )
        if py_matches:
            code = max(py_matches, key=len).strip()

    return code, test_code


class GeminiInteractionsBackend:
    """Live Google GenAI Interactions API backend for Gemini 4 Neon & Hydrogen."""

    def __init__(self, config: ModelConfig) -> None:
        self.config = config

        if config.gateway.provider == "vertex_ai":
            project = config.gateway.gcp_project or os.environ.get("GOOGLE_CLOUD_PROJECT") or ""
            location = os.environ.get("VERTEX_AI_LOCATION") or config.gateway.gcp_location
            if not project:
                raise RuntimeError(
                    "provider='vertex_ai' requires models.gateway.gcp_project or GOOGLE_CLOUD_PROJECT."
                )
            try:
                from google import genai  # Deferred import so dry-run & zero-LLM modes need no SDK
            except ImportError as exc:
                raise RuntimeError(
                    "Google GenAI SDK not installed. Install with: pip install 'stratashift[gemini]'"
                ) from exc
            self._client = genai.Client(vertexai=True, project=project, location=location)
            return

        api_key = sanitize_secret(os.environ.get(config.api_key_env) or os.environ.get("GOOGLE_API_KEY"))
        if not api_key:
            raise RuntimeError(
                f"Missing Gemini API key. Set {config.api_key_env} (or GOOGLE_API_KEY), "
                "or pass --dry-run to execute locally with the deterministic offline backend."
            )
        try:
            from google import genai  # Deferred import so dry-run & zero-LLM modes need no SDK
        except ImportError as exc:
            raise RuntimeError(
                "Google GenAI SDK not installed. Install with: pip install 'stratashift[gemini]'"
            ) from exc
        self._client = genai.Client(api_key=api_key)

    async def _create_interaction(self, **kwargs: Any) -> Any:
        """Invoke Interactions API asynchronously (uses aio if present, else worker thread).

        Automatically falls back from `thinking_level='xhigh'` to `'high'` for models
        (such as Gemini 3.x Flash) that do not support `xhigh`.
        """
        gen_cfg = kwargs.get("generation_config")
        model_name = str(kwargs.get("model", "")).lower()
        if (
            isinstance(gen_cfg, dict)
            and gen_cfg.get("thinking_level") == "xhigh"
            and not any(tag in model_name for tag in ("neon", "carbon", "argon"))
        ):
            kwargs = {**kwargs, "generation_config": {**gen_cfg, "thinking_level": "high"}}

        async def _call(req: dict[str, Any]) -> Any:
            aio_interactions = getattr(getattr(self._client, "aio", None), "interactions", None)
            if aio_interactions is not None and hasattr(aio_interactions, "create"):
                return await aio_interactions.create(**req)
            return await asyncio.to_thread(self._client.interactions.create, **req)

        try:
            return await _call(kwargs)
        except Exception as exc:
            if (
                "THINKING_LEVEL_XHIGH" in str(exc)
                and isinstance(kwargs.get("generation_config"), dict)
                and kwargs["generation_config"].get("thinking_level") == "xhigh"
            ):
                downgraded = {
                    **kwargs,
                    "generation_config": {**kwargs["generation_config"], "thinking_level": "high"},
                }
                return await _call(downgraded)
            raise

    @staticmethod
    def _extract_usage(interaction: Any) -> tuple[int, int]:
        usage = getattr(interaction, "usage", None)
        if usage is None:
            return 0, 0
        in_tok = int(
            getattr(usage, "total_input_tokens", None)
            or getattr(usage, "input_tokens", None)
            or 0
        )
        out_tok = int(
            getattr(usage, "total_output_tokens", None)
            or getattr(usage, "output_tokens", None)
            or 0
        )
        return in_tok, out_tok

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
        started = time.perf_counter()

        tool_specs = [t.to_interaction_tool() for t in (tools or [])]
        tool_map = {t.name: t.handler for t in (tools or [])}

        current_input: Any = prompt
        previous_id: str | None = None
        total_in_tokens = 0
        total_out_tokens = 0
        tool_calls_executed = 0
        tool_trace: list[dict[str, Any]] = []
        last_interaction: Any = None

        for _turn in range(max_turns):
            req: dict[str, Any] = {
                "model": model,
                "input": current_input,
                "generation_config": {
                    "thinking_level": thinking_level,
                    "max_output_tokens": self.config.max_output_tokens,
                },
            }
            if previous_id is None:
                req["system_instruction"] = system_instruction
            else:
                req["previous_interaction_id"] = previous_id
            if tool_specs:
                req["tools"] = tool_specs

            last_interaction = await self._create_interaction(**req)
            in_tok, out_tok = self._extract_usage(last_interaction)
            total_in_tokens += in_tok
            total_out_tokens += out_tok

            steps = getattr(last_interaction, "steps", None) or []
            function_results: list[dict[str, Any]] = []

            for step in steps:
                if getattr(step, "type", None) != "function_call":
                    continue
                fn_name = getattr(step, "name", "")
                fn_args = getattr(step, "arguments", None) or {}
                call_id = getattr(step, "id", "")
                handler = tool_map.get(fn_name)
                if handler is None:
                    result_obj: Any = {"error": f"Unknown tool: {fn_name}"}
                else:
                    try:
                        if asyncio.iscoroutinefunction(handler):
                            result_obj = await handler(**fn_args)
                        else:
                            result_obj = await asyncio.to_thread(handler, **fn_args)
                    except Exception as exc:  # noqa: BLE001
                        result_obj = {"error": f"{type(exc).__name__}: {exc}"}

                tool_calls_executed += 1
                tool_trace.append({"tool": fn_name, "arguments": fn_args})
                raw_tool_text = json.dumps(result_obj, default=str)
                if self.config.dlp_scrub_prompts:
                    raw_tool_text = scrub_outbound_text(
                        raw_tool_text, redact_pii=self.config.dlp_redact_pii
                    ).scrubbed_text
                function_results.append(
                    {
                        "type": "function_result",
                        "name": fn_name,
                        "call_id": call_id,
                        "result": [
                            {
                                "type": "text",
                                "text": raw_tool_text,
                            }
                        ],
                    }
                )

            if not function_results:
                break

            current_input = function_results
            previous_id = getattr(last_interaction, "id", None)
        else:
            # Exhausted max_turns while still invoking tools: do one final tool-free turn
            # so the model delivers its structured JSON/code response instead of empty text.
            if previous_id is not None:
                final_req: dict[str, Any] = {
                    "model": model,
                    "input": current_input,
                    "previous_interaction_id": previous_id,
                    "generation_config": {
                        "thinking_level": thinking_level,
                        "max_output_tokens": self.config.max_output_tokens,
                    },
                }
                last_interaction = await self._create_interaction(**final_req)
                in_tok, out_tok = self._extract_usage(last_interaction)
                total_in_tokens += in_tok
                total_out_tokens += out_tok

        elapsed_ms = (time.perf_counter() - started) * 1000.0
        output_text = getattr(last_interaction, "output_text", "") or ""
        if audit_logger is not None:
            audit_logger.record(
                provider=self.config.gateway.provider,
                endpoint=self.config.gateway.gcp_project or "generativelanguage.googleapis.com",
                model=model,
                prompt_sha256=prompt_hash,
                redactions_applied=redactions,
                redaction_categories=redaction_cats,
                input_tokens=total_in_tokens,
                output_tokens=total_out_tokens,
                status="ok",
                role=role,
            )
        return AgentResponse(
            text=output_text,
            model=model,
            interaction_id=str(getattr(last_interaction, "id", "") or ""),
            tool_calls_executed=tool_calls_executed,
            input_tokens=total_in_tokens,
            output_tokens=total_out_tokens,
            duration_ms=elapsed_ms,
            tool_trace=tool_trace,
        )


def create_backend(config: ModelConfig) -> AgentBackend:
    """Factory returning dry-run, Enterprise AI Gateway (Anthropic/OpenAI), or Gemini backend."""
    if config.dry_run:
        from stratashift.agents.dry_run_backend import DryRunDeterministicBackend

        return DryRunDeterministicBackend()
    from stratashift.security import is_offline_only_enforced

    if config.gateway.provider == "none" or not config.allow_external_llm or is_offline_only_enforced():
        raise PermissionError(
            "Outbound LLM calls are disabled by default (Zero-LLM kill-switch) until an explicit provider is configured "
            "(STRATASHIFT_OFFLINE_ONLY=1, models.allow_external_llm=False, or models.gateway.provider='none'). "
            "Configure `models.gateway.provider` (e.g. 'anthropic_gateway', 'databricks_fmapi', "
            "'azure_openai', 'aws_bedrock', 'vertex_ai', 'gemini_interactions') or pass --dry-run / --no-llm."
        )
    if config.gateway.provider in (
        "anthropic_gateway",
        "openai_gateway",
        "databricks_fmapi",
        "azure_openai",
        "aws_bedrock",
    ):
        from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend

        return EnterpriseGatewayBackend(config)
    return GeminiInteractionsBackend(config)


def __getattr__(name: str) -> Any:
    """Lazy backwards-compatibility export for DryRunDeterministicBackend."""
    if name == "DryRunDeterministicBackend":
        from stratashift.agents.dry_run_backend import DryRunDeterministicBackend

        return DryRunDeterministicBackend
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
