"""Enterprise Data-Loss Prevention (DLP) Scrubber, Hard Zero-LLM Guard & Outbound Audit Ledger.

Protects corporate pilots against accidental secret/PII egress and provides an
InfoSec-verifiable ledger of every external LLM call:
1. `scrub_outbound_text`: Redacts SAS inline DB credentials (`PASSWORD=`, `PWD=`, `SECRET=`),
   API keys/tokens (`dapi...`, `sk-...`, `AIza...`, `AKIA...`, `Bearer ...`), embedded URL
   passwords, and optional PII (SSNs, emails, RFC-1918 internal IPs) before any LLM call.
2. `is_offline_only_enforced`: Hard architectural kill-switch (`STRATASHIFT_OFFLINE_ONLY=1`).
3. `OutboundAuditLogger`: Thread-safe append-only JSONL ledger recording ONLY metadata
   (timestamp, provider, redacted host, model, SHA-256 of scrubbed prompt, redaction count,
   token counts, status) — NEVER raw prompts, code, or secrets.
4. `DLPGuardedBackend`: Transparent `AgentBackend` wrapper enforcing all 3 controls on every
   outbound LLM request.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import threading
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from stratashift.agents.gemini_runtime import AgentBackend, AgentResponse, ToolDefinition

_OFFLINE_TRUE_VALS = frozenset({"1", "true", "yes", "on"})

# Ordered secret/credential patterns (always redacted before outbound LLM calls)
_SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str], str], ...] = (
    (
        "sas_inline_credential",
        re.compile(
            r"""(\b(?:password|passwd|pwd|pass|secret|api_key|apikey|access_token|auth_token|client_secret)\s*=\s*)(?:"[^"]*"|'[^']*'|[^\s;),]+)""",
            flags=re.IGNORECASE,
        ),
        r"\1'[REDACTED_CREDENTIAL]'",
    ),
    (
        "url_embedded_credential",
        re.compile(r"(https?://)([^:@/\s]+):([^@/\s]+)@"),
        r"\1<REDACTED_USER>:<REDACTED_PASS>@",
    ),
    (
        "bearer_token",
        re.compile(r"\b(Bearer\s+)[A-Za-z0-9._\-+/=]{12,}", flags=re.IGNORECASE),
        r"\1[REDACTED_TOKEN]",
    ),
    (
        "cloud_api_key",
        re.compile(
            r"\b(?:dapi[a-f0-9]{16,}|sk-[A-Za-z0-9_\-]{16,}|AIza[0-9A-Za-z_\-]{20,}|ghp_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16})\b"
        ),
        "[REDACTED_API_KEY]",
    ),
)

# Optional PII / internal infrastructure patterns (enabled by default, configurable)
_PII_PATTERNS: tuple[tuple[str, re.Pattern[str], str], ...] = (
    (
        "us_ssn",
        re.compile(r"\b\d{3}-\d{2}-\d{4}\b"),
        "[REDACTED_SSN]",
    ),
    (
        "email_address",
        re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
        "[REDACTED_EMAIL]",
    ),
    (
        "internal_ipv4",
        re.compile(
            r"\b(?:10\.\d{1,3}\.\d{1,3}\.\d{1,3}|192\.168\.\d{1,3}\.\d{1,3}|172\.(?:1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3})\b"
        ),
        "[REDACTED_INTERNAL_IP]",
    ),
)


@dataclass
class ScrubResult:
    """Outcome of scrubbing outbound prompt/code text prior to LLM transmission."""

    scrubbed_text: str
    redactions_count: int = 0
    categories_found: list[str] = field(default_factory=list)


def is_offline_only_enforced() -> bool:
    """Return True if the hard Zero-LLM kill-switch (`STRATASHIFT_OFFLINE_ONLY=1`) is active."""
    val = (os.environ.get("STRATASHIFT_OFFLINE_ONLY") or "").strip().lower()
    return val in _OFFLINE_TRUE_VALS


def scrub_outbound_text(text: str, *, redact_pii: bool = True) -> ScrubResult:
    """Deterministically scrub hardcoded credentials, API keys, and optional PII from text."""
    if not text:
        return ScrubResult(scrubbed_text=text)

    out = text
    total = 0
    cats: list[str] = []

    patterns = _SECRET_PATTERNS + (_PII_PATTERNS if redact_pii else ())
    for category, regex, repl in patterns:
        out, n = regex.subn(repl, out)
        if n > 0:
            total += n
            cats.append(category)

    return ScrubResult(
        scrubbed_text=out,
        redactions_count=total,
        categories_found=cats,
    )


def sanitize_endpoint_host(url_or_provider: str) -> str:
    """Return host/provider identifier stripped of any query parameters or credentials."""
    s = (url_or_provider or "").strip()
    if "://" in s:
        parsed = urlparse(s)
        return f"{parsed.scheme}://{parsed.hostname or ''}" + (f":{parsed.port}" if parsed.port else "")
    return s or "unknown"


class OutboundAuditLogger:
    """Thread-safe metadata-only append-only JSONL ledger of outbound external LLM requests."""

    _lock = threading.Lock()

    def __init__(self, path: Path) -> None:
        self.path = Path(path)

    def record(
        self,
        *,
        provider: str,
        endpoint: str,
        model: str,
        prompt_sha256: str,
        redactions_applied: int,
        redaction_categories: list[str],
        input_tokens: int = 0,
        output_tokens: int = 0,
        status: str = "ok",
        role: str = "",
    ) -> None:
        entry = {
            "timestamp": datetime.now(UTC).isoformat(),
            "provider": provider,
            "endpoint_host": sanitize_endpoint_host(endpoint),
            "model": model,
            "role": role,
            "prompt_sha256": prompt_sha256,
            "redactions_applied": redactions_applied,
            "redaction_categories": redaction_categories,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "status": status,
        }
        with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with self.path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, sort_keys=True) + "\n")


class DLPGuardedBackend:
    """Wraps any live `AgentBackend` with Zero-LLM kill-switch, DLP scrubbing, and audit logging."""

    def __init__(
        self,
        inner: AgentBackend,
        *,
        provider: str,
        endpoint: str = "",
        allow_external_llm: bool = True,
        dlp_scrub_prompts: bool = True,
        dlp_redact_pii: bool = True,
        audit_log_path: Path | None = None,
    ) -> None:
        self.inner = inner
        self.provider = provider
        self.endpoint = endpoint
        self.allow_external_llm = allow_external_llm
        self.dlp_scrub_prompts = dlp_scrub_prompts
        self.dlp_redact_pii = dlp_redact_pii
        env_audit = (os.environ.get("STRATASHIFT_AUDIT_LOG") or "").strip()
        resolved_audit = audit_log_path or (Path(env_audit) if env_audit else None)
        self._audit = OutboundAuditLogger(resolved_audit) if resolved_audit else None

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
        if not self.allow_external_llm or is_offline_only_enforced():
            raise PermissionError(
                "Outbound LLM call blocked by Zero-LLM kill-switch "
                "(STRATASHIFT_OFFLINE_ONLY=1 or models.allow_external_llm=False)."
            )

        redactions = 0
        categories: list[str] = []
        eff_prompt = prompt
        eff_sys = system_instruction

        if self.dlp_scrub_prompts:
            sc_p = scrub_outbound_text(prompt, redact_pii=self.dlp_redact_pii)
            sc_s = scrub_outbound_text(system_instruction, redact_pii=self.dlp_redact_pii)
            eff_prompt = sc_p.scrubbed_text
            eff_sys = sc_s.scrubbed_text
            redactions = sc_p.redactions_count + sc_s.redactions_count
            categories = sorted(set(sc_p.categories_found + sc_s.categories_found))

        prompt_hash = hashlib.sha256(eff_prompt.encode("utf-8")).hexdigest()
        role = str((context or {}).get("role", ""))

        try:
            resp = await self.inner.run_agent(
                model=model,
                thinking_level=thinking_level,
                system_instruction=eff_sys,
                prompt=eff_prompt,
                tools=tools,
                max_turns=max_turns,
                context=context,
            )
            if self._audit is not None:
                self._audit.record(
                    provider=self.provider,
                    endpoint=self.endpoint or self.provider,
                    model=resp.model or model,
                    prompt_sha256=prompt_hash,
                    redactions_applied=redactions,
                    redaction_categories=categories,
                    input_tokens=resp.input_tokens,
                    output_tokens=resp.output_tokens,
                    status="ok",
                    role=role,
                )
            return resp
        except Exception as exc:
            if self._audit is not None:
                self._audit.record(
                    provider=self.provider,
                    endpoint=self.endpoint or self.provider,
                    model=model,
                    prompt_sha256=prompt_hash,
                    redactions_applied=redactions,
                    redaction_categories=categories,
                    status=f"error:{type(exc).__name__}",
                    role=role,
                )
            raise
