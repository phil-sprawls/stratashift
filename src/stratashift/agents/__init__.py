"""Pluggable agentic orchestration layer (Gemini, Anthropic/OpenAI Enterprise Gateways, and dry-run)."""

from stratashift.agents.dry_run_backend import DryRunDeterministicBackend
from stratashift.agents.gateway_runtime import EnterpriseGatewayBackend
from stratashift.agents.gemini_runtime import (
    AgentBackend,
    AgentResponse,
    GeminiInteractionsBackend,
    ToolDefinition,
    create_backend,
)
from stratashift.agents.hydrogen_worker import EscalationPacket, HydrogenWorker, WorkerOutcome
from stratashift.agents.neon_orchestrator import NeonOrchestrator

__all__ = [
    "AgentBackend",
    "AgentResponse",
    "DryRunDeterministicBackend",
    "EnterpriseGatewayBackend",
    "EscalationPacket",
    "GeminiInteractionsBackend",
    "HydrogenWorker",
    "NeonOrchestrator",
    "ToolDefinition",
    "WorkerOutcome",
    "create_backend",
]
