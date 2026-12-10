"""Agentic orchestration layer: Gemini 4 Neon coordinator + Hydrogen worker swarms."""

from stratashift.agents.gemini_runtime import (
    AgentBackend,
    AgentResponse,
    DryRunDeterministicBackend,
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
    "EscalationPacket",
    "GeminiInteractionsBackend",
    "HydrogenWorker",
    "NeonOrchestrator",
    "ToolDefinition",
    "WorkerOutcome",
    "create_backend",
]
