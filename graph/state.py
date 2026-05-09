"""
graph/state.py
--------------
Central state definition for the Autonomous Venture Analyst LangGraph.

All nodes read from and write to this TypedDict. LangGraph merges partial
updates returned by each node, so fields not touched are left unchanged.
"""

from __future__ import annotations

import operator
from enum import StrEnum
from typing import Annotated, Any

from langchain_core.messages import BaseMessage
from langgraph.graph.message import add_messages
from typing_extensions import TypedDict


class Phase(StrEnum):
    """Workflow phases the Manager node cycles through."""
    RESEARCH = "research"
    AUDIT = "audit"
    SYNTHESIS = "synthesis"
    DONE = "done"


class QualitySignal(StrEnum):
    """Manager's assessment of current data quality."""
    INSUFFICIENT = "insufficient"   # Keep searching
    ADEQUATE = "adequate"           # Move to next phase
    EXCELLENT = "excellent"         # Skip ahead to synthesis


class AgentFinding(TypedDict):
    """A single structured finding from a sub-agent."""
    agent: str                  # "market_researcher" | "technical_auditor"
    topic: str                  # What was investigated
    content: str                # The raw finding
    confidence: float           # 0.0 – 1.0
    sources: list[str]          # URLs or references


class VentureAnalystState(TypedDict):
    """
    The single source of truth flowing through the LangGraph.

    - `messages`   : Full conversation + tool-call history.
                     Uses `add_messages` reducer so nodes append, never overwrite.
    - `findings`   : Structured findings from sub-agents (appended via operator.add).
    - `summary`    : Synthesized executive summary built in the final phase.
    - `query`      : The original venture / company being analyzed.
    - `phase`      : Which phase the workflow is currently in.
    - `quality`    : Manager's last quality assessment.
    - `iterations` : How many research loops have completed (guards against runaway loops).
    - `metadata`   : Arbitrary key→value store for inter-node hints.
    """

    # ── Core conversation history ──────────────────────────────────────────────
    messages: Annotated[list[BaseMessage], add_messages]

    # ── Sub-agent outputs ──────────────────────────────────────────────────────
    findings: Annotated[list[AgentFinding], operator.add]

    # ── Final synthesis ────────────────────────────────────────────────────────
    summary: str | None

    # ── Control flow ──────────────────────────────────────────────────────────
    query: str
    phase: Phase
    quality: QualitySignal | None
    iterations: int
    metadata: dict[str, Any]