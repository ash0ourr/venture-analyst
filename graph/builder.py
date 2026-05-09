"""
graph/builder.py  (Phase 3 - AsyncSqliteSaver)
-----------------------------------------------------------
"""

from __future__ import annotations

import logging

from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

from graph.state import VentureAnalystState
from graph.nodes import (
    manager_node,
    market_researcher_node,
    route_from_manager,
    synthesizer_node,
    technical_auditor_node,
)

logger = logging.getLogger(__name__)

# ── Graph builder ──────────────────────────────────────────────────────────────

def build_graph(checkpointer: AsyncSqliteSaver | None = None) -> CompiledStateGraph:
    """
    Assemble and compile the LangGraph StateGraph.
    """
    builder = StateGraph(VentureAnalystState)

    builder.add_node("manager",            manager_node)
    builder.add_node("market_researcher",  market_researcher_node)
    builder.add_node("technical_auditor",  technical_auditor_node)
    builder.add_node("synthesizer",        synthesizer_node)

    builder.add_edge(START, "manager")

    builder.add_conditional_edges(
        source="manager",
        path=route_from_manager,
        path_map={
            "market_researcher": "market_researcher",
            "technical_auditor": "technical_auditor",
            "synthesizer":       "synthesizer",
            "__end__":           END,
        },
    )

    # Sub-agents always return control to the manager (loop)
    builder.add_edge("market_researcher", "manager")
    builder.add_edge("technical_auditor", "manager")
    builder.add_edge("synthesizer",       END)

    return builder.compile(
        checkpointer=checkpointer,
        interrupt_before=["synthesizer"],
    )

# Note: venture_graph singleton removed — build_graph() is called with the
# real AsyncSqliteSaver checkpointer by _drive_graph() at runtime.
# A module-level build_graph() call here would compile the graph without a
# checkpointer (breaking HITL) and would execute synchronous ChatOllama
# initializers at import time, blocking the asyncio event loop.
