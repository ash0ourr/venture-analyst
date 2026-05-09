"""
graph/nodes.py  — V4  (streaming-hang fix)
------------------------------------------------------
BUG-FIX: ChatOllama.__init__ is synchronous I/O.
  _get_llms() is a *synchronous* function called from async node functions.
  When Ollama is online, the constructor performs TCP connection setup and
  an HTTP model-probe request against Ollama's /api/tags endpoint — all
  blocking.  On first call this easily takes 2-5 seconds, freezing the
  asyncio event loop for the entire duration.

  Fix: wrap the first-call initialization path in
  asyncio.get_event_loop().run_in_executor(None, _get_llms) so the
  blocking work runs in the default ThreadPoolExecutor and the event loop
  remains free to service SSE/WS writes during initialization.

  A module-level async helper `_ensure_llms()` is provided; every async
  node function should call `await _ensure_llms()` instead of `_get_llms()`
  directly.  Subsequent calls hit the warm `_llm_cache` dict and return
  instantly without touching the executor.

All other logic (prompts, tool execution, routing) is unchanged.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from typing import Any, Literal

from dotenv import load_dotenv
from langchain_core.messages import BaseMessage, HumanMessage, SystemMessage
from langchain_core.runnables import Runnable
from langchain_ollama import ChatOllama

from graph.state import AgentFinding, Phase, QualitySignal, VentureAnalystState
from tools.web_search import web_search as web_search_tool

load_dotenv()
logger = logging.getLogger(__name__)

_OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434")
_OLLAMA_TIMEOUT  = float(os.getenv("OLLAMA_TIMEOUT", "180.0"))

# ---------------------------------------------------------------------------
# LLM lazy cache
# ---------------------------------------------------------------------------
OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434")
OLLAMA_TIMEOUT  = float(os.getenv("OLLAMA_TIMEOUT", "180.0"))

_llm_cache: dict[str, Any] = {}


def _get_llms() -> tuple[Any, Any, Any, Any]:
    """
    Return (manager, researcher, auditor, synthesizer) LLMs.

    WARNING — this is a SYNCHRONOUS function that blocks on first call
    because ChatOllama.__init__ performs HTTP I/O to probe Ollama.

    Always call via `await _ensure_llms()` from async code so the blocking
    work runs in a thread executor rather than on the event loop.
    """
    if _llm_cache:
        return (
            _llm_cache["manager"],
            _llm_cache["researcher"],
            _llm_cache["auditor"],
            _llm_cache["synthesizer"],
        )

    base_url = os.getenv("OLLAMA_BASE_URL", OLLAMA_BASE_URL)
    timeout  = float(os.getenv("OLLAMA_TIMEOUT", str(OLLAMA_TIMEOUT)))

    _llm_cache["manager"] = ChatOllama(
        model="deepseek-r1:8b",
        base_url=base_url,
        temperature=0,
        num_ctx=8192,
        client_kwargs={"timeout": timeout},
    )
    _llm_cache["researcher"] = ChatOllama(
        model="llama3.1",
        base_url=base_url,
        temperature=0.3,
        num_ctx=8192,
        client_kwargs={"timeout": timeout},
    ).bind_tools([web_search_tool])
    _llm_cache["auditor"] = ChatOllama(
        model="llama3.1",
        base_url=base_url,
        temperature=0.2,
        num_ctx=8192,
        client_kwargs={"timeout": timeout},
    ).bind_tools([web_search_tool])
    _llm_cache["synthesizer"] = ChatOllama(
        model="deepseek-r1:8b",
        base_url=base_url,
        temperature=0,
        num_ctx=8192,
        client_kwargs={"timeout": timeout},
    )

    return (
        _llm_cache["manager"],
        _llm_cache["researcher"],
        _llm_cache["auditor"],
        _llm_cache["synthesizer"],
    )


async def _ensure_llms() -> tuple[Any, Any, Any, Any]:
    """
    Async-safe wrapper around _get_llms().

    On the FIRST call (cold cache), delegates _get_llms() to the default
    ThreadPoolExecutor via run_in_executor so ChatOllama's synchronous
    HTTP model-probe never runs on the event-loop thread.

    On subsequent calls the cache is already warm, the sync function
    returns instantly, and the executor overhead is avoided.
    """
    if _llm_cache:
        # Hot path: no executor overhead, just a dict lookup
        return _get_llms()

    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, _get_llms)


MAX_ITERATIONS = 4

# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------

def _get_text_content(message: BaseMessage) -> str:
    content = message.content
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts = []
        for block in content:
            if isinstance(block, dict) and block.get("type") == "text":
                parts.append(block.get("text", ""))
            elif isinstance(block, str):
                parts.append(block)
        return "".join(parts)
    return str(content)


def _strip_cot(text: str) -> str:
    text = re.sub(r"<think>.*?</think>", "", text, flags=re.DOTALL)
    text = re.sub(r"`{3}(?:json)?", "", text)
    return text.strip()


def _connection_error_finding(agent_name: str, query: str, exc: Exception) -> dict:
    finding: AgentFinding = {
        "agent": agent_name,
        "topic": f"Connection failure for {query}",
        "content": (
            f"[CONNECTION ERROR — {agent_name}] "
            f"Could not reach Ollama at {_OLLAMA_BASE_URL}. "
            f"Error: {type(exc).__name__}: {exc}. "
            "Verify Ollama is running and the model is loaded."
        ),
        "confidence": 0.0,
        "sources": [],
    }
    return {"findings": [finding]}

# ---------------------------------------------------------------------------
# Manager Node
# ---------------------------------------------------------------------------
_MANAGER_SYSTEM = """\
You are the Orchestrator of the Autonomous Venture Analyst system.

STEP 1 — THINK FREELY:
Reason through:
  - How many findings exist and are they specific / data-backed?
  - Has the market side been adequately covered (TAM, competitors, growth)?
  - Has the technical side been covered (GitHub, stack, IP, founders)?
  - Would another search loop yield meaningfully new data?
  - Current iteration vs. max (4)?

STEP 2 — OUTPUT A SINGLE JSON OBJECT:
{
  "quality": "insufficient" | "adequate" | "excellent",
  "rationale": "<one sentence>",
  "next_phase": "research" | "audit" | "synthesis" | "done",
  "guidance": "<specific instruction for next agent, or empty string>"
}

DECISION RULES:
  quality=insufficient → stay in current phase (loop)
  quality=adequate     → advance: research→audit→synthesis→done
  quality=excellent    → skip to synthesis
  after synthesis      → always next_phase=done
  iterations >= 3      → force quality=adequate
"""


async def manager_node(state: VentureAnalystState) -> dict:
    # FIX: use await _ensure_llms() — never call _get_llms() directly from async code
    _manager_llm, _, _, _ = await _ensure_llms()

    findings_json = json.dumps(state.get("findings", []), indent=2)
    current_phase = state.get("phase", Phase.RESEARCH)
    iterations    = state.get("iterations", 0)

    if iterations >= MAX_ITERATIONS:
        logger.warning("Max iterations reached — forcing synthesis.")
        return {"phase": Phase.SYNTHESIS, "quality": QualitySignal.ADEQUATE, "iterations": iterations + 1}

    messages = [
        SystemMessage(content=_MANAGER_SYSTEM),
        HumanMessage(content=(
            f"Query: {state['query']}\n"
            f"Current phase: {current_phase}\n"
            f"Iteration: {iterations + 1} / {MAX_ITERATIONS}\n\n"
            f"Findings so far:\n{findings_json}"
        )),
    ]

    try:
        response = await _manager_llm.ainvoke(messages)
        raw_text  = _get_text_content(response)
    except Exception as exc:
        logger.error("Manager Ollama failure (%s: %s) — forcing advance.", type(exc).__name__, exc)
        next_p = Phase.AUDIT if current_phase == Phase.RESEARCH else Phase.SYNTHESIS
        return {
            "phase": next_p, "quality": QualitySignal.ADEQUATE,
            "iterations": iterations + 1,
            "metadata": {
                **state.get("metadata", {}),
                "manager_error": f"Ollama unreachable ({type(exc).__name__}). Auto-advanced.",
            },
        }

    raw = _strip_cot(raw_text)
    try:
        decision = json.loads(raw)
    except json.JSONDecodeError:
        logger.error("Manager unparseable output:\n%s", raw)
        next_p   = Phase.AUDIT if current_phase == Phase.RESEARCH else Phase.SYNTHESIS
        decision = {"quality": "adequate", "next_phase": next_p, "guidance": ""}

    next_phase = Phase(decision.get("next_phase", Phase.SYNTHESIS))
    quality    = QualitySignal(decision.get("quality", QualitySignal.ADEQUATE))

    return {
        "phase": next_phase, "quality": quality, "iterations": iterations + 1,
        "metadata": {
            **state.get("metadata", {}),
            "manager_rationale": decision.get("rationale", ""),
            "manager_guidance":  decision.get("guidance", ""),
            "manager_cot_raw":   raw_text[:800],
        },
    }


def route_from_manager(state: VentureAnalystState) -> Literal[
    "market_researcher", "technical_auditor", "synthesizer", "__end__"
]:
    match state.get("phase", Phase.RESEARCH):
        case Phase.RESEARCH:  return "market_researcher"
        case Phase.AUDIT:     return "technical_auditor"
        case Phase.SYNTHESIS: return "synthesizer"
        case _:               return "__end__"

# ---------------------------------------------------------------------------
# Agent execution helper
# ---------------------------------------------------------------------------
async def _execute_agent_with_tools(
    state: VentureAnalystState,
    llm: Runnable,
    agent_name: str,
    system_prompt: str,
    user_prompt: str,
) -> dict:
    messages = [
        SystemMessage(content=system_prompt),
        *state.get("messages", []),
        HumanMessage(content=user_prompt),
    ]

    try:
        response = await llm.ainvoke(messages)
    except Exception as exc:
        logger.error("%s — first call failed (%s: %s).", agent_name, type(exc).__name__, exc)
        return _connection_error_finding(agent_name, state["query"], exc)

    messages.append(response)

    if response.tool_calls:
        for tool_call in response.tool_calls:
            if tool_call["name"] == web_search_tool.name:
                tool_msg = await web_search_tool.ainvoke(tool_call)
                messages.append(tool_msg)

        try:
            response = await llm.ainvoke(messages)
        except Exception as exc:
            logger.error("%s — second call failed (%s: %s).", agent_name, type(exc).__name__, exc)
            return _connection_error_finding(agent_name, state["query"], exc)

        messages.append(response)

    content = _strip_cot(_get_text_content(response))
    finding: AgentFinding = {
        "agent":      agent_name,
        "topic":      f"{agent_name.replace('_', ' ').title()} for {state['query']}",
        "content":    content or "[Agent completed but generated no content.]",
        "confidence": 0.80,
        "sources":    [],
    }
    return {"messages": messages, "findings": [finding]}

# ---------------------------------------------------------------------------
# Market Researcher Node
# ---------------------------------------------------------------------------
_RESEARCHER_SYSTEM = """\
You are the Market Researcher for the Autonomous Venture Analyst.

Your goal is to find SPECIFIC, DATA-BACKED evidence for a deterministic scoring system.
The scoring system awards points for specific signals — your job is to surface them.

SEARCH STRATEGY — run multiple targeted searches using these source signals:
  1. TAM/market size:      "<company> TAM market size billion"
  2. Competitor landscape: "<company> competitors market share"
  3. Growth rate:          "<company> market growth rate CAGR"
  4. Enterprise demand:    "<company> enterprise customers ARR"
  5. GitHub OSS signal:    "site:github.com <company>" OR "<company> github stars"
  6. Founder background:   "<founder names> LinkedIn" OR "<company> founder background"
  7. Recent news:          "<company> funding 2024" OR "<company> partnership announcement"
  8. Technical blogs:      "site:substack.com <company>" OR "site:medium.com <company> engineering"

CRITICAL SEARCH RULES:
  - Use SHORT queries (3-6 words max)
  - Call web_search 3-5 times for different angles
  - Always capture exact numbers (TAM in $, growth % YoY, GitHub stars, employee count)

REQUIRED OUTPUT STRUCTURE:
## Market Size & TAM
## Growth Rate
## Competitive Landscape
## Enterprise & Customer Signals
## OSS & Developer Community
## Founder & Team Signals
## Recent Intelligence
## Regulatory Environment

Cite every fact with a source URL on the same line.
"""


async def market_researcher_node(state: VentureAnalystState) -> dict:
    # FIX: await _ensure_llms() instead of calling _get_llms() synchronously
    _, _researcher_llm, _, _ = await _ensure_llms()
    guidance = state.get("metadata", {}).get("manager_guidance", "")
    user_prompt = (
        f"Research the market for: {state['query']}"
        + (f"\n\nOrchestrator guidance: {guidance}" if guidance else "")
    )
    return await _execute_agent_with_tools(state, _researcher_llm, "market_researcher", _RESEARCHER_SYSTEM, user_prompt)

# ---------------------------------------------------------------------------
# Technical Auditor Node
# ---------------------------------------------------------------------------
_AUDITOR_SYSTEM = """\
You are the Technical Auditor for the Autonomous Venture Analyst.

Your job is to surface SPECIFIC technical evidence that feeds into a deterministic scoring rubric.
The rubric awards points for: GitHub traction, scalable architecture, active contributors, IP/patents,
proprietary datasets, ecosystem, and network effects.

SEARCH STRATEGY — run targeted searches:
  1. GitHub presence:      "site:github.com <company>" OR "<company> open source repo"
  2. GitHub metrics:       "<company> github stars forks contributors"
  3. Technical stack:      "<company> tech stack engineering blog"
  4. Architecture:         "site:medium.com <company> engineering"
  5. Academic/research:    "site:arxiv.org <company>"
  6. IP & patents:         "<company> patent filed"
  7. Hiring signals:       "<company> jobs software engineer ML"
  8. Security/compliance:  "<company> SOC2 GDPR compliance"

REQUIRED OUTPUT STRUCTURE:
## GitHub & OSS Presence
## Core Technology Stack
## Architecture Assessment
## IP & Proprietary Technology
## Founder Engineering Pedigree
## Hiring Signals
## Security & Compliance
## Technical Red Flags
## Ecosystem & Network Effects

Cite every claim with a URL.
"""


async def technical_auditor_node(state: VentureAnalystState) -> dict:
    # FIX: await _ensure_llms() instead of calling _get_llms() synchronously
    _, _, _auditor_llm, _ = await _ensure_llms()
    guidance = state.get("metadata", {}).get("manager_guidance", "")
    user_prompt = (
        f"Conduct a technical audit for: {state['query']}"
        + (f"\n\nOrchestrator guidance: {guidance}" if guidance else "")
    )
    return await _execute_agent_with_tools(state, _auditor_llm, "technical_auditor", _AUDITOR_SYSTEM, user_prompt)

# ---------------------------------------------------------------------------
# Synthesizer Node
# ---------------------------------------------------------------------------
_SYNTHESIZER_SYSTEM = """\
You are the Chief Analyst producing a final investment-grade report.

Synthesize findings into an executive summary using EXACTLY these sections:

1. 🎯 **Venture Overview**
2. 📈 **Market Opportunity**  (TAM with explicit $ figure, growth rate with explicit %)
3. 🔧 **Technical Assessment** (GitHub metrics, architecture, IP)
4. 👥 **Founder & Team**  (Call out: "Prior exit: Yes/No", "Ex-FAANG: Yes/No")
5. ⚠️ **Key Risks**
6. ✅ **Investment Signals**
7. 🔒 **Competitive Moat**  (Call out: "Proprietary infrastructure: Yes/No", "Network effects: Yes/No")
8. 🏁 **Recommendation**  (PASS | WATCH | INVEST)

Target length: 600-800 words. Include exact numbers wherever found.
"""


async def synthesizer_node(state: VentureAnalystState) -> dict:
    # FIX: await _ensure_llms() instead of calling _get_llms() synchronously
    _, _, _, _synthesizer_llm = await _ensure_llms()

    human_guidance = state.get("metadata", {}).get("human_guidance", "")
    findings_text  = "\n\n".join(
        f"[{f['agent'].upper()}]\n{f['content']}" for f in state.get("findings", [])
    )

    messages = [
        SystemMessage(content=_SYNTHESIZER_SYSTEM),
        HumanMessage(content=(
            f"Venture query: {state['query']}\n\n"
            f"Collected findings:\n{findings_text}"
            + (f"\n\nHuman reviewer guidance:\n{human_guidance}" if human_guidance else "")
        )),
    ]

    try:
        response = await _synthesizer_llm.ainvoke(messages)
        summary  = _strip_cot(_get_text_content(response))
    except Exception as exc:
        logger.error("Synthesizer Ollama failure (%s: %s).", type(exc).__name__, exc)
        summary = (
            f"⚠️ **Synthesis could not be completed** — Ollama unreachable "
            f"at `{_OLLAMA_BASE_URL}` ({type(exc).__name__}).\n\n"
            "Research findings were collected. Ensure `deepseek-r1:8b` is loaded and retry."
        )

    return {"summary": summary, "phase": Phase.DONE, "messages": []}