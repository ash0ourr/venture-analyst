"""
graph/nodes.py  — V4
------------------------------------------------------
Changes from V3:
  TASK 4 — Expanded source intelligence: researcher + auditor prompts now
            direct Tavily toward GitHub, LinkedIn, Substack, arXiv, Medium,
            and signal-rich technical sources.
  MISC   — Synthesizer system prompt updated to reference the deterministic
            scoring framework so findings are structured to match scoring rubric.
"""

from __future__ import annotations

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
# LLM instances
# ---------------------------------------------------------------------------
# ── DEFERRED INITIALIZATION ────────────────────────────────────────────────────────
# ChatOllama.__init__ performs synchronous HTTP operations when Ollama is
# running: it establishes an httpx session, probes /api/tags to verify the
# model exists, and may trigger a model warm-up.  If these constructors run
# at MODULE IMPORT TIME (i.e. as module-level globals), they execute in the
# main asyncio event-loop thread during the first request that imports this
# module — which is precisely the moment Starlette is trying to flush the
# SSE StreamingResponse.  The result: the TCP socket never receives the
# initial 2 KB padding + connected event, and the browser hangs forever.
#
# FIX: lazy-initialize all LLM instances inside a module-level function that
# is called once on first use.  The function is guarded by a sentinel so
# subsequent calls are a near-zero-cost dict lookup.
#
# This also allows environment variables to be overridden after import.

OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434")
OLLAMA_TIMEOUT  = float(os.getenv("OLLAMA_TIMEOUT", "180.0"))

_llm_cache: dict[str, Any] = {}


def _get_llms() -> tuple[Any, Any, Any, Any]:
    """Return (manager, researcher, auditor, synthesizer) LLMs.

    Instantiated lazily on first call so that ChatOllama.__init__ does NOT
    run at module import time and does NOT block the asyncio event loop
    during SSE stream setup.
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
        client_kwargs={"timeout": timeout}
    )
    
    _llm_cache["researcher"] = ChatOllama(
        model="llama3.1", 
        base_url=base_url, 
        temperature=0.3, 
        num_ctx=8192, 
        client_kwargs={"timeout": timeout}
    ).bind_tools([web_search_tool])
    
    _llm_cache["auditor"] = ChatOllama(
        model="llama3.1", 
        base_url=base_url, 
        temperature=0.2, 
        num_ctx=8192, 
        client_kwargs={"timeout": timeout}
    ).bind_tools([web_search_tool])
    
    _llm_cache["synthesizer"] = ChatOllama(
        model="deepseek-r1:8b", 
        base_url=base_url, 
        temperature=0, 
        num_ctx=8192, 
        client_kwargs={"timeout": timeout}
    )

    return (
        _llm_cache["manager"],
        _llm_cache["researcher"],
        _llm_cache["auditor"],
        _llm_cache["synthesizer"],
    )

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
    _manager_llm, _, _, _ = _get_llms()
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
# ── TASK 4: Expanded Market Researcher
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
Write a report with these exact sections:

## Market Size & TAM
  State the TAM with exact $ figure and source. If >$1B, say so explicitly.

## Growth Rate
  State CAGR or YoY growth with exact % and source.

## Competitive Landscape
  Top 3-5 competitors with differentiators. Note enterprise/B2B positioning.

## Enterprise & Customer Signals
  ARR estimates, notable enterprise customers, B2B indicators.

## OSS & Developer Community
  GitHub repo URL, star count, contributor count, fork count.

## Founder & Team Signals
  Founder names, LinkedIn profiles, prior companies, exits, academic background.

## Recent Intelligence
  Funding rounds, partnerships, product launches (last 12 months).

## Regulatory Environment
  Relevant regulations, compliance posture (GDPR, SOC2, etc.).

Cite every fact with a source URL on the same line.
"""


async def market_researcher_node(state: VentureAnalystState) -> dict:
    _, _researcher_llm, _, _ = _get_llms()
    guidance = state.get("metadata", {}).get("manager_guidance", "")
    user_prompt = (
        f"Research the market for: {state['query']}"
        + (f"\n\nOrchestrator guidance: {guidance}" if guidance else "")
    )
    return await _execute_agent_with_tools(state, _researcher_llm, "market_researcher", _RESEARCHER_SYSTEM, user_prompt)

# ---------------------------------------------------------------------------
# ── TASK 4: Expanded Technical Auditor
# ---------------------------------------------------------------------------
_AUDITOR_SYSTEM = """\
You are the Technical Auditor for the Autonomous Venture Analyst.

Your job is to surface SPECIFIC technical evidence that feeds into a deterministic scoring rubric.
The rubric awards points for: GitHub traction, scalable architecture, active contributors, IP/patents,
proprietary datasets, ecosystem, and network effects.

SEARCH STRATEGY — run targeted searches using these source channels:
  1. GitHub presence:      "site:github.com <company>" OR "<company> open source repo"
  2. GitHub metrics:       "<company> github stars forks contributors"
  3. Technical stack:      "<company> tech stack engineering blog"
  4. Architecture:         "site:medium.com <company> engineering" OR "site:substack.com <company>"
  5. Academic/research:    "site:arxiv.org <company>" OR "<company> research paper"
  6. IP & patents:         "<company> patent filed" OR "<company> proprietary technology"
  7. Hiring signals:       "<company> jobs software engineer ML" — reveals tech direction
  8. Security/compliance:  "<company> SOC2 GDPR compliance security"

CRITICAL SEARCH RULES:
  - Use SHORT queries (3-6 words max)
  - Call web_search 3-5 times covering different technical angles
  - Capture EXACT numbers: GitHub stars, contributors, PRs/month, lines of code

REQUIRED OUTPUT STRUCTURE:

## GitHub & OSS Presence
  Repo URL, star count, contributor count, fork count, commit frequency.
  State explicitly: "X contributors" so scoring system can detect it.

## Core Technology Stack
  Languages, frameworks, infrastructure. Is it microservices? Cloud-native? Kubernetes?

## Architecture Assessment
  Is the architecture horizontally scalable? Distributed? Async-first?

## IP & Proprietary Technology
  Patents filed, proprietary algorithms, custom models, trade secrets.
  State explicitly if proprietary technology exists.

## Founder Engineering Pedigree
  GitHub profiles of founders/CTO, prior companies, academic publications (arXiv),
  ex-FAANG/ex-OpenAI/PhD indicators.

## Hiring Signals
  Open roles in ML/AI/infra — signals roadmap and growth.

## Security & Compliance
  SOC2 certification, GDPR compliance, bug bounty program, security audits.

## Technical Red Flags
  Single points of failure, outdated dependencies, no OSS footprint, thin team.

## Ecosystem & Network Effects
  Plugin ecosystem, marketplace, developer adoption signals, switching costs.

Cite every claim with a URL.
"""


async def technical_auditor_node(state: VentureAnalystState) -> dict:
    _, _, _auditor_llm, _ = _get_llms()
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

You have findings from a Market Researcher and Technical Auditor.
Synthesize them into an executive summary using EXACTLY these sections:

1. 🎯 **Venture Overview**
   One-paragraph summary of the company, product, and mission.

2. 📈 **Market Opportunity**
   TAM with explicit $ figure, growth rate with explicit %, competitive landscape.
   Name the top 3 competitors and their moats.

3. 🔧 **Technical Assessment**
   GitHub metrics (stars/contributors), architecture quality, IP/patents, scalability.
   Include explicit numbers for the scoring system.

4. 👥 **Founder & Team**
   Founder backgrounds, prior exits, LinkedIn signals, academic pedigree.
   Call out: "Prior exit: Yes/No", "Ex-FAANG: Yes/No".

5. ⚠️ **Key Risks**
   Top 3-5 risks: regulatory, competitive, technical, team concentration.

6. ✅ **Investment Signals**
   Bulleted list of the strongest positive signals found.

7. 🔒 **Competitive Moat**
   Proprietary dataset/infra, network effects, switching costs, OSS ecosystem.
   Call out: "Proprietary infrastructure: Yes/No", "Network effects: Yes/No".

8. 🏁 **Recommendation**
   One of: PASS | WATCH | INVEST
   One-line justification.

Target length: 600-800 words. Be data-backed. Include exact numbers wherever found.
Every section should contain verifiable facts, not opinions.
"""


async def synthesizer_node(state: VentureAnalystState) -> dict:
    _, _, _, _synthesizer_llm = _get_llms()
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