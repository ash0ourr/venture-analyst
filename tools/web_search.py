"""
tools/web_search.py
-------------------
Resilient Tavily-backed LangChain tool for current web research.

KEY FIX: Uses **kwargs + flexible key extraction to survive local LLM
tool-calling hallucinations (e.g. {"Search": "..."} instead of {"query": "..."}).
"""

from __future__ import annotations

import os
from typing import Any

from langchain_community.tools.tavily_search import TavilySearchResults
from langchain_core.tools import tool


# Ordered list of key names local LLMs are known to hallucinate.
# We try each in sequence and fall back to grabbing the first value.
_QUERY_KEY_CANDIDATES = (
    "query",
    "Search",
    "search",
    "q",
    "input",
    "text",
    "search_query",
)


def _extract_query(kwargs: dict[str, Any]) -> str | None:
    """
    Robustly extract the search string from whatever the LLM sent.
    Tries known hallucinated key names first, then falls back to the
    first string value in the dict.
    """
    for key in _QUERY_KEY_CANDIDATES:
        value = kwargs.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()

    # Last resort: grab the first non-empty string value
    for value in kwargs.values():
        if isinstance(value, str) and value.strip():
            return value.strip()

    return None


@tool
def web_search(**kwargs: Any) -> str:
    """
    Search the web for current information about companies, markets,
    technology, regulation, competitors, and recent news.

    Args:
        query: The search query string.

    Returns source URLs and text snippets from Tavily.
    """
    if not os.getenv("TAVILY_API_KEY"):
        return (
            "[WebSearch ERROR] TAVILY_API_KEY is not set. "
            "Add it to your .env file."
        )

    extracted_query = _extract_query(kwargs)
    if not extracted_query:
        return (
            f"[WebSearch ERROR] Could not extract a search query from the "
            f"provided arguments: {kwargs!r}"
        )

    try:
        tavily = TavilySearchResults(
            max_results=3,
            search_depth="basic",
            include_answer=True,
            include_raw_content=False,
            include_images=False,
        )
        results = tavily.invoke({"query": extracted_query})
    except Exception as exc:
        return f"[WebSearch ERROR] {type(exc).__name__}: {exc}"

    if not results:
        return f"No results found for query: {extracted_query!r}"

    lines = [f"Search results for: {extracted_query!r}\n"]
    if isinstance(results, str):
        return results

    for i, item in enumerate(results, 1):
        if not isinstance(item, dict):
            lines.append(f"{i}. {item}")
            continue
        lines.append(
            f"{i}. {item.get('title', 'Untitled')}\n"
            f"   URL: {item.get('url', 'N/A')}\n"
            f"   Snippet: {item.get('content', 'N/A')}"
        )

    return "\n\n".join(lines)