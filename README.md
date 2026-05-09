# Autonomous Venture Analyst

A production-grade, multi-agent AI system designed to autonomously research startups, technical repositories, and market trends. This project utilizes a sophisticated LangGraph state machine to orchestrate specialized AI agents that scrape real-time intelligence and generate deterministically scored investment reports.

## Core Architecture
* **Multi-Agent Orchestration**: Built with **LangGraph**, utilizing a state-machine approach to manage handoffs between Manager, Researcher, Technical Auditor, and Synthesizer agents.
* **Asynchronous Backend**: Powered by **FastAPI**, featuring a custom event-loop architecture that isolates heavy LLM initialization into thread pools to prevent ASGI server starvation.
* **Real-time Streaming**: Implements **Bidirectional WebSockets** to bypass traditional HTTP buffering, delivering token-by-token generation and live tool logs to the UI.
* **Human-in-the-Loop (HITL)**: Uses **SQLite Checkpoints** to persist graph state, allowing the system to pause for human guidance and resume seamlessly without losing context.

## Specialized AI Workflow
1.  **The Manager**: Plans the research strategy and evaluates findings for quality.
2.  **Market Researcher**: Scrapes financial data, TAM, and competitor signals using the **Tavily API**.
3.  **Technical Auditor**: Evaluates GitHub repositories, IP signals, and architecture scalability.
4.  **Deterministic Scoring**: A custom Python engine that scans findings for verifiable signals (e.g., "$1B+ TAM", "10+ GitHub contributors") to compute an objective /100 score.
5.  **Synthesizer**: Generates a professional, structured Markdown investment report.

## Tech Stack
* **Language**: Python 3.11+, JavaScript (Vanilla)
* **AI Frameworks**: LangChain, LangGraph
* **Models**: DeepSeek-R1 (Orchestration), Llama 3.1 (Research) via **Ollama**
* **Database**: SQLAlchemy (Async), SQLite (Check-pointing)
* **Frontend**: Responsive Dark-Mode Dashboard with live hardware stats (CPU/RAM/VRAM)

## Getting Started
1. **Configure Environment**: Add your `TAVILY_API_KEY` to a `.env` file.
2. **Start Database**: The app automatically initializes `ventureanalyst.db` and `checkpoints.db` on first run.
3. **Run Backend**: `uvicorn main:app --reload --port 8000`
4. **Launch Frontend**: Open `index.html` via a local server (e.g., VS Code Live Server).

---
*Developed by Ahmed Osama Ashour — Computer Engineering Graduate from Ain Shams University.*
