"""
VentureAnalyst V4 — FastAPI Backend
====================================
BUG-FIX PATCH (streaming hang):
  FIX 1  — psutil.cpu_percent(interval=0.2) replaced with run_in_executor
            so the synchronous 200 ms time.sleep() inside psutil never runs on
            the event-loop thread. This poll fires every 3 s from the frontend;
            a 200 ms block every 3 s is enough to starve the SSE/WS writer.
  FIX 2  — _run_analysis / _resume_analysis keep their 1.5 s yield-barrier,
            but it is now a true decoupling barrier *and* the WebSocket path
            makes it unnecessary (WS handshake is independent of HTTP flush).
  FIX 3  — connectStream() in app.js is now WebSocket-based; this file's
            existing /analyze/{job_id}/ws endpoint is already correct and
            receives those connections.
  FIX 4  — QUEUE REUSE RACE CONDITION ELIMINATED:
            _job_queues is now a dict[str, set[asyncio.Queue]].  Every WS
            connection creates a brand-new queue and adds it to the set.  The
            finally block discards only its own queue, so Socket A can never
            delete Socket B's queue.  _publish fans out to every queue in the
            set so all concurrent listeners receive every event.
  FIX 5  — _handle_graph_event (Task 1): now emits clean, human-readable
            summaries instead of raw dict strings.  No more {'input': ...}
            spam in the event feed.  Each event type extracts the most useful
            signal and formats it as a concise English sentence.

Previous changes kept intact (Tasks 1-5, HITL, delete, scoring, etc.).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator, Optional, cast

import bcrypt
import psutil
import sqlalchemy as sa
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.security import OAuth2PasswordBearer
from jose import JWTError, jwt
from langchain_core.messages import BaseMessage, HumanMessage
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver
from langgraph.graph.state import CompiledStateGraph
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

load_dotenv()

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
SECRET_KEY = os.getenv("SECRET_KEY", "CHANGE_ME_IN_PROD_use_openssl_rand_hex_32")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60 * 24

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./ventureanalyst.db")
CHECKPOINT_DB_PATH = os.getenv("CHECKPOINT_DB_PATH", "./checkpoints.db")

# ---------------------------------------------------------------------------
# SQLAlchemy
# ---------------------------------------------------------------------------
engine = create_async_engine(DATABASE_URL, echo=False, future=True)
AsyncSessionLocal = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
metadata = sa.MetaData()

users_table = sa.Table(
    "users", metadata,
    sa.Column("id", sa.String(36), primary_key=True, default=lambda: str(uuid.uuid4())),
    sa.Column("email", sa.String(255), unique=True, nullable=False, index=True),
    sa.Column("username", sa.String(100), unique=True, nullable=False),
    sa.Column("hashed_password", sa.String(255), nullable=False),
    sa.Column("created_at", sa.DateTime, default=lambda: datetime.now(timezone.utc)),
    sa.Column("is_active", sa.Boolean, default=True),
)

jobs_table = sa.Table(
    "jobs", metadata,
    sa.Column("id", sa.String(36), primary_key=True, default=lambda: str(uuid.uuid4())),
    sa.Column("user_id", sa.String(36), sa.ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True),
    sa.Column("query", sa.Text, nullable=False),
    sa.Column("status", sa.String(20), default="pending"),
    sa.Column("overall_score", sa.Integer, nullable=True),
    sa.Column("score_breakdown", sa.Text, nullable=True),
    sa.Column("report_markdown", sa.Text, nullable=True),
    sa.Column("events_json", sa.Text, default="[]"),
    sa.Column("created_at", sa.DateTime, default=lambda: datetime.now(timezone.utc)),
    sa.Column("completed_at", sa.DateTime, nullable=True),
)

# ---------------------------------------------------------------------------
# Auth helpers
# ---------------------------------------------------------------------------
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/login")


def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()


def verify_password(plain: str, hashed: str) -> bool:
    return bcrypt.checkpw(plain.encode(), hashed.encode())


def create_access_token(data: dict, expires_delta: Optional[timedelta] = None) -> str:
    to_encode = {**data, "exp": datetime.now(timezone.utc) + (expires_delta or timedelta(minutes=15))}
    return jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)


async def get_current_user(token: str = Depends(oauth2_scheme)) -> dict:
    exc = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        user_id: str | None = payload.get("sub")
        if not user_id:
            raise exc
    except JWTError:
        raise exc

    async with AsyncSessionLocal() as sess:
        result = await sess.execute(sa.select(users_table).where(users_table.c.id == user_id))
        user = result.mappings().first()
        if not user:
            raise exc
        return dict(user)


# ---------------------------------------------------------------------------
# Pydantic schemas
# ---------------------------------------------------------------------------
class UserRegister(BaseModel):
    email: str
    username: str
    password: str


class UserLogin(BaseModel):
    email: str
    password: str


class TokenResponse(BaseModel):
    access_token: str
    token_type: str
    username: str
    user_id: str


class AnalyzeRequest(BaseModel):
    query: str


class ResumeRequest(BaseModel):
    feedback: str = ""


class JobOut(BaseModel):
    id: str
    query: str
    status: str
    overall_score: Optional[int]
    score_breakdown: Optional[dict]
    report_markdown: Optional[str]
    created_at: str
    completed_at: Optional[str]


# ---------------------------------------------------------------------------
# Lifespan
# ---------------------------------------------------------------------------
_checkpointer: Optional[AsyncSqliteSaver] = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    global _checkpointer
    async with engine.begin() as conn:
        await conn.run_sync(metadata.create_all)
    async with AsyncSqliteSaver.from_conn_string(CHECKPOINT_DB_PATH) as checkpointer:
        _checkpointer = checkpointer
        yield
    _checkpointer = None
    await engine.dispose()


app = FastAPI(title="VentureAnalyst V4", version="4.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "http://localhost:5500",
        "http://127.0.0.1:5500",
        "http://localhost:8000",
        "http://127.0.0.1:8000",
        "http://localhost:5501",
        "http://127.0.0.1:5501",
        "null",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["*"],
)

# ---------------------------------------------------------------------------
# In-memory event bus
# ---------------------------------------------------------------------------
# FIX 4: _job_queues is now a dict of *sets* of queues.
_job_queues: dict[str, set[asyncio.Queue]] = {}
_job_events: dict[str, list[dict]] = {}
_notifications: dict[str, list[dict]] = {}


def _push_notification(user_id: str, notif: dict) -> None:
    if user_id not in _notifications:
        _notifications[user_id] = []
    _notifications[user_id].insert(0, {
        **notif,
        "id": str(uuid.uuid4()),
        "ts": datetime.now(timezone.utc).isoformat(),
        "read": False,
    })
    _notifications[user_id] = _notifications[user_id][:50]


async def _publish(job_id: str, event: dict) -> None:
    if job_id not in _job_events:
        _job_events[job_id] = []
    event = {**event, "seq": len(_job_events[job_id]) + 1}
    _job_events[job_id].append(event)

    if job_id in _job_queues:
        for q in list(_job_queues[job_id]):
            await q.put(event)

    events = _job_events.get(job_id, [])
    if event.get("type") in ("done", "error", "paused") or len(events) % 5 == 0:
        async with AsyncSessionLocal() as sess:
            await sess.execute(
                jobs_table.update()
                .where(jobs_table.c.id == job_id)
                .values(events_json=json.dumps(events))
            )
            await sess.commit()


# ---------------------------------------------------------------------------
# WebSocket auth helper
# ---------------------------------------------------------------------------
async def _ws_get_user(token: str) -> dict | None:
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        user_id: str | None = payload.get("sub")
        if not user_id:
            return None
    except JWTError:
        return None

    async with AsyncSessionLocal() as sess:
        result = await sess.execute(sa.select(users_table).where(users_table.c.id == user_id))
        user = result.mappings().first()
        return dict(user) if user else None


# ---------------------------------------------------------------------------
# WebSocket stream endpoint (primary streaming transport)
# ---------------------------------------------------------------------------
@app.websocket("/analyze/{job_id}/ws")
async def ws_stream_job(websocket: WebSocket, job_id: str, token: str = Query(...)):
    user = await _ws_get_user(token)
    if not user:
        await websocket.close(code=4401, reason="Unauthorized")
        return

    async with AsyncSessionLocal() as sess:
        result = await sess.execute(
            sa.select(jobs_table).where(
                (jobs_table.c.id == job_id) & (jobs_table.c.user_id == user["id"])
            )
        )
        job = result.mappings().first()

    if not job:
        await websocket.close(code=4404, reason="Job not found")
        return

    await websocket.accept()
    logger.info("[WS] Connected job=%s user=%s", job_id, user["id"])

    await websocket.send_json({
        "type":    "connected",
        "job_id":  job_id,
        "message": "Stream established. Initializing AI agents...",
        "seq":     0,
    })

    for ev in list(_job_events.get(job_id, [])):
        try:
            await websocket.send_json(ev)
        except Exception:
            return

    async with AsyncSessionLocal() as sess:
        result = await sess.execute(
            sa.select(jobs_table.c.status).where(jobs_table.c.id == job_id)
        )
        status_val = result.scalar()

    if status_val in ("done", "error"):
        await websocket.send_json(
            {"type": "done" if status_val == "done" else "error", "job_id": job_id}
        )
        await websocket.close()
        return

    q: asyncio.Queue = asyncio.Queue()
    if job_id not in _job_queues:
        _job_queues[job_id] = set()
    _job_queues[job_id].add(q)

    PING_INTERVAL = 20
    try:
        while True:
            try:
                event = await asyncio.wait_for(q.get(), timeout=PING_INTERVAL)
                await websocket.send_json(event)
                if event.get("type") in ("done", "error"):
                    break
            except asyncio.TimeoutError:
                await websocket.send_json({"type": "ping"})

    except WebSocketDisconnect:
        logger.info("[WS] Client disconnected job=%s", job_id)
    except Exception as exc:
        logger.error("[WS] Error job=%s: %s", job_id, exc)
        try:
            await websocket.send_json({"type": "error", "message": str(exc)})
        except Exception:
            pass
    finally:
        if job_id in _job_queues:
            _job_queues[job_id].discard(q)
            if not _job_queues[job_id]:
                del _job_queues[job_id]
        logger.info("[WS] Closed job=%s", job_id)


# ---------------------------------------------------------------------------
# Auth endpoints
# ---------------------------------------------------------------------------
@app.post("/register", response_model=TokenResponse, status_code=201)
async def register(body: UserRegister):
    async with AsyncSessionLocal() as sess:
        existing = await sess.execute(
            sa.select(users_table).where(
                (users_table.c.email == body.email) | (users_table.c.username == body.username)
            )
        )
        if existing.mappings().first():
            raise HTTPException(status_code=409, detail="Email or username already registered")

        user_id = str(uuid.uuid4())
        await sess.execute(users_table.insert().values(
            id=user_id, email=body.email, username=body.username,
            hashed_password=hash_password(body.password),
        ))
        await sess.commit()

    token = create_access_token({"sub": user_id}, timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES))
    return TokenResponse(access_token=token, token_type="bearer", username=body.username, user_id=user_id)


@app.post("/login", response_model=TokenResponse)
async def login(body: UserLogin):
    async with AsyncSessionLocal() as sess:
        result = await sess.execute(sa.select(users_table).where(users_table.c.email == body.email))
        user = result.mappings().first()

    if not user or not verify_password(body.password, user["hashed_password"]):
        raise HTTPException(status_code=401, detail="Invalid email or password")

    token = create_access_token({"sub": user["id"]}, timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES))
    return TokenResponse(access_token=token, token_type="bearer", username=user["username"], user_id=user["id"])


@app.get("/me")
async def me(current_user: dict = Depends(get_current_user)):
    return {"id": current_user["id"], "email": current_user["email"], "username": current_user["username"]}


# ---------------------------------------------------------------------------
# Notifications
# ---------------------------------------------------------------------------
@app.get("/notifications")
async def get_notifications(current_user: dict = Depends(get_current_user)):
    notifs = _notifications.get(current_user["id"], [])
    return {"notifications": notifs, "unread": sum(1 for n in notifs if not n["read"])}


@app.post("/notifications/read-all")
async def mark_notifications_read(current_user: dict = Depends(get_current_user)):
    for n in _notifications.get(current_user["id"], []):
        n["read"] = True
    return {"ok": True}


# ---------------------------------------------------------------------------
# Jobs endpoints
# ---------------------------------------------------------------------------
@app.post("/analyze")
async def analyze(body: AnalyzeRequest, current_user: dict = Depends(get_current_user)):
    job_id = str(uuid.uuid4())
    async with AsyncSessionLocal() as sess:
        await sess.execute(jobs_table.insert().values(
            id=job_id, user_id=current_user["id"], query=body.query, status="pending",
        ))
        await sess.commit()

    asyncio.create_task(_run_analysis(job_id, body.query, current_user["id"]))
    return {"job_id": job_id, "status": "pending"}


async def _sse_generator(job_id: str, user_id: str) -> AsyncIterator[str]:
    q: asyncio.Queue = asyncio.Queue()
    if job_id not in _job_queues:
        _job_queues[job_id] = set()
    _job_queues[job_id].add(q)

    yield f": {' ' * 2048}\n\n"

    handshake = {
        "type": "connected",
        "job_id": job_id,
        "message": "Stream established. Initializing AI agents...",
        "seq": 0,
    }
    yield f"data: {json.dumps(handshake)}\n\n"
    await asyncio.sleep(0.05)

    stored = list(_job_events.get(job_id, []))
    for ev in stored:
        yield f"data: {json.dumps(ev)}\n\n"

    async with AsyncSessionLocal() as sess:
        result = await sess.execute(
            sa.select(jobs_table.c.status).where(jobs_table.c.id == job_id)
        )
        status_val = result.scalar()

    if status_val in ("done", "error"):
        terminal = {"type": "done" if status_val == "done" else "error", "job_id": job_id}
        yield f"data: {json.dumps(terminal)}\n\n"
        if job_id in _job_queues:
            _job_queues[job_id].discard(q)
            if not _job_queues[job_id]:
                del _job_queues[job_id]
        return

    HEARTBEAT_INTERVAL = 15
    try:
        while True:
            try:
                event = await asyncio.wait_for(q.get(), timeout=HEARTBEAT_INTERVAL)
                yield f"data: {json.dumps(event)}\n\n"
                if event.get("type") in ("done", "error"):
                    break
            except asyncio.TimeoutError:
                yield ": heartbeat\n\n"

    except (GeneratorExit, asyncio.CancelledError):
        logger.info("SSE client disconnected for job %s", job_id)
    except Exception as exc:
        logger.error("SSE generator error for job %s: %s", job_id, exc)
        try:
            yield f"data: {json.dumps({'type': 'error', 'message': str(exc)})}\n\n"
        except Exception:
            pass
    finally:
        if job_id in _job_queues:
            _job_queues[job_id].discard(q)
            if not _job_queues[job_id]:
                del _job_queues[job_id]


@app.get("/analyze/{job_id}/stream")
async def stream_job(job_id: str, current_user: dict = Depends(get_current_user)):
    async with AsyncSessionLocal() as sess:
        result = await sess.execute(
            sa.select(jobs_table).where(
                (jobs_table.c.id == job_id) & (jobs_table.c.user_id == current_user["id"])
            )
        )
        job = result.mappings().first()

    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    return StreamingResponse(
        _sse_generator(job_id, current_user["id"]),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-store, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
            "X-Content-Type-Options": "nosniff",
            "Transfer-Encoding": "chunked",
        },
    )


@app.post("/analyze/{job_id}/resume")
async def resume_job(job_id: str, body: ResumeRequest, current_user: dict = Depends(get_current_user)):
    feedback = body.feedback.strip()
    guidance = feedback or "Continue to final synthesis without additional human guidance."

    async with AsyncSessionLocal() as sess:
        result = await sess.execute(
            sa.select(jobs_table).where(
                (jobs_table.c.id == job_id) & (jobs_table.c.user_id == current_user["id"])
            )
        )
        job = result.mappings().first()
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")
        if job["status"] not in ("paused", "running"):
            raise HTTPException(status_code=409, detail=f"Job is not paused; status={job['status']}")

    if _checkpointer is None:
        raise HTTPException(status_code=503, detail="Checkpointer not ready")

    from graph.builder import build_graph
    graph: CompiledStateGraph = build_graph(_checkpointer)
    config: RunnableConfig = {"configurable": {"thread_id": job_id}}
    snapshot = await graph.aget_state(config)
    values = snapshot.values or {}
    meta = {**values.get("metadata", {}), "human_guidance": guidance,
            "human_guidance_at": datetime.now(timezone.utc).isoformat()}

    await graph.aupdate_state(config, {
        "messages": [HumanMessage(content=f"Human reviewer guidance: {guidance}")],
        "metadata": meta,
    })

    async with AsyncSessionLocal() as sess:
        await sess.execute(jobs_table.update().where(jobs_table.c.id == job_id).values(status="running"))
        await sess.commit()

    await _publish(job_id, {"type": "resume", "job_id": job_id, "data": "Human guidance received. Resuming synthesis."})
    asyncio.create_task(_resume_analysis(job_id, current_user["id"]))
    return {"job_id": job_id, "status": "running"}


@app.delete("/analyze/{job_id}", status_code=200)
async def delete_job(job_id: str, current_user: dict = Depends(get_current_user)):
    async with AsyncSessionLocal() as sess:
        result = await sess.execute(
            sa.select(jobs_table).where(
                (jobs_table.c.id == job_id) & (jobs_table.c.user_id == current_user["id"])
            )
        )
        job = result.mappings().first()

    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    if job_id in _job_queues:
        for q in list(_job_queues[job_id]):
            await q.put({"type": "error", "message": "Job deleted by user."})
        del _job_queues[job_id]

    async with AsyncSessionLocal() as sess:
        async with sess.begin():
            await sess.execute(jobs_table.delete().where(jobs_table.c.id == job_id))

    _job_events.pop(job_id, None)

    if _checkpointer is not None:
        try:
            conn = getattr(_checkpointer, "conn", None)
            if conn is not None:
                await conn.execute("DELETE FROM checkpoints WHERE thread_id = ?", (job_id,))
                await conn.execute("DELETE FROM checkpoint_blobs WHERE thread_id = ?", (job_id,))
                await conn.execute("DELETE FROM checkpoint_writes WHERE thread_id = ?", (job_id,))
                await conn.commit()
        except Exception as exc:
            logger.warning("Could not clean checkpoints for job %s: %s", job_id, exc)

    return {"job_id": job_id, "deleted": True}


@app.get("/jobs", response_model=list[JobOut])
async def list_jobs(current_user: dict = Depends(get_current_user)):
    async with AsyncSessionLocal() as sess:
        result = await sess.execute(
            sa.select(jobs_table)
            .where(jobs_table.c.user_id == current_user["id"])
            .order_by(jobs_table.c.created_at.desc())
        )
        rows = result.mappings().all()

    return [
        JobOut(
            id=r["id"], query=r["query"], status=r["status"],
            overall_score=r["overall_score"],
            score_breakdown=json.loads(r["score_breakdown"]) if r["score_breakdown"] else None,
            report_markdown=r["report_markdown"],
            created_at=str(r["created_at"]),
            completed_at=str(r["completed_at"]) if r["completed_at"] else None,
        )
        for r in rows
    ]


@app.get("/jobs/{job_id}", response_model=JobOut)
async def get_job(job_id: str, current_user: dict = Depends(get_current_user)):
    async with AsyncSessionLocal() as sess:
        result = await sess.execute(
            sa.select(jobs_table).where(
                (jobs_table.c.id == job_id) & (jobs_table.c.user_id == current_user["id"])
            )
        )
        job = result.mappings().first()

    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    return JobOut(
        id=job["id"], query=job["query"], status=job["status"],
        overall_score=job["overall_score"],
        score_breakdown=json.loads(job["score_breakdown"]) if job["score_breakdown"] else None,
        report_markdown=job["report_markdown"],
        created_at=str(job["created_at"]),
        completed_at=str(job["completed_at"]) if job["completed_at"] else None,
    )


# ---------------------------------------------------------------------------
# Chat endpoint
# ---------------------------------------------------------------------------
class ChatRequest(BaseModel):
    job_id: str
    message: str
    history: list[dict] = []


@app.post("/chat")
async def chat(body: ChatRequest, current_user: dict = Depends(get_current_user)):
    async with AsyncSessionLocal() as sess:
        result = await sess.execute(
            sa.select(jobs_table).where(
                (jobs_table.c.id == body.job_id) & (jobs_table.c.user_id == current_user["id"])
            )
        )
        job = result.mappings().first()

    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    report = job["report_markdown"] or "No report generated yet."

    async def _stream_chat() -> AsyncIterator[str]:
        from langchain_core.messages import HumanMessage as HM, SystemMessage as SM
        from langchain_ollama import ChatOllama

        _OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434")

        llm = ChatOllama(model="llama3.1", base_url=_OLLAMA_BASE_URL, temperature=0.3, num_ctx=8192)

        system = (
            "You are a venture analysis assistant. Answer questions based ONLY on the "
            "report below. Be concise and cite specific facts from the report.\n\n"
            f"--- REPORT START ---\n{report[:6000]}\n--- REPORT END ---"
        )

        msgs: list[BaseMessage] = [SM(content=system)]
        for h in body.history[-6:]:
            role = h.get("role", "user")
            content = h.get("content", "")
            if role == "user":
                msgs.append(HM(content=content))
            else:
                from langchain_core.messages import AIMessage
                msgs.append(AIMessage(content=content))
        msgs.append(HM(content=body.message))

        try:
            async for chunk in llm.astream(msgs):
                text = chunk.content if isinstance(chunk.content, str) else ""
                if text:
                    yield f"data: {json.dumps({'type': 'token', 'content': text})}\n\n"
                    await asyncio.sleep(0)
            yield f"data: {json.dumps({'type': 'done'})}\n\n"
        except Exception as exc:
            yield f"data: {json.dumps({'type': 'error', 'message': str(exc)})}\n\n"

    return StreamingResponse(
        _stream_chat(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache, no-store, no-transform",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


# ---------------------------------------------------------------------------
# System stats  (FIX 1: psutil in executor)
# ---------------------------------------------------------------------------
@app.get("/system-stats")
async def system_stats():
    loop = asyncio.get_event_loop()
    cpu_pct = await loop.run_in_executor(
        None, lambda: psutil.cpu_percent(interval=0.1)
    )

    mem = psutil.virtual_memory()
    ram_pct = mem.percent
    ram_used_gb = round(mem.used / (1024 ** 3), 1)
    ram_total_gb = round(mem.total / (1024 ** 3), 1)

    vram_pct = vram_used_gb = vram_total_gb = None
    mocked = False
    try:
        import pynvml
        pynvml.nvmlInit()
        handle = pynvml.nvmlDeviceGetHandleByIndex(0)
        info = pynvml.nvmlDeviceGetMemoryInfo(handle)
        vram_pct = round(int(info.used) / int(info.total) * 100, 1)
        vram_used_gb = round(int(info.used) / (1024 ** 3), 1)
        vram_total_gb = round(int(info.total) / (1024 ** 3), 1)
        pynvml.nvmlShutdown()
    except Exception:
        import random
        mocked = True
        vram_pct = round(min(95, ram_pct * 0.7 + random.uniform(-5, 8)), 1)
        vram_used_gb = round(vram_pct / 100 * 8, 1)
        vram_total_gb = 8.0

    return {
        "cpu": {"percent": cpu_pct},
        "ram": {"percent": ram_pct, "used_gb": ram_used_gb, "total_gb": ram_total_gb},
        "vram": {"percent": vram_pct, "used_gb": vram_used_gb, "total_gb": vram_total_gb, "mocked": mocked},
    }


# ---------------------------------------------------------------------------
# Deterministic weighted scoring
# ---------------------------------------------------------------------------
class ScoreBreakdown(BaseModel):
    market_score: int = 0
    technical_score: int = 0
    founder_score: int = 0
    moat_score: int = 0
    total: int = 0
    rationale: dict[str, list[str]] = {}


def _compute_weighted_score(report_md: str, query: str) -> ScoreBreakdown:
    text = report_md.lower()
    rationale: dict[str, list[str]] = {"market": [], "technical": [], "founder": [], "moat": []}

    market = 0
    tam_patterns = [r"\$[\d,.]+\s*b(?:illion)?", r"tam[^.]{0,60}\$[\d,.]+",
                    r"market[^.]{0,40}billion", r"[\d,.]+\s*billion[^.]{0,40}market"]
    if any(re.search(p, text) for p in tam_patterns):
        market += 2; rationale["market"].append("+2: TAM evidence of $1B+ market detected in report")
    growth_patterns = [r"(?:cagr|growth)[^.]{0,30}(?:2[0-9]|[3-9]\d)%",
                       r"(?:2[0-9]|[3-9]\d)%[^.]{0,30}(?:cagr|growth|yoy|annually)",
                       r"growing[^.]{0,30}(?:rapidly|quickly|exponentially|fast)"]
    if any(re.search(p, text) for p in growth_patterns):
        market += 1; rationale["market"].append("+1: Growth rate signal (>20% YoY or rapid growth) detected")
    if any(re.search(p, text) for p in [r"enterprise", r"b2b", r"saas", r"annual contract", r"arr\b"]):
        market += 1; rationale["market"].append("+1: Enterprise/B2B demand signals detected")
    if any(re.search(p, text) for p in [r"regulat(?:ory|ion)[^.]{0,40}(?:favor|tailwind|support|compli)",
                                         r"compliant\b", r"gdpr\b", r"soc\s*2"]):
        market += 1; rationale["market"].append("+1: Regulatory tailwinds or compliance posture detected")

    technical = 0
    oss_patterns = [r"github\.com", r"(?:[\d,]+)\s*stars?", r"open[- ]source", r"oss\b", r"repository", r"contributors?"]
    if sum(1 for p in oss_patterns if re.search(p, text)) >= 2:
        technical += 2; rationale["technical"].append("+2: GitHub/OSS traction signals found")
    elif any(re.search(p, text) for p in oss_patterns):
        technical += 1; rationale["technical"].append("+1: Partial OSS/GitHub signal detected")
    if any(re.search(p, text) for p in [r"microservice", r"kubernetes", r"cloud.native", r"distributed", r"scalab", r"horizontal", r"async"]):
        technical += 1; rationale["technical"].append("+1: Scalable architecture signals detected")
    if any(re.search(p, text) for p in [r"(?:1[0-9]|[2-9]\d|\d{3,})\s*contributors?", r"active[^.]{0,30}contributor"]):
        technical += 1; rationale["technical"].append("+1: Active contributor community detected (10+ contributors)")
    if any(re.search(p, text) for p in [r"patent", r"proprietary", r"trade secret", r"novel algorithm", r"custom model"]):
        technical += 1; rationale["technical"].append("+1: Proprietary technology or IP mentioned")

    founder = 0
    if any(re.search(p, text) for p in [r"acqui(?:red|sition)", r"prior exit", r"previous exit", r"ipo\b", r"founded[^.]{0,60}(?:sold|acquired|exited)"]):
        founder += 2; rationale["founder"].append("+2: Prior exit or acquisition by founding team detected")
    if any(re.search(p, text) for p in [r"phd\b", r"ex.(?:google|meta|apple|amazon|microsoft|openai|deepmind|stanford|mit|cmu)", r"research scientist", r"principal engineer"]):
        founder += 1; rationale["founder"].append("+1: Elite technical background detected")
    if any(re.search(p, text) for p in [r"linkedin", r"founded[^.]{0,40}(?:cto|ceo|co-founder)", r"serial entrepreneur"]):
        founder += 1; rationale["founder"].append("+1: LinkedIn or founder credibility signals detected")

    moat = 0
    if any(re.search(p, text) for p in [r"proprietary (?:infra|data|platform|model|dataset)", r"unique dataset", r"data moat", r"custom infra"]):
        moat += 2; rationale["moat"].append("+2: Proprietary infrastructure or unique dataset identified")
    if any(re.search(p, text) for p in [r"ecosystem", r"developer adoption", r"plugin", r"marketplace", r"community[^.]{0,30}(?:growing|strong|active)"]):
        moat += 1; rationale["moat"].append("+1: Strong OSS or developer ecosystem traction detected")
    if any(re.search(p, text) for p in [r"network effect", r"switching cost", r"lock.in", r"viral", r"flywheel"]):
        moat += 1; rationale["moat"].append("+1: Network effects or switching costs mentioned")

    raw_total = market + technical + founder + moat
    normalized = max(20, round((raw_total / 18) * 100))

    return ScoreBreakdown(
        market_score=market, technical_score=technical,
        founder_score=founder, moat_score=moat,
        total=normalized, rationale=rationale,
    )


# ---------------------------------------------------------------------------
# Graph drivers
# ---------------------------------------------------------------------------
async def _run_analysis(job_id: str, query: str, user_id: str) -> None:
    await asyncio.sleep(1.5)

    async with AsyncSessionLocal() as sess:
        await sess.execute(jobs_table.update().where(jobs_table.c.id == job_id).values(status="running"))
        await sess.commit()

    await _publish(job_id, {"type": "phase_change", "data": "Initializing orchestration pipeline..."})

    initial_state = {
        "query": query,
        "messages": [HumanMessage(content=query)],
        "findings": [],
        "summary": None,
        "phase": "research",
        "quality": None,
        "iterations": 0,
        "metadata": {"job_id": job_id, "user_id": user_id},
    }
    await _drive_graph(job_id=job_id, graph_input=initial_state, user_id=user_id)


async def _resume_analysis(job_id: str, user_id: str) -> None:
    await asyncio.sleep(1.5)
    await _drive_graph(job_id=job_id, graph_input=None, user_id=user_id)


async def _drive_graph(job_id: str, graph_input: dict[str, Any] | None, user_id: str = "") -> None:
    from graph.builder import build_graph

    if _checkpointer is None:
        await _fail_job(job_id, "Graph checkpointer is not ready")
        return

    graph: CompiledStateGraph = build_graph(_checkpointer)
    config: RunnableConfig = {"configurable": {"thread_id": job_id}}
    report_chunks: list[str] = []

    try:
        async for event in graph.astream_events(cast(Any, graph_input), config=config, version="v2"):
            chunk_text = await _handle_graph_event(job_id, cast(Any, event))
            if chunk_text:
                report_chunks.append(chunk_text)

        snapshot = await graph.aget_state(config)
        if "synthesizer" in set(snapshot.next or ()):
            async with AsyncSessionLocal() as sess:
                await sess.execute(jobs_table.update().where(jobs_table.c.id == job_id).values(status="paused"))
                await sess.commit()
            await _publish(job_id, {
                "type": "paused", "job_id": job_id,
                "data": "Agents have collected their data. Review findings or provide additional guidance before final synthesis.",
            })
            _push_notification(user_id, {"type": "hitl", "title": "Review Required",
                                          "body": f"Job {job_id[:8]} is waiting for your input before final synthesis."})
            return

        values = snapshot.values or {}
        report_md = "".join(report_chunks) or values.get("summary") or "Report generation completed."

        async with AsyncSessionLocal() as sess:
            result = await sess.execute(sa.select(jobs_table.c.query).where(jobs_table.c.id == job_id))
            query_text = result.scalar() or ""

        score_obj = _compute_weighted_score(report_md, query_text)
        breakdown_md = _render_score_breakdown(score_obj)
        report_md = report_md + "\n\n---\n\n" + breakdown_md

        async with AsyncSessionLocal() as sess:
            await sess.execute(
                jobs_table.update().where(jobs_table.c.id == job_id).values(
                    status="done", report_markdown=report_md,
                    overall_score=score_obj.total,
                    score_breakdown=json.dumps(score_obj.model_dump()),
                    events_json=json.dumps(_job_events.get(job_id, [])),
                    completed_at=datetime.now(timezone.utc),
                )
            )
            await sess.commit()

        await _publish(job_id, {
            "type": "done", "job_id": job_id, "score": score_obj.total,
            "score_breakdown": score_obj.model_dump(),
        })
        _push_notification(user_id, {"type": "done", "title": "Analysis Complete",
                                      "body": f"Report ready — scored {score_obj.total}/100."})

    except Exception as exc:
        logger.exception("Graph execution failed for job %s", job_id)
        await _fail_job(job_id, str(exc))
        _push_notification(user_id, {"type": "error", "title": "Analysis Failed",
                                      "body": f"Job {job_id[:8]} failed: {str(exc)[:120]}"})


def _render_score_breakdown(score: ScoreBreakdown) -> str:
    lines = [
        "## 📊 Investment Score Breakdown", "",
        f"**Overall Score: {score.total}/100**", "",
        "| Dimension | Points | Max |", "|-----------|--------|-----|",
        f"| Market Opportunity | {score.market_score} | 5 |",
        f"| Technical Strength | {score.technical_score} | 5 |",
        f"| Founder Credibility | {score.founder_score} | 4 |",
        f"| Competitive Moat | {score.moat_score} | 4 |",
        f"| **Total (raw)** | **{score.market_score + score.technical_score + score.founder_score + score.moat_score}** | **18** |",
        "", "### Point-by-Point Rationale", "",
    ]
    for dimension, points in score.rationale.items():
        if points:
            lines.append(f"**{dimension.title()}**")
            for p in points:
                lines.append(f"- {p}")
            lines.append("")
    lines.append("_Scores are computed deterministically from evidence signals extracted from the research findings._")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# _handle_graph_event  (Task 1 / FIX 5)
# ---------------------------------------------------------------------------
# Previously this sent raw Python dict strings like {'input': {'query': ...}}
# to the frontend, making the event feed completely unreadable.
#
# Now every event type produces a clean, human-readable English summary:
#
#   on_chain_start  → "Agent "<name>" started — query: "<last human msg>""
#                     or "Agent "<name>" began processing"
#
#   on_chain_end    → "Agent "<name>" completed — N finding(s) collected"
#                     or quality / phase fallbacks
#
#   on_tool_start   → 'Tool "<name>" called — query: "<search term>"'
#                     Extracts .query / .url / .input from the tool's input
#                     dict so the user can see what was actually searched.
#
#   on_tool_end     → 'Tool "<name>" returned N result(s)'
#                     or a short text preview — never a raw dict dump.
#
#   on_chat_model_stream (synthesizer only)
#                   → token pass-through for live report streaming (unchanged)
# ---------------------------------------------------------------------------

def _extract_last_human_message(data: dict) -> str:
    """
    Pull the text content of the last HumanMessage from chain input data.

    Handles both live LangChain message objects (with .type / .content
    attributes) and plain dict representations from serialised checkpoints.
    Returns an empty string when nothing useful can be found so callers can
    fall back gracefully.
    """
    try:
        # Prefer input.messages, fall back to top-level messages key
        messages = data.get("input", {}).get("messages", [])
        if not messages:
            messages = data.get("messages", [])
        for msg in reversed(messages):
            # Live LangChain BaseMessage objects
            if hasattr(msg, "content") and hasattr(msg, "type"):
                if getattr(msg, "type", "") == "human":
                    content = msg.content
                    return (content if isinstance(content, str) else str(content))[:200]
            # Serialised dict representations
            if isinstance(msg, dict) and msg.get("type") == "human":
                return str(msg.get("content", ""))[:200]
    except Exception:
        pass
    return ""


async def _handle_graph_event(job_id: str, event: dict) -> str:
    """
    Convert a raw LangGraph astream_events dict into a clean frontend event.

    Returns the chunk text when the event carries a synthesiser token so the
    caller can accumulate report_chunks; returns "" for all other event types.
    """
    kind = event.get("event", "")
    name = event.get("name", "")
    data = event.get("data", {}) or {}

    # ── on_chain_start ────────────────────────────────────────────────────────
    # Surface a friendly "Agent began processing" message, including the
    # triggering query when we can extract it from the incoming message list.
    if kind == "on_chain_start":
        human_msg = _extract_last_human_message(data)
        if human_msg:
            # Truncate long queries to keep the feed readable
            preview = human_msg[:120]
            if len(human_msg) > 120:
                preview += "…"
            summary = f'Agent "{name}" started — analyzing: "{preview}"'
        else:
            summary = f'Agent "{name}" began processing'
        await _publish(job_id, {"type": "node_start", "node": name, "data": summary})

    # ── on_chain_end ──────────────────────────────────────────────────────────
    # Report what the agent produced: number of findings, quality assessment,
    # or pipeline phase. Fall back to a generic completion message.
    elif kind == "on_chain_end":
        output = data.get("output", {}) or {}
        if isinstance(output, dict):
            findings = output.get("findings", [])
            phase    = output.get("phase", "")
            quality  = output.get("quality", "")
            if findings:
                count   = len(findings)
                summary = f'Agent "{name}" completed — {count} finding{"s" if count != 1 else ""} collected'
            elif quality:
                summary = f'Agent "{name}" completed — quality assessment: {quality}'
            elif phase:
                summary = f'Agent "{name}" completed — pipeline advancing to: {phase}'
            else:
                summary = f'Agent "{name}" completed successfully'
        else:
            summary = f'Agent "{name}" completed successfully'
        await _publish(job_id, {"type": "node_end", "node": name, "data": summary})

    # ── on_tool_start ─────────────────────────────────────────────────────────
    # Show the tool name AND the specific search query / URL so the user can
    # see exactly what the agent is looking up. Handles both dict and string
    # input formats that Tavily / LangChain tools produce.
    elif kind == "on_tool_start":
        raw_input = data.get("input", "")
        if isinstance(raw_input, dict):
            # Pick the most informative key available
            query_val = (
                raw_input.get("query")
                or raw_input.get("url")
                or raw_input.get("input")
                or raw_input.get("search_query")
                or ""
            )
        else:
            query_val = str(raw_input)

        query_val = str(query_val).strip()
        if len(query_val) > 160:
            query_val = query_val[:157] + "…"

        if query_val:
            summary = f'Tool "{name}" called — searching: "{query_val}"'
        else:
            summary = f'Tool "{name}" invoked'
        await _publish(job_id, {"type": "tool_start", "tool": name, "input": summary})

    # ── on_tool_end ───────────────────────────────────────────────────────────
    # Show a result count or a short text preview. Never dump the raw payload
    # — Tavily responses can be several KB of JSON.
    elif kind == "on_tool_end":
        raw_output = data.get("output", "")
        if isinstance(raw_output, list):
            count   = len(raw_output)
            summary = f'Tool "{name}" returned {count} result{"s" if count != 1 else ""}'
        elif isinstance(raw_output, dict):
            items = raw_output.get("results", raw_output.get("items", []))
            if items:
                count   = len(items)
                summary = f'Tool "{name}" returned {count} result{"s" if count != 1 else ""}'
            else:
                summary = f'Tool "{name}" completed'
        elif isinstance(raw_output, str) and raw_output.strip():
            preview = raw_output.strip().replace("\n", " ")
            if len(preview) > 140:
                preview = preview[:137] + "…"
            summary = f'Tool "{name}" result: "{preview}"'
        else:
            summary = f'Tool "{name}" completed'
        await _publish(job_id, {"type": "tool_result", "tool": name, "output": summary})

    # ── on_chat_model_stream ──────────────────────────────────────────────────
    # Pass synthesiser tokens through unchanged — they build the live report.
    # Any other model's tokens are silently discarded to avoid noise.
    elif kind == "on_chat_model_stream" and name == "synthesizer":
        chunk_text = _chunk_to_text(data.get("chunk"))
        if chunk_text:
            await _publish(job_id, {"type": "token", "content": chunk_text})
            return chunk_text

    # All other event kinds (on_llm_start, on_retriever_*, etc.) are silently
    # dropped — they add no user-visible value and would flood the feed.
    return ""


def _chunk_to_text(chunk) -> str:
    """Extract plain text from a LangChain AIMessageChunk, handling both str
    and list content formats produced by different model providers."""
    if not chunk or not hasattr(chunk, "content") or not chunk.content:
        return ""
    if isinstance(chunk.content, str):
        return chunk.content
    if isinstance(chunk.content, list):
        return "".join(
            b.get("text", "") if isinstance(b, dict) and b.get("type") == "text"
            else (b if isinstance(b, str) else "")
            for b in chunk.content
        )
    return str(chunk.content)


async def _fail_job(job_id: str, message: str) -> None:
    async with AsyncSessionLocal() as sess:
        await sess.execute(
            jobs_table.update().where(jobs_table.c.id == job_id)
            .values(status="error", events_json=json.dumps(_job_events.get(job_id, [])))
        )
        await sess.commit()
    await _publish(job_id, {"type": "error", "message": message})
