"""
ws_bridge.py — WebSocket bridge between Kafka and the dashboard.

Responsibilities:
  - Subscribe to agent-events and audit-log Kafka topics.
  - Fan-out every raw EventEnvelope (JSON) to all connected WebSocket clients at ws://localhost:8002/ws.
  - Accept POST /approvals from the dashboard and publish ACTION_APPROVED / ACTION_REJECTED
    back into agent-events so the coordinator-agent can act on them.
  - Expose GET /health for liveness probes.

Start:
    python ws_bridge.py          (uses settings from src.shared.core.config)
    WS_BRIDGE_PORT=8002 python ws_bridge.py

Requires: fastapi, uvicorn[standard], kafka-python (already in your venv).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from src.shared.core.config import get_settings
from src.shared.core.events import build_event, try_parse_event
from src.shared.core.kafka import create_consumer, create_producer, publish_with_audit
from src.shared.core.logging import configure_logging
from src.shared.core.models import EventType, IncidentStatus


# ---------------------------------------------------------------------------
# Connection manager — tracks every live WS client
# ---------------------------------------------------------------------------

class ConnectionManager:
    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._clients.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self._clients.discard(ws)

    async def broadcast(self, data: str) -> None:
        """Send a raw JSON string to every connected client. Dead connections are pruned."""
        dead: list[WebSocket] = []
        for client in list(self._clients):
            try:
                await client.send_text(data)
            except Exception:
                dead.append(client)
        for client in dead:
            self._clients.discard(client)

    @property
    def active_count(self) -> int:
        return len(self._clients)


manager = ConnectionManager()
log = configure_logging("ws-bridge")
settings = get_settings()


# ---------------------------------------------------------------------------
# Background Kafka consumer — runs in a thread, posts into asyncio event loop
# ---------------------------------------------------------------------------

TOPICS_TO_FOLLOW = [settings.agent_events_topic, settings.audit_log_topic]


def _kafka_thread(loop: asyncio.AbstractEventLoop) -> None:
    """
    Blocking Kafka poll loop — runs in a ThreadPoolExecutor thread so it doesn't
    block the FastAPI event loop. Parsed events are forwarded to the event loop
    via asyncio.run_coroutine_threadsafe.
    """
    consumer = create_consumer(
        # Pass the first topic; we'll subscribe to multiple below.
        TOPICS_TO_FOLLOW[0],
        group_id="ws-bridge-group",
        auto_offset_reset="latest",
    )
    # Override the single-topic subscription with the full list.
    consumer.subscribe(TOPICS_TO_FOLLOW)
    log.info("Kafka bridge subscribed to: %s", TOPICS_TO_FOLLOW)

    try:
        for message in consumer:
            raw = message.value  # create_consumer returns already-decoded dicts
            if raw is None:
                continue
            # Forward the raw envelope (dict → JSON string) to every WS client.
            try:
                payload_str = json.dumps(raw)
            except (TypeError, ValueError) as exc:
                log.warning("Could not serialise Kafka message: %s", exc)
                continue

            asyncio.run_coroutine_threadsafe(
                manager.broadcast(payload_str), loop
            )
    except Exception as exc:
        log.error("Kafka consumer thread exited unexpectedly: %s", exc)
    finally:
        consumer.close()


# ---------------------------------------------------------------------------
# Lifespan — start/stop the background thread
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    loop = asyncio.get_event_loop()
    thread_future = loop.run_in_executor(None, _kafka_thread, loop)
    log.info("ws_bridge started on port %s", os.getenv("WS_BRIDGE_PORT", "8002"))
    yield
    # Cancelling the executor thread is best-effort; the process exit cleans it up.
    thread_future.cancel()


# ---------------------------------------------------------------------------
# FastAPI app
# ---------------------------------------------------------------------------

app = FastAPI(title="ws_bridge", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # tighten for production
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# WebSocket endpoint
# ---------------------------------------------------------------------------

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket) -> None:
    await manager.connect(ws)
    log.info("Dashboard client connected (%d total)", manager.active_count)
    try:
        # Keep the connection alive; we only push, never expect client messages.
        while True:
            await ws.receive_text()  # blocks until client disconnects or sends a ping
    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect(ws)
        log.info("Dashboard client disconnected (%d remaining)", manager.active_count)


# ---------------------------------------------------------------------------
# Approval endpoint — called by dashboard's api.ts / submitApproval()
# ---------------------------------------------------------------------------

class ApprovalRequest(BaseModel):
    correlation_id: str
    decision: str           # "ACTION_APPROVED" | "ACTION_REJECTED"
    comment: str | None = None
    operator: str = "operator"


@app.post("/approvals")
async def post_approval(body: ApprovalRequest):
    """
    Translate a dashboard approval/rejection into a Kafka event so that
    coordinator-agent can proceed with or cancel the pending recovery plan.
    """
    decision = body.decision.upper()
    if decision not in {"ACTION_APPROVED", "ACTION_REJECTED"}:
        return {"error": f"Unknown decision: {body.decision}"}, 400

    event_type = (
        EventType.ACTION_APPROVED
        if decision == "ACTION_APPROVED"
        else EventType.ACTION_REJECTED
    )

    producer = create_producer()
    try:
        envelope = build_event(
            event_type,
            source="ws-bridge",
            correlation_id=body.correlation_id,
            payload={
                "schema_version": "1.0",
                "target_agent": "coordinator-agent",
                "operator": body.operator,
                "comment": body.comment or "",
                "current_stage": "COORDINATOR",
                "status": (
                    IncidentStatus.IN_PROGRESS.value
                    if decision == "ACTION_APPROVED"
                    else IncidentStatus.FAILED.value
                ),
            },
        )
        publish_with_audit(producer, envelope)
        log.info(
            "Approval published: decision=%s correlation_id=%s operator=%s",
            decision,
            body.correlation_id,
            body.operator,
        )
    finally:
        producer.close()

    return {"status": "published", "decision": decision, "correlation_id": body.correlation_id}


# ---------------------------------------------------------------------------
# Health check
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {"status": "ok", "ws_clients": manager.active_count}


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "ws_bridge:app",
        host="0.0.0.0",
        port=int(os.getenv("WS_BRIDGE_PORT", "8002")),
        log_level="info",
    )
