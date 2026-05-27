from __future__ import annotations

import json
from uuid import uuid4

from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from src.shared.core.config import get_settings
from src.shared.core.kafka import create_producer
from src.shared.core.logging import configure_logging
from src.shared.core.events import utc_now

app = FastAPI(title="Ingestion Service", version="1.0")
log = configure_logging("ingestion")
settings = get_settings()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

_producer = None

def get_producer():
    global _producer
    if _producer is None:
        _producer = create_producer()
    return _producer

class PaymentWebhook(BaseModel):
    type: str
    id: str
    object: dict
    data: dict | None = None

@app.on_event("startup")
async def startup():
    log.info("Ingestion service starting on port 8001")
    get_producer()

@app.on_event("shutdown")
async def shutdown():
    global _producer
    if _producer:
        _producer.close()
        _producer = None
    log.info("Ingestion service stopped")

@app.get("/health")
async def health():
    return {"status": "ok", "service": "ingestion"}

@app.post("/webhook/stripe")
async def receive_stripe_webhook(webhook: PaymentWebhook, background_tasks: BackgroundTasks):
    """
    Receive Stripe webhook events and publish to raw-payments Kafka topic.
    """
    try:
        event_id = str(uuid4())
        producer = get_producer()
        
        event_envelope = {
            "event_id": event_id,
            "correlation_id": webhook.id,
            "event_type": webhook.type,
            "timestamp": utc_now(),
            "source": "stripe-webhook",
            "payload": {
                "webhook_id": webhook.id,
                "webhook_type": webhook.type,
                "data": webhook.data or webhook.object,
                "raw_event": webhook.dict(),
            }
        }
        
        producer.send(settings.raw_payments_topic, value=event_envelope)
        log.info(f"Published event {event_id} to {settings.raw_payments_topic}")
        
        return {
            "status": "received",
            "event_id": event_id,
            "correlation_id": webhook.id,
            "topic": settings.raw_payments_topic,
        }
    except Exception as e:
        log.error(f"Failed to publish webhook: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/webhook/payment")
async def receive_payment_event(event: dict):
    """
    Generic payment event endpoint for testing.
    """
    try:
        event_id = str(uuid4())
        producer = get_producer()
        
        event_envelope = {
            "event_id": event_id,
            "correlation_id": event.get("id", event_id),
            "event_type": event.get("type", "payment.created"),
            "timestamp": utc_now(),
            "source": "payment-api",
            "payload": event,
        }
        
        producer.send(settings.raw_payments_topic, value=event_envelope)
        log.info(f"Published payment event {event_id} to {settings.raw_payments_topic}")
        
        return {
            "status": "received",
            "event_id": event_id,
            "topic": settings.raw_payments_topic,
        }
    except Exception as e:
        log.error(f"Failed to publish payment event: {e}")
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8001, reload=False, log_level="info")
