from uuid import uuid4
from datetime import datetime, timezone
from src.shared.core.models import EventType, EventEnvelope

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

def build_event(event_type: EventType, source: str, correlation_id, payload: dict) -> EventEnvelope:
    return EventEnvelope(
        event_type=event_type,
        source=source,
        correlation_id=str(correlation_id),
        timestamp=utc_now(),
        payload=payload
    )

def try_parse_event(raw: dict) -> tuple[EventEnvelope | None, str | None]:
    try:
        event_type_str = raw.get("event_type")
        if not event_type_str:
            return None, "Missing event_type"
        
        event_type = EventType[event_type_str]
        envelope = EventEnvelope(
            event_type=event_type,
            source=raw.get("source", "unknown"),
            correlation_id=raw.get("correlation_id", str(uuid4())),
            timestamp=raw.get("timestamp", utc_now()),
            payload=raw.get("payload", {})
        )
        return envelope, None
    except (KeyError, ValueError) as e:
        return None, str(e)
