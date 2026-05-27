from __future__ import annotations

from collections import OrderedDict, deque
from typing import Any

from src.shared.core.config import get_settings
from src.shared.core.events import build_event, try_parse_event
from src.shared.core.kafka import create_consumer, create_producer, publish_with_audit, safe_commit
from src.shared.core.logging import configure_logging
from src.shared.core.models import EventType, IncidentStatus


AGENT_NAME = "memory-agent"
TARGET_AGENT = AGENT_NAME


class RecentIncidentCache:
    def __init__(self, max_size: int = 100) -> None:
        self.max_size = max_size
        self.items: OrderedDict[str, dict[str, Any]] = OrderedDict()

    def put(self, key: str, value: dict[str, Any]) -> None:
        self.items[key] = value
        self.items.move_to_end(key)
        if len(self.items) > self.max_size:
            self.items.popitem(last=False)

    def get(self, key: str) -> dict[str, Any] | None:
        value = self.items.get(key)
        if value is not None:
            self.items.move_to_end(key)
        return value


def run() -> None:
    settings = get_settings()
    log = configure_logging(AGENT_NAME)
    producer = create_producer()
    consumer = create_consumer(settings.agent_events_topic, group_id="memory-agent-group")
    audit_consumer = create_consumer(settings.audit_log_topic, group_id="memory-agent-audit-group", auto_offset_reset="earliest")
    cache = RecentIncidentCache()
    audit_history: deque[dict[str, Any]] = deque(maxlen=500)

    def drain_audit_history() -> None:
        batches = audit_consumer.poll(timeout_ms=10, max_records=100)
        for _partition, records in batches.items():
            for record in records:
                raw = record.value
                event, _ = try_parse_event(raw)
                if event is not None:
                    audit_history.append(raw)
        if batches:
            safe_commit(audit_consumer)

    def search_history(lookup_key: str, correlation_id: str) -> tuple[int, str | None, list[dict[str, Any]], list[dict[str, Any]]]:
        repeat_count = 0
        last_successful_action = None
        similar_incidents: list[dict[str, Any]] = []
        duplicate_evidence: list[dict[str, Any]] = []

        for item in reversed(audit_history):
            payload = item.get("payload", {})
            mirrored_payload = payload
            mirrored_correlation = item.get("correlation_id")
            if payload.get("lookup_key") == lookup_key:
                repeat_count += 1
                similar_incidents.append(
                    {
                        "correlation_id": mirrored_correlation or item.get("correlation_id"),
                        "event_type": item.get("event_type"),
                        "summary": payload.get("details", "") or payload.get("root_cause", ""),
                    }
                )
            if item.get("event_type") == EventType.RECOVERY_COMPLETE.value and mirrored_payload.get("action_taken"):
                last_successful_action = mirrored_payload.get("action_taken")
            source_event_id = mirrored_payload.get("source_event_id")
            if source_event_id and mirrored_correlation != correlation_id:
                duplicate_evidence.append(
                    {
                        "source_event_id": source_event_id,
                        "correlation_id": mirrored_correlation,
                    }
                )
        return repeat_count, last_successful_action, similar_incidents[:5], duplicate_evidence[:5]

    try:
        for message in consumer:
            drain_audit_history()
            event, error = try_parse_event(message.value)
            if event is None:
                log.warning("Malformed event skipped: %s", error)
                safe_commit(consumer)
                continue
            if event.event_type != EventType.MEMORY_QUERY:
                continue
            if event.payload.get("target_agent") != TARGET_AGENT:
                continue

            lookup_key = event.payload["lookup_key"]
            cached = cache.get(lookup_key)
            if cached is None:
                repeat_count, last_successful_action, similar_incidents, duplicate_evidence = search_history(
                    lookup_key, str(event.correlation_id)
                )
                cached = {
                    "repeat_count": repeat_count,
                    "last_successful_action": last_successful_action,
                    "similar_incidents": similar_incidents,
                    "duplicate_evidence": duplicate_evidence,
                }
                cache.put(lookup_key, cached)

            publish_with_audit(
                producer,
                build_event(
                    EventType.MEMORY_CONTEXT_READY,
                    AGENT_NAME,
                    event.correlation_id,
                    {
                        "schema_version": "1.0",
                        "target_agent": "coordinator-agent",
                        "failure_type": event.payload["failure_type"],
                        "recommended_action": event.payload["recommended_action"],
                        "repeat_count": cached["repeat_count"],
                        "last_successful_action": cached["last_successful_action"],
                        "similar_incidents": cached["similar_incidents"],
                        "duplicate_evidence": cached["duplicate_evidence"],
                        "metrics": event.payload.get("metrics", {}),
                        "current_stage": "MEMORY",
                        "status": IncidentStatus.IN_PROGRESS.value,
                    },
                ),
            )
            safe_commit(consumer)
    except KeyboardInterrupt:
        log.info("Memory stopped")
    finally:
        audit_consumer.close()
        consumer.close()
        producer.close()


if __name__ == "__main__":
    run()
