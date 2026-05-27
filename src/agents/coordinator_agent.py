from __future__ import annotations

from dataclasses import dataclass, field
from time import monotonic
from typing import Any

from src.shared.core.config import get_settings
from src.shared.core.events import build_event, try_parse_event
from src.shared.core.idempotency import TTLIdempotencyStore
from src.shared.core.kafka import create_consumer, create_producer, publish_with_audit, safe_commit
from src.shared.core.logging import configure_logging
from src.shared.core.models import EventType, IncidentStatus


AGENT_NAME = "coordinator-agent"
TARGET_AGENT = AGENT_NAME


@dataclass
class IncidentState:
    created_at_monotonic: float = field(default_factory=monotonic)
    current_stage: str = "COORDINATOR"
    status: str = IncidentStatus.IN_PROGRESS.value
    failure_hint: str | None = None
    diagnosis: dict[str, Any] = field(default_factory=dict)
    memory: dict[str, Any] = field(default_factory=dict)
    pending_plan: list[dict[str, Any]] = field(default_factory=list)


def is_targeted_to_me(payload: dict[str, Any]) -> bool:
    return payload.get("target_agent") in (TARGET_AGENT, "*", None)


def run() -> None:
    settings = get_settings()
    log = configure_logging(AGENT_NAME)
    producer = create_producer()
    consumer = create_consumer(settings.agent_events_topic, group_id="coordinator-agent-group")
    idempotency = TTLIdempotencyStore(settings.idempotency_ttl_seconds)
    incidents: dict[str, IncidentState] = {}

    try:
        for message in consumer:
            event, error = try_parse_event(message.value)
            if event is None:
                log.warning("Rejected malformed event: %s", error)
                safe_commit(consumer)
                continue
            if not is_targeted_to_me(event.payload):
                continue

            correlation_id = str(event.correlation_id)
            incident = incidents.setdefault(correlation_id, IncidentState())

            if event.event_type == EventType.FAILURE_DETECTED:
                dedupe_key = f"{correlation_id}:{event.event_type.value}"
                if idempotency.seen(dedupe_key):
                    safe_commit(consumer)
                    continue
                incident.failure_hint = event.payload["failure_hint"]
                incident.current_stage = "DIAGNOSIS"
                publish_with_audit(
                    producer,
                    build_event(
                        EventType.DIAGNOSIS_REQUEST,
                        AGENT_NAME,
                        correlation_id,
                        {
                            "schema_version": "1.0",
                            "target_agent": "diagnosis-agent",
                            "failure_hint": event.payload["failure_hint"],
                            "metrics": event.payload.get("metrics", {}),
                            "detected_at": event.payload["detected_at"],
                            "monitor_signature": event.payload["monitor_signature"],
                            "current_stage": "DIAGNOSIS",
                            "status": IncidentStatus.IN_PROGRESS.value,
                        },
                    ),
                )
                safe_commit(consumer)
                continue

            if event.event_type == EventType.DIAGNOSIS_COMPLETE:
                if incident.current_stage != "DIAGNOSIS":
                    safe_commit(consumer)
                    continue
                incident.diagnosis = event.payload
                incident.current_stage = "MEMORY"
                publish_with_audit(
                    producer,
                    build_event(
                        EventType.MEMORY_QUERY,
                        AGENT_NAME,
                        correlation_id,
                        {
                            "schema_version": "1.0",
                            "target_agent": "memory-agent",
                            "failure_type": event.payload["failure_type"],
                            "root_cause": event.payload["root_cause"],
                            "confidence": event.payload["confidence"],
                            "affected_component": event.payload["affected_component"],
                            "recommended_action": event.payload["recommended_action"],
                            "metrics": event.payload.get("metrics", {}),
                            "lookup_key": f'{event.payload["failure_type"]}:{event.payload["affected_component"]}:{event.payload["recommended_action"]}',
                            "current_stage": "MEMORY",
                            "status": IncidentStatus.IN_PROGRESS.value,
                        },
                    ),
                )
                safe_commit(consumer)
                continue

            if event.event_type == EventType.MEMORY_CONTEXT_READY:
                if incident.current_stage != "MEMORY":
                    safe_commit(consumer)
                    continue
                incident.memory = event.payload
                incident.current_stage = "ACTION"
                recommended_action = incident.diagnosis.get("recommended_action", "UNKNOWN")
                execution_mode = "known" if recommended_action != "UNKNOWN" else "approval-required"
                publish_with_audit(
                    producer,
                    build_event(
                        EventType.ACTION_REQUEST,
                        AGENT_NAME,
                        correlation_id,
                        {
                            "schema_version": "1.0",
                            "target_agent": "action-agent",
                            "failure_type": incident.diagnosis.get("failure_type", "UNKNOWN"),
                            "recommended_action": recommended_action,
                            "affected_component": incident.diagnosis.get("affected_component", "unknown"),
                            "root_cause": incident.diagnosis.get("root_cause", ""),
                            "confidence": incident.diagnosis.get("confidence", "LOW"),
                            "metrics": incident.diagnosis.get("metrics", {}),
                            "memory_context": event.payload,
                            "execution_mode": execution_mode,
                            "plan_steps": [],
                            "current_stage": "ACTION",
                            "status": IncidentStatus.IN_PROGRESS.value,
                        },
                    ),
                )
                safe_commit(consumer)
                continue

            if event.event_type == EventType.ACTION_PLAN_PROPOSED:
                incident.pending_plan = event.payload.get("plan_steps", [])
                incident.current_stage = "ACTION"
                incident.status = IncidentStatus.WAITING_APPROVAL.value
                safe_commit(consumer)
                continue

            if event.event_type == EventType.ACTION_APPROVED:
                if incident.status != IncidentStatus.WAITING_APPROVAL.value:
                    safe_commit(consumer)
                    continue
                dedupe_key = f"{correlation_id}:{event.event_type.value}"
                if idempotency.seen(dedupe_key):
                    safe_commit(consumer)
                    continue
                incident.status = IncidentStatus.IN_PROGRESS.value
                publish_with_audit(
                    producer,
                    build_event(
                        EventType.ACTION_REQUEST,
                        AGENT_NAME,
                        correlation_id,
                        {
                            "schema_version": "1.0",
                            "target_agent": "action-agent",
                            "failure_type": incident.diagnosis.get("failure_type", "UNKNOWN"),
                            "recommended_action": incident.diagnosis.get("recommended_action", "UNKNOWN"),
                            "affected_component": incident.diagnosis.get("affected_component", "unknown"),
                            "root_cause": incident.diagnosis.get("root_cause", ""),
                            "confidence": incident.diagnosis.get("confidence", "LOW"),
                            "metrics": incident.diagnosis.get("metrics", {}),
                            "memory_context": incident.memory,
                            "execution_mode": "unknown-approved",
                            "plan_steps": incident.pending_plan,
                            "current_stage": "ACTION",
                            "status": IncidentStatus.IN_PROGRESS.value,
                        },
                    ),
                )
                safe_commit(consumer)
                continue

            if event.event_type == EventType.ACTION_REJECTED:
                incident.status = IncidentStatus.FAILED.value
                publish_with_audit(
                    producer,
                    build_event(
                        EventType.INCIDENT_CLOSED,
                        AGENT_NAME,
                        correlation_id,
                        {
                            "schema_version": "1.0",
                            "target_agent": "frontend",
                            "final_status": IncidentStatus.FAILED.value,
                            "duration_seconds": round(monotonic() - incident.created_at_monotonic, 2),
                            "final_summary": event.payload.get("comment") or "Action proposal rejected by operator",
                            "current_stage": "COORDINATOR",
                            "status": IncidentStatus.FAILED.value,
                        },
                    ),
                )
                safe_commit(consumer)
                continue

            if event.event_type in {EventType.RECOVERY_COMPLETE, EventType.RECOVERY_FAILED}:
                final_status = (
                    IncidentStatus.RESOLVED.value
                    if event.event_type == EventType.RECOVERY_COMPLETE
                    else IncidentStatus.FAILED.value
                )
                incident.status = final_status
                publish_with_audit(
                    producer,
                    build_event(
                        EventType.INCIDENT_CLOSED,
                        AGENT_NAME,
                        correlation_id,
                        {
                            "schema_version": "1.0",
                            "target_agent": "frontend",
                            "final_status": final_status,
                            "duration_seconds": round(monotonic() - incident.created_at_monotonic, 2),
                            "final_summary": event.payload.get("details", ""),
                            "current_stage": "COORDINATOR",
                            "status": final_status,
                        },
                    ),
                )
                safe_commit(consumer)
    except KeyboardInterrupt:
        log.info("Coordinator stopped")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    run()
