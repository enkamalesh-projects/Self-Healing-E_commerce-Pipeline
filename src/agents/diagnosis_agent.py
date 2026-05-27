from __future__ import annotations

from typing import Any

from src.shared.core.config import get_settings
from src.shared.core.events import build_event, try_parse_event
from src.shared.core.kafka import create_consumer, create_producer, publish_with_audit, safe_commit
from src.shared.core.logging import configure_logging
from src.shared.core.models import EventType, FailureType, IncidentStatus
from src.shared.core.nvidia_client import NvidiaReasoner


AGENT_NAME = "diagnosis-agent"
TARGET_AGENT = AGENT_NAME

SYSTEM_PROMPT = """You are the diagnosis agent for an event-driven self-healing streaming platform.
Return JSON only with keys:
failure_type, root_cause, confidence, affected_component, recommended_action
Recommended actions should be one of:
RESTART_INGESTION_SERVICE, RESUBMIT_FLINK_JOB, SCALE_CONSUMERS, HANDLE_DLQ, ROLLBACK_DUPLICATES, UNKNOWN
"""


def classify_rule_based(payload: dict[str, Any]) -> dict[str, str] | None:
    hint = payload.get("failure_hint", "UNKNOWN")
    metrics = payload.get("metrics", {})

    if hint == FailureType.PAYMENT_STREAM_SILENT_DROP.value:
        return {
            "failure_type": hint,
            "root_cause": f'Payment stream rate dropped to {metrics.get("message_rate", 0)} messages per minute.',
            "confidence": "HIGH",
            "affected_component": "ingestion.main",
            "recommended_action": "RESTART_INGESTION_SERVICE",
        }
    if hint == FailureType.FLINK_JOB_CRASH.value:
        return {
            "failure_type": hint,
            "root_cause": metrics.get("flink_exception", "Flink job is missing or failed."),
            "confidence": "HIGH",
            "affected_component": metrics.get("job_name", "unknown-flink-job"),
            "recommended_action": "RESUBMIT_FLINK_JOB",
        }
    if hint == FailureType.CONSUMER_LAG_SPIKE.value:
        return {
            "failure_type": hint,
            "root_cause": f'Consumer lag reached {metrics.get("consumer_lag", 0)} messages.',
            "confidence": "MEDIUM",
            "affected_component": metrics.get("consumer_group_id", "unknown-consumer-group"),
            "recommended_action": "SCALE_CONSUMERS",
        }
    if hint == FailureType.SCHEMA_DRIFT.value:
        return {
            "failure_type": hint,
            "root_cause": "DLQ accumulation indicates schema or serialization drift.",
            "confidence": "HIGH",
            "affected_component": metrics.get("topic", "dlq-events"),
            "recommended_action": "HANDLE_DLQ",
        }
    if hint == FailureType.DUPLICATE_EVENTS.value:
        return {
            "failure_type": hint,
            "root_cause": "Duplicate business event identifiers were observed within the idempotency window.",
            "confidence": "HIGH",
            "affected_component": metrics.get("source_stream", "audit-log"),
            "recommended_action": "ROLLBACK_DUPLICATES",
        }
    return None


def run() -> None:
    settings = get_settings()
    log = configure_logging(AGENT_NAME)
    producer = create_producer()
    consumer = create_consumer(settings.agent_events_topic, group_id="diagnosis-agent-group")
    reasoner = NvidiaReasoner()

    try:
        for message in consumer:
            event, error = try_parse_event(message.value)
            if event is None:
                log.warning("Malformed event skipped: %s", error)
                safe_commit(consumer)
                continue
            if event.event_type != EventType.DIAGNOSIS_REQUEST:
                continue
            if event.payload.get("target_agent") != TARGET_AGENT:
                continue

            diagnosis = classify_rule_based(event.payload)
            diagnosed_by = "rule-based"
            if diagnosis is None:
                diagnosis = reasoner.generate_json(SYSTEM_PROMPT, event.payload) or {
                    "failure_type": FailureType.UNKNOWN.value,
                    "root_cause": "Unknown failure. Manual review required.",
                    "confidence": "LOW",
                    "affected_component": "unknown",
                    "recommended_action": "UNKNOWN",
                }
                diagnosed_by = "nvidia-llm"

            publish_with_audit(
                producer,
                build_event(
                    EventType.DIAGNOSIS_COMPLETE,
                    AGENT_NAME,
                    event.correlation_id,
                    {
                        "schema_version": "1.0",
                        "target_agent": "coordinator-agent",
                        "failure_type": diagnosis["failure_type"],
                        "root_cause": diagnosis["root_cause"],
                        "confidence": diagnosis["confidence"],
                        "affected_component": diagnosis["affected_component"],
                        "recommended_action": diagnosis["recommended_action"],
                        "diagnosed_by": diagnosed_by,
                        "metrics": event.payload.get("metrics", {}),
                        "current_stage": "DIAGNOSIS",
                        "status": IncidentStatus.IN_PROGRESS.value,
                    },
                ),
            )
            safe_commit(consumer)
    except KeyboardInterrupt:
        log.info("Diagnosis stopped")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    run()
