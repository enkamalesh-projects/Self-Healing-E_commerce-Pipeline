from __future__ import annotations

import subprocess
import time
from collections import deque
from uuid import uuid4

import requests

from src.shared.core.config import get_settings
from src.shared.core.events import build_event, utc_now
from src.shared.core.idempotency import TTLIdempotencyStore
from src.shared.core.kafka import create_consumer, create_producer, publish_with_audit, safe_commit
from src.shared.core.logging import configure_logging
from src.shared.core.models import EventType, FailureType, IncidentStatus


AGENT_NAME = "monitoring-agent"


def parse_offset_output(output: str) -> int:
    total = 0
    for line in output.strip().splitlines():
        parts = line.split(":")
        if len(parts) == 3 and parts[2].isdigit():
            total += int(parts[2])
    return total


def parse_group_lag(output: str) -> int:
    total = 0
    for line in output.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[5].isdigit():
            total += int(parts[5])
    return total


def get_topic_offset(container_name: str, topic: str) -> int:
    result = subprocess.run(
        [
            "docker",
            "exec",
            container_name,
            "/opt/kafka/bin/kafka-run-class.sh",
            "kafka.tools.GetOffsetShell",
            "--broker-list",
            "kafka:9092",
            "--topic",
            topic,
            "--time",
            "-1",
        ],
        capture_output=True,
        text=True,
        timeout=10,
    )
    return parse_offset_output(result.stdout)


def emit_failure(producer, idempotency: TTLIdempotencyStore, failure_hint: str, metrics: dict, signature: str) -> None:
    settings = get_settings()
    if idempotency.seen(signature):
        return
    publish_with_audit(
        producer,
        build_event(
            EventType.FAILURE_DETECTED,
            AGENT_NAME,
            uuid4(),
            {
                "schema_version": "1.0",
                "target_agent": "coordinator-agent",
                "failure_hint": failure_hint,
                "metrics": metrics,
                "detected_at": utc_now(),
                "monitor_signature": signature,
                "current_stage": "MONITORING",
                "status": IncidentStatus.IN_PROGRESS.value,
            },
        ),
    )


def run() -> None:
    settings = get_settings()
    log = configure_logging(AGENT_NAME)
    producer = create_producer()
    audit_consumer = create_consumer(settings.audit_log_topic, group_id="monitoring-agent-audit-group", auto_offset_reset="latest")
    idempotency = TTLIdempotencyStore(settings.idempotency_ttl_seconds)
    payment_tracker: dict[str, float] = {}
    recent_business_ids: deque[str] = deque(maxlen=200)

    try:
        while True:
            try:
                response = requests.get(f"{settings.flink_rest_url}/jobs", timeout=5)
                jobs = response.json().get("jobs", [])
                running_names = {job.get("name", "") for job in jobs if job.get("status") == "RUNNING"}
                for expected_job in settings.expected_flink_jobs:
                    if not any(expected_job in name for name in running_names):
                        emit_failure(
                            producer,
                            idempotency,
                            FailureType.FLINK_JOB_CRASH.value,
                            {"job_name": expected_job, "flink_exception": "Job missing from running set"},
                            f"flink:{expected_job}",
                        )
            except Exception as exc:
                log.warning("Flink polling failed: %s", exc)

            try:
                current_offset = get_topic_offset(settings.kafka_container_name, "raw-payments")
                now = time.time()
                if "offset" in payment_tracker and "time" in payment_tracker:
                    delta_offset = current_offset - int(payment_tracker["offset"])
                    rate = (delta_offset / max(now - float(payment_tracker["time"]), 1)) * 60
                    if rate < settings.payment_rate_threshold:
                        emit_failure(
                            producer,
                            idempotency,
                            FailureType.PAYMENT_STREAM_SILENT_DROP.value,
                            {"topic": "raw-payments", "message_rate": round(rate, 2)},
                            "payment-rate",
                        )
                payment_tracker["offset"] = current_offset
                payment_tracker["time"] = now
            except Exception as exc:
                log.warning("Payment stream polling failed: %s", exc)

            for consumer_group, topic in (
                ("order-consumer-group", "order-events"),
                ("inventory-consumer-group", "agent-events"),
            ):
                try:
                    result = subprocess.run(
                        [
                            "docker",
                            "exec",
                            settings.kafka_container_name,
                            "/opt/kafka/bin/kafka-consumer-groups.sh",
                            "--bootstrap-server",
                            "kafka:9092",
                            "--group",
                            consumer_group,
                            "--describe",
                        ],
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    lag = parse_group_lag(result.stdout)
                    if lag > settings.lag_spike_threshold:
                        emit_failure(
                            producer,
                            idempotency,
                            FailureType.CONSUMER_LAG_SPIKE.value,
                            {"consumer_group_id": consumer_group, "topic": topic, "consumer_lag": lag},
                            f"lag:{consumer_group}",
                        )
                except Exception as exc:
                    log.warning("Lag polling failed for %s: %s", consumer_group, exc)

            try:
                dlq_offset = get_topic_offset(settings.kafka_container_name, "dlq-events")
                last_dlq_offset = int(payment_tracker.get("dlq-offset", 0))
                if dlq_offset - last_dlq_offset > settings.dlq_spike_threshold:
                    emit_failure(
                        producer,
                        idempotency,
                        FailureType.SCHEMA_DRIFT.value,
                        {"topic": "dlq-events", "dlq_count": dlq_offset - last_dlq_offset},
                        "dlq-spike",
                    )
                payment_tracker["dlq-offset"] = dlq_offset
            except Exception as exc:
                log.warning("DLQ polling failed: %s", exc)

            batches = audit_consumer.poll(timeout_ms=25, max_records=100)
            for _partition, records in batches.items():
                for record in records:
                    payload = record.value.get("payload", {})
                    source_event_id = payload.get("source_event_id")
                    if not source_event_id:
                        continue
                    if source_event_id in recent_business_ids:
                        emit_failure(
                            producer,
                            idempotency,
                            FailureType.DUPLICATE_EVENTS.value,
                            {"source_event_id": source_event_id, "source_stream": "audit-log"},
                            f"duplicate:{source_event_id}",
                        )
                    recent_business_ids.append(source_event_id)
            if batches:
                safe_commit(audit_consumer)

            time.sleep(settings.monitor_poll_seconds)
    except KeyboardInterrupt:
        log.info("Monitoring stopped")
    finally:
        audit_consumer.close()
        producer.close()


if __name__ == "__main__":
    run()
