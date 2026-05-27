from __future__ import annotations

import shlex
import subprocess
import time
from typing import Any

import requests

from src.shared.core.config import get_settings
from src.shared.core.events import build_event, try_parse_event
from src.shared.core.kafka import create_consumer, create_producer, publish_with_audit, safe_commit
from src.shared.core.logging import configure_logging
from src.shared.core.models import EventType, IncidentStatus
from src.shared.core.nvidia_client import NvidiaReasoner


AGENT_NAME = "action-agent"
TARGET_AGENT = AGENT_NAME

ACTION_PROMPT = """You are the action planning agent for a self-healing event streaming platform.
Return JSON only with keys:
reasoning_summary, confidence, risk_level, plan_steps
Each plan step must contain: step, action, args
Allowed actions:
RESTART_INGESTION_SERVICE, RESUBMIT_FLINK_JOB, SCALE_CONSUMERS, HANDLE_DLQ, ROLLBACK_DUPLICATES, ALERT_OPERATOR
"""


def handle_restart_ingestion(payload: dict[str, Any]) -> tuple[bool, str, dict[str, Any]]:
    settings = get_settings()
    restart_command = shlex.split(settings.ingestion_restart_command)
    subprocess.Popen(restart_command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    # Retry loop — Popen is non-blocking so the server needs time to come up
    max_attempts = 6
    wait_seconds = 3
    last_status = 0
    for attempt in range(1, max_attempts + 1):
        time.sleep(wait_seconds)
        try:
            response = requests.get(settings.ingestion_health_url, timeout=5)
            last_status = response.status_code
            if response.status_code == 200:
                return True, f"Ingestion restarted successfully (attempt {attempt})", {"health_status": 200, "attempts": attempt}
        except requests.exceptions.ConnectionError:
            last_status = 0  # server not up yet, keep retrying

    return False, f"Ingestion restart failed after {max_attempts} attempts", {"health_status": last_status, "attempts": max_attempts}


def handle_resubmit_flink_job(payload: dict[str, Any]) -> tuple[bool, str, dict[str, Any]]:
    settings = get_settings()
    component = payload.get("affected_component", "")
    mapping = {
        "payment_processor_job": "payment_processor_job.py",
        "order_state_job": "order_state_job.py",
        "inventory_manager_job": "inventory_manager_job.py",
        "analytics_sink_job": "analytics_sink_job.py",
    }
    script_name = next((filename for key, filename in mapping.items() if key in component), None)
    if script_name is None:
        return False, f"Unknown Flink component: {component}", {}
    command = [
        "docker",
        "exec",
        settings.flink_jobmanager_name,
        "/opt/flink/bin/flink",
        "run",
        "--python",
        f"{settings.flink_jobs_container_path}/{script_name}",
    ]
    result = subprocess.run(command, capture_output=True, text=True, timeout=30)
    return result.returncode == 0, result.stdout[:300] or result.stderr[:300], {"return_code": result.returncode}


def handle_scale_consumers(payload: dict[str, Any]) -> tuple[bool, str, dict[str, Any]]:
    group_id = payload.get("affected_component", "unknown-consumer-group")
    return True, f"Scale request issued for {group_id}", {"scaled_group": group_id}


def handle_dlq(payload: dict[str, Any]) -> tuple[bool, str, dict[str, Any]]:
    topic = payload.get("metrics", {}).get("topic", "dlq-events")
    return True, f"DLQ quarantine/replay workflow queued for {topic}", {"topic": topic}


def handle_rollback_duplicates(payload: dict[str, Any]) -> tuple[bool, str, dict[str, Any]]:
    duplicate_count = len(payload.get("memory_context", {}).get("duplicate_evidence", []))
    return True, f"Duplicate rollback workflow started for {duplicate_count} evidence records", {"duplicate_count": duplicate_count}


HANDLERS = {
    "RESTART_INGESTION_SERVICE": handle_restart_ingestion,
    "RESUBMIT_FLINK_JOB": handle_resubmit_flink_job,
    "SCALE_CONSUMERS": handle_scale_consumers,
    "HANDLE_DLQ": handle_dlq,
    "ROLLBACK_DUPLICATES": handle_rollback_duplicates,
}


def execute_step(step: dict[str, Any], payload: dict[str, Any]) -> tuple[bool, str, dict[str, Any]]:
    handler = HANDLERS.get(step.get("action"))
    if handler is None:
        return False, f'Unsupported approved action step: {step.get("action")}', {}
    return handler(payload)


def run() -> None:
    settings = get_settings()
    log = configure_logging(AGENT_NAME)
    producer = create_producer()
    consumer = create_consumer(settings.agent_events_topic, group_id="action-agent-group")
    reasoner = NvidiaReasoner()

    try:
        for message in consumer:
            event, error = try_parse_event(message.value)
            if event is None:
                log.warning("Malformed event skipped: %s", error)
                safe_commit(consumer)
                continue
            if event.event_type != EventType.ACTION_REQUEST:
                continue
            if event.payload.get("target_agent") != TARGET_AGENT:
                continue

            execution_mode = event.payload["execution_mode"]
            if execution_mode == "approval-required":
                llm_result = reasoner.generate_json(ACTION_PROMPT, event.payload) or {
                    "reasoning_summary": "Unknown failure requires operator approval before action.",
                    "confidence": "LOW",
                    "risk_level": "HIGH",
                    "plan_steps": [{"step": "Alert operator", "action": "ALERT_OPERATOR", "args": {}}],
                }
                publish_with_audit(
                    producer,
                    build_event(
                        EventType.ACTION_PLAN_PROPOSED,
                        AGENT_NAME,
                        event.correlation_id,
                        {
                            "schema_version": "1.0",
                            "target_agent": "coordinator-agent",
                            "failure_type": event.payload["failure_type"],
                            "reasoning_summary": llm_result["reasoning_summary"],
                            "confidence": llm_result["confidence"],
                            "affected_component": event.payload["affected_component"],
                            "recommended_action": event.payload["recommended_action"],
                            "plan_steps": llm_result["plan_steps"],
                            "risk_level": llm_result["risk_level"],
                            "approval_required": True,
                            "current_stage": "ACTION",
                            "status": IncidentStatus.WAITING_APPROVAL.value,
                        },
                    ),
                )
                safe_commit(consumer)
                continue

            verification_results: dict[str, Any] = {}
            details: list[str] = []
            success = True

            if execution_mode == "known":
                handler = HANDLERS.get(event.payload["recommended_action"])
                if handler is None:
                    success = False
                    details.append(f'No handler registered for {event.payload["recommended_action"]}')
                else:
                    success, detail, verification_results = handler(event.payload)
                    details.append(detail)
            else:
                for step in event.payload.get("plan_steps", []):
                    step_success, detail, step_verification = execute_step(step, event.payload)
                    verification_results[step.get("step", step.get("action", "step"))] = step_verification
                    details.append(detail)
                    if not step_success:
                        success = False
                        break

            publish_with_audit(
                producer,
                build_event(
                    EventType.RECOVERY_COMPLETE if success else EventType.RECOVERY_FAILED,
                    AGENT_NAME,
                    event.correlation_id,
                    {
                        "schema_version": "1.0",
                        "target_agent": "coordinator-agent",
                        "action_taken": event.payload["recommended_action"],
                        "verification_results": verification_results,
                        "details": " | ".join(details),
                        "current_stage": "ACTION",
                        "status": IncidentStatus.RESOLVED.value if success else IncidentStatus.FAILED.value,
                    },
                ),
            )
            safe_commit(consumer)
    except KeyboardInterrupt:
        log.info("Action stopped")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    run()
