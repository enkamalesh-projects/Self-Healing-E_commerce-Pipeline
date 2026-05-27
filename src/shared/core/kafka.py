from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError
import json
from src.shared.core.config import get_settings
from src.shared.core.logging import configure_logging

log = configure_logging("kafka-factory")

def create_producer():
    settings = get_settings()
    return KafkaProducer(
        bootstrap_servers=[settings.kafka_broker],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=3
    )

def create_consumer(topic: str, group_id: str, auto_offset_reset: str = "latest"):
    settings = get_settings()
    return KafkaConsumer(
        topic,
        bootstrap_servers=[settings.kafka_broker],
        group_id=group_id,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else None,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=False
    )

def publish_with_audit(producer, envelope):
    settings = get_settings()
    try:
        # Publish to agent-events or audit-log based on event type
        producer.send(settings.agent_events_topic, value=envelope.__dict__)
        # Also publish to audit-log for immutability
        producer.send(settings.audit_log_topic, value=envelope.__dict__)
        producer.flush()
    except KafkaError as e:
        log.error(f"Failed to publish event: {e}")

def safe_commit(consumer):
    try:
        consumer.commit()
    except Exception as e:
        log.warning(f"Commit failed: {e}")
