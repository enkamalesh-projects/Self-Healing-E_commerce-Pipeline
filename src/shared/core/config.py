import os
from functools import lru_cache

class Settings:
    # Kafka
    kafka_broker = os.getenv("KAFKA_BROKER", "localhost:9094")
    kafka_internal_broker = os.getenv("KAFKA_INTERNAL_BROKER", "kafka:9092")
    
    # Topics
    raw_payments_topic = "raw-payments"
    order_events_topic = "order-events"
    agent_events_topic = "agent-events"
    audit_log_topic = "audit-log"
    inventory_updates_topic = "inventory-updates"
    dlq_events_topic = "dlq-events"
    
    # Flink
    flink_rest_url = os.getenv("FLINK_REST_URL", "http://localhost:8081")
    flink_jobmanager_name = os.getenv("FLINK_JOBMANAGER_NAME", "flink-jobmanager")
    flink_jobs_container_path = os.getenv("FLINK_CONTAINER_PATH", "/opt/flink/userjobs/jobs")
    expected_flink_jobs = [
        "payment_processor_job",
        "order_state_job",
        "inventory_manager_job",
        "analytics_sink_job",
    ]
    
    # DynamoDB
    dynamodb_endpoint = os.getenv("DYNAMODB_ENDPOINT", "http://localhost:8000")
    dynamodb_region = os.getenv("AWS_REGION", "us-east-1")
    
    # LocalStack
    localstack_endpoint = os.getenv("LOCALSTACK_ENDPOINT", "http://localhost:4566")
    
    # Kafka container (for docker exec)
    kafka_container_name = os.getenv("KAFKA_CONTAINER_NAME", "kafka")
    
    # Monitoring
    monitor_poll_seconds = float(os.getenv("MONITOR_POLL_SECONDS", "10"))
    payment_rate_threshold = float(os.getenv("PAYMENT_RATE_THRESHOLD", "1.0"))
    lag_spike_threshold = int(os.getenv("LAG_SPIKE_THRESHOLD", "100"))
    dlq_spike_threshold = int(os.getenv("DLQ_SPIKE_THRESHOLD", "5"))
    
    # Idempotency
    idempotency_ttl_seconds = int(os.getenv("IDEMPOTENCY_TTL_SECONDS", "3600"))
    
    # NVIDIA NIM (LLM fallback)
    nvidia_api_key = os.getenv("NVIDIA_API_KEY", "")
    nvidia_model = "nvidia/llama-2-70b-chat"
    nvidia_endpoint = "https://integrate.api.nvidia.com/v1"
    
    # Ingestion service
    ingestion_restart_command = "python src/ingestion/main.py"
    ingestion_health_url = "http://localhost:8001/health"

@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
