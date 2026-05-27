from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import MapFunction
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.serialization import SimpleStringSchema
import json
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("analytics_sink_job")

class AnalyticsEnricher(MapFunction):
    def map(self, value):
        try:
            event = json.loads(value)
            
            # Enrich for analytics
            enriched = {
                "event_id": event.get("event_id"),
                "correlation_id": event.get("correlation_id"),
                "event_type": event.get("event_type"),
                "timestamp": datetime.now().isoformat(),
                "source": "analytics_sink",
                "payload": {
                    **event.get("payload", {}),
                    "processed_at": datetime.now().isoformat(),
                    "analytics_tags": ["pipeline", "monitoring"],
                }
            }
            
            return json.dumps(enriched)
        except Exception as e:
            log.error(f"Analytics enrichment failed: {e}")
            return None

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    
    # Fan-in: consume from both order-events and agent-events
    consumer1 = FlinkKafkaConsumer(
        "order-events",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "group.id": "analytics-group-1"}
    )
    consumer1.set_start_from_latest()
    
    consumer2 = FlinkKafkaConsumer(
        "agent-events",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "group.id": "analytics-group-2"}
    )
    consumer2.set_start_from_latest()
    
    # Producer for audit-log (OpenSearch sink via separate consumer)
    audit_producer = FlinkKafkaProducer(
        "audit-log",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "acks": "all"}
    )
    
    env_stream1 = env.add_source(consumer1)
    env_stream2 = env.add_source(consumer2)
    
    merged = env_stream1.union(env_stream2)
    merged.map(AnalyticsEnricher()).name("analytics_sink_job").filter(lambda x: x is not None).add_sink(audit_producer)
    
    log.info("Starting analytics_sink_job...")
    env.execute("analytics_sink_job")

if __name__ == "__main__":
    main()
