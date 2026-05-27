from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import MapFunction
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.serialization import SimpleStringSchema
import json
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("order_state_job")

# FSM states
VALID_TRANSITIONS = {
    "pending": ["confirmed", "cancelled"],
    "confirmed": ["processing", "cancelled"],
    "processing": ["shipped", "failed"],
    "shipped": ["delivered"],
    "delivered": [],
    "cancelled": [],
    "failed": ["refunded"],
    "refunded": [],
}

class OrderStateMachine(MapFunction):
    def map(self, value):
        try:
            event = json.loads(value)
            payload = event.get("payload", {})
            current_state = payload.get("status", "pending")
            next_state = "confirmed"  # Simulate valid transition
            
            # Validate transition
            if next_state not in VALID_TRANSITIONS.get(current_state, []):
                # INVALID transition → send to agent-events for recovery
                invalid_event = {
                    "event_id": event.get("event_id"),
                    "correlation_id": event.get("correlation_id"),
                    "event_type": "state.invalid_transition",
                    "timestamp": datetime.now().isoformat(),
                    "source": "order_state_job",
                    "payload": {
                        "order_id": payload.get("order_id"),
                        "current_state": current_state,
                        "attempted_state": next_state,
                        "error": f"Invalid transition: {current_state} -> {next_state}",
                    }
                }
                return ("agent-events", json.dumps(invalid_event))
            
            # Valid transition → send to audit-log only
            audit_event = {
                "event_id": event.get("event_id"),
                "correlation_id": event.get("correlation_id"),
                "event_type": "order.state_transition",
                "timestamp": datetime.now().isoformat(),
                "source": "order_state_job",
                "payload": {
                    "order_id": payload.get("order_id"),
                    "previous_state": current_state,
                    "new_state": next_state,
                    "transitioned_at": datetime.now().isoformat(),
                }
            }
            return ("audit-log", json.dumps(audit_event))
        except Exception as e:
            log.error(f"State machine error: {e}")
            return None

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    
    kafka_consumer = FlinkKafkaConsumer(
        "order-events",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "group.id": "order-state-group"}
    )
    kafka_consumer.set_start_from_latest()
    
    # Two producers for selective routing
    agent_producer = FlinkKafkaProducer(
        "agent-events",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "acks": "all"}
    )
    
    audit_producer = FlinkKafkaProducer(
        "audit-log",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "acks": "all"}
    )
    
    stream = env.add_source(kafka_consumer)
    
    def route_to_topic(item):
        if item is None:
            return
        topic, data = item
        if topic == "agent-events":
            agent_producer.invoke(data)
        elif topic == "audit-log":
            audit_producer.invoke(data)
    
    stream.map(OrderStateMachine()).name("order_state_job").filter(lambda x: x is not None).map(lambda x: route_to_topic(x))
    
    log.info("Starting order_state_job...")
    env.execute("order_state_job")

if __name__ == "__main__":
    main()
