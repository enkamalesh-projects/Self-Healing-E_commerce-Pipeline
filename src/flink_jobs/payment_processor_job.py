from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import MapFunction
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
import json
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("payment_processor_job")

class PaymentValidator(MapFunction):
    def map(self, value):
        try:
            event = json.loads(value)
            payload = event.get("payload", {})
            data = payload.get("data", {})
            
            # Validate required fields
            amount = data.get("amount")
            status = data.get("status")
            customer = data.get("customer")
            
            if not all([amount, status, customer]):
                raise ValueError("Missing required payment fields")
            
            if amount < 0:
                raise ValueError("Negative amount not allowed")
            
            # Enrich event
            enriched_event = {
                "event_id": event.get("event_id"),
                "correlation_id": event.get("correlation_id"),
                "event_type": "order.created",
                "timestamp": datetime.now().isoformat(),
                "source": "payment_processor",
                "payload": {
                    "order_id": payload.get("metadata", {}).get("order_id"),
                    "customer_id": customer,
                    "amount": amount,
                    "currency": data.get("currency", "usd"),
                    "status": "confirmed",
                    "charge_id": data.get("id"),
                    "validated_at": datetime.now().isoformat(),
                }
            }
            
            return json.dumps(enriched_event)
        except Exception as e:
            log.error(f"Validation failed: {e}, raw: {value}")
            # Send to DLQ by returning null (or implement proper DLQ routing)
            return None

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    
    # Kafka consumer
    kafka_consumer = FlinkKafkaConsumer(
        "raw-payments",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "group.id": "payment-processor-group"}
    )
    kafka_consumer.set_start_from_latest()
    
    # Kafka producer
    kafka_producer = FlinkKafkaProducer(
        "order-events",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "acks": "all"}
    )
    
    # Pipeline
    stream = env.add_source(kafka_consumer)
    stream.map(PaymentValidator()).name("payment_processor_job").filter(lambda x: x is not None).add_sink(kafka_producer)
    
    log.info("Starting payment_processor_job...")
    env.execute("payment_processor_job")

if __name__ == "__main__":
    main()
