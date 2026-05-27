from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import MapFunction
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.serialization import SimpleStringSchema
import json
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("inventory_manager_job")

class InventoryAnalyzer(MapFunction):
    def __init__(self):
        self.low_stock_threshold = 10
        self.out_of_stock_threshold = 0
    
    def map(self, value):
        try:
            event = json.loads(value)
            payload = event.get("payload", {})
            
            # Simulate inventory check
            stock_level = payload.get("stock_level", 5)
            
            if stock_level <= self.out_of_stock_threshold:
                # OUT_OF_STOCK
                signal_event = {
                    "event_id": event.get("event_id"),
                    "correlation_id": event.get("correlation_id"),
                    "event_type": "inventory.out_of_stock",
                    "timestamp": datetime.now().isoformat(),
                    "source": "inventory_manager",
                    "payload": {
                        "product_id": payload.get("order_id"),
                        "stock_level": stock_level,
                        "status": "OUT_OF_STOCK",
                    }
                }
                return json.dumps(signal_event)
            elif stock_level <= self.low_stock_threshold:
                # LOW_STOCK
                signal_event = {
                    "event_id": event.get("event_id"),
                    "correlation_id": event.get("correlation_id"),
                    "event_type": "inventory.low_stock",
                    "timestamp": datetime.now().isoformat(),
                    "source": "inventory_manager",
                    "payload": {
                        "product_id": payload.get("order_id"),
                        "stock_level": stock_level,
                        "status": "LOW_STOCK",
                    }
                }
                return json.dumps(signal_event)
            
            return None
        except Exception as e:
            log.error(f"Inventory analysis failed: {e}")
            return None

def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    
    kafka_consumer = FlinkKafkaConsumer(
        "order-events",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "group.id": "inventory-manager-group"}
    )
    kafka_consumer.set_start_from_latest()
    
    kafka_producer = FlinkKafkaProducer(
        "agent-events",
        SimpleStringSchema(),
        {"bootstrap.servers": "kafka:9092", "acks": "all"}
    )
    
    stream = env.add_source(kafka_consumer)
    stream.map(InventoryAnalyzer()).name("inventory_manager_job").filter(lambda x: x is not None).add_sink(kafka_producer)
    
    log.info("Starting inventory_manager_job...")
    env.execute("inventory_manager_job")

if __name__ == "__main__":
    main()
