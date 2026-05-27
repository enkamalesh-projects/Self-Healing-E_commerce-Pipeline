from __future__ import annotations

import json
import logging
import boto3
from kafka import KafkaConsumer
from datetime import datetime

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("order_consumer")

# DynamoDB setup
dynamodb = boto3.resource(
    "dynamodb",
    endpoint_url="http://localhost:8000",
    region_name="us-east-1",
    aws_access_key_id="test",
    aws_secret_access_key="test",
)

# Create or reference table
def get_orders_table():
    try:
        table = dynamodb.Table("orders")
        table.load()
        return table
    except Exception as e:
        log.info(f"Creating orders table: {e}")
        table = dynamodb.create_table(
            TableName="orders",
            KeySchema=[
                {"AttributeName": "order_id", "KeyType": "HASH"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "order_id", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        table.wait_until_exists()
        return table

def run() -> None:
    log.info("Order consumer starting...")
    
    consumer = KafkaConsumer(
        "order-events",
        bootstrap_servers=["localhost:9094"],
        group_id="order-consumer-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None,
        auto_offset_reset="latest",
        enable_auto_commit=False,
    )
    
    table = get_orders_table()
    
    try:
        for message in consumer:
            if message.value is None:
                continue
            
            event = message.value
            payload = event.get("payload", {})
            
            try:
                order_item = {
                    "order_id": payload.get("order_id", event.get("event_id")),
                    "customer_id": payload.get("customer_id", "unknown"),
                    "amount": payload.get("amount", 0),
                    "currency": payload.get("currency", "usd"),
                    "status": payload.get("status", "unknown"),
                    "charge_id": payload.get("charge_id", ""),
                    "event_id": event.get("event_id"),
                    "correlation_id": event.get("correlation_id"),
                    "timestamp": event.get("timestamp", datetime.now().isoformat()),
                    "inserted_at": datetime.now().isoformat(),
                }
                
                table.put_item(Item=order_item)
                log.info(f"Stored order: {order_item['order_id']}")
                consumer.commit()
            except Exception as e:
                log.error(f"Failed to store order: {e}")
    except KeyboardInterrupt:
        log.info("Order consumer stopped")
    finally:
        consumer.close()

if __name__ == "__main__":
    run()
