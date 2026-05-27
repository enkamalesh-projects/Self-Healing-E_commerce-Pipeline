from __future__ import annotations

import json
import logging
import boto3
from kafka import KafkaConsumer
from datetime import datetime

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("inventory_consumer")

# DynamoDB setup
dynamodb = boto3.resource(
    "dynamodb",
    endpoint_url="http://localhost:8000",
    region_name="us-east-1",
    aws_access_key_id="test",
    aws_secret_access_key="test",
)

# SES setup
ses = boto3.client(
    "ses",
    endpoint_url="http://localhost:4566",
    region_name="us-east-1",
    aws_access_key_id="test",
    aws_secret_access_key="test",
)

# SNS setup
sns = boto3.client(
    "sns",
    endpoint_url="http://localhost:4566",
    region_name="us-east-1",
    aws_access_key_id="test",
    aws_secret_access_key="test",
)

def get_inventory_table():
    try:
        table = dynamodb.Table("inventory")
        table.load()
        return table
    except Exception as e:
        log.info(f"Creating inventory table: {e}")
        table = dynamodb.create_table(
            TableName="inventory",
            KeySchema=[
                {"AttributeName": "product_id", "KeyType": "HASH"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "product_id", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        table.wait_until_exists()
        return table

def send_out_of_stock_email(product_id: str) -> bool:
    try:
        ses.send_email(
            Source="admin@ecommerce.local",
            Destination={"ToAddresses": ["inventory@ecommerce.local"]},
            Message={
                "Subject": {"Data": f"ALERT: Product {product_id} Out of Stock"},
                "Body": {
                    "Text": {
                        "Data": f"Product {product_id} is now out of stock. Immediate action required.\n\nTime: {datetime.now().isoformat()}"
                    }
                },
            },
        )
        log.info(f"OUT_OF_STOCK email sent for {product_id}")
        return True
    except Exception as e:
        log.error(f"Failed to send email: {e}")
        return False

def send_low_stock_notification(product_id: str, stock_level: int) -> bool:
    try:
        topic_arn = "arn:aws:sns:us-east-1:000000000000:low-stock-alerts"
        sns.publish(
            TopicArn=topic_arn,
            Subject=f"LOW_STOCK Alert: {product_id}",
            Message=f"Product {product_id} stock level: {stock_level}\nTime: {datetime.now().isoformat()}",
        )
        log.info(f"LOW_STOCK SNS published for {product_id}")
        return True
    except Exception as e:
        log.error(f"Failed to publish SNS: {e}")
        return False

def run() -> None:
    log.info("Inventory consumer starting...")
    
    consumer = KafkaConsumer(
        "agent-events",
        bootstrap_servers=["localhost:9094"],
        group_id="inventory-consumer-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None,
        auto_offset_reset="latest",
        enable_auto_commit=False,
    )
    
    table = get_inventory_table()
    
    try:
        for message in consumer:
            if message.value is None:
                continue
            
            event = message.value
            payload = event.get("payload", {})
            event_type = event.get("event_type", "")
            
            try:
                product_id = payload.get("product_id", "unknown")
                stock_level = payload.get("stock_level", 0)
                status = payload.get("status", "unknown")
                
                # Update DynamoDB
                inventory_item = {
                    "product_id": product_id,
                    "stock_level": stock_level,
                    "status": status,
                    "event_id": event.get("event_id"),
                    "correlation_id": event.get("correlation_id"),
                    "timestamp": event.get("timestamp", datetime.now().isoformat()),
                    "updated_at": datetime.now().isoformat(),
                }
                
                table.put_item(Item=inventory_item)
                log.info(f"Updated inventory: {product_id} (level={stock_level}, status={status})")
                
                # Send alerts based on status
                if status == "OUT_OF_STOCK":
                    send_out_of_stock_email(product_id)
                elif status == "LOW_STOCK":
                    send_low_stock_notification(product_id, stock_level)
                
                consumer.commit()
            except Exception as e:
                log.error(f"Failed to process inventory event: {e}")
    except KeyboardInterrupt:
        log.info("Inventory consumer stopped")
    finally:
        consumer.close()

if __name__ == "__main__":
    run()
