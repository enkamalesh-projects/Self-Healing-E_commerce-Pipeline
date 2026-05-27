from __future__ import annotations

import time
import random
from uuid import uuid4
from datetime import datetime
import requests
import logging

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("stripe-simulator")

INGESTION_URL = "http://localhost:8001/webhook/payment"
DELAY_SECONDS = 1.0

def generate_payment_event() -> dict:
    """Generate a realistic payment event."""
    order_id = f"order_{uuid4().hex[:12]}"
    customer_id = f"cust_{random.randint(1000, 9999)}"
    amount = random.randint(500, 50000)  # cents
    
    return {
        "id": f"evt_{uuid4().hex[:16]}",
        "type": "payment.created",
        "created": int(datetime.now().timestamp()),
        "data": {
            "id": f"charge_{uuid4().hex[:16]}",
            "object": "charge",
            "amount": amount,
            "currency": "usd",
            "status": random.choice(["succeeded", "pending"]),
            "customer": customer_id,
            "description": f"Order {order_id}",
            "metadata": {
                "order_id": order_id,
                "source": "stripe_simulator",
            }
        }
    }

def send_event(event: dict) -> bool:
    """Send event to ingestion service."""
    try:
        response = requests.post(INGESTION_URL, json=event, timeout=5)
        if response.status_code == 200:
            log.info(f"Sent event {event['id']}: {event['data']['id']}")
            return True
        else:
            log.warning(f"Failed to send event: {response.status_code}")
            return False
    except Exception as e:
        log.error(f"Error sending event: {e}")
        return False

def run() -> None:
    """Continuously generate and send payment events."""
    log.info(f"Stripe simulator starting (delay={DELAY_SECONDS}s, endpoint={INGESTION_URL})")
    
    try:
        event_count = 0
        while True:
            event = generate_payment_event()
            send_event(event)
            event_count += 1
            
            if event_count % 10 == 0:
                log.info(f"Sent {event_count} events so far...")
            
            time.sleep(DELAY_SECONDS)
    except KeyboardInterrupt:
        log.info(f"Simulator stopped after {event_count} events")
    except Exception as e:
        log.error(f"Simulator error: {e}")

if __name__ == "__main__":
    run()
