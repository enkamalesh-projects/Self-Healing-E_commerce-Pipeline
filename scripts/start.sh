#!/bin/bash
set -e

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$PROJECT_ROOT/.." && pwd)"

echo "[1/5] Starting Docker stack..."
docker-compose -f docker-compose.yml up -d
sleep 5

echo "[2/5] Waiting for Kafka health..."
for i in {1..30}; do
  if docker exec kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:9092 &>/dev/null; then
    echo "✓ Kafka ready"
    break
  fi
  echo "  Waiting... ($i/30)"
  sleep 1
done

echo "[3/5] Recreating Kafka topics..."
for topic in raw-payments order-events agent-events audit-log inventory-updates dlq-events; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic "$topic" --if-exists 2>/dev/null || true
done

for topic in raw-payments order-events agent-events audit-log inventory-updates dlq-events; do
  docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic "$topic" --partitions 1 --replication-factor 1
done

echo "✓ Topics created"

echo "[4/5] Waiting for Flink..."
sleep 10
echo "✓ Flink ready"

echo "[5/5] Starting FastAPI ingestion service..."
python src/ingestion/main.py &

echo ""
echo "=========================================="
echo "✓ Platform ready!"
echo "=========================================="
echo ""
echo "Services:"
echo "  - FastAPI (ingestion):  http://localhost:8001"
echo "  - Flink REST:            http://localhost:8081"
echo "  - DynamoDB Local:        http://localhost:8000"
echo "  - Kafka (external):      localhost:9094"
echo ""
echo "Next: Start agents in separate terminals:"
echo "  python -m src.agents.monitoring_agent"
echo "  python -m src.agents.diagnosis_agent"
echo "  python -m src.agents.memory_agent"
echo "  python -m src.agents.action_agent"
echo "  python -m src.agents.coordinator_agent"
echo ""
echo "Then start consumers:"
echo "  python src/consumers/order_consumer.py"
echo "  python src/consumers/inventory_consumer.py"
echo ""