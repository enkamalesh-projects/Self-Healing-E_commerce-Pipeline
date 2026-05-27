#!/bin/bash
set -e

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$PROJECT_ROOT/.." && pwd)"

echo "Stopping Self-Healing E-Commerce Streaming Platform..."

cd "$PROJECT_ROOT"

docker-compose -f docker-compose.yml down

echo ""
echo "=========================================="
echo "Platform stopped."
echo "=========================================="
echo ""
echo "Docker volumes were preserved."
echo "Use 'docker-compose up -d' or './scripts/start.sh' to start again."
