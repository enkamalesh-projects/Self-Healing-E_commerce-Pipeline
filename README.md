# Self-Healing E-Commerce Pipeline

> **A real-time e-commerce data platform that detects, diagnoses, and recovers from pipeline failures automatically.**

## 🚀 What is this?

I built this project to explore a practical question:

**What if a data pipeline could detect its own failures and safely recover without waiting for manual intervention?**

The platform simulates an e-commerce backend where payment events flow through **FastAPI → Kafka → Flink → DynamoDB/OpenSearch**, with a **5-agent self-healing layer** monitoring and recovering the system.

```text
Stripe Simulator
      ↓
   FastAPI
      ↓
    Kafka
      ↓
    Flink
      ↓
 ┌────┼─────────┐
 ↓    ↓         ↓
DB  Analytics  Agents
              ↓
        Self-Healing
```

## 🧠 Self-Healing Agents

| Agent | Role |
|---|---|
| Monitoring | Detect failures |
| Diagnosis | Find likely root cause |
| Memory | Remember previous failures |
| Action | Execute recovery |
| Coordinator | Orchestrate the workflow |

Every recovery action is recorded in an **immutable Kafka audit log**.

## ⚡ Failure Scenarios

The system is designed to handle:

- Payment stream silent drops
- Flink job crashes
- Consumer lag spikes
- Schema drift
- Duplicate processing / idempotency violations

## 🛠️ Tech Stack

**Python · Apache Kafka · Apache Flink · FastAPI · Docker · DynamoDB · OpenSearch · AWS · React · WebSockets**

The architecture is **local-first and AWS-ready**, mapping local services to MSK, EMR, ECS Fargate, DynamoDB, S3, OpenSearch, SES, and SNS.

## 📂 Documentation

- [Architecture](ARCHITECTURE.md)
- [Deployment](DEPLOYMENT.md)
- [Setup](docs/SETUP.md)
- [Failure Scenarios](docs/FAILURE_SCENARIOS.md)
- [Design Decisions](docs/DESIGN_DECISIONS.md)

## 🎯 Goal

This project is about more than connecting technologies.

It explores how **real-time data engineering, distributed systems, cloud architecture, and autonomous recovery** can work together to build a more resilient production-style platform.

**Built by Kamalesh — B.Tech AI & Data Science**