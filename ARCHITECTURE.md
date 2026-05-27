# System Architecture

## 1. Overview

The **Self-Healing E-Commerce Pipeline** is a real-time, cloud-native data engineering system designed to simulate a production-grade e-commerce backend.

The platform receives payment events, processes them through Apache Kafka and Apache Flink, persists business state, produces analytics, and uses a five-agent self-healing layer to detect, diagnose, remember, and recover from pipeline failures.

The architecture follows a **local-first, AWS-parity design**:

- Kafka locally → Amazon MSK
- Flink locally → Flink on Amazon EMR
- Docker-based agents locally → Amazon ECS Fargate
- DynamoDB Local → Amazon DynamoDB
- MinIO → Amazon S3
- OpenSearch locally → Amazon OpenSearch Service
- LocalStack SES/SNS → Amazon SES/SNS
- FastAPI locally → API Gateway + Lambda target architecture

---

## 2. High-Level Architecture

```text
                    ┌──────────────────────────┐
                    │   Stripe Webhook /       │
                    │   Python Simulator       │
                    └────────────┬─────────────┘
                                 │
                                 ▼
                    ┌──────────────────────────┐
                    │       FastAPI API        │
                    │       Port 8001           │
                    └────────────┬─────────────┘
                                 │
                                 ▼
                         ┌───────────────┐
                         │ raw-payments  │
                         │     Kafka     │
                         └───────┬───────┘
                                 │
                                 ▼
                    ┌──────────────────────────┐
                    │   Flink Payment          │
                    │   Processor Job          │
                    └────────────┬─────────────┘
                                 │
                                 ▼
                         ┌───────────────┐
                         │ order-events  │
                         │     Kafka     │
                         └───────┬───────┘
                                 │
                  ┌──────────────┼──────────────────┐
                  │              │                  │
                  ▼              ▼                  ▼
          ┌──────────────┐ ┌──────────────┐ ┌──────────────┐
          │    Order     │ │ Order State  │ │  Inventory   │
          │   Consumer   │ │    Flink     │ │    Flink     │
          └──────┬───────┘ │     Job      │ │     Job      │
                 │         └──────┬───────┘ └──────┬───────┘
                 ▼                │                │
          ┌──────────────┐        ▼                ▼
          │  DynamoDB    │ ┌──────────────┐ ┌──────────────┐
          │    Orders    │ │ agent-events │ │agent-events  │
          └──────────────┘ │    Kafka     │ │    Kafka     │
                           └──────┬───────┘ └──────┬───────┘
                                  │                │
                                  └───────┬────────┘
                                          ▼
                              ┌──────────────────────┐
                              │   Five-Agent         │
                              │   Self-Healing Layer │
                              └──────────┬───────────┘
                                         │
                                         ▼
                                  ┌──────────────┐
                                  │   audit-log  │
                                  │     Kafka    │
                                  └──────────────┘

        order-events + agent-events
                    │
                    ▼
          ┌────────────────────┐
          │ Analytics Sink Job │
          └──────────┬─────────┘
                     ▼
               ┌───────────┐
               │ OpenSearch│
               └───────────┘
```

---

## 3. Event Flow

The complete event lifecycle is:

```text
Stripe Simulator
      │
      ▼
FastAPI
      │
      ▼
raw-payments
      │
      ▼
payment_processor_job
      │
      ▼
order-events
      │
      ├──────────────► order_consumer ─────► DynamoDB
      │
      ├──────────────► order_state_job
      │                       │
      │                       ├── valid transition ──► audit-log
      │                       │
      │                       └── invalid transition ─► agent-events
      │
      └──────────────► inventory_manager_job
                              │
                              └── LOW_STOCK /
                                  OUT_OF_STOCK
                                      │
                                      ▼
                                 agent-events

order-events + agent-events
              │
              ▼
     analytics_sink_job
              │
              ▼
          OpenSearch
```

A key design decision is that **healthy order-state transitions are not sent to the agent layer**. Only `INVALID_STATE_TRANSITION` events are routed to `agent-events`.

This prevents the self-healing agents from being flooded with normal, healthy events.

---

## 4. Kafka Architecture

Kafka acts as the central event bus between services.

The platform uses six topics:

| Topic | Producer | Purpose |
|---|---|---|
| `raw-payments` | FastAPI / Stripe Simulator | Raw payment events |
| `order-events` | Payment Processor Flink Job | Validated and enriched order events |
| `agent-events` | Flink Jobs | Failure and operational signals |
| `audit-log` | Agents + Flink Jobs | Immutable action and system audit trail |
| `inventory-updates` | Inventory Manager Flink Job | Inventory status signals |
| `dlq-events` | Flink Jobs | Failed or invalid events |

### Event routing

```text
raw-payments
      │
      ▼
payment_processor_job
      │
      ▼
order-events
      │
      ├──► order_consumer
      │
      ├──► order_state_job
      │
      ├──► inventory_manager_job
      │
      └──► analytics_sink_job
```

Kafka provides the asynchronous communication layer that allows the individual services and agents to remain loosely coupled.

---

## 5. Apache Flink Architecture

The platform contains four Flink jobs.

### 5.1 Payment Processor

**File:**

```text
src/flink_jobs/payment_processor_job.py
```

Flow:

```text
raw-payments
      │
      ▼
Validation
      │
      ▼
Enrichment
      │
      ▼
order-events
```

Responsibilities:

- Validate incoming payment events
- Enrich events with required order information
- Produce normalized order events

---

### 5.2 Order State Processor

**File:**

```text
src/flink_jobs/order_state_job.py
```

The job implements finite-state-machine logic for order state transitions.

```text
                 ┌── Valid ───────► audit-log
order-events ────┤
                 └── Invalid ─────► agent-events
```

Healthy transitions are recorded in the audit trail.

Invalid transitions become actionable failure events for the self-healing layer.

---

### 5.3 Inventory Manager

**File:**

```text
src/flink_jobs/inventory_manager_job.py
```

The job monitors inventory levels associated with incoming order events.

It produces operational signals such as:

```text
LOW_STOCK
OUT_OF_STOCK
```

These signals are sent through `agent-events` for downstream processing.

---

### 5.4 Analytics Sink

**File:**

```text
src/flink_jobs/analytics_sink_job.py
```

The analytics job performs a fan-in from:

```text
order-events
      +
agent-events
      │
      ▼
analytics_sink_job
      │
      ▼
OpenSearch
```

This provides the data used by the analytics and dashboard layers.

---

## 6. Consumer Architecture

Two Python consumers handle downstream business actions.

### Order Consumer

```text
order-events
      │
      ▼
order_consumer.py
      │
      ▼
DynamoDB Orders Table
```

The consumer persists order state into DynamoDB.

### Inventory Consumer

```text
agent-events
      │
      ▼
inventory_consumer.py
      │
      ├──► DynamoDB Inventory Table
      │
      ├──► SES email
      │
      └──► SNS notification
```

`OUT_OF_STOCK` events can trigger email alerts, while `LOW_STOCK` events can trigger notifications.

---

# 7. Self-Healing Agent Architecture

The self-healing layer consists of five specialized agents.

```text
                    ┌────────────────────┐
                    │  Monitoring Agent  │
                    │      OBSERVE       │
                    └─────────┬──────────┘
                              │
                              ▼
                    ┌────────────────────┐
                    │  Diagnosis Agent   │
                    │      ANALYZE       │
                    └─────────┬──────────┘
                              │
                              ▼
                    ┌────────────────────┐
                    │    Memory Agent    │
                    │      REMEMBER      │
                    └─────────┬──────────┘
                              │
                              ▼
                    ┌────────────────────┐
                    │     Action Agent   │
                    │      RECOVER       │
                    └─────────┬──────────┘
                              │
                              ▼
                    ┌────────────────────┐
                    │  Coordinator Agent │
                    │     ORCHESTRATE    │
                    └────────────────────┘
```

The agents communicate through Kafka rather than direct agent-to-agent calls.

---

## 8. Monitoring Agent

**File:**

```text
src/agents/monitoring_agent.py
```

The Monitoring Agent is responsible for observing system health.

It monitors:

- Flink REST API
- Kafka consumer lag
- Event/message rates
- Pipeline health
- Operational anomalies

For example, the agent can detect when a Flink job disappears from the list of running jobs.

```text
Flink REST API
      │
      ▼
Monitoring Agent
      │
      └── failure detected
                │
                ▼
          agent-events
```

The monitoring layer is intended to detect failures rather than perform recovery itself.

---

## 9. Diagnosis Agent

**File:**

```text
src/agents/diagnosis_agent.py
```

The Diagnosis Agent determines the likely root cause of a detected failure.

Examples include:

```text
Flink failure
     │
     ├── OOM
     ├── Network failure
     ├── Configuration failure
     └── Unknown
```

For operational failures, the diagnosis stage maps observed symptoms to a failure category that can be handled by the Action Agent.

---

## 10. Memory Agent

**File:**

```text
src/agents/memory_agent.py
```

The Memory Agent maintains information about previous failures and recovery patterns.

Its responsibilities include:

- Failure history
- Recovery history
- Repeated failure detection
- Idempotency support
- In-memory LRU-style tracking

Memory allows the system to avoid repeatedly performing the same recovery action for the same failure.

---

## 11. Action Agent

**File:**

```text
src/agents/action_agent.py
```

The Action Agent performs recovery operations.

Examples include:

- Restarting failed Flink jobs
- Replaying events
- Scaling consumers
- Applying safe recovery procedures

Actions must be:

- Safe
- Reversible
- Idempotent where possible

The architecture intentionally avoids destructive autonomous actions.

---

## 12. Coordinator Agent

**File:**

```text
src/agents/coordinator_agent.py
```

The Coordinator Agent orchestrates the self-healing workflow.

Conceptually:

```text
Failure
   │
   ▼
Monitoring
   │
   ▼
Diagnosis
   │
   ▼
Memory
   │
   ▼
Action
   │
   ▼
Recovery Verification
```

The coordinator ensures that failure events move through the appropriate recovery stages.

---

# 13. Audit Architecture

Every important agent and system action is recorded in the `audit-log` Kafka topic.

```text
Agent / Flink Job
       │
       ▼
   audit-log
       │
       ▼
Immutable event history
```

The audit trail provides:

- Recovery history
- Debugging information
- Operational traceability
- Evidence of autonomous actions

The audit log is designed as an append-only record rather than something agents modify retroactively.

---

# 14. Failure Detection and Recovery

The system is designed around five failure scenarios.

| Scenario | Detection | Recovery |
|---|---|---|
| Payment stream silent drop | Message-rate monitoring | Restart/replay ingestion |
| Flink job crash | Flink REST monitoring | Resubmit failed job |
| Consumer lag spike | Kafka consumer lag | Scale consumers / throttle |
| Schema drift | DLQ and validation failures | Schema correction / rerouting |
| Duplicate processing | Event ID and audit history | Idempotency / rollback |

The recovery system uses an idempotency window to prevent the same failure from repeatedly triggering the same recovery action.

---

# 15. Local Architecture

The local development environment uses Docker-based infrastructure to reproduce the target cloud architecture without requiring continuous AWS infrastructure.

```text
┌─────────────────────────────────────────────────────┐
│                  Local Docker Stack                 │
│                                                     │
│  Kafka          Flink JobManager / TaskManager      │
│  DynamoDB       MinIO                               │
│  OpenSearch     LocalStack                          │
│                                                     │
└─────────────────────────────────────────────────────┘
                         ▲
                         │
                  Python Services
                         │
              ┌──────────┴──────────┐
              │                     │
           FastAPI               Agents
```

---

# 16. Local-to-AWS Architecture

The architecture is designed so that local infrastructure can be replaced with AWS services.

| Local Component | AWS Target |
|---|---|
| Apache Kafka | Amazon MSK |
| Apache Flink | Flink on Amazon EMR |
| Docker Agents | Amazon ECS Fargate |
| DynamoDB Local | Amazon DynamoDB |
| MinIO | Amazon S3 |
| OpenSearch Docker | Amazon OpenSearch Service |
| LocalStack SES | Amazon SES |
| LocalStack SNS | Amazon SNS |
| FastAPI | API Gateway + Lambda target |

The application is intended to switch between local and cloud endpoints using environment configuration rather than requiring major application-code changes.

---

# 17. Dashboard Architecture

The dashboard is designed as a separate frontend application.

```text
                    Backend Services
                           │
                           ▼
                    WebSocket Bridge
                           │
                           ▼
                    React Dashboard
                           │
              ┌────────────┼────────────┐
              ▼            ▼            ▼
         Pipeline      Agent         Inventory
          Health       Actions        Metrics
```

The WebSocket bridge provides real-time backend updates to the dashboard.

The dashboard is intended to expose:

- Live pipeline statistics
- Order/event flow
- Pipeline health
- Agent activity
- Self-healing events
- Inventory status
- Analytics

---

# 18. Safety and Reliability Principles

The architecture follows several reliability principles.

### Local-first development

The full stack is developed locally before deploying to AWS.

This reduces cloud costs and allows failure scenarios to be reproduced deterministically.

### Safe autonomous actions

Agents are restricted to recovery operations that are safe and reversible.

### Idempotency

Recovery actions use idempotency protection to prevent repeated execution of the same recovery operation.

### Immutable audit trail

Agent actions are recorded in Kafka's `audit-log` topic.

### Loose coupling

Kafka provides asynchronous communication between major components.

### Selective agent routing

Only actionable failures are sent to the agent layer.

Healthy events remain outside the recovery pipeline.

### Infrastructure parity

Local services have AWS equivalents so that the architecture can transition from development to cloud deployment.

---

# 19. Performance Targets

The target system is designed around the following objectives:

| Metric | Target |
|---|---:|
| End-to-end pipeline latency | < 2 seconds |
| Agent detection-to-recovery | < 60 seconds |
| Processing guarantee | Exactly-once |
| Recovery actions | Safe and reversible |
| Failure scenarios | 5 |

These targets represent the intended architecture and demonstration goals.

---

# 20. Repository Mapping

The architecture maps directly to the repository:

```text
src/
├── ingestion/       → Event ingestion
├── flink_jobs/      → Stream processing
├── consumers/       → Business-state sinks
├── agents/          → Self-healing layer
├── services/        → Backend services / WebSocket
└── shared/core/     → Shared infrastructure and models

infra/               → Container infrastructure
dashboard/           → Frontend
tests/               → Unit and integration testing
scripts/             → Operational automation
docs/                → Engineering documentation
```

---

# 21. Architectural Summary

The platform combines:

**Event ingestion → Kafka streaming → Flink processing → persistent state → analytics → autonomous failure detection → diagnosis → recovery → auditability.**

The central architectural principle is that the system should not merely detect failures. It should be capable of **detecting, diagnosing, safely recovering from, and recording operational failures without requiring manual intervention**.

The design therefore combines conventional distributed data-engineering infrastructure with a specialized self-healing agent layer.