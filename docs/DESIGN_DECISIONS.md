# Design Decisions

This document summarizes the key engineering decisions behind the platform.

## 1. Kafka as the Event Backbone

Kafka was chosen to decouple ingestion, stream processing, consumers, analytics, and self-healing agents.

This allows individual components to fail or scale without tightly coupling the entire pipeline.

## 2. Flink for Stream Processing

Flink is used for real-time event processing, order-state handling, inventory logic, and analytics because these workloads are naturally stream-oriented.

## 3. Five Specialized Agents

The self-healing layer is split into Monitoring, Diagnosis, Memory, Action, and Coordinator agents instead of using one large agent.

This separates responsibilities and makes failure handling easier to reason about and audit.

## 4. Local-First Architecture

The system is designed to run locally using Docker and local equivalents before moving to AWS.

This makes development and failure testing reproducible while keeping the architecture AWS-ready.

## 5. Event-Driven Agent Communication

Agents communicate through Kafka events rather than tightly coupled direct calls.

This keeps the recovery system asynchronous and resilient.

## 6. Idempotency and Auditability

Recovery actions use idempotency protection, while important actions are recorded in the `audit-log` topic.

This helps prevent repeated recovery actions and provides traceability for autonomous behavior.

## 7. Selective Failure Routing

Healthy events remain in the normal processing path.

Only actionable failures and operational signals are routed to `agent-events`, reducing unnecessary work in the self-healing layer.
