# Failure Scenarios

This project is designed around five failure scenarios that represent common problems in a real-time event-driven data pipeline.

The self-healing layer follows:

```text
Detect → Diagnose → Remember → Recover → Audit
```

---

## 1. Payment Stream Silent Drop

### Problem

The payment source is running, but new payment events stop reaching Kafka.

### Detection

The Monitoring Agent observes the event/message rate and identifies an unexpected drop.

### Recovery

The system triggers a safe recovery of the ingestion path and can replay affected events where applicable.

### Result

The pipeline resumes processing without requiring manual intervention.

---

## 2. Flink Job Crash

### Problem

A running Flink job fails or disappears from the active job list.

### Detection

The Monitoring Agent checks Flink health through the Flink REST API.

### Diagnosis

The Diagnosis Agent classifies the failure and determines the likely cause.

### Recovery

The Action Agent resubmits or restarts the failed Flink job.

### Result

The processing pipeline is restored and the recovery action is recorded in the audit log.

---

## 3. Consumer Lag Spike

### Problem

A sudden increase in event volume causes Kafka consumer lag to grow.

### Detection

Consumer lag is monitored as an operational health metric.

### Diagnosis

The system determines whether the lag is caused by increased workload or a consumer-side problem.

### Recovery

The recovery strategy can scale consumers or throttle the workload where appropriate.

### Result

Consumer lag is reduced and normal processing resumes.

---

## 4. Schema Drift

### Problem

An upstream event changes structure and downstream processing can no longer handle it correctly.

### Detection

Event validation failures and DLQ events identify malformed or incompatible events.

### Diagnosis

The Diagnosis Agent classifies the problem as a schema mismatch.

### Recovery

Affected events are isolated and routed through the appropriate recovery path instead of silently corrupting downstream state.

### Result

Invalid events do not bring down the entire pipeline.

---

## 5. Duplicate Processing / Idempotency Violation

### Problem

The same event is processed more than once, potentially creating duplicate state or actions.

### Detection

Event IDs, idempotency tracking, and audit history are used to identify duplicate processing.

### Recovery

The system applies idempotency protection so that repeated processing does not result in duplicate business actions.

### Result

The pipeline remains consistent even when duplicate events occur.

---

## Recovery Principles

The self-healing system follows three important principles:

### Safe

Recovery actions should not introduce destructive side effects.

### Reversible

Where possible, recovery operations should be capable of being undone or safely retried.

### Auditable

Important detection, diagnosis, and recovery actions are recorded in the `audit-log` Kafka topic.

---

## Recovery Flow

```text
Failure
   ↓
Monitoring Agent
   ↓
Diagnosis Agent
   ↓
Memory Agent
   ↓
Action Agent
   ↓
Coordinator Agent
   ↓
Recovery Verification
   ↓
audit-log
```

The objective is not simply to detect that something went wrong, but to create a controlled path from **failure detection to recovery and traceability**.
