# Design: Scheduler Service v2 — Architecture & Remote Task Execution

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Component Design](#component-design)
4. [Task Lifecycle](#task-lifecycle)
5. [Polling and Execution Flow](#polling-and-execution-flow)
6. [Retry System](#retry-system)
7. [Circuit Breaker](#circuit-breaker)
8. [Lease Management](#lease-management)
9. [Remote Task Execution (Fargate)](#remote-task-execution-fargate)
10. [Task Controllers](#task-controllers)
11. [Health Checks and Monitoring](#health-checks-and-monitoring)
12. [Operations](#operations)
13. [CDK Infrastructure](#cdk-infrastructure)
14. [Database Schema](#database-schema)
15. [Decision Log](#decision-log)

### Quick Start — Find What You Need

- **"I want to add a new task controller"** → [Task Controllers](#task-controllers) (creating local and remote controllers, registration)
- **"I want to understand how the scheduler works"** → [Architecture](#architecture) → [Task Lifecycle](#task-lifecycle) → [Polling and Execution Flow](#polling-and-execution-flow)
- **"I want to understand remote (Fargate) execution"** → [Remote Task Execution](#remote-task-execution-fargate)
- **"I need to monitor or troubleshoot"** → [Health Checks and Monitoring](#health-checks-and-monitoring) → [Operations](#operations)

---

## Overview

The Scheduler Service is a distributed task scheduler built on PostgreSQL. It provides reliable background task execution with automatic retries, circuit breakers, lease-based concurrency control, graceful shutdown, and — as of this design — the ability to run selected task types in isolated Fargate containers.

The service consists of two layers:

- **`packages/scheduler`** — a reusable framework library containing the core primitives (`TaskRegistry`, `TaskLeaser`, `TaskExecutor`, `LeaseRenewer`, `CloudWatchMetricsPublisher`, `CircuitBreaker`, error type hierarchy).
- **`apps/scheduler`** — the deployable service that wires everything together, registers concrete task controllers, runs the polling loop, and exposes health check endpoints.

### Key Features

- **Distributed execution** — multiple workers can run concurrently against the same PostgreSQL database. `SELECT FOR UPDATE SKIP LOCKED` ensures each task is executed by exactly one worker (`SKIP LOCKED` means concurrent workers skip rows already locked by other transactions, so each worker gets a different task without blocking).
- **Lease-based locking** — every in-flight task holds a time-bounded lease in PostgreSQL. Crashed workers release their leases automatically via expiry.
- **Automatic retries** — configurable retry logic with exponential backoff. A dual-counter design (`failures` vs `totalExecutions`) distinguishes permanent failures from transient waiting states.
- **Circuit breaker** — protects external services from cascading failures (a pattern that stops calling a failing dependency after repeated failures, then gradually resumes — see [Circuit Breaker](#circuit-breaker) section). Failures while the breaker is open do not exhaust the retry budget.
- **Graceful shutdown** — on SIGTERM/SIGINT, the worker stops accepting new tasks, waits for in-flight tasks to finish, then exits cleanly.
- **Health checks** — Kubernetes-ready liveness and readiness probes for ECS target group health.
- **Metrics** — per-task execution metrics published directly to Amazon CloudWatch under the `Mosaic/Scheduler` namespace. Dimensions (`TaskType`, `ExecutionMode`) enable filtering and aggregation. CloudWatch provides native retention, percentile calculation (P50/P95/P99), dashboards, and alarms — no database-backed metrics tables required.
- **Lease recovery** — expired leases are recovered every minute; tasks from crashed workers return to `PENDING`.
- **Remote task execution (new)** — task controllers can opt into running in their own Fargate container instead of in the shared worker process. Used for tasks that need resource isolation, dedicated runtimes, or larger CPU/memory budgets than the shared worker provides.

### Design Principles

1. **PostgreSQL is the source of truth for task state.** The same database that holds domain data holds the task queue. No separate Redis, RabbitMQ, or SQS.
2. **Handlers throw; the framework retries.** Task controllers should throw errors for failures — retry semantics, backoff, and the circuit breaker are framework concerns, not handler concerns.
3. **Leases expire; they don't require explicit release on crash.** Every in-flight task has a bounded lease. Crash safety is a consequence of time-bounded locks, not of cleanup code paths.
4. **Idempotency is required.** Handlers must tolerate being re-run with identical input. SQS-style at-least-once semantics apply: lease expiry, worker restarts, and manual redrive can all cause re-execution.
5. **Same codebase, different launcher.** Remote tasks run the same handler code that would have run locally — the only difference is the process and container they run in. No duplicated handler implementations.
6. **CDK owns infrastructure; controllers own behavior.** Resource specs (CPU, memory, networking, IAM) live in CDK task definitions. Controllers reference task definitions by name — they do not duplicate resource configuration.
7. **CloudWatch is the metrics store.** Execution metrics, percentiles, dashboards, and alarms live in CloudWatch — not in PostgreSQL. PostgreSQL holds task state only.

---

## Architecture

```mermaid
graph TB
    subgraph Scheduler ["Scheduler Service (ECS Fargate Service, desiredCount: N)"]
        IDX[index.ts<br/>Wiring + Controller Registration]
        WORKER[SchedulerWorker<br/>Poll loop, concurrency, shutdown]
        LEASER[TaskLeaser<br/>FOR UPDATE SKIP LOCKED]
        EXECUTOR[TaskExecutor<br/>Dispatch, retry, reschedule]
        RENEWER[LeaseRenewer<br/>Periodic lease renewal]
        REGISTRY[TaskRegistry<br/>taskType &rarr; controller]
        METRICS[CloudWatchMetricsPublisher<br/>Publishes to CloudWatch]
        HEALTH[HealthCheckServer<br/>/health/live /health/ready]
        LAUNCHER[FargateTaskLauncher<br/>ecs.runTask]

        IDX --> WORKER
        IDX --> HEALTH
        WORKER --> LEASER
        WORKER --> EXECUTOR
        EXECUTOR --> REGISTRY
        EXECUTOR --> RENEWER
        EXECUTOR --> LAUNCHER
        WORKER --> METRICS
    end

    subgraph Remote ["Remote Task Execution (on-demand)"]
        RUNNER[Fargate Task<br/>remote-runner entry point<br/>same monolithic image]
        RUNNER_RENEWER[LeaseRenewer<br/>self-renews own lease]
        RUNNER_CONTROLLER[Controller.execute<br/>same handler code]

        RUNNER --> RUNNER_RENEWER
        RUNNER --> RUNNER_CONTROLLER
    end

    subgraph Storage ["PostgreSQL"]
        TASKS[(scheduler_tasks)]
    end

    subgraph AWS ["AWS APIs"]
        ECS_API[ECS RunTask / DescribeTasks]
        CW[CloudWatch<br/>Metrics + Alarms + Dashboards]
    end

    LEASER -->|SELECT FOR UPDATE SKIP LOCKED| TASKS
    EXECUTOR -->|UPDATE status| TASKS
    RENEWER -->|UPDATE leased_until| TASKS
    METRICS -->|PutMetricData| CW
    LAUNCHER -->|runTask| ECS_API
    ECS_API -.->|spawn| RUNNER
    RUNNER -->|SELECT task, UPDATE status| TASKS
    RUNNER_RENEWER -->|UPDATE leased_until| TASKS
    RUNNER -->|PutMetricData| CW

    style Remote fill:#f0f8ff,stroke:#4a90e2
    style Storage fill:#fff4e6,stroke:#e89a3c
```

The Scheduler Service runs as an ECS Fargate Service (always-on, configurable `desiredCount`). Each worker polls PostgreSQL for available tasks and executes them either **in-process** (the default) or by **launching a separate Fargate task** (for controllers that declare themselves remote-eligible). The remote Fargate task reuses the same monolithic monorepo image with a different entry point — it connects to PostgreSQL, picks up the leased task by ID, self-renews the lease, executes the controller, writes the result back to the database, and exits.

Whether a task runs locally or remotely, the task record in `scheduler_tasks` is the single source of truth for task state. All state transitions (PENDING → LEASED → PROCESSING → SUCCEEDED/FAILED) are persisted atomically. **Execution metrics flow to CloudWatch** — not to PostgreSQL — keeping the database focused on task state and domain data only.

---

## Component Design

| Component                         | Responsibility                                                                                                                                                                                                             |
| --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`apps/scheduler/src/index.ts`** | Service entry point. Wires dependencies, registers controllers, starts the worker and health check server.                                                                                                                 |
| **`SchedulerWorker`**             | Poll loop with two-query leasing (local + remote), concurrency tracking (`activeLocalTasks` / `activeRemoteTasks`), periodic lease recovery, graceful shutdown.                                                            |
| **`TaskLeaser`**                  | Leases one pending task atomically via `FOR UPDATE SKIP LOCKED`. Accepts `taskTypes` filter for the two-query poll loop. Owns `recoverExpiredLeases()`.                                                                    |
| **`TaskExecutor`**                | Dispatches a leased task: local controllers run in-process; remote controllers delegate to `FargateTaskLauncher` and return a monitoring promise. Handles retries, rescheduling, error serialization, and metric emission. |
| **`LeaseRenewer`**                | Renews `leased_until` at 50% intervals while the task is in `LEASED` or `PROCESSING`. Idempotent — no-op if the task already completed.                                                                                    |
| **`TaskRegistry`**                | In-memory `taskType → TaskController` map. Populated once at startup; shared by both entry points.                                                                                                                         |
| **`CloudWatchMetricsPublisher`**  | Publishes to `Mosaic/Scheduler` namespace. Awaited with errors swallowed, internal circuit breaker, in-memory fallback in dev. See [CloudWatchMetricsPublisher](#cloudwatchmetricspublisher).                              |
| **`FargateTaskLauncher`** _(new)_ | Thin `ecs.runTask` wrapper. Fire-and-forget — returns after the API call succeeds.                                                                                                                                         |
| **`HealthCheckServer`**           | `/health/live` and `/health/ready` for ECS. No metrics endpoint.                                                                                                                                                           |

### Core Types

```typescript
// packages/scheduler/src/core/types.ts

/**
 * Result returned by TaskController.execute()
 * Controllers should throw errors for ALL failures.
 */
export interface TaskResult {
  /** Updated input for next execution (continuation or retry) */
  nextInput?: unknown;
  /** Reschedule task in N milliseconds (for recurring tasks) */
  rescheduleIn?: number;
  /** Reschedule task at specific time (alternative to rescheduleIn) */
  rescheduleAt?: Date;
}

/**
 * Task controller interface.
 *
 * Controllers are registered at startup in apps/scheduler/src/index.ts.
 *
 * To make a controller run in an isolated Fargate container instead of
 * in-process, set the `remote` field. See "Remote Task Execution" section.
 */
export interface TaskController<TInput = unknown> {
  readonly taskType: string;
  readonly defaultLeaseDurationMs?: number;
  readonly defaultMaxAttempts?: number;

  /** If present, task runs in a Fargate container (see Remote Task Execution). */
  readonly remote?: RemoteExecutionConfig;

  execute(input: TInput, task?: SchedulerTask): Promise<TaskResult>;
  getIdempotencyKey?(input: TInput): string;
}

/** NEW — remote execution configuration on a controller. */
export interface RemoteExecutionConfig {
  /**
   * ECS task definition family name (e.g., `mosaic-scheduler-remote-heavy`)
   * or full ARN (`arn:aws:ecs:region:account:task-definition/...:3`).
   * Family name always launches the latest ACTIVE revision.
   *
   * CPU, memory, networking, IAM role, and all other resource configuration
   * live in CDK on this task definition. The controller does not duplicate them.
   */
  readonly taskDefinition: string;
  /** Optional cluster override (defaults to the shared Mosaic ECS cluster). */
  readonly cluster?: string;
}
```

### CloudWatchMetricsPublisher

All scheduler metrics flow through a single publisher class. The publisher is constructed once at startup (in both `index.ts` and `remote-runner.ts`) and injected into `SchedulerWorker`, `TaskExecutor`, and `FargateTaskLauncher`. Both local and remote execution paths use the same publisher — the `ExecutionMode` dimension distinguishes them.

The implementation follows the `AccCloudWatchMetrics` pattern already used by `apps/acc-proxy/src/proxy/cloudWatchMetrics.ts`: awaited `PutMetricData` calls with errors swallowed and logged, an internal publisher-level circuit breaker that opens after repeated failures, and an in-memory fallback path used in development or when metrics are disabled.

```typescript
// packages/scheduler/src/metrics/cloudWatchMetricsPublisher.ts
import {
  CloudWatchClient,
  PutMetricDataCommand,
  type MetricDatum,
} from '@aws-sdk/client-cloudwatch';
import type { Logger } from '@amzn/global-realty-mosaic-shared-utils';

export type ExecutionMode = 'local' | 'remote';

export type TaskOutcome = 'success' | 'failure' | 'retry';

export type ErrorCategory =
  | 'validation'
  | 'circuit-breaker'
  | 'rate-limit'
  | 'transient'
  | 'timeout'
  | 'unknown';

export interface MetricsPublisherConfig {
  /** CloudWatch namespace — defaults to 'Mosaic/Scheduler'. */
  namespace: string;
  /** Value of the Environment dimension — 'beta' | 'gamma' | 'prod' | 'dev'. */
  environment: string;
  /** If false, use the in-memory fallback and skip CloudWatch entirely. */
  enableMetrics: boolean;
}

/**
 * Simple open/closed circuit breaker for the publisher itself.
 *
 * Unlike the task-level CircuitBreaker (which has CLOSED/OPEN/HALF_OPEN states
 * and probes the dependency during recovery), this breaker has no half-open state.
 * CloudWatch either accepts PutMetricData or it doesn't — there is no meaningful
 * "probe" to send. After the cooldown (resetTimeoutMs), the next real publish
 * attempt serves as the implicit probe. If it succeeds, the breaker resets.
 * If it fails, the failure counter resumes from 0.
 */
class PublisherCircuitBreaker {
  private consecutiveFailures = 0;
  private openedAt: number | null = null;
  private readonly failureThreshold = 5;
  private readonly resetTimeoutMs = 60_000;

  isOpen(): boolean {
    if (this.openedAt === null) return false;
    if (Date.now() - this.openedAt >= this.resetTimeoutMs) {
      this.openedAt = null;
      this.consecutiveFailures = 0;
      return false;
    }
    return true;
  }

  recordSuccess(): void {
    this.consecutiveFailures = 0;
    this.openedAt = null;
  }

  recordFailure(): void {
    this.consecutiveFailures += 1;
    if (this.consecutiveFailures >= this.failureThreshold) {
      this.openedAt = Date.now();
    }
  }
}

export class CloudWatchMetricsPublisher {
  private readonly cloudWatch: CloudWatchClient | null;
  private readonly breaker = new PublisherCircuitBreaker();

  constructor(
    private readonly config: MetricsPublisherConfig,
    private readonly logger: Logger
  ) {
    this.cloudWatch = config.enableMetrics
      ? new CloudWatchClient({ region: process.env.AWS_REGION })
      : null;
  }

  /** True when we should skip CloudWatch — dev mode or metrics disabled. */
  shouldUseInMemoryMetrics(): boolean {
    return process.env.NODE_ENV === 'development' || !this.config.enableMetrics;
  }

  /** Record one terminal task event (SUCCEEDED / FAILED / retry-requested). */
  async recordTaskCompletion(args: {
    taskType: string;
    executionMode: ExecutionMode;
    durationMs: number;
    outcome: TaskOutcome;
    errorCategory?: ErrorCategory;
  }): Promise<void> {
    if (!this.shouldPublish()) return;

    const baseDims = [
      { Name: 'TaskType', Value: args.taskType },
      { Name: 'ExecutionMode', Value: args.executionMode },
      { Name: 'Environment', Value: this.config.environment },
    ];

    const data: MetricDatum[] = [
      { MetricName: 'TaskCount', Unit: 'Count', Value: 1, Dimensions: baseDims },
      {
        MetricName: 'TaskDuration',
        Unit: 'Milliseconds',
        Value: Math.max(0, Number(args.durationMs.toFixed(2))),
        Dimensions: baseDims,
      },
      {
        MetricName: this.outcomeMetric(args.outcome),
        Unit: 'Count',
        Value: 1,
        Dimensions: baseDims,
      },
    ];

    if (args.outcome === 'failure' && args.errorCategory) {
      data.push({
        MetricName: 'TaskFailureByCategory',
        Unit: 'Count',
        Value: 1,
        Dimensions: [
          { Name: 'TaskType', Value: args.taskType },
          { Name: 'ErrorCategory', Value: args.errorCategory },
          { Name: 'Environment', Value: this.config.environment },
        ],
      });
    }

    await this.publishMetricData(data, 'Failed to emit scheduler task metrics');
  }

  /** Sample queue depth from the poll loop, broken down by task type. */
  async recordQueueDepth(depthByType: Record<string, number>): Promise<void> {
    if (!this.shouldPublish()) return;

    const data: MetricDatum[] = Object.entries(depthByType).map(([taskType, depth]) => ({
      MetricName: 'QueueDepth',
      Unit: 'Count',
      Value: Math.max(0, Math.round(depth)),
      Dimensions: [
        { Name: 'TaskType', Value: taskType },
        { Name: 'Environment', Value: this.config.environment },
      ],
    }));

    await this.publishMetricData(data, 'Failed to emit queue depth metrics');
  }

  async recordLeaseRecovery(count: number, taskType?: string): Promise<void> {
    if (!this.shouldPublish() || count === 0) return;
    const dims: { Name: string; Value: string }[] = [
      { Name: 'Environment', Value: this.config.environment },
    ];
    if (taskType) {
      dims.push({ Name: 'TaskType', Value: taskType });
    }
    await this.publishMetricData(
      [
        {
          MetricName: 'LeaseRecovered',
          Unit: 'Count',
          Value: count,
          Dimensions: dims,
        },
      ],
      'Failed to emit lease recovery metric'
    );
  }

  async recordRemoteLaunch(taskType: string, success: boolean): Promise<void> {
    if (!this.shouldPublish()) return;
    await this.publishMetricData(
      [
        {
          MetricName: 'RemoteTaskLaunch',
          Unit: 'Count',
          Value: 1,
          Dimensions: [
            { Name: 'TaskType', Value: taskType },
            { Name: 'Outcome', Value: success ? 'success' : 'error' },
            { Name: 'Environment', Value: this.config.environment },
          ],
        },
      ],
      'Failed to emit remote launch metric'
    );
  }

  private shouldPublish(): boolean {
    return !this.shouldUseInMemoryMetrics() && this.cloudWatch !== null && !this.breaker.isOpen();
  }

  private async publishMetricData(data: MetricDatum[], failureMessage: string): Promise<void> {
    if (data.length === 0) return;
    try {
      await this.cloudWatch!.send(
        new PutMetricDataCommand({
          Namespace: this.config.namespace,
          MetricData: data,
        })
      );
      this.breaker.recordSuccess();
    } catch (err) {
      this.breaker.recordFailure();
      this.logger.warn(failureMessage, {
        error: err instanceof Error ? err.message : String(err),
        dataCount: data.length,
      });
    }
  }

  private outcomeMetric(outcome: TaskOutcome): string {
    switch (outcome) {
      case 'success':
        return 'TaskSuccess';
      case 'failure':
        return 'TaskFailure';
      case 'retry':
        return 'TaskRetry';
    }
  }
}
```

**Key properties:**

- **Awaited but non-throwing.** Each `recordX` method is `async` and `await`s the underlying `PutMetricData` call. Errors are caught inside `publishMetricData` and logged via `logger.warn` — never rethrown. Callers don't need `try/catch` and can `await` without fear. This matches the acc-proxy pattern exactly.
- **Publisher-level circuit breaker.** After 5 consecutive failures the breaker opens for 60s; during that window `shouldPublish()` short-circuits and no API calls are made. Prevents the scheduler from wasting time on every task event during a CloudWatch outage.
- **Dev / disabled mode.** When `NODE_ENV=development` or `SCHEDULER_METRICS_ENABLED !== 'true'`, `shouldUseInMemoryMetrics()` returns `true` and the publisher is a no-op from CloudWatch's perspective. An in-memory counter (already used for `/health/ready`'s `activeTasks` value) still tracks local operational state.
- **Same publisher in remote runners.** The `remote-runner.ts` entry point constructs its own `CloudWatchMetricsPublisher` (same namespace, same `Environment` value injected by CDK). All metrics from remote tasks carry `ExecutionMode: 'remote'`; the consolidation happens naturally on the CloudWatch side.
- **Required IAM:** `cloudwatch:PutMetricData` on the scheduler task role and each remote task role.

---

## Task Lifecycle

Every task flows through a finite set of states in `scheduler_tasks.status`:

```mermaid
stateDiagram-v2
    [*] --> PENDING: Task created<br/>(INSERT scheduler_tasks)

    PENDING --> LEASED: Worker leases task<br/>SELECT FOR UPDATE SKIP LOCKED

    LEASED --> PROCESSING: Executor starts work<br/>(sets idempotency_key, started_at)

    PROCESSING --> SUCCEEDED: Handler returns (no reschedule)
    PROCESSING --> PENDING: Handler returns with rescheduleIn/rescheduleAt<br/>OR retryable error (increment counters)
    PROCESSING --> FAILED: maxFailures reached<br/>OR ValidationError (permanent)

    LEASED --> PENDING: Lease expired<br/>(recoverExpiredLeases, every 60s)
    PROCESSING --> PENDING: Lease expired<br/>(worker crashed mid-execution)

    PENDING --> CANCELLED: Manual cancellation
    LEASED --> CANCELLED: Manual cancellation

    SUCCEEDED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
```

State meanings:

- **`PENDING`** — task is waiting to be leased. The primary index `(status, priority, schedule_at)` orders pending tasks by priority descending, then `schedule_at` ascending.
- **`LEASED`** — a worker has leased the task but has not yet started executing it. This state is normally very short-lived (milliseconds between lease acquisition and `PROCESSING` transition). For remote tasks, it lasts longer — from the moment the scheduler leases the task until the Fargate container picks it up.
- **`PROCESSING`** — the handler (or remote container) is actively working on the task. Lease renewal runs continuously in this state.
- **`SUCCEEDED`** — terminal success state. `completed_at` is set. The task will not run again unless manually reset.
- **`FAILED`** — terminal failure state. Reached when `failures >= maxFailures` or on a `ValidationError`. `last_error` holds the serialized error. Manual intervention required to redrive.
- **`CANCELLED`** — manual cancellation (not emitted by the executor itself; set via DB update or admin API).

Rescheduling reuses the `PENDING` state — when a controller returns `rescheduleIn`, the executor increments `schedule_at`, resets both counters, clears `idempotency_key`, and transitions back to `PENDING`. The task will be picked up again when `schedule_at <= NOW()`.

**Idempotency key:** When a controller implements `getIdempotencyKey(input)`, the executor sets the `idempotency_key` column (which has a `UNIQUE` constraint) at `PROCESSING` time. This prevents duplicate concurrent execution of the same logical work unit — if two tasks would produce the same key, the second `UPDATE` fails with a unique constraint violation and the executor skips execution. The key is cleared on reschedule so the next run can set it again.

---

## Polling and Execution Flow

The core per-task flow, from the worker's poll loop to the completion of a task:

```mermaid
sequenceDiagram
    participant Worker as SchedulerWorker
    participant Leaser as TaskLeaser
    participant PG as PostgreSQL
    participant Exec as TaskExecutor
    participant Renewer as LeaseRenewer
    participant Ctrl as TaskController

    loop Every pollIntervalMs (5s default)
        Worker->>Leaser: leaseTask(workerId, taskTypes, leaseDurationMs)
        Leaser->>PG: BEGIN, then SELECT FOR UPDATE SKIP LOCKED LIMIT 1
        alt Task available
            PG-->>Leaser: task row
            Leaser->>PG: UPDATE status=LEASED, leased_by, leased_until,<br/>total_executions += 1 WHERE id = ?
            PG-->>Leaser: OK
            Leaser->>PG: COMMIT
            Leaser-->>Worker: task
            Worker->>Exec: execute(task) async, tracked in activeTasks

            Exec->>PG: UPDATE status=PROCESSING,<br/>started_at=NOW, idempotency_key=...
            Exec->>Renewer: startRenewal(taskId, leaseDurationMs)
            Note over Renewer: setInterval @ 50% of leaseDuration

            Exec->>Ctrl: execute(input, task)
            alt Success
                Ctrl-->>Exec: TaskResult
                Exec->>Renewer: stopRenewal(taskId)
                Note over Exec,PG: If TaskResult has rescheduleIn/rescheduleAt:<br/>UPDATE status=PENDING, schedule_at=..., reset counters<br/>Otherwise: UPDATE status=SUCCEEDED, completed_at=NOW
                Exec->>PG: UPDATE final state
            else Retryable error (failures < maxFailures)
                Ctrl-->>Exec: throw Error
                Exec->>Renewer: stopRenewal(taskId)
                Exec->>PG: UPDATE status=PENDING, failures += 1,<br/>schedule_at = NOW + backoff, last_error=...
            else Max failures reached or ValidationError
                Ctrl-->>Exec: throw Error
                Exec->>Renewer: stopRenewal(taskId)
                Exec->>PG: UPDATE status=FAILED, last_error=...
            end
        else No task
            PG-->>Leaser: empty
            Leaser->>PG: COMMIT
            Leaser-->>Worker: null
        end
    end
```

Key invariants:

1. **Exactly-one execution per lease.** `FOR UPDATE SKIP LOCKED` ensures that two workers polling the same database cannot lease the same task concurrently.
2. **`total_executions` increments on every lease.** Including leases that will ultimately fail with a non-counting error (e.g., `CircuitBreakerOpenError`). This counter drives backoff calculation.
3. **`failures` increments only on "real" errors.** Errors that do not count as failures (circuit breaker open, rate limited, transient outage) leave `failures` untouched — the task retries without consuming the retry budget.
4. **Lease renewal is idempotent.** `LeaseRenewer.renewLease()` uses `updateMany` with `WHERE status IN ('LEASED', 'PROCESSING')` — if the task has already completed, the update is a no-op.

---

## Retry System

The scheduler uses a **dual-counter retry system**:

| Counter           | Purpose                                                | Increments when                                                               |
| ----------------- | ------------------------------------------------------ | ----------------------------------------------------------------------------- |
| `failures`        | Drives the terminal-failure threshold (`maxFailures`). | A "real" error is thrown — one whose `shouldCountAsFailure()` returns `true`. |
| `totalExecutions` | Drives exponential backoff calculation.                | Every lease, unconditionally. Always `>= failures`.                           |

When `failures >= maxFailures`, the task transitions to `FAILED` and will not be retried automatically.

### Why two counters?

Consider an external API that goes down for a day. A naïve single-counter design would exhaust `maxFailures` within minutes (each retry counts as a failure), and the task would land in `FAILED` with a recoverable upstream condition. With the dual-counter design, the circuit breaker opens, throws `CircuitBreakerOpenError`, and that error's `shouldCountAsFailure()` returns `false` — `failures` stays flat, `totalExecutions` keeps growing, and the task retries with progressively larger backoffs until the upstream recovers.

### Example Timeline

External API is down. Controller has `maxFailures = 10`:

```
T=0s:     execute → API timeout           → failures=1,  totalExecutions=1,  backoff=5s
T=5s:     execute → API timeout           → failures=2,  totalExecutions=2,  backoff=10s
T=15s:    execute → API timeout           → CircuitBreaker opens
T=15s:    execute → CircuitBreakerOpen    → failures=2,  totalExecutions=3,  backoff=5min
T=5m15s:  execute → CircuitBreakerOpen    → failures=2,  totalExecutions=4,  backoff=~8min
T=13m:    execute → CircuitBreaker probes → API still down → CircuitBreakerOpen
...
T=4h:     execute → API back up           → success      → task SUCCEEDED with failures=2
```

The task survives a multi-hour outage without hitting `maxFailures`. Contrast with the single-counter design where the task would have been in `FAILED` within the first minute.

### RetryableError Interface

Errors that want to customize retry behavior implement `RetryableError`:

```typescript
export interface RetryableError extends Error {
  /** If false, failures counter is NOT incremented for this attempt. */
  shouldCountAsFailure(currentFailures: number): boolean;

  /** Backoff delay in ms for the next attempt. */
  getRetryDelayMs(totalExecutions: number): number;

  /** Optionally transform the input before retry (e.g., reduce page size). */
  getNextInput?(currentInput: unknown): unknown;
}
```

The framework ships with five canonical implementations:

| Error class                    | `shouldCountAsFailure`           | Backoff strategy                                                  |
| ------------------------------ | -------------------------------- | ----------------------------------------------------------------- |
| `CircuitBreakerOpenError`      | Always `false`                   | Progressive: 5 min → 30 min + 10% jitter                          |
| `RateLimitError`               | Always `false`                   | Fixed delay from `retryAfterMs`; `getNextInput` halves batch size |
| `TemporaryOutageError`         | Always `false`                   | Fixed `estimatedRecoveryMs` (default 5 min) + 10% jitter          |
| `TransientNetworkError`        | `false` for first 3, then `true` | Exponential: 1s base, 1 min max + 10% jitter                      |
| `ConnectionPoolExhaustedError` | Always `false`                   | Exponential: 1s base, 10s max + jitter                            |

For standard (non-`RetryableError`) exceptions, the executor applies default exponential backoff: 5s base, 5 min max, and always counts as a failure.

---

## Circuit Breaker

The `CircuitBreaker` class (`packages/scheduler/src/core/circuitBreaker.ts`) protects external dependencies from cascading failures. Controllers that call external services instantiate a circuit breaker and wrap calls with `breaker.execute(fn)`.

```mermaid
stateDiagram-v2
    [*] --> CLOSED

    CLOSED --> OPEN: consecutive failures >= failureThreshold
    OPEN --> HALF_OPEN: resetTimeoutMs elapsed
    HALF_OPEN --> CLOSED: halfOpenMaxAttempts consecutive successes
    HALF_OPEN --> OPEN: any failure

    note right of CLOSED
        Normal operation.
        All calls pass through.
    end note

    note right of OPEN
        Fail fast.
        Calls throw CircuitBreakerOpenError
        without invoking the dependency.
    end note

    note right of HALF_OPEN
        Probe state.
        Limited calls pass through to
        test dependency recovery.
    end note
```

Configuration (per breaker instance, owned by the controller):

```typescript
new CircuitBreaker('acc-api', logger, {
  failureThreshold: 5, // Open after 5 consecutive failures
  resetTimeoutMs: 60_000, // Try recovery after 1 minute
  halfOpenMaxAttempts: 3, // Need 3 successes to fully close
});
```

When the breaker is OPEN, `breaker.execute()` throws `CircuitBreakerOpenError` — the scheduler's retry system sees a non-counting error and reschedules with progressive backoff (5 min → 30 min). The task survives the outage; the circuit breaker and retry system cooperate to stretch retry intervals until the dependency returns.

---

## Lease Management

A **lease** is a time-bounded claim on a task. When a worker leases a task, it sets `leased_until` to a future timestamp (e.g., 60 seconds from now). As long as `leased_until` is in the future, the task belongs to that worker — no other worker will touch it.

The **LeaseRenewer** extends `leased_until` periodically while the handler is running. This is necessary because some tasks run longer than the initial lease duration. Without renewal, a long-running task's lease would expire mid-execution, and the recovery mechanism would reset it to `PENDING` — causing duplicate execution.

If a worker crashes, its renewer dies with it. The `leased_until` timestamp stops advancing, eventually falls behind `NOW()`, and the **recovery** mechanism resets the task to `PENDING`. This is the crash-safety guarantee: no explicit cleanup code is needed — time itself releases the lease.

### Acquisition — `SELECT FOR UPDATE SKIP LOCKED`

`TaskLeaser.leaseTask()` executes this (simplified) SQL:

```sql
BEGIN;

SELECT id, task_type, input, lease_duration_ms, failures, total_executions
FROM scheduler_tasks
WHERE status = 'PENDING'
  AND schedule_at <= NOW()
  AND failures < max_failures
  AND (? IS NULL OR task_type = ANY(?))  -- optional taskTypes filter
ORDER BY priority DESC, schedule_at ASC
LIMIT 1
FOR UPDATE SKIP LOCKED;

-- If a row was returned:
UPDATE scheduler_tasks
SET status = 'LEASED',
    leased_by = ?,
    leased_until = NOW() + (? * INTERVAL '1 ms'),
    total_executions = total_executions + 1
WHERE id = ?;

COMMIT;
```

`FOR UPDATE SKIP LOCKED` is the critical primitive: any number of worker processes can run this query against the same database concurrently, and each one will get a different task (or none). No external coordinator needed.

### Renewal

Once a task is leased and execution starts, `LeaseRenewer.startRenewal(taskId, leaseDurationMs)` sets up a `setInterval` that fires every `leaseDurationMs * 0.5` and updates `leased_until`:

```typescript
await prisma.schedulerTask.updateMany({
  where: { id: taskId, status: { in: ['LEASED', 'PROCESSING'] } },
  data: { leasedUntil: new Date(Date.now() + leaseDurationMs) },
});
```

Using `updateMany` with a status filter makes the update a no-op if the task has already transitioned to `SUCCEEDED` / `FAILED` — there is no race between renewal and completion.

### Recovery — `recoverExpiredLeases`

`SchedulerWorker` runs `leaser.recoverExpiredLeases()` every 60 seconds (and once at startup):

```sql
UPDATE scheduler_tasks
SET status = 'PENDING',
    leased_by = NULL,
    leased_until = NULL
WHERE status IN ('LEASED', 'PROCESSING')
  AND leased_until < NOW();
```

If a worker crashes mid-execution, its `LeaseRenewer` timers are gone with the process. The next `leased_until` renewal never happens. Within at most one minute (recovery interval) plus the remaining lease time, the task is reset to `PENDING` and will be picked up by any worker.

**The 60-second recovery cadence is the dominant recovery-time cost.** The tradeoff — more frequent recovery means more database load when nothing is broken. 60 seconds is a reasonable compromise at current volume.

---

## Remote Task Execution (Fargate)

This is the new capability being added in this design iteration. It allows a task controller to opt into running in an isolated Fargate container rather than in-process in the shared scheduler worker.

### Motivation

The shared scheduler worker is a good fit for the vast majority of tasks — small CPU/memory footprint, predictable runtime, no special runtime dependencies. But some tasks don't fit:

| Concern                          | Example                                                                                    | Why shared worker is inadequate                                                                                                          |
| -------------------------------- | ------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| **Resource isolation**           | A task that loads a large PDF dataset into memory                                          | A single in-process OOM crashes the worker, abandoning every other active task; all colocated tasks pay the shared-worker memory budget. |
| **Dedicated runtime / binaries** | An agentic task with MCP server child processes, native binaries, or non-Node dependencies | Installing Python, Chromium, etc. in the scheduler's monorepo image bloats every scheduler deployment and increases surface area.        |
| **CPU-bound bursts**             | PDF rendering, image processing                                                            | A sustained CPU burn starves the scheduler's poll loop and lease renewals; lease expiry recovery fires and re-leases the work.           |
| **Predictable scaling**          | Tasks whose peak-time volume is very different from steady state                           | Scaling the shared worker to handle the peak wastes budget during the trough.                                                            |

The answer is **per-task-type Fargate task definitions** — each isolated task type gets its own Fargate task definition (sized in CDK), and the scheduler launches a short-lived container on demand when a task of that type is leased.

### Orchestrator Pattern

The scheduler worker remains the orchestrator. It leases the task from PostgreSQL exactly as it does for local tasks. The difference comes at dispatch time:

- **Local controller** — the executor invokes `controller.execute(input, task)` in-process.
- **Remote controller** (`controller.remote` is set) — the executor calls `FargateTaskLauncher.launch(task, controller.remote)` and **returns immediately**. The lease is handed off to the Fargate container, which will pick up the task from the database, self-renew the lease, execute the same controller code, write results back to PostgreSQL, and exit.

```mermaid
flowchart TD
    START([SchedulerWorker leases task]) --> LOOKUP[registry.get taskType]
    LOOKUP --> CHECK{controller.remote set?}
    CHECK -->|No| LOCAL[Execute in-process:<br/>controller.execute]
    CHECK -->|Yes| HANDOFF[FargateTaskLauncher.launch]
    HANDOFF --> RUNTASK[ecs.runTask with<br/>SCHEDULER_TASK_ID env var]
    RUNTASK --> REMOTE_DONE[Handoff complete.<br/>Remote slot occupied.<br/>Monitoring DB row every 30s<br/>until task leaves LEASED/PROCESSING.]
    LOCAL --> LOCAL_DONE[Task complete.<br/>Local slot freed.]
    LOCAL_DONE --> NEXT([Next poll cycle])
    REMOTE_DONE --> NEXT

    style HANDOFF fill:#f0f8ff,stroke:#4a90e2
    style RUNTASK fill:#f0f8ff,stroke:#4a90e2
    style REMOTE_DONE fill:#f0f8ff,stroke:#4a90e2
```

For detailed boot sequence diagrams showing all components, see [Scheduler Service v2 — Visual Guide](./scheduler-v2-visual-guide.md) (diagrams 3-4: Local Execution Flow and Remote Execution Flow).

After `ecs.runTask` returns, the executor returns a monitoring promise that polls the task's DB row every 30 seconds — see [`waitForTaskCompletion` in TaskExecutor Integration](#taskexecutor-integration) for the full implementation.

### TaskController.remote

A controller declares itself remote-eligible by setting the `remote` field:

```typescript
export class HeavyReportController implements TaskController<HeavyReportInput> {
  readonly taskType = 'HEAVY_REPORT';
  readonly defaultLeaseDurationMs = 30 * 60_000; // 30 minutes
  readonly defaultMaxAttempts = 3;

  /** This task runs in its own Fargate container. */
  readonly remote: RemoteExecutionConfig = {
    taskDefinition: 'mosaic-scheduler-remote-heavy-report',
    // cluster defaults to the shared Mosaic ECS cluster
  };

  constructor(
    private readonly prisma: PrismaClient,
    private readonly logger: Logger
  ) {}

  async execute(input: HeavyReportInput): Promise<TaskResult> {
    // Exactly the same handler code that would run locally.
    // The scheduler worker never actually invokes this method —
    // the remote runner inside the Fargate container does.
    return this.doHeavyWork(input);
  }

  private async doHeavyWork(input: HeavyReportInput): Promise<TaskResult> {
    // ... heavy lifting ...
    return { rescheduleIn: 24 * 3600 * 1000 };
  }
}
```

**CDK owns resource configuration.** The controller references the task definition by family name. The CPU, memory, networking, IAM role, and container image are all configured in CDK (`GlobalRealty-MosaicCDK/lib/stacks/EcsStack.ts`). This keeps the controller's concern narrow: what is the task _type_, not what hardware it runs on.

### Fargate Container Lifecycle

End-to-end sequence for a single remote task:

```mermaid
sequenceDiagram
    participant Worker as SchedulerWorker (ECS Service)
    participant Leaser as TaskLeaser
    participant PG as PostgreSQL
    participant Launcher as FargateTaskLauncher
    participant ECSApi as ECS API
    participant Fargate as Fargate Task<br/>(remote-runner)
    participant Renewer as Fargate-side LeaseRenewer
    participant Ctrl as Controller

    Worker->>Leaser: leaseTask()
    Leaser->>PG: SELECT ... FOR UPDATE SKIP LOCKED<br/>UPDATE status='LEASED', leased_by='scheduler-1', leased_until=NOW()+30min
    PG-->>Leaser: leased task
    Leaser-->>Worker: task (taskType=HEAVY_REPORT)

    Worker->>Worker: registry.get(HEAVY_REPORT) → controller
    Note over Worker: controller.remote is set → delegate to launcher

    Worker->>Launcher: launch(task, controller.remote)
    Launcher->>ECSApi: runTask(<br/>  taskDefinition: 'mosaic-scheduler-remote-heavy-report',<br/>  overrides.environment: { SCHEDULER_TASK_ID: task.id }<br/>)
    ECSApi-->>Launcher: task ARN
    Launcher-->>Worker: OK
    Note over Worker: Remote slot occupied.<br/>Monitoring promise polls task row every 30s.<br/>Scheduler continues polling for other tasks.

    ECSApi->>Fargate: Spawn container from monolithic image<br/>CMD: node remote-runner.js
    Fargate->>Fargate: Parse SCHEDULER_TASK_ID, DATABASE_URL
    Fargate->>PG: SELECT * FROM scheduler_tasks WHERE id=?

    Note over Fargate: Validation:<br/>- status must be LEASED or PROCESSING<br/>- leased_until must be > NOW()<br/>If not, exit 0 (task no longer ours)

    Fargate->>PG: UPDATE status='PROCESSING', started_at=NOW(),<br/>idempotency_key=...
    Fargate->>Renewer: startRenewal(taskId, leaseDurationMs)
    Note over Renewer: Fargate self-renews every leaseDurationMs/2

    Fargate->>Ctrl: controller.execute(input, task)
    Ctrl-->>Fargate: TaskResult (or throw)

    Fargate->>Renewer: stopRenewal(taskId)

    alt Success
        Fargate->>PG: UPDATE status='SUCCEEDED', completed_at=NOW()
    else Reschedule
        Fargate->>PG: UPDATE status='PENDING', schedule_at=..., reset counters
    else Retryable error
        Fargate->>PG: UPDATE status='PENDING', failures += 1, last_error=...
    else Max failures / ValidationError
        Fargate->>PG: UPDATE status='FAILED', last_error=...
    end

    Fargate->>Fargate: Disconnect from DB, exit 0
```

### Lease Management for Remote Tasks

**Decision: the Fargate container owns its own lease.** (Option A — Fargate self-renews.)

After the scheduler launches the Fargate task, it hands off responsibility entirely. The Fargate container is responsible for:

1. Picking up the task by ID from the database
2. Validating that it still holds the lease (`leased_until > NOW()`, status in `LEASED`/`PROCESSING`)
3. Transitioning `LEASED` → `PROCESSING`
4. Starting its own `LeaseRenewer` instance
5. Executing the controller
6. Writing the final state (`SUCCEEDED`, `PENDING`, `FAILED`)
7. Stopping lease renewal and exiting cleanly

The scheduler worker has **no ongoing relationship** with the Fargate task after `runTask` returns. No polling `describeTasks`, no waiting, no coordinating.

### Crash Recovery

Because the Fargate container owns its own lease, a container crash is indistinguishable (from the system's perspective) from a shared-worker crash mid-execution. The existing lease recovery mechanism handles it:

```mermaid
sequenceDiagram
    participant Scheduler as SchedulerWorker
    participant PG as PostgreSQL
    participant Launcher as FargateTaskLauncher
    participant Fargate as Fargate Task<br/>(first attempt)
    participant Recovery as recoverExpiredLeases<br/>(every 60s)
    participant Fargate2 as Fargate Task<br/>(second attempt)

    Scheduler->>PG: Lease task, status=LEASED,<br/>leased_until=T+30min
    Scheduler->>Launcher: launch()
    Launcher->>Fargate: runTask()
    Fargate->>PG: status=PROCESSING, renewals ongoing

    Note over Fargate: 💥 OOM / spot termination<br/>at T+10min

    Note over PG: Renewals stop.<br/>leased_until stops advancing.<br/>Task remains in PROCESSING until<br/>leased_until elapses.

    Recovery->>PG: UPDATE status='PENDING'<br/>WHERE status IN (LEASED, PROCESSING)<br/>AND leased_until < NOW()
    Note over PG: At most 30min + 60s after crash,<br/>task is back in PENDING with<br/>failures unchanged, totalExecutions=1.

    Scheduler->>PG: Next poll cycle leases the task again.<br/>totalExecutions = 2.
    Scheduler->>Launcher: launch()
    Launcher->>Fargate2: runTask()
    Fargate2->>PG: status=PROCESSING, execute again
    Note over Fargate2: Handler is idempotent →<br/>duplicate work is safe.
```

**Important:** `failures` is NOT automatically incremented by lease recovery. From the scheduler's perspective, an abandoned lease is "task did not finish" — which is distinct from "task threw an error that should count as a failure." The next run starts fresh and, if the handler throws on this attempt, _that_ error counts.

If every Fargate run crashes before writing any result — a genuinely broken state — the task will eventually hit `maxFailures` only if later attempts actually throw. For pure crash-loops where the process never even gets to throw, the safety valve is operator observability (alarm on repeated lease expiries for the same task ID) rather than the `failures` counter. This is acceptable; lease expiry should be a rare event.

The worst-case recovery time is **lease duration + 60s**. For short-lived remote tasks, set shorter lease durations; for long-running ones, accept the larger recovery window as the cost of the lease giving the task room to breathe.

### The Remote Runner Entry Point

The remote runner (`apps/scheduler/src/remote-runner.ts`) is a thin ~60-line entry point — the Fargate container's `CMD`. It boots a `PrismaClient`, calls `registerAllControllers`, constructs a `TaskExecutor` with `skipRemoteDispatch: true`, fetches the task by `SCHEDULER_TASK_ID`, validates the lease, and delegates to `executor.execute()`.

**Two entry points, same class, different wiring:**

The scheduler worker (`index.ts`) and the remote runner (`remote-runner.ts`) both construct a `TaskExecutor` from the same class, but with different constructor arguments. This is how the system knows whether to dispatch remotely or execute locally:

|                      | `index.ts` (scheduler worker)           | `remote-runner.ts` (Fargate container) |
| -------------------- | --------------------------------------- | -------------------------------------- |
| `launcher`           | `new FargateTaskLauncher(...)`          | `null` — no further dispatch needed    |
| `skipRemoteDispatch` | `false` — can launch Fargate containers | `true` — always execute in-process     |
| Lifecycle            | Long-lived poll loop, many tasks        | Single task, then `process.exit(0)`    |

When `TaskExecutor.execute()` runs inside the Fargate container, it sees `controller.remote` is set (the controller still declares itself remote-eligible), but `skipRemoteDispatch` is `true` — so it falls through to `executeLocal()` and runs the handler in-process. This is how the same controller code runs in both contexts without infinite loops.

The flag is set at construction time, not detected from the environment. This keeps the `packages/scheduler` library pure (no env var coupling) and makes both modes trivially testable.

See [Scheduler Service v2 — Visual Guide](./scheduler-v2-visual-guide.md) for sequence diagrams of both boot processes (diagrams 3-4).

### FargateTaskLauncher

A new class in `packages/scheduler`:

```typescript
// packages/scheduler/src/execution/fargateTaskLauncher.ts
import { ECSClient, RunTaskCommand } from '@aws-sdk/client-ecs';
import type { Logger } from '@amzn/global-realty-mosaic-shared-utils';
import type { SchedulerTask } from '@amzn/global-realty-mosaic-prisma-client';
import type { RemoteExecutionConfig } from '../core/types';

export interface FargateLauncherConfig {
  /** Default ECS cluster if controller does not override. */
  defaultCluster: string;
  /** VPC subnets (private, with egress). */
  subnets: string[];
  /** Security groups for remote tasks. */
  securityGroups: string[];
}

export class FargateTaskLauncher {
  private readonly ecs: ECSClient;

  constructor(
    private readonly config: FargateLauncherConfig,
    private readonly logger: Logger
  ) {
    this.ecs = new ECSClient({});
  }

  async launch(task: SchedulerTask, remote: RemoteExecutionConfig): Promise<void> {
    const cluster = remote.cluster ?? this.config.defaultCluster;

    const command = new RunTaskCommand({
      cluster,
      taskDefinition: remote.taskDefinition,
      launchType: 'FARGATE',
      count: 1,
      // startedBy makes the task findable/filterable in the ECS console.
      // ECS limit: 36 chars. "sc:" (3) + UUID without hyphens (32) = 35. Safe.
      startedBy: `sc:${task.id.replace(/-/g, '')}`,
      tags: [
        { key: 'schedulerTaskId', value: task.id },
        { key: 'taskType', value: task.taskType },
      ],
      overrides: {
        containerOverrides: [
          {
            // Name must match the container name in the task definition.
            // Convention: the primary container is named `runner`.
            name: 'runner',
            environment: [
              { name: 'SCHEDULER_TASK_ID', value: task.id },
              { name: 'SCHEDULER_TASK_TYPE', value: task.taskType },
            ],
          },
        ],
      },
      networkConfiguration: {
        awsvpcConfiguration: {
          subnets: this.config.subnets,
          securityGroups: this.config.securityGroups,
          assignPublicIp: 'DISABLED',
        },
      },
    });

    const response = await this.ecs.send(command);

    if (response.failures && response.failures.length > 0) {
      throw new Error(`Failed to launch Fargate task: ${JSON.stringify(response.failures)}`);
    }

    this.logger.info('Launched Fargate task', {
      schedulerTaskId: task.id,
      taskType: task.taskType,
      taskDefinition: remote.taskDefinition,
      ecsTaskArn: response.tasks?.[0]?.taskArn,
    });
  }
}
```

### TaskExecutor Integration

`TaskExecutor` is the only component that needs a logic change beyond wiring. Pseudo-code for the delta:

```typescript
async execute(task: SchedulerTask): Promise<void> {
  const controller = this.registry.get(task.taskType);
  if (!controller) throw new TaskTypeNotFoundError(task.taskType);

  // Remote dispatch path. Only the scheduler worker takes this path;
  // the remote runner constructs TaskExecutor with skipRemoteDispatch=true.
  if (controller.remote && !this.options.skipRemoteDispatch) {
    if (!this.launcher) {
      throw new Error(
        `Controller ${task.taskType} requires remote execution but no ` +
        `FargateTaskLauncher is configured`,
      );
    }

    // Launch the Fargate container. Task stays in LEASED status — the
    // container will transition to PROCESSING once it picks up the task.
    await this.launcher.launch(task, controller.remote);
    await this.metrics.recordRemoteLaunch(task.taskType, true);

    // Return a monitoring promise. The SchedulerWorker adds this to
    // activeRemoteTasks so the task counts against maxConcurrentRemoteTasks.
    // The promise resolves when the DB row leaves LEASED/PROCESSING —
    // meaning the Fargate container completed, failed, or crashed and
    // was recovered by recoverExpiredLeases.
    return this.waitForTaskCompletion(task.id, task.leaseDurationMs * 3);
  }

  // Local execution path (unchanged)
  await this.executeLocal(task, controller);
}

/**
 * Lightweight DB poll that resolves when a task is no longer in-flight.
 *
 * Called only from the remote dispatch path. The promise occupies a slot
 * in the worker's activeRemoteTasks set. Cost: one primary-key SELECT
 * every 30 seconds per tracked remote task — microsecond-level query.
 *
 * The scheduler does NOT call ECS APIs to monitor the container.
 * The database row is the sole coordination point.
 *
 * Safety cap: if the monitoring duration exceeds maxMonitoringMs
 * (default: 3x the task's lease duration), the promise resolves
 * regardless — freeing the remote slot. The task itself is unaffected;
 * it continues running in Fargate with its own lease renewer. If it
 * later fails or hangs, normal lease-expiry recovery handles it.
 * The cap prevents a hung-but-lease-renewing task from permanently
 * occupying a concurrency slot.
 */
private async waitForTaskCompletion(
  taskId: string,
  maxMonitoringMs: number,
): Promise<void> {
  const pollIntervalMs = 30_000;
  const deadline = Date.now() + maxMonitoringMs;
  while (Date.now() < deadline) {
    await this.sleep(pollIntervalMs);
    const task = await this.prisma.schedulerTask.findUnique({
      where: { id: taskId },
      select: { status: true },
    });
    // Task deleted, succeeded, failed, cancelled, or recovered back to PENDING
    if (!task || !['LEASED', 'PROCESSING'].includes(task.status)) {
      return;
    }
  }
  // Safety cap reached. Free the slot. The task continues independently.
  this.logger.warn('Remote task monitoring timed out, freeing slot', {
    taskId,
    maxMonitoringMs,
  });
}

private sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
```

`skipRemoteDispatch` is set to `true` when constructing the `TaskExecutor` used by the remote runner. In the shared scheduler worker, it is `false`.

**Note on graceful shutdown:** when the scheduler receives SIGTERM, the remote monitoring promises in `activeRemoteTasks` are abandoned — the worker does not wait for them to resolve. This is safe because the Fargate containers are fully independent processes with their own DB connections and lease renewers. The monitoring promise is purely for concurrency accounting, not for correctness.

### Why Option A (Fargate self-renews) over alternatives

Three alternatives were considered for lease management:

| Option                                  | Who renews the lease                                            | Pros                                                                                                                                                   | Cons                                                                                                                                                                |
| --------------------------------------- | --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **A: Fargate self-renews (selected)**   | The Fargate container                                           | Simple. No coordination between scheduler and Fargate. Recovery reuses existing lease-expiry mechanism. Scheduler stays stateless w.r.t. remote tasks. | Crash recovery latency ≈ lease duration + 60s.                                                                                                                      |
| B: Scheduler monitors + renews          | The scheduler worker that launched the task                     | Faster crash detection (scheduler polls `ecs.describeTasks`).                                                                                          | Scheduler must persist ECS task ARN to survive its own restart. Adds a new background polling responsibility. Scheduler restart breaks the monitoring relationship. |
| C: Hybrid (self-renew + reconciliation) | Fargate self-renews; scheduler does periodic ECS reconciliation | Faster recovery without per-task scheduler state.                                                                                                      | More moving parts. Two code paths that can disagree.                                                                                                                |

**Option A wins on simplicity.** The existing `recoverExpiredLeases` already handles every crash mode — container OOM, spot termination, scheduler crashing between `runTask` and lease expiry, Fargate task being killed from outside. No new failure modes are introduced. The only cost is slower crash recovery, which for correctly-built idempotent handlers is a latency cost, not a correctness cost.

If recovery latency becomes measurably painful, Option C is an additive enhancement: a reconciliation task in the scheduler can enumerate recently-stopped Fargate tasks (`ecs.listTasks` with `desiredStatus: STOPPED` and `startedBy: sc:*`) and proactively reset leases on their `schedulerTaskId` tags. No API changes, no data model changes — a pure optimization.

### Concurrency Control

The scheduler maintains **separate concurrency caps** for local and remote tasks:

| Config                                  | Default | What it limits                                                                                                                 |
| --------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `SCHEDULER_MAX_CONCURRENT_TASKS`        | 5       | Max in-process local task executions on this worker. These consume the scheduler's CPU and memory.                             |
| `SCHEDULER_MAX_CONCURRENT_REMOTE_TASKS` | 10      | Max remote tasks this worker is tracking (launched but not yet finished). These consume only a lightweight DB polling promise. |

Why separate caps: local tasks are CPU/memory-bound on the scheduler process — a tight limit protects the worker from overload. Remote tasks run in their own Fargate containers; the scheduler's only cost per remote task is one primary-key `SELECT` every 30 seconds. A higher cap is appropriate without risking scheduler stability.

#### Two-Query Poll Loop

At startup, the scheduler partitions task types into two lists by scanning the registry:

```typescript
const localTaskTypes: string[] = [];
const remoteTaskTypes: string[] = [];

for (const controller of registry.getAll()) {
  if (controller.remote) {
    remoteTaskTypes.push(controller.taskType);
  } else {
    localTaskTypes.push(controller.taskType);
  }
}
```

Each poll cycle makes up to two separate `leaseTask` calls, each gated by its respective cap:

```typescript
// In SchedulerWorker.pollAndExecute():

// 1. Try to lease a local task (if capacity available)
if (this.activeLocalTasks.size < this.config.maxConcurrentTasks) {
  const { task } = await this.leaser.leaseTask({
    workerId: this.config.workerId,
    taskTypes: this.localTaskTypes,
    leaseDurationMs: this.config.defaultLeaseDurationMs,
  });
  if (task) {
    const promise = this.executor.execute(task);
    this.activeLocalTasks.add(promise);
    promise.finally(() => this.activeLocalTasks.delete(promise));
  }
}

// 2. Try to lease a remote task (if capacity available)
if (this.activeRemoteTasks.size < this.config.maxConcurrentRemoteTasks) {
  const { task } = await this.leaser.leaseTask({
    workerId: this.config.workerId,
    taskTypes: this.remoteTaskTypes,
    leaseDurationMs: this.config.defaultLeaseDurationMs,
  });
  if (task) {
    // executor.execute() returns a monitoring promise for remote tasks
    // (see waitForTaskCompletion in TaskExecutor Integration above)
    const promise = this.executor.execute(task);
    this.activeRemoteTasks.add(promise);
    promise.finally(() => this.activeRemoteTasks.delete(promise));
  }
}
```

**Why two queries instead of one?** A single query would grab the highest-priority pending task regardless of type. If the local cap is full but the remote cap has room, the scheduler might lease a local task it can't run — then it would have to release the lease (wasted DB round trip, blocks lower-priority remote tasks). Two targeted queries avoid this entirely: each query only grabs tasks it can actually execute.

The `taskTypes` filter parameter already exists on `TaskLeaser.leaseTask()` — no new database query infrastructure is needed.

**Throughput note:** with a 5-second poll interval, the scheduler leases at most 2 tasks per cycle (one local, one remote). Filling all slots from empty takes ~25 seconds for 5 local + 10 remote slots. At current task volumes this is acceptable. If throughput becomes a bottleneck, the `leaseTask` query can be changed from `LIMIT 1` to `LIMIT N` (where N = remaining capacity for that task category), leasing a batch of tasks per query. This is a pure optimization — no architectural change needed.

#### Graceful Shutdown and Remote Monitoring Promises

On SIGTERM:

1. The scheduler stops the poll loop (no new leases).
2. It waits for `activeLocalTasks` to drain (up to `shutdownTimeoutMs`, typically 30s) — these are real in-process work.
3. It **abandons** `activeRemoteTasks` monitoring promises without waiting — these are not real work, just DB polling timers. The Fargate containers are fully independent and will complete on their own.
4. It disconnects from the database and exits.

Remote tasks are unaffected by a scheduler restart. Their `LeaseRenewer` (running inside the Fargate container) keeps the lease alive. When the new scheduler instance starts up, it will re-discover in-flight remote tasks naturally — they won't show up as `PENDING` (because their status is `PROCESSING`), and they don't need a new monitoring promise (the concurrency cap only prevents over-launching; it's conservative, not a correctness requirement).

## Task Controllers

### Registered Controllers (Current)

| Controller                    | `taskType`            | Lease | `maxFailures` | Schedule       | Remote? |
| ----------------------------- | --------------------- | ----- | ------------- | -------------- | ------- |
| `SyncExternalDataController`  | `SYNC_EXTERNAL_DATA`  | 5 min | 10            | Every 1 hour   | No      |
| `SyncStandardsController`     | `SYNC_STANDARDS`      | 2 min | 5             | Every 5 min    | No      |
| `CleanupOldRecordsController` | `CLEANUP_OLD_RECORDS` | 1 min | 3             | Every 24 hours | No      |

> **Note:** The previous `CleanupMetricsController` and `AggregateMetricsController` are removed in this design. Their sole purpose was maintaining the `scheduler_metrics` and `scheduler_metric_daily` tables, which no longer exist — CloudWatch handles retention and aggregation natively.

> `CleanupOldRecordsController` handles retention of terminal-state rows: it deletes `SUCCEEDED`, `FAILED`, and `CANCELLED` tasks older than 30 days, processing in batches of 1000. This prevents unbounded growth of the `scheduler_tasks` table.

### Creating a Local Controller

```typescript
import type { TaskController, TaskResult } from '@amzn/global-realty-mosaic-scheduler';
import type { PrismaClient } from '@amzn/global-realty-mosaic-prisma-client';
import type { Logger } from '@amzn/global-realty-mosaic-shared-utils';

interface MyTaskInput {
  userId: string;
  action: string;
}

export class MyTaskController implements TaskController<MyTaskInput> {
  readonly taskType = 'MY_TASK';
  readonly defaultLeaseDurationMs = 120_000;
  readonly defaultMaxAttempts = 3;

  constructor(
    private readonly prisma: PrismaClient,
    private readonly logger: Logger
  ) {}

  async execute(input: MyTaskInput): Promise<TaskResult> {
    this.logger.info('Executing my task', { userId: input.userId });
    await this.doWork(input);

    return {
      rescheduleIn: 3_600_000, // Run again in 1 hour
      nextInput: { ...input, action: 'followup' },
    };
  }

  getIdempotencyKey(input: MyTaskInput): string {
    return `my-task:${input.userId}:${input.action}`;
  }

  private async doWork(input: MyTaskInput): Promise<void> {
    /* ... */
  }
}
```

Register in `apps/scheduler/src/controllers/registerAll.ts` (shared by `index.ts` and `remote-runner.ts`):

```typescript
// apps/scheduler/src/controllers/registerAll.ts
import type { PrismaClient } from '@amzn/global-realty-mosaic-prisma-client';
import type { Logger } from '@amzn/global-realty-mosaic-shared-utils';
import type { AccClient } from '@amzn/global-realty-mosaic-acc-client';
import { TaskRegistry } from '@amzn/global-realty-mosaic-scheduler';

import { SyncExternalDataController } from './syncExternalDataController';
import { SyncStandardsController } from './syncStandardsController';
import { CleanupOldRecordsController } from './cleanupOldRecordsController';
import { HeavyReportController } from './heavyReportController';

export interface RegisterDeps {
  prisma: PrismaClient;
  logger: Logger;
  /** HTTP client for the Autodesk Construction Cloud (ACC) proxy — used by SyncStandardsController to fetch compliance standards. */
  accClient: AccClient;
}

/**
 * Single source of truth for the set of task types the scheduler knows about.
 *
 * Called from:
 *   - apps/scheduler/src/index.ts      (shared scheduler worker process)
 *   - apps/scheduler/src/remote-runner.ts  (per-task Fargate container)
 *
 * Both entry points see the full registry. The remote runner happens to
 * execute exactly one task per process lifetime, but registering every
 * controller is cheap (controllers are plain constructors with no
 * side effects until execute() is called).
 */
export function registerAllControllers(registry: TaskRegistry, deps: RegisterDeps): void {
  const { prisma, logger, accClient } = deps;

  registry.register(new SyncExternalDataController(prisma, logger));
  registry.register(new SyncStandardsController(prisma, accClient, logger));
  registry.register(new CleanupOldRecordsController(prisma, logger));
  registry.register(new HeavyReportController(prisma, logger)); // remote
  // ...future controllers here
}
```

### Creating a Remote Controller

Identical to a local controller, plus the `remote` field:

```typescript
export class HeavyReportController implements TaskController<HeavyReportInput> {
  readonly taskType = 'HEAVY_REPORT';
  readonly defaultLeaseDurationMs = 30 * 60_000;
  readonly defaultMaxAttempts = 3;

  readonly remote = {
    taskDefinition: 'mosaic-scheduler-remote-heavy-report',
  };

  constructor(
    private readonly prisma: PrismaClient,
    private readonly logger: Logger
  ) {}

  async execute(input: HeavyReportInput): Promise<TaskResult> {
    // Exactly the same as a local controller.
    return this.generateReport(input);
  }

  private async generateReport(input: HeavyReportInput): Promise<TaskResult> {
    // Heavy work: loads datasets, renders PDFs, etc.
    return { rescheduleIn: 24 * 3_600_000 };
  }
}
```

**To promote a local controller to remote:**

1. Add a Fargate task definition in `GlobalRealty-MosaicCDK/lib/stacks/EcsStack.ts` sized for the task's actual resource needs. The task definition references the same monorepo ECR image and sets `CMD: ['node', 'apps/scheduler/dist/remote-runner.js']`.
2. Add a `remote: { taskDefinition: '<family name>' }` field to the controller.
3. Deploy CDK, then deploy the scheduler.

No Dockerfile change. No separate CI/CD pipeline. No image registry proliferation. The same build artifact serves the backend, the scheduler, and every remote task type.

**To demote a remote controller to local:** remove the `remote` field. CDK can leave the task definition in place (orphaned, harmless) or remove it.

No changes to the database schema, the `TaskExecutor`, the polling loop, or the scheduler deployment itself.

---

## Health Checks and Monitoring

### Endpoints

The scheduler service exposes two HTTP endpoints (default port 3000) — used by ECS health checks. All operational monitoring lives in CloudWatch; there is no application-served `/metrics` or `/snapshot` endpoint.

#### `/health/live` — Liveness

```
GET /health/live
200 OK
{"status":"ok","timestamp":"2026-04-22T14:05:12Z"}
```

Returns 200 as long as the process is up. ECS uses this to detect a hung or crashed process and replace it.

#### `/health/ready` — Readiness

```
GET /health/ready
200 OK
{"status":"ready","activeTasks":2,"timestamp":"2026-04-22T14:05:12Z"}
```

Returns 503 if:

- Worker is shutting down (SIGTERM received)
- Database connection is unreachable

Used by ECS target group health checks — a 503 removes the task from rotation during graceful shutdown.

### CloudWatch Metrics

The scheduler follows the same pattern established by `apps/acc-proxy` and its `AccMetricsStack`. Metrics are published from the service code; the CDK stack (`SchedulerMetricsStack` in `GlobalRealty-MosaicCDK`) defines the dashboard widgets and alarms.

**Namespace:** `Mosaic/Scheduler` (overridable via `SCHEDULER_CLOUDWATCH_NAMESPACE`).

**Global dimension:** `Environment` (`beta` / `gamma` / `prod`, set from `SCHEDULER_CLOUDWATCH_ENVIRONMENT`). This mirrors the acc-proxy convention and enables stage-scoped alarms (`Scheduler-HighFailureRate-prod`, etc.).

Metrics published:

| MetricName              | Unit         | Dimensions                                 | Emitted when                                                                |
| ----------------------- | ------------ | ------------------------------------------ | --------------------------------------------------------------------------- |
| `TaskCount`             | Count        | `TaskType`, `ExecutionMode`, `Environment` | Every task execution (on terminal event)                                    |
| `TaskDuration`          | Milliseconds | `TaskType`, `ExecutionMode`, `Environment` | Every task execution (on terminal event)                                    |
| `TaskSuccess`           | Count        | `TaskType`, `ExecutionMode`, `Environment` | Task reached `SUCCEEDED` or was rescheduled on success                      |
| `TaskFailure`           | Count        | `TaskType`, `ExecutionMode`, `Environment` | Task reached `FAILED` (maxFailures or ValidationError)                      |
| `TaskRetry`             | Count        | `TaskType`, `ExecutionMode`, `Environment` | Handler threw a retryable error; task rescheduled to PENDING                |
| `TaskFailureByCategory` | Count        | `TaskType`, `ErrorCategory`, `Environment` | Extra datum on failure — enables per-error-category dashboards              |
| `QueueDepth`            | Count        | `TaskType`, `Environment`                  | Periodic sample from poll loop — `PENDING AND schedule_at <= NOW()`         |
| `LeaseRecovered`        | Count        | `TaskType` (optional), `Environment`       | `recoverExpiredLeases` reset N tasks — emitted per task type when available |
| `RemoteTaskLaunch`      | Count        | `TaskType`, `Outcome`, `Environment`       | `ecs.runTask` — `Outcome` is `success` or `error`                           |

Where:

- `ExecutionMode` ∈ `{ local, remote }` — distinguishes the in-process scheduler worker from the remote Fargate runner.
- `ErrorCategory` ∈ `{ validation, circuit-breaker, rate-limit, transient, timeout, unknown }` — same taxonomy the acc-proxy uses, derived from the error class.

**Percentiles** (P50, P95, P99) are computed natively by CloudWatch from raw `TaskDuration` datapoints. No application-side aggregation, no daily rollup table, no TTL cleanup job.

**Retention** is handled by CloudWatch — standard retention rules apply. No scheduler task maintains metric data.

### Publishing Semantics

Following the `AccCloudWatchMetrics` pattern:

- **Awaited publish, errors swallowed.** The publisher is an `async` method that `await`s `PutMetricData` but wraps it in `try/catch` and logs errors via `logger.warn` — it never throws back to the caller. To the caller (the executor, poll loop, or launcher) the call appears synchronous and always succeeds.
- **Runtime circuit breaker on the publisher itself.** A lightweight circuit breaker (5 consecutive failures → open for 60s) short-circuits `PutMetricData` calls during a CloudWatch outage. No wasted retries during a sustained outage, no cascading slowdowns. This mirrors `apps/acc-proxy/src/proxy/cloudWatchMetrics.ts`.
- **Dev-mode fallback.** When `NODE_ENV === 'development'` or `SCHEDULER_METRICS_ENABLED !== 'true'`, the publisher switches to an in-memory counter (the existing lightweight in-process metrics object that `/health/ready` reads for its `activeTasks` value). CloudWatch calls are never made in dev or unit tests.
- **No buffering.** One `PutMetricData` call per terminal task event (with 2–5 `MetricDatum` entries). Volume is low enough that batching is premature; can be added later.
- **Required IAM:** `cloudwatch:PutMetricData` on the scheduler task role and each remote task role.

### Environment Variables (publisher)

| Env var                            | Required   | Default            | Meaning                                                                                |
| ---------------------------------- | ---------- | ------------------ | -------------------------------------------------------------------------------------- |
| `SCHEDULER_METRICS_ENABLED`        | No         | `false`            | Set to `true` to enable CloudWatch publishes in non-dev.                               |
| `SCHEDULER_CLOUDWATCH_NAMESPACE`   | No         | `Mosaic/Scheduler` | Override namespace (e.g., for testing).                                                |
| `SCHEDULER_CLOUDWATCH_ENVIRONMENT` | Yes (prod) | `dev`              | Value of the `Environment` dimension (`beta`/`gamma`/`prod`). CDK sets this per stage. |
| `AWS_REGION`                       | Yes (prod) | —                  | Standard AWS SDK env var — required for the CloudWatch client.                         |

### Monitoring Queries

**Queue depth by status — SQL (for debugging; CloudWatch is primary):**

```sql
SELECT status, COUNT(*)
FROM scheduler_tasks
GROUP BY status;
```

**Failing tasks (including those currently retrying):**

```sql
SELECT id, task_type, failures, total_executions,
       last_error->>'message' AS error_message
FROM scheduler_tasks
WHERE failures > 0
ORDER BY updated_at DESC;
```

**Tasks stuck in LEASED/PROCESSING past their lease:**

```sql
SELECT id, task_type, status, leased_by, leased_until, NOW() - leased_until AS overdue_by
FROM scheduler_tasks
WHERE status IN ('LEASED', 'PROCESSING')
  AND leased_until < NOW();
```

(These should be nonexistent beyond the 60s recovery window. Persistent entries indicate recovery is broken.)

**Remote tasks in flight — query ECS:**

```bash
aws ecs list-tasks \
  --cluster mosaic-cluster-prod \
  --started-by "sc:*" \
  --desired-status RUNNING
```

### CDK: `SchedulerMetricsStack`

A new CDK stack in `GlobalRealty-MosaicCDK/lib/stacks/SchedulerMetricsStack.ts` parallels the existing `AccMetricsStack.ts`. It is its own `DeploymentStack` that:

1. Receives the shared `Dashboard` and SNS `alarmTopic` as props from the parent `MetricsDashboardStack`.
2. Declares `Metric` / `MathExpression` objects against the `Mosaic/Scheduler` namespace.
3. Instantiates leaf `Alarm`s and attaches `SnsAction(alarmTopic)`.
4. Composes a `Scheduler-HealthyService-${stageName}` composite alarm.
5. Appends widgets to the shared dashboard via `dashboard.addWidgets(...)`.
6. Exports the composite alarm ARN for pipeline bake-time rollback monitoring.

It uses the same `DeploymentStackProps + stageName + alarmTopic + dashboard` prop shape and is wired via `metricsDashboardStack` → `schedulerMetricsStack.addDependency(metricsDashboardStack)` in `lib/utils.ts`, exactly as `AccMetricsStack` is wired today.

#### Alarms

All alarms: `TreatMissingData.NOT_BREACHING`, `ComparisonOperator.GREATER_THAN_THRESHOLD`, action = `SnsAction(alarmTopic)`.

| Alarm name (per stage)                           | Metric / expression                                      | Threshold | Eval / datapoints | Purpose                                    |
| ------------------------------------------------ | -------------------------------------------------------- | --------- | ----------------- | ------------------------------------------ |
| `Scheduler-HighFailureRate-${stageName}`         | `failureRate = IF(tasks > 0, failures / tasks * 100, 0)` | 5 (%)     | 3 / 3             | Overall failure rate across all task types |
| `Scheduler-HighLatency-${stageName}`             | `TaskDuration` p95                                       | 60_000 ms | 3 / 2             | Any `TaskType` p95 > 1 min                 |
| `Scheduler-QueueDepthHigh-${stageName}`          | `QueueDepth` sum (all `TaskType`)                        | 100       | 3 / 3             | Backlog is growing                         |
| `Scheduler-LeaseRecoveryHigh-${stageName}`       | `LeaseRecovered` sum                                     | 5         | 3 / 3             | Repeated worker crashes or stuck handlers  |
| `Scheduler-RemoteTaskLaunchFailing-${stageName}` | `RemoteTaskLaunch` with `Outcome=error` sum              | 1         | 2 / 2             | Fargate launches failing (IAM, capacity)   |
| `Scheduler-ServiceDown-${stageName}`             | ECS `RunningTaskCount` < `DesiredCount`                  | —         | 2 / 2             | Scheduler service missing instances        |

Composite: `Scheduler-HealthyService-${stageName}` = `AlarmRule.anyOf(allOfAboveExceptService, serviceDownAlarm)`. The ARN is exported as `SchedulerHealthyServiceAlarmArn-${stageName}` for rollback monitoring.

#### Dashboard widgets

Four `GraphWidget`s appended to the shared `Mosaic-${stageName}-Operations` dashboard:

1. **Task Throughput** (width 12, height 6) — `TaskCount` sum by `TaskType` (left axis), `TaskDuration` p95 by `TaskType` (right axis).
2. **Task Outcomes** (width 12, height 6) — `TaskSuccess`, `TaskFailure`, `TaskRetry` sum (left axis); `failureRate` math expression (right axis).
3. **Queue & Lease Health** (width 12, height 6) — `QueueDepth` sum (left axis), `LeaseRecovered` sum (right axis).
4. **Remote Task Launches** (width 12, height 6) — `RemoteTaskLaunch` split by `Outcome` dimension (`success` / `error`).

Each widget uses `period: Duration.minutes(1)` and defaults to the stage's `Environment` dimension value.

#### CDK snippet (illustrative)

```typescript
// GlobalRealty-MosaicCDK/lib/stacks/SchedulerMetricsStack.ts (key sections only)
// Full structure mirrors AccMetricsStack.ts — see that file for the complete pattern.

// Alarms (all: TreatMissingData.NOT_BREACHING, GREATER_THAN_THRESHOLD, SnsAction)
const highFailureAlarm = mkAlarm('Scheduler-HighFailureRate', failureRate, 5, 3, 3);
const highLatencyAlarm = mkAlarm('Scheduler-HighLatency', taskLatencyP95, 60_000, 3, 2);
const queueDepthAlarm = mkAlarm('Scheduler-QueueDepthHigh', queueDepth, 100, 3, 3);
const leaseRecoveryAlarm = mkAlarm('Scheduler-LeaseRecoveryHigh', leaseRecovered, 5, 3, 3);
const remoteLaunchFailAlarm = mkAlarm(
  'Scheduler-RemoteTaskLaunchFailing',
  remoteLaunchError,
  1,
  2,
  2
);

// Composite alarm — any leaf alarm trips the composite
this.schedulerHealthyServiceAlarm = new CompositeAlarm(this, 'HealthyService', {
  compositeAlarmName: `Scheduler-HealthyService-${stageName}`,
  alarmRule: AlarmRule.anyOf(
    highFailureAlarm,
    highLatencyAlarm,
    queueDepthAlarm,
    leaseRecoveryAlarm,
    remoteLaunchFailAlarm
  ),
});

// Dashboard widgets appended to shared Mosaic-${stageName}-Operations dashboard
dashboard.addWidgets(
  new GraphWidget({
    title: 'Task Throughput',
    left: [taskCount],
    right: [taskLatencyP95],
    width: 12,
    height: 6,
  }),
  new GraphWidget({
    title: 'Task Outcomes',
    left: [taskCount, taskFailure],
    right: [failureRate],
    width: 12,
    height: 6,
  }),
  new GraphWidget({
    title: 'Queue & Lease Health',
    left: [queueDepth],
    right: [leaseRecovered],
    width: 12,
    height: 6,
  }),
  new GraphWidget({
    title: 'Remote Task Launches',
    left: [remoteLaunchError],
    width: 12,
    height: 6,
  })
);

this.exportValue(this.schedulerHealthyServiceAlarm.alarmArn, {
  name: `SchedulerHealthyServiceAlarmArn-${stageName}`,
});
```

The stack is wired in `GlobalRealty-MosaicCDK/lib/utils.ts` alongside `AccMetricsStack`:

```typescript
// ... after metricsDashboardStack is created ...
const schedulerMetricsStack = new SchedulerMetricsStack(scope, 'SchedulerMetrics', {
  ...stackProps,
  stageName,
  alarmTopic: metricsDashboardStack.alarmTopic,
  dashboard: metricsDashboardStack.dashboard,
});
schedulerMetricsStack.addDependency(metricsDashboardStack);
```

No custom metric database. No alarm state in PostgreSQL. The parent `MetricsDashboardStack` owns the shared dashboard and SNS topic; `SchedulerMetricsStack` just contributes its widgets and alarms.

---

## Operations

### Creating Tasks

Tasks can be created via GraphQL (preferred, validated) or direct SQL (debugging, bootstrap).

#### GraphQL

```graphql
mutation {
  createSchedulerTask(
    input: {
      taskType: "HEAVY_REPORT"
      input: { reportId: "r-123", fullRefresh: true }
      priority: 5
      scheduleAt: "2026-04-23T04:00:00Z"
    }
  ) {
    success
    message
    task {
      id
      taskType
      status
    }
  }
}
```

#### Direct SQL

```sql
INSERT INTO scheduler_tasks (
  id, task_type, status, original_input, input, schedule_at
) VALUES (
  gen_random_uuid(),
  'HEAVY_REPORT',
  'PENDING',
  '{"reportId":"r-123","fullRefresh":true}'::jsonb,
  '{"reportId":"r-123","fullRefresh":true}'::jsonb,
  NOW()
);
```

### Graceful Shutdown

On SIGTERM (ECS deployments, scaling in):

1. Stop polling for new tasks.
2. Stop all lease renewal timers.
3. Wait for in-flight local tasks up to `SCHEDULER_SHUTDOWN_TIMEOUT_MS` (default 30s).
4. Disconnect from the database.
5. Exit cleanly.

**Remote tasks are unaffected.** The scheduler handed them off via `runTask` — their lifecycle is independent of the scheduler process. If the scheduler is replaced mid-execution, the Fargate task continues unaffected and writes its result to the database as usual.

### Scaling

**Horizontal scaling of the scheduler itself:** increase `desiredCount` in CDK. `FOR UPDATE SKIP LOCKED` ensures no two scheduler replicas lease the same task. Use a unique `SCHEDULER_WORKER_ID` per replica (ECS injects task ARN, which works).

**Scaling remote task throughput:** adjust `SCHEDULER_MAX_CONCURRENT_REMOTE_TASKS` to control how many remote tasks a single scheduler replica will track simultaneously. ECS + Fargate cluster capacity determines how many containers can actually run in parallel. With 2 scheduler replicas at `maxConcurrentRemoteTasks=10`, up to 20 remote tasks can be in flight cluster-wide.

### Troubleshooting

**Remote task not starting.**

- Check scheduler logs for `FargateTaskLauncher` errors (IAM, network, task definition not found).
- Check ECS console for `STOPPED` tasks under `startedBy: sc:*` — inspect the stop reason.
- Verify `iam:PassRole` permission on scheduler task role for the remote task's task role and execution role.

**Remote task ran but task status didn't update.**

- Check remote task CloudWatch logs under `/ecs/mosaic-scheduler-remote-{name}-{stage}`.
- Verify the remote task had `DATABASE_URL` and could connect.
- Check for `SCHEDULER_TASK_ID` being set in the environment.

**Task stuck in LEASED with no Fargate task running.**

- Lease recovery should reset it within 60s + lease duration. If it stays stuck longer, query `scheduler_tasks` for the row and verify `leased_until < NOW()` — if yes, manually run `recoverExpiredLeases` (or restart the scheduler).

**Same task keeps landing in FAILED / repeatedly being re-leased.**

- Look at `last_error` on the task. If it's a ValidationError, the input is malformed — fix and redrive.
- If the Fargate container is crashing before writing any result, the `failures` counter won't increment — the crash loop is invisible to the retry system. Monitor by alarming on the `LeaseRecovered` CloudWatch metric — a sustained nonzero rate for the same `TaskType` indicates a crash loop.

---

## CDK Infrastructure

All AWS infrastructure for this system lives in the sibling repo `GlobalRealty-MosaicCDK`. The scheduler's infrastructure is added to the existing `EcsStack.ts`.

### Resources

| Resource                                                                                                  | Purpose                                                                                                                                                                                                                                                                                                                                       |
| --------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| ECS Fargate Service — `mosaic-scheduler-{stage}`                                                          | Always-on scheduler worker(s). `desiredCount` configurable per stage. Uses the monolithic Mosaic image with `CMD: node apps/scheduler/dist/index.js`.                                                                                                                                                                                         |
| Fargate Task Definition — `mosaic-scheduler-{stage}`                                                      | Task definition for the shared scheduler. CPU/memory sized for orchestration work (e.g., 1024 / 2048).                                                                                                                                                                                                                                        |
| Fargate Task Definitions — `mosaic-scheduler-remote-{name}` (one per remote-eligible task type)           | Per-task-type definitions with their own CPU, memory, and image (typically the same monolithic image with `CMD: node apps/scheduler/dist/remote-runner.js`).                                                                                                                                                                                  |
| IAM Task Role — `scheduler-task-role`                                                                     | Shared by scheduler service and remote task definitions. Grants DB access via Secrets Manager, `cloudwatch:PutMetricData` for metrics, ECS permissions (`ecs:RunTask`, `iam:PassRole`, `ecs:DescribeTasks`, `ecs:ListTasks`) on the scheduler side, and any task-type-specific permissions (S3, external API credentials) on the remote side. |
| IAM Execution Role — `scheduler-task-execution-role`                                                      | Standard ECS execution role: pull image from ECR, write logs to CloudWatch.                                                                                                                                                                                                                                                                   |
| CloudWatch Log Groups — `/ecs/mosaic-scheduler-{stage}` and `/ecs/mosaic-scheduler-remote-{name}-{stage}` | Separate log streams for scheduler and each remote task type.                                                                                                                                                                                                                                                                                 |
| Security Group — `scheduler-sg`                                                                           | Egress to RDS (5432), AWS APIs, external HTTPS. No ingress except for health check port from ALB (if exposed).                                                                                                                                                                                                                                |

### Networking

Remote Fargate tasks run in the **same VPC and private subnets** as the scheduler service, with the **same security group**. They need the same network access: PostgreSQL, AWS APIs, external HTTPS via NAT gateway.

```mermaid
graph LR
    subgraph VPC["VPC"]
        subgraph Private["Private Subnets (with NAT)"]
            SCH[Scheduler Service<br/>Fargate]
            REM[Remote Task<br/>Fargate on demand]
        end
        subgraph Data["Data Subnets"]
            RDS[(RDS<br/>PostgreSQL)]
        end
        NAT[NAT Gateway]
    end

    SCH -->|port 5432| RDS
    REM -->|port 5432| RDS
    SCH -->|HTTPS| NAT
    REM -->|HTTPS| NAT
    NAT --> Internet[Internet / AWS APIs]
```

### CDK Snippet (Illustrative)

```typescript
// GlobalRealty-MosaicCDK/lib/stacks/EcsStack.ts (additions)

const schedulerImage = ContainerImage.fromEcrRepository(mosaicMonolithRepo, imageTag);

// 1. Scheduler Service (always-on)
const schedulerTaskDef = new FargateTaskDefinition(this, 'SchedulerTaskDef', {
  cpu: 1024,
  memoryLimitMiB: 2048,
  taskRole: schedulerTaskRole,
  executionRole: schedulerExecutionRole,
  runtimePlatform: {
    cpuArchitecture: CpuArchitecture.X86_64,
    operatingSystemFamily: OperatingSystemFamily.LINUX,
  },
});

schedulerTaskDef.addContainer('runner', {
  image: schedulerImage,
  command: ['node', 'apps/scheduler/dist/index.js'],
  logging: new AwsLogDriver({ streamPrefix: 'scheduler', logGroup: schedulerLogGroup }),
  environment: {
    NODE_ENV: stage,
    SCHEDULER_FARGATE_CLUSTER: cluster.clusterName,
    SCHEDULER_FARGATE_SUBNETS: vpc.privateSubnets.map((s) => s.subnetId).join(','),
    SCHEDULER_FARGATE_SECURITY_GROUPS: schedulerSg.securityGroupId,
  },
  secrets: {
    DATABASE_URL: EcsSecret.fromSecretsManager(databaseUrlSecret),
  },
  portMappings: [{ containerPort: 3000 }],
});

new FargateService(this, 'SchedulerService', {
  cluster,
  taskDefinition: schedulerTaskDef,
  desiredCount: stage === 'prod' ? 2 : 1,
  securityGroups: [schedulerSg],
  vpcSubnets: { subnetType: SubnetType.PRIVATE_WITH_EGRESS },
  platformVersion: FargatePlatformVersion.LATEST,
});

// 2. Remote Task Definition (per remote-eligible task type)
const heavyReportTaskDef = new FargateTaskDefinition(this, 'SchedulerRemoteHeavyReport', {
  family: 'mosaic-scheduler-remote-heavy-report', // Matches controller.remote.taskDefinition
  cpu: 4096,
  memoryLimitMiB: 8192,
  taskRole: schedulerTaskRole, // Shared role (may be split later)
  executionRole: schedulerExecutionRole,
});

heavyReportTaskDef.addContainer('runner', {
  // Name MUST match FargateTaskLauncher override
  image: schedulerImage, // Same monolithic image
  command: ['node', 'apps/scheduler/dist/remote-runner.js'],
  logging: new AwsLogDriver({
    streamPrefix: 'scheduler-remote-heavy-report',
    logGroup: heavyReportLogGroup,
  }),
  secrets: {
    DATABASE_URL: EcsSecret.fromSecretsManager(databaseUrlSecret),
  },
  // SCHEDULER_TASK_ID is set at runTask time by FargateTaskLauncher, not here.
});

// Grant the scheduler service permission to launch this task definition
heavyReportTaskDef.grantRun(schedulerTaskRole);
```

### IAM Permissions

| Role                                                    | Required permissions                                                                                                                                                                                                                                                                                                            |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `scheduler-task-role` (used by scheduler service)       | `ecs:RunTask`, `ecs:DescribeTasks`, `ecs:ListTasks`, `iam:PassRole` (for `scheduler-task-role` and `scheduler-task-execution-role`), `secretsmanager:GetSecretValue` (RDS credentials), `logs:CreateLogStream`, `logs:PutLogEvents`, `cloudwatch:PutMetricData`.                                                                |
| `scheduler-task-role` (used by remote task definitions) | **Separate role recommended.** `secretsmanager:GetSecretValue` (RDS credentials), `logs:CreateLogStream`, `logs:PutLogEvents`, `cloudwatch:PutMetricData`. Does NOT need `ecs:RunTask`, `ecs:DescribeTasks`, `ecs:ListTasks`, or `iam:PassRole`. Plus any task-type-specific permissions (S3 read/write, external API secrets). |

**Recommended: use a separate IAM task role for remote task definitions** that omits `ecs:RunTask` and `iam:PassRole`. Remote containers should not be able to launch other Fargate tasks or pass roles — they only need database access, CloudWatch metrics, and task-type-specific permissions (S3, external APIs). The scheduler's task role uses `iam:PassRole` to pass the remote task role to ECS at `runTask` time. This prevents privilege escalation if a remote container is compromised. If role separation is deferred to a later phase, document it as a known security risk with a remediation timeline.

### Environment Variables

The scheduler service requires these variables (set by CDK):

| Env var                                 | Value                                                                      |
| --------------------------------------- | -------------------------------------------------------------------------- |
| `DATABASE_URL`                          | RDS connection string (from Secrets Manager)                               |
| `SCHEDULER_FARGATE_CLUSTER`             | ECS cluster name for remote tasks                                          |
| `SCHEDULER_FARGATE_SUBNETS`             | Comma-separated private subnet IDs                                         |
| `SCHEDULER_FARGATE_SECURITY_GROUPS`     | Comma-separated security group IDs                                         |
| `SCHEDULER_WORKER_ID`                   | Unique worker identifier (ECS task ARN works)                              |
| `SCHEDULER_POLL_INTERVAL_MS`            | Polling frequency (default 5000)                                           |
| `SCHEDULER_MAX_CONCURRENT_TASKS`        | Max parallel local tasks (default 5)                                       |
| `SCHEDULER_MAX_CONCURRENT_REMOTE_TASKS` | Max remote tasks tracked concurrently (default 10)                         |
| `SCHEDULER_DEFAULT_LEASE_DURATION_MS`   | Default lease duration (default 60000)                                     |
| `SCHEDULER_METRICS_ENABLED`             | `'true'` in non-dev stages to enable CloudWatch publishes                  |
| `SCHEDULER_CLOUDWATCH_NAMESPACE`        | CloudWatch namespace (default `Mosaic/Scheduler`)                          |
| `SCHEDULER_CLOUDWATCH_ENVIRONMENT`      | Stage name (`beta` / `gamma` / `prod`) used as the `Environment` dimension |
| `AWS_REGION`                            | Standard AWS SDK env var (CloudWatch client)                               |
| `PORT`                                  | Health check port (default 3000)                                           |

The remote runner task definition requires:

| Env var                            | Value                                                      |
| ---------------------------------- | ---------------------------------------------------------- |
| `DATABASE_URL`                     | Same as scheduler                                          |
| `SCHEDULER_METRICS_ENABLED`        | Same as scheduler — remote tasks publish their own metrics |
| `SCHEDULER_CLOUDWATCH_NAMESPACE`   | Same as scheduler                                          |
| `SCHEDULER_CLOUDWATCH_ENVIRONMENT` | Same as scheduler                                          |
| `AWS_REGION`                       | Same as scheduler                                          |
| `SCHEDULER_TASK_ID`                | **Set at runTask time, not in the task definition**        |

Missing required variables crash the process at startup — failures surface at deployment time, not hours later.

---

## Database Schema

```prisma
// packages/prisma-client/prisma/schema.prisma

enum SchedulerTaskStatus {
  PENDING    @map("pending")
  LEASED     @map("leased")
  PROCESSING @map("processing")
  SUCCEEDED  @map("succeeded")
  FAILED     @map("failed")
  CANCELLED  @map("cancelled")

  @@map("scheduler_task_status")
}

model SchedulerTask {
  id              String               @id @default(uuid()) @db.Uuid
  taskType        String               @map("task_type") @db.Text
  status          SchedulerTaskStatus  @default(PENDING)
  priority        Int                  @default(0)
  originalInput   Json                 @map("original_input") @db.JsonB
  input           Json                 @db.JsonB
  idempotencyKey  String?              @unique @map("idempotency_key")
  scheduleAt      DateTime             @map("schedule_at")
  leasedBy        String?              @map("leased_by")
  leasedUntil     DateTime?            @map("leased_until")
  leaseDurationMs Int                  @default(60000) @map("lease_duration_ms")
  startedAt       DateTime?            @map("started_at")
  completedAt     DateTime?            @map("completed_at")
  failures        Int                  @default(0)
  totalExecutions Int                  @default(0) @map("total_executions")
  maxFailures     Int                  @default(3) @map("max_failures")
  lastError       Json?                @map("last_error") @db.JsonB
  createdAt       DateTime             @default(now()) @map("created_at")
  updatedAt       DateTime             @updatedAt @map("updated_at")

  @@index([status, priority, scheduleAt], map: "idx_scheduler_tasks_ready")
  @@index([leasedUntil], map: "idx_scheduler_tasks_lease_expiry")
  @@index([taskType, status], map: "idx_scheduler_tasks_type_status")
  @@index([createdAt], map: "idx_scheduler_tasks_created")
  @@map("scheduler_tasks")
}
```

> **Removed from schema:** The previous `SchedulerMetric` (`scheduler_metrics`) and `SchedulerMetricDaily` (`scheduler_metric_daily`) tables are eliminated in this design. All metrics flow to CloudWatch under the `Mosaic/Scheduler` namespace. A Prisma migration will drop both tables; follow up by removing the models from `schema.prisma` and deleting the now-unused `TaskMetrics` class from `packages/scheduler`.

**No schema changes are required for remote task execution.** The `scheduler_tasks` table carries everything the remote runner needs. This is a deliberate design goal — remote execution is a dispatch-mechanism enhancement, not a data model change.

---

## Decision Log

| Decision                                                                          | Rationale                                                                                                                                                                                                                                                                                                                                                                                                                      |
| --------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **PostgreSQL as task queue (not SQS/Redis/RabbitMQ)**                             | ACID transactions for reliable task locking; `FOR UPDATE SKIP LOCKED` is a first-class primitive; no additional infrastructure; same database as application data; SQL is the debugging interface.                                                                                                                                                                                                                             |
| **Lease-based execution**                                                         | Automatic recovery from worker crashes via time-bounded locks; prevents duplicate execution; supports long-running tasks via lease renewal; no need for cleanup code paths on crash.                                                                                                                                                                                                                                           |
| **Dual retry counters (`failures` + `totalExecutions`)**                          | Distinguishes permanent failures from transient waiting states. Circuit breaker, rate limits, and temporary outages don't exhaust the retry budget. Tasks survive multi-day upstream outages.                                                                                                                                                                                                                                  |
| **`RetryableError` interface for custom retry behavior**                          | Errors own their retry semantics (`shouldCountAsFailure`, `getRetryDelayMs`). The executor is a thin dispatcher. Handlers throw; the framework decides what to do next.                                                                                                                                                                                                                                                        |
| **Controllers throw errors, do not implement retries**                            | Retry logic in the framework is applied consistently across all controllers. Controllers stay focused on business logic.                                                                                                                                                                                                                                                                                                       |
| **Lease recovery every 60s (not on-demand)**                                      | Simple periodic job; no coordination with crashed workers; 60s is the dominant recovery-time cost and is acceptable given the rarity of worker crashes.                                                                                                                                                                                                                                                                        |
| **Remote tasks via orchestrator pattern (scheduler launches Fargate)**            | Centralizes task lifecycle management in the scheduler. Remote tasks are pure work units. No duplicate polling logic. No ambiguity about which process owns the task.                                                                                                                                                                                                                                                          |
| **Fargate self-renews its own lease (Option A)**                                  | Simplest lease management. No scheduler-side state about remote tasks. Existing `recoverExpiredLeases` handles every crash mode without modification. Recovery latency (lease duration + 60s) is acceptable given idempotent handlers.                                                                                                                                                                                         |
| **Scheduler does not wait for Fargate to finish**                                 | Fire-and-forget. The scheduler's `runTask` call is a handoff, not a blocking operation. Scheduler worker stays responsive for other tasks. Lease + DB are the only coordination primitives.                                                                                                                                                                                                                                    |
| **Single monolithic "swiss army knife" image for scheduler + remote runners**     | No separate build pipeline per remote task type. `remote-runner.ts` is a ~60-line wrapper that imports from the same controllers registry. New remote task types require only a CDK task definition and a `remote` field on the controller — no Dockerfile changes. Compatible with the existing Mosaic monorepo Dockerfile.                                                                                                   |
| **CDK owns resource specs; controllers reference task definition by name**        | Clean separation: controllers describe _what_ the task is, CDK describes _how it runs_. Resizing a remote task is a CDK-only change with no code deploy.                                                                                                                                                                                                                                                                       |
| **`remote` config field on `TaskController` interface (not a separate registry)** | Makes a controller's execution mode a visible part of its type signature. Promoting/demoting local↔remote is a single property change. Registry stays simple.                                                                                                                                                                                                                                                                  |
| **Task ID passed via env var (not full input)**                                   | Task input can be arbitrarily large; env vars have an 8 KB limit. The database is the source of truth — the Fargate container reads the latest task state on start, which also protects against staleness if the input was updated between leasing and Fargate startup.                                                                                                                                                        |
| **Shared `registerAllControllers` between `index.ts` and `remote-runner.ts`**     | Single registration path; no drift between local and remote task type universe. A remote runner might only execute one task type, but it sees the full registry because registration side effects are controller-local (constructor arguments only).                                                                                                                                                                           |
| **`skipRemoteDispatch` flag on `TaskExecutor` for the remote runner**             | Prevents infinite loops (remote runner launching another remote task for itself). The flag makes the distinction explicit at construction time.                                                                                                                                                                                                                                                                                |
| **No schema changes for remote execution**                                        | Proves the design is a dispatch-layer concern, not a data model concern. Enables incremental rollout — promoting a controller to remote is purely a deployment change.                                                                                                                                                                                                                                                         |
| **Lease recovery does NOT increment `failures`**                                  | Abandoned leases are "task did not finish", not "task failed". Operator observability (alarm on repeated lease expiries) is the safety valve for pathological crash-loops.                                                                                                                                                                                                                                                     |
| **Reject Option B (scheduler monitors Fargate)**                                  | Adds per-remote-task state to the scheduler, which must be persisted to survive scheduler restart. Adds a new polling responsibility. Adds a new failure mode (monitor vs. Fargate disagree). The latency improvement doesn't justify the complexity at current/projected scale.                                                                                                                                               |
| **Reject Option C (hybrid reconciliation) for initial rollout**                   | Nice-to-have optimization. Can be added later as a pure additive change without touching any existing contract. Not in scope for v1 remote execution.                                                                                                                                                                                                                                                                          |
| **CloudWatch for metrics (not PostgreSQL tables)**                                | Removes the `scheduler_metrics` and `scheduler_metric_daily` tables and the controllers that maintained them (`CleanupMetricsController`, `AggregateMetricsController`). CloudWatch provides native retention, percentile calculation (P50/P95/P99), dashboards, and alarms. Errors from `PutMetricData` are caught and logged — a CloudWatch outage cannot block task execution. PostgreSQL stays focused on task state only. |
| **Metrics publishing follows the `AccCloudWatchMetrics` pattern**                 | Consistency with the existing Mosaic pattern in `apps/acc-proxy`: awaited `PutMetricData` with errors caught and logged, publisher-level circuit breaker to short-circuit during CloudWatch outages, in-memory fallback for dev and disabled modes, `Environment` dimension matching stage name. Reuses conventions reviewers already know and mirrors the CDK `AccMetricsStack` shape.                                        |
| **`SchedulerMetricsStack` in CDK parallels `AccMetricsStack`**                    | Dedicated per-service `DeploymentStack` that receives the shared `Dashboard` and SNS `alarmTopic` from the parent `MetricsDashboardStack`. Adds its own widgets, alarms, and composite health alarm. Same prop shape, same naming convention (`Scheduler-${Subject}-${Severity}-${stageName}`), same composite-alarm export for pipeline rollback monitoring. Zero database-resident alarm state.                              |
| **No `/metrics` or `/snapshot` HTTP endpoint**                                    | ECS only needs `/health/live` and `/health/ready`. Operational monitoring lives in CloudWatch where retention, percentiles, dashboards, and alarms are free. Adding an HTTP metrics surface would duplicate CloudWatch and create a second system of record to reason about.                                                                                                                                                   |
| **Separate concurrency caps for local and remote tasks**                          | Local tasks consume the scheduler's CPU and memory — a tight cap (`maxConcurrentTasks`, default 5) prevents overload. Remote tasks cost the scheduler only one lightweight DB-polling promise each — a higher cap (`maxConcurrentRemoteTasks`, default 10) is safe. A single shared cap would either over-constrain remote launches or under-protect the scheduler process. Independent tuning is the correct granularity.     |
| **Two-query poll loop (Option A) over single-query-then-release (Option B)**      | Each poll cycle issues up to two `leaseTask` calls: one filtered to local task types, one to remote task types, each gated by its respective cap. Avoids the waste of Option B (lease a task, discover the cap is full, release it, repeat). The `taskTypes` filter already exists on `TaskLeaser` — no new query infrastructure needed. If only one cap has room, only one query fires.                                       |
| **`waitForTaskCompletion` via DB poll (not ECS DescribeTasks)**                   | The scheduler tracks remote tasks by polling their `scheduler_tasks` row (one primary-key SELECT every 30s). The database is already the source of truth for task state. Adding ECS API calls would introduce a second state source, new IAM permissions on the monitoring path, and coupling to ECS-specific semantics (task status transitions, retention of STOPPED tasks). The DB poll is simpler, cheaper, and universal. |

---

## Appendix A — Relationship to the README

This design document supersedes the architecture and feature sections of `apps/scheduler/README.md`. The README can be simplified to an operational quick-start guide once this design is implemented. Specifically:

- Sections **Overview**, **Architecture**, **How It Works**, **Task Controllers**, **Operations** in the README are fully covered here and in greater depth.
- The README's mention of a `DEAD_LETTER` status is incorrect — the actual Prisma enum uses `FAILED`. Update the README to match.
- The README's claim that `scheduler_idempotency_records` is a separate table is incorrect — idempotency is a unique column on `SchedulerTask`. Update the README.

## Appendix B — Open Questions

1. **Remote task cost attribution.** Should the remote runner publish per-execution cost metrics (vCPU-seconds, memory-GB-seconds, LLM tokens for agentic tasks) to CloudWatch? — **Proposal:** yes, but out of scope for v1. Add later as additional dimensions on the existing `Mosaic/Scheduler` namespace or a sibling namespace `Mosaic/SchedulerCost`.
2. **Spot capacity.** Should remote task definitions use `FARGATE_SPOT` capacity provider for cost savings? — **Proposal:** opt-in per task type via a `capacityProvider?: 'FARGATE' | 'FARGATE_SPOT'` field on `RemoteExecutionConfig`. Default to `FARGATE` (on-demand). Handlers are idempotent, so spot interruption is tolerated — it shows up as a lease expiry and retry.
3. **Per-task-type concurrency caps within the remote budget.** The current design applies a single `maxConcurrentRemoteTasks` cap across all remote task types. If a single remote task type dominates the budget and starves others, a per-type cap could be added via `RemoteExecutionConfig.maxConcurrent`. — **Proposal:** defer until observed.
