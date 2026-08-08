# Cloudflare queue consumer compatibility

Status: implemented and locally verified on the NATS and embedded backends.
The public feature identifier remains `queues-nats-v2`; this replaces celld's
unreleased local HTTP consumer adapter in place.

## Worker API

```ts
interface MessageBatch<Body = unknown> {
  readonly queue: string;
  readonly messages: readonly Message<Body>[];
  ackAll(): void;
  retryAll(options?: { delaySeconds?: number }): void;
}

interface Message<Body = unknown> {
  readonly id: string;
  readonly timestamp: Date;
  readonly body: Body;
  readonly attempts: number;
  ack(): void;
  retry(options?: { delaySeconds?: number }): void;
}
```

A queue-only module Worker may export `queue` without `fetch`. A configured
consumer whose default export has no callable `queue` handler fails node
startup before it pulls work. The default queue event wall budget is 15
minutes; `CELLD_QUEUE_HANDLER_BUDGET_S` accepts a positive seconds override.

| Consumer behavior | celld | Notes |
| --- | --- | --- |
| `queue(batch, env, ctx)` | Compatible | Native runtime event; no synthetic HTTP request |
| `timestamp` | Compatible | A JavaScript `Date`, not an epoch number |
| `attempts` | Compatible | First delivery is 1 |
| Implicit ACK on success | Compatible | Waits for the handler and tracked `waitUntil()` work |
| Retry untouched messages on failure | Compatible | Covers sync throw, promise rejection, and rejected `waitUntil()` |
| `message.ack()` / `message.retry()` | Compatible | Synchronous intent staging with mixed-batch settlement |
| `batch.ackAll()` / `batch.retryAll()` | Compatible | Earlier per-message decisions stay authoritative |
| Retry delay | Compatible | Integer 1–86,400 seconds; invalid values throw synchronously |
| Conflicting calls | Compatible behavior | Ignored without throwing; celld may log a warning |
| Untracked promises | Compatible | Do not hold event completion |
| Service-worker `addEventListener("queue")` | Not implemented | Module-worker syntax only |

Conflict precedence follows workerd: `retry(message)` is ignored after
`ackAll()` or an explicit ACK; `ack(message)` is ignored after either batch
decision or an explicit retry; and the first batch-wide ACK/retry decision
wins. A per-message decision made before a later batch-wide call remains
authoritative.

```mermaid
flowchart TD
    P["Backend claims a batch"] --> H["queue(batch, env, ctx)"]
    H --> W["Wait for handler and ctx.waitUntil"]
    W --> R{"Resolve each message"}
    R -->|"explicit message decision"| M["ACK or retry that message"]
    R -->|"otherwise batch decision"| B["ACK or retry by batch intent"]
    R -->|"otherwise handler succeeded"| A["Implicit ACK"]
    R -->|"otherwise JS failed"| X["Implicit retry with backoff"]
    M --> S["Backend settlement"]
    B --> S
    A --> S
    X --> S
    S -->|"NATS"| N["Confirmed ACKs ≤32 concurrent; per-message NAK"]
    S -->|"Embedded"| E["One fenced queue-shard transaction"]
```

## Failure and delivery contract

Explicit decisions survive a later user-code throw or rejected tracked
promise. They do not survive an infrastructure boundary that cannot return a
valid disposition: isolate termination, process exit, internal channel loss,
or lease fencing retries every uncommitted message. NATS continues progress
ACKs while JavaScript runs. Its final `double_ack()` adds a server round trip
per successfully settled message and is bounded to 32 concurrent requests.
An ACK confirmation timeout is ambiguous, so at-least-once redelivery remains
possible.

The confirmation histogram has dedicated sub-millisecond buckets so its
p50/p95/p99 remain useful on loopback without expanding every queue latency
metric. The [paired native-consumer benchmark](../../examples/nats-queue/BENCHMARK-NATIVE-CONSUMER-2026-08-07.md)
measures the latency and CPU/traffic cost at consumer batch sizes 1, 10, and
100.

This is at-least-once transport, not distributed exactly-once execution.
Applications must make externally visible effects idempotent or commit them
through an authoritative inbox/state transition before ACK. A successful NATS
ACK confirmation proves that JetStream accepted the ACK; it cannot atomically
couple an application database write to that ACK.

## Remaining divergences

These are intentionally outside the consumer-parity pass:

| Surface | Current celld behavior |
| --- | --- |
| Message encoding | Producer and consumer bodies are JSON-only; no text, bytes, or V8 structured clone |
| Producer delay | `send(..., { delaySeconds })` is unsupported |
| Producer return value | No Cloudflare `QueueSendResult` |
| `sendBatch()` | Requires an Array and does not enforce Cloudflare's 256 KiB aggregate limit |
| DLQ | celld uses a hidden versioned DLQ envelope, not a named Worker queue binding or delete-without-DLQ policy |
| Concurrency | No `max_concurrency` or autoscaling contract |
| Capacity and retention | Self-hosted limits live under `celld.queues` |
| Extensions | `QueueError`, `retryable`, and `idempotencyKey` are celld-specific |

`max_batch_timeout: 0` is accepted. NATS long-polls for one message and then
opportunistically fetches currently available companions, avoiding an empty
no-wait polling loop. The embedded backend schedules an immediately eligible
partial batch.

## Verification

[`examples/queue-consumer-compat/run-test.sh`](../../examples/queue-consumer-compat/run-test.sh)
runs the same behavior suite against both backends. It covers a queue-only
Worker, startup rejection for a missing handler, frozen object shape and
`Date`, implicit and explicit outcomes, conflict precedence, delay validation,
delayed retry, `waitUntil()` rejection, and a mixed ACK/retry/failure batch.
The paired R1/R3 benchmark additionally verifies exact delivery and accepted
ACK-confirmation counts, while the signed TLS/mTLS R3 gate exercises leader
loss, quorum loss, complete restart, network faults, and process death.
