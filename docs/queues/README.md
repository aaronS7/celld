# Queue production-readiness status

celld's current `queues-nats-v2` foundation durably publishes to file-backed
JetStream before resolving `send()`, uses bounded WorkQueue streams and DLQs,
and supports retries, progress ACKs, graceful shutdown, R3, TLS, quotas,
`celld diagnose`, and queue participation in `/__celld/health`. The current
runtime also supervises publisher, consumer, lifecycle, and connectivity tasks;
emits control-loop heartbeats and OpenMetrics; separates liveness from
readiness; and bounds local enqueue and publish-result waits. The
[production runbook](../nats-queues-production.md) describes the supported
deployment shape today.

Two state stores are not inherently a mistake. It is reasonable for the fleet
bucket to own deployments and Durable Object state while JetStream owns an
independent queue backlog. The correctness problem appears only when **one
logical workflow transition must both commit S3-backed state and publish to
NATS**. Those systems do not share a transaction: either write can succeed
while the other fails, and a timeout can leave the caller unsure whether the
NATS write succeeded. Task 3 makes the durable state change authoritative and
the NATS delivery signal recoverable. A standalone `send()` whose only durable
effect is the queue message does not create that dual-write problem.

These two priority tasks have different operational effects. Runtime
supervision adds no datastore or external service and has low incremental
day-two cost: operators must wire its readiness, metrics, restart policy, and
alerts into their existing service manager and monitoring. It replaces
application-specific watchdogs, but the current whole-process restart policy
increases a node's failure blast radius. The outbox pattern also adds no third
store, but it adds application records, alarms, leases, reconciliation,
retention, and a total-loss redrive runbook. It does not remove the need to
operate S3 and NATS; it makes S3-backed workflow state authoritative and NATS
a recoverable delivery projection, which makes incidents less ambiguous.

## Implementation status

The seven task documents now contain a mix of implemented behavior and external
release gates:

1. [Runtime supervision and metrics](01-runtime-supervision.md) now makes celld
   detect its own dead or stalled publisher and consumer tasks. celld owns
   detection, health degradation, and fatal process exit; the operator owns
   readiness routing, alerting, and service-manager restart; the application
   owns retrying reported publish failures and idempotent handling.
2. [Provisioning credentials](02-provisioning-credentials.md) implements
   plan/diff/reconcile, runtime-only validation, generated permissions, audit,
   and tested credential rotation for the NATS backend.
3. [Transactional outbox and inbox](03-transactional-outbox.md) closes the
   S3-state/NATS delivery gap for workflows that span both stores.
4. [Queue lifecycle tooling](04-queue-lifecycle.md) implements safe
   inspection, pause, drain, DLQ replay, handoff, archive/restore, and deletion
   for the NATS backend.
5. [Failure-domain testing](05-failure-domain-testing.md) implements a local
   TLS/mTLS R3 harness, but its required three-machine production gate remains
   unverified.
6. [Optional embedded backend](06-embedded-backend.md) implements an opt-in
   experimental lower-volume profile over Durable Object SQLite and the
   bucket; its real-provider soak and multi-machine gate remain unverified.
7. [Cloudflare queue consumer compatibility](07-cloudflare-consumer-compatibility.md)
   implements native `queue(batch, env, ctx)` dispatch and per-message
   settlement on both backends; producer/config parity remains a later pass.

The [implementation audit](IMPLEMENTATION-AUDIT.md) maps every acceptance
criterion to implemented, locally verified, external-gate, or future status.

```mermaid
flowchart LR
    F["Current queues-nats-v2 foundation"] --> T1["1. Runtime supervision<br/>implemented"]
    F --> T2["2. Provisioning separation<br/>implemented"]
    F --> T3["3. Outbox and inbox<br/>reference implemented"]
    F --> T7["7. Native queue consumer<br/>implemented"]
    T1 --> O1["Operator rollout<br/>restart, routing, alerts"]
    O1 --> P["Production pilot"]
    T2 --> P
    T3 --> P
    T7 --> P
    P --> T4["4. Lifecycle CLI<br/>implemented"]
    T1 --> T5["5. Test real failure domains"]
    T2 --> T5
    T3 --> T5
    T4 --> T5
    T3 --> T6["6. Embedded backend<br/>experimental"]
    T4 --> T6
    T5 --> G["General-availability gate"]
    classDef priority fill:#ffe8a3,stroke:#8a6700,stroke-width:2px
    class T1,T3 priority
```

Tasks 1, 2, and 4 now need operator adoption rather than another core
implementation pass. A limited production pilot should use all three and adopt
Task 3 in every workflow that promises an atomic state-plus-delivery outcome.
Task 3 still needs platform-managed reconciliation and repair before it is a
generic product primitive. Task 5's real failure-domain run is the production
release gate. Task 6 remains optional and should not delay a NATS deployment
that needs JetStream's throughput and consumer semantics.

## Responsibility boundary

| Concern | celld | Platform operator | Application owner |
| --- | --- | --- | --- |
| Publisher/consumer task dies | Detect, fail health, reject or redeliver safely | Alert and restart or fail over the node | Retry a reported publish failure |
| NATS cluster or disk fails | Surface typed errors and health | Operate R3, capacity, TLS, backup, and restore | Apply workload-specific backpressure |
| Delivery repeats | Preserve at-least-once semantics and stable IDs | Monitor redelivery and DLQ growth | Make effects idempotent or use an inbox |
| State plus queue transition | Provide outbox/reconciliation primitives | Run and monitor the relay | Define the authoritative workflow transition |
| Queue deletion or replay | Supply guarded, auditable operations | Execute policy and retain backups | Approve data disposition and replay safety |

Each document states its own implementation status and remaining boundary.
Local R3 processes are not evidence for independent machine, disk, or zone
failure. The current operational contract remains the
[NATS queue runbook](../nats-queues-production.md).
