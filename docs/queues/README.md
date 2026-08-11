# Queue production-readiness status

celld's current `queues-nats-v2` foundation durably publishes to file-backed
JetStream before resolving `send()`, uses bounded WorkQueue streams and DLQs,
and supports retries, progress ACKs, graceful shutdown, R3, TLS, quotas,
`celld diagnose`, and queue participation in `/__celld/health`. The current
runtime also supervises publisher, consumer, lifecycle, and connectivity tasks;
emits control-loop heartbeats and OpenMetrics; separates liveness from
readiness; bounds local enqueue and publish-result waits; and implements
lease-anchored, CAS-backed distributed pause, drain, and consumer handoff. The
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
   for the NATS backend, plus the durable lifecycle record, observe-only
   detector, retained-stream consumer dormancy, and bounded publisher
   activation barrier, resumable archive/delete/restore operations, and
   capacity/terminal accounting from IQ-002 through IQ-007. IQ-008’s local
   R1/R3 transition matrix passes; its production soak, pilot SLO, and
   intended-environment evidence remain open.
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

## Idle queue lifecycle

The authoritative [idle-lifecycle plan](IDLE-QUEUE-LIFECYCLE-PLAN.html) now
marks IQ-002 through IQ-007 complete. The implemented foundation includes:

- digest-sealed per-queue records in durable administration KV, with explicit
  state, independent numeric generation, policy, activity, operation lease,
  desired-config digest, archive pointer, and corruption evidence;
- fail-closed decoding plus `lifecycle-describe` and exact-guard
  `lifecycle-repair` commands;
- a supervised, read-only idle observer with complete veto labels and stable
  observation windows;
- queue status and OpenMetrics for state, activity age, prediction, stable
  observation count, vetoes, and activation-hint outcomes;
- an opt-in privileged lifecycle controller that uses signed fleet control to
  fence delivery, deletes only the durable consumer, retains the stream, and
  persists the exact dormancy tuple;
- post-persistence activation hints plus retained-stream polling recovery,
  exact consumer recreation, generation fencing, and an always-active rollback;
- one `ensure_materialized` boundary for every lifecycle-enabled publish,
  fail-closed handling for absent or invalid materializations, and per-queue
  coalescing behind one activation leader;
- event IDs fixed before local enqueue and preserved across ambiguous ACK
  retries;
- one configurable absolute publish deadline spanning admission, persistence,
  activation, and result delivery, with barrier/latency status and metrics;
- digest-sealed archive/delete/restore operation records with one resumable
  operation ID, phase-specific crash recovery, immutable manifests, exact
  deletion postconditions, and fail-closed corruption evidence; and
- primary/DLQ capacity pressure and recovery headroom, explicit logical-expiry
  DLQ records, reason-specific terminal counters, and dependency-failure
  accounting.

The real provisioning example proves queue-exact runtime reads, denied writes,
a policy generation bump despite reusing `deploy-1`, partial-record
normalization, stale/unconfirmed repair rejection, and successful CAS repair.
The normal demo shows live veto evidence:

```sh
cargo build -p celld
./examples/nats-queue/run-demo.sh
./examples/nats-queue/run-provisioning-tests.sh
./examples/nats-queue/run-lifecycle-tests.sh
./examples/nats-queue/run-hibernation-s3-tests.sh
CELLD_DQC_REPLICAS=1 ./examples/nats-queue/run-distributed-control-tests.sh
CELLD_DQC_REPLICAS=3 ./examples/nats-queue/run-distributed-control-tests.sh
```

For a dormant lifecycle-enabled queue, a durable ACK is necessary but publish
success waits for `active` state and validation of the exact consumer. R1 and
local R3 prove one leader under 100 concurrent lost-ACK publishers, exact
100-message sequence accounting, explicit 500 ms deadline failures, and
stable-ID settlement after later activation.

IQ-006 persists each hibernation phase before the next external effect. The
local lifecycle suite crashes and resumes archive, delete, and restore after
every durable phase and after the lifecycle effect commits but before its
current-operation phase advances. The MinIO run proves manifest-last publication,
object-store outage takeover, exact deletion, and restore. IQ-007 fixes the
70/90 percent capacity thresholds and makes logical expiry a durable
`failure_kind=expired` DLQ outcome before source settlement.

IQ-008’s deterministic transition matrix now passes in R1 and local R3. It
covers the ACK/idle boundary, publish during quiescing, concurrent dormant and
hibernated wakes, S3 validation loss, stale restore leases, corrupt operation
records, hibernated configuration change, and restored-primary leader loss.
The R3 restore resumes one operation in one lifecycle generation, clears the
consumed archive pointer, and settles 100 publishers exactly once. Automated
stream hibernation stays disabled until a production-shaped observe-only and
dormant-mode soak establishes pilot activation-latency, backlog-recovery, and
accounting budgets, then repeats the evidence on independent machines against
the intended object store.

## Consumer cutover and distributed control

The queue lifecycle stack now contains both the final node-local dispatch
fence and the distributed completion protocol built on top of it:

- The [consumer cutover-fence contract](CONSUMER-CUTOVER-FENCE.md) defines
  immutable artifact identity, per-queue consumer revisions, the atomic local
  control snapshot, final pre-dispatch admission, and recoverable NAK behavior.
- The accepted [distributed queue-control ADR](DISTRIBUTED-QUEUE-CONTROL-ADR.md)
  selects KV CAS authority, lease-anchored participants, signed ACKs, publisher
  watermarks, and explicit timeout repair. Those semantics are implemented in
  the runtime and lifecycle coordinator.
- The remaining-gate
  [distributed-control plan](DISTRIBUTED-QUEUE-CONTROL-IMPLEMENTATION-PLAN.html)
  and its [Markdown form](DISTRIBUTED-QUEUE-CONTROL-IMPLEMENTATION-PLAN.md)
  now contain only Q-011 production qualification. Completed implementation
  evidence lives in the [audit](IMPLEMENTATION-AUDIT.md) and executable suite.
  Legacy, armed, dual-write authoritative, and KV-only authoritative modes
  support a staged rollout without silently promoting stream metadata back to
  authority.

The [NATS example README](../../examples/nats-queue/README.md) provides focused
commands and expected `PASS` output for the node-local fence, least-privilege
permissions, and the full R1/R3 distributed-control failure suite.

```sh
CELLD_DQC_REPLICAS=1 ./examples/nats-queue/run-distributed-control-tests.sh
CELLD_DQC_REPLICAS=3 ./examples/nats-queue/run-distributed-control-tests.sh
```

The local R3 test includes real JetStream KV and restored-primary leader loss,
disk rejoin, recovery of the same committed drain operation after coordinator
death, and same-operation hibernated restore with exact publisher accounting.
The remaining production release gate is the same protocol on independent
machines, disks, routes, and the intended object store.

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
