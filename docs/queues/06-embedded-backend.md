# Task 6: Optional embedded queue backend

Status: implemented as an opt-in experimental backend; local and bucket-backed
conformance tests pass. The measured envelope is documented, but the real
multi-machine release gate remains unverified.

## Problem

JetStream gives celld durable persistence ACKs, efficient pull consumers,
leases through ACK waiting, redelivery, DLQs, limits, and replication. It also
adds a separately operated stateful cluster whose queue payloads are not in the
fleet bucket. Small installations may prefer lower infrastructure overhead even
if they accept a lower throughput ceiling.

Putting one message in one raw S3 object is not by itself a queue. celld would
still need an ordered ready index, atomic claims, visibility leases, lease
renewal, redelivery, capacity accounting, DLQ transfer, wakeups, and cleanup.
Bucket listing and polling would add latency and request cost without solving
those concurrency rules.

## Desired outcome

Offer an explicit `embedded` profile for modest workloads while retaining
`nats` for sustained throughput and independently scalable consumers. The
embedded backend stores queue indexes and leases in sharded, single-writer
Durable Object SQLite state and uses celld's existing replication, output-gate,
alarm, and bucket wake mechanisms. It does not scan S3 to find work.

```mermaid
flowchart TD
    W["Worker queue binding"] --> Q["Backend-neutral queue contract"]
    Q --> N["NATS JetStream backend"]
    Q --> E["Embedded backend"]
    E --> S["Fixed queue-shard Durable Objects"]
    S --> L["SQLite messages, indexes, leases, and DLQ"]
    L --> D["celld durability and output gate"]
    D --> B["Fleet S3-compatible bucket"]
    S --> A["Durable alarm and wake entry"]
```

Both profiles should expose persistence before `send()` succeeds, bounded
storage, at-least-once delivery, retries, DLQ-before-source-removal, graceful
shutdown, and the same application-visible error categories. Ordering and
throughput guarantees must be stated separately for each profile.

This backend removes the NATS infrastructure dependency; it does not by itself
make two different Durable Objects transactional. A workflow state change in
one object and an enqueue into a queue-shard object still needs Task 3's outbox
and reconciliation unless both records are committed in the same SQLite
transaction.

## Implemented slice

Set `CELLD_QUEUE_BACKEND=embedded` to use the same JSON `send()` and
`sendBatch()` bindings without NATS. celld creates fixed named queue-shard
Durable Objects with SQLite ready, leased, dedupe, and DLQ tables; enqueues,
claims, settlements, and DLQ transfers use fenced transactions. Production
startup requires fleet-bucket replication and the Durable Object output gate.
The shard invokes the target's native `queue(batch, env, ctx)` handler through
a host-authorized private capability; it is not an ordinary Service binding or
a public HTTP convention. Mixed per-message ACK/retry decisions settle in one
shard transaction.

The implementation also provides:

- fixed, validated shard identity with explicit migration required for a
  shard-count change;
- stable application idempotency keys, per-shard message/byte limits, reserved
  DLQ capacity, expiry, retries, lease renewal, pause/resume, and redrive;
- durable alarms for partial-batch deadlines, ready work, lease expiry, and
  retention cleanup, with no S3 polling for dispatch;
- embedded status and OpenMetrics fields without pretending NATS connectivity
  exists;
- crash, graceful-shutdown, output-gate, forced bucket-restore, S3 latency and
  outage, duplicate, retry, poison, DLQ-full, redrive, and lease-fencing tests.

The [embedded benchmark](../../examples/embedded-queue/BENCHMARK.md) found
1,779–2,217 messages/s through durable drain for a short 1,000-message,
256-byte, one-shard burst on the test VM. The matched local NATS R1 range was
9,346–12,987 messages/s. Four embedded shards were slower on two CPUs, so one
shard is the default and the backend remains experimental.

The backend does not make application effects exactly once, reshard online,
or remove the need for Task 3 when workflow state and queue state occupy
different Durable Objects. Long-duration Tigris soak, compaction/restore cost,
and the operator-provided multi-machine gate are still release requirements.

## Implementation design

### Stage A: Semantic contract and backend boundary

- Extract producer, consumer, health, diagnostics, limits, and lifecycle
  interfaces from the NATS-specific manager without weakening its current
  behavior.
- Build one conformance suite covering stable IDs, ambiguous outcomes,
  at-least-once delivery, progress, retry exhaustion, durable DLQ transfer,
  capacity rejection, pause/drain, and shutdown.
- Document where backend behavior intentionally differs before exposing a
  configuration switch.

### Stage B: One-shard prototype

- Model a queue shard as a named Durable Object with SQLite rows for payload,
  enqueue sequence, availability time, attempts, lease owner/expiry, state, and
  byte accounting. Add indexes for ready and expired-leased work.
- Atomically enqueue the payload and update message/byte counters in one shard
  transaction; resolve `send()` only after celld's durability gate succeeds.
- Claim a bounded batch in one transaction, renew leases while a handler runs,
  and atomically release, complete, or transfer exhausted work to a DLQ table.
- Use stable message and lease generations so late ACKs cannot complete a newer
  lease.

### Stage C: Wakeups and sharding

- Arm the shard's durable alarm for the earliest ready or lease-expiry time and
  use the existing bucket wake-entry mechanism so an idle shard can hibernate.
- Dispatch bounded batches without bucket polling. On activation, recover
  expired leases before claiming new work.
- Choose a fixed shard count per logical queue at creation and hash stable
  message keys to shards. Treat resharding as an explicit drain/migration, not
  a deployment-side surprise.
- Define whether consumers merge shards fairly and whether keyed ordering is a
  supported guarantee.

### Stage D: Limits, recovery, and cost gate

- Enforce logical-queue and per-shard byte/message/age ceilings without an
  unbounded cross-shard scan. Reserve headroom for DLQ data explicitly.
- Add shard health, oldest age, ready/leased counts, alarm state, replication
  lag, retries, and DLQ metrics to the Task 1 model.
- Test owner handoff, process death at each transaction/durability boundary,
  alarm recovery, S3 outage, restore, poison messages, and full capacity.
- Benchmark S3 request volume, replicated bytes, enqueue ACK latency, handler
  rate, idle cost, shard hotspots, and recovery against the NATS benchmark on
  the intended provider.

## Acceptance criteria

- The same backend conformance suite passes for NATS and embedded profiles,
  with documented exceptions rather than hidden semantic differences.
- A successfully acknowledged embedded enqueue survives owner loss and VM
  restart; every claimed-but-unfinished message becomes available after its
  lease expires.
- A late or duplicated ACK cannot remove work owned by a newer lease.
- An idle queue hibernates and wakes for ready or expired work without periodic
  S3 listing.
- Declared limits reject new work deterministically and do not allow the DLQ to
  exhaust unreserved state silently.
- Multi-VM fault tests account for every acknowledged message and demonstrate
  duplicate-safe application effects.
- Published benchmarks state a supported workload envelope and total storage,
  request, CPU, and operational cost. The embedded profile remains opt-in until
  that envelope is measured.

## Responsibilities

- **celld maintainers:** semantic contract, backend abstraction, shard schema,
  lease and alarm correctness, conformance/fault tests, and profile docs.
- **platform operators:** choose the profile, size bucket and local resources,
  monitor the supported envelope, and plan any drain/reshard migration.
- **application owners:** supply stable idempotency or sharding keys, keep
  payloads within limits, make handlers duplicate-safe, and choose NATS when
  workload demands exceed the embedded profile.
