# NATS queue binding

This example exercises the experimental `queues-nats-v2` binding. A public
`POST /enqueue` calls `env.TASKS.send()`. celld waits for a JetStream
persistence ACK, pulls the message through the queue's durable consumer, and
delivers a native `queue(batch, env, ctx)` event to the same Worker. Untouched
messages are implicitly ACKed on success; handlers can ACK or retry each
message independently, and exhausted retries transfer to a durable DLQ.

The normal deployment configuration is in `wrangler.jsonc`. It declares:

- `TASKS`, a producer with one fleet-wide consumer;
- `BACKLOG`, a producer-only queue used to demonstrate capacity rejection;
- `EXPIRING`, a consumer-backed TTL queue whose expired work is terminally
  recorded in its DLQ;
- byte and message limits under `celld.queues` for all queues; and
- an explicitly observe-only lifecycle policy for `TASKS`
  (`dormancy_enabled: false`): a 30-minute quiet threshold, three one-minute
  evidence windows, and archive/delete disabled.

Production nodes use the same `CELLD_NATS_URLS` and immutable
`CELLD_NATS_NAMESPACE`. They also default to three JetStream replicas and
require TLS. See the [production runbook](../../docs/nats-queues-production.md)
for credentials, storage sizing, and service configuration. The scripts here
are isolated local tests and intentionally run NATS without TLS.

## Single-server demo

Build celld and install `nats-server` and `jq`, then run:

```sh
cargo build -p celld
./examples/nats-queue/run-demo.sh
```

The script starts a temporary file-backed JetStream server and one local celld
process. It verifies:

- one-message and batch publishing through the Worker binding;
- stable application idempotency keys suppress repeated single and batch
  publishes, and retain the first payload if a caller incorrectly reuses a
  key for different content;
- mixed-key batches and invalid keys fail before persisting any work;
- persistence before the producer receives success;
- explicit per-message retry is redelivered with a higher attempt number;
- exhausted work is persisted in the DLQ;
- a producer-only queue is provisioned;
- the 70 percent capacity watermark is observable before the hard limit, with
  explicit remaining recovery headroom;
- a full stream rejects new work as `QueueError` code `QUEUE_FULL` without
  affecting readiness or the other queue;
- logical expiry persists a stable, inspectable `failure_kind=expired` DLQ
  record before settling the source message;
- the final supervised component status remains live and ready; and
- lifecycle status explains why the recently active consumed queue cannot yet
  quiesce, while the producer-only queue carries an explicit `no_consumer`
  veto. OpenMetrics exports the same state and reason labels.

## Cluster demo

The second script starts three temporary JetStream servers with R3 streams and
two celld processes:

```sh
./examples/nats-queue/run-cluster-demo.sh
```

It verifies that two celld nodes share work without broadcasting it, SIGTERM
hands an in-flight message to the remaining worker, an R3 stream elects a new
leader and keeps accepting work after that NATS member stops, the member can
rejoin with current replicas, and queued work survives a complete three-node
NATS restart.

## Idle lifecycle record and observe-only proof

The normal demo also exercises the completed IQ-002/IQ-003 foundation. Its
final status contains a valid, generation-bound lifecycle record for each
queue and a read-only observation. Recent activity, pending work, ACK-pending
work, DLQ depth, and a producer-only queue's missing consumer appear as stable
veto labels; no observer path changes queue state.

The provisioning harness adds real JetStream KV, ACL, generation, corruption,
and repair evidence:

```sh
cargo build -p celld
./examples/nats-queue/run-provisioning-tests.sh
```

The lifecycle-specific success lines are:

```text
PASS permission shape: lifecycle and current-operation direct-gets are queue-exact, lifecycle writes are denied, and legacy-only omits distributed control
PASS live ACL: runtime read valid control/lifecycle records, persisted member/ACK records, and could not mutate lifecycle, authority, or management state
PASS lifecycle generation: policy-only reconcile advanced generation 1 -> 2 while deploy-1 and live resources stayed unchanged
PASS lifecycle repair: partial state failed closed, corruption evidence was sealed, stale/unconfirmed guards failed, and exact CAS repair activated generation 4
```

The final repair check uses only the script's fresh temporary namespace. An
explicitly confirmed privileged fixture writes a partial record, then the
public operator workflow proves its behavior: `lifecycle-describe` reports
`repair_required`, reconcile seals the invalid record's SHA-256 evidence,
describe emits exact revision/generation/digest guards, and
`lifecycle-repair` independently verifies live resource parity before one KV
CAS. Missing confirmation and a stale generation both fail without changing
the record.

For an existing repair-required queue, use the guard values from:

```sh
celld queues lifecycle-describe --plan queue-plan.json --queue jobs
```

Then pass those exact values to `celld queues lifecycle-repair` with
`--confirm-repair-required`. Runtime credentials can run the exact direct read
but cannot write lifecycle state; repair requires provisioner/operator
authority. The normal example deliberately leaves dormancy off; enable it only
with the authoritative controller described below.

## Retained-stream consumer dormancy

IQ-004 is exercised by the distributed-control harness rather than the normal
demo. Its generated plan sets `lifecycle.dormancy_enabled` to `true`, starts
two authoritative runtimes, and operates the privileged controller:

```sh
celld queues lifecycle-controller \
  --plan queue-plan.json --poll-seconds 1 --timeout-seconds 30
```

The controller waits for the configured stable idle proof, commits a signed
fleet delivery fence, deletes only the durable consumer, and records the exact
control operation/epoch/revision/digest before reporting `dormant`. The stream
and publish subject remain present. A runtime publish receives its JetStream
persistence ACK before emitting a queue-exact activation hint; a controller
that misses that hint recovers by polling the retained backlog.

Use `--always-active` for a one-shot or continuously supervised rollback, or
set `CELLD_QUEUE_DORMANCY_ROLLBACK=on`. The override recreates and validates
every opted consumer and resumes fleet delivery without changing policy.
Runtime credentials can send only the exact hint and read the exact lifecycle
and current-operation records; consumer and lifecycle mutation remains
provisioner-only.

## Publisher materialization barrier

IQ-005 moves lifecycle activation into the binding's publish boundary. Every
lifecycle-enabled `send()` and `sendBatch()` fixes its final event IDs before
enqueue and obtains an `ensure_materialized` permit before touching the raw
JetStream subject. A retained dormant stream can accept the durable message,
but the call now stays pending until lifecycle state returns to `active` and
the exact consumer validates. One local leader emits the post-ACK hint and
polls; concurrent callers coalesce behind it. `archiving` and `hibernated`
block before persistence, while repair-required or unknown state fails closed.

The whole operation inherits one absolute deadline, including local admission,
persistence-ACK retries and backoff, barrier lock wait, activation polling, and
result delivery:

```sh
# Default 180000; accepted range 100..600000 milliseconds.
CELLD_QUEUE_PUBLISH_DEADLINE_MS=180000 celld --bucket s3://NAME
```

Expiry is returned as retryable `QueueError` code `QUEUE_TIMEOUT`; it is never
converted to success merely because the message became durable. Stable IDs
make caller retries deduplicate that ambiguous durable result. Queue status and
OpenMetrics expose barrier leader/coalesced/ready/blocked/timeout counts and
activation latency. IQ-006 makes archive/delete/restore durable and resumable;
automatic stream hibernation remains disabled until IQ-008 completes its
production-shaped soak, pilot SLO, and intended-environment gates.

## Durable hibernation operations

IQ-006 stores a digest-sealed operation record before every archive, delete,
and restore effect. An expired lease can be taken over without changing the
operation ID or the logical lifecycle generation for that transition; the
operation lease’s own generation plus lifecycle KV revision/digest changes
fence stale owners. Completed effects are rechecked idempotently, while
corruption or a stale lifecycle generation fails closed before destructive
work. A verified restore commits `active` and clears the consumed archive
pointer in the same lifecycle CAS.

The default lifecycle suite crashes after every durable phase of all three
operations and after each lifecycle-CAS/current-operation handoff, then resumes
against the same file-backed R1 resources:

```sh
cargo build -p celld
./examples/nats-queue/run-lifecycle-tests.sh

# Run the same queue-resource proof with local R3 streams.
CELLD_LIFECYCLE_REPLICAS=3 ./examples/nats-queue/run-lifecycle-tests.sh
```

The S3-compatible wrapper additionally starts MinIO and a reversible fault
proxy. It proves immutable snapshot objects, manifest-last visibility, an
outage after the data objects but before the manifest, expired-lease takeover,
exact deletion, and restore:

```sh
./examples/nats-queue/run-hibernation-s3-tests.sh
```

Neither local process topology is the independent-machine release gate.

## Capacity and terminal accounting

IQ-007 keeps JetStream's hard `DiscardNew` limit and adds pure, exact pressure
policy: warning begins at 70%, critical at 90%, and exhausted begins at the
declared byte or message limit. `/__celld/queues/status` exposes primary and
DLQ ratios, absolute headroom, recovery-headroom ratio, pressure, and sample
time. OpenMetrics exports the corresponding
`celld_queue_capacity_ratio`, `celld_queue_capacity_headroom_ratio`,
`celld_queue_capacity_pressure`, and
`celld_queue_capacity_sample_age_seconds` families.

`max_age_seconds` is a logical consumer-enforced TTL. It requires a consumer;
celld disables native JetStream max-age deletion so expired work is first
written to the DLQ as `failure_kind=expired`, then source-ACKed. Metrics keep
expiry, ordinary DLQ transfer, and dependency failures separate through
`celld_queue_terminal_records_total` and
`celld_queue_dependency_failures_total`. The normal demo exercises both the
four-message 70%/hard-limit boundary and the durable expiry envelope.

## Consumer revision and cutover-fence proof

The lifecycle harness has a focused `cutover` scenario for the revision and
node-local dispatch contract:

```sh
cargo build -p celld
CELLD_LIFECYCLE_SCENARIO=cutover \
  ./examples/nats-queue/run-lifecycle-tests.sh
```

It emits one `PASS` line for each externally observable claim:

```text
PASS revision identity: artifact and delivery changes rotate; topology-only changes do not
PASS observability: status and OpenMetrics expose the local revision and snapshot age
PASS dispatch fence: pause observed after pull prevented handler start and NAKed for redelivery
PASS handoff: both nodes observed revision B, only revision B dispatched new work
Queue cutover fence example succeeded.
```

The first check builds four real queue plans and compares their revisions and
resource shapes. The fence check then stops revision A after JetStream has
delivered a message but immediately before the Worker handler can start. While
the batch is held, it pauses delivery and waits until both runtimes expose one
snapshot containing that pause and revision A. Releasing the seam must leave
the handler count unchanged, record an accepted NAK, and redeliver the same
recoverable work after resume. Finally, handoff moves the observed revision to
B and proves that only the B runtime starts subsequent handlers.

Set `CELLD_LIFECYCLE_REPLICAS=3` to run the same proof on a local three-member
JetStream cluster. Omit `CELLD_LIFECYCLE_SCENARIO` to continue through the full
pause, restart, archive/restore, DLQ, drain, and delete lifecycle suite.

This focused scenario deliberately uses the development compatibility
projection to isolate the **node-local fence**. By itself it is not a CAS
commit or a fleet-completion barrier. The exact local safety boundary is in the
[cutover-fence contract](../../docs/queues/CONSUMER-CUTOVER-FENCE.md); the
authoritative distributed proof is the next section.

## Distributed-control implementation and failure proof

The generated runtime ACL includes the supported distributed-control envelope
by default. The focused provisioning scenario proves exact control watch/get,
queue-exact lifecycle and current-operation direct-gets, node/session member
and ACK persistence/readback, and denial of lifecycle, authority, or
JetStream management writes; `--legacy-only` verifies the staged old-runtime
shape:

```sh
CELLD_PROVISIONING_SCENARIO=control-permissions \
  ./examples/nats-queue/run-provisioning-tests.sh
cargo test -p celld distributed_model
```

The full harness requires `nats-server`, MinIO, `mc`, `jq`, `curl`, and Python.
It runs the same authoritative workflow against R1 and a three-member R3
JetStream cluster:

```sh
cargo build -p celld
CELLD_DQC_REPLICAS=1 ./examples/nats-queue/run-distributed-control-tests.sh
CELLD_DQC_REPLICAS=3 ./examples/nats-queue/run-distributed-control-tests.sh
```

It proves, through deterministic live failure windows:

- signed lease-backed membership, startup join ACKs, lost-response readback,
  notification-drop repair, and capability-gated authority activation;
- admitted/pre-PubAck publisher settlement and post-snapshot join behavior;
- coordinator restart after the KV CAS and explicit concurrent-writer conflict;
- dead-node exclusion only after registration and matching node-lease expiry;
- three separately resumable handoff epochs, S3 lease loss, process
  self-fencing, and recovery of the old claim by only revision R2;
- overlapping runtime credential rotation and old-user revocation;
- dual-write authority deactivation, reconcile, and safe reactivation before
  compatibility retirement;
- KV-only compatibility retirement followed by a runtime restart and new
  authoritative operations;
- controller-restarted drain from the same durable operation, completing only
  after fleet ingress settlement and repeated stable-zero samples;
- in R3, KV leader loss during a frozen CAS, replacement election, and current
  replica recovery from the killed server's existing disk; and
- opt-in retained-stream dormancy: fleet fencing, consumer deletion, an
  offline-controller first publish, polling recovery of the missed hint, a
  live-hint second cycle, exact accounting/generation checks, and always-active
  rollback;
- 100 simultaneous idempotent first publishes with injected lost ACK
  responses: one local barrier leader, one lifecycle generation advance, and
  exactly 100 JetStream sequences; and
- a 500 ms inherited deadline: two explicit timeout failures retain one
  deduplicated message, which later activates and settles once.
- an operator-paused hibernated queue: publish fails before any unauthorized
  wake request or raw-subject access;
- S3 loss after opening the restore archive but before immutable-manifest
  validation: the same operation remains resumable instead of sealing a
  dependency outage as corruption;
- 100 simultaneous publishers while both streams are absent: one restore
  generation and one local materializer recreate exact resources before all
  callers succeed, with exact sequence and handler accounting;
- in R3, restored-primary leader loss after the durable primary-restored phase:
  a replacement is elected, the killed replica rejoins from disk, and the same
  operation completes in one lifecycle generation with no retained archive
  pointer;
- a plan change while hibernated: desired resources materialize, generation and
  digest advance, the old archive is invalidated, and activation requires the
  exact repair guard; and
- a corrupt durable restore record while the stream is absent: inspection
  exposes sealed repair evidence, restore refuses to resume, and publishing
  remains fenced.

The final local IQ-004 through IQ-008 transition evidence includes:

```text
PASS R1 consumer dormancy fenced every runtime, deleted the consumer, and retained the stream
PASS R1 first wake-up publish was durable, blocked until recreation, and polling recovered a missed hint
PASS R1 100 concurrent first publishes used one materializer, stable retry IDs, and exact accounting
PASS R1 materialization timeout failed explicitly and a stable event ID prevented false success or duplication
PASS R1 always-active rollback rematerialized every opted queue without changing its plan
PASS R1 hibernated publisher preserved an operator pause and emitted no wake request
PASS R1 S3 loss during restore validation stayed hibernated and resumable instead of sealing false corruption
PASS R1 100 hibernated publishers waited absent-stream-safe, restored once, and settled exactly once
PASS R1 hibernated configuration change advanced generation and digest, invalidated the old archive, materialized desired resources, and required an exact repair guard
PASS R1 corrupted durable operation was visible, non-resumable, and publisher-fenced
```

An R3 run emits the corresponding lines and additionally proves:

```text
PASS R3 primary leader loss during restore elected a replacement and resumed the same operation
PASS R3 100 hibernated publishers waited absent-stream-safe, restored once, and settled exactly once
```

The second line includes the strengthened final state check: one lifecycle
generation, a complete durable restore operation, and `record.archive == null`.

Set `CELLD_KEEP_TEST_DIR=1` to preserve logs and JetStream/MinIO data after a
run. The protocol contract and completed DQC-001–010 evidence map are in the
[implementation plan](../../docs/queues/DISTRIBUTED-QUEUE-CONTROL-IMPLEMENTATION-PLAN.md);
the [ADR](../../docs/queues/DISTRIBUTED-QUEUE-CONTROL-ADR.md) remains the
authority for record and failure semantics. Local R3 is not a substitute for
the external independent-machine production gate.

## Local benchmark

`run-benchmark.sh` starts one temporary file-backed NATS server (or three with
`BENCH_REPLICAS=3`) and one celld process, provisions four logical queues,
warms the runtime, and emits one JSON result document:

```sh
cargo build --release -p celld
./examples/nats-queue/run-benchmark.sh >queue-benchmark.json
```

The producer-only `benchmark-acks` queue isolates persistence-ACK measurements
from consumer work. Three work queues configure consumer batch sizes 1, 10,
and 100 and each measure publish rate, handler rate, delivery latency,
confirmed-consumer-ACK p50/p95/p99, and time until JetStream confirms the
stream is drained. The default scenarios are 500 sequential `send()` calls,
5,000 32-way concurrent calls, 10,000 messages in 100-message `sendBatch()`
calls, and 10,000 end-to-end messages for each consumer batch size. Override
them with `BENCH_SEQUENTIAL_MESSAGES`, `BENCH_CONCURRENT_MESSAGES`,
`BENCH_BATCH_MESSAGES`, `BENCH_WORK_MESSAGES`, and `BENCH_PAYLOAD_BYTES`.

The result also records NATS startup time, celld startup plus stream
provisioning time, stream/consumer counts, retained JetStream bytes, disk use,
process CPU/RSS, and aggregate NATS protocol message/byte counters.
`operationAckMs` measures the time the Worker awaited each `send()` or
`sendBatch()` promise; `clientTotalMs` includes the surrounding HTTP request.
Because celld's JavaScript clock currently has 1 ms resolution, the Python
standard-library probe also measures individual requests with a nanosecond
monotonic clock over one keep-alive connection. It reports a matched no-op HTTP
distribution, the full HTTP-to-persistence-ACK distribution, and their
estimated difference. Set its sample count with `BENCH_ACK_PROBE_MESSAGES`.
The benchmark uses `CELLD_WORKERS=1` because its observation map is
intentionally process-local. Its deployment-shaped configuration is in
`wrangler.benchmark.jsonc`.

These are loopback measurements. Production TLS, network latency, multiple
consumers, and real handler work must be benchmarked on the intended topology
before choosing capacity targets. Set `BENCH_REPLICAS=3` to start three local
NATS processes and run the same matrix against R3 streams; the default is `1`
for a fast development baseline.

See the [observed local R1/R3 results](BENCHMARK.md) for the methodology,
measured ranges, resource use, and interpretation limits from this VM.
The [native-consumer comparison](BENCHMARK-NATIVE-CONSUMER-2026-08-07.md)
contains the paired legacy/native results, confirmed-ACK distributions, and
raw artifact paths.

The demo and test scripts use temporary directories and clean up their processes and data.
The Worker's `/processed` array exists only to make these demos observable; it
is not durable application storage. A real handler must write idempotently to
its database or Durable Object before its handler and tracked work resolve.
