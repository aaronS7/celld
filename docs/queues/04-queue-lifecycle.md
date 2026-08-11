# Task 4: Queue lifecycle tooling

Status: the existing NATS administration lifecycle plus idle-lifecycle
packages IQ-002 through IQ-007 are implemented and locally verified. IQ-008,
the external production-evidence gate, remains open after its local R1/R3
transition-failure matrix passed.
Commands are dry-run-first where data movement or deletion is destructive.

## Problem

The current binding creates or validates a bounded primary stream, DLQ, and at
most one durable consumer configuration from deployment metadata. It does not
provide celld-level list/describe, pause, drain, replay, handoff, or deletion
operations. The production runbook therefore requires direct NATS inspection
for maintenance and warns against wildcard cleanup.

Direct administration is especially risky because physical stream and subject
names are hashed, a logical queue owns two streams, delivery is at least once,
and deleting or replaying data can create irreversible loss or duplicate
application effects.

## Desired outcome

Operators manage a logical queue through guarded celld operations. Every
operation resolves the exact namespace-scoped resources, reports its effect,
is idempotent where possible, and leaves an audit record.

```mermaid
stateDiagram-v2
    [*] --> Declared
    Declared --> Active: reconcile
    Active --> Paused: pause ingress and delivery
    Paused --> Active: resume
    Paused --> Draining: drain primary
    Draining --> Paused: primary empty
    Paused --> Archived: snapshot and detach deployment
    Archived --> Deleted: confirmed exact-resource deletion
    Deleted --> [*]
```

Pausing delivery and pausing ingress are distinct primitives. A safe drain for
decommissioning first closes ingress, then waits for both queued and ACK-
pending work to reach zero. DLQ disposition is an explicit, separate choice.

## Implemented operator surface

`celld queues` now provides `list`, `describe`, `lifecycle-describe`,
`lifecycle-repair`, `pause`, `resume`, `drain`, `dlq-list`, `dlq-replay`,
`handoff`, `archive`, `restore`, and `delete` from an exact resource plan.
Lifecycle mutations write structured audit entries to the namespace
administration store.

Authoritative plans store pause, active consumer revision, operation identity,
epoch, and the frozen participant set in the namespace administration KV
bucket. Every mutation uses the current KV revision as CAS input. Runtimes
direct-get and watch that record, atomically install it before readiness or
ACK, reject paused ingress before admission, stop pulls while delivery is
paused or the revision is inactive, and recheck the same snapshot immediately
before handler dispatch. Stale claimed work is NAKed for recoverable
redelivery.

`pause`, `resume`, and `handoff` report `complete` only after signed ACKs from
the frozen, lease-validated participant set (or explicit post-self-fence
exclusions). Ingress completion also requires every participant's accepted
publisher watermark to settle. `drain` obtains that distributed ingress
barrier first, leaves delivery active, then requires repeated stable-zero
primary, pending, and ACK-pending samples. A replacement controller resumes the
same committed drain operation after a crash and must still prove those
samples. Handoff is three durable epochs: pause R1, install R2 while paused,
then resume R2. Durable operation records support controller restart, timeout,
and explicit repair without guessing a rollback.

Legacy and armed plans support staged rollout. Immediate stream-metadata
mutation is available only with `--development --compatibility-immediate`;
authoritative operation never treats metadata observation as fleet completion.
After the capability and local R1/R3 migration gates pass, a `--kv-only`
authoritative plan can retire the bounded metadata projection and restart
without it.

DLQ replay persists a stable-ID primary copy before deleting its selected DLQ
source. Archive and restore cover both exact streams, validate a manifest,
size, and SHA-256, refuse overwrite, and default to dry-run. Delete requires
paused ingress, an empty primary or explicit data-loss override, an exact
deployment generation, a fresh describe token, and an explicit DLQ decision.
Wildcard logical queue selection is rejected.

The CLI is the current authorization boundary: NATS credentials decide whether
the caller can inspect or mutate resources. A hosted multi-tenant policy API,
paginated DLQ export beyond the current bounded scan, and application approval
workflow remain control-plane work rather than queue-state correctness gaps.

## Idle-cost lifecycle foundation (IQ-002 and IQ-003)

Each logical queue now has a digest-sealed record at
`lifecycle.<physical-stream>` in the durable namespace administration KV. The
record carries the explicit lifecycle state, an independent numeric
generation, the caller's deployment label, policy thresholds, plan-change
activity, operation lease, desired configuration digest, optional archive
pointer, and repair evidence. Numeric generation advances for every desired
configuration change even if an operator reuses the same deployment label.
Reconcile advances the durable digest only after every primary stream, DLQ,
and consumer has accepted the plan.

Untrusted bytes are decoded fail-closed. Unknown schemas or states, partial
JSON, invalid transition shapes, and digest mismatches project only as
`repair_required`; none can be reported active. Reconcile preserves the raw
SHA-256 as evidence in a newly sealed repair-required record. Operators can
inspect the record and its exact repair guards with:

```sh
celld queues lifecycle-describe --plan queue-plan.json --queue jobs
```

Repair is intentionally not a blind overwrite. The command requires the
revision, numeric generation, and configuration digest emitted by describe,
plus an explicit confirmation:

```sh
celld queues lifecycle-repair \
  --plan queue-plan.json --queue jobs \
  --expected-revision 34 --expected-generation 3 \
  --expected-config-digest SHA256 \
  --confirm-repair-required
```

While holding the namespace reconcile lock, celld independently compares the
live primary, DLQ, and consumer with the plan, recomputes the desired digest,
and performs one exact KV CAS. A stale revision, generation, digest, missing
confirmation, invalid unsealed record, or live configuration mismatch is a
hard failure. Successful repair increments generation again, clears repair
evidence, seals the active record, and writes an administration audit event.
Generated runtime credentials can direct-get only the exact per-queue
lifecycle record and explicitly deny lifecycle KV writes.

The supervised `idle_observer` remains read-only. It combines the record with
accepted ingress, settlement, redelivery, primary and consumer counters,
in-flight handlers, DLQ depth, resource health, consumer presence, operation
leases, and the desired configuration digest. A pure detector requires the
configured number of observations separated by complete windows; clock
regression, boundary flapping, or any incomplete evidence resets or vetoes the
prediction. Stable reason labels appear in queue status and OpenMetrics:

- `celld_queue_lifecycle_state`
- `celld_queue_last_activity_seconds`
- `celld_queue_idle_stable_observations`
- `celld_queue_idle_prediction`
- `celld_queue_idle_veto_total`

The local demo exposes real vetoes, and the provisioning test proves exact ACL
shape, denied mutation, generation advancement under a reused label,
fail-closed corruption normalization, stale/unconfirmed repair rejection, and
successful guarded repair against a real JetStream KV. This observer remains
read-only; only the separately operated IQ-004 controller may act on its
evidence.

## Consumer dormancy (IQ-004)

Consumer dormancy is opt-in per queue and remains disabled by default:

```json
{
  "lifecycle": {
    "dormancy_enabled": true,
    "idle_after_seconds": 1800,
    "observation_window_seconds": 60,
    "stable_observations": 3
  }
}
```

It requires an authoritative distributed-control plan and a privileged,
separately supervised controller:

```sh
celld queues lifecycle-controller \
  --plan queue-plan.json --poll-seconds 1 --timeout-seconds 30
```

After a complete idle proof, the controller CAS-claims `quiescing`, commits a
fleet-wide `dormancy_pause` epoch, and waits for every frozen runtime to fence
delivery and drain in-flight handlers. It records the exact operation ID,
epoch, KV revision, and digest, deletes only the durable consumer, then CASes
the lifecycle record to `dormant`. The primary stream and stable publish
subject remain materialized. Runtime consumer loops drop stale handles while
fenced and reopen and validate the recreated consumer before dispatch resumes.

Every successful runtime publish first receives its JetStream persistence ACK.
Only then does it emit a queue-exact core-NATS activation hint. The hint is an
optimization rather than authority: malformed, cross-queue, or wrong-subject
hints are ignored, and polling the retained stream recovers a missed hint or an
offline controller. Activation checks the stored dormancy tuple before any
JetStream mutation, recreates and validates the exact consumer, commits a
`dormancy_resume` epoch, waits for fleet acknowledgement, and finally returns
the lifecycle record to `active`. A newer operator control tuple wins; the
controller rematerializes the consumer without overwriting that intent.

Runtime credentials can publish only the exact activation-hint subjects and
direct-get each queue's exact lifecycle and current-operation records. They
receive no lifecycle wildcard or completed-operation-history read, and remain
explicitly denied lifecycle, control-operation, stream, and consumer
management writes. Status, describe, and readiness treat consumer absence as
intentional only in `quiescing`, `dormant`, and `activating` states.

Rollback is immediate and does not rewrite the plan:

```sh
celld queues lifecycle-controller --plan queue-plan.json --once --always-active
# Equivalent process-wide override:
CELLD_QUEUE_DORMANCY_ROLLBACK=on celld queues lifecycle-controller --plan queue-plan.json
```

The R1 and local R3 distributed-control suites prove consumer deletion with
stream retention, a durable first publish while the controller is offline,
poll recovery of the missed hint, a live-hint second cycle with exact
accounting and generation advancement, and always-active rollback.

## Publisher activation barrier (IQ-005)

Every lifecycle-enabled NATS publish now crosses one `ensure_materialized`
boundary before it can touch the raw data subject. `active` validates the exact
stream and consumer. `quiescing`, `dormant`, and `activating` validate the
retained landing stream, permit the durable write, and then withhold success
until lifecycle state is `active` and the exact consumer validates.
`archiving` and `hibernated` block before publishing; `repair_required` and
unknown state fail closed. There is no lifecycle-enabled direct-publish
fallback.

The binding fixes every final event ID before local enqueue. Explicit
idempotency keys therefore survive caller retries, generated IDs survive
internal persistence-ACK retries, and an injected lost ACK response republishes
the same bytes under the same JetStream message ID. After the durable ACK, one
per-queue local barrier leader emits the activation hint and polls lifecycle
state; concurrent followers coalesce behind its validation result.

One absolute Tokio deadline covers local queue admission, persistence-ACK
attempts and backoff, materialization-lock wait, activation polling, and result
delivery. `CELLD_QUEUE_PUBLISH_DEADLINE_MS` defaults to 180,000 ms and accepts
100–600,000 ms. Expiry returns retryable `QUEUE_TIMEOUT`; a message that became
durable before expiry is never reported as a false success. Status and
OpenMetrics expose leader/coalesced/ready/blocked/timeout outcomes plus
activation latency through `materialization_barriers`,
`celld_queue_materialization_barriers_total`, and
`celld_queue_activation_seconds`.

The R1 and local R3 suites prove a controller-offline durable publish remains
blocked until exact recreation, 100 concurrent lost-ACK publishes elect one
local materializer and add exactly 100 stream sequences, and repeated 500 ms
caller retries retain one durable message before later activation and
single settlement. Automated stream hibernation remains disabled until IQ-008
qualifies the complete transition system under production-shaped failures.

## Durable hibernation operations (IQ-006)

Archive, delete, and restore now run as digest-sealed operations in the
namespace administration KV. The current record stores one operation ID,
kind, phase, lifecycle generation and revision, lease owner/generation/deadline,
archive object pointers and checksums, destructive or restore postconditions,
and repair evidence. Every phase is a validated monotonic successor written by
exact CAS. An expired lease can transfer ownership without replacing the
operation ID. Hibernation-operation lease generations and lifecycle KV
revision/digest changes fence stale owners without minting another logical
lifecycle generation for the same transition. Invalid bytes and unsafe archive
evidence fail closed as `repair_required`.

Archive writes immutable primary and DLQ snapshot chunks, seals their
descriptors, and publishes `manifest.json` last. Restore validates the manifest
digest, namespace, generation, desired configuration, every chunk checksum,
and final stream/consumer shape before atomically committing `active` and
clearing the consumed archive pointer. If a process stops after that lifecycle
CAS but before the separate operation record advances, the retry recognizes
the exact generation-bound postcondition and resumes the same operation.
The durable operation record—not the cleared pointer—then carries the
`lifecycle_committed → complete` boundary. Delete rechecks the authorized lifecycle generation immediately
before each destructive phase and persists an exact absent-resource
postcondition before committing `hibernated`.

The R1 lifecycle harness injects a crash after every durable archive, delete,
and restore phase and between each lifecycle effect CAS and operation-phase
advance, then verifies same-ID resumption and unchanged message
accounting. It also changes generation after delete authorization but before
resource deletion and proves both stream and consumer survive. The dedicated
MinIO harness adds immutable-object, manifest-last, severed-S3 takeover,
delete, and restore evidence:

```sh
./examples/nats-queue/run-lifecycle-tests.sh
./examples/nats-queue/run-hibernation-s3-tests.sh
```

## Capacity and terminal accounting (IQ-007)

The observe-only loop now records primary and DLQ byte/message utilization,
remaining headroom, pressure class, and sample age. Pressure is computed by a
pure integer-boundary policy: warning begins at 70 percent, critical begins at
90 percent, and exhausted means a declared message or byte ceiling has been
reached. Runtime JSON and OpenMetrics expose those samples, edge-triggered
`queue_capacity_pressure` warnings, hard `QUEUE_FULL` outcomes, and separate
dependency-failure counters.

`max_age_seconds` is a logical queue TTL, not native JetStream deletion.
Native max-age is disabled because it cannot produce a per-message settlement
record. A TTL policy therefore requires a consumer; after the server timestamp
reaches the inclusive deadline, celld durably writes the stable message ID and
`failure_kind=expired` envelope to the queue's DLQ, then confirms the source
ACK. The same terminal metrics distinguish ordinary retry-exhausted DLQ
records from expiry and separately expose persistence, source settlement,
ambiguous ACK, encoding failure, and persistence failure.

`run-demo.sh` observes a 70-percent warning on a four-message queue before the
hard rejection, inspects the exact expiry DLQ envelope, and checks JSON and
OpenMetrics for capacity, expiry, DLQ, and dependency metric families.

## Local transition-failure matrix (IQ-008)

The combined R1 and local R3 distributed-control suite now passes the
ACK/idle reset boundary, publish during quiescing, 100-way dormant and
hibernated activation, S3 loss during restore validation, expired-lease
takeover, corrupt operation fencing, and configuration change while
hibernated. R1 also proves that archive, delete, and restore recover when the
lifecycle effect is durable but the current-operation record still carries the
preceding phase. The R3 case additionally kills the restored primary stream’s Raft
leader after the primary-restored phase, elects a replacement, rejoins the
killed replica from its existing disk, and resumes the same durable operation.
The final state advances exactly one lifecycle generation, carries no archive
pointer or restore lease, and all 100 publishers persist and settle exactly
once.

This is deterministic single-VM protocol evidence. IQ-008 remains open for a
production-shaped observe-only and dormant-mode soak, explicit pilot
activation-latency and backlog-recovery SLOs, and independent-machine execution
against the intended S3-compatible object store and network paths. Automated
stream hibernation remains disabled until those gates pass.

## Implementation design

### Stage A: Inventory and describe

- Add logical queue list/describe output containing deployment generation,
  policies, physical primary/DLQ names, message and byte use, leaders and
  replicas, consumer pending/ACK-pending/redelivery state, and pause state.
- Reuse the same namespace hashing and resource plan as provisioning.
- Provide stable JSON for automation and a human-readable default. Keep this
  read-only operation available to runtime or dedicated observer credentials.

### Stage B: Pause, resume, and drain

- Implement delivery pause without deleting the durable consumer. Stop new
  pulls, allow a bounded grace period for in-flight handlers, then NAK remaining
  deliveries for another node or later resume.
- Implement ingress pause that makes `send()` and `sendBatch()` fail with a
  stable, retryable `QUEUE_PAUSED` error before accepting new work.
- Define `drain` as ingress paused plus primary stream messages, consumer
  pending, and consumer ACK-pending all reaching zero. Report the blocking
  counters continuously and allow cancellation without losing messages.
- Store desired pause state in the celld control plane, not only in one
  process's memory, so all fleet nodes agree after restarts.

### Stage C: DLQ inspection and replay

- Support bounded listing/export and selection by source message ID, failure
  kind, failure time, and attempt count.
- Replay by durably publishing to the primary before ACKing the DLQ copy. Use a
  stable replay ID so ambiguous retries inside JetStream's duplicate window do
  not fan out copies.
- Preserve the original metadata and add replay provenance. Offer dry-run and
  rate limits; never make “replay all” the default.
- Require the application owner to confirm that the handler's effects are
  idempotent before replay.

### Stage D: Revision handoff and deletion

- Give consumer ownership a per-queue consumer revision. Pause old dispatch, settle
  or NAK in-flight messages, activate the new handler, then resume the same
  durable backlog without two versions intentionally processing together.
- Make archive produce named primary and DLQ backups using JetStream's supported
  snapshot/restore path.
- Permit deletion only by exact logical queue and generation after ingress is
  paused, the primary is drained or an explicit data-loss override is recorded,
  DLQ disposition is recorded, and a fresh describe token is confirmed.
- Delete the primary, DLQ, and consumer as an explicit transaction-like plan;
  on partial failure, report remaining exact resources for safe retry.

## Acceptance criteria

- Operators can map every logical queue to exactly one expected primary, DLQ,
  and optional durable consumer without consulting raw NATS names.
- Pause state is durable, atomically observed by each runtime, and survives
  celld and NATS restarts; authoritative completion is backed by the committed
  KV tuple, frozen participants, signed ACKs/exclusions, and publisher barriers.
- Drain cannot report success while a primary message, pending delivery, or
  ACK-pending delivery remains.
- A crash at any DLQ replay step leaves either the DLQ source or a deduplicated
  durable primary copy; it never ACKs the only durable copy first.
- Consumer handoff under load produces no intentional concurrent old/new
  dispatch and preserves at-least-once recovery of in-flight work.
- Delete defaults to dry-run, cannot use wildcards, rejects stale confirmation
  tokens, and records backup and DLQ decisions.
- Lifecycle commands have authorization, structured audit events, and
  integration tests against R1 and local R3 topologies.
- Durable lifecycle records reject stale CAS writers, advance an independent
  generation on desired-policy changes, and expose corruption only as
  repair-required until an exact-guard repair verifies live materialization.
- Observe-only idle prediction writes no queue state, labels every veto, and
  requires separated stable windows before predicting a transition.
- Consumer dormancy is opt-in, fences every runtime before deleting only the
  consumer, retains the stream, and records the exact control tuple as durable
  evidence.
- The first dormant publish is durably ACKed before its activation hint;
  polling recovers missed hints, repeated cycles preserve accounting, and an
  always-active override rematerializes every opted queue.
- Every lifecycle-enabled publish reaches the raw subject only through
  `ensure_materialized`; absent-stream states cannot use a direct-publish
  fallback.
- One local materializer coalesces 100 concurrent first publishers, and stable
  event IDs preserve exact JetStream sequence accounting across lost-ACK
  retries.
- One inherited request deadline covers persistence and activation; expiry is
  an explicit `QUEUE_TIMEOUT`, never publish success before exact consumer
  readiness.
- Archive, delete, and restore resume the same durable operation after every
  phase boundary; corrupt evidence cannot become ready and a generation change
  stops deletion before its first destructive step.
- Capacity status exposes byte/message headroom before hard rejection, and a
  TTL expiry or ordinary dead-letter transfer persists a reason-specific DLQ
  terminal record before source settlement.

## Responsibilities

- **celld maintainers:** logical-resource resolution, lifecycle state machine,
  safe replay ordering, handoff protocol, command/API authorization, and tests.
- **platform operators:** access policy, drain and backup execution, retention,
  maintenance windows, and audit review.
- **application owners:** approve ingress interruption, idempotency and replay
  policy, handler-version compatibility, and final data disposition.
