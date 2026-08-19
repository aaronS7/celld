# Task 4: Queue lifecycle tooling

Status: implemented for the NATS backend and covered by R1 and local R3
integration tests. Commands are dry-run-first where data movement or deletion
is destructive.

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

`celld queues` now provides `list`, `describe`, `pause`, `resume`, `drain`,
`dlq-list`, `dlq-replay`, `handoff`, `archive`, `restore`, and `delete` from an
exact resource plan. Lifecycle mutations write structured audit entries to the
namespace administration store.

Pause and active-consumer generation live in primary-stream metadata. Every
runtime refreshes that state once per second, rejects paused ingress before a
publish, and stops pulls while delivery is paused or its deployment generation
is inactive. The lifecycle suite observes both runtime nodes converge after
pause, resume, handoff, a complete NATS restart, archive/restore, and final
resume; local R1 and R3 runs pass.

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

### Stage D: Version handoff and deletion

- Give consumer ownership a deployment generation. Pause old dispatch, settle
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
- Pause state is fleet-wide and survives celld and NATS restarts.
- Drain cannot report success while a primary message, pending delivery, or
  ACK-pending delivery remains.
- A crash at any DLQ replay step leaves either the DLQ source or a deduplicated
  durable primary copy; it never ACKs the only durable copy first.
- Consumer handoff under load produces no intentional concurrent old/new
  dispatch and preserves at-least-once recovery of in-flight work.
- Delete defaults to dry-run, cannot use wildcards, rejects stale confirmation
  tokens, and records backup and DLQ decisions.
- Lifecycle commands have authorization, structured audit events, and
  integration tests against R1 development and R3 production shapes.

## Responsibilities

- **celld maintainers:** logical-resource resolution, lifecycle state machine,
  safe replay ordering, handoff protocol, command/API authorization, and tests.
- **platform operators:** access policy, drain and backup execution, retention,
  maintenance windows, and audit review.
- **application owners:** approve ingress interruption, idempotency and replay
  policy, handler-version compatibility, and final data disposition.
