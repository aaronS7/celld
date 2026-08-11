# Task 2: Separate provisioning credentials

Status: implemented for the NATS backend. The resource-plan, privileged
reconcile, runtime-only startup, permission generation, audit, and rolling
credential tests pass locally; production issuance remains an operator task.

## Problem

Every queue-enabled celld process currently calls JetStream
`create_or_update_stream` for the primary and DLQ streams and creates the
durable pull consumer during startup. The same `.creds` file then remains in a
long-running process that only needs to publish, pull, and ACK. That makes
startup convenient, but gives every runtime node permission to alter durable
queue infrastructure and increases the impact of a node compromise.

Concurrent startup is also acting as the control plane. Although the desired
stream configuration is validated, there is no separate plan, approval, audit,
or maintenance window for a quota or replica change.

## Desired outcome

A short-lived, privileged reconciler creates and updates the exact resources
derived from deployment metadata. Ordinary celld processes use namespace-
scoped runtime credentials and perform only read-only validation, publishing,
pulling, progress/final ACKs, and NAKs.

```mermaid
flowchart LR
    M["Deployment manifests"] --> R["Privileged queue reconciler"]
    A["Provisioning credential"] --> R
    R --> J["JetStream streams and durable consumers"]
    C["Runtime credential"] --> N["celld runtime nodes"]
    N -->|"publish, pull, ACK, inspect"| J
    N -.->|"management denied"| J
```

The reconciler and runtime must share one resource-planning implementation so
hashed names, subjects, limits, replica counts, duplicate windows, and consumer
configuration cannot drift.

## Implemented operator flow

`celld queues plan` produces a validated, generation-bound JSON resource plan.
`diff` classifies each field as safe in place, requires drain, or unsupported;
`reconcile` applies the plan under a namespace JetStream KV lock and records
the actor, generation, namespace digest, time, and change count. Repeating the
same plan and racing two reconcilers are both tested as idempotent.

Production celld startup defaults to `CELLD_NATS_MODE=runtime`: it opens and
validates existing streams and consumers but never creates them. Development
auto-provisioning is explicit and is refused in production. Missing and
mismatched resources fail startup with stable `QUEUE_RESOURCE_MISSING` or
`QUEUE_RESOURCE_MISMATCH` diagnostics.

`celld queues permissions` emits the exact subject allowlist and explicit
JetStream management denies for a plan. The authorization test proves those
runtime credentials can inspect, publish, pull, ACK/NAK, and consume while a
direct management probe and lifecycle mutation are denied. Three runtime-only
nodes process work, then rotate one at a time from an old overlapping user to a
new user before the old user is revoked. The TLS R3 gate separately exercises
runtime, server/client certificate, and CA rotation.

Distributed-control access is now part of the supported generated runtime
policy by default. It adds exact control direct-get/live-subscription, direct
readback of the runtime's own idempotent member/ACK keys, member/ACK writes,
and exact direct-gets for both the lifecycle record and its current-operation
record per declared queue. No lifecycle wildcard or completed-operation
history is readable. Lifecycle, control-authority, operation, audit,
reconcile-lock, applied-generation, and JetStream management writes are
explicitly denied. The live probe validates the lifecycle record, proves the
exact current-operation read succeeds with a missing record, attempts
forbidden mutations of both keys, and proves privileged readback is
byte-identical afterward. Issuers can further scope member/ACK writes and
readback to one hashed node/session suffix. The `--legacy-only` switch exists
for an explicitly staged old-runtime rollout;
`--distributed-control-prototype` remains only as a compatibility alias.
Signed-record validation, the live capability gate, overlapping credential
rotation, revocation, lifecycle generation/repair evidence, and authoritative
operations under the replacement credential all pass in the provisioning and
distributed-control suites.

celld does not issue NATS operator/account credentials or move signing keys;
the platform operator still owns secret storage, account policy, revocation,
and production rotation windows.

## Implementation design

### Stage A: Resource plan

- Extract a pure `QueueResourcePlan` from the current provisioning code.
- Include logical queue, hashed namespace identifiers, primary and DLQ stream
  configurations, durable consumer configuration, and a deployment generation.
- Add a read-only plan/diff command with machine-readable output. Redact seed
  URL credentials and never print credential file contents.
- Classify changes as safe in place, requires drain, or destructive/unsupported.

### Stage B: Privileged reconciliation

- Add an explicit reconcile command or control-plane job that consumes the
  plan and applies it idempotently.
- Serialize reconciliation per fleet namespace and record who applied which
  deployment generation.
- Refuse incompatible changes rather than replacing streams. Never delete a
  primary stream or DLQ as an incidental consequence of deployment rollback.
- Reconcile before marking the corresponding deployment active.

### Stage C: Runtime-only startup

- Add a mode in which startup opens existing streams and consumers, validates
  their complete configuration, and fails with an actionable diff when they
  are missing or incompatible.
- Retain the current persistence-ACK, pull, progress-ACK, NAK, DLQ transfer,
  and health behavior.
- Make development auto-provisioning an explicit non-production profile, not
  a silent fallback when runtime credentials are insufficient.

### Stage D: Least privilege and rotation

- Issue separate provisioning and runtime users, preferably scoped to one NATS
  account and celld namespace.
- Generate and integration-test the exact JetStream API and subject allowlists
  against the supported NATS version; do not rely on a hand-written example as
  the security contract.
- Keep account signing keys offline as required by the production runbook.
- Support overlapping runtime credential rotation through a rolling celld
  restart, then revoke the old user. Test CA and client-certificate rotation as
  separate procedures.

## Acceptance criteria

- A fresh namespace can be fully created by the reconciler, after which three
  runtime-only nodes start and process messages.
- Runtime credentials cannot create, update, or delete a stream or consumer,
  even if a node invokes the JetStream management API directly.
- Runtime credentials can publish, pull, issue progress/final ACKs and NAKs,
  transfer to the DLQ, and run the intended health inspection.
- Missing resources and every material configuration mismatch fail startup
  with a stable, machine-readable reason.
- Re-running the same plan is idempotent; two attempted reconcilers cannot
  corrupt or partially replace resources.
- Runtime credential and CA rotation complete without message loss or stopping
  more than one R3/celld member at a time.
- Audit output ties the applied resource generation to the deployment and
  never contains secrets.

## Responsibilities

- **celld maintainers:** resource-plan library, reconcile/runtime modes, drift
  validation, stable diagnostics, and authorization integration tests.
- **platform operators:** NATS account policy, credential issuance and storage,
  reconcile execution, rotation, audit retention, and emergency revocation.
- **application owners:** declare queue limits and consumer settings in the
  deployment; review changes that require draining or can alter retention.
