# ADR: Distributed queue-control commit and convergence

Status: accepted design for the F-004 decision gate, 2026-08-08. This ADR does
not implement distributed pause, drain, or handoff.

## Context

The NATS runtime now enforces a node-local fence from one atomically observed
`QueueControlSnapshot`. The remaining gap is distributed: the current admin
commands mutate primary-stream metadata without compare-and-set, the existing
KV lock serializes reconcile only, and sampling JetStream counters cannot prove
that every required runtime observed the same control state or drained its
local publisher.

The protocol must preserve the separation between resource generation,
consumer revision, control epoch, operation ID, and the storage revision used
as a CAS token.

## Decision

| Concern | Decision |
| --- | --- |
| Authoritative record | A dedicated `control.<primary-stream-name>` key in the existing namespace admin KV bucket `CELLD_Q_ADMIN_<namespace-prefix>`. Primary-stream metadata becomes a compatibility projection, not the authority. |
| CAS token | The key's JetStream KV subject revision. A commit is one successful `update(key, value, expected_revision)` (or `create` for epoch 1); a rejected expected revision is a stale writer, never a retry with an unguarded put. |
| Control identity | The payload carries a monotonic `control_epoch`, desired ingress/delivery pause, active consumer revision, operation ID, participant snapshot, and a digest. Runtime ACKs cite the epoch, committed KV revision, and digest. |
| Membership authority | The participant set is the commit-time snapshot of signed queue-participant registrations whose corresponding `nodes/<node>.json` lease is live and matches its process generation and object etag. The node lease remains the authority for process identity and fencing; the signed registration proves that session hosts this queue. |
| Acknowledgement record | One signed, idempotent `ack.<primary-stream-name>.<node-hash>.<session-hash>` KV key per participant session. It records the epoch/revision/digest observed, local delivery-fence state, and publisher accepted/settled watermarks. The signer is the process probe key advertised by its node lease. |
| Publisher barrier | Only celld runtimes may publish queue data subjects. Direct application NATS publishers are prohibited by broker ACL and deployment policy; trusted management credentials must not be used as data publishers. For an ingress barrier, each participant stops new admission, snapshots a per-queue accepted watermark, waits for its settled watermark to reach it, then ACKs. |
| Delivery pause | The F-003 local gate and final dispatch recheck remain the safety mechanism. A renewable JetStream consumer `pause_until` may later reduce pull traffic, but it is only an optimization: expiry or controller failure must never bypass the local fence. |
| Completion | An operation is complete only when every snapshotted participant has a valid ACK for the committed tuple, every required publisher watermark is settled, and the operation-specific JetStream postcondition holds. Observation by one node or a stream-metadata update is not completion. |
| Timeout recovery | Timeout never rolls control back automatically because some nodes may already have observed it. The committed desired state remains in force and the operation becomes `timed_out`; a new repair operation must CAS from the current revision. A missing participant can be excluded only after both its signed registration and matching node lease are expired/fenced, with that evidence recorded. |

The namespace admin bucket is provisioned by management credentials. Runtime
credentials receive only these additional capabilities for each declared
queue:

- read the exact control key by direct get and subscribe to its core NATS KV
  subject for live notifications;
- publish signed membership heartbeats and ACK records;
- subscribe to reply inboxes.

They are explicitly denied authority-key writes and stream/consumer
create/update/delete APIs. The live subscription avoids creating an ephemeral
JetStream consumer; direct get on startup, reconnect, and periodically repairs
missed notifications. Wildcard membership/ACK publish grants are safe only
with signature verification; operators should additionally scope credentials
to a node/session subject where their credential issuer supports it.

## State and failure rules

1. An administrator reads the current control entry and a validated membership
   snapshot, constructs epoch `E + 1`, and commits with the entry revision it
   read. Another successful writer makes this CAS fail.
2. A participant atomically installs the committed snapshot locally before it
   ACKs. It fails closed for queue admission if it cannot refresh control or
   retain its membership/node lease past the configured freshness bound.
3. A node joining after the participant snapshot does not delay that epoch,
   but it cannot become queue-ready until it reads the current control tuple,
   installs it, and persists a valid ACK/join record.
4. A participant that dies after commit remains required until its exact
   process lease and registration expire. Node-lease self-fencing prevents the
   expired process from resuming; a new process generation is a joining node.
5. An ACK whose publish response is lost is not lost protocol state: the
   controller reads the durable key and the runtime retries the identical
   signed value. An ACK for another revision, digest, or process session is
   ignored.
6. For ingress pause, drain, and handoff barriers, an ACK is insufficient while
   `publisher_settled < publisher_accepted`. Already accepted publishes may
   finish; none admitted after local observation may enter the barrier.
7. `timed_out` is observable and repairable, not success and not implicit
   abort. Repair, resume, or participant exclusion is a new CAS operation with
   its own operation ID.

## Operation-specific completion

- **Pause:** all participants ACK the requested local ingress/delivery fence;
  ingress pause additionally requires settled publisher watermarks.
- **Drain:** ingress-pause completion precedes checking primary messages,
  consumer pending, and ACK-pending counts at zero. Delivery stays enabled
  while draining unless the operator explicitly requests otherwise.
- **Handoff:** all participants first ACK delivery pause for the old revision;
  old in-flight handlers settle or their claims remain recoverable; a CAS then
  commits the new active revision, and all participants ACK it before delivery
  resumes. Each phase has a distinct epoch.

## Consequences

This design adds a small control protocol rather than strengthening the
meaning of stream metadata. It requires per-queue publisher watermarks,
signed participant/ACK payloads, control-staleness self-fencing, node-lease
enumeration in the coordinator, and explicit operation status. It also makes
dead-node exclusion slower than a hopeful timeout: safety waits for the
existing lease fence.

The following are deliberately rejected:

- primary-stream metadata as authority, because current updates have no
  expected revision and concurrent admins can overwrite each other;
- the reconcile lock as the commit token, because it protects a different
  workflow and its expiry is not a durable control version;
- JetStream `pause_until` as the only fence, because it is time-bounded and
  controller failure can let it expire;
- a counter-only completion test, because it omits participant observation and
  local publisher work;
- automatic rollback on timeout, because it creates a second split-brain
  transition after partial observation.

## Executable decision evidence

```sh
cargo test -p celld distributed_model
CELLD_PROVISIONING_SCENARIO=control-permissions \
  ./examples/nats-queue/run-provisioning-tests.sh
```

The deterministic model rejects a stale CAS writer, gates a post-snapshot
joiner, waits for publisher settlement, requires lease-fence evidence before
excluding a dead participant, and treats a lost publish response as durable
ACK state rather than a lost acknowledgement. The live NATS scenario proves
that the default ACL remains unchanged and that the opt-in prototype permits
exact control observation plus member/ACK persistence while denying authority
mutation and JetStream management.

This evidence validates the decision's state machine and feasible permission
boundary only. The live probe deliberately writes placeholder signatures; it
does not claim that runtime observers, signature validation, membership
leases, publisher watermarks, the CAS coordinator, or timeout repair are
implemented. Those claims stay gated by the separate implementation plan.

## Source audit

- `crates/celld/queue/admin.rs`: `set_pause`, `handoff_command`,
  `acquire_reconcile_lock`, `open_admin_store`, and `permissions_command`.
- `crates/celld/queue.rs`: `QueueControlRegistry`, `publisher_loop`,
  `consumer_loop`, `consume_batch`, and `lifecycle_loop`.
- `crates/celld/ownership_store.rs`: `NodeLeaseWire`,
  `read_node_lease_with`, and `cas_node_lease`.
- `crates/logic/lib.rs`: `NodeLeaseRecord`, node-lease expiry self-fencing, and
  process-generation semantics.
- `examples/nats-queue/runtime-permission-probe.py`: runtime management-denial
  proof extended by F-004 to control observation and ACK persistence.
