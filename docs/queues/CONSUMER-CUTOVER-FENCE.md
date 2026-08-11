# Consumer cutover fence contract

Status: F-001 model, F-002 consumer identity, F-003 node-local enforcement,
and the F-004 distributed-control decision gate complete, 2026-08-08.
Distributed runtime implementation remains in a separate follow-on plan.

This contract separates the queue consumer safety property that one runtime
can enforce from the distributed completion claim that still needs an
authority and membership protocol.

## Terms and transition states

- A **consumer revision** identifies one immutable Worker artifact plus the
  delivery behavior for one logical queue. Its exact inputs are the consumer
  artifact ID, logical queue name, maximum batch size, maximum batch timeout,
  and maximum retries.
- A **control epoch** versions one desired queue-control snapshot. The snapshot
  contains delivery pause and the active consumer revision.
- **Requested** means an administrator has proposed the next snapshot. It does
  not affect dispatch.
- **Committed** means the authoritative control protocol has accepted the
  snapshot. The F-004 ADR chooses a per-queue JetStream KV record and its
  subject revision as the CAS token.
- **Observed** means one runtime node has atomically published that committed
  snapshot to its local dispatch readers.
- **Complete** means every required participant has acknowledged the committed
  epoch and any publisher barrier has passed. The F-004 ADR defines the
  participant, acknowledgement, and timeout-repair contract; celld cannot make
  this claim until the separate implementation plan lands.

These states are intentionally not aliases. In particular, an authority can
commit epoch E before a runtime node observes E, and observing E on one node is
not fleet completion.

## Consumer identity

Fleet loading derives `artifact_id` from the immutable deployment manifest's
script name, module identities, assets, class declarations, required features,
and non-queue Worker metadata. It deliberately removes `raw_metadata.queues`:
stream policies belong to `resource_generation`, while batching and retry
behavior are explicit consumer-revision inputs. A code-only artifact change
therefore changes `consumer_revision` without changing the resource plan, and
a topology-only queue-policy change can change `resource_generation` without
silently redefining the handler.

`QueueConsumerRegistration` carries both identities into the primary and every
co-hosted runtime. Including the logical queue and its delivery configuration
in the revision lets two queues hosted by the same Worker roll independently
when only one queue's behavior changes. The mutable script name selects the
runtime target but is not used as artifact identity.

## Safety properties and linearization points

The desired distributed property is:

> After epoch E commits active consumer revision R2, no R1 handler may begin.

A cached local snapshot cannot prove that property while authoritative commit
and local observation can be separated in time. The F-004 decision makes
completion depend on signed acknowledgements from a commit-time participant
snapshot while retaining the dispatch-time local fence.

The node-local foundation that F-003 can enforce is:

> After a runtime atomically observes epoch E with active revision R2, that
> runtime must not begin an R1 handler.

Its local linearization point is the atomic replacement of the node's observed
`QueueControlSnapshot`. A handler begins only after the runtime re-reads that
snapshot at the last admission point immediately before `queue_service`.
Admission succeeds exactly when delivery is not paused and the candidate
consumer revision equals the snapshot's active consumer revision.

## Work already in each window

- Work whose handler began before the local linearization point may finish and
  settle normally. The local fence does not revoke already-running JavaScript.
- Work pulled by R1 but not yet admitted after the new snapshot is observed is
  NAKed without invoking R1, so JetStream can redeliver it under the active
  revision.
- Redelivery is allowed. This is an at-least-once safety property, not an
  exactly-once or zero-redelivery promise.
- Requested but uncommitted control has no dispatch effect.

## Deterministic counterexample

The unit model in `crates/celld/queue.rs` admits a pull under R1, commits and
locally observes R2, then evaluates two rules at the real runtime boundary:

1. The deliberately broken pre-pull-only rule reuses the earlier admission and
   starts R1, violating the node-local property.
2. The specified dispatch-time predicate re-reads R2 and returns
   `NakRecoverable`, so R1 never starts.

`CELLD_QUEUE_TEST_FAILPOINT=consumer_before_dispatch:freeze` (or the
queue-specific `consumer_before_dispatch:QUEUE:freeze`) stops the
non-production NATS runtime after a batch is claimed and decoded but before
`queue_service` is called. The `return` action NAKs the claimed batch. The
releasable `wait-file=PATH` action records `PATH.entered` and resumes after
`PATH` exists, which lets the R1 lifecycle suite mutate control at this exact
boundary without timing luck.

## Node-local enforcement

The NATS runtime now publishes pause and active consumer revision together in
one `QueueControlSnapshot` per logical queue. A complete lifecycle refresh
replaces the registry in one write, and the same registry gates ingress,
pre-pull admission, and the final pre-dispatch check. A claimed batch that is
paused or stale at the final check is NAKed without invoking the handler.

Status JSON exposes `active_consumer_revisions` and
`control_snapshot_age_seconds`; OpenMetrics exports the corresponding revision
info and snapshot-age gauges. Both surfaces describe a node's observation and
must not be interpreted as a fleet-completion acknowledgement. During
migration the reader accepts legacy `celld.consumer_generation` metadata, but
new plans and handoffs use `celld.consumer_revision`.

## Executable evidence map

| Claim | Deterministic unit evidence | Live NATS evidence |
| --- | --- | --- |
| Artifact or delivery behavior changes revision; topology alone does not | `consumer_artifact_tracks_code_but_not_queue_control_metadata`, `consumer_revision_tracks_artifact_and_every_delivery_input`, and `resource_generation_and_per_queue_consumer_revisions_are_independent` | The focused lifecycle scenario builds and compares four queue plans before starting NATS. |
| Pause and revision are installed as one local observation | `control_registry_replaces_pause_and_revision_atomically` | The held post-pull batch is released only after both status endpoints return delivery pause and revision A in the same snapshot. |
| A stale or paused claimed batch cannot start a handler | `pre_pull_only_rule_violates_the_observed_cutover_fence` | The releasable `consumer_before_dispatch` seam proves the processed count does not move after observation. |
| Fenced work remains recoverable | `DispatchEligibility::NakRecoverable` assertions in the cutover model | The lifecycle scenario requires an accepted NAK metric and subsequent redelivery after resume. |
| Local revision and snapshot freshness are observable without implying completion | `queue_health_exports_observed_revision_and_snapshot_age` and `local_observation_is_not_a_distributed_commit_barrier` | The lifecycle scenario checks both `/__celld/queues/status` and `/__celld/metrics` before and after handoff. |

Run the fast local proof with:

```sh
cargo test -p celld consumer_revision
cargo test -p celld control_registry
cargo test -p celld observed_cutover_fence
CELLD_LIFECYCLE_SCENARIO=cutover \
  ./examples/nats-queue/run-lifecycle-tests.sh
```

The [example README](../../examples/nats-queue/README.md) records the expected
`PASS` output and the separate distributed-decision proof commands.

## Distributed extension

The implemented distributed protocol now uses the KV CAS record defined by
[`DISTRIBUTED-QUEUE-CONTROL-ADR.md`](DISTRIBUTED-QUEUE-CONTROL-ADR.md) for
authority, fleet membership, runtime acknowledgements, publisher quiescence,
and timeout repair. Primary-stream metadata is a bounded compatibility
projection, not a completion barrier. The remaining
[`DISTRIBUTED-QUEUE-CONTROL-IMPLEMENTATION-PLAN.md`](DISTRIBUTED-QUEUE-CONTROL-IMPLEMENTATION-PLAN.md)
contains only the independent-machine production qualification gate.
