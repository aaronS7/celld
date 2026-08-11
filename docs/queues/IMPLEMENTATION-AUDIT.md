# Queue production-readiness implementation audit

Audit date: 2026-08-08

This audit maps the acceptance criteria in Tasks 1–7 to the current code and
test evidence. It deliberately separates a local deterministic result from a
production claim.

## Status key

| Status | Meaning |
| --- | --- |
| **Implemented** | The behavior exists in this branch. |
| **Locally verified** | An automated local test exercised the behavior. |
| **External gate pending** | The implementation or harness exists, but the required production-shaped environment has not been run. |
| **Future/platform work** | The document describes a control-plane or product capability that is not implemented generically. |

```mermaid
flowchart LR
    T1["Task 1<br/>runtime supervision"] --> P["Production queue profile"]
    T2["Task 2<br/>least-privilege provisioning"] --> P
    T3["Task 3<br/>outbox and inbox reference"] --> P
    T4["Task 4<br/>lifecycle CLI"] --> P
    T7["Task 7<br/>native queue consumer"] --> P
    P --> T5["Task 5<br/>real failure-domain gate"]
    T3 --> T6["Task 6<br/>optional embedded backend"]
    T5 -. "three-machine run pending" .-> GA["Production release decision"]
    T6 -. "provider soak pending" .-> GA
```

## Overall status

| Task | Implementation | Local evidence | Remaining boundary |
| --- | --- | --- | --- |
| 1. Runtime supervision | Implemented for NATS and embedded queue runtime components | Deterministic return, panic, freeze, pending-publish, and restart tests; local TLS/R3 fault cases | The service manager must detect a whole-process freeze and restart celld; production SLO/alerts remain operator policy |
| 2. Provisioning credentials | Implemented for the NATS backend | Plan/diff/reconcile, supported distributed-control runtime permissions, audit, concurrency, and rolling credential tests | Production credential issuance, signing-key custody, and rotation execution remain operator-owned |
| 3. Transactional outbox/inbox | Implemented as an application reference workflow | Local and bucket-backed crash-window, duplicate, fencing, reconciliation, and NATS-rebuild tests | Not yet a generic celld-managed primitive; reconciler sharding, repair CLI, retention, and external-effect idempotency remain |
| 4. Queue lifecycle | Existing NATS administration lifecycle and idle-lifecycle IQ-002 through IQ-007 implemented; IQ-008 local transition matrix verified | Legacy lifecycle R1/R3, signed distributed control, durable lifecycle catalog/repair, observe-only detector, retained-stream dormancy/wake/rollback, bounded publisher materialization, resumable hibernation phases, MinIO outage recovery, R1/R3 combined transition faults, terminal capacity/expiry accounting, real-provider ACL/generation/corruption proof, and 110 library tests (109 passed plus one intentionally ignored live-S3 test) | IQ-008 production-shaped observe-only/dormant soak, pilot activation/backlog SLOs, independent-machine/intended-object-store qualification, hosted authorization/approval API, and richer DLQ filtering/export remain |
| 5. Failure domains | Local TLS/mTLS R3 harness and signed-result pipeline implemented | Fourteen deterministic single-VM cases pass | Required run on three independent machines/disks/failure domains and the intended bucket is unverified |
| 6. Embedded backend | Implemented as opt-in experimental backend | Local and bucket-backed conformance, restore/fault tests, and repeated short benchmarks | Multi-machine gate, real-provider soak, compaction/restore envelope, and production SLO are unverified |
| 7. Cloudflare consumer compatibility | Native module-Worker dispatch and per-message settlement implemented on both backends | Shared compatibility suite plus paired R1/R3 loss, ACK-confirmation, performance, and resource benchmark | Producer payload/config parity and service-worker syntax remain intentionally out of scope; confirmed ACKs add measured NATS CPU/traffic |

## Task 1: Runtime supervision

| Requirement | Status | Evidence or qualification |
| --- | --- | --- |
| Observe publisher, consumer, connectivity, and lifecycle task completion or panic | **Implemented; locally verified** | Queue tasks run under the supervisor-owned `JoinSet`; deterministic failpoints cover return and panic. |
| Detect an internally alive but stalled control loop | **Implemented; locally verified** | Components pulse state-specific heartbeats; the watchdog checks a ten-second deadline once per second; freeze failpoints exercise the fatal path. |
| Distinguish liveness, readiness, dependency outage, and fatal runtime state | **Implemented; locally verified** | `/__celld/live`, `/__celld/ready`, and compatibility health expose separate states. NATS outages fail readiness without forcing a reconnect restart loop. |
| Bound publisher admission and completion waits | **Implemented; locally verified** | Pending bytes and bounded channel admission apply before one absolute request deadline spanning persistence-ACK retries, materialization coalescing, activation polling, and result delivery. Expiry produces retryable `QUEUE_TIMEOUT`. |
| Reject or resolve pending work after fatal publisher loss | **Implemented; locally verified** | Fatal shutdown aborts remaining tasks and drops the publisher receiver; the supervision suite checks pending promise rejection. |
| Export component, transition, latency, error, and backlog metrics | **Implemented; locally verified** | Status snapshots and OpenMetrics cover component states, heartbeat age, transitions, ACK latency, failure classes, and backend state. |
| Restart safely after a fatal internal task | **Implemented; locally verified** | celld exits non-zero after bounded shutdown; the test restarts the process and processes work. In-process publisher replacement remains intentionally unsupported. |
| Survive a frozen whole process | **External responsibility** | An internal watchdog cannot run if the process/runtime is frozen. A service manager, readiness routing, and crash-loop alert are required. |

Task 1 owns detection for celld's internal queue publisher. Application code
does not need to implement that watchdog, but it must await `send()`, retry
reported retryable outcomes with bounds, and tolerate an ambiguous publish.

## Task 2: Provisioning credentials

| Requirement | Status | Evidence or qualification |
| --- | --- | --- |
| Derive an exact, generation-bound resource plan from deployment metadata | **Implemented; locally verified** | `celld queues plan` emits validated JSON used by runtime and reconciliation paths. |
| Classify safe, drain-required, and unsupported changes | **Implemented; locally verified** | `celld queues diff` reports field-level change classes. |
| Serialize and audit privileged reconciliation | **Implemented; locally verified** | Reconcile uses a namespace JetStream KV lock; idempotent and concurrent runs are tested and audited. |
| Start production runtime without management privileges | **Implemented; locally verified** | Runtime mode only opens and validates resources; missing or mismatched resources fail with stable codes. |
| Permit data-plane operations while denying management | **Implemented; locally verified** | Generated allowlists and the authorization probe cover publish, pull, ACK/NAK, health inspection, queue-exact lifecycle/current-operation reads, and denied lifecycle or management writes. |
| Rotate credentials and certificates without message loss | **Locally verified** | Runtime-user overlap is covered by provisioning tests; TLS R3 covers client/server certificate and CA rotation locally. |
| Issue and custody production credentials | **External responsibility** | NATS operator/account setup, signing keys, secret distribution, revocation, and maintenance approval remain operator work. |

## Task 3: Transactional outbox and inbox

| Requirement | Status | Evidence or qualification |
| --- | --- | --- |
| Atomically commit authoritative job state and pending delivery intent | **Implemented; locally verified** | The reference Durable Object writes the job and outbox event in one SQLite transaction behind the bucket output gate. |
| Publish a stable logical event ID | **Implemented; locally verified** | Queue bindings accept `idempotencyKey`; celld derives `Nats-Msg-Id` from it. |
| Recover a crash before or after an ambiguous publish | **Implemented; locally verified** | Durable alarms retry pending events, and tests cover process death and a dropped persistence response after JetStream accepted the message. |
| Make repeated delivery harmless to authoritative state | **Implemented; locally verified** | Inbox leases and attempt-token fencing prevent an old or duplicated attempt from committing a second terminal transition. |
| Repair missing intents, alarms, and expired work independently | **Implemented; locally verified** | A global reconciler scans registered workflows and tests recover missing alarms, stale publication, and expired attempts. |
| Rebuild delivery signals after total NATS loss | **Implemented as a reference; locally verified** | The isolated test replaces JetStream state and republishes non-terminal authoritative work. Rebuild must fence the old cluster. |
| Make external side effects exactly once | **Application responsibility** | Payments, email, and other APIs still need the stable event ID as their own idempotency key or must accept duplicates. |
| Provide a generic platform-managed outbox | **Future/platform work** | The current workflow is a production reference pattern. Each application still defines its schema, retention, terminal states, leases, and repair policy. |
| Scale reconciliation independently of job intake | **Future/platform work** | The current global reconciler is a singleton registered on the job-creation path; production needs partitioning and decoupled registration/repair. |
| Reconstruct NATS-only DLQ/history after total loss | **Not guaranteed** | Only signals derivable from authoritative Durable Object state are rebuildable. Copy DLQ disposition, payload/history, and required ordering state into authoritative storage if those must survive. |

The resulting contract is **at-least-once transport with effectively-once
authoritative state transitions**, not a distributed exactly-once guarantee.

## Task 4: Queue lifecycle

| Requirement | Status | Evidence or qualification |
| --- | --- | --- |
| Map logical queues to exact primary, DLQ, and consumer resources | **Implemented; locally verified** | `list` and `describe` reuse the resource plan and expose stable JSON. |
| Persist a generation-complete idle-lifecycle catalog | **Implemented; locally verified (IQ-002)** | Digest-sealed KV records carry explicit state, independent numeric generation, policy, activity, lease, config digest, archive pointer, and repair evidence. Unit CAS tests plus the real provisioning test prove stale-writer rejection and a generation bump under a reused `deploy-1` label. |
| Fail closed and repair unknown or partial lifecycle state | **Implemented; locally verified (IQ-002)** | Invalid bytes project only as `repair_required`; reconcile seals their SHA-256 evidence. `lifecycle-describe` emits exact guards and `lifecycle-repair` checks confirmation, live resource parity, digest, revision, and generation before one CAS. The provider test rejects stale/unconfirmed attempts and completes an exact repair. |
| Predict idle state without mutating queue state | **Implemented; locally verified (IQ-003)** | The supervised observer combines activity, stream/consumer counters, in-flight work, DLQ, health, leases, and desired digest. Pure tests cover every veto label, clock regression, boundary flapping, three separated windows, and record immutability; the real demo asserts status and OpenMetrics. |
| Dematerialize and wake a retained-stream consumer safely | **Implemented; locally verified (IQ-004)** | An opt-in privileged controller CASes `active → quiescing → dormant → activating → active`, uses signed fleet ACKs to fence handlers before deleting only the consumer, and persists the exact control tuple. Post-ACK hints accelerate activation; stream polling recovers a missed hint. R1 and local R3 prove first-publish durability, two accounting-preserving cycles, generation fencing, and always-active rollback. Runtime ACL tests deny lifecycle/control/consumer mutation. |
| Fence lifecycle-enabled publishing behind exact materialization | **Implemented; locally verified (IQ-005)** | `ensure_materialized` is the sole raw-subject path: active state validates the exact stream/consumer, retained-stream states permit durability but withhold success until activation, absent-stream states block before publish, and invalid state fails closed. Event IDs are fixed before enqueue and one inherited 100–600,000 ms deadline covers every internal wait. Unit tests prove bypass exclusion, stable IDs, and 100-way coalescing; R1 and local R3 prove one leader, exactly 100 new sequences under injected lost ACKs, explicit 500 ms timeouts, and later single settlement. Status/OpenMetrics expose barrier outcomes and activation latency. |
| Persist and resume archive/delete/restore phases | **Implemented; locally verified (IQ-006)** | Digest-sealed operation records advance before each external effect, retain one operation ID across expired-lease takeover, and seal repair evidence. R1 crashes after every archive, delete, and restore phase and in each lifecycle-CAS/current-operation handoff; each retry proves exact resources and message counts. A generation change stops deletion before destructive work. The MinIO run proves immutable objects, manifest-last visibility, severed-S3 takeover, delete, and restore. |
| Account capacity pressure and every terminal path | **Implemented; locally verified (IQ-007)** | Pure policy fixes warning at 70%, critical at 90%, exhaustion at the exact limit, recovery headroom, and the inclusive server-timestamp TTL boundary. Status/OpenMetrics distinguish primary/DLQ byte and message ratios, pressure, sample age, expiry, ordinary DLQ, and dependency failures. TTL queues require a consumer; celld persists `failure_kind=expired` before ACK-settling the source instead of silently relying on broker max-age deletion. |
| Prove the combined lifecycle transition matrix | **Local matrix verified; external gates pending (IQ-008)** | R1 and local R3 pass the ACK/idle reset boundary, publish during quiescing, 100-way dormant and hibernated activation, S3 loss during restore validation, expired-lease takeover, corrupt operation fencing, and configuration change while hibernated. Local R3 also kills the restored primary leader, elects a replacement, rejoins the killed replica from disk, resumes the same operation in one lifecycle generation, clears the consumed archive pointer, and settles 100 publishers exactly once. Production-shaped observe-only/dormant soak, pilot activation/backlog SLOs, and independent-machine evidence against the intended object store remain open. |
| Persist pause state, atomically observe it, and survive restart | **Implemented; locally verified** | Authoritative plans CAS a per-queue KV tuple, freeze signed lease-backed participants, and require install-before-ACK. Durable operations resume after controller death; legacy metadata remains only a staged compatibility projection. |
| Drain only after ingress, primary, pending, and ACK-pending work settle | **Implemented; locally verified** | Distributed drain first completes every participant's accepted/settled publisher barrier, then requires repeated stable-zero JetStream samples. In both R1 and local R3, a replacement controller resumes the same committed drain after the original controller is killed. |
| Replay without deleting the only durable copy first | **Implemented; locally verified** | Replay publishes a stable-ID primary copy before removing the selected DLQ source. |
| Hand off consumer revisions without intentional overlap | **Implemented; locally verified** | Three separately committed epochs pause R1, install R2 while paused, then resume R2. Phase restart, lease self-fencing, recoverable redelivery, and the final pre-dispatch fence pass in R1 and local R3. |
| Guard archive, restore, and exact deletion | **Implemented; locally verified** | SHA-256 manifests, no-overwrite restore, dry-run defaults, fresh tokens, pause/empty checks, explicit DLQ disposition, durable postconditions, and stale-generation rejection are tested. |
| Filter/export arbitrary DLQ history | **Future/platform work** | Current bounded listing filters source ID and failure kind; proposed time/attempt filters and scalable export are not complete. |
| Enforce hosted tenant authorization and approvals | **Future/platform work** | The CLI relies on NATS credentials. A multi-tenant API and application approval workflow are not part of this branch. |

IQ-002 through IQ-007 complete the local implementation slices for durable
lifecycle state, observe-only prediction, retained-stream dormancy, bounded
publisher activation, resumable archive/delete/restore, and terminal capacity
accounting. IQ-008 remains open in the dedicated
[idle-lifecycle plan](IDLE-QUEUE-LIFECYCLE-PLAN.html), but its deterministic
R1/R3 transition matrix and exact acknowledged-message accounting now pass.
The remaining package is production-shaped evidence: an observe-only/dormant
soak, pilot activation/backlog SLOs, and independent-machine execution against
the intended object store before automated stream hibernation can be enabled.

The completed distributed-control implementation covers canonical signed
records, inert storage/ACL rollout, lease-backed
membership, startup join gating, publisher watermarks, CAS conflicts, durable
restart/repair, evidence-backed dead-node exclusion, distributed pause/drain,
three-epoch handoff, mixed-version activation blocking, credential rotation,
dual-write rollback/reactivation, KV leader loss, replica disk recovery,
KV-only restart, and controller-restarted drain. The executable
suite passes with `CELLD_DQC_REPLICAS=1` and `CELLD_DQC_REPLICAS=3`. This is
local protocol evidence, not the independent-machine production gate. The
remaining [Q-011 plan](DISTRIBUTED-QUEUE-CONTROL-IMPLEMENTATION-PLAN.md) starts
at that external qualification boundary.

## Task 5: Failure-domain testing

| Requirement | Status | Evidence or qualification |
| --- | --- | --- |
| Deterministic TLS/mTLS R3 topology with reversible faults | **Implemented; locally verified** | Three NATS processes, independent directories, route/client proxies, celld, and an ID oracle run on one VM. |
| Exercise runtime death, NATS failures, network faults, capacity, DLQ, and credential/certificate rotation | **Locally verified** | The latest local signed run passed fourteen declared cases. |
| Emit verifiable, content-addressed result artifacts | **Implemented; locally verified** | Result schema, signing/verification, aggregation, topology, and log hashes are automated. |
| Validate an operator-supplied three-host inventory | **Implemented; locally verified** | Inventory tooling validates declared domains and documented SSH/service commands. |
| Prove one-machine/disk/zone loss in production shape | **External gate pending** | No run has used three independent machines, provider disks/zones, real inter-host latency, or the intended production bucket. |
| Establish production SLOs and long-duration behavior | **External gate pending** | Publish latency, failover, oldest-age, recovery, and restore budgets still require the target infrastructure and workload. |

## Task 6: Embedded backend

| Requirement | Status | Evidence or qualification |
| --- | --- | --- |
| Persist accepted work in queue-shard Durable Object SQLite behind the output gate | **Implemented; locally verified** | Local and bucket-backed tests cover enqueue, owner loss, restart, and forced restore. |
| Use fenced leases for claim, renewal, settlement, retry, and DLQ transfer | **Implemented; locally verified** | Tests cover late ACKs, expired leases, duplicate IDs, poison work, DLQ-full behavior, and redrive. |
| Wake without periodic S3 queue scans | **Implemented; locally verified** | Durable alarms cover ready/expiry/retention deadlines; idle tests observe no queue-specific periodic writes. |
| Enforce queue limits and reserve DLQ capacity | **Implemented; locally verified** | Message, byte, age, and reserved-DLQ limits are validated and exercised. |
| Support online resharding | **Not implemented by design** | Shard count is durable identity; changing it requires explicit drain/migration. |
| Demonstrate a supported production cost/capacity envelope | **External gate pending** | Repeated short MinIO benchmarks exist; a long real-provider soak, compaction policy, restore scaling, and production SLO do not. |
| Pass real multi-machine failure-domain testing | **External gate pending** | The same Task 5 production gate applies. |

## Task 7: Cloudflare queue consumer compatibility

| Requirement | Status | Evidence or qualification |
| --- | --- | --- |
| Dispatch native `queue(batch, env, ctx)` events | **Implemented; locally verified** | Both backends run the shared module-Worker handler rather than a synthetic HTTP request. |
| Match `MessageBatch` and `Message` shape | **Implemented; locally verified** | The compatibility suite checks read-only objects, a `Date` timestamp, IDs, bodies, attempts, and queue name. |
| Support per-message and batch ACK/retry | **Implemented; locally verified** | Mixed ACK/retry/failure batches and workerd conflict precedence run on NATS and embedded. |
| Include handler and tracked-work outcome | **Implemented; locally verified** | Sync throw, handler rejection semantics, and rejected `waitUntil()` retry untouched messages; explicit decisions survive ordinary JS failure. |
| Confirm final NATS ACKs | **Implemented; locally verified** | `double_ack()` calls are bounded to 32 concurrent confirmations and export latency/outcome metrics; six native R1/R3 runs each recorded exactly 10,000 accepted confirmations at batch sizes 1/10/100 with no failures. Ambiguity retains at-least-once semantics. |
| Fail configured consumers without a handler | **Implemented; locally verified** | Runtime capability validation happens before either backend pulls work; queue-only Workers still load. |
| Bound native-consumer regression | **Locally verified with qualification** | Median confirmed drain was 12.8–21.5% below the adapter control, within the 25% budget. celld CPU and peak RSS stayed within 4.3%, but combined celld+NATS CPU rose 13.9–14.0% because confirmation adds a request/reply per message. |
| Match producer and configuration surface completely | **Future work** | Structured-clone payloads, producer delays/results, named DLQs, aggregate batch limit, and concurrency/autoscaling remain divergent. |

## Release conclusion

The branch implements the queue mechanics and locally exercises the stated
crash boundaries. It is suitable for a controlled pilot with NATS as the
default throughput backend, explicit application idempotency, an external
celld service manager, metrics/alerts, and rehearsed lifecycle procedures.

It is not yet evidence for general availability. The blocking release evidence
is a signed Task 5 run on three independent machines with the intended object
store, followed by a sustained workload/restore soak and explicit SLOs. Task
3 should be treated as a reference application pattern until its reconciler,
retention, repair, and quota behavior are platform-managed.
