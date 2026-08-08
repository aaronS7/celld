# Queue production-readiness implementation audit

Audit date: 2026-08-07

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
| 2. Provisioning credentials | Implemented for the NATS backend | Plan/diff/reconcile, runtime permissions, audit, concurrency, and rolling credential tests | Production credential issuance, signing-key custody, and rotation execution remain operator-owned |
| 3. Transactional outbox/inbox | Implemented as an application reference workflow | Local and bucket-backed crash-window, duplicate, fencing, reconciliation, and NATS-rebuild tests | Not yet a generic celld-managed primitive; reconciler sharding, repair CLI, retention, and external-effect idempotency remain |
| 4. Queue lifecycle | Implemented for the NATS backend | R1 and local R3 list/describe, pause/resume, drain, replay, handoff, archive/restore, and delete tests | Hosted authorization/approval API and richer DLQ filtering/export remain platform work |
| 5. Failure domains | Local TLS/mTLS R3 harness and signed-result pipeline implemented | Fourteen deterministic single-VM cases pass | Required run on three independent machines/disks/failure domains and the intended bucket is unverified |
| 6. Embedded backend | Implemented as opt-in experimental backend | Local and bucket-backed conformance, restore/fault tests, and repeated short benchmarks | Multi-machine gate, real-provider soak, compaction/restore envelope, and production SLO are unverified |
| 7. Cloudflare consumer compatibility | Native module-Worker dispatch and per-message settlement implemented on both backends | Shared compatibility suite plus paired R1/R3 loss, ACK-confirmation, performance, and resource benchmark | Producer payload/config parity and service-worker syntax remain intentionally out of scope; confirmed ACKs add measured NATS CPU/traffic |

## Task 1: Runtime supervision

| Requirement | Status | Evidence or qualification |
| --- | --- | --- |
| Observe publisher, consumer, connectivity, and lifecycle task completion or panic | **Implemented; locally verified** | Queue tasks run under the supervisor-owned `JoinSet`; deterministic failpoints cover return and panic. |
| Detect an internally alive but stalled control loop | **Implemented; locally verified** | Components pulse state-specific heartbeats; the watchdog checks a ten-second deadline once per second; freeze failpoints exercise the fatal path. |
| Distinguish liveness, readiness, dependency outage, and fatal runtime state | **Implemented; locally verified** | `/__celld/live`, `/__celld/ready`, and compatibility health expose separate states. NATS outages fail readiness without forcing a reconnect restart loop. |
| Bound publisher admission and completion waits | **Implemented; locally verified** | Pending bytes, bounded channel admission, publish concurrency, and persistence-ACK deadlines produce typed queue errors. |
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
| Permit data-plane operations while denying management | **Implemented; locally verified** | Generated allowlists and the authorization probe cover publish, pull, ACK/NAK, health inspection, and denied management calls. |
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
| Persist fleet-wide pause state and survive restart | **Implemented; locally verified** | Primary-stream metadata carries ingress/delivery pause and active generation; runtimes converge on a one-second refresh. |
| Drain only after ready, pending, and ACK-pending work settle | **Implemented; locally verified** | Drain reports blocking counters and the lifecycle suites exercise R1 and local R3. |
| Replay without deleting the only durable copy first | **Implemented; locally verified** | Replay publishes a stable-ID primary copy before removing the selected DLQ source. |
| Hand off handler generations without intentional overlap | **Implemented; locally verified** | Active-generation metadata fences pulls during the tested transition. |
| Guard archive, restore, and exact deletion | **Implemented; locally verified** | SHA-256 manifests, no-overwrite restore, dry-run defaults, fresh tokens, pause/empty checks, and explicit DLQ disposition are tested. |
| Filter/export arbitrary DLQ history | **Future/platform work** | Current bounded listing filters source ID and failure kind; proposed time/attempt filters and scalable export are not complete. |
| Enforce hosted tenant authorization and approvals | **Future/platform work** | The CLI relies on NATS credentials. A multi-tenant API and application approval workflow are not part of this branch. |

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
