# Production task 3: transactional outbox and idempotent consumers

Status: implemented application reference pattern; not a platform-managed
outbox or a distributed transaction

This document explains why workflow state in a celld Durable Object and work
delivery in NATS can disagree, and documents the reference pattern that makes
that disagreement recoverable. The runnable implementation lives in
[`examples/nats-queue-workflow`](../../examples/nats-queue-workflow/). celld
still does not provide a transaction spanning Durable Object storage and NATS,
and the pattern is not automatically applied to every queue binding.

## The short version

Having two state stores is not inherently bad. celld already gives them
different, useful jobs:

- A Durable Object's SQLite state, replicated to the celld fleet bucket, can
  be the authority for a workflow: its input, status, result, and history.
- NATS JetStream can be the authority for delivery mechanics: which signal is
  waiting, which consumer has it, when its ACK expires, and when it should be
  redelivered.

The problem starts when one user-visible operation means both "save this job"
and "put this job on the queue." Those are two independent commits. There is
currently no transaction whose commit covers both the Durable Object and
JetStream, so a process failure can leave only one commit behind.

The recommended design is:

1. Atomically save the job and a small **outbox event** in one Durable Object
   transaction.
2. Return success once that transaction is durable. Do not publish to NATS
   inside the transaction.
3. Have a retrying dispatcher publish pending outbox events to NATS.
4. Put a stable application event ID in every message body.
5. Have the consumer deduplicate that event ID and update the job
   idempotently before it ACKs or successfully completes.
6. Retain enough job/outbox data to reconstruct non-terminal work after total
   NATS loss.

This changes the unavoidable failure mode from "a job may silently disappear"
to "a job may be delivered more than once." celld/NATS already provide
at-least-once delivery, so application code must handle duplicates anyway.

## What is implemented now

The reference workflow currently implements:

- an atomic job/outbox transaction and an alarm-driven dispatcher;
- `idempotencyKey` on queue sends, with the outbox `eventId` mapped to a stable
  NATS `Nats-Msg-Id`;
- a durable consumer inbox, expiring attempt leases, and fenced completion;
- bounded outbox/inbox retention and an independent sparse reconciler that can
  repair a missing alarm, expired attempt, or missing delivery intent; and
- explicit redrive from retained authoritative state after declared total NATS
  loss.

The [automated workflow test](../../examples/nats-queue-workflow/run-test.sh)
covers normal delivery, ambiguous publication, post-commit redelivery, logical
duplicates, attempt fencing, process death, missing-alarm repair, and
replacement of all JetStream state. The
[bucket-backed wrapper](../../examples/nats-queue-workflow/run-bucket-test.sh)
additionally enables celld's output gate and forces restoration from the fleet
bucket.

This remains reference application code. A production application must still
define terminal job states, external-side-effect idempotency, retention, alert
thresholds, and its total-loss recovery policy. celld does not yet own a generic
per-cell outbox table or supervise an application alarm as a named queue
component.

## When two stores are safe, and when they create a dual-write problem

The number of stores is not the deciding factor. The deciding factor is the
invariant the application promises.

These are ordinary, safe separations of responsibility:

- The Durable Object stores a workflow result; NATS stores an unrelated log
  processing signal.
- NATS contains a rebuildable notification while the Durable Object contains
  the authoritative business record.
- One store is a cache or index that a reconciler can regenerate from the
  other.

A **dual write** exists when one logical action requires commits to two stores
before the action is correct. For example:

> If `POST /jobs` returns 202, a durable job must exist and it must eventually
> become eligible for a worker to process.

Saving `jobs/job-123` in a Durable Object satisfies the first half. Publishing
`job-123` to JetStream satisfies the second half. Calling both APIs in one
JavaScript function does not make the two calls atomic.

It is useful to write down the authorities explicitly:

| Fact | Recommended authority | Can it be rebuilt? |
| --- | --- | --- |
| Job input, state, result, and attempt history | Workflow Durable Object | No; this is business state |
| Intent that job version 3 needs delivery | Outbox row in the same Durable Object | It can be derived from job state if the state machine is complete |
| Pending delivery, ACK deadline, and redelivery count | NATS JetStream | Yes, from non-terminal jobs/outbox events |
| DLQ incident envelope | NATS today | Not after total NATS loss unless copied into authoritative job history or backed up |

The last row matters. The current celld DLQ is durable within JetStream, but it
is not replicated into the celld fleet bucket. An outbox makes normal work
rebuildable only when the application retains the job and failure information
needed to rebuild it.

## The unsafe sequence and its failure windows

The most common implementation saves the job and then calls `send()`. The
reference pattern replaces that uncoordinated dual write with one authoritative
commit and a recoverable projection into NATS:

```mermaid
flowchart LR
    A[POST /jobs] --> U[Unsafe: save job, then publish]
    U --> X{Crash between commits?}
    X -->|yes| S[Stranded job or orphan signal]
    A --> C[Atomic job and outbox commit]
    C --> R[Alarm or reconciler]
    R --> N[Publish with stable idempotencyKey]
    N --> I[Inbox and fenced job update]
    C -. process restart .-> R
    L[Declared NATS loss] -. rebuild non-terminal work .-> R
    N -. duplicate or lost ACK .-> I
```

Changing the order only changes which inconsistent state is possible:

- **Durable Object first, crash before NATS:** a durable job exists but no
  worker is told about it. This is a stranded job.
- **Durable Object first, NATS definitely rejects:** the same stranded job
  exists unless application code persistently retries.
- **NATS persists, but its ACK is lost:** the caller cannot know whether it is
  safe to retry. Retrying may create a second delivery.
- **NATS ACKs, crash before recording `published`:** recovery sees an
  apparently unpublished job and publishes it again.
- **NATS first, crash before Durable Object commit:** a worker can receive a
  signal for a job that does not exist. Publishing first is therefore not a
  fix.
- **Run both calls concurrently:** either one can still commit alone. It only
  makes the ordering less predictable.

Compensation is not a transaction. After publishing first, deleting the NATS
message when the Durable Object write fails cannot undo a consumer that has
already started or produced an external side effect.

There is a second failure window on the consuming side:

1. The handler completes its durable job update.
2. The native queue event resolves successfully or explicitly ACKs.
3. celld's ACK to NATS fails, or celld stops before the ACK reaches NATS.
4. NATS redelivers the message.

That is expected at-least-once behavior. A producer outbox prevents missing
signals; a consumer inbox or idempotent job transition prevents the resulting
duplicates from repeating completed work.

## The corrected sequence

An outbox is not another external service. It is a table or set of keys stored
in the same Durable Object transaction as the job. The row records the intent
to publish later.

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant DO as Workflow Durable Object
    participant Bucket as celld fleet bucket
    participant Dispatcher as Outbox dispatcher
    participant NATS as NATS JetStream
    participant Consumer

    Client->>DO: Create job
    DO->>DO: One transaction: insert job and outbox event
    DO->>Bucket: Replicate the committed transaction
    Bucket-->>DO: Durable
    DO-->>Client: 202 Accepted

    loop Until publish is recorded
        Dispatcher->>DO: Read a pending outbox event
        Dispatcher->>NATS: Publish event with stable event_id
        alt JetStream persistence ACK received
            NATS-->>Dispatcher: Persisted
            Dispatcher->>DO: Mark event published
        else Failure or ambiguous timeout
            Dispatcher->>DO: Record error and next retry time
        end
    end

    NATS->>Consumer: Deliver at least once
    Consumer->>DO: Claim event and job idempotently
    DO-->>Consumer: New claim or already completed
    Consumer->>DO: Commit result and inbox completion
    Consumer-->>NATS: Native success; celld confirms source ACK
```

There is still a window between the JetStream persistence ACK and marking the
outbox row `published`. A crash there causes a republish. That is deliberate:
it is safer to send a duplicate than to lose a job. Stable IDs and consumer
idempotency make the duplicate harmless.

The creation request should not call NATS. It should commit the job, outbox
event, and an alarm/scheduling marker, then return. The dispatcher runs as a
separate event. This keeps a network call out of the database transaction and
lets celld's Durable Object output gate make the accepted state durable in the
fleet bucket before the client receives success.

## State model

The outbox state describes publication, not job completion. In particular,
`published` means JetStream acknowledged persistence; it does not mean a
worker processed the job.

```mermaid
stateDiagram-v2
    [*] --> Pending: job and outbox commit atomically
    Pending --> Publishing: dispatcher leases event
    Publishing --> Published: JetStream persistence ACK
    Publishing --> Pending: timeout, rejection, or expired lease
    Published --> Pending: declared NATS-loss redrive
    Published --> Retired: authoritative job is terminal
    Pending --> Retired: job cancelled before publication
    Retired --> [*]
```

`Publishing` is optional for a single Durable Object actor, but a persisted
lease is useful if dispatch can be performed by more than one process. A
lease must have an expiry. A permanent `publishing` flag would create a new
way to strand work when the dispatcher stops.

The corresponding job state should be fenced as well:

```mermaid
flowchart LR
    Q[queued] -->|claim with attempt token| R[running]
    R -->|durable result commit| S[succeeded]
    R -->|retryable failure or expired lease| Q
    R -->|retry budget exhausted| F[failed]
    Q -->|cancel| C[cancelled]
    S --> T[terminal]
    F --> T
    C --> T
```

Only the holder of the current attempt token may complete a `running` job.
That prevents a slow, timed-out worker from overwriting the result of a newer
attempt.

## Suggested records

One workflow Durable Object can use SQLite tables similar to these. The exact
column types can evolve; the important properties are the primary keys,
state transitions, and one transaction for the initial inserts.

```sql
CREATE TABLE jobs (
  job_id          TEXT PRIMARY KEY,
  workflow_id     TEXT NOT NULL,
  version         INTEGER NOT NULL,
  status          TEXT NOT NULL,
  input_json      TEXT,
  payload_ref     TEXT,
  attempt_token   TEXT,
  lease_until_ms  INTEGER,
  result_json     TEXT,
  created_at_ms   INTEGER NOT NULL,
  updated_at_ms   INTEGER NOT NULL
);

CREATE TABLE queue_outbox (
  event_id         TEXT PRIMARY KEY,
  job_id           TEXT NOT NULL,
  job_version      INTEGER NOT NULL,
  event_type       TEXT NOT NULL,
  payload_json     TEXT NOT NULL,
  state            TEXT NOT NULL,
  attempts         INTEGER NOT NULL DEFAULT 0,
  next_attempt_ms  INTEGER NOT NULL,
  lease_until_ms   INTEGER,
  published_at_ms  INTEGER,
  last_error       TEXT,
  created_at_ms    INTEGER NOT NULL
);

CREATE INDEX queue_outbox_due
  ON queue_outbox (state, next_attempt_ms);

CREATE TABLE queue_inbox (
  event_id          TEXT PRIMARY KEY,
  job_id            TEXT NOT NULL,
  state             TEXT NOT NULL,
  attempt_token     TEXT,
  lease_until_ms    INTEGER,
  completed_at_ms   INTEGER,
  result_digest     TEXT
);
```

An event ID must describe the logical event, not one network attempt. For
example, `job-123:ready:v3` remains the same across dispatcher restarts and
ambiguous publish retries. A later intentional run or job revision gets a new
ID.

The queue body should be a small, versioned envelope:

```json
{
  "schemaVersion": 1,
  "eventId": "job-123:ready:v3",
  "eventType": "job.ready",
  "workflowId": "workflow-9",
  "jobId": "job-123",
  "jobVersion": 3,
  "payloadRef": "do://workflow-9/jobs/job-123"
}
```

The consumer must use `eventId` from this body for durable deduplication.
`jobId` plus `jobVersion` can serve as a second guard against stale events.

## Important details of the current celld queue binding

The current implementation already supplies several pieces of the transport
contract:

- `await env.TASKS.send(body)` resolves only after JetStream acknowledges
  persistence, or rejects with a structured `QueueError`.
- Delivery is at least once. A rejected native queue event retries untouched
  messages with bounded exponential backoff.
- celld sends progress ACKs while a handler runs and NAKs in-flight messages
  during graceful shutdown.
- Successful handler and tracked `waitUntil()` completion implicitly ACKs
  untouched messages; `message.ack()` and `message.retry()` settle individual
  messages. Application code must finish authoritative durable writes before
  ACK or successful completion.
- After the retry budget is exhausted, celld persists the DLQ envelope before
  ACKing the source. If DLQ persistence fails, it retains and NAKs the source.
- Primary and DLQ streams use a ten-minute JetStream duplicate window.

There are also limits that an outbox implementation must not misunderstand:

1. `send(body, { idempotencyKey })` accepts an application-supplied stable key.
   `sendBatch()` accepts `idempotencyKey` on each message and requires either
   every message or no message in the batch to supply one. The host enforces a
   non-empty value of at most 128 non-control bytes, hashes it, and uses the
   result as `Nats-Msg-Id`. Without this option, celld generates an ID that is
   stable only across the internal retries of that binding call.
2. The ten-minute duplicate window is an optimization, not a correctness
   boundary. A republish after ten minutes can create another stream message
   even if it uses the same NATS message ID.
3. The `id` visible to the handler is the stream name plus stream sequence,
   such as `CELLD_Q_...:42`. It is not the producer's NATS message ID. A
   republish can have a new sequence and therefore a new handler-visible ID.
4. `sendBatch()` is not atomic. An error can be returned after a prefix of the
   batch was persisted.

Therefore an application using this pattern should always embed `eventId` in
the JSON body, pass the same value as `idempotencyKey`, and deduplicate it in
durable state. The transport key suppresses many ambiguous-publish duplicates
inside the ten-minute window; the body ID and consumer inbox provide
correctness after that window and during ordinary at-least-once redelivery. Do
not use the handler-visible adapter `id` as a business idempotency key.

## Application-level reference implementation

The runnable reference implements the pattern in a workflow Durable Object.
The following abbreviated code shows its shape; the example source is the
authority for limits, reconciliation, retention, and error handling.

The atomic creation transaction writes no NATS state:

```js
async createJob(input) {
  const jobId = crypto.randomUUID();
  const version = 1;
  const eventId = `${jobId}:ready:v${version}`;
  const now = Date.now();

  await this.ctx.storage.transaction(async (txn) => {
    txn.sql.exec(
      `INSERT INTO jobs
         (job_id, workflow_id, version, status, input_json,
          created_at_ms, updated_at_ms)
       VALUES (?, ?, ?, 'queued', ?, ?, ?)`,
      jobId, this.workflowId, version, JSON.stringify(input), now, now,
    );
    txn.sql.exec(
      `INSERT INTO queue_outbox
         (event_id, job_id, job_version, event_type, payload_json,
          state, next_attempt_ms, created_at_ms)
       VALUES (?, ?, ?, 'job.ready', ?, 'pending', ?, ?)`,
      eventId, jobId, version,
      JSON.stringify({
        schemaVersion: 1,
        eventId,
        eventType: "job.ready",
        workflowId: this.workflowId,
        jobId,
        jobVersion: version,
      }),
      now, now,
    );
    await txn.setAlarm(now);
  });

  return { jobId, status: "queued" };
}
```

The alarm or another retrying event drains due rows. It supplies the logical
event ID to both the body and transport. Repeated calls within JetStream's
duplicate window normally collapse to one stored message; the inbox remains
the correctness boundary.

```js
async alarm() {
  const events = this.readDueOutboxEvents(100);

  for (const event of events) {
    try {
      await this.env.TASKS.send(JSON.parse(event.payload_json), {
        idempotencyKey: event.event_id,
      });
      await this.markPublishedIfStillPending(event.event_id, Date.now());
    } catch (error) {
      await this.recordRetry(
        event.event_id,
        boundedBackoff(event.attempts),
        String(error),
      );
    }
  }

  await this.scheduleNextDueEvent();
}
```

If NATS persisted the event but `send()` times out, the row remains pending
and the alarm retries. If the process stops after `send()` succeeds but before
`markPublishedIfStillPending`, it also retries. Both cases can duplicate a
signal, but neither loses the job.

For the first deployment, a queue batch size of one makes failure reasoning
and per-job latency easier to inspect. Larger batches are safe once the inbox
path is tested: ACK items 1 through 7 after their authoritative commits and
retry item 8. The inbox remains necessary because ACK confirmation and
application state do not share a transaction.

## Consumer inbox and idempotent job state

The stateless queue Worker should route the explicit envelope to the workflow
Durable Object named by `workflowId`. That object owns both the inbox row and
the job transition.

On receipt, the object should atomically do the following:

1. Look up `eventId` in `queue_inbox`.
2. If it is `completed`, report success without doing the work again.
3. If a current processing lease exists, ask for a later retry rather than
   starting a second worker.
4. If the lease is absent or expired, create a new random attempt token,
   record/renew the inbox lease, and change the matching job version from
   `queued` to `running`.
5. Perform the work.
6. In one final transaction, verify the attempt token, save the result, mark
   the job terminal, and mark the inbox event completed.
7. Only then ACK the message or let the native handler complete successfully.

If the work is a pure Durable Object state change, the final transaction can
make it exactly-once with respect to that database. If the work calls an
external system, such as charging a card or sending an email, another atomic
boundary exists. Pass `eventId` or a derived operation ID as the external
system's idempotency key. If the downstream API has no idempotency support,
neither NATS nor an outbox can promise exactly-once side effects.

An inbox row must not be permanently marked complete before the work and its
durable result complete. Doing so would turn a crash into a skipped job. A
`processing` row needs an expiring lease and fencing token so it can be safely
reclaimed.

## Large payloads and pointers

The current primary queue message limit is 128 KiB, and keeping queue signals
small also makes replay and inspection easier. A message can point at input
stored with the authoritative job.

For inputs that fit comfortably in a Durable Object, store them in the same
SQLite database as the job. This keeps the initial job/outbox commit atomic.

Putting a large input in a separate S3-compatible application bucket creates
another multi-store boundary:

1. upload blob;
2. save job and pointer;
3. publish queue signal.

Use an immutable, deterministic object key and this ordering:

1. Upload the complete blob first, preferably under a content-addressed key.
2. Verify its length and digest.
3. Atomically commit the job pointer, expected digest, and outbox event in the
   Durable Object.
4. Let the outbox dispatcher publish the small pointer envelope.
5. Garbage-collect unreferenced uploads after a generous grace period.

A crash after upload but before the database commit leaves an orphan, which
is wasteful but does not expose an incomplete job to a worker. Never publish a
pointer before the object is known complete. Consumers should verify the
stored digest after download.

celld's fleet bucket is administrative authority and the backing store for
Durable Objects; it should not be treated as an undocumented application blob
API. celld's R2 Worker binding is not currently implemented. Until there is a
supported blob binding or service, storing ordinary inputs in Durable Object
SQLite is the simpler first implementation.

## Recovery after total NATS loss

R3 protects against one NATS server failure; it does not protect against
deleting every stream, corrupt credentials, an application bug, or loss of
the whole cluster. An outbox can make work reconstructable, provided message
bodies are only pointers and published rows are retained until the job is
terminal.

```mermaid
flowchart TD
    A[Declare NATS delivery state lost] --> B[Stop or fence queue dispatch]
    B --> C[Provision empty streams and durable consumers]
    C --> D[Scan authoritative workflow jobs]
    D --> E{Job state}
    E -->|succeeded, failed, or cancelled| F[Do not enqueue]
    E -->|queued| G[Reset or create pending outbox event]
    E -->|running with live lease| H[Wait or explicitly fence old attempt]
    E -->|running with expired lease| I[Requeue with a new attempt token]
    G --> J[Publish pointer with stable eventId]
    I --> J
    J --> K[Consumer inbox deduplicates replay]
    K --> L[Resume normal dispatch]
```

A concrete recovery procedure is:

1. Fence normal publishers/consumers so an old cluster cannot reappear and
   race the replacement.
2. Recreate JetStream streams and consumers with the deployment policies.
3. Scan each authoritative workflow shard for non-terminal jobs.
4. Reset retained `published` outbox events to `pending`, or generate a new
   versioned recovery event when the job state machine requires a new attempt.
5. Do not redrive a `running` job until its lease expires or its old attempt
   token is fenced.
6. Start consumers, then dispatchers, then new intake.
7. Reconcile counts and inspect job age, duplicate suppression, and DLQ growth.

The stable body `eventId` remains important during recovery. The NATS stream
is empty, so transport deduplication cannot help, while an inbox restored from
the celld bucket can still recognize already completed logical events.

Current NATS-only DLQ envelopes and any payload stored only in NATS cannot be
reconstructed from the fleet bucket. Preserve them with JetStream backups, or
write application-relevant failure/attempt history into the workflow Durable
Object before treating NATS as fully rebuildable.

## Performance and cost boundaries

The existing [R1/R3 queue benchmark](../../examples/nats-queue/BENCHMARK.md)
measures the NATS transport with a no-op consumer. It does not run this
workflow, perform Durable Object output-gated writes, or compare the outbox on
and off. Its throughput and latency numbers must not be presented as Task 3
overhead.

| Confidence | Effect | Evidence and boundary |
| --- | --- | --- |
| **High** | Fault-free NATS work is not doubled | The outbox normally produces one durable publish, one at-least-once delivery, and one source ACK. `idempotencyKey` changes the message ID; it does not add another normal publish. Retries and disaster redrive add work only on their failure paths. |
| **High** | The current acceptance path has two durable-object boundaries | `createJob()` first awaits registration with the global reconciler and then commits the job, outbox row, and alarm in the workflow object. It removes the NATS persistence ACK from client acceptance, but replaces it with the registration call. Whether this is faster than a particular direct dual-write implementation depends on real bucket and NATS latency. |
| **High** | Task 3 stores and writes more Durable Object state | Normal processing adds an outbox publication checkpoint plus inbox, lease, and fencing data. Writes made during one output-gated handler can share one LTX capture/upload, so SQL statement count is not an object-store operation count. |
| **Medium** | Dense workflows amortize publication checkpoints | One alarm reads at most 100 pending events and records their results before returning. The resulting workflow LTX work can be shared across that alarm batch, while NATS persistence ACKs are still awaited per message. Actual coalescing depends on timing and the output gate. |
| **Medium** | Sparse reconciliation avoids most child writes | An idle child reconciliation performs reads and does not rewrite SQLite or its alarm unless it repairs state. The global reconciler still updates its own schedule, and active deadlines can make it run more often than its 60-second safety interval. |
| **Low** | Absolute latency, throughput, and provider bill | No controlled outbox-on/off benchmark has counted hosted bucket PUT/GET/LIST, wake entries, LTX objects, retries, restores, or retained bytes. A total dollar estimate from logical SQL or message counts would be unsupported. |

Compared with an S3-authoritative workflow that already persists job creation
and completion, the incremental steady-state *shape* is therefore a reconciler
registration, a publication checkpoint that may be batched, and larger
creation/completion records. This is not an exact request count: wake-entry
PUT/DELETE, ownership and cold activation, reconciliation, retry, garbage
collection, LTX coalescing, and restore behavior also affect object-store use.

The current reference registers the workflow on every job creation. That is a
useful fail-safe for the example, but it serializes a durable write through one
global Durable Object. A production version should measure that path and
consider a safe once-per-active-lifecycle registration protocol before treating
the global reconciler as horizontally scalable.

Before setting an SLO or budget, benchmark the intended bucket and NATS
topology with operation counters for isolated jobs, bursts that fill the
100-event outbox batch, 1/100/1,000 active workflows, ambiguous publishes,
alarm repair, total-loss redrive, and cold restore of a long LTX chain.

## What the outbox guarantees—and what it does not

For an application that adopts this pattern, enables the Durable Object output
gate, retains its authoritative records, and runs the dispatcher/reconciler,
the useful guarantee is:

> Once job creation returns success, a non-cancelled job remains discoverable
> and will be retried until it is processed, deliberately failed, or placed in
> an operator-visible terminal state.

The design does not create a distributed exactly-once transaction. It offers
**at-least-once delivery plus effectively-once business transitions** where
the business state machine and inbox enforce uniqueness.

The design depends on these invariants:

- A successfully accepted job and its first outbox event commit together.
- Every non-terminal, non-running job has a pending/published delivery intent
  that a reconciler can discover.
- A `published` row is retained or derivable until its job is terminal.
- Every message carries an explicit stable application event ID.
- A job completion and inbox completion commit together.
- A worker finishes authoritative durable writes before ACK or successful
  native handler completion.
- External effects use their own idempotency key or accept at-least-once
  behavior.

## Failure-injection tests

Unit tests of happy-path SQL are not enough. The reference suite implements the
core crash-window cases below; the remaining cases are part of the production
test matrix. Every test must assert final business state, not merely message
counts.

1. **Reference test:** stop the process after the job/outbox transaction and
   before publish. On restart, the alarm/reconciler must publish the job.
2. **Reference test:** inject failure after a successful persistence ACK and
   before the outbox update. Recovery must republish with the same transport
   key, while the inbox remains correct if a duplicate is delivered. A
   production transport test should additionally drop or delay the ACK itself.
3. **Reference test:** fail native consumer completion after its durable result
   commit but before the source ACK. Redelivery must be an idempotent no-op
   that succeeds.
4. Force a partial `sendBatch()` publish and verify every outbox event remains
   either discoverably pending or independently marked published.
5. Delay an outbox retry for more than ten minutes. Verify correctness comes
   from the body `eventId`/inbox, not JetStream's expired duplicate window.
6. **Reference test:** redeliver the same logical event with a different stream
   sequence and handler-visible `id`. It must still deduplicate.
7. **Reference test:** expire a processing lease, start a new attempt, then let
   the old attempt finish. The old attempt token must be rejected.
8. Make DLQ publication fail. Confirm celld retains/NAKs the source, matching
   the current transport contract.
9. **Reference test:** delete and rebuild all NATS streams in an isolated test
   environment. Explicitly redrive non-terminal jobs and prove terminal
   workflow state is not repeated.
10. For pointer payloads, fail before and after blob upload, corrupt the blob,
    and run orphan collection. No worker should process a missing or
    digest-mismatched payload.

Track at least these assertions across the tests:

- no accepted job becomes undiscoverable;
- no terminal job transitions twice;
- no stale attempt token commits a result;
- duplicate deliveries are observable but harmless;
- NATS loss can be rebuilt from retained authoritative records;
- failed work is visible either in authoritative history or a recoverable
  DLQ.

## Ownership: application, celld, and operator

For the current queue MVP, responsibility is deliberately shared:

| Responsibility | Owner now | Better celld capability later |
| --- | --- | --- |
| Define job state and terminal outcomes | Application | Remains application-specific |
| Atomically write job plus delivery intent | Application workflow Durable Object | Platform-managed per-cell outbox API |
| Put stable `eventId` in the body | Application | Standard versioned celld envelope |
| Deduplicate and fence job attempts | Application | Reusable inbox/job helper library |
| Persist, redeliver, progress-ACK, and DLQ messages | celld and NATS | Continue as transport responsibility |
| Map stable event ID to NATS `Nats-Msg-Id` | Application passes `idempotencyKey`; celld validates and maps it | A platform-managed outbox could pass it automatically |
| NATS capacity, HA, backup, and total-loss declaration | Operator | Diagnose/reconcile/rebuild commands can automate it |
| External API idempotency | Application and downstream service | Cannot be solved generically by celld |

The application is responsible for idempotency today because only it knows
what "the same job" and "completed" mean. celld should eventually own the
mechanical parts: persisting a transaction-bound queue intent inside the
cell, waking a supervised dispatcher, assigning the stable transport ID, and
reporting stuck intent age.

## Implemented reference pattern and remaining platform work

The reference application has completed the first three design steps: it has
job/outbox/inbox records with leases and fencing, an independent sparse
reconciler, and a public `idempotencyKey` path that maps the stable event ID to
`Nats-Msg-Id`. It deliberately uses one-message consumer batches while the
failure behavior remains easy to inspect.

The remaining platform work is:

1. **Supervise or externally monitor dispatchers.** Treat a dead or stalled
   outbox loop as unhealthy, and alert on oldest pending event age rather than
   connection health alone. Task 1 supervises celld's queue transport tasks,
   not arbitrary application alarm code.
2. **Add production reconciliation diagnostics.** Expose registration count,
   reconciler freshness, repaired intent count, and overdue work without
   unbounded metric labels.
3. **Automate total-loss redrive.** Add a dry-run-first command that enumerates
   the exact non-terminal jobs/events it would republish, then requires an
   explicit declaration that the old NATS authority is fenced.
4. **Optimize registration and measure scale.** Replace per-job global
   registration only after a lifecycle protocol preserves missing-alarm
   recovery, and test the reconciler with many active workflows.
5. **Consider a platform-managed outbox.** A future Durable Object transaction
   API could store queue intent in a celld-owned SQLite table and dispatch only
   after commit. This reduces boilerplate while keeping the same failure and
   idempotency model.

Starting at the application level validates the state machine before celld
commits to a generic API. Moving the mechanical outbox into celld later can
make the infrastructure feel like one system, but it does not remove the need
for application-defined job identity, terminal state, or downstream
idempotency.
