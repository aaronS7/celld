# Queue runtime supervision

Status: implemented in the current queue runtime; operator rollout and
failure-domain release validation remain

This document covers production task 1: detecting and handling a dead or
stalled celld NATS publisher, consumer, or connectivity-probe task. It does
not cover whether a workflow job was atomically recorded before it was
published; that is the separate transactional-outbox problem.

## Decision in one paragraph

celld, not application code, detects its own dead publisher, lifecycle,
connectivity, and consumer tasks. An unexpected task return, panic, or stale
control-loop heartbeat marks the queue runtime fatal, makes the node unready,
and causes celld to exit non-zero after bounded cleanup. The application still
must await `send()`/`sendBatch()`, handle structured or ambiguous errors, and
make consumption safe for at-least-once delivery. The operator still must run
celld under a service manager, route only to ready instances, retain enough
healthy replicas, and alert on celld and NATS signals. The runtime deliberately
uses process restart rather than in-process publisher replacement because the
JavaScript binding still owns a process-global static publisher channel.

No traffic is not evidence that a publisher is dead. A healthy publisher can
be idle for days, and a dead publisher can retain a recent “last successful
publish” timestamp. celld therefore observes task completion and a monotonic
control-loop heartbeat emitted by each task. A separate timed JetStream
account probe reports NATS dependency health.

## Responsibility boundary

```mermaid
flowchart LR
    App["Application<br/>await errors; idempotent effects"] --> Celld["celld<br/>bounded binding + supervised tasks"]
    Celld --> NATS["NATS<br/>persist, replicate, redeliver"]
    Celld -->|"exit, panic, or stale heartbeat"| Fatal["unready + bounded shutdown<br/>non-zero exit"]
    NATS -->|"dependency unavailable"| Degraded["unready but live<br/>keep reconnecting"]
    Fatal --> Operator["Operator/service manager<br/>route away, alert, restart"]
    Operator --> Celld
    Degraded --> Operator
```

| Owner | Must do | Must not be required to do |
| --- | --- | --- |
| celld | Supervise every queue task, bound waits, expose truthful status, fail pending calls, and self-terminate on an unrecoverable internal failure | Infer task health from application traffic or require each Worker to implement a publisher watchdog |
| Application | Await the queue promise, classify `QueueError`, use retry budgets, and make handlers idempotent | Poll celld internals or keep the NATS publisher alive |
| Operator | Keep celld and NATS under service management, collect metrics, configure alerts, and provide NATS failure domains/capacity | Inspect whether a Rust `JoinHandle` completed or synthesize application publishes to prove liveness |
| NATS | Persist accepted messages, replicate streams, and preserve durable consumer/redelivery state | Know whether celld's in-process dispatcher is polling its channel |

An operator remains responsible for responding to a celld alarm, but celld is
responsible for producing an accurate alarm and taking the broken node out of
service. These are complementary responsibilities.

## What the current implementation provides

- `queue.rs::start_nats` registers the publisher, lifecycle refresher,
  connectivity probe, and each configured consumer in one supervisor-owned
  `JoinSet`. A wrapper converts both returned errors and panics into typed task
  completion.
- `supervise_tasks` observes completion while celld is serving and checks the
  status registry for stale heartbeats once per second. An unexpected return,
  panic, or heartbeat older than ten seconds calls `fatal_shutdown`, marks the
  component fatal, broadcasts shutdown, and aborts the remaining queue tasks.
- Publisher, consumer, lifecycle, settlement, and connectivity waits pulse
  their own control-loop reporters. Idle tasks therefore remain healthy
  without synthetic queue traffic.
- `health_loop` combines async-nats connection events with a five-second,
  three-second-bounded `query_account()` probe. Readiness requires a successful
  probe no older than ten seconds as well as fresh task heartbeats.
- `main.rs` exposes `/__celld/live`, `/__celld/ready`, the compatibility
  `/__celld/health`, detailed `/__celld/queues/status`, and OpenMetrics at
  `/__celld/metrics`. It observes the supervisor fatal channel and returns a
  process error after bounded queue shutdown.
- The JavaScript bridge enforces the byte budget immediately, bounds channel
  reservation to five seconds, and bounds the final one-shot result to 180
  seconds. A final timeout is explicitly reported as an ambiguous,
  retryable `QUEUE_TIMEOUT`.
- Graceful shutdown first marks the queue runtime stopping and unready, then
  waits up to `CELLD_NATS_SHUTDOWN_GRACE_S` before aborting the supervisor.

This supervision covers process-local task health. `celld diagnose` remains
the deeper, read-only cluster and RAFT diagnostic; NATS stream capacity,
replica health, backup, and restoration remain operator responsibilities.

## Five states that must not be conflated

| Condition | Meaning | Correct signal and response |
| --- | --- | --- |
| Idle | No application has sent work, or a consumer has no work to pull | Task handle is running and an in-loop control heartbeat is fresh; remain ready |
| Dependency unavailable | The task is running but NATS cannot currently answer | Connectivity probe is stale/failed; become unready after debounce, keep reconnecting, do not restart-loop the process |
| Overloaded | Local request/byte limits or a durable stream limit are reached | Reject or time out callers with a structured error, emit pressure metrics; do not label the task dead |
| Dead | The task returned or panicked without shutdown being requested | Observe its `JoinHandle`; immediately become unready and initiate fatal shutdown |
| Stalled | The task still exists but has not serviced its control loop within the ten-second heartbeat deadline | The watchdog records the stale heartbeat and immediately initiates fatal shutdown; operation-age metrics provide diagnostics |

“Last successful publish,” “last consumed message,” and message throughput are
work metrics. They are not liveness metrics. Production may be completely
quiet, so an alert such as “zero publishes for five minutes” is invalid unless
the application itself promised a minimum arrival rate.

A synthetic message is also the wrong default liveness probe. It adds durable
writes and consumer side effects, can be delayed behind real work, and tests
an end-to-end application path when the question is whether one internal task
is polling. Use a non-durable in-process control heartbeat for task liveness
and a read-only JetStream API probe for dependency health.

## Implemented component status model

`QueueRuntimeStatus` stores a snapshot whose freshness is checked whenever
readiness is read. Each critical component has:

```text
component: publisher | lifecycle | connectivity | consumer:<queue>
generation: incremented on every start
state: starting | idle | pulling | publishing | dispatching | settling |
       dependency_unavailable | stopping | fatal
started_at: monotonic instant
last_control_progress: monotonic instant
phase_started_at: monotonic instant
phase_deadline: optional monotonic instant
in_flight: count
last_error_class: bounded enum, never a free-form metrics label
unexpected_exits: counter
```

The implementation uses `tokio::time::Instant`, so wall-clock changes cannot
manufacture or hide a stall. It exports durations and sanitized component
metadata, not message payloads or endpoint credentials. Status updates use a
small in-process registry and do not call NATS or Tigris.

The heartbeat executes in the component's own control loop. A separate timer
task saying “publisher healthy” would prove only that the timer task is healthy.

### State-specific progress

- **Publisher idle:** an in-loop one-second timer pulses even with no requests.
  Request reception is gated on `in_flight.len() < concurrency`, so the loop
  continues selecting shutdown, completions, and heartbeat ticks.
- **Publisher publishing:** child publish futures do not block the publisher
  control loop. The metrics registry tracks pending bytes, in-flight requests,
  ACK duration, end-to-end duration, and oldest request age. The binding's
  180-second result deadline is the final caller bound; it is not a promise
  that an ambiguous publish did not persist.
- **Consumer pulling:** the pull wait, shutdown, and heartbeat remain
  selectable, so an empty queue does not look stalled.
- **Consumer dispatching:** the loop wakes for progress ACKs while the Worker
  handler runs and reports both control progress and handler/in-flight age.
- **Consumer settling:** ACK, NAK, and DLQ waits run through heartbeat-aware,
  bounded transport operations so settlement does not hide a dead loop.
- **Connectivity and lifecycle:** timed work is wrapped with component
  heartbeats. A stale successful probe fails readiness instead of remaining
  latched healthy.

A handler that runs for a long time is not necessarily a dead consumer: its
progress ACK timer may still be operating correctly. It is stuck *application
work*.
celld exposes handler and in-flight age separately. If celld is to cancel long
handlers, add an explicit per-consumer `max_processing_seconds` policy; do not
guess a deadline from lack of completed messages. On expiry, cancellation and
NAK/redelivery are safe only under the documented at-least-once contract.

## Implemented supervisor and failure policy

The queue supervisor owns the `JoinSet` and status registry. Its task wrapper
converts a panic into an error, while `join_next()` observes both clean early
returns and errors. A one-second watchdog scan treats a component heartbeat
older than ten seconds as fatal. The current implementation does not have a
separate suspect/confirmation window: the stale check itself is the fatal
decision. Message silence never affects that decision.

The top-level celld loop owns the supervisor's fatal receiver. On a fatal
event, detailed readiness and liveness fail, queue tasks are stopped, pending
binding calls wake through channel/one-shot closure or their existing bounds,
and celld returns a non-zero error for the service manager.

1. **Transient NATS disconnect or failed account probe:** mark queue readiness
   false after the existing debounce, continue async-nats reconnection, and
   let bounded sends return a retryable error. Do not mark process liveness
   false and do not terminate solely because an external dependency is down;
   otherwise every node can enter a restart storm during a NATS incident.
2. **Individual publish/ACK failure:** complete the caller's promise with the
   existing structured error, increment metrics, and keep the task running.
3. **Unexpected publisher, lifecycle, consumer, or connectivity-task
   completion/panic:** set readiness and liveness false, log a typed fatal
   event, signal the main loop, and exit non-zero after bounded cleanup.
4. **Stale internal heartbeat:** take the same fatal path after the ten-second
   deadline. Component status and operation metrics provide heartbeat age,
   in-flight work, and local pressure without logging payloads, credentials,
   or NATS URL userinfo.
5. **Graceful SIGTERM:** set state to `stopping`, become unready, close ingress
   admission, drain within `CELLD_NATS_SHUTDOWN_GRACE_S`, NAK unfinished
   deliveries, and exit zero. A task returning in this state is expected.

This policy deliberately restarts the process rather than only the
publisher. `js.rs` stores its sender in a `OnceLock<QueuePublisher>`, and a
Tokio MPSC receiver cannot be cloned. When a publisher crashes, future sends
through that static sender correctly fail because the receiver is gone, but
celld cannot atomically install a replacement channel in the `OnceLock`.
Blindly spawning another loop would either lose the receiver or leave Workers
pointing at the old channel.

A later in-process-restart design can put a stable broker object behind the JS
binding. That broker would own a replaceable generation of publisher channel,
reject or transfer every pending request during a swap, and retain the
JetStream context/resources needed to rebuild a worker. Until those ownership
and handoff semantics exist, a clean process restart is easier to reason about
and test.

Consumers are more naturally restartable because their durable state is in
JetStream, but using one uniform fatal policy first avoids a partially
supervised system. A later version may restart a consumer from retained
registration data with exponential backoff and jitter. It must cap crash-loop
restarts, preserve the one-consumer-per-queue invariant, and become unready or
terminate after exhausting the budget.

### Operational-complexity impact

Runtime supervision adds no datastore, durable schema, or external service.
Its incremental day-two burden is the service-manager contract, readiness
routing, metric collection, alert thresholds, and a crash-loop runbook. It
removes the larger burden of application-specific watchdogs and manual
diagnosis of a process that accepts traffic after an internal queue task has
died.

The current fail-whole-process policy increases blast radius as more unrelated
queues share one celld instance: one critical consumer failure restarts that
node's entire queue runtime. Production therefore needs multiple ready
instances and restart backoff. Very large fleets should isolate workloads or
design a generation-safe component restart before putting thousands of
independent consumers behind one process.

## Readiness and liveness contract

The runtime exposes separate liveness and readiness meanings:

| Surface | Returns success when | Must not fail merely because |
| --- | --- | --- |
| `/__celld/live` | The celld process and top-level supervisor/main loop are responsive and not in fatal termination | NATS is temporarily unavailable, a stream is full, no messages are arriving, or a handler is legitimately long-running |
| `/__celld/ready` | Core runtime is ready; every configured critical queue task is running with a fresh control heartbeat; the NATS connection/account probe is fresh; shutdown has not started | A queue has been idle or a historical publish failed and later recovered |
| `/__celld/health` | Compatibility alias for aggregate readiness | A permanently latched historical success |

Startup remains unready until stream/consumer reconciliation has succeeded,
the supervisor has observed each required task's startup pulse, and the NATS
probe is fresh. Shutdown switches readiness off before draining.

Do not use liveness to express a dependency outage. Readiness removes a node
from new work while it can recover; liveness is for a process that must be
restarted. For an unexpected internal queue-task failure, celld explicitly
self-terminates, so an external liveness timeout is only a final safety net.

Local publisher pressure and durable queue capacity deserve a `degraded`
status and structured send failures, not the label “dead.” Sustained local
channel saturation may optionally remove only that node from admission. A
cluster-wide `QUEUE_FULL` condition should not make every process restart or
flap readiness; it needs a capacity alert and operator/application action.

`/__celld/queues/status` explains a 503 without exposing queue payloads:

```json
{
  "ok": false,
  "live": false,
  "ready": false,
  "nats_connected": true,
  "fatal": {
    "component": "publisher",
    "reason": "component control loop stalled"
  },
  "components": [
    {
      "component": "publisher",
      "generation": 1,
      "state": "fatal"
    }
  ]
}
```

Keep detailed status and metrics on an operator-only network surface. The
current endpoints share celld's listener, so the ingress or firewall must
prevent public access. Never include queue payloads, credentials, full
endpoint URLs, or arbitrary error strings.

## Metrics and alerts

The current implementation emits structured tracing events and the following
in-memory OpenMetrics contract from `/__celld/metrics`. Counters reset when the
process restarts, so an external collector must scrape and retain them. Queue
names are bounded deployment configuration and may be labels; message IDs,
script names, payload data, endpoint URLs, and error text are not labels.

| Metric | Type | Purpose |
| --- | --- | --- |
| `celld_queue_component_up{component,queue}` | gauge | 1 only while the named generation is running and its heartbeat is fresh |
| `celld_queue_component_state{component,queue,state}` | one-hot gauge | Distinguish idle, dependency failure, publishing, dispatching, and fatal |
| `celld_queue_component_heartbeat_age_seconds{component,queue}` | gauge | Direct stall signal; computed from a monotonic instant |
| `celld_queue_component_unexpected_exits_total{component,queue,kind}` | counter | Count clean-early exits, panics, and fatal stale-heartbeat detections |
| `celld_queue_nats_connected` | gauge | async-nats connection-event state |
| `celld_queue_nats_probe_duration_seconds` | histogram | Account-probe latency and timeouts |
| `celld_queue_publish_requests_total{queue,outcome}` | counter | Accepted, unavailable, timeout, full, and configuration outcomes |
| `celld_queue_publish_messages_total{queue,outcome}` | counter | Message-level durable publish outcomes |
| `celld_queue_publish_ack_duration_seconds{queue}` | histogram | JetStream persistence ACK latency, separate from JS enqueue time |
| `celld_queue_publish_end_to_end_duration_seconds{queue,outcome}` | histogram | Binding request through final promise result |
| `celld_queue_publisher_pending_requests` | gauge | Local channel backlog |
| `celld_queue_publisher_pending_bytes` | gauge | Used portion of `CELLD_NATS_PENDING_BYTES` |
| `celld_queue_publisher_in_flight` | gauge | Active persistence operations |
| `celld_queue_publisher_oldest_request_age_seconds` | gauge | Detect bounded-operation violations under load |
| `celld_queue_consumer_batches_total{queue,outcome}` | counter | Pull/handler/settlement results |
| `celld_queue_consumer_handler_duration_seconds{queue,outcome}` | histogram | Application execution time, not task liveness |
| `celld_queue_consumer_progress_acks_total{queue,outcome}` | counter | Whether long-running dispatches keep their leases alive |
| `celld_queue_consumer_ack_total{queue,kind,outcome}` | counter | Final ACK, NAK, progress, and term behavior |
| `celld_queue_consumer_in_flight_messages{queue}` | gauge | Messages currently held by this celld process |
| `celld_queue_consumer_oldest_in_flight_age_seconds{queue}` | gauge | Stuck application work signal |

Periodic JetStream stream/consumer depth, ACK-pending, redelivery, and oldest
message age are also useful, but collect them at a controlled interval or via
the NATS exporter; do not make every readiness request perform a large stream
scan.

Initial alert policy should include:

- page when any required `component_up` is 0 or readiness is 503 for two
  minutes, with a shorter notification for an explicit fatal event;
- page when celld exits repeatedly because of the same component (for example,
  three restarts in ten minutes);
- alert on sustained NATS probe failure without treating restarts as the fix;
- alert on publisher oldest-request age approaching its operation deadline,
  sustained pending-byte/channel saturation, or a rising retryable-error rate;
- alert on consumer in-flight age or handler latency relative to the
  application's declared processing SLO;
- alert on growing ACK-pending, redelivery, or DLQ counts even if every task is
  alive.

Do not alert on an old `last_publish_success` or `last_handler_success` alone.
Those timestamps can be exported for debugging, but they require an
application-specific expected traffic rate to be actionable.

## Bounded request behavior

The binding and supervisor bound every Worker promise:

1. A non-blocking byte reservation rejects a full local byte budget with
   retryable `QUEUE_FULL` before enqueue.
2. Channel reservation waits at most five seconds, then returns retryable
   `QUEUE_OVERLOADED`.
3. The one-shot publish result waits at most 180 seconds. `QUEUE_TIMEOUT` after
   enqueue is ambiguous because the message might have persisted; callers must
   retry with a stable idempotency key and duplicate-safe handling.
4. Fatal supervisor shutdown drops or aborts the receiver and in-flight request
   owners. Channel and one-shot closure wake waiting bindings with
   `QUEUE_UNAVAILABLE` before their outer deadline where possible.
5. Distinct metric/error outcomes preserve local pressure, durable stream
   capacity, NATS unavailability, pause, configuration failure, and ambiguous
   timeout for different operator and application responses.

The publisher channel's request count and byte semaphore protect different
resources; both are bounded and observable.

## Implementation and validation status

The current runtime includes the status registry, named `JoinSet` tasks,
control-loop heartbeats, bounded JavaScript bridge, top-level fatal receiver,
separate probes, OpenMetrics instrumentation, and test-only component
failpoints. `CELLD_QUEUE_TEST_FAILPOINT` supports `return`, `panic`, and
`freeze` actions for named components and is rejected in production mode.

Unit tests with Tokio's paused clock cover idle heartbeat freshness, stale
component/probe readiness failure, dependency recovery, label sanitization,
and operation metric accounting. The failure-domain harness covers an idle
runtime, fatal publisher return, NATS leader/quorum and network failures,
graceful shutdown, capacity rejection, DLQ transfer, full-cluster restart, and
rolling certificate/runtime changes.

Production work that remains:

1. Put every celld instance under `Restart=on-failure` or equivalent with
   bounded backoff, and route admission using `/__celld/ready`.
2. Restrict detailed status and metrics to the operator network; install the
   alerts above and retain metrics outside the process.
3. Validate the fixed heartbeat deadline under the deployment's worst-case
   CPU scheduling and queue load. Add configurable, phase-specific deadlines
   or a confirmation window if real failure-domain tests show false positives.
4. Run the signed failure-domain release gate on genuinely separate machines,
   disks, zones, and network paths; local multi-process R3 is not evidence of
   those failure domains.
5. Consider generation-safe in-process component restart only after replacing
   the static publisher channel and defining request handoff. Until then,
   retain process restart as the supported recovery action.

The acceptance criterion is not merely “the health endpoint noticed.” Every
accepted call must either receive a durable ACK result or a bounded,
documented error; every held consumer message must be ACKed, NAKed, or left in
JetStream for redelivery; and a node that cannot uphold those rules must stop
advertising readiness.
