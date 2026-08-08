# Task 5: Real failure-domain testing

Status: the deterministic single-VM TLS/mTLS R3 gate and signed artifact
pipeline are implemented and passing. The required operator-provided
three-machine gate has not been run and must not be inferred from local
process isolation.

## Problem

The existing cluster demo is valuable: on one VM it exercises two celld
processes, R3 JetStream, graceful handoff, NATS leader loss and rejoin, and a
full-cluster restart. A single host cannot validate independent disks, real
network partitions and latency, TLS rotation, zone loss, object-store outages,
or recovery from production backups. It also cannot establish production SLOs
for a real handler workload.

## Desired outcome

A repeatable three-failure-domain test environment proves the queue's stated
durability and recovery contract under controlled faults. Every run records
the workload, fault timeline, acknowledged and processed message IDs,
duplicates, DLQ contents, stream/consumer state, health transitions, and
recovery time.

```mermaid
flowchart LR
    B["Establish healthy R3 baseline"] --> W["Start traced workload"]
    W --> F["Inject one declared fault"]
    F --> O["Observe health and correctness oracles"]
    O --> R["Recover the failed component"]
    R --> V["Verify replicas current and backlog settled"]
    V --> A["Archive report and artifacts"]
```

The test contract should expect at-least-once delivery, so duplicates are
measured and application effects are verified through stable IDs or an inbox.
It must never equate “HTTP publish returned an error” with “NATS definitely did
not persist the message”; ambiguous publish windows are part of the test.

## Implemented test gates

`examples/nats-queue-failure-domain/run-tls-r3.py` creates three mutually
authenticated NATS processes, independent JetStream directories, client and
route fault proxies, celld, and a duplicate-safe oracle. Its signed result
schema records versions, topology, workload, fault timeline, reconciliation,
and content-addressed logs. The latest local run passed all 14 cases:

- production TLS/R3 baseline and idle readiness;
- fatal runtime-task death;
- stream-leader loss/rejoin and asymmetric route partition;
- celld death after the application commit and graceful shutdown in-flight;
- client-path sever, latency, and loss;
- quorum loss/recovery and complete cluster restart;
- queue-capacity rejection and durable DLQ transfer; and
- rolling runtime credentials, server certificates, client certificates, and
  CA rotation.

`run-inventory.py` validates an explicit three-host inventory, uses only
operator-supplied SSH and service commands, requires an operator result-signing
key for a release run, and restores reversible faults in `finally` paths. It
checks distinct failure-domain declarations but cannot prove provider physical
placement from inside a VM.

The local gate does not satisfy Stage A or the release acceptance criteria for
independent machines, disks, zones, real inter-host latency, or the intended
object-store provider. Those checks remain an external release gate.

## Test design

### Stage A: Production-shaped harness

- Provision three VMs in separate failure domains, with independent
  JetStream filesystems and the production R3, TLS/mTLS, credentials, private
  DNS, resource limits, and monitoring configuration from the runbook.
- Run celld on each node or on a separate three-node tier, but keep service
  units, users, data directories, and resource budgets separate.
- Use the intended S3-compatible provider, disks, instance sizes, and network
  paths. Record all versions and configuration hashes.
- Port the existing demo's correctness assertions before adding new faults.

### Stage B: Workload and oracles

- Publish uniquely identified jobs at controlled sequential, concurrent, batch,
  and sustained rates; include a representative handler and payload mix.
- Record persistence-ACK latency, accepted/rejected IDs, handler start/end,
  application commit, final ACK, redelivery, DLQ transfer, and outbox state when
  Task 3 is enabled.
- Assert no loss of a successfully acknowledged message. Classify duplicates
  separately from duplicate application effects.
- Capture queue depth, oldest age, ACK-pending, redeliveries, DLQ growth, task
  heartbeat age, disk use, replica lag, and `/__celld/health` throughout.

### Stage C: Fault matrix

Run one fault at a time before testing combinations:

| Area | Required faults |
| --- | --- |
| celld | kill during publish, kill during handler, dead publisher/consumer task, graceful shutdown with in-flight work |
| NATS | stream leader kill, one member loss/rejoin, asymmetric partition, quorum loss and recovery, complete cluster restart |
| Storage | slow disk, 70/85 percent alerts, stream or account limit, filesystem full, backup and isolated restore |
| Security | expired/revoked runtime credential, rolling credential rotation, server/client certificate and CA rotation |
| Network | latency, loss, severed celld-to-NATS path, severed NATS route, DNS seed failure |
| Bucket | S3 latency/outage during workflow state changes, outbox relay, celld restart, and NATS availability changes |
| Maintenance | rolling celld upgrade, rolling NATS upgrade, rollback, restored older queue snapshot |

Use documented VM, operating-system, NATS, celld, and network controls only;
the test must not depend on undocumented exe.dev infrastructure endpoints.

### Stage D: Automation and release gate

- Run fast process-level cases on every queue change and the multi-VM suite on
  a schedule and before supported-version upgrades.
- Make each fault reversible and require the topology to return to all replicas
  current before the next case.
- Publish a signed JSON result plus logs, metrics, topology, and message-ID
  reconciliation. Retain failed runs for incident analysis.
- Set explicit SLO budgets for publish ACK latency, failover pause, recovery,
  maximum oldest-message age, and restore RTO before declaring a release gate.

## Acceptance criteria

- The current single-VM demo remains green and the same core assertions pass
  on three independent machines with production TLS.
- Loss of any one NATS member does not lose a successfully acknowledged message
  and the cluster returns every stream and consumer replica to current state.
- celld process death at every tested publish/handler/ACK boundary produces no
  lost acknowledged work; duplicate effects are prevented by the test app's
  inbox or idempotency key.
- Runtime-task death is visible within Task 1's declared detection window and
  removes that node from readiness until safe recovery.
- Disk and queue limits reject new work with the documented typed error before
  uncontrolled host exhaustion.
- Credential and rolling version changes meet the availability budget.
- A primary and DLQ backup restore into an isolated account is consumable, and
  its expected replay/duplicate behavior is documented.
- A machine-readable reconciliation accounts for every test message as
  pending, completed, or deliberately dead-lettered.

## Responsibilities

- **celld maintainers:** deterministic harness, trace IDs and metrics, failure
  hooks for internal tasks, correctness oracle, and release criteria.
- **platform operators:** production-shaped infrastructure, safe fault
  injection, monitoring, certificates, backups, recovery, and artifact storage.
- **application owners:** representative workload, idempotency/inbox oracle,
  latency and recovery objectives, and approval of replay expectations.
