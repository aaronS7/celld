# Distributed queue control: remaining release work

Status: the local implementation sequence is complete. The active plan now
contains only the external production-evidence gate. Detailed descriptions of
the resolved DQC-001 through DQC-010 work have been removed from this active
plan; retained evidence lives in the
[implementation audit](IMPLEMENTATION-AUDIT.md), the
[authority ADR](DISTRIBUTED-QUEUE-CONTROL-ADR.md), and the executable
[R1/R3 suite](../../examples/nats-queue/run-distributed-control-tests.sh).

## Q-011: Prove the production envelope

Status: `external_gate`.

Run the distributed queue-control protocol on the intended production topology
and produce signed evidence that local R1/R3 behavior survives independent
infrastructure failures. This is release qualification, not another protocol
implementation phase.

### Required topology

- exactly three documented failure domains with independent machines and
  JetStream filesystems;
- production TLS/mTLS, credentials, DNS, routes, resource limits, and service
  management;
- the intended S3-compatible object store and production network paths;
- a load-balanced workload endpoint that survives one celld machine loss;
- a durable correctness oracle reachable by the runner and queue consumers;
- an operator signing key and explicit SLO budgets.

Do not treat three VM process boundaries as independent failure domains unless
provider documentation establishes that placement property.

### Execution sequence

1. Copy and complete
   `examples/nats-queue-failure-domain/inventory.example.json`.
2. Validate the inventory without touching remote machines:

       ./examples/nats-queue-failure-domain/run-inventory.py \
         /secure/path/queue-inventory.json --check

3. Rehearse the baseline and recovery commands in the dedicated qualification
   environment.
4. Run sustained traced traffic while exercising distributed pause/resume,
   controller-restarted drain, and three-epoch handoff.
5. Inject one reversible fault at a time:
   - celld death during publish, control ACK, handler dispatch, and settlement;
   - NATS leader loss, member loss/rejoin, asymmetric route partition, quorum
     loss/recovery, and complete cluster restart;
   - disk latency, capacity thresholds, filesystem exhaustion, and isolated
     restore;
   - runtime credential revocation/rotation and server/client certificate
     rotation;
   - celld-to-NATS, NATS-route, DNS, and object-store disruption;
   - rolling celld/NATS upgrade, rollback, and restored older queue state.
6. Require every recovery step to return all streams, consumers, and the
   queue-control KV to current replicas before the next fault.
7. Execute the signed release run:

       ./examples/nats-queue-failure-domain/run-inventory.py \
         /secure/path/queue-inventory.json --execute \
         --signing-key /secure/path/release-result-key.pem \
         --output /var/lib/celld-results/queue-r3-$(date +%s)

8. Verify and retain the signed result, logs, metrics, topology, configuration
   hashes, and message-ID reconciliation.

### Acceptance criteria

- No successfully acknowledged message is lost.
- Every test message is reconciled as pending, completed, or deliberately
  dead-lettered.
- Duplicate deliveries do not create duplicate application effects.
- A stale consumer revision never starts a handler after committed handoff.
- Pause, drain, and handoff report completion only with the required signed
  participant, publisher, and postcondition evidence.
- Loss of one NATS member or one celld machine stays within the availability
  budget and the topology returns to all replicas current.
- Queue and disk capacity fail with explicit backpressure before uncontrolled
  host exhaustion.
- Credential, certificate, upgrade, rollback, backup, and restore cases meet
  their declared budgets.
- Signed artifacts establish publish-ACK latency, failover pause, recovery
  time, maximum oldest-message age, and restore RTO.

## Later compatibility cleanup

After production rollout completes and the rollback window closes, separately
remove the legacy `--from-generation` / `--to-generation` aliases and any
development-only metadata compatibility path no longer needed by supported
versions. This cleanup is not a Q-011 release blocker.

## Handoff

The detailed production test matrix is in
[Task 5](05-failure-domain-testing.md). Operator setup and commands are in the
[failure-domain example](../../examples/nats-queue-failure-domain/README.md).
No DQC implementation phase remains open.
