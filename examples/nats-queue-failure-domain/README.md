# Queue failure-domain tests

`run-tls-r3.py` is the fast, single-VM process-isolation gate. It creates three
TLS/mTLS NATS servers with independent JetStream directories and exercises
runtime supervision, leader and quorum loss, route and client network faults,
graceful and fatal celld shutdown, capacity, DLQ transfer, full cluster restart,
and rolling runtime/server/client CA rotation.

```sh
cargo build -p celld
./examples/nats-queue-failure-domain/run-tls-r3.py \
  --output /tmp/celld-queue-r3
./examples/nats-queue-failure-domain/verify-result.py \
  /tmp/celld-queue-r3
```

Pass `--signing-key PATH` to use an operator-owned RSA private key. Without it,
the runner creates an ephemeral test key and marks that weaker trust level in
the result. A release artifact should be checked with:

```sh
./examples/nats-queue-failure-domain/verify-result.py \
  --require-operator-signature /path/to/result
```

`result.json` follows `result-schema.json`. Logs are content-addressed in the
report, while `result.json.sha256`, `result.sig`, and `result-public-key.pem`
cover the report itself. `aggregate-results.py` verifies and combines multiple
runs without accepting a failed run.

The bucket-backed workflow gate uses a real MinIO server and a fault proxy. It
tests output-gated writes, forced local-state restoration, S3 latency, an S3
outage during celld startup, and simultaneous replacement of all NATS state.

```sh
MINIO_BIN=/path/to/minio MC_BIN=/path/to/mc \
  ./examples/nats-queue-workflow/run-bucket-test.sh
```

The local R3 topology is not evidence of separate machine, disk, zone, or
network failure domains. The scheduled release gate must run the inventory
runner on three operator-provided machines whose failure-domain claims are
established outside celld. In particular, three exe.dev VMs must not be
described as distinct failure domains without provider documentation proving
that placement property.

## Operator-provided three-machine gate

Copy `inventory.example.json`, replace every placeholder, and validate it
before touching the machines:

```sh
./examples/nats-queue-failure-domain/run-inventory.py \
  /secure/path/queue-inventory.json --check
```

The inventory names exactly three distinct failure domains, SSH targets,
JetStream devices, TLS endpoints, reversible service commands, the traced
workload/oracle endpoints, and explicit SLO budgets. `failureDomainEvidence`
is an operator assertion copied into the result; celld cannot verify a
provider's physical placement from inside a VM.

The workload endpoint must expose the example's `/enqueue` contract through a
load balancer that survives one celld machine loss. The oracle must expose
`/state` with the `oracle.py` schema and be reachable by both the runner and
queue consumers. Keep credentials out of the inventory; reference local CA and
client-certificate paths through `httpTls` and use the host's normal SSH agent.

Run the destructive gate only in a dedicated environment:

```sh
./examples/nats-queue-failure-domain/run-inventory.py \
  /secure/path/queue-inventory.json --execute \
  --signing-key /secure/path/release-result-key.pem \
  --output /var/lib/celld-results/queue-r3-$(date +%s)
```

The runner probes all hosts, captures versions, verifies current R3 resources,
reconciles a traced baseline, kills and rejoins the primary stream leader, and
proves traffic survives loss and restart of one celld machine. Remote commands
are executed exactly as listed over non-interactive SSH and recorded in the
signed artifact. Recovery commands run from `finally` blocks, but an operator
must still watch the test and be prepared to restore a host manually.

An operator key is required by default. `--allow-ephemeral-signature` exists
only for rehearsals; its result will fail `verify-result.py
--require-operator-signature`. Validate the runner itself with:

```sh
python3 examples/nats-queue-failure-domain/test-inventory.py
```
