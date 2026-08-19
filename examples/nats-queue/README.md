# NATS queue binding

This example exercises the experimental `queues-nats-v2` binding. A public
`POST /enqueue` calls `env.TASKS.send()`. celld waits for a JetStream
persistence ACK, pulls the message through the queue's durable consumer, and
delivers a native `queue(batch, env, ctx)` event to the same Worker. Untouched
messages are implicitly ACKed on success; handlers can ACK or retry each
message independently, and exhausted retries transfer to a durable DLQ.

The normal deployment configuration is in `wrangler.jsonc`. It declares:

- `TASKS`, a producer with one fleet-wide consumer;
- `BACKLOG`, a producer-only queue used to demonstrate capacity rejection;
- byte and message limits under `celld.queues` for both queues.

Production nodes use the same `CELLD_NATS_URLS` and immutable
`CELLD_NATS_NAMESPACE`. They also default to three JetStream replicas and
require TLS. See the [production runbook](../../docs/nats-queues-production.md)
for credentials, storage sizing, and service configuration. The scripts here
are isolated local tests and intentionally run NATS without TLS.

## Single-server demo

Build celld and install `nats-server` and `jq`, then run:

```sh
cargo build -p celld
./examples/nats-queue/run-demo.sh
```

The script starts a temporary file-backed JetStream server and one local celld
process. It verifies:

- one-message and batch publishing through the Worker binding;
- stable application idempotency keys suppress repeated single and batch
  publishes, and retain the first payload if a caller incorrectly reuses a
  key for different content;
- mixed-key batches and invalid keys fail before persisting any work;
- persistence before the producer receives success;
- explicit per-message retry is redelivered with a higher attempt number;
- exhausted work is persisted in the DLQ;
- a producer-only queue is provisioned;
- a full stream rejects new work as `QueueError` code `QUEUE_FULL` without
  affecting readiness or the other queue; and
- the final supervised component status remains live and ready.

## Cluster demo

The second script starts three temporary JetStream servers with R3 streams and
two celld processes:

```sh
./examples/nats-queue/run-cluster-demo.sh
```

It verifies that two celld nodes share work without broadcasting it, SIGTERM
hands an in-flight message to the remaining worker, an R3 stream elects a new
leader and keeps accepting work after that NATS member stops, the member can
rejoin with current replicas, and queued work survives a complete three-node
NATS restart.

## Local benchmark

`run-benchmark.sh` starts one temporary file-backed NATS server (or three with
`BENCH_REPLICAS=3`) and one celld process, provisions four logical queues,
warms the runtime, and emits one JSON result document:

```sh
cargo build --release -p celld
./examples/nats-queue/run-benchmark.sh >queue-benchmark.json
```

The producer-only `benchmark-acks` queue isolates persistence-ACK measurements
from consumer work. Three work queues configure consumer batch sizes 1, 10,
and 100 and each measure publish rate, handler rate, delivery latency,
confirmed-consumer-ACK p50/p95/p99, and time until JetStream confirms the
stream is drained. The default scenarios are 500 sequential `send()` calls,
5,000 32-way concurrent calls, 10,000 messages in 100-message `sendBatch()`
calls, and 10,000 end-to-end messages for each consumer batch size. Override
them with `BENCH_SEQUENTIAL_MESSAGES`, `BENCH_CONCURRENT_MESSAGES`,
`BENCH_BATCH_MESSAGES`, `BENCH_WORK_MESSAGES`, and `BENCH_PAYLOAD_BYTES`.

The result also records NATS startup time, celld startup plus stream
provisioning time, stream/consumer counts, retained JetStream bytes, disk use,
process CPU/RSS, and aggregate NATS protocol message/byte counters.
`operationAckMs` measures the time the Worker awaited each `send()` or
`sendBatch()` promise; `clientTotalMs` includes the surrounding HTTP request.
Because celld's JavaScript clock currently has 1 ms resolution, the Python
standard-library probe also measures individual requests with a nanosecond
monotonic clock over one keep-alive connection. It reports a matched no-op HTTP
distribution, the full HTTP-to-persistence-ACK distribution, and their
estimated difference. Set its sample count with `BENCH_ACK_PROBE_MESSAGES`.
The benchmark uses `CELLD_WORKERS=1` because its observation map is
intentionally process-local. Its deployment-shaped configuration is in
`wrangler.benchmark.jsonc`.

These are loopback measurements. Production TLS, network latency, multiple
consumers, and real handler work must be benchmarked on the intended topology
before choosing capacity targets. Set `BENCH_REPLICAS=3` to start three local
NATS processes and run the same matrix against R3 streams; the default is `1`
for a fast development baseline.

See the [observed local R1/R3 results](BENCHMARK.md) for the methodology,
measured ranges, resource use, and interpretation limits from this VM.
The [native-consumer comparison](BENCHMARK-NATIVE-CONSUMER-2026-08-07.md)
contains the paired legacy/native results, confirmed-ACK distributions, and
raw artifact paths.

All three scripts use temporary directories and clean up their processes and data.
The Worker's `/processed` array exists only to make these demos observable; it
is not durable application storage. A real handler must write idempotently to
its database or Durable Object before its handler and tracked work resolve.
