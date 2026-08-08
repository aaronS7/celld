# Embedded queue benchmark

The embedded backend is an opt-in experimental profile, not a hosted-service
SLO. These results measure short local bursts through Durable Object SQLite,
the celld output gate, and an S3-compatible bucket. They define the tested
envelope; they do not establish a production ceiling.

## Environment and workload

Three runs per topology were recorded on 2026-08-07 with:

- an optimized celld 0.1.0 release build;
- a 2-vCPU AMD EPYC 9554P VM with 7.7 GiB RAM;
- one celld process and one MinIO process on loopback;
- output-gated fleet-bucket replication enabled;
- 256-byte application padding per message;
- one producer-only queue and one queue consumed in 100-message batches;
- 100 ACK probes, 100 sequential sends, 500 concurrent sends, 1,000 batch
  sends, and 1,000 consumed messages after warmup.

Run the one-shard profile with:

```sh
cargo build --release -p celld
MINIO_BIN=/path/to/minio MC_BIN=/path/to/mc \
  ./examples/embedded-queue/run-benchmark.sh >embedded-s1.json
```

The four-shard comparison used:

```sh
MINIO_BIN=/path/to/minio MC_BIN=/path/to/mc \
  BENCH_SHARDS=4 BENCH_EMBEDDED_WORKERS=4 BENCH_APP_WORKERS=4 \
  ./examples/embedded-queue/run-benchmark.sh >embedded-s4.json
```

## Results

Rates are messages per second. The four-shard consumer instrumentation is
disabled because process-local state is not coherent across four application
workers; drain is measured from the queue's durable shard state.

| Measurement | 1 shard, 1 app worker | 4 shards, 4 app workers |
| --- | ---: | ---: |
| Full HTTP request through replicated ACK, p50 | 8.08–9.04 ms | 8.22–9.43 ms |
| Estimated queue contribution, p50 | 7.60–8.53 ms | 7.67–8.83 ms |
| Sequential `send()` | 118–123/s | 109–121/s |
| 32 concurrent `send()` calls | 96–105/s | 268–276/s |
| `sendBatch(100)` | 3,096–4,926/s | 1,908–2,732/s |
| Consumed-work publish | 2,188–2,725/s | 2,660–3,509/s |
| Publish through durable drain | 1,779–2,217/s | 708–799/s |
| Publish-to-durable-drain latency | 451–562 ms | 1,251–1,412 ms |
| Drain after publisher returned | 60–77 ms | 952–1,015 ms |
| celld peak RSS | 147–155 MiB | 248–250 MiB |

One shard was the better small-machine default. Four shards improved
concurrent single-message acceptance but reduced batch and end-to-end drain
rates on two CPUs. Shards are a contention boundary, not a free throughput
multiplier.

The first consumer alarm follows `max_batch_timeout` for a partial batch and
fires immediately for a full batch. Later enqueues can tighten but cannot
slide the partial-batch deadline. Producer-only queues arm no delivery alarm;
an expiry alarm is retained only when `max_age_seconds` requires one.

## Matched NATS control

The same 100/500/1,000/1,000 matrix was run three times against local
file-backed JetStream R1:

```sh
BENCH_SEQUENTIAL_MESSAGES=100 \
BENCH_CONCURRENT_MESSAGES=500 \
BENCH_BATCH_MESSAGES=1000 \
BENCH_WORK_MESSAGES=1000 \
BENCH_ACK_PROBE_MESSAGES=100 \
  ./examples/nats-queue/run-benchmark.sh >nats-r1.json
```

| Measurement | Embedded S1 | NATS R1 |
| --- | ---: | ---: |
| Estimated queue contribution, p50 | 7.60–8.53 ms | 0.177–0.302 ms |
| Sequential `send()` | 118–123/s | 5,263–12,500/s |
| 32 concurrent `send()` calls | 96–105/s | 23,810–41,667/s |
| `sendBatch(100)` | 3,096–4,926/s | 17,544–23,256/s |
| Publish through durable drain | 1,779–2,217/s | 9,346–12,987/s |

This is not a comparison between S3 and a production R3 NATS cluster. Both
backends were local, NATS used R1, and MinIO is not Tigris. It does show the
shape of the trade: embedded removes a service but puts queue-state commits on
the object-store durability path.

## S3 requests, bytes, idle behavior, and restore

The measured workload interval contained 2,700 messages. Concurrent writes to
one cell can share one LTX upload, so object operations are workload-shaped
rather than one fixed number per message.

| Measurement | Embedded S1 | Embedded S4 |
| --- | ---: | ---: |
| S3 requests during workload | 742–758 | 801–840 |
| `PutObject` requests | 740–750 | 793–817 |
| Request bytes | 4.22–4.23 MB | 3.22–3.24 MB |
| Retained LTX objects | 756–757 | 799–802 |
| Retained LTX bytes | 4.17–4.18 MB | 3.16–3.17 MB |
| Ready after forced bucket restore | 0.997–1.087 s | 0.772–0.904 s |
| Restore requests | 812–813 | 933–936 |

During ten idle seconds, all S1 runs made three node-lease `PutObject`
requests and no queue-specific periodic writes. The conformance test also
asserts that an idle embedded queue creates no new LTX objects over six
seconds. Node leases and the bucket wake scanner remain fleet costs even when
the queue is idle.

Restore request count currently scales with retained LTX history: the S1
restore listed and read hundreds of small objects. Compaction policy and a
long-duration restore test are required before projecting recovery cost from
this short run.

For a provider charging `A` dollars per million Class A operations, the
request component is:

```text
monthly Class A cost = monthly Class A requests / 1,000,000 × A
```

At an illustrative `$5 / million PUTs`, the dense S1 matrix's 0.274–0.278
PUTs per message is about `$1.37–$1.39 / million messages` for those PUTs
alone. That is not a bill forecast. Sparse messages can require separate
enqueue, wake, claim, settlement, ownership, and cleanup writes; retries add
more work; storage, GET/LIST/DELETE operations, and fleet-wide background
traffic are separate.

## Capacity and support boundary

- There is no production SLO for the embedded backend yet. Use it only for a
  development or explicitly approved low-volume pilot that can tolerate the
  measured latency and at-least-once duplicates.
- Start with one shard. A shard count is durable queue identity and requires
  an explicit drain/migration to change.
- Configure at least one embedded worker per concurrently active shard. Queue
  handlers and public requests also share application-worker capacity. The
  four-shard profile was stable with four application workers; a one-worker
  four-shard profile timed out under concurrent publication.
- Do not infer sustained capacity from the 1,000-message burst. Repeat a soak
  against the intended bucket, network, payload distribution, handler, CPU,
  and retention period before choosing quotas or an SLO.
- Large payloads multiply LTX and restore bytes. Prefer a bucket object plus a
  small verified pointer when the application can manage blob lifecycle.
- NATS remains the recommended backend for sustained throughput, independently
  scalable consumers, or a backlog whose delivery state must not share the
  fleet bucket's failure and cost path.
