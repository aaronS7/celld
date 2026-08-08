# Queue benchmark: local R1 and R3

See the [2026-08-07 post-fix comparison](BENCHMARK-COMPARISON-2026-08-07.md)
for a same-VM preserved-binary control, current R1/R3 results, and the quorum-
recovery comparison.

See the [native-consumer comparison](BENCHMARK-NATIVE-CONSUMER-2026-08-07.md)
for the later paired benchmark of native `queue()` delivery, consumer batch
sizes 1/10/100, confirmed ACK latency, CPU/RSS, NATS traffic, and fault-gate
evidence.

This is a development benchmark of the `queues-nats-v2` binding, not a hosted
service claim. It was run three times per topology on 2026-08-06 with:

- an optimized celld 0.1.0 release binary;
- NATS Server 2.14.4 with file-backed JetStream;
- a 2-vCPU AMD EPYC 9554P VM with 7.7 GiB RAM;
- celld and all NATS processes on the same VM over loopback;
- 256-byte application padding per message;
- one stateless Worker isolate and a no-op consumer handler;
- four streams (primary and DLQ for two logical queues) and one durable
  consumer.

Run the same matrix with:

```sh
cargo build --release -p celld
./examples/nats-queue/run-benchmark.sh >r1.json
BENCH_REPLICAS=3 ./examples/nats-queue/run-benchmark.sh >r3.json
```

The current runner is broader than the historical 2026-08-06 matrix below: it
provisions three consumed queues and runs 10,000 messages at each configured
consumer batch size (1, 10, and 100). It also records confirmed-consumer-ACK
quantiles, CPU, and NATS protocol traffic. The table below preserves the
original single-consumer results rather than pretending they were generated
by the expanded runner.

## Results

Ranges below are the three observed runs. Rates are messages per second.

| measurement | R1 | R3 |
| --- | ---: | ---: |
| Full HTTP request through persistence ACK, p50 | 0.341–0.390 ms | 0.588–0.728 ms |
| Full HTTP request through persistence ACK, p95 | 0.747–1.067 ms | 1.268–1.512 ms |
| Estimated queue contribution, p50 | 0.150–0.173 ms | 0.363–0.464 ms |
| Sequential `send()` | 8,772–12,195/s | 2,959–3,571/s |
| 32 concurrent `send()` calls | 39,063–52,632/s | 17,730–25,641/s |
| `sendBatch(100)`, one batch at a time | 18,149–26,110/s | 3,736–4,684/s |
| Eight concurrent `sendBatch(100)` calls to consumed queue | 46,729–57,803/s | 15,385–16,779/s |
| Consumer handler receipt, 100-message batches | 43,103–45,249/s | 20,161–23,981/s |
| Publish through confirmed JetStream drain | 20,661–23,041/s | 8,666–9,488/s |
| Delivery latency, p50 | 206–249 ms | 540–590 ms |

The high-resolution latency probe alternates a JSON no-op request and a
one-message send over one HTTP/1.1 keep-alive connection. The full latency is
the practical ingress-to-durable-ACK time. The estimated queue contribution
subtracts each paired no-op time; it also includes JSON encoding and the queue
binding bridge, so it is not a raw NATS-only measurement.

`sendBatch()` crosses the JavaScript/host boundary once, but this version still
publishes and awaits every contained JetStream message individually. That is
why one batch at a time is faster than sequential `send()`, but slower than
many concurrent sends. Eight concurrent batches keep more persistence ACKs in
flight and produce the highest publish rate in this test.

The benchmark fixes `CELLD_WORKERS=1` so its process-local observation map is
coherent. Consequently the work consumer starts after the long publish
request releases that isolate. The delivery-latency figure includes that
intentional queueing and should not be treated as a multi-isolate production
latency prediction. The publish-through-drain rate is still useful as the
single-isolate end-to-end baseline.

## Setup and resource observations

| measurement | R1 | R3 |
| --- | ---: | ---: |
| NATS ready | 57–62 ms | 299–753 ms |
| celld ready with streams and consumer current | 56–75 ms | 510–666 ms |
| Total temporary topology ready | 119–138 ms | 969–1,268 ms |
| celld peak RSS | about 52 MiB | about 52 MiB |
| Aggregate NATS peak RSS | 54–57 MiB | 228–241 MiB |
| JetStream directory after the matrix | about 8.2 MiB | about 51 MiB |

The setup is one celld process plus either one or three NATS processes. celld
automatically creates four streams and the consumer from the two bindings in
`wrangler.benchmark.jsonc`; no stream commands are needed. The runner requires
the release celld binary, `nats-server`, `curl`, `jq`, and Python 3. It uses
temporary directories and removes all processes and data on exit.

The run intentionally leaves 15,900 messages in the producer-only stream to
make retained storage measurable. Their logical JetStream state was about
8.6 MB in both topologies. R3 consumes more physical disk and aggregate memory
because it maintains three copies plus RAFT state.

## Interpretation boundary

R3 on one 2-vCPU VM adds CPU and disk contention while avoiding real network
latency. A production cluster adds TLS and cross-host RTT, but usually has more
total CPU and independent disks. Real handlers also perform application I/O.
Repeat this benchmark on the intended instance types, disks, zones, TLS
configuration, payload distribution, Worker count, and handler workload
before setting an SLO or capacity limit.
