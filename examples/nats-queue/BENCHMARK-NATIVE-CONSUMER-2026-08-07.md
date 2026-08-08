# Native queue consumer benchmark comparison

Date: 2026-08-07

## Result

Native `queue(batch, env, ctx)` delivery passed the loss and celld-process
resource gates against the preserved HTTP-adapter binary. Across three same-VM
runs per binary and topology:

- every R1 and R3 run delivered exactly 10,000 unique messages at configured
  consumer batch sizes 1, 10, and 100, with no duplicate delivery;
- median confirmed-drain regression was 12.8–20.5% on R1 and 17.1–21.5% on
  R3, within the 25% budget;
- median celld CPU increased 4.3% on R1 and 2.5% on R3;
- median celld peak RSS increased 3.4% on R1 and 3.6% on R3; and
- every native run recorded exactly 10,000 accepted JetStream ACK
  confirmations per batch-size scenario and zero failed confirmations.

The whole-stack CPU result needs a separate qualification. Median combined
celld plus NATS CPU increased 14.0% on R1 and 13.9% on R3, above a 10% budget
if that budget is interpreted across both processes. That is consistent with
the new reliability behavior: each successful message now performs a
JetStream confirmed ACK request/reply. The R1 NATS counters observed 30,007
additional outbound protocol messages for 30,000 consumed messages. This is a
measured infrastructure cost, not an application-level exactly-once guarantee.

## Method

Both binaries ran on the same 2-vCPU AMD EPYC 9554P VM with NATS Server
2.14.4, file-backed JetStream, loopback networking, one Worker isolate, a
256-byte payload, and a no-op native or adapter consumer. Run order alternated
by repetition to reduce ordering bias. Each binary/topology pair ran three
times with:

- 300 alternating HTTP no-op/persistence-ACK probes;
- 500 sequential `send()` calls;
- 5,000 `send()` calls at concurrency 32;
- 10,000 messages in sequential `sendBatch(100)` calls; and
- three independent 10,000-message publish/consume/drain scenarios with
  configured consumer batch sizes 1, 10, and 100.

The benchmark window records process CPU ticks, peak RSS, and aggregate NATS
`/varz` message/byte counters. ACK-confirmation p50/p95/p99 values use
Prometheus cumulative-bucket interpolation over a dedicated fine-grained
histogram. Lower is better for latency and memory; higher is better for rates.

| Binary | SHA-256 | Qualification |
| --- | --- | --- |
| Preserved HTTP-adapter release | `95aeaeb17c5fe17c467e43f6991a47224bf3d1b8469b7b7178e1f91cd8be5b63` | Same dirty branch immediately before native consumer dispatch; retained as `/tmp/celld-native-queue-baseline` |
| Native consumer release | `c8d57c09f9d434e1fe6c85b3f8cf24944b0feaa349a209aba2a5633b2168f644` | Native event dispatch, per-message settlement, and confirmed final NATS ACKs |

Neither artifact is a reproducible Git revision because this work was
performed in an already-dirty development worktree. The binary hashes and raw
results identify the exact measured artifacts.

## End-to-end drain

Rates are messages per second. Values are the median of three runs followed by
the observed range.

| Topology | Consumer batch | HTTP adapter | Native consumer | Median change | 25% gate |
| --- | ---: | ---: | ---: | ---: | --- |
| R1 | 1 | 2,715 (2,694–2,749) | 2,367 (2,333–2,935) | -12.8% | Pass |
| R1 | 10 | 11,601 (11,574–11,933) | 9,225 (9,050–9,643) | -20.5% | Pass |
| R1 | 100 | 16,779 (16,313–17,241) | 14,104 (13,870–14,347) | -15.9% | Pass |
| R3 | 1 | 925 (895–1,003) | 726 (703–815) | -21.5% | Pass |
| R3 | 10 | 4,235 (4,211–4,651) | 3,512 (3,333–3,547) | -17.1% | Pass |
| R3 | 100 | 7,364 (7,236–7,764) | 5,924 (5,249–6,494) | -19.5% | Pass |

The configured batch size was also the observed mean, p50, p95, p99, minimum,
and maximum in every run. The decreasing relative cost at larger batches does
not eliminate per-message confirmation: native celld still confirms every
successful message independently, with at most 32 confirmations in flight.

## Native confirmed-ACK latency

Values are median p50/p95/p99 across the three native runs. The histogram had
10,000 accepted observations for every cell and no failed series.

| Topology | Consumer batch | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| R1 | 1 | 0.088 ms | 0.319 ms | 0.967 ms |
| R1 | 10 | 0.208 ms | 0.725 ms | 1.606 ms |
| R1 | 100 | 0.538 ms | 1.496 ms | 2.492 ms |
| R3 | 1 | 0.414 ms | 1.315 ms | 2.366 ms |
| R3 | 10 | 0.708 ms | 2.130 ms | 4.009 ms |
| R3 | 100 | 1.619 ms | 4.402 ms | 4.955 ms |

Larger pull batches release more confirmations together and saturate the
bounded confirmation concurrency, so their per-message distribution is
higher. R3 also includes RAFT replication and local contention among three
NATS processes on two CPUs.

## Send and handler rates

Producer-only rates remained mixed rather than showing a general collapse.

| Topology | Measurement | HTTP adapter median | Native median | Change |
| --- | --- | ---: | ---: | ---: |
| R1 | Sequential `send()` | 10,417/s | 9,434/s | -9.4% |
| R1 | 32 concurrent `send()` | 37,313/s | 35,714/s | -4.3% |
| R1 | `sendBatch(100)` | 16,181/s | 16,207/s | +0.2% |
| R3 | Sequential `send()` | 2,513/s | 2,825/s | +12.4% |
| R3 | 32 concurrent `send()` | 17,123/s | 20,747/s | +21.2% |
| R3 | `sendBatch(100)` | 3,257/s | 3,824/s | +17.4% |

Native handler-receipt medians for consumer batches 1, 10, and 100 were
2,548/s, 12,422/s, and 22,883/s on R1, and 767/s, 4,753/s, and 10,163/s on
R3. Confirmed drain is the stronger comparison because handler receipt occurs
before the final ACK round trips complete.

## Setup and resources

| Topology | Measurement | HTTP adapter median | Native median | Change |
| --- | --- | ---: | ---: | ---: |
| R1 | Topology ready | 131 ms | 144 ms | +9.9% |
| R3 | Topology ready | 1,484 ms | 1,328 ms | -10.5% |
| R1 | celld CPU in benchmark window | 3,290 ms | 3,430 ms | +4.3% |
| R3 | celld CPU in benchmark window | 4,350 ms | 4,460 ms | +2.5% |
| R1 | celld peak RSS | 58,720 KiB | 60,700 KiB | +3.4% |
| R3 | celld peak RSS | 58,704 KiB | 60,792 KiB | +3.6% |
| R1 | celld + NATS CPU | 5,630 ms | 6,420 ms | +14.0% |
| R3 | celld + NATS CPU | 23,140 ms | 26,360 ms | +13.9% |

The runner provisions eight streams and three consumers. R1 median aggregate
NATS protocol counters changed from 86,936 inbound / 75,836 outbound messages
to 86,943 inbound / 105,843 outbound. R3 counters include route and RAFT
traffic and had wider run-to-run variation, so they are useful for estimating
the full local topology cost but not for a per-message network bill.

## Fault evidence

After the performance matrix, the TLS/mTLS R3 fault runner passed and its
signed result verified successfully:

```text
/tmp/celld-native-consumer-r3-faults/result.json
runId: b74d50cb-3aac-493b-bf3d-7e3397540dd9
result: 14/14 cases passed
signature trust: ephemeral-test-key
```

The cases include stream-leader loss/rejoin, asymmetric route partition,
client sever/latency/loss, quorum loss/recovery, complete cluster restart,
celld death after application commit, graceful in-flight shutdown, capacity,
DLQ, and certificate rotation. This remains a single-VM process-isolation
gate, not evidence of three independent production failure domains.

## Raw results

```text
/tmp/celld-native-consumer-legacy-r1-{1,2,3}.json
/tmp/celld-native-consumer-native-r1-{1,2,3}.json
/tmp/celld-native-consumer-legacy-r3-{1,2,3}.json
/tmp/celld-native-consumer-native-r3-{1,2,3}.json
/tmp/celld-native-consumer-r3-faults/result.json
```

These are regression and tradeoff measurements, not production capacity
claims. Repeat them on the intended hosts, disks, TLS/network topology,
payload distribution, Worker count, and handler workload before setting an
SLO or cost envelope.
