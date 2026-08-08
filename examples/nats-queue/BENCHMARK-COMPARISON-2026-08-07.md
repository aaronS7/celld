# NATS queue post-fix benchmark comparison

Date: 2026-08-07

## Conclusion

The fixes do not show a major steady-state performance regression under the
local benchmark. Against a preserved pre-fix binary on the same VM, current R1
end-to-end drain was 8.7% lower and queue ACK contribution p50 was 10.8%
higher, while concurrent send throughput was unchanged and batch throughput
was 5.4% higher. Current R3 end-to-end drain was 2.1% higher, queue ACK
contribution p50 was 19.4% lower, and the main send rates improved.

The latest recovery fix is more important on its intended path. Before the
fix, the quorum-loss case failed after 27.531 seconds because a recovered pull
error retained an expired component deadline. After the fix, the same case
completed successfully in 6.304 seconds and the complete 14-case TLS/mTLS R3
gate passed. The case duration includes RAFT recovery, readiness, and a
post-recovery publish; it is not a pure reconnect-latency measurement.

## Method

Both binaries were measured on the same 2-vCPU AMD EPYC 9554P VM with NATS
Server 2.14.4, file-backed JetStream, loopback networking, a 256-byte payload,
one stateless Worker isolate, and a no-op consumer. Each primary comparison has
three runs per binary and topology using the standard workload:

- 300 alternating no-op/persistence-ACK probes;
- 500 sequential single-message sends;
- 5,000 single-message sends at concurrency 32;
- 10,000 messages in sequential batches of 100; and
- 10,000 messages published in eight concurrent batches and drained through
  the consumer.

One additional current-binary run per topology was made after the control runs
to check ordering bias. Both confirmations fell within the observed shape and
did not change the conclusion.

| Binary | SHA-256 | Qualification |
| --- | --- | --- |
| Preserved pre-fix release artifact | `46b15e8071236c4fed0f054a0036713514c97e4e4d9dc92bc0acb9269ddfec28` | Best available same-host code control; built from the dirty branch before the later idempotency, embedded-backend, and recovery changes, so it is not a reproducible Git revision |
| Current release | `95aeaeb17c5fe17c467e43f6991a47224bf3d1b8469b7b7178e1f91cd8be5b63` | Includes the completed queue tasks and recovered-pull deadline fix |

Lower is better for latency and memory; higher is better for rates. Values are
the median of three runs, followed by the observed range.

## Same-VM R1 comparison

| Measurement | Pre-fix control | Current | Median change |
| --- | ---: | ---: | ---: |
| Queue ACK contribution p50 | 0.185 ms (0.160–0.191) | 0.205 ms (0.187–0.217) | +10.8% |
| Queue ACK contribution p95 | 0.489 ms (0.442–0.555) | 0.592 ms (0.526–0.853) | +21.1% |
| Sequential `send()` | 8,772/s (7,463–11,628) | 8,065/s (7,937–10,870) | -8.1% |
| 32 concurrent `send()` calls | 36,765/s (35,971–52,083) | 36,496/s (26,178–49,020) | -0.7% |
| `sendBatch(100)` | 15,625/s (15,175–20,243) | 16,474/s (16,340–22,026) | +5.4% |
| Work publish | 41,152/s (40,323–41,494) | 37,594/s (36,232–44,248) | -8.6% |
| Consumer handler receipt | 32,362/s (32,051–33,113) | 29,586/s (29,070–36,364) | -8.6% |
| Publish through confirmed drain | 17,065/s (16,949–17,271) | 15,576/s (15,456–18,868) | -8.7% |
| Delivery latency p50 | 295 ms (287–295) | 327 ms (282–337) | +10.8% |
| celld peak RSS | 51.8 MiB (51.7–51.9) | 52.1 MiB (52.1–52.7) | +0.6% |

R1 therefore has a modest latency/end-to-end regression signal, not a broad
throughput collapse. Three samples are insufficient to call the 8–21% changes
statistically significant, especially because the ranges overlap and the
latest fix is on an error branch that this healthy workload never executes.
A longer, CPU-isolated run should be the release gate if the R1 tail matters.

## Same-VM R3 comparison

| Measurement | Pre-fix control | Current | Median change |
| --- | ---: | ---: | ---: |
| Queue ACK contribution p50 | 0.465 ms (0.377–0.476) | 0.375 ms (0.367–0.402) | -19.4% |
| Queue ACK contribution p95 | 1.127 ms (0.851–1.729) | 0.877 ms (0.801–0.987) | -22.2% |
| Sequential `send()` | 2,924/s (2,688–3,067) | 3,448/s (3,268–3,650) | +17.9% |
| 32 concurrent `send()` calls | 17,422/s (16,667–22,624) | 22,422/s (16,835–25,773) | +28.7% |
| `sendBatch(100)` | 3,339/s (3,224–4,196) | 5,115/s (3,253–5,394) | +53.2% |
| Work publish | 12,255/s (11,876–17,241) | 14,124/s (11,834–15,015) | +15.3% |
| Consumer handler receipt | 18,797/s (18,349–22,676) | 19,011/s (18,519–19,268) | +1.1% |
| Publish through confirmed drain | 7,593/s (7,246–8,628) | 7,752/s (7,184–8,157) | +2.1% |
| Delivery latency p50 | 700 ms (596–709) | 655 ms (654–713) | -6.4% |
| celld peak RSS | 51.7 MiB (51.5–52.0) | 52.2 MiB (51.9–52.3) | +1.0% |

The large R3 send-rate percentages have wide and overlapping ranges, so they
should be read as “no regression observed,” not as a production improvement
claim. End-to-end drain, handler rate, memory, and delivery latency are the
more stable summary: they are effectively flat or slightly better.

## Why the historical numbers look faster

Compared only with the original 2026-08-06 results, current median end-to-end
drain appears 30.8% lower for R1 and 13.1% lower for R3. That comparison is
confounded by time and VM conditions. When the preserved old binary was rerun
under the current conditions, its R1 median was already 24.2% below the
original historical median and its R3 median was 14.9% below it. The paired
same-VM control is therefore the defensible code comparison.

The VM was not dedicated: existing user services were preserved, and R3 runs
put celld plus three NATS processes on two CPUs. These results are useful for
regression detection, not production capacity planning.

## Scope boundary

This benchmark exercises the supervised NATS transport, queue bindings, and
no-op consumer. It does not execute the Task 3 workflow Durable Object, its
outbox/inbox tables, output-gated bucket writes, alarms, or reconciler. It
therefore cannot quantify Task 3 latency or Tigris cost. That requires a
separate outbox-on/off benchmark against the intended object store.

Raw JSON for this run is retained under:

```text
/tmp/celld-nats-current-r1-{1,2,3}.json
/tmp/celld-nats-current-r3-{1,2,3}.json
/tmp/celld-nats-control-old-r1-{1,2,3}.json
/tmp/celld-nats-control-old-r3-{1,2,3}.json
/tmp/celld-nats-current-confirm-{r1,r3}.json
```
