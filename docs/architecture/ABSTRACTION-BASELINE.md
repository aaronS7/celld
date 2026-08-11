# Abstraction roadmap baseline

Captured on 2026-08-09 for AR-000, CP-000, and QX-000.

This document is the shared characterization gate for
`COMPOSITION-ROOT-AND-HOST-CONTRACTS-PLAN.html` and
`QUEUE-CORE-EXTRACTION-PLAN.html`. It records the state before source moves so
later tasks can distinguish a regression from a pre-existing condition.

## Repository state

- Baseline commit: `ef0c545d07383fae5ee4ddede5266a561242a48d`
- Branch: `codex/nats-queue-bindings-mvp`
- The worktree was already dirty. Existing edits were preserved.
- `crates/celld/main.rs` and `crates/celld/lib.rs` were clean, so CP-001 has no
  source overlap at its mechanical-move boundary.
- `crates/celld/js.rs`, `runtime.rs`, `queue.rs`, `queue/admin.rs`, and
  `queue/status.rs` were modified. `queue/accounting.rs`, `queue/control.rs`,
  `queue/hibernation.rs`, and `queue/lifecycle.rs` were untracked. Those files
  are treated as owned in-progress work and must not be replaced from `HEAD`.
- The workspace contained three crates: `celld`, dependency-free
  `celld-logic`, and `celld-ltx`. No fourth crate existed.

## Composition behavior inventory

The pre-move executable implementation was 5,789 lines in
`crates/celld/main.rs`; the library facade was 147 lines.

- `Action` and process command dispatch lived in `main.rs` at the CLI edge.
- `Message`, `AppHandle`, and `Actor` all lived in `main.rs`.
- `Actor::drive` was the only production caller of `celld_logic::on_event`.
- `Actor::execute` exhaustively matched every `celld_logic::Effect`; it had no
  wildcard arm. Completion events were returned through the same serialized
  actor loop.
- `async_main` owned CLI dispatch, configuration reads, adapter construction,
  actor/runtime task ownership, ingress startup, and shutdown ordering.
- `lib.rs` publicly exposed most implementation modules so the binary could
  reach them. It also temporarily owned `CellActivityGuard`, `WorkerJob`,
  `WorkerPool`, and `worker_compat`.

Externally visible command output was captured before CP-001:

- `cargo run -q -p celld -- --help` exited 0; stdout SHA-256 was
  `8774781d9c652d6dc06891112f047a3bd6f178d3db64bc8760bf9201256204fa`.
- `cargo run -q -p celld -- --version` exited 0 and printed
  `celld 0.1.0+local (debug)`; stdout SHA-256 was
  `a309ba50b222ec6b446896467b5e6ed184ba5548c5c05a5a4c63479b8a79a3f5`.

### Process-global host wiring

`js.rs` installed these service families in process-global `OnceLock` values:

- Durable Object dispatch: `DO_CALL_TX` / `set_do_call_tx`
- gate dispatch: `GATE_TX` / `set_gate_tx`
- service fetch: `SVC_CALL_TX` / `set_svc_call_tx`
- static assets: `ASSET_CALL_TX` / `set_asset_call_tx`
- queue delivery: `QUEUE_DISPATCH_TX` / `set_queue_dispatch_tx`
- queue publishing: `QUEUE_PUBLISHER` / `set_queue_publisher`
- service RPC: `SVC_RPC_TX` / `set_svc_rpc_tx`
- Durable Object RPC: `RPC_CALL_TX` / `set_rpc_call_tx`
- arm gate: `ARM_GATE` / `set_arm_gate`
- outbound WebSocket: `OUTBOUND_WS_TX` / `set_outbound_ws_tx`

The file also had process registries for pending gates/cancellations, streams,
WebSockets, loader state, and aborts. These are not all service senders, but
their ownership must be reviewed while making runtimes independently
constructible. Queue control authentication separately used
`peer_probe::INSTALLED_SIGNER` / `install_signer`.

### Startup environment reads in the composition root

Ordinary startup settings were sampled at multiple points in `main.rs`, not as
one validated value. They included:

- actor/lifecycle: `CELLD_TTL_MS`, `CELLD_LAZY_NODE_LEASE`,
  `CELLD_LEASE_LINGER_MS`, `CELLD_ADVERTISE`,
  `CELLD_OPERATION_DEADLINE_MS`, `CELLD_IDLE_EVICT_S`,
  `CELLD_PRESSURE_OWNERSHIP`, `CELLD_MAX_OUTBOUND_WEBSOCKETS`, and
  `CELLD_OUTPUT_GATE`;
- capacity/runtime: `CELLD_MAX_RESIDENT_CELLS`, `CELLD_ACTIVATIONS`,
  `CELLD_HIBERNATIONS`, `CELLD_WORKERS`, `CELLD_MAX_COHOSTED`,
  `CELLD_TOKIO_THREADS`, `CELLD_LOAD_SAMPLE_MS`, `CELLD_MAX_RSS_MB`,
  `CELLD_MAX_CPU_PERCENT`, and `CELLD_LOCAL_CACHE_MAX_BYTES`;
- identity/storage: `CELLD_NODE`, `CELLD_WATCH`, `CELLD_ADVERTISE`, and the
  command-line/storage environment handled by startup adapters;
- local worker/queue setup: `CELLD_WORKER_LOADER` and the
  `CELLD_TEST_*` local artifact, binding, consumer, policy, and embedded-control
  settings.

`CELLD_VALIDATE`, `CELLD_TEST_GENERATION`,
`CELLD_TEST_FAIL_PUBLISH_ONCE`, and runtime startup barrier/failure settings
are intentional validation or test controls and are not blindly folded into
production configuration. Adapter-specific credentials and operation-time
failpoints likewise stay with their adapters until their owning task designs a
value boundary.

## Queue dependency inventory

The pre-separation queue root was 6,554 lines. It combined pure model values,
resource planning, NATS materialization, environment parsing, runtime timing,
health/status, queue dispatch, and supervision.

Host dependencies observed at the gate:

- `queue.rs` imported `crate::js`, `crate::peer_probe`, `RuntimeManager`,
  `async_nats`, Tokio synchronization/tasks/time, `QueueRuntimeStatus`, and
  `S3Ownership`; it also sampled queue/NATS environment and clocks.
- `control.rs` imported `crate::peer_probe` and therefore reached the
  process-global signer.
- `lifecycle.rs` mixed deterministic records/reconciliation with
  `async_nats::jetstream` and `bytes::Bytes` in its concrete repository.
- `hibernation.rs` mixed deterministic records/transitions with filesystem
  paths and writes, `crate::bucket::Bucket`, S3 environment/credentials, and
  archive opening.
- `accounting.rs` had no forbidden host dependency and was already a clean
  deterministic candidate.
- `QueueRuntimeIdentity` contained an `Arc<S3Ownership>` lease store.
- `js.rs`, `fleet.rs`, `deploy.rs`, and `main.rs` consumed queue contracts and
  policy types, establishing the compatibility surface that later moves must
  preserve.

The pure plan candidates initially defined in `queue.rs` were
`QueueConsumerConfig`, `QueuePolicy`, `QueueStreamPlan`, `QueueConsumerPlan`,
`QueuePlannedResource`, `QueueResourcePlan`, `QueuePlanOptions`, and
`build_resource_plan`. `QueueConsumerRegistration` also carried host routing
script data and therefore remained a host integration type at this gate.

## Compatibility-sensitive test evidence

The existing tests cover the values that must survive source moves:

- control canonical bytes, record digests, signature domains, field binding,
  expiry/lease checks, mutation failure, and byte-identical ack retry;
- lifecycle serialization/digests, corruption projection, CAS conflicts,
  takeover/repair, activation hints, idle policy, and exact archive/delete/
  restore fences;
- hibernation record sealing, leases, corruption projection, immutable local
  archive objects, manifest-last publication, and destructive postconditions;
- capacity/expiry boundary arithmetic;
- resource and durable names, event/dead-letter IDs, deployment generation,
  consumer revisions, policy normalization, and material-field validation.

The credentialed S3 archive test was the only ignored Rust test. It requires
`CELLD_QUEUE_ARCHIVE_TEST_S3_ROOT` and S3 credentials. NATS broker,
multi-machine, and other operator-provided example scripts remain explicit
external gates; they were not silently counted as local baseline coverage.

## Baseline commands and outcomes

All commands ran from `/home/exedev/celld` on 2026-08-09.

| Command | Outcome |
| --- | --- |
| `cargo fmt --all -- --check` | passed |
| `cargo check --workspace --all-targets` | passed |
| `cargo test -p celld --lib` | passed: 109, failed: 0, ignored: 1 |
| `cargo test -p celld --lib queue::accounting::tests` | passed: 2 |
| `cargo test -p celld --lib queue::control::tests` | passed: 14 |
| `cargo test -p celld --lib queue::lifecycle::tests` | passed: 17 |
| `cargo test -p celld --lib queue::hibernation::tests` | passed: 7, ignored: 1 credentialed S3 test |
| `cargo test -p celld-logic` | passed; the package currently exposes 0 default unit/doc tests |
| `cargo test -p celld-ltx` | passed all unit, differential, fault, fuzz, file, MinIO, resilience, helper, property, and doc-test targets |
| `cargo run -q -p celld -- --help` | passed; output hash recorded above |
| `cargo run -q -p celld -- --version` | passed; output hash recorded above |

## Unblocked work

This evidence completes AR-000, CP-000, and QX-000. It unblocks CP-001 and
QX-001 through QX-005. CP-001 is the next composition task because its files
are clean and its required change is a behavior-neutral relocation.
