# Abstraction roadmap progress

Task completion evidence for `ABSTRACTION-ROADMAP.html`. The shared pre-move
characterization is in `ABSTRACTION-BASELINE.md`.

## CP-001 — Move executable implementation behind one library entrypoint

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/main.rs`
- `crates/celld/app/mod.rs`
- `crates/celld/lib.rs`

Outcome:

- The former binary implementation moved mechanically to `app/mod.rs`.
- Its only functional-name change was `main` to the public `run` entrypoint.
- `main.rs` is five lines and calls only `celld::run()`.
- A local `use crate as celld` alias keeps the relocated self-crate paths
  unchanged, reducing review noise and preserving the source-only character of
  the move.
- The sole production `celld_logic::on_event` call remains in the relocated
  actor loop, and effect execution remains exhaustive.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo fmt --all -- --check` | passed |
| `cargo check --workspace --all-targets` | passed |
| `cargo test -p celld --lib` | passed: 109, failed: 0, ignored: 1 credentialed S3 test |
| `cargo run -q -p celld -- --help \| sha256sum` | `8774781d9c652d6dc06891112f047a3bd6f178d3db64bc8760bf9201256204fa`, identical to CP-000 |
| `cargo run -q -p celld -- --version \| sha256sum` | `a309ba50b222ec6b446896467b5e6ed184ba5548c5c05a5a4c63479b8a79a3f5`, identical to CP-000 |
| `rg -n 'celld_logic::on_event|\\bon_event\\(' crates/celld --glob '*.rs'` | one production call in `app/mod.rs`; one documentation mention in `lib.rs` |

Remaining risk:

- This task deliberately does not reduce the 5,790-line application module.
  CP-002 and CP-003 own that separation.
- The `celld` alias is a temporary migration aid inside `app/mod.rs`; later
  module separation can replace it with direct `crate::` paths where useful.

Newly unblocked: CP-002 and CP-004.

## CP-002 — Separate CLI parsing and startup configuration

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/app/cli.rs`
- `crates/celld/app/config.rs`
- `crates/celld/app/mod.rs`

Outcome:

- `Action`, CLI settings, precedence, validation, and help rendering now live
  in `app/cli.rs`.
- `ProcessInputs` captures arguments and an allow-listed environment snapshot
  before the Tokio runtime starts. The allow-list intentionally excludes AWS
  credentials, peer-signer re-exec material, and adapter-owned secrets.
- `StartupConfig` validates and resolves application-owned settings once,
  including actor policy, capacity, queue backend/namespace, local fixture
  contracts, worker/runtime limits, wake cadence, and shutdown grace.
- `Actor::new` receives typed configuration; it no longer samples process
  state. `app/mod.rs` contains no `std::env` read.
- Queue/backend adapter settings not owned by the composition root remain in
  their adapters. Re-exec secret removal and operation-time failpoints were
  not moved into the snapshot.
- Six pure unit tests cover CLI precedence and rejection plus configuration
  precedence, positive-value validation, and local fixture parsing without
  mutating the process environment.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo fmt --all -- --check` | passed |
| `cargo check --workspace --all-targets` | passed |
| `cargo test -p celld --lib` | passed: 115, failed: 0, ignored: 1 credentialed S3 test |
| `cargo run -q -p celld -- --help \| sha256sum` | baseline hash `8774781d9c652d6dc06891112f047a3bd6f178d3db64bc8760bf9201256204fa` |
| `cargo run -q -p celld -- --version \| sha256sum` | baseline hash `a309ba50b222ec6b446896467b5e6ed184ba5548c5c05a5a4c63479b8a79a3f5` |
| `env CELLD_ADDR=127.0.0.1:0 CELLD_ACTIVATIONS=0 cargo run -q -p celld` | exited 1 before binding with `CELLD_ACTIVATIONS must be greater than zero, not 0` |
| `rg -n 'std::env::|env::var' crates/celld/app/mod.rs` | zero hits |

Remaining risk:

- Queue/NATS, control-plane, fleet, and JS adapters still own their own
  operational settings and credentials. Their configuration values should be
  injected only when the corresponding adapter boundary is migrated, rather
  than expanding `StartupConfig` into a repository-wide service locator.

Newly unblocked: CP-003.

## CP-003 — Separate actor, effect execution, and ingress modules

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/app/mod.rs`
- `crates/celld/app/actor.rs`
- `crates/celld/app/effects.rs`
- `crates/celld/app/ingress.rs`

Outcome:

- `app/actor.rs` owns the mailbox, actor state, timers, in-flight effect
  futures, and the sole production call to `celld_logic::on_event`.
- `app/effects.rs` is the actor's tightly coupled child module and exhaustively
  executes every `celld_logic::Effect` without a wildcard arm. Completion
  events still return through the serialized actor loop.
- `app/ingress.rs` adapts HTTP, peer, WebSocket, management, service, asset,
  and queue requests without referencing lifecycle `State`, `Effect`, or
  `on_event`.
- `app/mod.rs` is reduced to composition, dependency construction, startup
  ordering, task supervision, and shutdown. It no longer contains actor,
  effect-execution, or ingress implementations.
- Module imports remain explicit. The only exception is the effect executor,
  which is deliberately a private child of `actor` so effect execution can use
  actor-owned completion and timing types without widening their visibility.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo fmt --all -- --check` | passed |
| `cargo check --workspace --all-targets` | passed |
| `cargo test -p celld-logic` | passed: 0 unit/doc tests exposed by the package |
| `cargo test -p celld --lib` | passed: 115, failed: 0, ignored: 1 credentialed S3 test |
| `cargo run -q -p celld -- --help \| sha256sum` | baseline hash `8774781d9c652d6dc06891112f047a3bd6f178d3db64bc8760bf9201256204fa` |
| `cargo run -q -p celld -- --version \| sha256sum` | baseline hash `a309ba50b222ec6b446896467b5e6ed184ba5548c5c05a5a4c63479b8a79a3f5` |
| `rg -n 'celld_logic::on_event\|\\bon_event\\(' crates/celld --glob '*.rs'` | one production call in `app/actor.rs`; one documentation mention in `lib.rs` |
| `rg -n 'State\|Effect::\|celld_logic::on_event\|\\bon_event\\(' crates/celld/app/ingress.rs` | zero hits |
| `rg -n '^\\s*_\\s*=>' crates/celld/app/effects.rs` | zero hits |
| `git diff --check` | passed |

Remaining risk:

- The split is intentionally source-only. Some adapter construction in
  `app/mod.rs` still reads adapter-owned settings and uses process-global host
  channels; CP-005 owns their instance-level injection after CP-004 gives the
  shared records neutral owners.
- `app/ingress.rs` remains large because it keeps all protocol adaptation in
  one module. Further protocol-specific splitting should happen only when it
  produces a clearer ownership boundary, not to satisfy a line-count target.

Roadmap effect: AR-100 is complete. CP-005 remains blocked only on CP-004.

## CP-004 — Give neutral host contracts one owner outside js.rs

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/queue/contracts.rs`
- `crates/celld/queue.rs`
- `crates/celld/host/mod.rs`
- `crates/celld/host/contracts.rs`
- `crates/celld/js.rs`
- `crates/celld/runtime.rs`
- `crates/celld/assets.rs`
- `crates/celld/app/actor.rs`
- `crates/celld/app/ingress.rs`
- `crates/celld/lib.rs`

Outcome:

- `QueueEventInput`, `QueueEventMessage`, `QueueEventResult`, and
  `QueueRetryDecision` now have one canonical definition in
  `queue/contracts.rs`. The file imports no V8, NATS, object-store, Tokio,
  environment, or `crate::js` dependency and is ready for later queue-core
  extraction.
- Exact-byte characterization tests pin the delivery and settlement JSON
  field names, field order, optional fields, retry delay, timestamp spelling,
  and deserialization defaults at the new owner.
- Value-only HTTP, RPC, request-identity, and WebSocket dispatch records now
  live in `host/contracts.rs`. Runtime, asset, actor, and ingress consumers use
  that canonical owner directly.
- `js.rs` remains the owner of effectful channel envelopes, reply senders,
  deadlines, permits, metrics guards, concrete publishers, isolate state, and
  isolate-polled WebSocket queues.
- A documented `js.rs` re-export preserves the existing public adapter paths
  during migration. It contains no duplicate definitions and is scheduled for
  removal by CP-007 after compatibility consumers have migrated.
- Existing queue, runtime, and JS edits in the dirty worktree were preserved;
  this task changed ownership and imports only.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo fmt --all -- --check` | passed |
| `cargo check -p celld --all-targets` | passed without warnings |
| `cargo check --workspace --all-targets` | passed |
| `cargo test -p celld --lib queue::` | passed: 82, failed: 0, ignored: 1 credentialed S3 test, filtered: 35 |
| `cargo test -p celld --lib` | passed: 117, failed: 0, ignored: 1 credentialed S3 test |
| queue-contract exact JSON tests | passed: delivery bytes; settlement bytes and defaults |
| `rg -n 'pub struct QueueEvent(Input\|Message\|Result)\|pub struct QueueRetryDecision' crates/celld/js.rs` | zero hits |
| forbidden dependency scan over `queue/contracts.rs` and `host/contracts.rs` | zero V8, NATS, object-store, environment, Tokio, or `crate::js` hits |
| canonical-definition scan | each moved queue and host value is defined exactly once, in its contracts module |
| `cargo run -q -p celld -- --help \| sha256sum` | baseline hash `8774781d9c652d6dc06891112f047a3bd6f178d3db64bc8760bf9201256204fa` |
| `cargo run -q -p celld -- --version \| sha256sum` | baseline hash `a309ba50b222ec6b446896467b5e6ed184ba5548c5c05a5a4c63479b8a79a3f5` |
| `git diff --check` | passed |

Remaining risk:

- The temporary `js` re-export intentionally preserves old type paths. CP-007
  must remove it only after every compatibility consumer is inventoried.
- Process-global channel installation and the adapter-owned request envelopes
  remain unchanged. CP-005 now owns their one-family-at-a-time migration to
  per-runtime services.
- `host/contracts.rs` is a host boundary, not a candidate for
  `celld-queue-core`; only `queue/contracts.rs` crosses that later crate gate.

Newly unblocked: CP-005. CP-004's side of the QX-007 and AR-400 prerequisites
is also complete; their queue-separation prerequisites remain.

## QX-001 — Create an internal queue model and typed plan errors

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/queue/model/mod.rs`
- `crates/celld/queue/model/plan.rs`
- `crates/celld/queue/model/ids.rs`
- `crates/celld/queue.rs`
- `crates/celld/queue/admin.rs`

Outcome:

- `QueueConsumerConfig`, `QueuePolicy`, every resource-plan DTO,
  `build_resource_plan`, policy/consumer/generation validation, deterministic
  naming, SHA-256 identity derivation, defaults, and limits now live under
  `queue/model` with one canonical definition each.
- Model failures use the explicit `QueuePlanError` enum. Its display text
  preserves the previous operator-facing messages, including environment-limit
  names, while callers returning `anyhow::Result` retain ordinary `?`
  conversion at the adapter boundary.
- Runtime-owned `QueueSettings` converts its parsed operator ceilings and plan
  settings into plain `QueuePolicyLimits` and `QueuePlanOptions`. The model
  neither reads nor knows about the environment.
- `QueueConsumerRegistration` remains in `queue.rs` because it combines the
  mutable host routing script with artifact identity and a model config. Its
  pure consumer-revision derivation moved into `model/ids.rs`.
- `queue.rs` re-exports the established public plan types and constants while
  consuming their model definitions internally; no duplicate compatibility
  definitions were introduced.
- Moving digest ownership exposed an implicit parent import in `queue/admin.rs`.
  The admin adapter now imports its own `sha2` dependency explicitly.
- No validated identity newtype was introduced: this source-only task found no
  cross-field mixup that justified changing the established string-shaped API.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo fmt --all -- --check` | passed |
| `cargo check --workspace --all-targets` | passed without warnings |
| `cargo test -p celld --lib queue::model::` | passed: 4, failed: 0 |
| `cargo test -p celld --lib queue::` | passed: 86, failed: 0, ignored: 1 credentialed S3 test, filtered: 35 |
| `cargo test -p celld --lib` | passed: 121, failed: 0, ignored: 1 credentialed S3 test |
| model golden tests | exact resource names, subjects, durable name, consumer revision, serialized plan bytes, and deployment generation passed |
| typed-error characterization | exact error variant and previous display text passed |
| forbidden dependency scan over `queue/model` | zero `async_nats`, host-module, environment, or Tokio hits |
| canonical-definition scan | all moved plan values and `build_resource_plan` are defined only in `queue/model/plan.rs` |
| `git diff --check` | passed |

Remaining risk:

- `QueuePolicy` intentionally refers to the pure lifecycle policy and
  `QueueResourcePlan` to the pure control mode. Those sibling modules still
  contain concrete adapters today; QX-002 and QX-004 will separate those
  adapters without changing the model wire types.
- Runtime materialization, JetStream configuration, environment parsing, and
  host routing remain in `queue.rs`, as required. The root module is still
  large until the remaining QX adapter splits complete.

Roadmap effect: AR-300 is in progress. QX-001's side of QX-007 is complete.

## QX-002 — Split lifecycle model and NATS repository adapter

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/queue/lifecycle.rs`
- `crates/celld/queue/adapters/mod.rs`
- `crates/celld/queue/adapters/nats_lifecycle.rs`
- `crates/celld/queue.rs`
- `crates/celld/queue/admin.rs`

Outcome:

- Lifecycle records, policies, validation, idle decisions, corruption
  projection, transitions, and the backend-neutral `QueueLifecycleStore` CAS
  reconciliation remain together in `queue/lifecycle.rs`.
- `NatsQueueLifecycleStore`, JetStream KV reads and writes, `bytes::Bytes`
  conversion, backend conflict classification, and every helper accepting a
  JetStream store now live in `queue/adapters/nats_lifecycle.rs`.
- Queue runtime and admin callers use the adapter explicitly. The adapter
  translates transport and revision failures but contains no lifecycle policy
  or state-transition decisions.
- The generic fake-store tests remain beside the reconciliation logic and
  continue to cover stale records, conflict retry, corruption projection, and
  sealed repair behavior without a broker.
- Plan and resource inputs use the dependency-clean model definitions exposed
  by QX-001; no duplicate lifecycle or plan owner was introduced.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo test -p celld --lib queue::lifecycle::tests` | passed: 17, failed: 0 |
| `cargo test -p celld --lib queue::` | passed: 86, failed: 0, ignored: 1 credentialed S3 test, filtered: 35 |
| `cargo check -p celld --all-targets` | passed without warnings |
| `cargo check --workspace --all-targets` | passed without warnings |
| `rg -n 'async_nats\|jetstream\|bytes::' crates/celld/queue/lifecycle.rs` | zero hits |
| lifecycle golden coverage | durable record bytes/digests, activation-hint subject and durable evidence, transition fences, and repair projection passed |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk:

- JetStream error classification remains an adapter concern and is exercised
  through the existing repository behavior; the credential-free focused suite
  does not attempt a live broker write race.
- Lifecycle still refers to pure queue plan values. QX-008 will move both into
  the same dependency-clean crate only after the complete QX-007 gate passes.

Roadmap effect: QX-002's side of QX-007 is complete. QX-003 and QX-004 remain
ready and can proceed without changing this adapter boundary.

## QX-003 — Split hibernation records from archive storage

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/queue/hibernation.rs`
- `crates/celld/queue/adapters/mod.rs`
- `crates/celld/queue/adapters/archive.rs`
- `crates/celld/queue/admin.rs`

Outcome:

- Hibernation operation records, phases, leases, destructive and restoration
  postconditions, archive manifest values, canonical serialization, digesting,
  corruption projection, and transition rules remain in
  `queue/hibernation.rs`.
- `QueueArchiveStore`, local staging and atomic publication, create-only object
  writes, S3-compatible bucket access, archive URI-to-storage parsing, and all
  filesystem effects now live in `queue/adapters/archive.rs`.
- `ArchiveConfig` samples S3 endpoint and region settings at the admin boundary
  and is passed explicitly when opening a store. Admin snapshot and restore
  helpers receive the resulting storage handle rather than opening storage from
  the hibernation model.
- Pointer key and digest validation remain model-owned public behavior used by
  the adapter. Existing validation order, constant-time digest comparisons,
  immutable-object semantics, resumable local staging path, and
  manifest-publication-last ordering are preserved.
- The local and credentialed S3 storage tests moved beside the concrete
  adapter. Pure hibernation tests no longer compile filesystem or object-store
  setup into their module.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo test -p celld --lib queue::hibernation::tests` | passed: 6, failed: 0 |
| `cargo test -p celld --lib queue::adapters::archive::tests` | passed: 1 local contract, failed: 0, ignored: 1 credentialed S3 contract |
| `cargo test -p celld --lib queue::` | passed: 86, failed: 0, ignored: 1 credentialed S3 test, filtered: 35 |
| `cargo check --workspace --all-targets` | passed without warnings |
| `rg -n 'crate::bucket\|std::env\|std::fs\|OpenOptions\|PathBuf' crates/celld/queue/hibernation.rs` | zero hits |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk:

- The S3 immutability contract still requires explicit credentials and
  `CELLD_QUEUE_ARCHIVE_TEST_S3_ROOT`; it remains ignored in credential-free
  runs exactly as before.
- Archive transition orchestration remains in the celld admin adapter, as
  intended. QX-008 moves only the deterministic hibernation records and rules,
  not JetStream snapshot/restore commands or storage I/O.

Roadmap effect: QX-003's side of QX-007 is complete. QX-004 and QX-005 remain
ready; QX-006 stays blocked until both finish.

## QX-004 — Inject queue record authentication

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/queue/control.rs`
- `crates/celld/queue/ports/mod.rs`
- `crates/celld/queue/ports/auth.rs`
- `crates/celld/queue/adapters/mod.rs`
- `crates/celld/queue/adapters/peer_auth.rs`
- `crates/celld/queue.rs`
- `crates/celld/queue/admin.rs`
- `crates/celld/peer_probe.rs`

Outcome:

- `QueueRecordDomain` owns the exact participant and acknowledgement signature
  domains. `QueueRecordSigner` and `QueueRecordVerifier` accept only a queue
  domain and canonical payload bytes, with typed sign and verification errors.
- Participant and acknowledgement records expose explicit `sign_with` and
  `validate_with` APIs. Canonicalization, payload-digest mutation order, lease
  and expiry checks, and signature-failure projection remain in
  `queue/control.rs`; it no longer reads the installed process signer.
- `PeerQueueRecordAuth` is the sole production bridge to peer-probe domain
  signing and Ed25519 verification. Runtime publishers and admin readers pass
  that capability explicitly at their adapter call sites.
- Control tests use a deterministic in-memory authenticator with the previous
  fixture public key. They need no peer-probe global or cryptographic adapter
  setup while continuing to prove mutation rejection and idempotent retry
  bytes.
- The exact domain strings are asserted directly, and an unavailable fake
  signer is projected to the existing typed
  `QueueControlValidationError::SignerUnavailable` result.
- Peer-probe's now-unused test-only queue signing helpers were removed; its
  production signer installation, re-exec handling, probe identity, and domain
  framing remain unchanged.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo test -p celld --lib queue::control::tests` | passed: 15, failed: 0 |
| `cargo test -p celld --lib queue::` | passed: 87, failed: 0, ignored: 1 credentialed S3 test, filtered: 35 |
| `cargo check --workspace --all-targets` | passed without warnings |
| `rg -n 'crate::peer_probe\|INSTALLED_SIGNER\|install_signer' crates/celld/queue/control.rs` | zero hits |
| production domain-signing call-site scan | only `queue/adapters/peer_auth.rs` calls peer-probe `sign_domain_payload` and `verify_domain_payload` |
| canonical/signature coverage | participant canonical bytes and digest, both exact domains, ACK tuple and watermark binding, mutation rejection, expiry, lease binding, and byte-identical retry passed |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk:

- The production signer intentionally remains process-global inside the
  peer-probe adapter because it is anchored in the node lease. Queue core sees
  only an injected capability and cannot install or discover that global.
- QX-008 must move `queue/ports/auth.rs` with `control.rs`; the concrete
  peer-probe implementation remains in celld.

Roadmap effect: QX-004's side of QX-007 is complete. QX-005 is the final
adapter split required before QX-006 can run its status-and-clock audit.

## QX-005 — Replace concrete S3 lease ownership with a lease-reader port

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/queue.rs`
- `crates/celld/queue/ports/mod.rs`
- `crates/celld/queue/ports/lease.rs`
- `crates/celld/queue/adapters/mod.rs`
- `crates/celld/queue/adapters/ownership_lease.rs`
- `crates/celld/app/mod.rs`

Outcome:

- `QueueRuntimeIdentity` now contains only immutable node ID, process
  generation, probe public key, lease TTL, and continuity values. It has no
  object-store or lease-reader handle.
- `QueueLeaseObservation` is the minimum value needed to validate a current
  queue-control lease. The async `QueueLeaseReader` port returns only that value
  or a typed read failure.
- A private celld runtime authority pairs the value-only identity with an
  injected reader after startup validation. Queue core and control records
  never see `S3Ownership`.
- `OwnershipQueueLeaseReader` is the sole runtime adapter from
  `S3Ownership::read_queue_node_lease` to the queue observation. The app
  composition root constructs it beside the actor-owned S3 store and passes it
  separately to queue startup.
- Lease validation retains the exact node, process generation, non-empty ETag,
  probe-key, and strict expiry fences. Missing observations and reader failures
  still fail closed; distributed control still requires continuous renewal and
  the installed process probe key.
- An in-memory reader test covers the valid projection plus discontinuity,
  wrong node, wrong generation, missing ETag, wrong key, expiry at the exact
  boundary, missing record, and backend failure without S3.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo test -p celld --lib queue::tests::injected_queue_lease_reader_preserves_every_fail_closed_fence` | passed: 1, failed: 0 |
| `cargo test -p celld --lib queue::control::tests` | passed: 15, failed: 0 |
| `cargo test -p celld --lib queue::` | passed: 88, failed: 0, ignored: 1 credentialed S3 test, filtered: 35 |
| `cargo check --workspace --all-targets` | passed without warnings |
| direct `QueueRuntimeIdentity` field inspection | value-only; no reader or store handle |
| `rg -n 'ownership_store::S3Ownership\|Arc<crate::ownership_store' crates/celld/queue.rs crates/celld/queue` | zero hits in `queue.rs`; remaining reviewed hits are the concrete ownership adapter and privileged admin orchestration |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk:

- Privileged admin commands still use `S3Ownership` directly to enumerate all
  fleet leases. That is deliberate host orchestration and is not embedded in a
  core-visible runtime identity.
- The lease-reader port is asynchronous and remains injected as an `Arc` at
  the celld runtime edge. The immutable observation itself contains no handle,
  clock, or object-store type.

Roadmap effect: QX-005's side of QX-007 is complete. QX-006 is now ready; all
five adapter-separation prerequisites for its status-and-clock audit pass.

## QX-006 — Keep runtime status and timing outside the model

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/queue/lifecycle.rs`

Outcome:

- `QueueRuntimeStatus`, component reporters, Tokio `Instant`, readiness and
  liveness deadlines, mutex-backed counters, OpenMetrics rendering, and runtime
  health remain in celld's `queue/status.rs` and runtime loops.
- Capacity policy consumes a plain `QueueCapacityObservation` whose
  `observed_at_ms` is supplied by the adapter. Logical expiry receives the
  broker publication timestamp, observation time, and configured age as
  values.
- Lifecycle idle decisions consume a complete `QueueIdleSample`; control,
  lifecycle, and hibernation transition APIs receive explicit `now_ms`, expiry,
  deadline, and postcondition values. No prospective core function samples a
  clock or status singleton.
- The three generic lifecycle repository tests formerly used Tokio only as an
  executor for immediately-ready fake-store futures. A small safe
  standard-library test executor now polls those futures, removing the final
  prospective core Tokio reference without changing repository behavior.
- `status.rs` remains an adapter consumer of accounting pressure, lifecycle
  state/decision labels, and immutable operation status values. No metrics or
  health state moved inward.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo test -p celld --lib queue::status::tests` | passed: 8, failed: 0 |
| `cargo test -p celld --lib queue::accounting::tests` | passed: 2, failed: 0 |
| `cargo test -p celld --lib queue::lifecycle::tests` | passed: 17, failed: 0 |
| `cargo check --workspace --all-targets` | passed without warnings |
| clock/status scan across model, accounting, contracts, control, lifecycle, hibernation, and ports | zero Tokio, `Instant`, `SystemTime`, `std::time`, runtime-status, component, metrics, or environment hits |
| explicit-time scan | deterministic records and decisions receive timestamps, deadlines, durations, and observations as values |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk:

- The standard-library test executor is intentionally limited to fake futures
  that make progress when polled; it is not a general async runtime and is used
  only inside lifecycle unit tests.
- At QX-006 completion, `QueueActivityRegistry` still remained a
  dependency-clean in-process coordination value in control. It owned no
  clock, status reporter, metric, Tokio primitive, or host adapter; QX-007
  below records its final host ownership.

Roadmap effect: QX-001 through QX-006 and CP-004 are complete. QX-007 is now
ready to run the full forbidden-dependency and canonical-owner convergence
gate.

## QX-007 — Pass the internal forbidden-dependency gate

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/queue/control.rs`
- `crates/celld/queue/activity.rs`
- `crates/celld/queue.rs`
- `docs/architecture/QUEUE-CORE-EXTRACTION-PLAN.html`

Outcome:

- The QX-008-approved source set is exactly `queue/model`,
  `queue/accounting.rs`, `queue/contracts.rs`, `queue/control.rs`,
  `queue/lifecycle.rs`, `queue/hibernation.rs`, and
  `queue/ports/{mod.rs,auth.rs,lease.rs}`.
- Live publisher watermarks, admission state, and handler activity moved from
  `queue/control.rs` to host-owned `queue/activity.rs`. Their focused test moved
  with them. Control retains only authenticated wire records and deterministic
  distributed-control rules.
- `queue/activity.rs`, `queue/status.rs`, every queue adapter, admin
  orchestration, embedded and NATS execution, archive storage, environment and
  process configuration, timers, metrics, supervision, and backpressure remain
  in celld.
- Production candidate sources use only the Rust standard library plus the
  approved `serde`, `serde_json`, `sha2`, `thiserror`, and `async-trait`
  dependencies. `proptest` is confined to core unit tests as a dev dependency.
- All 87 public structs, enums, traits, and type aliases in the candidate set
  have exactly one definition in celld. Facade re-exports do not create a
  second canonical owner.
- The forbidden-host and disallowed-dependency scans are empty. Creating
  `celld-queue-core` is now a source move, visibility adjustment, and import
  update rather than an adapter-boundary redesign.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo test -p celld --lib queue::` | passed: 88, failed: 0, ignored: 1 credentialed S3 test, filtered: 35 |
| `cargo test -p celld --lib` | passed: 123, failed: 0, ignored: 1 credentialed S3 test |
| `cargo check --workspace --all-targets` | passed without warnings |
| forbidden-host scan across the approved set, including `queue/ports` | zero hits for V8, NATS, object store, environment, Tokio, or forbidden celld host modules |
| disallowed Cargo dependency scan | zero hits; production roots are standard library plus the approved dependencies |
| canonical-definition scan | checked 87 public candidate types; every type has exactly one owner |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk:

- QX-008 must make cross-crate visibility and import adjustments for helpers
  such as lifecycle constant-time comparison, sibling model/control/lifecycle
  references, and celld status consumers. These are known mechanical seams;
  they do not require moving a host adapter into core.
- The S3 archive immutability test still requires explicit credentials and
  `CELLD_QUEUE_ARCHIVE_TEST_S3_ROOT`; it remains ignored in credential-free
  runs exactly as before.

Roadmap effect: QX-007 is complete and QX-008 is now ready. QX-009 remains
blocked on the physical crate extraction.

## CP-005 — Construct per-runtime host services and migrate global channels

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/host/mod.rs`
- `crates/celld/host/services.rs`
- `crates/celld/js.rs`
- `crates/celld/runtime.rs`
- `crates/celld/app/mod.rs`
- `crates/celld/app/effects.rs`
- `crates/celld/app/ingress.rs`
- `crates/celld/queue.rs`
- `crates/celld/queue/embedded.rs`

Outcome:

- `HostServices` now owns the service, asset, queue-dispatch, Durable Object,
  RPC, output-gate, and outbound-WebSocket senders for exactly one
  `RuntimeManager`. The app composition root constructs every eager channel
  before starting the runtime and remains the sole owner of their receivers.
- `RuntimeManager` passes the same `Arc<HostServices>` to stateless, cohosted,
  resident-cell, reloaded, and dynamically loaded Worker isolates. Each V8
  isolate stores the bundle in an isolate slot; no migrated op reads a process
  global or falls back to one.
- The queue publisher and wake-entry arm gate are legitimately late-bound and
  now use instance-owned `OnceLock` cells inside the service bundle. Publisher
  request sequences and pending wake-entry gates are instance-owned as well.
- Effectful request envelopes moved from `js.rs` to `host/services.rs`, keeping
  the dependency direction from JS/runtime adapters into host capabilities and
  avoiding a host-to-JS cycle or catch-all service trait.
- Public HTTP Durable Object dispatch uses its runtime's request router rather
  than a process-global sender. Queue backends install their publisher through
  the same runtime bundle.
- Durable Object/service cancellation and timer cancellation registries moved
  into `ActorRuntimeState`, preserving cancellation semantics without leaving
  sender-valued process globals behind.
- Missing or stopped eager receivers retain explicit operation errors. A
  missing queue publisher retains the typed `QUEUE_CONFIGURATION` failure;
  duplicate publisher and arm-gate installation fail closed.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo test -p celld --lib host::services::tests` | passed: 2, failed: 0 |
| `cargo test -p celld --lib` | passed: 125, failed: 0, ignored: 1 credentialed S3 test |
| `cargo check --workspace --all-targets` | passed without warnings |
| `rg -n 'static .*OnceLock.*Sender\|pub fn set_.*_tx' crates/celld/js.rs` | zero host-channel or setter hits |
| retired-global name scan | zero hits for the eight sender globals, queue publisher, arm gate, or pending arm-gate registry |
| service-bundle isolation test | two bundles route only to their own receivers; dropping one receiver reports an explicit stopped-service error without affecting the other bundle |
| late-publisher isolation test | each bundle starts with no publisher, installs exactly one, and owns an independent request sequence |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk:

- The focused late-binding test uses the queue publisher because it has no
  external dependency. The arm gate requires a concrete bucket; its source
  ordering is explicit in both startup branches, and existing wake/output-gate
  behavior remains covered by the full library suite.
- Process-wide ID generators and transport registries remain JS adapter
  implementation details. Their keys are process-unique; none selects a host
  request receiver or grants a Worker capability.

Roadmap effect: CP-005 is complete and CP-006 is now ready. The independent
QX-008 crate extraction remains ready after QX-007.

## CP-006 — Narrow the library surface and relocate temporary root types

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/lib.rs`
- `crates/celld/runtime.rs`
- `crates/celld/js.rs`
- `crates/celld/fleet.rs`
- `crates/celld/bucket.rs`
- `crates/celld/queue.rs`
- `crates/celld/queue/model/mod.rs`
- `crates/celld/queue/lifecycle.rs`
- `crates/celld/queue/status.rs`
- `crates/celld/host/services.rs`
- `crates/celld/storage.rs`
- `crates/celld/wake.rs`

Outcome:

- A workspace-wide Rust import and manifest scan found no external consumer of
  celld's implementation modules. The package's binary depends only on the
  deliberate `celld::run()` entrypoint; conformance sources are included as
  descendants of the library crate and do not require public modules.
- `lib.rs` now contains private implementation-module declarations and one
  public `app::run` re-export. It has no public module and no implementation
  type exposed solely for the binary.
- `WorkerJob`, `WorkerPool`, `WorkerPoolStopped`, and `CellActivityGuard` moved
  from the crate root to their cohesive runtime owner. JS imports the narrow
  crate-private executor handles from `runtime.rs`.
- Manifest compatibility derivation moved beside `js::Compat`; fleet and
  dynamically loaded workers call that canonical helper directly.
- Public visibility that had masked dead internal API was audited. Genuinely
  unused helpers and fields were removed; conformance-only seams carry narrow
  configuration-aware dead-code annotations rather than reopening modules.
- The orphaned resident-Worker fast path was preserved as an explicitly
  documented internal seam instead of being mixed into this source-ownership
  task.

Verification:

| Command | Outcome |
| --- | --- |
| external Rust consumer scan for `celld::`, `use celld`, and `extern crate celld` | zero hits outside `crates/celld` |
| workspace manifest dependency scan | no package depends on celld; only celld's own package and binary declarations matched |
| `rg -n '^pub mod ' crates/celld/lib.rs` | zero hits |
| root-helper ownership scan | `WorkerJob`, `WorkerPool`, `WorkerPoolStopped`, and `CellActivityGuard` are defined only in `runtime.rs`; compatibility derivation is defined only in `js.rs` |
| `cargo check --workspace --all-targets` | passed without warnings |
| `cargo test --workspace` | passed across celld, celld-logic, celld-ltx, integration, differential, fault, fuzz, and doc-test targets; celld: 125 passed, 1 credentialed S3 test ignored |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk:

- The resident-Worker fast path remains internally dead by design and carries
  targeted allowances until its separate DO-dispatch refactor removes the
  whole path coherently.
- CP-007 still owns final migration-shim removal, boundary documentation, and
  the warning-denying clippy gate.

Roadmap effect: CP-006 is complete and CP-007 is now ready. QX-008 remains
ready and no longer needs a broad celld library surface for binary imports.

## CP-007 — Close compatibility shims and record the new boundary

Status: complete on 2026-08-09.

Changed files:

- `crates/celld/queue.rs`
- `crates/celld/runtime.rs`
- `docs/architecture/COMPOSITION-ROOT-AND-HOST-CONTRACTS-PLAN.html`
- `docs/architecture/ABSTRACTION-PROGRESS.md`

Outcome:

- The final compatibility audit found no sender-valued process global, dead
  `set_*_tx` installer, temporary JS contract re-export, or silent service
  fallback. The remaining re-exports are deliberate facades inside private
  modules, except for the sole external `celld::run()` entrypoint and the
  queue-model API that QX-008 is designed to extract.
- The global migration ledger now records every retired channel family and its
  owned runtime replacement. Eager senders are constructed with
  `HostServices`; queue publication and the arm gate use per-instance late
  cells, sequences, and pending state.
- The existing two host-service boundary tests prove bundle isolation,
  explicit stopped-service failure, single-install semantics, and independent
  late publishers. Three CLI and three startup-configuration tests prove pure
  snapshot precedence and validation without mutating process environment.
- Warning-denying clippy identified the queue-start and resident-cell thread
  entrypoints as eight-argument composition seams. Narrow, documented lint
  allowances preserve their independent explicit dependencies instead of
  hiding them in a catch-all parameter object.
- The composition plan's embedded JSON, visible task card, definition of the
  boundary, and migration ledger now all record completion.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo fmt --all -- --check` | passed |
| `cargo clippy --workspace --all-targets -- -D warnings` | passed |
| `cargo test --workspace` | passed across celld, celld-logic, celld-ltx, integration, differential, fault, fuzz, property, and doc-test targets; celld: 125 passed, 1 credentialed S3 test ignored |
| `cargo check --workspace --all-targets` | passed without warnings |
| `git diff --check` | passed |
| `rg -n 'static .*OnceLock.*Sender\|pub fn set_.*_tx' crates/celld` | zero hits |
| compatibility re-export audit | all remaining sites classified and documented; none is a global capability path or duplicate canonical definition |
| host/startup boundary tests | 2 host-service tests and 6 pure CLI/configuration tests passed in the workspace suite |

Remaining risk:

- `OnceLock` remains intentionally inside each `HostServices` instance for the
  two services whose concrete handles do not exist when eager channels are
  constructed. These are runtime-owned late bindings, not process globals.
- The deliberate queue-model facade remains in celld only until QX-008 moves
  its canonical owner into `celld-queue-core`.

Roadmap effect: CP-001 through CP-007 are complete. The composition-root and
host-contract workstream is closed; QX-008 remains ready.

## QX-008 — Create and populate celld-queue-core

Status: complete on 2026-08-09.

Changed files:

- `Cargo.toml`
- `Cargo.lock`
- `crates/queue-core/Cargo.toml`
- `crates/queue-core/lib.rs`
- `crates/queue-core/{accounting.rs,contracts.rs,control.rs,hibernation.rs,lifecycle.rs}`
- `crates/queue-core/model/{mod.rs,ids.rs,plan.rs}`
- `crates/queue-core/ports/{mod.rs,auth.rs,lease.rs}`
- `crates/celld/Cargo.toml`
- `crates/celld/queue.rs`
- `crates/celld/queue/{admin.rs,embedded.rs,status.rs}`
- `crates/celld/queue/adapters/{archive.rs,nats_lifecycle.rs,ownership_lease.rs,peer_auth.rs}`
- `crates/celld/{deploy.rs,fleet.rs,js.rs,runtime.rs}`
- `crates/celld/app/{mod.rs,config.rs}`
- `crates/celld/host/services.rs`
- `docs/architecture/QUEUE-CORE-EXTRACTION-PLAN.html`
- `docs/architecture/ABSTRACTION-ROADMAP.html`
- `docs/architecture/ABSTRACTION-PROGRESS.md`

Outcome:

- The exact QX-007-approved source set moved into the new
  `celld-queue-core` package: model, accounting, neutral handler contracts,
  distributed control, lifecycle, hibernation, and the queue-specific auth
  and lease ports. Their 45 unit tests moved with the canonical definitions.
- `queue/activity.rs`, `queue/status.rs`, admin orchestration, embedded and
  NATS execution, every concrete adapter, archive I/O, configuration, clocks,
  metrics, backpressure, and task supervision remain in celld.
- Celld's runtime, JS, host services, deployment parsing, queue adapters,
  status, admin, and composition modules now import their value-level
  contracts directly from `celld_queue_core`. The temporary queue-model
  facade was removed rather than creating a conceptual reverse dependency.
- Cross-crate visibility changed only where celld implements or consumes a
  core contract. `QueuePlanError` is again part of the deliberate model API;
  lifecycle CAS types and constant-time comparison are public for the NATS
  adapter; and activation-hint constructors needed by celld adapter tests are
  available when queue core itself is built as a non-test dependency.
- The normal dependency graph contains only `serde`, `serde_json`, `sha2`,
  `thiserror`, and `async-trait`. `proptest` is a dev dependency only. The
  inverse workspace graph contains exactly one edge from celld, with no
  reverse or sibling-core dependency.
- All 87 public core structs, enums, traits, and type aliases have exactly one
  definition in the workspace. Golden tests preserve wire fields, canonical
  payloads, resource names, digests, lifecycle fences, the participant and
  acknowledgement signature domains, and the fixture public key.
- The controlling roadmap now records AR-200, AR-300, and AR-400 complete and
  exposes AR-500/QX-009 as the next ready hardening step.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo tree -p celld-queue-core -e normal` | direct dependencies are exactly the five approved production dependencies; no V8, NATS, object store, Tokio, anyhow, celld, or celld-ltx |
| `cargo tree -i celld-queue-core --workspace` | only `celld -> celld-queue-core` |
| `cargo test -p celld-queue-core` | passed: 45, failed: 0; no host crate or credentialed dependency compiled |
| `cargo test -p celld --lib queue::` | passed: 43, failed: 0, ignored: 1 credentialed S3 test, filtered: 37 |
| `cargo test --workspace` | passed across all unit, integration, differential, fault, fuzz, property, and doc-test targets; celld: 80 passed and 1 ignored, queue core: 45 passed |
| `cargo check --workspace --all-targets` | passed without warnings |
| `cargo clippy --workspace --all-targets -- -D warnings` | passed |
| forbidden-host scan across `crates/queue-core` | zero hits for V8, NATS, object store, environment, Tokio, or forbidden celld host modules |
| canonical-definition scan | checked 87 public candidate types; every type has exactly one definition |
| `cargo run -q -p celld -- --help \| sha256sum` | baseline hash `8774781d9c652d6dc06891112f047a3bd6f178d3db64bc8760bf9201256204fa` |
| `cargo run -q -p celld -- --version \| sha256sum` | baseline hash `a309ba50b222ec6b446896467b5e6ed184ba5548c5c05a5a4c63479b8a79a3f5` |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk:

- QX-009 still owns final API minimization and a repeatable dependency-policy
  guard. QX-008 exposes the narrow lifecycle repository seam required by the
  celld NATS adapter but deliberately avoids redesigning that seam during the
  physical move.
- `async-trait` remains an approved production dependency because generic
  lifecycle reconciliation needs the backend-neutral CAS port. `proptest`
  remains confined to core tests.

Roadmap effect: QX-008 is complete. QX-009 is now ready to harden and enforce
the extracted boundary.

## QX-009 — Harden the new crate API and close migration shims

Status: complete on 2026-08-09.

Changed files:

- `crates/queue-core/lib.rs`
- `crates/queue-core/model/{mod.rs,plan.rs}`
- `crates/queue-core/{control.rs,lifecycle.rs,hibernation.rs}`
- `crates/queue-core/tests/dependency_policy.rs`
- `crates/celld/queue/adapters/nats_lifecycle.rs`
- `crates/celld/queue/admin.rs`
- `docs/architecture/QUEUE-CORE-EXTRACTION-PLAN.html`
- `docs/architecture/ABSTRACTION-ROADMAP.html`
- `docs/architecture/ABSTRACTION-PROGRESS.md`

Outcome:

- `celld-queue-core` now forbids unsafe code and denies missing `Debug`
  implementations, private bounds, private interfaces, and unreachable public
  items. These lints turn accidental API growth into a build failure.
- Ten implementation-only constants and the `completed_operation_key`,
  `decode_operation`, and `constant_time_eq` helpers are private. Lifecycle
  APIs used only by their owning unit tests no longer leak into the API that
  celld consumes; celld's admin test uses an explicit wire fixture instead.
- Model exports form one deliberate facade block. All 87 public core structs,
  enums, traits, and type aliases still have exactly one definition in the
  workspace; there is no compatibility module, common/types crate, reverse
  dependency, or sibling-core dependency.
- The public `compare_and_set_lifecycle_successor` operation now owns lifecycle
  revision, generation, sealed-payload-digest, and repository-conflict fencing.
  The NATS adapter supplies storage and translates backend errors without
  duplicating lifecycle policy. A focused fake-store test covers accepted,
  stale-revision, stale-record, and CAS-conflict paths.
- `tests/dependency_policy.rs` fixes the production dependency set to
  `async-trait`, `serde`, `serde_json`, `sha2`, and `thiserror`; keeps
  `proptest` as the only dev dependency; rejects extra dependency tables; and
  scans production Rust sources for forbidden host, runtime, I/O, environment,
  and clock tokens.
- Wire-facing namespace, queue, generation, session, and operation identifiers
  intentionally remain strings. Introducing validated newtypes without a
  compatibility design would change public and Serde/wire-facing contracts;
  that work requires a separately reviewed migration and is not part of the
  extraction hardening.

Verification:

| Command | Outcome |
| --- | --- |
| `cargo test -p celld-queue-core` | passed: 46 unit tests and 1 dependency-policy integration test; no host crate or credentialed dependency compiled |
| focused queue-core commands from the controlling roadmap | accounting: 2 passed; control: 14 passed; lifecycle: 18 passed; hibernation: 6 passed |
| `cargo test -p celld --lib queue::` | passed: 43, failed: 0, ignored: 1 credentialed S3 test |
| `cargo test --workspace` | passed across unit, integration, differential, fault, fuzz, property, and doc-test targets; celld: 80 passed and 1 ignored; queue core: 46 unit plus 1 policy test |
| `cargo check --workspace --all-targets` | passed without warnings |
| `cargo clippy --workspace --all-targets -- -D warnings` | passed |
| `RUSTDOCFLAGS='-D warnings' cargo doc -p celld-queue-core --no-deps` | passed |
| `cargo tree -p celld-queue-core -e normal` | direct dependencies are exactly the five approved production dependencies; no host/runtime dependency is present |
| `cargo tree -i celld-queue-core --workspace` | only `celld -> celld-queue-core` |
| executable dependency-policy test | passed: exact dependency tables and production source boundary enforced |
| production-only forbidden-source scan | 12 source files checked; zero forbidden host, runtime, I/O, environment, or clock hits |
| canonical-definition scan | checked 87 public core types; every type has exactly one definition |
| `cargo run -q -p celld -- --help \| sha256sum` | baseline hash `8774781d9c652d6dc06891112f047a3bd6f178d3db64bc8760bf9201256204fa` |
| `cargo run -q -p celld -- --version \| sha256sum` | baseline hash `a309ba50b222ec6b446896467b5e6ed184ba5548c5c05a5a4c63479b8a79a3f5` |
| `cargo fmt --all -- --check` | passed |
| `git diff --check` | passed |

Remaining risk and deferral:

- The credentialed S3 archive immutability test still requires explicit
  credentials and `CELLD_QUEUE_ARCHIVE_TEST_S3_ROOT`; it remains ignored in
  credential-free runs exactly as before.
- Identity newtypes are compatibility work rather than a missing dependency
  boundary. They should be proposed with explicit wire-shape, Serde, and API
  migration evidence before changing the current string fields.

Roadmap effect: QX-000 through QX-009 and AR-000 through AR-500 are complete.
The abstraction roadmap is closed with four one-way-owned workspace crates.
