# Examples

These small Wrangler projects demonstrate progressively more of the Worker and
Durable Object surface supported by `celld`:

- `hello/` — a stateless Worker `fetch` handler
- `webapi/` — common Web Platform APIs
- `counter/` — a SQLite-backed Durable Object
- `vectordb/` — nearest-color search with a per-object `vec0` index
- `async/` — a timer, an outbound fetch, and asynchronous storage
- `body/` — request and response bodies
- `router/` — Worker-to-Durable-Object routing
- `wsecho/` — WebSocket echo with hibernation
- `wsclient/` — outbound WebSocket client from a Durable Object
- `alarm/` — a Durable Object alarm handler
- [`version-metadata/`](version-metadata/) — logs the celld build through both
  the implicit and Cloudflare-compatible version metadata bindings
- [`nats-queue/`](nats-queue/) — bounded JSON queue bindings over NATS
  JetStream, including retry, DLQ, multi-worker handoff, and R3 failover demos
- [`nats-queue-workflow/`](nats-queue-workflow/) — Durable Object outbox,
  inbox leases, fencing, reconciliation, and NATS-loss reconstruction
- [`nats-queue-failure-domain/`](nats-queue-failure-domain/) — deterministic
  TLS/mTLS R3 faults, correctness oracles, and signed result artifacts
- [`embedded-queue/`](embedded-queue/) — opt-in Durable Object SQLite queue
  shards with bucket-backed durability, conformance tests, and benchmarks
- [`queue-consumer-compat/`](queue-consumer-compat/) — the same native
  `queue(batch, env, ctx)` lifecycle and per-message settlement suite against
  both NATS and embedded backends
- [`llm-queue-jsonl/`](llm-queue-jsonl/) — `/work` summarizes JSON through the
  exe.dev Luna integration, queues the enriched record, and appends it through
  an idempotent loopback JSONL sink
- `rpc/` — JS RPC: Durable Object methods, a named entrypoint, callbacks,
  `RpcTarget`, and promise pipelining
- `wasm/` — a Durable Object counter in Rust, compiled to Wasm with
  [workers-rs](https://github.com/cloudflare/workers-rs); needs a build
  step first (see its [README](wasm/README.md))

Deploy an example from its directory to the same bucket the nodes use:

```sh
celld deploy . --bucket s3://my-cells-bucket
```

They are examples, not the complete compatibility test suite.
