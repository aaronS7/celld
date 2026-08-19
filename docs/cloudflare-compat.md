# Cloudflare compatibility

celld runs the Workers runtime, with Durable Objects as the stateful
core: module Workers, fetch, JS RPC, service bindings, and static assets.
This page shows that Worker surface, API by API. celld does not run the
rest of the Cloudflare platform, and the scope rule is simple: if
Cloudflare builds a function on Durable Objects, celld can get that
function, and a function on a different primitive is out of scope.
Cloudflare builds D1 on Durable Objects, so a D1 binding is a thin layer
over what celld already has. KV is a global cache with eventual
consistency, and R2 is blob storage: different systems, not on the
roadmap.

A configuration or binding that is not available must fail loudly, at
deploy or at first use. A silent compatibility gap is a bug; the known
gaps have marks below.

## Services

| service | notes |
| --- | --- |
| **Workers** | Module Workers: `fetch`, JS RPC, service bindings, Durable Object bindings, `vars`. |
| **Durable Objects** | The stateful core. SQLite storage, alarms, inbound hibernatable WebSockets, outbound `ws:`/`wss:` WebSocket clients (constructor and `fetch()` upgrade), one writer for each cell, names as addresses, RPC methods on stubs. |
| **Static assets** | Immutable files, served from the fleet bucket: `assets.directory`, `binding`, `html_handling`, `not_found_handling`, `run_worker_first`, plus `_headers` and `_redirects`. An asset-only project deploys without a Worker. |
| **Queues (experimental)** | JSON producer bindings and native module-Worker `queue(batch, env, ctx)` consumers over NATS JetStream, plus an opt-in embedded Durable Object backend for low-volume pilots. See [NATS queue bindings](#nats-queue-bindings). |
| **Worker Loader (Code Mode)** | Experimental. Bind a loader with `CELLD_WORKER_LOADER`. A Worker can then start sandboxed isolates at runtime. See [Dynamic Worker loading](#dynamic-worker-loading-code-mode). |

Planned: **D1** (a D1 database is a Durable Object with a SQL API; celld
already has the hard part) and **Workflows** (durable execution over cells
and alarms).

A note on durable execution, because the two terms are close. A
durable-execution engine (Temporal, Restate, Azure Durable Functions)
models a process: a sequence of steps that ends. A cell models an
entity: a named unit with state that persists indefinitely. You can
build either primitive on the other — Cloudflare builds Workflows on
Durable Objects — so choose the one that matches the shape of the
problem. A concert, a user, and a document are entities; an order
pipeline is a process.

Not planned: **KV** (a different consistency model), **R2** (celld runs
*on* blob storage; celld does not provide blob storage; declared
`r2_buckets` bindings load, but each method throws), **Cache API**,
**Workers AI, Vectorize, Hyperdrive, Browser Rendering, Email** (managed
platform services; an experimental HTTP adapter for an AI binding exists
behind `CELLD_AI_URL`), **cron triggers, custom domains, TLS
termination** (platform surface; celld has its own durable alarms; put
TLS in your ingress proxy), **Python Workers** (workerd supplies the
Pyodide runtime and the Python module shim; that layer is platform
surface, not a function on Durable Objects; celld can add support if
demand appears).

## Runtime APIs

Cloudflare's [Runtime APIs
index](https://developers.cloudflare.com/workers/runtime-apis/), category
by category:

| API | status |
| --- | --- |
| Fetch, Request, Response, Headers | **Yes.** Gaps: `Response.redirect()`, `Response.error()`, and the `cache` request option are missing. |
| Bindings (`env`) | **Yes** for Durable Objects, service bindings, `vars`, assets. Other binding types are out of scope (see Services). |
| Context (`ctx`) | **Yes**: `waitUntil`, `props`, `exports`. `passThroughOnException()` is accepted but has no effect. There is no CDN behind it. `ctx.facets` is absent (see Facets). |
| Handlers | `fetch`, `alarm`, `webSocketMessage`/`Close`/`Error`, RPC methods. **No** `scheduled` (cron), `queue`, `tail`, or `email` handlers. |
| RPC | **Yes**, for most of the surface. See [RPC](#rpc). |
| Streams | **Yes.** This includes byte streams, BYOB readers, `tee`/`pipeTo`/`pipeThrough`, `IdentityTransformStream`, `FixedLengthStream`, and `CompressionStream`/`DecompressionStream`. Gap: `ReadableStream.from()`. |
| Encoding | **Yes**: `TextEncoder`/`TextDecoder` (legacy encodings included), encoder and decoder streams, `atob`/`btoa`. |
| WebSockets | **Yes**, inbound (hibernatable, with attachments) and outbound. An attachment holds anything that structured clone accepts. Auto-response works: `setWebSocketAutoResponse` answers a matched message without a wake of the cell. Gap: `getTags()`. |
| Web Crypto | **Partial**: `digest` (including MD5), HMAC sign and verify, AES-GCM, RSA-OAEP decrypt, Ed25519 and ECDSA-P256 sign, and `verify` for RSASSA-PKCS1-v1_5 and ECDSA-P256 (RS256 and ES256 JWTs). `importKey` and `exportKey` handle `spki`, `pkcs8`, `jwk` and `raw` for RSA, EC (P-256, P-384, P-521), Ed25519 and X25519, validating at import; keys cross to `node:crypto` through `KeyObject.from()`. `generateKey` covers AES, HMAC, RSA (OAEP, PKCS#1 v1.5, PSS), EC P-256 and Ed25519. Cloudflare's extensions `timingSafeEqual` and `DigestStream` (with CRC32, CRC32C and CRC64-NVME) are available. AES-CBC, AES-CTR and AES-GCM (12- or 16-byte IVs). ECDH `deriveBits` and `deriveKey` on P-256, P-384 and P-521. Missing: `wrapKey`/`unwrapKey`, RSA-PSS *signing*, HKDF and PBKDF2 through `deriveBits` (they are available through `node:crypto`). An algorithm that is not available throws. |
| Web standards | **Yes**: `URL`, `URLSearchParams`, `URLPattern`, `AbortController`/`AbortSignal` (with `timeout()`, `any()`; a signal does **not** abort across an RPC call, and `signal.onabort` is accepted but never invoked — use `addEventListener('abort')`), `Blob`/`File`/`FormData`, `Event`/`EventTarget`, `DOMException`, `queueMicrotask`, `structuredClone` (not conformant on exotic types), `navigator.userAgent`. |
| WebAssembly | **Yes** (V8's own, without restrictions). A bundle can import a `.wasm` file as a compiled module, as on Cloudflare; see [WebAssembly](wasm.md). |
| Performance and timers | `setTimeout`/`clearTimeout`, `setImmediate`, `scheduler.wait()`. `setInterval` throws. `performance.now()` has millisecond resolution. The other parts of `performance` are stubs. |
| Console | `log`/`info`/`warn`/`error` are real. `debug`/`trace`/`group`/`table` do nothing. `assert`/`time`/`count` are absent. |
| Node.js compatibility | **Partial.** See [node: imports](#node-imports). |
| Facets (`ctx.facets`) | **No.** A Durable Object cannot create a facet, and `ctx.facets` is not defined. celld also has no first-class `DurableObjectClass` value, so `ctx.exports` gives no stub for a Durable Object class that the configuration does not declare. |
| Cache (`caches`) | **No.** |
| HTMLRewriter | **No.** |
| TCP sockets (`cloudflare:sockets`) | **No.** Known silent gap: `connect()` currently gives an inert stub. It does not throw. |
| EventSource, MessageChannel, BroadcastChannel | **No.** The classes exist so that bundles load, but they do nothing. |

## NATS queue bindings

Queue bindings require NATS with JetStream enabled. JetStream, not the celld
fleet bucket, is the source of truth for queued messages. Production nodes
need the same comma-separated `CELLD_NATS_URLS` seed list and the same stable
`CELLD_NATS_NAMESPACE`. The namespace separates fleets sharing a NATS account;
changing it creates an empty, separate set of streams. Production connections
require TLS unless `CELLD_NATS_ALLOW_INSECURE=on` is explicitly set. Local mode
defaults to `nats://127.0.0.1:4222`, namespace `celld-local`, and can use
`CELLD_NATS_URL` as a single-server compatibility alias.

The supported Wrangler shape declares producers and consumers in `queues`,
and durable capacity in the celld extension:

```json
{
  "queues": {
    "producers": [
      { "binding": "TASKS", "queue": "invoice-analysis-v3" }
    ],
    "consumers": [
      {
        "queue": "invoice-analysis-v3",
        "max_batch_size": 10,
        "max_batch_timeout": 2,
        "max_retries": 3
      }
    ]
  },
  "celld": {
    "queues": {
      "invoice-analysis-v3": {
        "max_bytes": 10737418240,
        "max_messages": 1000000,
        "max_age_seconds": 604800
      }
    }
  }
}
```

Every producer or consumer gets a normalized policy in deployment metadata.
The defaults are 10 GiB, 1,000,000 messages, and no age expiry. A policy can
set `max_bytes` from 1 MiB–1 TiB, `max_messages` from 1–100,000,000, and
`max_age_seconds` from 60 seconds through 365 days. Operator ceilings in
`CELLD_NATS_POLICY_MAX_BYTES`, `CELLD_NATS_POLICY_MAX_MESSAGES`, and
`CELLD_NATS_POLICY_MAX_AGE_S` can make deployment policy stricter on every
node. Conflicting policies or more than one consumer for a logical queue in a
fleet stop startup.

celld provisions one file-backed WorkQueue stream and one file-backed DLQ
stream for each logical queue. Their names and subjects are hashes of the
namespace and queue name, so queue names cannot inject NATS wildcards and two
namespaces cannot share work accidentally. `CELLD_NATS_REPLICAS` defaults to
three. Both streams reject new messages at their byte or message limit rather
than evicting old work. The primary stream accepts messages up to 128 KiB; the
DLQ envelope accepts up to 256 KiB. `max_age_seconds` applies to the primary
backlog; the DLQ has no automatic age expiry so failed work remains available
for incident handling. A producer-only queue is provisioned even when no
consumer exists.

Producers expose `await env.TASKS.send(jsonValue)` and
`await env.TASKS.sendBatch([{ body: jsonValue }])`. A caller can supply a
stable logical identifier with `send(body, { idempotencyKey })` or an
`idempotencyKey` on every batch item. Each promise resolves only after
JetStream acknowledges persistence. celld bounds pending publisher data and
concurrent ACKs, maps the optional stable key to `Nats-Msg-Id`, and retries an
ambiguous persistence result. Batches contain at most 100 messages and are not
atomic: an error can follow an already persisted prefix. Only JSON content is
implemented; delayed delivery, non-JSON content types, and native V8
serialization fail explicitly. Rejections use a JavaScript `QueueError` with
one of these codes:

| code | meaning |
| --- | --- |
| `QUEUE_FULL` | The durable stream limit rejected new work |
| `QUEUE_OVERLOADED` | celld's bounded pending-publish bridge is saturated |
| `QUEUE_PAUSED` | Lifecycle policy has paused queue ingress |
| `QUEUE_UNAVAILABLE` | NATS or JetStream rejected the publish for another reason |
| `QUEUE_TIMEOUT` | celld did not receive a persistence ACK before its deadline |
| `QUEUE_CONFIGURATION` | The binding has no provisioned logical queue |

All queue errors expose `retryable`; configuration errors are not retryable.
Applications should still use bounded retries because a full queue needs
capacity or consumer progress, not a tight publish loop.

Every node pulls from the same durable consumer for a logical queue, so a
message is delivered to one node, with at-least-once semantics. A consumer is
a normal module Worker handler:

```js
export default {
  async queue(batch, env, ctx) {
    for (const message of batch.messages) {
      try {
        await env.JOBS.getByName(message.body.jobId).run(message.body);
        message.ack();
      } catch {
        message.retry({ delaySeconds: 5 });
      }
    }
    ctx.waitUntil(reportBatch(batch.queue));
  },
};
```

`batch.queue`, `batch.messages`, message `id`, `body`, `attempts`, and
`timestamp` (`Date`) match the Cloudflare consumer shape. Messages expose
`ack()` and `retry()`, and the batch exposes `ackAll()` and `retryAll()`.
Retry delays are optional integers from 1 through 86,400 seconds. These
methods synchronously stage intent; they do not perform transport I/O.

A successful handler plus successful `ctx.waitUntil()` work implicitly ACKs
untouched messages. A throw, rejected handler promise, or rejected
`waitUntil()` retries untouched messages. Explicit per-message or batch
decisions survive a later ordinary JavaScript failure. Process exit, isolate
failure, shutdown, or an internal dispatch failure leaves uncommitted work for
redelivery. While a NATS handler runs, celld sends progress ACKs. Successful
NATS settlement uses server-confirmed per-message ACKs with at most 32
confirmations in flight; confirmation failure is ambiguous and can redeliver.
The embedded backend applies the same visible decisions in one queue-shard
transaction.

After `max_retries`, celld first publishes a versioned envelope to the queue's
DLQ with an idempotent message ID and then ACKs the source. If the DLQ publish
fails or the DLQ is full, celld keeps and NAKs the source instead of losing it.
There is not yet a Worker DLQ binding; operators can inspect or consume the
DLQ through JetStream. Job code must be idempotent and must finish its
authoritative durable writes before its handler and tracked work resolve.

Queue deployments require manifest feature `queues-nats-v2`, so
an older daemon fails closed rather than loading a deployment with different
stream semantics. See the [production NATS runbook](nats-queues-production.md)
for TLS, credentials, sizing, monitoring, backup, and rolling maintenance.
Set `CELLD_QUEUE_BACKEND=embedded` only for an explicitly approved low-volume
profile. It keeps queue-shard state in Durable Object SQLite and the fleet
bucket, but has different throughput, cost, and recovery characteristics. The
[consumer compatibility matrix](queues/07-cloudflare-consumer-compatibility.md)
lists the remaining producer and platform divergences; see also the
[embedded backend design](queues/06-embedded-backend.md).

## RPC

celld implements the Workers [JS RPC
system](https://developers.cloudflare.com/workers/runtime-apis/rpc/):
`WorkerEntrypoint` and `RpcTarget` from `cloudflare:workers`, named
entrypoints on service bindings, and method calls on Durable Object stubs
(this needs `extends DurableObject`, or the `js_rpc` compat flag).
Arguments and returns use structured clone. Functions, streams, and
`RpcTarget`s become stubs. Promise pipelining, `ctx.exports` loopback
stubs, and stubs in DO storage are available. `ctx.exports` covers the
entrypoints that the configuration declares, so it gives no stub for an
undeclared Durable Object class.

The current limits: a cross-isolate service binding with a named
entrypoint can do single method calls, but not `fetch()`, awaitable
properties, or pipelined paths; a same-isolate binding has the full
surface.

A stub cannot cross an isolate boundary yet, and a Durable Object is its
own isolate. A Durable Object method therefore takes and returns
structured-cloneable values. If you pass a function to one, or return an
`RpcTarget` from one, the call throws `RPC stubs cannot cross isolate
boundaries yet`. Callbacks, `RpcTarget` instances and promise pipelining
all work through `ctx.exports`, which shares the isolate. The
[`rpc` example](https://github.com/denoland/celld/tree/main/examples/rpc)
shows each of these.

## Dynamic Worker loading (Code Mode)

Set `CELLD_WORKER_LOADER=LOADER`. Workers then get `env.LOADER`. This is
an experimental port of Cloudflare's [Worker
Loader](https://developers.cloudflare.com/workers/runtime-apis/bindings/worker-loader/).
`loader.get(name, getCode)` (memoized) and `loader.load(code)` start a
new isolate for each loaded worker. These inputs are honored:
`mainModule`, sibling `modules`, `compatibilityDate`/`Flags`, plain-JSON
`env`, and `globalOutbound: null` (no egress). The limits of workerd
apply: 64 MiB of code and 1 MiB of env, plus the
`CELLD_MAX_LOADED_WORKERS` limit. A loaded worker serves `fetch()` and
single RPC method calls. Not yet available: `globalOutbound` as a
Fetcher, capability stubs in `env`, awaitable or pipelined properties.

## node: imports

`node:` specifiers are always available; the `nodejs_compat` flag is not
necessary, and celld does not read it. `celld deploy` externalizes
`node:*` at bundle time. The runtime supplies its own subset (it does not
use the Wrangler-style unenv polyfills):

- **Implemented**: `node:assert`, `node:async_hooks` (a real
  `AsyncLocalStorage`), `node:buffer`, `node:events`, `node:path`,
  `node:stream` (+ `stream/web`, `stream/promises`, `stream/consumers`),
  `node:timers/promises`, `node:util`.
- **Partial**: `node:crypto` (hashes, HMAC, HKDF, PBKDF2, `webcrypto`, secret
  key objects, asymmetric keys, and one-shot signatures. `createPublicKey` and
  `createPrivateKey` read PEM, DER and JWK for RSA, EC (P-256, P-384, P-521),
  Ed25519, X25519 and DSA, including password-protected PKCS#8, and give a key
  with `asymmetricKeyType`, `asymmetricKeyDetails`, `toCryptoKey()` and
  `export()` to DER, PEM or JWK. `generateKeyPairSync` covers RSA, EC P-256,
  Ed25519 and X25519. `sign()` and `verify()` cover Ed25519, RSA PKCS#1 v1.5
  and ECDSA P-256, with DER signatures as Node's `dsaEncoding` default
  requires. What still throws: Diffie-Hellman throughout, the streaming
  `createSign`/`createVerify`, ciphers, RSA-PSS, DSA signing, and key
  generation for DSA and DH), `node:zlib` (only the sync `gzip`/`deflate`
  family), `node:fs` (reads fail with `ENOENT`, `existsSync` is `false`).
- **Not implemented**: the rest — `node:http(s)`, `node:net`,
  `node:tls`, `node:dns`, `node:os`, `node:process` (the `process`
  global exists, the module does not), `node:worker_threads`, `node:vm`,
  `node:child_process`, and the others. Known silent gap: these
  currently give inert stubs. They do not fail the import.

## Compatibility flags

`compatibility_date` and `compatibility_flags` are honored for the
switches that celld models: `delete_all_deletes_alarm`, `js_rpc`,
`fetcher_no_get_put_delete`, `sqlite_vec`, `websocket_standard_binary_type`,
and the assets navigation behavior. The `sqlite_vec` flag enables the pre-v1
sqlite-vec extension, and a compatibility date never enables it.
`Cloudflare.compatibilityFlags` reports only
the flags that celld honors. A flag that celld does not model is absent
rather than reported as enabled, and celld accepts it without effect.

## Wrangler configuration

`celld deploy` builds a standard Wrangler project (esbuild on `PATH`)
and accepts `wrangler.jsonc` or `wrangler.json`, not `wrangler.toml`.
The available config keys are `name`, `main`,
`compatibility_date`, `compatibility_flags`, `durable_objects`,
`migrations`, `assets`, `services`, `queues`, `celld`, and `vars`. An asset-only project can
omit `main`. celld refuses symlinks and special files in the asset
directory, and `.assetsignore` still needs Wrangler. Each other key —
`routes`, `kv_namespaces`, `triggers`, and the rest — stops the deploy
with an error that names the key: remove the key, or deploy that project
with Wrangler.

This page is the reference for the implemented Worker surface. For the
operational boundaries of the current release — TLS, platforms, pressure
shedding, updates — see the [limitations](limitations.md).
