# Hostname routing and independent Worker deployments

This branch adds opt-in hostname routing to celld's public ingress. Several
Workers run on the same fleet, each with its own code version, variables,
bindings, assets, cron schedules, queue consumers, and runtime pools. Every HTTP app can use `/`; background apps need no hostname.

Hostname selection lives in celld's native ingress. An HTTPS proxy can forward
several hostnames to the same listener, and celld dispatches each request to
the selected Worker's runtime and assets. Each app keeps its root route:

```text
chat.example.com/  -> HTTPS proxy -> celld ingress -> chat Worker
links.example.com/ -> HTTPS proxy -> celld ingress -> links Worker
```

The proxy terminates TLS and preserves the hostname. Selecting an app within
a node is separate from balancing incoming traffic across fleet nodes; this
feature does not add a load balancer. Independent runtime revisions let an
app update without replacing a central router Worker or unrelated apps.

Build this branch with `cargo build --release --locked -p celld`. The commands
below use that `target/release/celld` binary as `celld`, both for publication
and on every fleet node. The released 0.5.0 binary does not have these flags.

Register each app's hostname when first deploying it:

```sh
celld deploy ./chat  --bucket s3://my-fleet --hostname chat.example.com
celld deploy ./links --bucket s3://my-fleet --hostname links.example.com
```

Use the normal node command against that same bucket/prefix on each machine:

```sh
celld --bucket s3://my-fleet \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 \
  --advertise 10.0.0.12:8081
```

The app's Wrangler `name` is its stable deployment identity. Later updates
need only that app's normal deployment command:

```sh
celld deploy ./chat --bucket s3://my-fleet
```

This updates chat's code and configured assets. It retains chat's hostname
mapping and leaves links' version, Worker pools, resident objects, and
connections running. An unchanged bundle reuses its runtime. A hostname-only
change also reuses the runtime. This deploy command does not rewrite
`deploy/current.json` after hostname mode has been enabled.

Repeat `--hostname` to add aliases to an app. Hostnames match exactly,
case-insensitively, ignoring the request port and a final DNS dot. Configure
ASCII names (use punycode for internationalized domains). Wildcards, paths,
schemes, and ports are not accepted in the flag. Reassigning a hostname that
belongs to another Worker is rejected. This initial CLI adds mappings; it
does not yet include a route removal/reassignment command.

Point DNS at the fleet's ingress/load balancer and terminate TLS there. For
local use, map names such as `chat.test` and `links.test` in client hosts files
or private DNS, or test without editing DNS:

```sh
curl --resolve chat.test:8080:127.0.0.1 http://chat.test:8080/
curl --resolve links.test:8080:127.0.0.1 http://links.test:8080/
```

The proxy must preserve the host. When a trusted proxy overwrites
`X-Forwarded-Host` and `X-Forwarded-Proto`, enable
`--trust-forwarded-headers` on celld. See [the header policy](security.md).
Hostname routing does not provide authentication.

Unknown hosts receive 421. A known host whose Worker has no usable deployment
receives 503. `/.well-known/celld/health` remains the node health endpoint.
Ordinary HTTP, WebSocket upgrades, and automatic static assets all select the
same app by host; no router Worker or service-binding proxy hop is needed.

## Deployment and update behavior

The fleet stores `deploy/ingress.json`, a versioned catalog with two maps:
hostnames to stable Worker names, and Worker names to immutable deployment
references. A compare-and-swap commits each catalog revision. Independent
concurrent deploys merge their changes; a conflicting change to the same
Worker during a catalog retry is refused.

Nodes watch this catalog using `CELLD_DEPLOY_POLL_S` (default 30 seconds).
They prepare changed Worker runtimes before switching new requests. Unchanged
pools are reused. Superseded code remains available to in-flight requests,
including its original asset binding. Only affected user Durable Objects
transition to new code, keeping their durable state and ownership epoch;
their existing safe-point and maximum-age rules still apply. Shared D1 and
KV cells run in a stable built-in runtime independent of user code versions.

Each node switches locally. Updates converge across the fleet; they are not
a simultaneous transaction across machines. Storage/schema changes still
need to tolerate the normal rollout window.

A Worker that fails to compile/load in the runtime retains its previous
usable runtime on that node. It does not block other Workers from updating.
If it has never loaded successfully, its host receives 503. Runtime errors
appear in node logs and in `deployment.worker_errors` on the internal
`/state` endpoint. `deployment.workers` reports each serving runtime revision
and deployment prefix, which can differ from the requested catalog version
after a failure. Correct the code and redeploy, or use internal `POST /reload`
to retry failed runtime construction. Reload retains unchanged healthy pools
in hostname mode. Corrupt/missing manifests or catalog data prevent adoption
of that catalog revision and retain the previous serving snapshot.

To roll back, redeploy the previous code/configuration under the same Worker
name. Rollback changes that Worker's active code and does not undo its data
or schema changes.

Service bindings can still connect apps. In hostname mode, each service fetch
or RPC call captures the target's active runtime when dispatched. Later calls
can reach an updated target without rebuilding the caller. This differs from
legacy whole-application version pinning: cross-app APIs should remain
compatible during independent updates.

Stage a service-only component without promoting it to legacy ingress:

```sh
celld deploy ./backend --bucket s3://my-fleet --component
celld deploy ./frontend --bucket s3://my-fleet --hostname app.example.com
```

The first hostname publication pins any staged service dependencies in its
catalog. Once hostname mode is enabled, plain `celld deploy ./backend` updates
that component independently as well. Published component Workers remain
loaded without a hostname, so in-flight requests and retained versions can
still use their service bindings after a caller changes its configuration.

## Background apps and platform services

Create a fleet with no public HTTP routes, or add a background app to an existing fleet:

```sh
celld deploy ./jobs --bucket s3://my-fleet --fleet
```

`--fleet` explicitly creates/joins the catalog without promoting the Worker to
legacy ingress. Once the catalog exists, ordinary deployments join it. Before
that, `--component` retains its existing staging behavior. A fleet with no
hostnames runs background events and returns 421 for unmatched public requests.
Use ordinary Wrangler `triggers.crons`, `queues`, `containers`, D1, KV, R2,
Workflows and service bindings in each app's configuration.

Each app has its stable `.cron:<worker-name>` scheduler cell. Every node arms
it through normal fleet ownership and forwarding; there is one owner of that
cell, not one independent timer on each machine. Cron handlers receive that
app's bindings. Empty schedules are reconciled too, allowing a removed final
trigger to clear an existing alarm after adoption or restart. The catalog remembers which apps have used cron, so reconciliation does
not create scheduler cells or warm extra isolates for ordinary HTTP-only apps.

Queue ownership is derived from the immutable manifests pinned in catalog v2.
The node does not reread mutable legacy queue attachment pointers while loading
that catalog. Initial migration can import a staged legacy consumer referenced
by a producer. Later consumers must be deployed into the catalog explicitly.
Only one app may consume a queue at a time. Queue names remain fleet-wide;
use different names for separate resources.

Queue brokers run in their own built-in runtime. Its policy includes effective
consumer versions and settings, and reuses its pool for unrelated app updates.
Changing any consumer currently updates this fleet-wide broker runtime; it is
not yet a separate runtime revision per queue. Dispatch uses the consumer pool
pinned to the broker revision. A drained revision fails dispatch and leaves the
lease for retry rather than silently invoking a different version. Reconciliation
wakes an existing backlog on attachment without unpausing it or deleting leases.
Delivery remains at least once; handlers must tolerate retries.

Runtime fallback retains the complete accepted deployment record: cron,
consumer policy, container specs, fence image, code, bindings, and assets.
A failed candidate cannot install its container metadata or remove a retained
consumer. If effective fallback creates conflicting ownership during a queue
handoff, generation construction refuses the snapshot; retry the handoff after
the old consumer has successfully detached.

Container specs are collected from these effective records and a new cell
activation takes its spec from the captured Worker configuration. Existing
container engine, image distribution, ownership, fencing, and capacity rules
remain in force. Exported container/DO class names must still be unique.

## Compatibility and initial scope

This is an experimental branch feature. Upgrade every serving node to this
build before enabling it; older hostname-branch binaries only read catalog v1 and reject the v2
catalog written by this implementation. Upgrade nodes before publishing v2;
binary downgrade requires an explicitly compatible catalog rollback. Without the catalog, single-application deployment and reload keep
their existing behavior. `--component` alone does not enable hostname mode.

The first `--hostname` enables explicit host routing for the fleet. The old
default pointer is retained, but unmatched hosts no longer fall through to
it. Register the existing application's hostname too when migrating a fleet.

User-exported Durable Object class names must remain unique across loaded
apps. App names and class names are durable identities; changing them is not
a data migration. D1/KV/Queue resource identities are fleet-scoped, so choose
distinct IDs when resources should be separate. Sharing a fleet is suitable
for cooperating apps under the same administrator; it is not tenant or
resource-quota isolation.

Hostname routing no longer rejects Cron Triggers, Queues, or Containers.
This adds lifecycle handling for a shared fleet; it does not expand celld into
full Cloudflare platform parity. Existing API limitations in
[Cloudflare compatibility](cloudflare-compat.md) still apply. Legacy graphs
also run each co-hosted app's cron schedule; earlier versions ignored schedules
on non-primary service targets.

The native WebSocket path supports Worker-created and Durable Object sockets.
The existing limitation on forwarding Worker-created sockets through a
service binding is separate; native host routing avoids that path.

## Validation

With the repository's Rust toolchain and esbuild available (one compiler job is useful on memory-constrained hosts):

```sh
cargo test -p celld-logic
cargo test -p celld --test hostname_routing
cargo test -p celld --lib
```

The integration tests use disposable local storage and two real celld nodes.
They cover host and asset selection, independent updates on both nodes, persistent
objects, unchanged Worker/DO/storage runtime revisions, open WebSocket survival, versioned
asset bindings, service target updates, rollback, failed Worker isolation,
cross-node object access, D1/KV persistence, concurrent publication, legacy
reload, migration to hostname routing, and preserving the legacy default pointer. The core
tests cover selective cell transitions, late activations, per-class swap
deadlines, per-app cron revisions, and legacy whole-application reload.
The extended suite covers background-only fleet boot, per-app cron execution,
queue backlog attachment, consumer updates, failed-consumer fallback, detach
and reattach, conflicting-consumer rejection, ignoring mutable legacy attachments,
R2/Workflow persistence, and removal of one app's final cron trigger while another
continues running. Runtime unit checks
cover container/cron/queue metadata retention and removal.

These checks exercise development storage on one host. They do not qualify
this branch for production object-store faults, host loss, or large fleets.
