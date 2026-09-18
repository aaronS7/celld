from pathlib import Path
import html, json, re, subprocess

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
HEAD = "9e4d0dece92822779abde37d7885f6f2a58d5dcf"
BASE = "12d5b6333fe52717325addcfe1e99e9fd4f77bcd"
def src(path, line=None, label=None):
    url = f"https://github.com/aaronS7/celld/blob/{HEAD}/{path}" + (f"#L{line}" if line else "")
    return f'<a class="source" href="{url}" target="_blank" rel="noopener">{html.escape(label or path + (":" + str(line) if line else ""))} ↗</a>'
def citations(text):
    return re.sub(r'\[\[([^|\]]+)\|([^\]]+)\]\]', lambda m: src(*m[1].split(":"), label=m[2]), text)

descriptions = {
"README.md": ("Documentation", "Reframes one application per fleet as the default; links to opt-in hostname deployment."),
"crates/celld/actor.rs": ("Runtime", "Adds selected-Worker dispatch, per-class revision messages, and serving Worker versions/errors in the internal state response."),
"crates/celld/deploy.rs": ("Publication", "Adds --hostname and --component; validates routed deployments, publishes named pointers, then commits the catalog or legacy default as appropriate."),
"crates/celld/dev.rs": ("Development", "Initializes the two new deployment options to their legacy defaults. The dev command does not gain hostname CLI flags here."),
"crates/celld/examples/publish_hostname_demo.rs": ("Development", "Adds a 35-line local SQLite-store publisher for disposable demos. This is not the production fleet deployment path."),
"crates/celld/fleet.rs": ("Publication", "Accepts the ingress catalog at startup, prefers its hash over the legacy pointer, and exposes immutable-pointer loading to the graph builder."),
"crates/celld/generation.rs": ("Runtime", "Turns a whole-application generation into a catalog snapshot with per-script revisions, prefixes, assets, and errors. Loads all catalog components and retains only superseded pools for draining."),
"crates/celld/ingress.rs": ("Publication", "New 258-line module: exact-host normalization, catalog validation, deterministic snapshot hashing, dependency pinning, and up to eight CAS publication attempts."),
"crates/celld/lib.rs": ("Runtime", "Exports the new ingress module."),
"crates/celld/main.rs": ("Routing", "Reuses runtimes during adoption; pins one selected snapshot for HTTP/assets; resolves asset calls by script revision; emits the selective generation event."),
"crates/celld/main/websocket.rs": ("Routing", "Selects the Worker by hostname for native WebSocket upgrades; returns 421 or 503 before dispatch when appropriate."),
"crates/celld/runtime.rs": ("Runtime", "Implements pool reuse, per-Worker last-good fallback, a stable D1/KV runtime, selective retirement, script-specific asset lookup, and current-target service fetch/RPC."),
"crates/celld/tests/hostname_routing.rs": ("Tests", "Adds 631 lines with one integration test running three scenarios, including two local celld processes, publication concurrency, and legacy migration."),
"crates/logic/Cargo.toml": ("Tests", "Enables the logic crate's standard Rust unit-test harness (test = true)."),
"crates/logic/lib.rs": ("Runtime", "Tracks each class's target revision and change time; swaps affected cells without resetting other classes' deadlines. Adds three focused tests."),
"crates/logic/types.rs": ("Runtime", "Adds WorkerGenerationsChanged carrying the class-to-revision map."),
"docs/README.md": ("Documentation", "Adds a link from the deployment guide to the multi-app hostname mode."),
"docs/cloudflare-compat.md": ("Documentation", "Separates hostname selection from domain management and TLS termination."),
"docs/hostname-routing.md": ("Documentation", "New 181-line guide for deployment, routing, independent updates, failure behavior, compatibility, and validation."),
"docs/limitations.md": ("Documentation", "Documents experimental multi-app fleets while retaining the absence of managed ingress and tenant scheduling."),
}
rows = []
for line in subprocess.check_output(["git", "diff", "--numstat", f"{BASE}...{HEAD}"], cwd=ROOT, text=True).splitlines():
    add, remove, path = line.split("\t")
    group, description = descriptions[path]
    rows.append(f'<tr data-group="{group}"><td>{src(path)}<span class="file-group">{group}</span></td><td class="diff-count"><span>+{add}</span> <small>−{remove}</small></td><td>{description}</td></tr>')
evidence_path = HERE / "public/evidence.json"
if not evidence_path.exists():
    evidence_path.write_text(json.dumps({"reviewed": "2026-09-18", "tests": [
        {"command": "cargo test --locked -p celld-logic", "status": "running", "detail": "Local verification in progress."},
        {"command": "cargo test --locked -p celld --test hostname_routing", "status": "running", "detail": "Local verification in progress."},
        {"command": "cargo test --locked -p celld --lib ingress::tests", "status": "pending", "detail": "Runs after the integration suite."}
    ]}, indent=2))
evidence = json.loads(evidence_path.read_text())
test_rows = "".join(f'<tr><td><code>{html.escape(t["command"])}</code></td><td><span class="pill {t["status"]}">{t["status"]}</span></td><td>{html.escape(t["detail"])}</td></tr>' for t in evidence["tests"])

page = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>celld / Hostname deployments — architecture review</title>
<meta name="description" content="Detailed review of celld hostname routing, independent Worker deployment, architecture changes, and scaling to a fleet of machines.">
<link rel="stylesheet" href="/styles.css"><script defer src="/app.js"></script>
</head>
<body>
<a class="skip" href="#main">Skip to report</a>
<aside class="sidebar">
<a class="brand" href="#overview"><span class="brand-mark">c<span>◆</span></span> celld<span class="brand-sub">FIELD NOTES / 01</span></a>
<div class="side-label">ENGINEERING REVIEW</div>
<nav aria-label="Report sections">
<a href="#overview" class="active"><span>01</span> Overview</a>
<a href="#architecture"><span>02</span> Architecture</a>
<a href="#changes"><span>03</span> Implementation</a>
<a href="#rollout"><span>04</span> Independent rollout</a>
<a href="#fleet"><span>05</span> Scaling the fleet</a>
<a href="#assessment"><span>06</span> Assessment & gaps</a>
<a href="#validation"><span>07</span> Validation</a>
<a href="#files"><span>08</span> All changed files</a>
<a href="#platform-services"><span>09</span> Full service support</a>
</nav>
<div class="side-bottom"><span class="status-dot"></span> Source-pinned review<br><code>12d5b63 → 9e4d0de</code><p>18 September 2026</p><button id="print" class="quiet">Print / save PDF ↗</button></div>
</aside>
<main id="main"><p class="note"><strong>Implementation update:</strong> <a href="/implementation">Read the subsequent multi-app fleet implementation and regression log</a>. This comparison review below still describes the original linked commit.</p>
<header class="topbar"><span>DENOLAND / CELLD</span><a href="https://github.com/denoland/celld/compare/main...aaronS7:celld:feat/hostname-worker-deployments?expand=1" target="_blank" rel="noopener">View GitHub comparison ↗</a></header>
<section id="overview" class="hero">
<div class="eyebrow"><span class="status-dot"></span> BRANCH ANALYSIS <span class="tag">EXPERIMENTAL</span></div>
<h1>One fleet.<br>Many hostnames.<br><em>Independent deployments.</em></h1>
<p class="dek">A detailed review of the move from a single default application to native hostname routing and independently versioned Workers — and what it takes to run it across multiple machines.</p>
<div class="branch-line"><code>main</code><span>→</span><code>aaronS7:feat/hostname-worker-deployments</code></div>
<div class="metrics"><div><strong>1</strong><span>commit ahead</span></div><div><strong>20</strong><span>files changed</span></div><div><strong class="green">+1,844</strong><span>lines added</span></div><div><strong>−91</strong><span>lines removed</span></div></div>
<div class="verdict"><span class="eyebrow">REVIEW CONCLUSION</span><p><strong>A coherent foundation for several cooperating apps on one fleet.</strong> The change separates hostname ownership, deployment versions, and runtime lifetimes. It preserves the existing distributed cell system. Production fleet adoption still needs operational qualification, per-app rollout checks, and explicit capacity planning.</p></div>
<p class="small">Scope: the live branch tips were checked against GitHub using git remote queries. Base <a href="https://github.com/denoland/celld/commit/12d5b6333fe52717325addcfe1e99e9fd4f77bcd"><code>12d5b63</code></a> (v0.5.0); head <a href="https://github.com/aaronS7/celld/commit/9e4d0dece92822779abde37d7885f6f2a58d5dcf"><code>9e4d0de</code></a>, “feat: add hostname routing and independent Worker deployments.” Source links below are pinned to that head. Existing untracked workspace notes are excluded from the comparison.</p>
<div class="legend"><span><i class="legend-dot new"></i> Added by this commit</span><span><i class="legend-dot existing"></i> Existing fleet behavior</span><span><i class="legend-dot proposed"></i> Assessment / recommendation</span></div>
</section>

<section id="architecture">
<div class="section-title"><span>02 / ARCHITECTURE</span><h2>Routing and runtime identity<br>become separate concerns.</h2></div>
<p>Previously, a default deployment selected a primary Worker and its cohosted dependencies. A reload rebuilt that application graph. The new mode introduces a fleet catalog: a hostname selects a stable Worker name, and that name selects an immutable deployment. A node's current snapshot can therefore contain runtimes from several different local revisions.</p>
<div class="tabs" role="tablist" aria-label="Architecture view">
<button role="tab" id="tab-before" aria-selected="false" aria-controls="view-before" tabindex="-1" data-view="before">Before</button>
<button role="tab" id="tab-after" aria-selected="true" aria-controls="view-after" data-view="after">After this change</button>
<button role="tab" id="tab-fleet" aria-selected="false" aria-controls="view-fleet" tabindex="-1" data-view="fleet">Across machines</button>
</div>
<div class="diagram" id="view-before" role="tabpanel" aria-labelledby="tab-before" hidden>
<div class="diagram-top"><span class="chip">LEGACY MODE</span><span>One application generation</span></div>
<div class="flow"><div class="flow-box"><small>ANY HOSTNAME</small><strong>Public ingress</strong><p>One default application</p></div><span class="arrow">→</span><div class="flow-box accent"><small>DEPLOY/CURRENT.JSON</small><strong>Primary Worker</strong><p>Assets + service graph</p></div><span class="arrow">→</span><div class="flow-box"><small>LOCAL GENERATION</small><strong>All graph runtimes</strong><p>Rebuilt together on reload</p></div></div>
<p class="diagram-caption">Legacy service calls resolve through the caller's generation. This behavior remains when no ingress catalog exists.</p>
</div>
<div class="diagram" id="view-after" role="tabpanel" aria-labelledby="tab-after">
<div class="diagram-top"><span class="chip">NEW / WITHIN ONE NODE</span><span>Exact host → stable name → version</span></div>
<div class="flow"><div class="flow-box"><small>HTTPS EDGE</small><strong>chat.example.com<br>links.example.com</strong><p>Preserve hostname</p></div><span class="arrow">→</span><div class="flow-box accent"><small>NATIVE CELLD INGRESS</small><strong>Catalog snapshot</strong><p>HTTP · WebSockets · assets</p></div><span class="arrow">→</span><div class="worker-stack"><div class="worker"><span>chat</span><b>v2</b><small>Own code, assets, pools</small></div><div class="worker unchanged"><span>links</span><b>v1</b><small>Reused, still running</small></div></div></div>
<div class="diagram-base"><strong>Durable Objects:</strong> per-class runtime revision <span>+</span> <strong>D1 / KV:</strong> stable built-in storage runtime</div>
<p class="diagram-caption">The catalog snapshot is shared for the route, automatic asset lookup, and Worker dispatch. No central router Worker is required.</p>
</div>
<div class="diagram" id="view-fleet" role="tabpanel" aria-labelledby="tab-fleet" hidden>
<div class="diagram-top"><span class="chip">EXISTING FLEET + NEW CATALOG</span><span>All Workers available on each node</span></div>
<div class="edge-box">DNS → TLS proxy / external load balancer <small>Preserve Host · check node health · balance connections</small></div>
<div class="down-arrows" aria-hidden="true">↓ <span>↓</span> ↓</div>
<div class="node-grid"><div class="node-card"><small>MACHINE A</small><strong>celld node A</strong><p>chat v2 · links v1</p><div class="cell">Owns Chat:room-1</div></div><div class="node-card"><small>MACHINE B</small><strong>celld node B</strong><p>chat v2 · links v1</p><div class="cell">Owns Links:user-8</div></div><div class="node-card"><small>MACHINE C</small><strong>celld node C</strong><p>chat v2 · links v1</p><div class="cell">Additional capacity</div></div></div>
<div class="peer-line">↔ Private peer network: forward cell calls to their owner; replicate durable writes ↔</div>
<div class="bucket-box"><strong>Shared object-store bucket / prefix</strong><span>ingress catalog · immutable deployments · node leases · cell ownership · durable data</span></div>
<p class="diagram-caption">Illustrative topology after convergence. Each node polls the catalog independently. The bucket provides discovery and authority; it does not provide network connectivity or an external load balancer.</p>
</div>
<p class="sources">[[crates/celld/generation.rs:139|Graph loading]] [[crates/celld/main.rs:2367|HTTP ingress]] [[crates/celld/runtime.rs:1121|Runtime construction]] [[docs/README.md:484|Existing node discovery]]</p>
<div class="table-wrap"><table><thead><tr><th>Concern</th><th>Before / no catalog</th><th>Hostname mode</th></tr></thead><tbody>
<tr><td>Ingress selection</td><td>One primary Worker for ordinary public requests</td><td>Exact hostname mapped to a Worker</td></tr>
<tr><td>Deployment authority</td><td><code>deploy/current.json</code>, plus named service pointers</td><td><code>deploy/ingress.json</code> pins every loaded Worker</td></tr>
<tr><td>Runtime identity</td><td>Application-wide generation</td><td>Catalog snapshot plus per-Worker local revisions</td></tr>
<tr><td>Reload effect</td><td>Rebuild the application graph</td><td>Reuse unchanged pools, rebuild changed Workers</td></tr>
<tr><td>Service binding</td><td>Caller-generation graph</td><td>Target's active version at each call's dispatch</td></tr>
<tr><td>Object ownership</td><td>One owner per cell, routed across peers</td><td>Same distributed ownership system</td></tr>
</tbody></table></div>
</section>

<section id="changes">
<div class="section-title"><span>03 / IMPLEMENTATION</span><h2>What changed, in detail.</h2></div>
<article class="change"><span class="change-num">01</span><div><h3>A catalog becomes the routing authority</h3>
<p>The new <code>ingress.rs</code> defines schema version 1 with two ordered maps: <code>hosts</code> maps canonical DNS names to script names; <code>workers</code> maps those names to deployment pointers. Validation checks route targets, Worker identity, a hexadecimal version, and a matching <code>deploy/&lt;script&gt;/&lt;version&gt;</code> prefix. Ordered serialization feeds a SHA-256 catalog revision. The derived catalog pointer has <code>rollout.percent = 100</code>; no canary controls are added.</p>
<pre><code>{
  "schema_version": 1,
  "hosts": {
    "chat.example.com": "chat",
    "links.example.com": "links"
  },
  "workers": {
    "chat": {
      "script_name": "chat", "version": "a1b2",
      "prefix": "deploy/chat/a1b2", "rollout": { "percent": 100 }
    },
    "links": {
      "script_name": "links", "version": "c3d4",
      "prefix": "deploy/links/c3d4", "rollout": { "percent": 100 }
    }
  }
}</code></pre>
<p class="small">Illustrative shortened version values. Deployment versions normally come from the existing bundle build process.</p>
<p>Host normalization lowercases ASCII and removes one final DNS dot. Matching uses the URL hostname, ignoring its port. CLI routes reject wildcard, scheme, path, and port syntax; use ASCII/punycode names. Multiple aliases can point at the same Worker.</p>
<p class="sources">[[crates/celld/ingress.rs:15|Catalog, validation & normalization]] [[crates/celld/ingress.rs:77|Catalog hash & selection]]</p></div></article>

<article class="change"><span class="change-num">02</span><div><h3>Publication commits one consistent catalog</h3>
<p><code>--hostname HOST</code> is repeatable. <code>--component</code> publishes a service-only Worker without making it the legacy default. Before hostname mode, an ordinary deploy still writes the default pointer. Once a catalog exists, ordinary deploys update only that named Worker; existing hostname mappings remain.</p>
<p>Deployment uploads code and assets, writes the immutable manifest, updates the named pointer, then uses compare-and-swap (CAS) to commit the catalog. CAS retries reread the catalog to preserve unrelated concurrent updates. There are at most eight attempts. A different same-Worker version observed during a retry is refused; a hostname already owned by another Worker is also refused.</p>
<p>The first hostname publication walks transitive service bindings. A missing dependency is resolved from its staged <code>deploy/&lt;name&gt;/current.json</code> and pinned in the catalog. Existing catalog targets retain their pinned version until independently deployed. Dependency traversal tracks visited scripts. All catalog Workers remain loaded, including service-only components no longer referenced by the desired caller.</p>
<div class="note"><strong>Atomicity has a precise boundary.</strong> The catalog is one atomic object update. Uploads, named pointers, and adoption across machines are separate operations. A failed catalog commit can leave uploaded artifacts and a newer named pointer behind. In hostname mode, the catalog remains the serving authority.</div>
<p class="sources">[[crates/celld/deploy.rs:800|Publication order]] [[crates/celld/ingress.rs:109|CAS and dependency pinning]]</p></div></article>

<article class="change"><span class="change-num">03</span><div><h3>HTTP, assets, and WebSockets use the same host selector</h3>
<p>HTTP ingress captures a generation, reconstructs the request URL using the existing header policy, selects a script, and checks that it is loaded. GET/HEAD may use that script's automatic asset resolver; other requests and asset fallthrough dispatch to the selected pool using the same snapshot. WebSocket upgrades perform the same hostname selection before native dispatch.</p>
<p>Unknown hosts return <strong>421</strong>. A registered host without a loaded Worker returns <strong>503</strong>. The node health path <code>/.well-known/celld/health</code> remains reserved. There is no unknown-host fallback to the legacy application after hostname mode begins.</p>
<p>By default celld uses Host and ignores forwarded host/protocol headers. Enable <code>--trust-forwarded-headers</code> only behind a trusted proxy that replaces both. TLS, DNS, authentication, and load balancing remain external responsibilities.</p>
<p class="sources">[[crates/celld/main.rs:2367|HTTP / asset dispatch]] [[crates/celld/main/websocket.rs:904|WebSocket dispatch]] [[docs/security.md:111|Header policy]]</p></div></article>

<article class="change"><span class="change-num">04</span><div><h3>Unchanged runtimes survive unrelated deployments</h3>
<p><code>Generation::build_reusing</code> compares each desired deployment prefix with the previous serving prefix. Equal prefixes reuse the stateless pool, asset resolver, class configurations, local revision, and matching cell pool. Changed scripts build and warm new stateless runtimes on a blocking thread. Reuse applies only when both old and new snapshots are in hostname mode: first migration can rebuild the graph.</p>
<p>Adoption swaps the node's current snapshot under a lock. <code>superseded_by</code> filters the outgoing snapshot so only changed scripts enter retirement; sharing an unchanged pool with a new snapshot must not retire that pool. In-flight work retains its runtime. Asset binding calls use <code>(script, runtime revision)</code> to find original assets even when that revision predates the previous catalog snapshot.</p>
<p>Local generation numbers are process-local counters, not comparable across machines. For fleet convergence, compare immutable deployment prefixes and the requested catalog version.</p>
<p class="sources">[[crates/celld/runtime.rs:1229|Pool reuse]] [[crates/celld/runtime.rs:1716|Adoption]] [[crates/celld/generation.rs:390|Selective retirement]] [[crates/celld/runtime.rs:1678|Asset generation lookup]]</p></div></article>

<article class="change"><span class="change-num">05</span><div><h3>Durable Object swaps become class-specific</h3>
<p>The actor and pure logic core receive <code>WorkerGenerationsChanged</code> with a map from class name to runtime revision. Each cell's target revision comes from its class rather than the global catalog generation. The core preserves a class's original change time when later catalog updates leave that class unchanged; another app's deploy cannot indefinitely postpone a pending swap.</p>
<p>Affected resident objects quiesce and change code using existing safe-point rules while preserving durable state and ownership epoch. The default maximum old-code age is 60 seconds after adoption; activity on affected objects can be cancelled and regular/outbound sockets closed when forced. Hibernatable sockets follow the existing preservation rules. Unrelated objects and their connections keep running. This is distinct from a machine loss or ownership transfer, which has different reconnection behavior.</p>
<p class="sources">[[crates/logic/lib.rs:5118|Per-class revisions and deadlines]] [[crates/logic/lib.rs:5206|Swap pump]] [[crates/celld/generation.rs:101|Maximum age]] [[crates/celld/runtime.rs:2261|Cell runtime revision]]</p></div></article>

<article class="change"><span class="change-num">06</span><div><h3>D1 and KV stop inheriting a user's code version</h3>
<p>Hostname mode installs <code>__celld_storage</code> with a stable <code>builtin/storage-v1</code> prefix to own the reserved D1 and KV classes. Its configuration and cell pool are reused across app updates. Without this split, deploying the app that supplied those shared classes could restart unrelated storage cells.</p>
<p>This changes runtime ownership, not data identity or storage layout. D1 database identifiers and KV namespace identifiers remain fleet-scoped. Give unrelated resources distinct IDs; intentional sharing continues to work. User-exported Durable Object class names must be unique across loaded apps. An app name or class rename is not a data migration.</p>
<p class="sources">[[crates/celld/runtime.rs:1232|Built-in storage runtime]] [[crates/celld/fleet.rs:850|Resource identities]] [[docs/hostname-routing.md:146|Namespace constraints]]</p></div></article>

<article class="change"><span class="change-num">07</span><div><h3>Failures are isolated at the runtime-build layer</h3>
<p>If a Worker's runtime fails to load, hostname mode records a per-Worker error and keeps its previous usable pool, assets, and cell configuration. Other Workers can advance in the same adoption. If there is no previous runtime on that process, that Worker's hosts return 503. A restarted or newly added node cannot recover an in-memory last-good runtime merely from the desired broken catalog.</p>
<p>Failures earlier in graph loading — such as missing manifests, invalid references, corrupt modules, or catalog decode failure — prevent adoption of the snapshot as a whole. Existing nodes continue serving their old snapshot; a new node may fail to boot. Thus the fallback does not cover every deployment failure.</p>
<p>The internal <code>/state</code> adds <code>deployment.workers</code> (local revision and actual serving prefix) and <code>deployment.worker_errors</code>. A successful catalog adoption does not prove every Worker is running the requested version. An unchanged desired catalog does not automatically retry a failed Worker every poll; publish a correction or use internal <code>POST /reload</code>. Healthy unchanged pools are reused even for forced reload in hostname mode.</p>
<p class="sources">[[crates/celld/runtime.rs:1329|Per-Worker fallback]] [[crates/celld/main.rs:822|Adoption and watcher]] [[crates/celld/actor.rs:1719|Serving-state diagnostics]]</p></div></article>

<article class="change"><span class="change-num">08</span><div><h3>Service calls follow the active target independently</h3>
<p>In hostname mode, service fetch and RPC select the current generation when dispatched. A caller that keeps its old pool can invoke a newly deployed target. Each call retains its selected target for that call, but later calls from the same caller can use a newer target. This requires compatible cross-app APIs during rollout; it does not create a transaction spanning app versions.</p>
<p>Cron Triggers, Queues, and Containers are explicitly rejected for hostname fleets at publication and runtime construction. Their legacy scheduling/lifecycle logic has not become app-specific. The demo publisher, documentation, and tests complete the feature's supporting surface; this commit does not modify the distributed storage, lease, peer, or rebalancing protocols.</p>
<p class="sources">[[crates/celld/runtime.rs:1689|Service generation selection]] [[crates/celld/runtime.rs:1971|Service fetch and RPC]] [[crates/celld/ingress.rs:168|Unsupported lifecycle validation]]</p></div></article>
</section>

<section id="rollout">
<div class="section-title"><span>04 / INDEPENDENT ROLLOUT</span><h2>Atomic publication.<br>Asynchronous convergence.</h2></div>
<p>A successful deploy commits desired state to the bucket. Each node then polls, loads the graph, prepares changed runtimes, and swaps its local snapshot. There is no fleet-wide activation barrier. The sequence below is illustrative, not a measurement or a live deployment.</p>
<div class="rollout-widget">
<div class="rollout-controls" aria-label="Illustrative rollout stage">
<button data-stage="0" aria-pressed="true">1 · Serving</button><button data-stage="1" aria-pressed="false">2 · Published</button><button data-stage="2" aria-pressed="false">3 · Partial</button><button data-stage="3" aria-pressed="false">4 · Converged</button><button data-stage="4" aria-pressed="false">5 · Failed node</button>
</div>
<div class="rollout-catalog"><small>DESIRED CATALOG</small><strong id="desired">chat v1 / links v1</strong><span class="pill">links stays v1</span></div>
<div class="node-grid" id="rollout-nodes"><div class="node-card"><small>NODE A</small><strong>chat v1</strong><p>links v1 · reused</p></div><div class="node-card"><small>NODE B</small><strong>chat v1</strong><p>links v1 · reused</p></div><div class="node-card"><small>NODE C</small><strong>chat v1</strong><p>links v1 · reused</p></div></div>
<p id="rollout-description" aria-live="polite">All nodes serve chat v1 and links v1. Their local generation counters need not match.</p>
</div>
<div class="two-col"><div class="text-card"><h3>The normal window</h3><p>The default poll interval is <strong>30 seconds</strong>. Detection adds up to roughly a poll interval under healthy conditions, followed by fetch/build time. Changed resident objects can then retain old code until safe-point transition or the default <strong>60-second</strong> forced-age policy. Neither value is a hard fleet convergence SLA.</p></div><div class="text-card"><h3>The compatibility rule</h3><p>Use additive schema changes, compatible service APIs, and app-specific smoke checks throughout the mixed-version window. Rollback means redeploying previous code/config under the same Worker name; it does not reverse data mutations or schema changes.</p></div></div>
<p class="sources">[[crates/celld/generation.rs:90|Polling and age defaults]] [[crates/celld/main.rs:903|Watcher behavior]] [[docs/hostname-routing.md:97|Convergence and rollback]]</p>
</section>

<section id="fleet">
<div class="section-title"><span>05 / SCALING THE FLEET</span><h2>More machines share the apps.<br>Cells retain a single owner.</h2></div>
<p><strong>The scaling unit is a celld node, not a hostname.</strong> Every node loads all catalog Workers and warms a stateless isolate for each successfully loaded Worker. Durable Object instances activate as needed on their owning nodes. A service binding invokes a target Worker locally; calls to a Durable Object, D1 cell, or KV cell can cross the private peer network to the owner.</p>
<p>The new routing layer composes with existing bucket-based node discovery, ownership CAS, fencing epochs, peer forwarding, replication, pressure admission, balancing, and graceful handoff. Those capabilities predate this commit. It adds no placement constraints such as “chat runs only on A” and no hostname-specific autoscaling.</p>
<p class="sources">[[crates/celld/generation.rs:163|All catalog Workers loaded]] [[crates/celld/runtime.rs:3547|Warm one stateless isolate]] [[docs/README.md:484|Discovery and placement]] [[docs/guarantees.md:115|Ownership and durability]]</p>

<h3 class="subheading">A practical three-machine deployment</h3>
<ol class="runbook">
<li><strong>Standardize the binary before enabling routes.</strong><p>Build the reviewed branch and install the same build on every serving node and deployment runner. Released v0.5.0 has neither the flags nor catalog loading. Existing legacy nodes must be upgraded before the first hostname publication.</p><pre><code>git checkout 9e4d0dece92822779abde37d7885f6f2a58d5dcf
cargo build --release --locked -p celld</code></pre></li>
<li><strong>Share a qualified bucket, keep local state separate.</strong><p>Use the same bucket and prefix on all machines, with working conditional writes, read-after-write consistency, and ranged reads. Configure credentials through the provider's supported credential chain. Give each node its own writable local work directory and persistent disk for local database/log state. The local SQLite demo store is not a network fleet backend.</p><pre><code>celld diagnose --bucket s3://my-fleet/prod</code></pre></li>
<li><strong>Give peers reachable private addresses.</strong><p>For example, use A = 10.0.0.12, B = 10.0.0.13, and C = 10.0.0.14. Start this command on A, changing both private addresses on B and C. Allow ingress traffic to 8080 and peer/operator traffic to 8081 only on the trusted network. If the network is untrusted, add an encrypted overlay. Default generated node-session IDs avoid accidental identity reuse; if setting CELLD_NODE, ensure uniqueness.</p><pre><code>CELLD_WATCH=/var/lib/celld \
celld --bucket s3://my-fleet/prod \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.12:8081 \
  --advertise 10.0.0.12:8081</code></pre><p class="small">Commands are deployment examples, not actions performed by this review. Run each process under a restarting supervisor. For an empty bucket, publish the first deployment so startup can proceed.</p></li>
<li><strong>Publish once; let every node adopt.</strong><p>Use stable Wrangler names. Stage service dependencies first. Publish the first externally served app's hostname, then register the others. Updating an existing app no longer needs its hostname repeated.</p><pre><code>celld deploy ./backend --bucket s3://my-fleet/prod --component
celld deploy ./chat --bucket s3://my-fleet/prod --hostname chat.example.com
celld deploy ./links --bucket s3://my-fleet/prod --hostname links.example.com

# Later: only chat advances.
celld deploy ./chat --bucket s3://my-fleet/prod</code></pre><p>For a legacy fleet, schedule the migration: the first catalog disables unknown-host fallback immediately on each adopting node. Include the existing public application's hostname from the start. Adding multiple apps through separate deploy commands is not an atomic multi-app migration.</p></li>
<li><strong>Place DNS and TLS in front of all healthy nodes.</strong><p>Point the app hostnames to a reverse proxy/load balancer that has all three public listeners in its backend set. Preserve Host or overwrite forwarded host/protocol headers and enable celld's trust flag. Use <code>/.well-known/celld/health</code> for node readiness, plus host-specific application probes for release acceptance. No cell-affinity cookie is required for correct DO routing; an established WebSocket remains tied to its ingress connection.</p></li>
<li><strong>Verify serving prefixes, then exercise node lifecycle.</strong><p>Query internal <code>/state</code> on every node, compare each Worker's deployment prefix with the catalog, and require empty relevant Worker errors. Test cross-node object calls, a rolling restart, graceful drain, and hard failure with real storage before accepting production traffic. Rollback by redeployment under the same stable name.</p></li>
</ol>
<p class="sources">[[docs/hostname-routing.md:22|Branch rollout and commands]] [[docs/README.md:448|Listeners]] [[docs/security.md:53|Private-network boundary]] [[docs/guarantees.md:17|Storage requirements]]</p>

<h3 class="subheading">What adding or removing a node actually does</h3>
<div class="table-wrap"><table><thead><tr><th>Event</th><th>Existing celld behavior</th><th>Operational implication</th></tr></thead><tbody>
<tr><td>Add a machine</td><td>It discovers leases in the shared bucket and loads the complete catalog. Requests can activate cells locally while capacity permits.</td><td>Add it to load-balancer rotation when ready. Joining alone does not redirect your public traffic.</td></tr>
<tr><td>Rebalance ownership</td><td>Weighted cell-count targets; shared samples default to 5-second intervals. Donors move hibernated cells, with at most 32 in a balancing batch.</td><td>Busy resident cells do not immediately redistribute. Consider idle eviction; workload weight is not measured per cell.</td></tr>
<tr><td>Hot single object</td><td>One cell remains a single-writer unit with one owner.</td><td>More machines do not multiply that object's write throughput. Partition application keys or change the data model.</td></tr>
<tr><td>Graceful removal</td><td>SIGTERM/SIGINT closes public readiness, drains work, proves durability, and hands ownership to peers within the shutdown budget.</td><td>Provide spare capacity and a supervisor grace longer than CELLD_SHUTDOWN_TOTAL_MS (default 40 seconds).</td></tr>
<tr><td>Hard machine loss</td><td>Leases expire; peers acquire ownership with fencing and recover acknowledged data from the bucket / prior owner's follower log lineage.</td><td>Recovery depends on storage and durable copies being available. Do not promise seamless sockets or a fixed recovery time.</td></tr>
</tbody></table></div>
<p>The default durability mode uses peer disk acknowledgements when an ensemble is available, with bucket proof as the fallback. Two nodes permit one follower; three or more permit up to two. A three-node example is useful for redundancy but is not, by itself, a capacity or failure-tolerance guarantee. Preserve the storage assumptions and qualify the failure patterns your infrastructure must survive.</p>
<p class="sources">[[docs/README.md:526|Balancing]] [[docs/README.md:615|Drain]] [[docs/guarantees.md:190|Followers and recovery]] [[docs/guarantees.md:273|Self-fencing]]</p>

<h3 class="subheading">Scaling costs you should budget for</h3>
<div class="calculator">
<div><span class="eyebrow">ILLUSTRATIVE COST MODEL</span><h3>Catalog fan-out</h3><p>Change the inputs to see architectural work counts. These are estimates from code structure, not benchmark throughput or sizing guarantees.</p>
<div class="calc-inputs"><label>Nodes <input id="calc-nodes" type="number" min="1" max="10000" value="30"></label><label>Published Workers <input id="calc-workers" type="number" min="1" max="10000" value="20"></label><label>Poll interval (seconds) <input id="calc-poll" type="number" min="1" max="3600" value="30"></label></div></div>
<div class="calc-results" aria-live="polite"><div><strong id="calc-reads">1</strong><span>steady catalog GET / sec</span></div><div><strong id="calc-pools">600</strong><span>Worker × node pool instances at initial load</span></div><div><strong id="calc-loads">600</strong><span>Worker graph loads for a revision seen by every node</span></div></div>
</div>
<p class="small">Formulas: catalog reads ≈ N / poll interval; initial Worker pools ≈ N × W; graph loads per observed catalog revision ≈ N × W. Graph loading reads manifests/modules for unchanged Workers before the build stage decides to reuse pools. Counts omit extra GETs, asset-index work, leases, data replication, retries, retained old runtimes, and scaling within each pool. Nodes can skip intermediate revisions. Initial warm isolates may later be reaped.</p>
<div class="two-col">
<div class="text-card"><h3>Many machines</h3><p>Each node polls and downloads the graph on adoption. Publish traffic and full-graph reload traffic fan out with node count. Use deployment latency, object-store errors, build time, and actual serving prefixes as signals. A hash-keyed immutable manifest/module cache and jittered polling are possible follow-up optimizations.</p></div>
<div class="text-card"><h3>Many apps</h3><p>All Workers occupy every node's runtime graph, including retained service-only components. Peak memory also includes retiring runtimes and active cells. Pool limits use shared configuration per pool; they do not give app-level quotas. For large or mutually untrusted portfolios, separate fleets or build explicit placement and isolation.</p></div>
</div>
<p><strong>Autoscaling stays external.</strong> Existing node leases and internal state expose pressure, memory headroom, <code>capacity_waiting</code>, <code>restoring</code>, and ownership counts. Add public request latency/error and CPU metrics when sizing stateless traffic. Scale down only with headroom for handoff and recovery. This branch supplies no autoscaler or workload benchmark.</p>
<p class="sources">[[crates/celld/generation.rs:139|Full graph load]] [[crates/celld/fleet.rs:790|Module reads]] [[crates/celld/runtime.rs:502|Per-pool limits]] [[docs/README.md:571|Autoscaling signals]]</p>
</section>

<section id="assessment">
<div class="section-title"><span>06 / ASSESSMENT & GAPS</span><h2>A useful boundary change.<br>Several fleet concerns remain.</h2></div>
<p>The strongest part of this change is the separation of durable identity from runtime lifetime. The catalog commits coherent routing references, unchanged pools retain their state, and D1/KV stop being coupled to an arbitrary user's deployment. The following judgments distinguish implemented constraints from recommendations inferred from the code.</p>
<article id="cloudflare-compatibility" class="text-card">
<span class="eyebrow">FOLLOW-UP / CLOUDFLARE COMPATIBILITY</span>
<h3>Legacy behavior is preserved; hostname mode has a narrower supported feature set.</h3>
<p>This commit does not broadly replace the Worker API or require a new application programming model. Existing single-application fleets retain their prior behavior without an ingress catalog. Enabling hostname mode is an explicit compatibility boundary: some otherwise supported applications will be rejected, and migration changes request routing.</p>
<div class="table-wrap"><table><thead><tr><th>Area</th><th>Compatibility assessment</th></tr></thead><tbody>
<tr><td>HTTP, assets, WebSockets, DOs, D1 and KV</td><td>No intentional API removal in this change. The targeted tests exercise these paths, but do not establish complete Cloudflare conformance.</td></tr>
<tr><td>Cron, Queues and Containers</td><td>A new mode-specific restriction: hostname fleets reject them. They remain available in legacy mode. An app depending on these cannot move unchanged into this mode.</td></tr>
<tr><td>Routing configuration</td><td>Exact-host --hostname registration is celld-specific. It does not implement Cloudflare's wildcard/path route matching or domain/TLS provisioning. This is incomplete platform parity, rather than removal of previously implemented native route support.</td></tr>
<tr><td>Durable Object class names</td><td>Two cohosted apps cannot both export an independent class named Counter. Cloudflare identifies external classes with their Worker context; celld requires fleet-wide unique exported names. The collision restriction already existed in legacy cohosting and becomes more visible with multi-app ingress.</td></tr>
<tr><td>Service deployments</td><td>Using the target's active deployment is consistent with Cloudflare's independently deployed service model. It changes celld's legacy caller-generation pinning, so callers and targets need compatible APIs. This is not evidence of identical version-affinity or gradual-deployment behavior.</td></tr>
<tr><td>Migration and rollout</td><td>Unregistered hosts become 421 after the first catalog; nodes can serve different versions during convergence or runtime failure. Register existing production hosts and check every app's actual serving prefix.</td></tr>
</tbody></table></div>
<p><strong>Assessment:</strong> suitable for the supported HTTP/DO/storage subset, subject to celld's existing differences; not a fully Cloudflare-compatible multi-app platform yet. The compatibility matrix should explicitly distinguish legacy and hostname modes, especially for cron, Queues and Containers. Further work would include app-scoped lifecycle handling, Worker-scoped DO namespaces with a data-migration plan, and clearer route/configuration parity.</p>
<p class="sources">[[docs/hostname-routing.md:136|Branch compatibility boundary]] [[crates/celld/deploy.rs:808|New rejection checks]] <a class="source" href="https://github.com/denoland/celld/blob/12d5b6333fe52717325addcfe1e99e9fd4f77bcd/crates/celld/runtime.rs#L1236" target="_blank" rel="noopener">Pre-existing class collision check ↗</a> <a class="source" href="https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/" target="_blank" rel="noopener">Cloudflare independent services ↗</a> <a class="source" href="https://developers.cloudflare.com/workers/configuration/routing/routes/" target="_blank" rel="noopener">Cloudflare route matching ↗</a> <a class="source" href="https://developers.cloudflare.com/durable-objects/reference/durable-objects-migrations/" target="_blank" rel="noopener">Cloudflare Worker-scoped class bindings ↗</a></p>
</article>
<div class="finding"><span class="severity">HIGH / OPERATIONS</span><h3>Node health is not deployment success</h3><p><strong>Observed:</strong> a catalog can be adopted while one Worker retains old code or has no runtime. <strong>Consequence:</strong> one load-balanced host can return different versions or 503s across otherwise healthy nodes. Last-good fallback is process-local; a fresh node cannot inherit the fallback. <strong>Recommendation:</strong> collect desired versus serving prefixes and errors from every node; gate releases on app probes and define what to do with degraded app/node pairs.</p><p class="sources">[[crates/celld/runtime.rs:1346|Fallback]] [[crates/celld/actor.rs:1719|Actual serving versions]] [[docs/security.md:46|Boolean health endpoint]]</p></div>
<div class="finding"><span class="severity">HIGH / ISOLATION</span><h3>This is a shared administrative and resource boundary</h3><p><strong>Observed:</strong> apps share a process, node capacity, fleet credentials, class namespace, and resource identifiers. <strong>Recommendation:</strong> use it for cooperating apps under one operator; use separate fleets for mutually distrusting tenants or strict fault/capacity isolation. Host routing does not authenticate a caller.</p><p class="sources">[[docs/hostname-routing.md:146|Shared-fleet scope]] [[docs/security.md:6|Trust boundary]]</p></div>
<div class="finding"><span class="severity medium">MEDIUM / SCALE</span><h3>One catalog serializes publications; every node loads every app</h3><p><strong>Observed:</strong> full-catalog CAS retries stop after eight attempts, and every adoption loads the complete graph before runtime reuse. No retry backoff is added in the publication loop. <strong>Inference:</strong> high deployment concurrency and large app inventories can create contention, metadata traffic, and memory pressure. <strong>Recommendation:</strong> benchmark representative N × W combinations; serialize release bursts and evaluate caching or placement before expanding substantially.</p><p class="sources">[[crates/celld/ingress.rs:121|Publication retry loop]] [[crates/celld/generation.rs:163|All components loaded]]</p></div>
<div class="finding"><span class="severity medium">MEDIUM / LIFECYCLE</span><h3>Registration is additive; removal is unfinished</h3><p><strong>Observed:</strong> the CLI adds aliases and refuses a host owned by another Worker. It has no route delete, reassignment, or Worker removal command. Published service components remain in the catalog for retained callers. <strong>Recommendation:</strong> design removal with draining, retained-reference checks, auditability, and rollback before treating this as a long-lived app control plane.</p><p class="sources">[[crates/celld/ingress.rs:147|Additive hostname ownership]] [[docs/hostname-routing.md:56|CLI limitation]]</p></div>
<div class="finding"><span class="severity medium">MEDIUM / RELEASES</span><h3>Prepare for the first migration and multi-key publication failures</h3><p><strong>Observed:</strong> old nodes ignore the catalog; the first hostname publication changes the ingress contract; named pointers are written before catalog CAS. <strong>Recommendation:</strong> upgrade all binaries first, pause competing release jobs during initial migration, register current production hostnames, and inspect the catalog after failed publication. The code does not offer a multi-key or multi-app release transaction.</p><p class="sources">[[crates/celld/deploy.rs:800|Mode selection and write order]] [[docs/hostname-routing.md:136|Migration semantics]]</p></div>
<div class="finding"><span class="severity medium">MEDIUM / FEATURE SCOPE</span><h3>Background lifecycles remain outside hostname mode</h3><p><strong>Observed:</strong> cron, Queues, and Containers are rejected; exact hostnames are the only route pattern; service calls can cross app-version boundaries. <strong>Recommendation:</strong> keep unsupported workloads in legacy fleets and require API compatibility for independently deployed services. Do not infer production validation for other lifecycle APIs merely because they are not on the rejection list.</p><p class="sources">[[crates/celld/runtime.rs:1137|Runtime scope checks]] [[crates/celld/runtime.rs:1689|Dynamic service targets]]</p></div>
<div class="note"><strong>Documentation follow-up.</strong> The new hostname guide explains the shared trust boundary correctly, but the unchanged security guide still says a fleet runs one application. Some generation/watcher comments still refer only to deploy/current.json or imply forced reload always replaces healthy isolates. Update these descriptions to distinguish legacy and hostname mode. [[docs/security.md:8|Security wording]] [[crates/celld/generation.rs:36|Reload comment]]</div>
</section>

<section id="validation">
<div class="section-title"><span>07 / VALIDATION</span><h2>Evidence, with its limits.</h2></div>
<p>The commit adds one ingress unit test, three focused revision tests, and a 631-line integration file whose single test executes three scenarios. The commit message also reports formatting and tests under Rust 1.97.1. The table below records verification performed during this review, separately from that author's claim.</p>
<div class="table-wrap"><table><thead><tr><th>Local command</th><th>Result</th><th>Evidence / limit</th></tr></thead><tbody id="test-results">__TEST_ROWS__</tbody></table></div>
<p class="small">Machine-readable results: <a href="/evidence.json">evidence.json</a>. Only disposable local stores are used by the branch's integration scenarios; this review does not deploy a production fleet.</p>
<div class="two-col"><div class="text-card"><span class="eyebrow">ASSERTIONS PRESENT IN THE BRANCH</span><ul>
<li>Exact-host normalization, HTTP body/path/query preservation, 421 for unknown host, and asset-only ingress.</li>
<li>Two processes converge on an update while another app's Worker, object runtime, and open Worker-created WebSocket survive.</li>
<li>Original assets remain available to an in-flight request after update.</li>
<li>Cross-node object access, D1/KV persistence and unchanged storage revisions, rollback, and target service fetch updates.</li>
<li>Unrelated concurrent publication, hostname conflict rejection, cron refusal, legacy pointer preservation, migration, and retained service-only dependencies.</li>
<li>Selective cell swaps, late activation, preserved forced-swap deadlines, and legacy global swaps.</li>
</ul></div><div class="text-card"><span class="eyebrow">NOT ESTABLISHED BY THESE TESTS</span><ul>
<li>Real S3/GCS/Azure faults or many machines under load.</li>
<li>Hard machine loss, network partitions, simultaneous disk loss, or recovery-time bounds.</li>
<li>Deterministic same-Worker CAS races, retry exhaustion, or initial migration racing a legacy deploy.</li>
<li>Per-app release readiness across a load balancer.</li>
<li>Explicit new-Worker 503 fallback, missing/corrupt graph rejection, or trusted forwarded-host selection in this new test file.</li>
<li>Dedicated service RPC update or DO-created WebSocket update assertions; the new integration test directly exercises service fetch and Worker-created sockets.</li>
</ul></div></div>
<p class="sources">[[crates/celld/tests/hostname_routing.rs:622|Integration entry point]] [[crates/celld/ingress.rs:228|Host unit test]] [[crates/logic/lib.rs:6889|Revision unit tests]]</p>
<h3 class="subheading">Qualification before a production fleet</h3>
<p>Run a staged three-machine trial against the intended provider: publish under concurrent load; force a bad runtime and a bad manifest separately; restart a degraded node; verify compatibility during skew; kill an object owner; partition a peer; and measure recovery with realistic cell counts and disk sizes. Measure memory during repeated updates and long-lived requests. Exercise drain with spare capacity and test application reconnection/idempotency. These are proposed acceptance checks, not tests completed by this commit.</p>
</section>

<section id="files">
<div class="section-title"><span>08 / CHANGE INVENTORY</span><h2>Every changed file.</h2></div>
<p>The complete three-dot comparison, grouped by responsibility. Click any filename to inspect the exact reviewed revision.</p>
<div class="file-controls"><label for="file-search">Filter files <input id="file-search" type="search" placeholder="e.g. runtime, tests, publication"></label><span id="file-count">20 files</span><button id="clear-filter" class="quiet">Clear</button></div>
<div class="table-wrap"><table class="files-table"><thead><tr><th>File / responsibility</th><th>Diff</th><th>Change</th></tr></thead><tbody id="file-rows">__FILE_ROWS__</tbody></table></div>
<p id="no-files" hidden>No files match this filter.</p>
</section>
<section id="platform-services">
<div class="section-title"><span>09 / DESIGN PROPOSAL — NOT IMPLEMENTED</span><h2>Make routing an optional entry point.<br>Keep the full Worker platform.</h2></div>
<article id="single-fleet-target" class="text-card">
<span class="eyebrow">CONFIRMED TARGET / ONE SHARED CELLD FLEET</span>
<h3>Several complete applications, one fleet.</h3>
<p>The intended product is one celld process on each machine, all using the same fleet bucket/prefix. Each process can host several app Workers; each app has its own deployment, bindings, public routes, background handlers, and stateful objects. One app does not need its own daemon or separate fleet. This is the architectural target; the current branch has not completed all of its lifecycle support.</p>
<div class="node-grid">
<div class="node-card"><small>CHAT APP</small><strong>chat.example.com</strong><p>Worker + assets<br>Room DOs + WebSockets<br>D1 binding + cron</p></div>
<div class="node-card"><small>LINKS APP</small><strong>links.example.com</strong><p>Worker + assets<br>Profile DOs + KV<br>Queue consumer</p></div>
<div class="node-card"><small>JOBS APP</small><strong>No public hostname</strong><p>Scheduled handler<br>Queue consumer<br>Workflow / container bindings</p></div>
</div>
<p class="diagram-caption">Example desired workloads. Jobs remain active without an HTTP route. All apps share fleet infrastructure; resource bindings determine which databases, queues, and namespaces they may intentionally share.</p>
<p><strong>Preserved fleet behavior:</strong> cells retain their single owner, durable state, alarms, replication, wake-up, peer routing, and failover. Adding another machine expands shared fleet capacity. An individual object's state is not copied into an independent writable database per app or per node. Long-lived connections retain their documented deployment and node-failure behavior.</p>
<p><strong>Required separation:</strong> HTTP routes select an app; cron schedules select an app; queue attachments select an app; resource bindings select stable resources. Each selector resolves through the appropriate effective deployment, while durable resource identity remains independent of code version. The process and administrative boundary remain shared; this does not add hostile-tenant isolation or per-app capacity guarantees.</p>
<p><strong>Acceptance example:</strong> run Chat with D1, cron and open WebSockets while Links consumes a queue and Jobs runs without a hostname. Deploy Links independently; Chat's runtime, sockets, and scheduler remain unchanged. Add and remove fleet nodes, verify recovery and documented reconnection behavior, then change hostname mappings without changing any app's available services. No feature is refused merely because another app shares the fleet.</p>
</article>
<p><strong>Recommended invariant: adding, removing, or changing a hostname must not change a Worker's supported APIs, background triggers, resource bindings, or durable identities.</strong> A Worker with no public hostname must still be able to run scheduled handlers, consume a queue, execute workflows, and serve internal bindings. This requires deployment and lifecycle refactoring; removing the current rejection checks alone would expose incorrect behavior.</p>
<div class="diagram">
<div class="diagram-top"><span class="chip">PROPOSED / ONE DEPLOYMENT MODEL</span><span>Independent entry points · shared runtime semantics</span></div>
<div class="flow">
<div class="flow-box"><small>EVENT SOURCES</small><strong>HTTP / WebSockets<br>Cron / queue delivery<br>Service calls / workflows</strong><p>Hostname selection applies to HTTP ingress only.</p></div>
<span class="arrow">→</span>
<div class="flow-box accent"><small>WORKER DISPATCH</small><strong>Stable Worker identity<br>+ selected runtime revision</strong><p>Explicit event type and lifetime.</p></div>
<span class="arrow">→</span>
<div class="flow-box"><small>COMPLETE WORKER DEPLOYMENT</small><strong>Code + bindings + lifecycle</strong><p>DOs · D1 · KV · R2 · Containers</p></div>
</div>
<p class="diagram-caption">Background events do not need a synthetic hostname, an HTTP self-call, or a router Worker. Existing APIs such as fetch(), scheduled(), queue(), and env.DB remain the application interface.</p>
</div>

<h3 class="subheading">What already works, and what needs work</h3>
<div class="table-wrap"><table><thead><tr><th>Service</th><th>Current branch</th><th>Required direction</th></tr></thead><tbody>
<tr><td>HTTP / static assets</td><td>Native host selection and versioned assets exist.</td><td>Keep host registration independent of deployment capability and runtime lifetime.</td></tr>
<tr><td>WebSockets</td><td>Native Worker/DO socket ingress exists. The integration test checks an unrelated Worker's open socket surviving an update.</td><td>Add dedicated DO socket, hibernation, updated-app drain, and cross-node failure coverage. Any service-binding socket gap remains separate work.</td></tr>
<tr><td>D1 / KV</td><td>Dedicated stable built-in runtime; persistence and cross-node access are tested.</td><td>Preserve shared resource IDs and built-in lifetime. Add cross-app binding tests and failed-update coverage.</td></tr>
<tr><td>Cron</td><td>Rejected; scheduler configuration resolves through a single .cron class and primary Worker.</td><td>Resolve a scheduler by Worker identity, reconcile every Worker's schedule, and handle schedule removal durably.</td></tr>
<tr><td>Queues</td><td>Rejected; mutable consumer attachments and an injected consumer map still follow the legacy deployment graph.</td><td>Separate broker state from app code and give consumer configuration an explicit, versioned lifecycle.</td></tr>
<tr><td>Containers</td><td>Rejected; installed specs are process-global and keyed by class.</td><td>Keep specs with the owning Worker's effective revision, retain unchanged specs, and reconcile only affected instances.</td></tr>
<tr><td>Workflows / R2 / other APIs</td><td>They are not on the new explicit rejection list; that is not complete multi-app qualification.</td><td>Audit script/resource identity and replay behavior; add independent-update tests while preserving existing compatibility limits.</td></tr>
</tbody></table></div>
<p class="sources">[[crates/celld/runtime.rs:1232|Existing D1/KV split]] [[crates/celld/main/websocket.rs:904|Native WebSockets]] [[crates/celld/runtime.rs:1137|Current feature guard]] [[crates/celld/tests/hostname_routing.rs:622|Current integration coverage]]</p>

<h3 class="subheading">1. Unify the deployment model</h3>
<p>Make a published Worker the primary unit of the platform. Give each immutable Worker deployment code, vars, bindings, asset references, cron declarations, queue-consumer declarations, workflow metadata, and container specs. A fleet snapshot pins these deployments and any shared attachment records. Its ingress map is optional; an empty host map is valid for a background-only fleet. An optional default Worker expresses legacy catch-all ingress.</p>
<p>Keep a single atomic snapshot root so a reader cannot combine one Worker's new code with an unrelated version of its consumer attachment. The existing catalog can evolve under an explicit schema version; changing the object-key name is not the architectural requirement. Project legacy pointers into the same internal model, with a default Worker, rather than maintaining separate service-capability rules based on the presence of ingress metadata.</p>
<p>Continue to reuse unchanged runtimes. A route-only publication should update lookup tables without rearming unchanged schedules, restarting storage, or changing container specs. Existing deploy commands can remain backward compatible; the semantics of --component should simply be a Worker with no public route.</p>
<p class="sources">[[crates/celld/ingress.rs:20|Current catalog shape and nonempty-host requirement]] [[crates/celld/generation.rs:139|Current primary/cohosted loader]] [[crates/celld/deploy.rs:800|Current mode-dependent publication]]</p>

<h3 class="subheading">2. Adopt a whole Worker deployment, including its lifecycle</h3>
<p>Introduce an effective serving record per Worker: immutable prefix, local runtime revision, pools, assets, bindings, and lifecycle declarations. Build and validate the candidate before replacing this record. If candidate construction fails, retain the entire old record. Cron handlers must not run old code with the new schedule; containers must not start using a rejected deployment's image.</p>
<p>Derive node-wide indexes from those effective records after selection. This is especially important here: the current runtime loop skips unchanged Workers before collecting container specs, and it collects a changed Worker's desired specs before runtime construction can fail. Simply permitting Containers would therefore risk dropping unchanged specs or installing metadata from a failed candidate. The current queue map is also injected into Worker configurations, so reusing a pool could retain stale consumer configuration.</p>
<p>Ordinary per-Worker updates remain independent. A shared-resource ownership transfer, such as moving a queue consumer between apps, needs a coordinated activation unit or explicit handoff protocol. Per-Worker fallback must not yield two effective owners or pair a new attachment with an incompatible retained consumer.</p>
<p class="sources">[[crates/celld/runtime.rs:1277|Reuse early return]] [[crates/celld/runtime.rs:1316|Container collection before runtime validation]] [[crates/celld/runtime.rs:1155|Injected queue catalog]]</p>

<h3 class="subheading">3. Make cron a first-class per-Worker event source</h3>
<p>The durable scheduler identity is already per script: <code>.cron:&lt;script&gt;</code>. The limitation is resolution: <code>cell_configs</code> has one <code>.cron</code> entry, only the primary gets cron expressions, and <code>cron_cell()</code> returns one scheduler. Replace that with Worker-aware scheduler resolution, a list of effective schedules, and target revisions that distinguish each scheduler. A class-only revision map cannot distinguish two .cron cells running different Workers.</p>
<p>Every node may idempotently reconcile the same stable scheduler cell; existing ownership CAS, alarms, wake discovery, and peer routing select the owner. The owner invokes the owning Worker's scheduled handler with that Worker's bindings. No per-node independent timer should execute the same schedule. Preserve the existing scheduler cell address to avoid creating two schedulers during migration.</p>
<p>Reconciliation must include edits and removals. Carry a comparable configuration revision or another explicit stale-update fence so a lagging node cannot restore an old schedule. Persist removal intent and clear outstanding alarms even after the last trigger disappears. Reconcile against the effective deployment and define the retry/missed-occurrence policy explicitly. One active owner does not make arbitrary external effects exactly-once; retain documented retry semantics and use idempotency where necessary.</p>
<p class="sources">[[crates/logic/cron.rs:29|Existing stable scheduler identity]] [[crates/celld/generation.rs:440|Single scheduler lookup]] [[crates/celld/main.rs:785|Existing arm and retry loop]] [[crates/celld/js/harness.js:5710|Cron execution and alarm handling]] <a class="source" href="https://developers.cloudflare.com/workers/configuration/cron-triggers/" target="_blank" rel="noopener">Cloudflare scheduled handler model ↗</a></p>

<h3 class="subheading">4. Separate queue persistence from consumer code</h3>
<p>Keep the queue's stable resource identity, broker database, alarm, leases, retries, and dead-letter state independent of a producer or consumer deployment. Give the broker a dedicated built-in runtime, extending the principle used for D1/KV. Replace configuration copied into an arbitrary app's isolate with an explicitly reconciled per-queue consumer descriptor.</p>
<p>Pin the descriptor and target Worker reference in the same fleet snapshot or an immutable attachment referenced by it. Avoid reading a mutable legacy attachment midway through an otherwise pinned snapshot. At batch admission/dispatch, select the effective consumer revision and policy together; retain that choice for the batch lifetime. Settle acknowledgements against existing durable message leases, not a hostname or whichever runtime is current when the acknowledgement arrives.</p>
<p>Consumer replacement/removal must stop new dispatch appropriately while permitting valid in-flight settlement. Preserve backlog, retry counts, pause state, and dead-letter behavior across deployments. Test conflicting consumer claims and owner failover. The desired delivery contract remains at-least-once, consistent with Cloudflare Queues; duplicates require application idempotency.</p>
<p class="sources">[[crates/celld/deploy.rs:903|Existing attachment preparation]] [[crates/celld/generation.rs:196|Mutable attachment graph reads]] [[crates/celld/js/harness.js:7990|Broker batch leases and dispatch]] <a class="source" href="https://developers.cloudflare.com/queues/reference/delivery-guarantees/" target="_blank" rel="noopener">Cloudflare delivery guarantees ↗</a></p>

<h3 class="subheading">5. Fix identity resolution without renaming users' data</h3>
<p>Use explicit identities internally: a Worker key, a user-class key that includes its owning Worker, and a shared resource key for D1/KV/Queues. Resolve binding targets before dispatch instead of relying on a bare class name. This lets chat.Counter and links.Counter coexist while intentional shared databases still resolve to the same durable resource.</p>
<p>The code already derives user Durable Object IDs from a Worker-scoped namespace key. The remaining registry and routing ambiguity is different from ID derivation. Preserve that derivation and existing durable addresses wherever possible. Changing a class label in a storage scope can still change object-store keys: use a versioned descriptor/alias migration and explicit conflict checks if a wire/storage format must change. Update peer routing, wake discovery, operator commands, and required-feature negotiation together. Do not silently mint replacement IDs for existing data.</p>
<p>Workflows already have script-scoped runtime class aliases; use that implementation as a reference, while testing workflow replay and binding resolution under independent Worker updates. Container lookup and instance accounting should use the same qualified owner/class identity and keep the relevant immutable image/spec with the runtime revision. Unchanged app updates must not affect another app's running containers.</p>
<p class="sources">[[crates/celld/js.rs:11708|Existing Worker-scoped ID derivation]] [[crates/celld/deploy.rs:107|Workflow class alias]] [[crates/celld/container.rs:331|Global container specification table]] [[crates/celld/runtime.rs:4376|Spec installation on adoption]]</p>

<h3 class="subheading">Implementation sequence and acceptance tests</h3>
<div class="table-wrap"><table><thead><tr><th>Stage</th><th>Concrete changes</th><th>Acceptance condition</th></tr></thead><tbody>
<tr><td>1 / Common foundation</td><td>Effective Worker records; optional ingress/default route; uniform registry and scoped dispatch.</td><td>Existing legacy suites pass. A service/background-only Worker needs no hostname. Route-only changes preserve Worker/storage revisions.</td></tr>
<tr><td>2 / Native cron</td><td>Per-Worker scheduler lookup and revisions; all-schedule reconciliation; removal and stale-update handling.</td><td>Two apps with the same cron on three nodes call their own handlers/bindings. Deploying one leaves the other alone. Removal, failed update, and owner death are covered.</td></tr>
<tr><td>3 / Native queues</td><td>Stable broker runtime; pinned attachment/consumer configuration; revision-aware batch dispatch and handoff.</td><td>Cross-app producer/consumer, independent updates, retries, DLQ, removal, and owner failure preserve backlog and valid acknowledgements.</td></tr>
<tr><td>4 / Containers and remaining lifecycles</td><td>Scoped specs and accounting, effective-record fallback, explicit image transition policy; workflow replay qualification.</td><td>Unchanged container specs survive unrelated deployment. Failed code cannot install a new image/spec. Old workflow state resumes under the documented policy.</td></tr>
<tr><td>5 / Full regression gate</td><td>Run the same supported service tests with default ingress, hostname ingress, and background-only entry points.</td><td>Exercise HTTP/assets, both WebSocket types, hibernation, D1/KV sharing, R2, workflows, cron, and queues across updates, rollback, and node lifecycle.</td></tr>
</tbody></table></div>
<p>Keep the current feature guards until each service's lifecycle and tests are complete, then remove the matching guards from deploy validation, dependency publication, and runtime construction. Replace them with actual requirements such as supported protocol/schema, a valid binding, or available container infrastructure. Route registration itself must never be the reason a service is refused.</p>
<p><strong>Across machines:</strong> public HTTP/WebSocket traffic is balanced externally; each scheduler, queue broker, and stateful object uses the existing single-owner fleet machinery. More nodes add shared capacity and possible owners. Every owner must resolve an event to the correct effective Worker revision, and stale nodes must not reverse lifecycle changes. Readiness and diagnostics should report per-Worker runtime plus scheduler/consumer/container status, not just HTTP health. These additions are proposed work; the five passing branch tests do not validate them.</p>
</section>
<footer><div class="brand-footer">celld <span>/ architecture review</span></div><p>Reviewed 18 September 2026 · Source snapshot <code>9e4d0de</code><br>Interactive views are explanatory models. Assessments are identified separately from implemented behavior.</p><a href="#overview">Back to top ↑</a></footer>
</main>
</body></html>'''
page = citations(page).replace("__FILE_ROWS__", "\n".join(rows)).replace("__TEST_ROWS__", test_rows)
(HERE / "public/index.html").write_text(page)
print(f"Built report: {len(page):,} bytes, {len(rows)} changed files")
