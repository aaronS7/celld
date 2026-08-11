// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Serial ownership of the celld decision state and mailbox.

#[path = "effects.rs"]
mod effects;

use super::config::ActorStartupConfig;
use crate as celld;
use crate::assets::AssetResolver;
use crate::host::{HttpResponse, RequestId, WsOut};
use crate::ownership_store::{now_ms, S3Ownership};
use crate::peer_auth::{self, PeerAuth};
use crate::runtime::RuntimeManager;
use anyhow::Context as _;
use celld_logic::{
    on_event, CasGuard, CasOutcome, Config, Effect, Event, Failure, LeaseCasOutcome,
    NodeLeaseRecord, NodeLeaseSpec, OpId, OwnerRecord, OwnershipOnEvict, Phase, RequestError,
    Route, State, StopCause, Timer, WebSocketKind, WorkerRoute,
};
use futures_util::stream::{FuturesUnordered, StreamExt};
use rand::RngCore as _;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio_util::time::{delay_queue, DelayQueue};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum TimerSlot {
    NodeLeaseRenew,
    NodeLeaseFence,
    CellAlarm(String),
    /// Keyed by operation, deliberately. Every other timer here coalesces
    /// because only its newest arming matters; a deadline is the opposite --
    /// each watches a different outstanding operation, and a shared slot
    /// would let arming one silently cancel another, leaving every activation
    /// but the most recent with nothing watching it.
    OperationDeadline(OpId),
}

impl TimerSlot {
    fn of(timer: &Timer) -> Self {
        match timer {
            Timer::NodeLeaseRenew { .. } => Self::NodeLeaseRenew,
            Timer::NodeLeaseFence { .. } => Self::NodeLeaseFence,
            Timer::CellAlarm { cell, .. } => Self::CellAlarm(cell.clone()),
            Timer::OperationDeadline { op } => Self::OperationDeadline(*op),
        }
    }
}

pub(super) struct MemoryOwnership {
    node: String,
    owners: BTreeMap<String, OwnerRecord>,
    leases: BTreeMap<String, NodeLeaseRecord>,
    next_etag: u64,
}

#[derive(Clone)]
pub(super) enum Ownership {
    Memory(Arc<Mutex<MemoryOwnership>>),
    S3(Arc<S3Ownership>),
}

impl Ownership {
    async fn read_owner(&self, cell: &str) -> Result<Option<OwnerRecord>, Failure> {
        match self {
            Self::Memory(memory) => Ok(memory.lock().await.owners.get(cell).cloned()),
            Self::S3(s3) => s3.read_owner(cell).await.map_err(|error| {
                eprintln!("celld ownership read failed: {error:#}");
                Failure::Definite
            }),
        }
    }

    async fn read_node_lease(&self, owner: &str) -> Result<Option<NodeLeaseRecord>, Failure> {
        match self {
            Self::Memory(memory) => Ok(memory.lock().await.leases.get(owner).cloned()),
            Self::S3(s3) => s3.read_node_lease(owner).await.map_err(|error| {
                eprintln!("celld node lease read failed: {error:#}");
                Failure::Definite
            }),
        }
    }

    async fn read_capacity_peers(&self) -> Result<Vec<celld_logic::CapacityPeer>, Failure> {
        match self {
            // The in-memory adapter is a single-node development mode. It has
            // no external membership enumeration to offer.
            Self::Memory(_) => Ok(Vec::new()),
            Self::S3(s3) => s3.read_capacity_peers().await.map_err(|error| {
                eprintln!("celld capacity peer read failed: {error:#}");
                Failure::Definite
            }),
        }
    }

    async fn read_self_node_lease(&self, node: &str) -> Result<Option<NodeLeaseRecord>, Failure> {
        match self {
            Self::Memory(memory) => Ok(memory.lock().await.leases.get(node).cloned()),
            Self::S3(s3) => s3.read_self_node_lease(node).await.map_err(|error| {
                eprintln!("celld self node lease read failed: {error:#}");
                Failure::Definite
            }),
        }
    }

    async fn cas_owner(
        &self,
        cell: &str,
        guard: CasGuard,
        epoch: u64,
    ) -> Result<CasOutcome, Failure> {
        match self {
            Self::Memory(memory) => {
                let mut memory = memory.lock().await;
                let allowed = match guard {
                    CasGuard::Absent => !memory.owners.contains_key(cell),
                    CasGuard::Match(expected) => memory
                        .owners
                        .get(cell)
                        .is_some_and(|owner| owner.etag == expected),
                };
                if allowed {
                    let etag = format!("e{}", memory.next_etag);
                    memory.next_etag += 1;
                    let node = memory.node.clone();
                    memory.owners.insert(
                        cell.into(),
                        OwnerRecord {
                            node: Some(node),
                            epoch,
                            etag,
                        },
                    );
                }
                Ok(if allowed {
                    CasOutcome::Applied
                } else {
                    CasOutcome::Rejected
                })
            }
            Self::S3(s3) => s3.cas_owner(cell, guard, epoch).await.map_err(|error| {
                // Any transport or 5xx failure may have happened after S3
                // committed. The core reconciles by reading the owner again.
                eprintln!("celld ownership CAS ambiguous: {error:#}");
                Failure::Ambiguous
            }),
        }
    }

    async fn release_owner(&self, cell: &str, epoch: u64) -> Result<CasOutcome, Failure> {
        match self {
            Self::Memory(memory) => {
                let mut memory = memory.lock().await;
                let node = memory.node.clone();
                let releasable = memory.owners.get(cell).is_some_and(|owner| {
                    owner.node.as_deref() == Some(node.as_str()) && owner.epoch == epoch
                });
                if releasable {
                    let etag = format!("e{}", memory.next_etag);
                    memory.next_etag += 1;
                    memory.owners.insert(
                        cell.into(),
                        OwnerRecord {
                            node: None,
                            epoch,
                            etag,
                        },
                    );
                }
                Ok(if releasable {
                    CasOutcome::Applied
                } else {
                    CasOutcome::Rejected
                })
            }
            // A release that may or may not have committed needs no
            // reconciliation: the record either still names this node, and the
            // next eviction releases it again, or it does not, and the cell is
            // already free. Either way nothing is owed.
            Self::S3(s3) => s3.release_owner(cell, epoch).await.map_err(|error| {
                eprintln!("celld ownership release failed: {error:#}");
                Failure::Definite
            }),
        }
    }

    async fn cas_node_lease(
        &self,
        guard: CasGuard,
        mut record: NodeLeaseRecord,
    ) -> Result<LeaseCasOutcome, Failure> {
        match self {
            Self::Memory(memory) => {
                let mut memory = memory.lock().await;
                let current = memory.leases.get(&record.node);
                let allowed = match guard {
                    CasGuard::Absent => current.is_none(),
                    CasGuard::Match(expected) => {
                        current.is_some_and(|lease| lease.etag == expected)
                    }
                };
                if !allowed {
                    return Ok(LeaseCasOutcome::Rejected);
                }
                let etag = format!("e{}", memory.next_etag);
                memory.next_etag += 1;
                record.etag = etag.clone();
                memory.leases.insert(record.node.clone(), record);
                Ok(LeaseCasOutcome::Applied { etag })
            }
            Self::S3(s3) => s3.cas_node_lease(guard, &record).await.map_err(|error| {
                eprintln!("celld node-lease CAS ambiguous: {error:#}");
                Failure::Ambiguous
            }),
        }
    }

    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Memory(_) => "memory",
            Self::S3(_) => "s3",
        }
    }
}

pub(super) enum Message {
    /// A periodic resource sample. The measuring is the shell's job; every
    /// decision that follows belongs to the core.
    SampleLoad,
    Request {
        cell: String,
        capacity_handoff: bool,
        reply: oneshot::Sender<Result<Routed, RequestError>>,
    },
    WorkerRequest {
        reply: oneshot::Sender<WorkerRouted>,
    },
    ActivityFinished {
        request: u64,
        // The activity drop also observes the cell's alarm. Folded in here so a
        // request's completion costs the serial core one message, not two — the
        // hot path for every routed DO call.
        cell: String,
        alarm_at_ms: Option<i64>,
        alarm_covered: bool,
    },
    /// A local request whose handler advanced its cell's committed-write
    /// position wrote: open the output gate and hold the response until durable.
    GateWrite {
        request: u64,
        position: u64,
        reply: oneshot::Sender<Result<(), RequestError>>,
    },
    /// A `webSocketMessage` finished; hand its captured outbound frames to the
    /// cell's output gate. `write_position` present means the handler wrote, so
    /// the frames are held behind that write until it is durable; absent means
    /// flush them (behind any earlier still-pending write, else immediately).
    WsOutput {
        request: u64,
        scope: String,
        frames: Vec<(u64, WsOut)>,
        write_position: Option<u64>,
        reply: oneshot::Sender<()>,
    },
    WebSocketOpened {
        cell: String,
        websocket: u64,
        kind: WebSocketKind,
        reply: oneshot::Sender<bool>,
    },
    WebSocketClosed {
        cell: String,
        websocket: u64,
    },
    AlarmObserved {
        cell: String,
        at_ms: Option<i64>,
        covered: bool,
    },
    WakeHint {
        cell: String,
    },
    Evict {
        cell: String,
        reply: oneshot::Sender<()>,
    },
    InvalidateRemote {
        cell: String,
        node: String,
        epoch: u64,
        reply: oneshot::Sender<()>,
    },
    Snapshot {
        reply: oneshot::Sender<String>,
    },
    Health {
        reply: oneshot::Sender<bool>,
    },
    Presence {
        reply: oneshot::Sender<celld_logic::PresenceSnapshot>,
    },
}

pub(super) struct Routed {
    pub(super) request: u64,
    pub(super) route: Route,
}

// Read only by the orphaned `worker_route`; removed with the landing-cell
// machinery in the DO-dispatch refactor ([[designs/do-fast-path]]).
#[allow(dead_code)]
pub(super) struct WorkerRouted {
    pub(super) request: u64,
    pub(super) route: Option<WorkerRoute>,
}

/// Cancels a Worker request when Hyper drops the ingress future before the
/// response is published. The isolate observes this through its existing
/// event-loop poll, so cancellation adds no task to the request path.
struct IngressAbortGuard(Option<RequestId>);

impl IngressAbortGuard {
    fn new(request: RequestId) -> Self {
        Self(Some(request))
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for IngressAbortGuard {
    fn drop(&mut self) {
        if let Some(request) = self.0 {
            celld::js::abort_request(request);
        }
    }
}

pub(super) struct ActivityGuard {
    tx: mpsc::UnboundedSender<Message>,
    request: u64,
    runtime: Option<RuntimeManager>,
    cell: String,
}

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        let at_ms = self
            .runtime
            .as_ref()
            .and_then(|runtime| runtime.alarm(&self.cell));
        let covered = self
            .runtime
            .as_ref()
            .is_some_and(|runtime| runtime.alarm_covered(&self.cell, at_ms));
        let _ = self.tx.send(Message::ActivityFinished {
            request: self.request,
            cell: self.cell.clone(),
            alarm_at_ms: at_ms,
            alarm_covered: covered,
        });
    }
}

#[derive(Clone, Copy)]
enum RouteStage {
    OwnershipRead,
    NodeLeaseLookup,
    OwnershipAcquire,
    Restore,
    IsolateStartup,
    RegistryInsert,
}

struct EffectTiming {
    cell: String,
    stage: RouteStage,
    elapsed_us: u64,
}

struct CompletedEffect {
    event: Event,
    timing: Option<EffectTiming>,
}

impl CompletedEffect {
    fn plain(event: Event) -> Self {
        Self {
            event,
            timing: None,
        }
    }

    fn timed(event: Event, cell: String, stage: RouteStage, started: Instant) -> Self {
        Self {
            event,
            timing: Some(EffectTiming {
                cell,
                stage,
                elapsed_us: started.elapsed().as_micros() as u64,
            }),
        }
    }
}

struct CellRouteTiming {
    started: Instant,
    activation_started: bool,
    capacity_wait_started: Option<Instant>,
    latch_wait_us: u64,
    ownership_read_us: u64,
    node_lease_lookup_us: u64,
    capacity_lookup_us: u64,
    capacity_wait_us: u64,
    activation_slot_wait_us: u64,
    lease_permit_us: u64,
    ownership_acquire_us: u64,
    replica_discovery_us: u64,
    restore_us: u64,
    isolate_startup_us: u64,
    registry_insert_us: u64,
    fresh: Option<bool>,
}

impl CellRouteTiming {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            activation_started: false,
            capacity_wait_started: None,
            latch_wait_us: 0,
            ownership_read_us: 0,
            node_lease_lookup_us: 0,
            capacity_lookup_us: 0,
            capacity_wait_us: 0,
            activation_slot_wait_us: 0,
            lease_permit_us: 0,
            ownership_acquire_us: 0,
            replica_discovery_us: 0,
            restore_us: 0,
            isolate_startup_us: 0,
            registry_insert_us: 0,
            fresh: None,
        }
    }

    fn effect_started(&mut self) {
        if !self.activation_started {
            self.activation_started = true;
            self.activation_slot_wait_us = self.started.elapsed().as_micros() as u64;
        }
        if let Some(started) = self.capacity_wait_started.take() {
            self.capacity_wait_us = self
                .capacity_wait_us
                .saturating_add(started.elapsed().as_micros() as u64);
        }
    }

    fn record(&mut self, stage: RouteStage, elapsed_us: u64) {
        let field = match stage {
            RouteStage::OwnershipRead => &mut self.ownership_read_us,
            RouteStage::NodeLeaseLookup => &mut self.node_lease_lookup_us,
            RouteStage::OwnershipAcquire => &mut self.ownership_acquire_us,
            RouteStage::Restore => &mut self.restore_us,
            RouteStage::IsolateStartup => &mut self.isolate_startup_us,
            RouteStage::RegistryInsert => &mut self.registry_insert_us,
        };
        *field = field.saturating_add(elapsed_us);
    }
}

type EffectFuture = Pin<Box<dyn Future<Output = CompletedEffect> + Send>>;
pub(super) type ConnectionFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
pub(super) type DoCallFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
pub(super) type AssetCallFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
pub(super) type WebSocketFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
pub(super) type CachePruneFuture = Pin<
    Box<dyn Future<Output = (u64, Result<(usize, usize, u64), tokio::task::JoinError>)> + Send>,
>;

#[derive(Clone)]
pub(super) struct AppHandle {
    pub(super) tx: mpsc::UnboundedSender<Message>,
    pub(super) runtime: Option<RuntimeManager>,
    pub(super) assets: Arc<HashMap<String, AssetResolver>>,
    pub(super) asset_script: Option<Arc<str>>,
    pub(super) peer_http: reqwest::Client,
    pub(super) peer_auth: Arc<PeerAuth>,
    pub(super) advertise: String,
    pub(super) websockets: mpsc::UnboundedSender<WebSocketFuture>,
    /// Whether the RPO=0 output gate is armed: hold a local write's response
    /// until its cell is proven durable. On by default; set `CELLD_OUTPUT_GATE=0`
    /// to acknowledge writes without proving them durable. The core and its DST
    /// are unconditional.
    pub(super) output_gate: bool,
    /// Concurrent outbound WebSockets one cell may hold, for the refusal
    /// message; the core enforces it.
    pub(super) max_outbound_websockets: usize,
    pub(super) queue_health: Option<celld::queue::QueueHealth>,
}

impl AppHandle {
    pub(super) async fn request(&self, cell: String) -> Result<Routed, RequestError> {
        self.request_with_mode(cell, false).await
    }

    pub(super) async fn capacity_request(&self, cell: String) -> Result<Routed, RequestError> {
        self.request_with_mode(cell, true).await
    }

    pub(super) async fn request_with_mode(
        &self,
        cell: String,
        capacity_handoff: bool,
    ) -> Result<Routed, RequestError> {
        let (reply, receive) = oneshot::channel();
        if self
            .tx
            .send(Message::Request {
                cell,
                capacity_handoff,
                reply,
            })
            .is_err()
        {
            return Err(RequestError::NodeFenced);
        }
        receive.await.unwrap_or(Err(RequestError::NodeFenced))
    }

    // Orphaned by the always-pool Worker entry below. The whole landing-cell
    // machinery (this, `Message::WorkerRequest`, `WorkerRouted`,
    // `fetch_worker_on_cell`, `CellJob::WorkerFetch`, the logic `worker_request`,
    // and the inline co-hosted-write gate) is removed together in the DO-dispatch
    // refactor ([[designs/do-fast-path]]) so the RPO=0 co-hosted path is reworked
    // coherently rather than unpicked here.
    #[allow(dead_code)]
    pub(super) async fn worker_route(&self) -> anyhow::Result<WorkerRouted> {
        let (reply, receive) = oneshot::channel();
        self.tx
            .send(Message::WorkerRequest { reply })
            .map_err(|_| anyhow::anyhow!("core stopped before Worker routing"))?;
        receive
            .await
            .context("core stopped while routing Worker request")
    }

    pub(super) async fn fetch_worker(
        &self,
        url: String,
        method: String,
        body: Vec<u8>,
        headers: Vec<(String, String)>,
    ) -> anyhow::Result<HttpResponse> {
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Worker runtime unavailable"))?;
        let js_request = celld::js::next_request_id();
        // The Worker entry is stateless — run it in the pool, always. Routing it
        // to a "landing cell" existed only to make an `env.NS.get(id)` call
        // resolve inline; but a cell runs one fetch at a time, so under any real
        // concurrency the entry can't be on the cell it calls, and the routing
        // round-trip is paid for nothing — on top of the DO call's own routing.
        // A DO call reaches its owning cell (with fencing and the output gate) on
        // the host path, so one routing round-trip per request, never two.
        let mut abort = IngressAbortGuard::new(js_request);
        let result = runtime
            .fetch_worker_pool(url, method, body, headers, js_request)
            .await;
        abort.disarm();
        result
    }

    pub(super) fn activity(&self, request: u64, cell: String) -> ActivityGuard {
        ActivityGuard {
            tx: self.tx.clone(),
            request,
            runtime: self.runtime.clone(),
            cell,
        }
    }

    /// The output gate. The caller invokes this only for a request whose
    /// handler advanced the cell's committed position, so the response is held
    /// until the core proves the cell durable; `Ok(())` releases it, `Err`
    /// fails it. Called before the activity guard drops, so the request stays
    /// pinned across the wait.
    pub(super) async fn gate_write(&self, request: u64, position: u64) -> Result<(), RequestError> {
        let (reply, receive) = oneshot::channel();
        if self
            .tx
            .send(Message::GateWrite {
                request,
                position,
                reply,
            })
            .is_err()
        {
            return Err(RequestError::NodeFenced);
        }
        receive.await.unwrap_or(Err(RequestError::NodeFenced))
    }

    /// Hand a finished `webSocketMessage`'s frames to the cell's output gate.
    /// Awaited so the request stays pinned until the actor has registered the
    /// gate (the core reads the still-active request when it opens); frames flush
    /// or fail asynchronously as durability resolves, not here.
    pub(super) async fn ws_output(
        &self,
        request: u64,
        scope: String,
        frames: Vec<(u64, WsOut)>,
        write_position: Option<u64>,
    ) {
        let (reply, receive) = oneshot::channel();
        if self
            .tx
            .send(Message::WsOutput {
                request,
                scope,
                frames,
                write_position,
                reply,
            })
            .is_ok()
        {
            let _ = receive.await;
        }
    }

    pub(super) async fn websocket_opened(
        &self,
        cell: String,
        websocket: u64,
        kind: WebSocketKind,
    ) -> anyhow::Result<()> {
        let (reply, receive) = oneshot::channel();
        self.tx
            .send(Message::WebSocketOpened {
                cell,
                websocket,
                kind,
                reply,
            })
            .map_err(|_| anyhow::anyhow!("core stopped before WebSocket opened"))?;
        let held = receive
            .await
            .context("core stopped while opening WebSocket")?;
        anyhow::ensure!(
            held,
            "outbound WebSocket refused: a cell may hold at most {}, and a node \
             may pin at most {}% of its residency ceiling",
            self.max_outbound_websockets,
            celld_logic::pressure::MAX_OUTBOUND_PIN_PERCENT,
        );
        Ok(())
    }

    pub(super) fn websocket_closed(&self, cell: String, websocket: u64) {
        let _ = self.tx.send(Message::WebSocketClosed { cell, websocket });
    }

    pub(super) async fn evict(&self, cell: String) {
        let (reply, receive) = oneshot::channel();
        if self.tx.send(Message::Evict { cell, reply }).is_ok() {
            let _ = receive.await;
        }
    }

    pub(super) async fn invalidate_remote(&self, cell: String, node: String, epoch: u64) {
        let (reply, receive) = oneshot::channel();
        if self
            .tx
            .send(Message::InvalidateRemote {
                cell,
                node,
                epoch,
                reply,
            })
            .is_ok()
        {
            let _ = receive.await;
        }
    }

    pub(super) async fn snapshot(&self) -> String {
        let (reply, receive) = oneshot::channel();
        if self.tx.send(Message::Snapshot { reply }).is_err() {
            return "{\"error\":\"actor_stopped\"}".into();
        }
        receive
            .await
            .unwrap_or_else(|_| "{\"error\":\"actor_stopped\"}".into())
    }

    pub(super) async fn healthy(&self) -> bool {
        if self
            .queue_health
            .as_ref()
            .is_some_and(|health| !health.healthy())
        {
            return false;
        }
        let (reply, receive) = oneshot::channel();
        if self.tx.send(Message::Health { reply }).is_err() {
            return false;
        }
        receive.await.unwrap_or(false)
    }

    pub(super) async fn live(&self) -> bool {
        if self
            .queue_health
            .as_ref()
            .is_some_and(|health| !health.live())
        {
            return false;
        }
        self.core_healthy().await
    }

    pub(super) async fn core_healthy(&self) -> bool {
        let (reply, receive) = oneshot::channel();
        if self.tx.send(Message::Health { reply }).is_err() {
            return false;
        }
        receive.await.unwrap_or(false)
    }

    pub(super) async fn queue_status(&self) -> String {
        match &self.queue_health {
            Some(health) => health
                .json_with_runtime(self.runtime.as_ref())
                .await
                .to_string(),
            None => "{\"ok\":true,\"live\":true,\"ready\":true,\"queues\":null}".to_string(),
        }
    }

    pub(super) async fn queue_metrics(&self) -> String {
        match &self.queue_health {
            Some(health) => health.openmetrics_with_runtime(self.runtime.as_ref()).await,
            None => String::new(),
        }
    }

    pub(super) async fn presence(&self) -> Option<celld_logic::PresenceSnapshot> {
        let (reply, receive) = oneshot::channel();
        self.tx.send(Message::Presence { reply }).ok()?;
        receive.await.ok()
    }
}

/// One cell's WebSocket output gate: an ordered queue of write barriers.
#[derive(Default)]
struct WsGate {
    barriers: VecDeque<WsBarrier>,
}

/// A gated write and the outbound frames held behind it. `settled` is `None`
/// while the write's durability is unproven, `Some(true)` once proven (its
/// frames may flush when it reaches the front), `Some(false)` on failure (the
/// gate breaks). Frames from later non-writing messages accrete onto the
/// newest barrier's `frames`, so they never overtake the write they trail.
struct WsBarrier {
    request: u64,
    settled: Option<bool>,
    frames: Vec<(u64, WsOut)>,
}

pub(super) struct Actor {
    state: State,
    pub(super) ownership: Ownership,
    runtime: Option<RuntimeManager>,
    region: String,
    pending: BTreeMap<u64, oneshot::Sender<Result<Routed, RequestError>>>,
    request_cells: BTreeMap<u64, String>,
    route_timings: BTreeMap<String, CellRouteTiming>,
    pending_workers: BTreeMap<u64, oneshot::Sender<WorkerRouted>>,
    eviction_waiters: BTreeMap<String, Vec<oneshot::Sender<()>>>,
    durability_waiters: BTreeMap<u64, (String, Vec<oneshot::Sender<()>>)>,
    eviction_stops: BTreeMap<u64, Vec<oneshot::Sender<()>>>,
    /// Local write responses held open by the output gate, keyed by request,
    /// released when the core emits `ReleaseResponse`.
    gated_responses: BTreeMap<u64, oneshot::Sender<Result<(), RequestError>>>,
    /// Per-cell WebSocket output gate: a FIFO of write barriers, each holding
    /// the outbound frames produced up to it. The front drains in write order as
    /// durability proves, so no client ever sees a frame that trails an
    /// unproven write (the Cloudflare per-object output gate).
    ws_gates: BTreeMap<String, WsGate>,
    /// Gated `webSocketMessage` requests, mapping each to its cell so a
    /// `ReleaseResponse` routes to the WebSocket gate rather than an HTTP reply.
    ws_gated: BTreeMap<u64, String>,
    published: BTreeSet<String>,
    next_request: u64,
    fail_publish_once: bool,
    publishes: u64,
    stops: u64,
    pub(super) lease_spec: NodeLeaseSpec,
    /// Whether to re-check every core invariant after every event.
    ///
    /// The check is a full scan of the cell table, so its cost grows with
    /// residency: roughly 800us per event at ten thousand resident cells,
    /// which would cap a busy node at about a thousand events a second in
    /// assertion code alone. It is a model-checking assertion, and the place
    /// it earns its keep is simulation, which can afford to run it after
    /// every event over far more schedules than production will ever see.
    /// Debug builds keep it; release builds opt in with CELLD_VALIDATE=1.
    validate_invariants: bool,
    /// Carries the previous CPU tick reading; a rate needs two samples.
    load_sampler: ProcessLoadSampler,
    /// The counters peers rank this node by, when there is a bucket to
    /// publish them to.
    live_load: Option<Arc<celld::ownership_store::LiveLoad>>,
    started_at: Instant,
    fence: mpsc::UnboundedSender<i32>,
    timers: DelayQueue<Timer>,
    timer_keys: BTreeMap<TimerSlot, delay_queue::Key>,
}

pub(super) struct AdmissionLimits {
    pub(super) resident: usize,
    pub(super) activations: usize,
    pub(super) hibernations: usize,
}

pub(super) struct ActorIdentity {
    pub(super) node: String,
    pub(super) advertise: String,
    pub(super) region: String,
    pub(super) managed: bool,
}

impl Actor {
    pub(super) async fn new(
        config: &ActorStartupConfig,
        limits: AdmissionLimits,
        fail_publish_once: bool,
        fence: mpsc::UnboundedSender<i32>,
        runtime: Option<RuntimeManager>,
        ownership: Option<Ownership>,
        identity: ActorIdentity,
    ) -> anyhow::Result<Self> {
        let ActorIdentity {
            node,
            advertise,
            region,
            managed,
        } = identity;
        let ownership = if let Some(ownership) = ownership {
            ownership
        } else {
            Ownership::Memory(Arc::new(Mutex::new(MemoryOwnership {
                node: node.clone(),
                owners: BTreeMap::new(),
                leases: BTreeMap::new(),
                next_etag: 1,
            })))
        };
        let live_load = match &ownership {
            Ownership::S3(s3) => Some(s3.live()),
            Ownership::Memory(_) => None,
        };
        let process_generation = match &ownership {
            Ownership::S3(s3) => s3
                .process_generation()
                .map(str::to_owned)
                .unwrap_or_else(random_process_generation),
            Ownership::Memory(_) => random_process_generation(),
        };
        let lease_spec = NodeLeaseSpec {
            addr: advertise,
            peer_protocol: peer_auth::PROTOCOL_VERSION,
            generation: config.test_generation.clone().unwrap_or(process_generation),
            ttl_ms: config.ttl_ms,
            mode: config.lease_mode,
            linger_ms: config.lease_linger_ms(managed),
        };
        Ok(Self {
            state: State::new(
                node,
                Config {
                    max_resident: limits.resident,
                    max_activations: limits.activations,
                    max_hibernations: limits.hibernations,
                    alarm_resident_ms: config.alarm_resident_ms,
                    require_node_lease: true,
                    peer_protocol: celld::peer_auth::PROTOCOL_VERSION,
                    operation_deadline_ms: Some(config.operation_deadline_ms),
                    idle_evict_ms: config.idle_evict_ms,
                    pressure: config.pressure,
                    max_outbound_websockets: config.max_outbound_websockets,
                    ownership_on_evict: match &ownership {
                        // Releasing a cell says "any node may take this
                        // one", which is only true if some other node could
                        // restore it. Without a bucket the sole copy is this
                        // node's disk, keyed to an epoch a re-acquire will
                        // step past, so releasing would lose the cell.
                        Ownership::Memory(_) => OwnershipOnEvict::Sticky,
                        Ownership::S3(_) => config.ownership_on_evict,
                    },
                },
            ),
            ownership,
            runtime,
            region,
            pending: BTreeMap::new(),
            request_cells: BTreeMap::new(),
            route_timings: BTreeMap::new(),
            pending_workers: BTreeMap::new(),
            eviction_waiters: BTreeMap::new(),
            durability_waiters: BTreeMap::new(),
            gated_responses: BTreeMap::new(),
            ws_gates: BTreeMap::new(),
            ws_gated: BTreeMap::new(),
            eviction_stops: BTreeMap::new(),
            published: BTreeSet::new(),
            next_request: 1,
            fail_publish_once,
            publishes: 0,
            stops: 0,
            lease_spec,
            live_load,
            load_sampler: ProcessLoadSampler::default(),
            validate_invariants: config.validate_invariants,
            started_at: Instant::now(),
            fence,
            timers: DelayQueue::new(),
            timer_keys: BTreeMap::new(),
        })
    }

    pub(super) async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Message>) {
        let mut in_flight = FuturesUnordered::new();
        self.drive(
            Event::StartNodeLease {
                now_ms: now_ms(),
                spec: self.lease_spec.clone(),
            },
            &mut in_flight,
        );
        loop {
            tokio::select! {
                message = rx.recv() => {
                    let Some(message) = message else {
                        break;
                    };
                    self.handle_message(message, &mut in_flight);
                }
                Some(completed) = in_flight.next(), if !in_flight.is_empty() => {
                    if let Some(timing) = completed.timing {
                        self.record_effect_timing(timing);
                    }
                    self.drive(completed.event, &mut in_flight);
                }
                Some(expired) = self.timers.next(), if !self.timers.is_empty() => {
                    let timer = expired.into_inner();
                    self.timer_keys.remove(&TimerSlot::of(&timer));
                    self.drive(Event::TimerFired {
                        timer,
                        now_ms: now_ms(),
                        now_mono_ms: self.started_at.elapsed().as_millis() as u64,
                    }, &mut in_flight);
                }
            }
        }
    }

    fn schedule_timer(&mut self, timer: Timer, at_mono_ms: u64) {
        let slot = TimerSlot::of(&timer);
        let displaced = self.timer_keys.remove(&slot);
        // Displacing is the point for the coalescing slots and a bug for the
        // per-operation ones: two live deadlines sharing a slot means one
        // operation is no longer watched, which is invisible until something
        // hangs forever in production.
        debug_assert!(
            displaced.is_none() || !matches!(slot, TimerSlot::OperationDeadline(_)),
            "an operation deadline displaced another: {slot:?}"
        );
        if let Some(key) = displaced {
            self.timers.remove(&key);
        }
        let delay = std::time::Duration::from_millis(
            at_mono_ms.saturating_sub(self.started_at.elapsed().as_millis() as u64),
        );
        let key = self.timers.insert(timer, delay);
        self.timer_keys.insert(slot, key);
    }

    fn handle_message(&mut self, message: Message, in_flight: &mut FuturesUnordered<EffectFuture>) {
        match message {
            Message::Request {
                cell,
                capacity_handoff,
                reply,
            } => {
                let retired_durability = match self.state.phase(&cell) {
                    Some(Phase::EnsuringDurability { op, .. }) => Some(*op),
                    _ => None,
                };
                let request = self.next_request;
                self.next_request += 1;
                self.pending.insert(request, reply);
                self.begin_route_if_cold(&cell);
                self.request_cells.insert(request, cell.clone());
                self.drive(
                    if capacity_handoff {
                        Event::CapacityRequestAt {
                            request,
                            cell,
                            now_ms: now_ms(),
                            now_mono_ms: self.started_at.elapsed().as_millis() as u64,
                        }
                    } else {
                        Event::RequestAt {
                            request,
                            cell,
                            now_ms: now_ms(),
                            now_mono_ms: self.started_at.elapsed().as_millis() as u64,
                        }
                    },
                    in_flight,
                );
                if let Some(op) = retired_durability {
                    if let Some((_, waiters)) = self.durability_waiters.remove(&op) {
                        for waiter in waiters {
                            let _ = waiter.send(());
                        }
                    }
                }
            }
            Message::WorkerRequest { reply } => {
                let request = self.next_request;
                self.next_request += 1;
                self.pending_workers.insert(request, reply);
                self.drive(Event::WorkerRequest { request }, in_flight);
            }
            Message::SampleLoad => {
                let load = celld_logic::pressure::Load {
                    resident_cells: self.state.occupied(),
                    rss_bytes: resident_memory_bytes(),
                    cpu_percent_x100: self.load_sampler.sample_cpu_percent_x100(),
                };
                let cpu = load.cpu_percent_x100;
                let now_mono_ms = self.started_at.elapsed().as_millis() as u64;
                self.drive(Event::LoadSampled { load, now_mono_ms }, in_flight);
                // Republish what peers rank this node by. The same numbers the
                // latch just saw: a node that reports last tick's residency
                // attracts work it has already refused.
                if let Some(live) = &self.live_load {
                    live.resident_cells
                        .store(self.state.occupied(), Ordering::Relaxed);
                    live.host_websockets
                        .store(self.state.host_websockets(), Ordering::Relaxed);
                    live.pressured
                        .store(self.state.shedding(), Ordering::Relaxed);
                    live.cpu_percent_x100.store(cpu, Ordering::Relaxed);
                }
            }
            Message::GateWrite {
                request,
                position,
                reply,
            } => {
                // The dispatch path only asks to gate a request whose handler
                // advanced the cell's committed position, so this is always a
                // write: hold the response until the core proves it durable.
                self.gated_responses.insert(request, reply);
                self.drive(Event::Wrote { request, position }, in_flight);
            }
            Message::WsOutput {
                request,
                scope,
                frames,
                write_position,
                reply,
            } => {
                match write_position {
                    // The handler wrote: open a barrier holding these frames and
                    // gate on durability. A later `ReleaseResponse` settles it.
                    Some(position) => {
                        self.ws_gates
                            .entry(scope.clone())
                            .or_default()
                            .barriers
                            .push_back(WsBarrier {
                                request,
                                settled: None,
                                frames,
                            });
                        self.ws_gated.insert(request, scope);
                        self.drive(Event::Wrote { request, position }, in_flight);
                    }
                    // No write: trail the newest pending write if one is open,
                    // else the gate is open — flush now.
                    None => match self.ws_gates.get_mut(&scope) {
                        Some(gate) if !gate.barriers.is_empty() => {
                            gate.barriers.back_mut().unwrap().frames.extend(frames);
                        }
                        _ => celld::js::ws_emit_batch(frames),
                    },
                }
                let _ = reply.send(());
            }
            Message::ActivityFinished {
                request,
                cell,
                alarm_at_ms,
                alarm_covered,
            } => {
                // Folded from the old AlarmObserved-then-ActivityFinished pair the
                // activity drop sent: observe the alarm and release any retired
                // durability waiters, then finish the activity — same events, same
                // order, one message instead of two.
                let retired_durability = match self.state.phase(&cell) {
                    Some(Phase::EnsuringDurability { op, .. }) => Some(*op),
                    _ => None,
                };
                self.drive(
                    Event::AlarmObserved {
                        cell,
                        at_ms: alarm_at_ms,
                        covered: alarm_covered,
                        now_ms: now_ms(),
                        now_mono_ms: self.started_at.elapsed().as_millis() as u64,
                    },
                    in_flight,
                );
                if let Some(op) = retired_durability {
                    if let Some((_, waiters)) = self.durability_waiters.remove(&op) {
                        for waiter in waiters {
                            let _ = waiter.send(());
                        }
                    }
                }
                self.drive(Event::ActivityFinished { request }, in_flight);
            }
            Message::WebSocketOpened {
                cell,
                websocket,
                kind,
                reply,
            } => {
                self.drive(
                    Event::WebSocketOpened {
                        cell: cell.clone(),
                        websocket,
                        kind,
                    },
                    in_flight,
                );
                // The core may decline to hold the transport. Say so, rather
                // than acknowledging an open and closing the socket a moment
                // later: an application that hit a ceiling deserves to be
                // told which one, not left watching a socket disappear.
                // Only an outbound socket can be declined, and only for a
                // cell the core knows: an inbound transport is never refused,
                // and reporting one as refused fails opens that succeeded.
                let refused = kind == WebSocketKind::Outbound
                    && !self.state.holds_websocket(&cell, websocket);
                let _ = reply.send(!refused);
            }
            Message::WebSocketClosed { cell, websocket } => {
                self.drive(Event::WebSocketClosed { cell, websocket }, in_flight);
            }
            Message::AlarmObserved {
                cell,
                at_ms,
                covered,
            } => {
                let retired_durability = match self.state.phase(&cell) {
                    Some(Phase::EnsuringDurability { op, .. }) => Some(*op),
                    _ => None,
                };
                self.drive(
                    Event::AlarmObserved {
                        cell,
                        at_ms,
                        covered,
                        now_ms: now_ms(),
                        now_mono_ms: self.started_at.elapsed().as_millis() as u64,
                    },
                    in_flight,
                );
                if let Some(op) = retired_durability {
                    if let Some((_, waiters)) = self.durability_waiters.remove(&op) {
                        for waiter in waiters {
                            let _ = waiter.send(());
                        }
                    }
                }
            }
            Message::WakeHint { cell } => {
                self.drive(
                    Event::WakeHintAt {
                        cell,
                        now_ms: now_ms(),
                        now_mono_ms: self.started_at.elapsed().as_millis() as u64,
                    },
                    in_flight,
                );
            }
            Message::Evict { cell, reply } if self.state.is_active(&cell) => {
                let _ = reply.send(());
            }
            Message::Evict { cell, reply } => match self.state.phase(&cell) {
                Some(Phase::Resident { .. }) => {
                    self.eviction_waiters
                        .entry(cell.clone())
                        .or_default()
                        .push(reply);
                    self.drive(Event::Evict { cell }, in_flight);
                }
                Some(Phase::EnsuringDurability { op, .. }) => {
                    self.durability_waiters
                        .entry(*op)
                        .or_insert_with(|| (cell, Vec::new()))
                        .1
                        .push(reply);
                }
                Some(Phase::Cleaning {
                    op,
                    cause: StopCause::Evict { .. },
                    ..
                }) => {
                    self.eviction_stops.entry(*op).or_default().push(reply);
                }
                _ => {
                    let _ = reply.send(());
                }
            },
            Message::InvalidateRemote {
                cell,
                node,
                epoch,
                reply,
            } => {
                self.drive(Event::InvalidateRemote { cell, node, epoch }, in_flight);
                let _ = reply.send(());
            }
            Message::Snapshot { reply } => {
                let _ = reply.send(self.state_json());
            }
            Message::Health { reply } => {
                let _ = reply.send(self.state.ready_to_serve());
            }
            Message::Presence { reply } => {
                let _ = reply.send(self.state.presence_snapshot());
            }
        }
    }

    /// Settle a gated `webSocketMessage`'s durability. On success mark its
    /// barrier durable and flush the durable prefix in write order; on failure
    /// break the whole cell gate — drop every held frame and reset its sockets,
    /// since an unproven write must never leave an acknowledged trace.
    fn ws_release(&mut self, request: u64, ok: bool) {
        let Some(scope) = self.ws_gated.remove(&request) else {
            return;
        };
        let mut flush = Vec::new();
        let broke = {
            let Some(gate) = self.ws_gates.get_mut(&scope) else {
                return;
            };
            if let Some(barrier) = gate.barriers.iter_mut().find(|b| b.request == request) {
                barrier.settled = Some(ok);
            }
            if gate.barriers.iter().any(|b| b.settled == Some(false)) {
                true
            } else {
                while gate
                    .barriers
                    .front()
                    .is_some_and(|b| b.settled == Some(true))
                {
                    flush.push(gate.barriers.pop_front().unwrap().frames);
                }
                false
            }
        };
        if broke {
            self.ws_gates.remove(&scope);
            self.ws_gated.retain(|_, s| *s != scope);
            celld::js::ws_close_scope(&scope, 1011, "durability unproven");
            return;
        }
        for frames in flush {
            celld::js::ws_emit_batch(frames);
        }
        if self
            .ws_gates
            .get(&scope)
            .is_some_and(|g| g.barriers.is_empty())
        {
            self.ws_gates.remove(&scope);
        }
    }

    fn drive(&mut self, first: Event, in_flight: &mut FuturesUnordered<EffectFuture>) {
        let mut events = VecDeque::from([first]);
        while let Some(event) = events.pop_front() {
            let durability = match &event {
                Event::DurabilityChecked { op, .. } => Some(*op),
                // A deadline resolves the same operation the proof would
                // have, so it has to release the same waiters. Without this
                // the core abandons the eviction and the caller that asked
                // for it stays blocked on a proof that is no longer coming.
                Event::TimerFired {
                    timer: Timer::OperationDeadline { op },
                    ..
                } => Some(*op),
                _ => None,
            };
            let stopped = match &event {
                Event::RuntimeStopped { op } => Some(*op),
                _ => None,
            };
            let effects = on_event(&mut self.state, event);
            if let Some(op) = durability {
                if let Some((_, waiters)) = self.durability_waiters.remove(&op) {
                    let stop = effects.iter().find_map(|effect| match effect {
                        Effect::StopRuntime {
                            op,
                            cause: StopCause::Evict { .. },
                            ..
                        } => Some(*op),
                        _ => None,
                    });
                    if let Some(stop) = stop {
                        self.eviction_stops.entry(stop).or_default().extend(waiters);
                    } else {
                        for waiter in waiters {
                            let _ = waiter.send(());
                        }
                    }
                }
            }
            for effect in effects {
                self.execute(effect, &mut events, in_flight);
            }
            for (cell, timing) in &mut self.route_timings {
                if matches!(self.state.phase(cell), Some(Phase::WaitingCapacity)) {
                    timing
                        .capacity_wait_started
                        .get_or_insert_with(Instant::now);
                }
            }
            if let Some(op) = stopped {
                if let Some(waiters) = self.eviction_stops.remove(&op) {
                    for waiter in waiters {
                        let _ = waiter.send(());
                    }
                }
            }
            if self.validate_invariants {
                self.state.validate().expect("celld core invariant");
            }
        }
    }

    fn state_json(&self) -> String {
        let residents = self
            .state
            .residents()
            .into_iter()
            .map(|cell| format!("{cell:?}"))
            .collect::<Vec<_>>()
            .join(",");
        let published = self
            .published
            .iter()
            .map(|cell| format!("{cell:?}"))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "{{\"ownership\":{:?},\"occupied\":{},\"shedding\":{},\"residents\":[{}],\"published\":[{}],\"publishes\":{},\"stops\":{}}}",
            self.ownership.name(),
            self.state.occupied(),
            self.state
                .shed_reason()
                .map_or_else(|| "null".to_string(), |reason| format!("{reason:?}")),
            residents,
            published,
            self.publishes,
            self.stops
        )
    }

    fn begin_route_if_cold(&mut self, cell: &str) {
        if !matches!(
            self.state.phase(cell),
            Some(Phase::Resident { .. } | Phase::EnsuringDurability { .. } | Phase::Remote { .. })
        ) {
            self.route_timings
                .entry(cell.to_string())
                .or_insert_with(CellRouteTiming::new);
        }
    }

    fn route_effect_started(&mut self, cell: &str) {
        if let Some(timing) = self.route_timings.get_mut(cell) {
            timing.effect_started();
        }
    }

    fn record_effect_timing(&mut self, completed: EffectTiming) {
        if let Some(timing) = self.route_timings.get_mut(&completed.cell) {
            timing.record(completed.stage, completed.elapsed_us);
        }
    }

    fn finish_route(
        &mut self,
        cell: &str,
        outcome: &str,
        failure_phase: &str,
        owner: Option<(&str, u64)>,
    ) {
        let Some(mut timing) = self.route_timings.remove(cell) else {
            return;
        };
        if let Some(started) = timing.capacity_wait_started.take() {
            timing.capacity_wait_us = timing
                .capacity_wait_us
                .saturating_add(started.elapsed().as_micros() as u64);
        }
        let (owner_node, epoch) = owner.unwrap_or(("", 0));
        tracing::debug!(
            target: "timing",
            event = "cell_route_timing",
            outcome,
            failure_phase,
            scope = %cell,
            node = %self.state.node(),
            region = %self.region,
            runtime_version = env!("CARGO_PKG_VERSION"),
            owner_node,
            epoch,
            fresh = timing.fresh.unwrap_or(false),
            total_us = timing.started.elapsed().as_micros() as u64,
            latch_wait_us = timing.latch_wait_us,
            ownership_read_us = timing.ownership_read_us,
            node_lease_lookup_us = timing.node_lease_lookup_us,
            capacity_lookup_us = timing.capacity_lookup_us,
            capacity_wait_us = timing.capacity_wait_us,
            activation_slot_wait_us = timing.activation_slot_wait_us,
            lease_permit_us = timing.lease_permit_us,
            ownership_acquire_us = timing.ownership_acquire_us,
            replica_discovery_us = timing.replica_discovery_us,
            restore_us = timing.restore_us,
            isolate_startup_us = timing.isolate_startup_us,
            registry_insert_us = timing.registry_insert_us,
            "cell route resolved"
        );
    }
}

fn request_error_phase(error: RequestError) -> &'static str {
    match error {
        RequestError::NodeUnavailable | RequestError::NodeFenced => "node_authority",
        RequestError::ResolveFailed | RequestError::PeerIncompatible => "ownership_lookup",
        RequestError::CapacityExhausted => "capacity_wait",
        RequestError::AcquireFailed => "ownership_acquire",
        RequestError::RestoreFailed => "restore",
        RequestError::RuntimeFailed => "isolate_startup",
        RequestError::PublishFailed => "registry_insert",
        RequestError::DurabilityUnproven => "output_gate",
    }
}

pub(super) fn random_peer_key() -> [u8; 32] {
    let mut key = [0_u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut key);
    key
}

fn random_process_generation() -> String {
    random_peer_key()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Host resource sampling, ported from celld unchanged.
///
/// These are the only measurements the pressure decision reads, and they stay
/// here rather than in the core for the obvious reason: `/proc` is I/O, and a
/// core that reads it cannot be replayed.
#[derive(Default)]
struct ProcessLoadSampler {
    previous_cpu_ticks: Option<u64>,
    previous_sample: Option<std::time::Instant>,
}

impl ProcessLoadSampler {
    fn sample_cpu_percent_x100(&mut self) -> u64 {
        let Some(ticks) = process_cpu_ticks() else {
            return 0;
        };
        let now = std::time::Instant::now();
        let value = match (self.previous_cpu_ticks, self.previous_sample) {
            (Some(previous_ticks), Some(previous_sample)) => {
                let elapsed = previous_sample.elapsed().as_secs_f64();
                let ticks_per_second = clock_ticks_per_second() as f64;
                if elapsed > 0.0 && ticks_per_second > 0.0 {
                    (((ticks.saturating_sub(previous_ticks)) as f64 / ticks_per_second / elapsed)
                        * 10_000.0) as u64
                } else {
                    0
                }
            }
            _ => 0,
        };
        self.previous_cpu_ticks = Some(ticks);
        self.previous_sample = Some(now);
        value
    }
}

#[cfg(target_os = "linux")]
fn process_cpu_ticks() -> Option<u64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    let fields = stat
        .get(stat.rfind(')')? + 2..)?
        .split_whitespace()
        .collect::<Vec<_>>();
    Some(fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?)
}

#[cfg(not(target_os = "linux"))]
fn process_cpu_ticks() -> Option<u64> {
    None
}

#[cfg(unix)]
fn clock_ticks_per_second() -> u64 {
    let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    u64::try_from(ticks)
        .ok()
        .filter(|ticks| *ticks > 0)
        .unwrap_or(100)
}

#[cfg(not(unix))]
fn clock_ticks_per_second() -> u64 {
    100
}

#[cfg(target_os = "linux")]
fn resident_memory_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|stat| stat.split_whitespace().nth(1)?.parse::<u64>().ok())
        .map(|pages| pages.saturating_mul(page_size()))
        .unwrap_or(0)
}

#[cfg(target_os = "macos")]
fn resident_memory_bytes() -> u64 {
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    let got = unsafe {
        libc::proc_pidinfo(
            std::process::id() as libc::c_int,
            libc::PROC_PIDTASKINFO,
            0,
            (&raw mut info).cast(),
            size,
        )
    };
    if got == size {
        info.pti_resident_size
    } else {
        0
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn resident_memory_bytes() -> u64 {
    0
}

#[cfg(target_os = "linux")]
fn page_size() -> u64 {
    let bytes = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(bytes)
        .ok()
        .filter(|bytes| *bytes > 0)
        .unwrap_or(4096)
}
