// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! NATS JetStream-backed queue bindings.
//!
//! Producers are exposed to Workers as `env.NAME.send()`/`sendBatch()`. Queue
//! consumers receive Cloudflare-compatible native `queue(batch, env, ctx)`
//! events and settle each message independently.

use crate::js::{QueuePublishError, QueuePublishReq};
use crate::peer_probe;
use crate::runtime::RuntimeManager;
use activity::QueueActivityRegistry;
use adapters::{nats_lifecycle, peer_auth};
use anyhow::{anyhow, bail, Context};
use async_nats::{jetstream, ConnectOptions, Event};
use celld_queue_core::contracts::{QueueEventInput, QueueEventMessage, QueueEventResult};
use celld_queue_core::control::{self, QueueControlMode};
pub use celld_queue_core::model::{
    build_resource_plan, derive_consumer_revision, digest, normalize_policies, resource_names,
    validate_consumer, validate_generation, QueueConsumerConfig, QueueConsumerPlan,
    QueuePlanOptions, QueuePlannedResource, QueuePolicy, QueuePolicyLimits, QueueResourcePlan,
    QueueStreamPlan, DEFAULT_MAX_BATCH_SIZE, DEFAULT_MAX_BATCH_TIMEOUT, DEFAULT_MAX_RETRIES,
    DLQ_MAX_MESSAGE_BYTES, MAX_MAX_AGE_SECONDS, MAX_MAX_BYTES, MAX_MAX_MESSAGES,
    MIN_MAX_AGE_SECONDS, MIN_MAX_BYTES,
};
use celld_queue_core::ports::lease::{QueueLeaseObservation, QueueLeaseReader};
use celld_queue_core::{accounting, hibernation, lifecycle};
use futures_util::{FutureExt, StreamExt};
use rand::RngCore;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch, Mutex as AsyncMutex, OwnedMutexGuard, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{info, warn};

mod activity;
pub(crate) mod adapters;
mod admin;
mod embedded;
mod status;

pub use admin::handle_queue_command;
#[cfg(test)]
use celld_queue_core::model::durable_name;
pub(crate) use status::QueueRequestMetricGuard;
use status::{
    QueueComponentId, QueueComponentReporter, QueueComponentState, QueueErrorClass,
    QueueLifecycleStatusEntry,
};
pub use status::{QueueRuntimeStatus, HEARTBEAT_INTERVAL};

pub const REQUIRED_FEATURE: &str = "queues-nats-v2";
const DEFAULT_PENDING_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_PUBLISH_CONCURRENCY: usize = 32;
const PUBLISH_CHANNEL_CAPACITY: usize = 256;
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);
const PUBLISH_RETRIES: u32 = 3;
const MATERIALIZATION_POLL_INTERVAL: Duration = Duration::from_millis(50);
const ACTIVATION_HINT_RETRY_INTERVAL: Duration = Duration::from_millis(250);
const DEFAULT_PUBLISH_DEADLINE_MS: u64 = 180_000;
const MIN_PUBLISH_DEADLINE_MS: u64 = 100;
const MAX_PUBLISH_DEADLINE_MS: u64 = 10 * 60 * 1000;
const DUPLICATE_WINDOW: Duration = Duration::from_secs(10 * 60);
const PAUSE_INGRESS_METADATA: &str = "celld.pause_ingress";
const PAUSE_DELIVERY_METADATA: &str = "celld.pause_delivery";
const DEPLOYMENT_GENERATION_METADATA: &str = "celld.deployment_generation";
const CONSUMER_REVISION_METADATA: &str = "celld.consumer_revision";
const LEGACY_CONSUMER_GENERATION_METADATA: &str = "celld.consumer_generation";
const ACK_CONFIRMATION_CONCURRENCY: usize = 32;
const ZERO_TIMEOUT_LONG_POLL: Duration = Duration::from_secs(30);
const ADMIN_KV_HISTORY: i64 = 10;
const ADMIN_KV_MAX_VALUE_BYTES: i32 = 1024 * 1024;
const ADMIN_KV_MAX_BYTES: i64 = 256 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueBackend {
    Nats,
    Embedded,
}

impl QueueBackend {
    pub fn from_environment() -> anyhow::Result<Self> {
        match std::env::var("CELLD_QUEUE_BACKEND").ok().as_deref() {
            None | Some("") | Some("nats") => Ok(Self::Nats),
            Some("embedded") => Ok(Self::Embedded),
            Some(value) => bail!("CELLD_QUEUE_BACKEND must be `nats` or `embedded`, not {value:?}"),
        }
    }
}

pub fn configured_namespace() -> Option<String> {
    std::env::var("CELLD_QUEUE_NAMESPACE")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            std::env::var("CELLD_NATS_NAMESPACE")
                .ok()
                .filter(|value| !value.trim().is_empty())
        })
}

pub fn internal_worker(
    backend: QueueBackend,
    namespace: &str,
    policies: &[QueuePolicy],
    consumers: &[QueueConsumerRegistration],
    node: &str,
) -> anyhow::Result<Option<crate::runtime::CohostedWorker>> {
    match backend {
        QueueBackend::Nats => Ok(None),
        QueueBackend::Embedded => embedded::worker(namespace, policies, consumers, node).map(Some),
    }
}

pub fn embedded_service_script() -> &'static str {
    embedded::SCRIPT
}

pub fn ownership_lease_reader(
    store: Arc<crate::ownership_store::BucketOwnership>,
) -> Arc<dyn QueueLeaseReader> {
    Arc::new(adapters::ownership_lease::OwnershipQueueLeaseReader::new(
        store,
    ))
}

/// A consumer and the co-hosted Worker script that should receive its batch.
#[derive(Debug, Clone)]
pub struct QueueConsumerRegistration {
    /// Mutable routing name used to find the co-hosted runtime target.
    pub script: String,
    /// Per-queue identity derived from `artifact_id` and every delivery input.
    pub consumer_revision: String,
    pub config: QueueConsumerConfig,
}

impl QueueConsumerRegistration {
    pub fn new(
        script: impl Into<String>,
        artifact_id: impl Into<String>,
        config: QueueConsumerConfig,
    ) -> anyhow::Result<Self> {
        let script = script.into();
        let artifact_id = artifact_id.into();
        if script.is_empty() {
            bail!("queue consumer script must not be empty");
        }
        if artifact_id.is_empty() || artifact_id.len() > 256 {
            bail!("queue consumer artifact identity must contain 1-256 bytes");
        }
        let consumer_revision = derive_consumer_revision(&artifact_id, &config);
        Ok(Self {
            script,
            consumer_revision,
            config,
        })
    }
}

struct PendingMessage {
    message: jetstream::Message,
    id: String,
    timestamp: i64,
    attempts: u32,
    body: serde_json::Value,
}

#[derive(Debug, Clone)]
struct QueueResource {
    policy: QueuePolicy,
    stream_name: String,
    subject: String,
    dlq_stream_name: String,
    dlq_subject: String,
    namespace_digest: String,
    activation_hint_subject: String,
    consumer: Option<QueueConsumerPlan>,
    materialization: QueueMaterializationBarrier,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MaterializationIdentity {
    generation: u64,
    config_digest: String,
}

#[derive(Debug, Default)]
struct QueueMaterializationCache {
    landing_config_digest: Option<String>,
    active: Option<MaterializationIdentity>,
}

#[derive(Debug, Clone, Default)]
struct QueueMaterializationBarrier {
    state: Arc<AsyncMutex<QueueMaterializationCache>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MaterializationRequirement {
    Landing { config_digest: String },
    Active(MaterializationIdentity),
}

impl MaterializationRequirement {
    fn is_satisfied_by(&self, cache: &QueueMaterializationCache) -> bool {
        match self {
            Self::Landing { config_digest } => {
                cache.landing_config_digest.as_ref() == Some(config_digest)
            }
            Self::Active(required) => cache.active.as_ref().is_some_and(|ready| {
                ready.config_digest == required.config_digest
                    && ready.generation >= required.generation
            }),
        }
    }
}

struct QueueMaterializationLease {
    guard: OwnedMutexGuard<QueueMaterializationCache>,
    cached: bool,
    waited: bool,
}

impl QueueMaterializationLease {
    fn mark_landing(&mut self, config_digest: &str) {
        self.guard.landing_config_digest = Some(config_digest.to_string());
    }

    fn mark_active(&mut self, identity: MaterializationIdentity) {
        self.guard.landing_config_digest = Some(identity.config_digest.clone());
        self.guard.active = Some(identity);
    }
}

impl QueueMaterializationBarrier {
    async fn acquire(
        &self,
        queue: &str,
        requirement: &MaterializationRequirement,
        deadline: tokio::time::Instant,
    ) -> Result<QueueMaterializationLease, QueuePublishError> {
        let (guard, waited) = match self.state.clone().try_lock_owned() {
            Ok(guard) => (guard, false),
            Err(_) => {
                let guard = tokio::time::timeout_at(deadline, self.state.clone().lock_owned())
                    .await
                    .map_err(|_| publish_deadline_error(queue, "materialization coalescing"))?;
                (guard, true)
            }
        };
        let cached = requirement.is_satisfied_by(&guard);
        Ok(QueueMaterializationLease {
            guard,
            cached,
            waited,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishLifecycleDisposition {
    Active,
    RetainedLanding,
    BlockBeforePublish,
    FailClosed,
}

fn publish_lifecycle_disposition(
    state: lifecycle::QueueLifecycleState,
) -> PublishLifecycleDisposition {
    match state {
        lifecycle::QueueLifecycleState::Active => PublishLifecycleDisposition::Active,
        lifecycle::QueueLifecycleState::Quiescing
        | lifecycle::QueueLifecycleState::Dormant
        | lifecycle::QueueLifecycleState::Activating => {
            PublishLifecycleDisposition::RetainedLanding
        }
        lifecycle::QueueLifecycleState::Archiving | lifecycle::QueueLifecycleState::Hibernated => {
            PublishLifecycleDisposition::BlockBeforePublish
        }
        lifecycle::QueueLifecycleState::RepairRequired
        | lifecycle::QueueLifecycleState::Unknown => PublishLifecycleDisposition::FailClosed,
    }
}

#[derive(Debug, Clone)]
struct QueuePublishMaterializationPermit {
    identity: Option<MaterializationIdentity>,
}

#[derive(Clone)]
struct QueuePublisherContext {
    jetstream: jetstream::Context,
    lifecycle_store: Option<jetstream::kv::Store>,
    plan: Arc<QueueResourcePlan>,
    resources: Arc<BTreeMap<String, QueueResource>>,
    control: QueueControlRegistry,
    status: QueueRuntimeStatus,
    activity: QueueActivityRegistry,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueueStartupMode {
    Development,
    Runtime,
}

impl QueueStartupMode {
    fn from_environment(production: bool) -> anyhow::Result<Self> {
        match std::env::var("CELLD_NATS_MODE").ok().as_deref() {
            None if production => Ok(Self::Runtime),
            None => Ok(Self::Development),
            Some("development") if !production => Ok(Self::Development),
            Some("development") => {
                bail!("CELLD_NATS_MODE=development is unavailable in production")
            }
            Some("runtime") => Ok(Self::Runtime),
            Some(value) => {
                bail!("CELLD_NATS_MODE must be `development` or `runtime`, not {value:?}")
            }
        }
    }
}

#[derive(Debug, Clone)]
struct QueueSettings {
    replicas: usize,
    pending_bytes: usize,
    publish_concurrency: usize,
    publish_deadline: Duration,
    ack_wait: Duration,
    progress_interval: Duration,
    max_policy_bytes: u64,
    max_policy_messages: u64,
    max_policy_age_seconds: u64,
    control_mode: QueueControlMode,
    compatibility_projection: bool,
}

impl QueueSettings {
    fn policy_limits(&self) -> QueuePolicyLimits {
        QueuePolicyLimits {
            max_bytes: self.max_policy_bytes,
            max_messages: self.max_policy_messages,
            max_age_seconds: self.max_policy_age_seconds,
        }
    }

    fn plan_options(&self) -> QueuePlanOptions {
        QueuePlanOptions {
            replicas: self.replicas,
            ack_wait_seconds: self.ack_wait.as_secs(),
        }
    }
}

/// Immutable process identity supplied by the celld node runtime when
/// distributed queue control is armed.
#[derive(Clone)]
pub struct QueueRuntimeIdentity {
    pub node_id: String,
    pub process_generation: String,
    pub probe_public_key: String,
    pub lease_ttl_ms: u64,
    pub continuous_node_lease: bool,
}

/// Host runtime capability paired with immutable identity only after the
/// queue-control startup gate succeeds.
#[derive(Clone)]
struct QueueRuntimeAuthority {
    identity: QueueRuntimeIdentity,
    lease_reader: Arc<dyn QueueLeaseReader>,
}

impl std::ops::Deref for QueueRuntimeAuthority {
    type Target = QueueRuntimeIdentity;

    fn deref(&self) -> &Self::Target {
        &self.identity
    }
}

#[derive(Clone)]
pub struct QueueHealth {
    status: QueueRuntimeStatus,
    control: Option<QueueControlRegistry>,
    activity: Option<QueueActivityRegistry>,
}

impl QueueHealth {
    pub fn healthy(&self) -> bool {
        self.status.ready()
    }

    pub fn live(&self) -> bool {
        self.status.live()
    }

    pub fn json(&self) -> serde_json::Value {
        let mut value = self.status.json();
        if let Some(control) = &self.control {
            let snapshots = control.snapshot();
            value["pause"] = serde_json::json!(snapshots
                .iter()
                .map(|(queue, snapshot)| (queue, snapshot.pause))
                .collect::<BTreeMap<_, _>>());
            value["active_consumer_revisions"] = serde_json::json!(snapshots
                .iter()
                .filter_map(|(queue, snapshot)| snapshot
                    .active_consumer_revision
                    .as_ref()
                    .map(|revision| (queue, revision)))
                .collect::<BTreeMap<_, _>>());
            value["control_snapshot_age_seconds"] = serde_json::json!(snapshots
                .iter()
                .map(|(queue, snapshot)| (queue, snapshot.observed_at.elapsed().as_secs_f64()))
                .collect::<BTreeMap<_, _>>());
            value["distributed_control"] = serde_json::json!(snapshots
                .iter()
                .map(|(queue, snapshot)| (
                    queue,
                    serde_json::json!({
                        "authority_enabled": snapshot.authority_enabled,
                        "epoch": snapshot.control_epoch,
                        "committed_revision": snapshot.committed_revision,
                        "digest": snapshot.control_digest,
                        "operation_id": snapshot.operation_id,
                        "acknowledged": snapshot.acknowledged,
                        "fenced_reason": snapshot.fenced_reason,
                        "snapshot_age_seconds": snapshot.observed_at.elapsed().as_secs_f64(),
                    })
                ))
                .collect::<BTreeMap<_, _>>());
        }
        if let Some(activity) = &self.activity {
            value["publisher_watermarks"] =
                serde_json::to_value(activity.all_publisher_snapshots()).unwrap_or_default();
            if let Some(control) = &self.control {
                value["handler_batches_in_flight"] = serde_json::json!(control
                    .snapshot()
                    .keys()
                    .map(|queue| (queue.clone(), activity.handlers_in_flight(queue)))
                    .collect::<BTreeMap<_, _>>());
            }
        }
        value
    }

    pub fn openmetrics(&self) -> String {
        let mut output = self.status.openmetrics();
        let Some(control) = &self.control else {
            return output;
        };
        output.push_str(
            "# HELP celld_queue_control_snapshot_age_seconds Age of the atomically observed local queue control snapshot.\n\
             # TYPE celld_queue_control_snapshot_age_seconds gauge\n\
             # HELP celld_queue_consumer_revision_info Locally observed active consumer revision; observation is not fleet completion.\n\
             # TYPE celld_queue_consumer_revision_info gauge\n\
             # HELP celld_queue_control_authority_info Authoritative queue-control tuple installed by this runtime; acknowledgement remains node-local evidence.\n\
             # TYPE celld_queue_control_authority_info gauge\n",
        );
        for (queue, snapshot) in control.snapshot() {
            let queue = openmetrics_label(&queue);
            output.push_str(&format!(
                "celld_queue_control_snapshot_age_seconds{{queue=\"{queue}\"}} {}\n",
                snapshot.observed_at.elapsed().as_secs_f64()
            ));
            if let Some(revision) = snapshot.active_consumer_revision {
                let revision = openmetrics_label(&revision);
                output.push_str(&format!(
                    "celld_queue_consumer_revision_info{{queue=\"{queue}\",revision=\"{revision}\"}} 1\n"
                ));
            }
            if let (Some(epoch), Some(revision), Some(digest), Some(operation)) = (
                snapshot.control_epoch,
                snapshot.committed_revision,
                snapshot.control_digest,
                snapshot.operation_id,
            ) {
                let digest = openmetrics_label(&digest);
                let operation = openmetrics_label(&operation);
                output.push_str(&format!(
                    "celld_queue_control_authority_info{{queue=\"{queue}\",epoch=\"{epoch}\",kv_revision=\"{revision}\",digest=\"{digest}\",operation_id=\"{operation}\",acknowledged=\"{}\"}} 1\n",
                    snapshot.acknowledged,
                ));
            }
        }
        if let Some(activity) = &self.activity {
            output.push_str(
                "# HELP celld_queue_publisher_accepted Monotonic publish requests admitted locally.\n\
                 # TYPE celld_queue_publisher_accepted gauge\n\
                 # HELP celld_queue_publisher_settled Largest contiguous admitted request with a terminal persistence outcome.\n\
                 # TYPE celld_queue_publisher_settled gauge\n\
                 # HELP celld_queue_publisher_barrier_lag Admitted requests still preventing the current ingress barrier acknowledgement.\n\
                 # TYPE celld_queue_publisher_barrier_lag gauge\n\
                 # HELP celld_queue_handler_batches_in_flight Handler batches that began before the current delivery fence.\n\
                 # TYPE celld_queue_handler_batches_in_flight gauge\n",
            );
            for (queue, snapshot) in activity.all_publisher_snapshots() {
                let label = openmetrics_label(&queue);
                output.push_str(&format!(
                    "celld_queue_publisher_accepted{{queue=\"{label}\"}} {}\n\
                     celld_queue_publisher_settled{{queue=\"{label}\"}} {}\n\
                     celld_queue_publisher_barrier_lag{{queue=\"{label}\"}} {}\n\
                     celld_queue_handler_batches_in_flight{{queue=\"{label}\"}} {}\n",
                    snapshot.accepted,
                    snapshot.settled,
                    snapshot.barrier_lag,
                    activity.handlers_in_flight(&queue),
                ));
            }
        }
        output
    }

    pub async fn json_with_runtime(&self, runtime: Option<&RuntimeManager>) -> serde_json::Value {
        let mut value = self.json();
        if self.status.backend() != "embedded" {
            return value;
        }
        value["embedded"] = match runtime {
            Some(runtime) => match embedded::snapshot(runtime).await {
                Ok(snapshot) => serde_json::json!({
                    "ok": true,
                    "snapshot": snapshot,
                }),
                Err(_) => serde_json::json!({
                    "ok": false,
                    "error": "snapshot_unavailable",
                }),
            },
            None => serde_json::json!({
                "ok": false,
                "error": "runtime_unavailable",
            }),
        };
        value
    }

    pub async fn openmetrics_with_runtime(&self, runtime: Option<&RuntimeManager>) -> String {
        let mut output = self.openmetrics();
        if self.status.backend() != "embedded" {
            return output;
        }
        output.push_str("# TYPE celld_queue_embedded_snapshot_up gauge\n");
        match runtime {
            Some(runtime) => match embedded::snapshot(runtime).await {
                Ok(snapshot) => {
                    output.push_str("celld_queue_embedded_snapshot_up 1\n");
                    output.push_str(&embedded::snapshot_openmetrics(&snapshot));
                }
                Err(_) => output.push_str("celld_queue_embedded_snapshot_up 0\n"),
            },
            None => output.push_str("celld_queue_embedded_snapshot_up 0\n"),
        }
        output
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct QueueFatal {
    pub component: String,
    pub reason: String,
}

pub struct QueueManager {
    shutdown: watch::Sender<bool>,
    supervisor: JoinHandle<()>,
    fatal: Option<mpsc::UnboundedReceiver<QueueFatal>>,
    health: QueueHealth,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct QueuePauseState {
    pub ingress: bool,
    pub delivery: bool,
}

/// One node's atomically installed observation of queue control.
///
/// Pause and active revision must remain in the same value: dispatch readers
/// may observe the old snapshot or the new snapshot, but never fields from
/// both. `observed_at` measures local freshness and is not a distributed ACK.
#[derive(Debug, Clone)]
struct QueueControlSnapshot {
    pause: QueuePauseState,
    active_consumer_revision: Option<String>,
    observed_at: Instant,
    authority_enabled: bool,
    control_epoch: Option<u64>,
    committed_revision: Option<u64>,
    control_digest: Option<String>,
    operation_id: Option<String>,
    acknowledged: bool,
    fenced_reason: Option<String>,
}

impl QueueControlSnapshot {
    fn from_metadata(metadata: &HashMap<String, String>) -> Self {
        Self {
            pause: pause_state(metadata),
            active_consumer_revision: metadata
                .get(CONSUMER_REVISION_METADATA)
                .or_else(|| metadata.get(LEGACY_CONSUMER_GENERATION_METADATA))
                .cloned(),
            observed_at: Instant::now(),
            authority_enabled: false,
            control_epoch: None,
            committed_revision: None,
            control_digest: None,
            operation_id: None,
            acknowledged: false,
            fenced_reason: None,
        }
    }

    fn from_authority(
        record: &control::QueueControlRecord,
        committed_revision: u64,
        acknowledged: bool,
    ) -> Self {
        Self {
            pause: QueuePauseState {
                ingress: record.desired.ingress_paused,
                delivery: record.desired.delivery_paused,
            },
            active_consumer_revision: record.desired.active_consumer_revision.clone(),
            observed_at: Instant::now(),
            authority_enabled: record.authority_enabled,
            control_epoch: Some(record.control_epoch),
            committed_revision: Some(committed_revision),
            control_digest: Some(record.payload_digest.clone()),
            operation_id: Some(record.operation_id.clone()),
            acknowledged,
            fenced_reason: None,
        }
    }

    fn fenced(mut self, reason: impl Into<String>) -> Self {
        self.pause = QueuePauseState {
            ingress: true,
            delivery: true,
        };
        self.acknowledged = false;
        self.fenced_reason = Some(reason.into());
        self.observed_at = Instant::now();
        self
    }
}

/// Pure, node-local admission result for a claimed queue batch.
///
/// This deliberately says nothing about how a control change becomes
/// authoritative across the fleet. It is the decision a runtime can make from
/// one observed control view immediately before starting a handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DispatchEligibility {
    StartHandler,
    NakRecoverable,
}

fn dispatch_eligibility(
    pause: QueuePauseState,
    active_consumer: Option<&str>,
    candidate_consumer: &str,
) -> DispatchEligibility {
    if !pause.delivery && active_consumer == Some(candidate_consumer) {
        DispatchEligibility::StartHandler
    } else {
        DispatchEligibility::NakRecoverable
    }
}

/// Node-local control registry shared by ingress, pull, and final dispatch gates.
///
/// Replacing the map under one write lock is the local linearization point.
/// Fleet authority, membership, and completion are deliberately outside this
/// type; see the distributed queue-control ADR.
#[derive(Clone, Default)]
struct QueueControlRegistry {
    snapshots: Arc<std::sync::RwLock<BTreeMap<String, QueueControlSnapshot>>>,
}

impl QueueControlRegistry {
    fn state(&self, queue: &str) -> QueuePauseState {
        self.snapshots
            .read()
            .expect("queue control registry poisoned")
            .get(queue)
            .map(|snapshot| snapshot.pause)
            .unwrap_or_default()
    }

    fn replace(&self, snapshots: BTreeMap<String, QueueControlSnapshot>) {
        // Keep this as one assignment. Updating pause and revision through
        // separate registries would reopen a mixed-snapshot dispatch window.
        *self
            .snapshots
            .write()
            .expect("queue control registry poisoned") = snapshots;
    }

    fn install(&self, queue: String, snapshot: QueueControlSnapshot) {
        self.snapshots
            .write()
            .expect("queue control registry poisoned")
            .insert(queue, snapshot);
    }

    fn mark_acknowledged(&self, queue: &str, epoch: u64, revision: u64, digest: &str) {
        let mut snapshots = self
            .snapshots
            .write()
            .expect("queue control registry poisoned");
        if let Some(snapshot) = snapshots.get_mut(queue) {
            if snapshot.control_epoch == Some(epoch)
                && snapshot.committed_revision == Some(revision)
                && snapshot.control_digest.as_deref() == Some(digest)
            {
                snapshot.acknowledged = true;
                snapshot.fenced_reason = None;
            }
        }
    }

    fn fence_all(&self, reason: &str) {
        let mut snapshots = self
            .snapshots
            .write()
            .expect("queue control registry poisoned");
        for snapshot in snapshots.values_mut() {
            *snapshot = snapshot.clone().fenced(reason);
        }
    }

    fn snapshot(&self) -> BTreeMap<String, QueueControlSnapshot> {
        self.snapshots
            .read()
            .expect("queue control registry poisoned")
            .clone()
    }

    fn dispatch_eligibility(&self, queue: &str, consumer_revision: &str) -> DispatchEligibility {
        let snapshots = self
            .snapshots
            .read()
            .expect("queue control registry poisoned");
        let snapshot = snapshots.get(queue);
        dispatch_eligibility(
            snapshot.map(|snapshot| snapshot.pause).unwrap_or_default(),
            snapshot.and_then(|snapshot| snapshot.active_consumer_revision.as_deref()),
            consumer_revision,
        )
    }
}

fn openmetrics_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Run read-only NATS checks for `celld diagnose`. Queue diagnostics are
/// opt-in so fleets without queue bindings retain the existing command
/// behavior; setting either NATS URL variable makes failures authoritative.
pub async fn diagnose(production: bool) -> anyhow::Result<()> {
    match QueueBackend::from_environment()? {
        QueueBackend::Nats => diagnose_nats(production).await,
        QueueBackend::Embedded => embedded::diagnose(production).await,
    }
}

async fn diagnose_nats(production: bool) -> anyhow::Result<()> {
    if configured_nats_urls().is_none() && legacy_nats_url().is_none() {
        println!("skip nats queues (no NATS URL is configured)");
        return Ok(());
    }

    let namespace = configured_namespace()
        .context("NATS diagnostics require CELLD_QUEUE_NAMESPACE or CELLD_NATS_NAMESPACE")?;
    if namespace.len() > 128 {
        bail!("queue namespace must contain 1-128 bytes");
    }
    let settings = QueueSettings::from_environment()?;
    let tls_required = production && !environment_on("CELLD_NATS_ALLOW_INSECURE")?;
    let credentials_configured = environment_path("CELLD_NATS_CREDS_FILE").is_some();
    let status = QueueRuntimeStatus::new();
    let (client, endpoints) = connect_nats(production, status)
        .await
        .context("NATS connectivity/authentication/TLS diagnostic failed")?;
    client
        .flush()
        .await
        .context("flush NATS diagnostic connection")?;
    let server = client.server_info();
    let authentication = if credentials_configured {
        "credentials-file"
    } else if server.auth_required {
        "server-authenticated"
    } else {
        "none"
    };
    println!(
        "ok nats connection {} server={} version={} tls_policy={} authentication={}",
        endpoints.join(","),
        server.server_name,
        server.version,
        if tls_required { "required" } else { "optional" },
        authentication,
    );

    let context = jetstream::context::ContextBuilder::new()
        .timeout(PUBLISH_TIMEOUT)
        .ack_timeout(PUBLISH_TIMEOUT)
        .build(client);
    let account = context
        .query_account()
        .await
        .context("query JetStream account during NATS diagnostics")?;
    println!(
        "ok nats JetStream account storage_bytes={} memory_bytes={} streams={} consumers={}",
        account.storage, account.memory, account.streams, account.consumers,
    );

    let cluster_size = server
        .connect_urls
        .iter()
        .collect::<HashSet<_>>()
        .len()
        .max(1);
    let cluster_name = server.cluster.as_deref().unwrap_or("standalone");
    if cluster_size < settings.replicas {
        bail!(
            "NATS cluster {cluster_name:?} exposes {cluster_size} server(s), fewer than CELLD_NATS_REPLICAS={}",
            settings.replicas
        );
    }
    println!(
        "ok nats cluster {} server(s) discovered name={} required_replicas={}",
        cluster_size, cluster_name, settings.replicas,
    );

    let namespace_prefix = digest(&namespace)[..12].to_ascii_uppercase();
    let primary_prefix = format!("CELLD_Q_{namespace_prefix}_");
    let dlq_prefix = format!("CELLD_DLQ_{namespace_prefix}_");
    let mut streams = context.streams();
    let mut matched = 0_usize;
    let mut matched_consumers = 0_usize;
    let mut failures = Vec::new();
    while let Some(info) = streams.next().await {
        let info = info.context("list JetStream streams during NATS diagnostics")?;
        let role = if info.config.name.starts_with(&primary_prefix) {
            "queue"
        } else if info.config.name.starts_with(&dlq_prefix) {
            "dlq"
        } else {
            continue;
        };
        matched += 1;
        let mut issues = Vec::new();
        if info.config.retention != jetstream::stream::RetentionPolicy::WorkQueue {
            issues.push("retention is not WorkQueue".to_string());
        }
        if info.config.storage != jetstream::stream::StorageType::File {
            issues.push("storage is not file-backed".to_string());
        }
        if info.config.discard != jetstream::stream::DiscardPolicy::New {
            issues.push("discard policy is not DiscardNew".to_string());
        }
        if info.config.max_bytes <= 0 || info.config.max_messages <= 0 {
            issues.push("durable byte/message limit is not positive".to_string());
        }
        let expected_message_bytes = if role == "queue" {
            128 * 1024
        } else {
            DLQ_MAX_MESSAGE_BYTES
        };
        if info.config.max_message_size != expected_message_bytes {
            issues.push(format!(
                "max message bytes {} != {expected_message_bytes}",
                info.config.max_message_size
            ));
        }
        if info.config.max_consumers != 1 {
            issues.push(format!("max consumers {} != 1", info.config.max_consumers));
        }
        if info.config.duplicate_window != DUPLICATE_WINDOW {
            issues.push(format!(
                "duplicate window {:?} != {:?}",
                info.config.duplicate_window, DUPLICATE_WINDOW
            ));
        }
        if info.config.num_replicas != settings.replicas {
            issues.push(format!(
                "configured replicas {} != {}",
                info.config.num_replicas, settings.replicas
            ));
        }
        issues.extend(raft_group_issues(info.cluster.as_ref(), settings.replicas));
        let stream_name = info.config.name.clone();
        if issues.is_empty() {
            println!(
                "ok nats stream {} role={} messages={}/{} bytes={}/{} replicas={}",
                info.config.name,
                role,
                info.state.messages,
                info.config.max_messages,
                info.state.bytes,
                info.config.max_bytes,
                info.config.num_replicas,
            );
        } else {
            failures.push(format!("{}: {}", info.config.name, issues.join(", ")));
        }

        let stream = context
            .get_stream_no_info(&stream_name)
            .await
            .with_context(|| format!("open stream {stream_name} during NATS diagnostics"))?;
        let mut consumers = stream.consumers();
        while let Some(consumer) = consumers.next().await {
            let consumer = consumer.with_context(|| {
                format!("list consumers for stream {stream_name} during NATS diagnostics")
            })?;
            matched_consumers += 1;
            let mut consumer_issues =
                raft_group_issues(consumer.cluster.as_ref(), settings.replicas);
            if role == "queue" {
                if consumer.config.ack_policy != jetstream::consumer::AckPolicy::Explicit {
                    consumer_issues.push("ACK policy is not explicit".to_string());
                }
                if consumer.config.max_deliver != -1 {
                    consumer_issues.push(format!(
                        "server max_deliver {} != unlimited",
                        consumer.config.max_deliver
                    ));
                }
            }
            if consumer_issues.is_empty() {
                println!(
                    "ok nats consumer {}/{} ack_pending={} redelivered={} pending={} replicas={}",
                    stream_name,
                    consumer.name,
                    consumer.num_ack_pending,
                    consumer.num_redelivered,
                    consumer.num_pending,
                    settings.replicas,
                );
            } else {
                failures.push(format!(
                    "{}/{}: {}",
                    stream_name,
                    consumer.name,
                    consumer_issues.join(", ")
                ));
            }
        }
    }
    if !failures.is_empty() {
        for failure in &failures {
            eprintln!("fail nats stream {failure}");
        }
        bail!(
            "NATS queue diagnostics failed for {} stream(s)",
            failures.len()
        );
    }
    println!(
        "ok nats namespace {:?} {} queue/DLQ stream(s) and {} consumer(s) healthy",
        namespace, matched, matched_consumers
    );
    Ok(())
}

fn raft_group_issues(
    cluster: Option<&jetstream::stream::ClusterInfo>,
    expected: usize,
) -> Vec<String> {
    let Some(cluster) = cluster else {
        return if expected == 1 {
            Vec::new()
        } else {
            vec!["no RAFT cluster metadata".to_string()]
        };
    };
    let mut issues = Vec::new();
    if cluster.leader.as_deref().unwrap_or_default().is_empty() {
        issues.push("no leader".to_string());
    }
    let members = cluster.replicas.len() + 1;
    if members != expected {
        issues.push(format!("{members} member(s) != {expected}"));
    }
    for replica in &cluster.replicas {
        if replica.offline || !replica.current || replica.lag.unwrap_or_default() > 0 {
            issues.push(format!(
                "replica {} current={} offline={} lag={}",
                replica.name,
                replica.current,
                replica.offline,
                replica.lag.unwrap_or_default()
            ));
        }
    }
    issues
}

impl QueueManager {
    pub fn health(&self) -> QueueHealth {
        self.health.clone()
    }

    pub fn take_fatal_receiver(&mut self) -> mpsc::UnboundedReceiver<QueueFatal> {
        self.fatal
            .take()
            .expect("queue fatal receiver already taken")
    }

    pub async fn shutdown(mut self, grace: Duration) {
        self.health.status.begin_shutdown();
        let _ = self.shutdown.send(true);
        if tokio::time::timeout(grace, &mut self.supervisor)
            .await
            .is_err()
        {
            self.supervisor.abort();
            let _ = self.supervisor.await;
        }
        info!(
            event = "queue_shutdown_complete",
            "NATS queue tasks stopped"
        );
    }
}

#[derive(Debug, Clone)]
struct DeliveryFailure {
    kind: &'static str,
    status: Option<u16>,
    detail: String,
}

#[derive(Serialize)]
struct DeadLetter {
    schema_version: u8,
    source_queue: String,
    source_message_id: String,
    source_published_at: i64,
    attempts: u32,
    failed_at: i64,
    failure_kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure_status: Option<u16>,
    failure_detail: String,
    body: serde_json::Value,
}

fn validate_queue_runtime_identity(
    identity: &QueueRuntimeIdentity,
    installed_public_key: impl FnOnce() -> anyhow::Result<String>,
) -> anyhow::Result<()> {
    if !identity.continuous_node_lease {
        bail!(
            "distributed queue control requires continuous node-lease renewal; disable CELLD_LAZY_NODE_LEASE"
        );
    }
    if identity.node_id.is_empty()
        || identity.process_generation.is_empty()
        || identity.lease_ttl_ms == 0
        || identity.probe_public_key != installed_public_key()?
    {
        bail!("distributed queue-control process identity is incomplete or inconsistent");
    }
    Ok(())
}

/// Connect to NATS, provision one bounded R3 stream and DLQ per logical
/// queue, install the bounded publisher, and start durable pull consumers.
// This composition seam keeps runtime, policy, identity, and lease authority
// explicit; grouping them would only hide independent startup dependencies.
#[allow(clippy::too_many_arguments)]
pub async fn start(
    backend: QueueBackend,
    runtime: RuntimeManager,
    namespace: &str,
    policies: Vec<QueuePolicy>,
    consumers: Vec<QueueConsumerRegistration>,
    production: bool,
    identity: Option<QueueRuntimeIdentity>,
    lease_reader: Option<Arc<dyn QueueLeaseReader>>,
) -> anyhow::Result<QueueManager> {
    for registration in &consumers {
        runtime.require_queue_handler(&registration.script)?;
    }
    match backend {
        QueueBackend::Nats => {
            start_nats(
                runtime,
                namespace,
                policies,
                consumers,
                production,
                identity,
                lease_reader,
            )
            .await
        }
        QueueBackend::Embedded => {
            embedded::start(runtime, namespace, policies, consumers, production).await
        }
    }
}

async fn start_nats(
    runtime: RuntimeManager,
    namespace: &str,
    policies: Vec<QueuePolicy>,
    consumers: Vec<QueueConsumerRegistration>,
    production: bool,
    identity: Option<QueueRuntimeIdentity>,
    lease_reader: Option<Arc<dyn QueueLeaseReader>>,
) -> anyhow::Result<QueueManager> {
    if namespace.is_empty() || namespace.len() > 128 {
        bail!("queue namespace must contain 1-128 bytes");
    }
    if production && std::env::var_os("CELLD_QUEUE_TEST_FAILPOINT").is_some() {
        bail!("CELLD_QUEUE_TEST_FAILPOINT is unavailable in production mode");
    }
    let settings = QueueSettings::from_environment()?;
    let authority = match (identity, lease_reader) {
        (Some(identity), Some(lease_reader)) => Some(QueueRuntimeAuthority {
            identity,
            lease_reader,
        }),
        (None, None) => None,
        _ => bail!("queue runtime identity and lease reader must be supplied together"),
    };
    if settings.control_mode.protocol_enabled() {
        let identity = authority
            .as_ref()
            .context("distributed queue control requires an S3-backed node-lease identity")?;
        validate_queue_runtime_identity(identity, peer_probe::installed_public_key_hex)?;
    }
    let startup_mode = QueueStartupMode::from_environment(production)?;
    let policy_map = normalize_policies(policies, settings.policy_limits())?;
    if policy_map.is_empty() {
        bail!("queue runtime started without a logical queue policy");
    }

    let mut seen_consumers = HashSet::new();
    for registration in &consumers {
        validate_consumer(&registration.config)?;
        if !policy_map.contains_key(&registration.config.queue) {
            bail!(
                "queue {:?} has a consumer but no durable policy",
                registration.config.queue
            );
        }
        if !seen_consumers.insert(registration.config.queue.clone()) {
            bail!(
                "queue {:?} has more than one consumer in this fleet",
                registration.config.queue
            );
        }
    }
    for policy in policy_map.values() {
        if !policy.lifecycle.dormancy_enabled && !policy.lifecycle.archive_enabled {
            continue;
        }
        if settings.control_mode != QueueControlMode::Authoritative {
            bail!(
                "queue {:?} enables lifecycle materialization, which requires CELLD_QUEUE_CONTROL_MODE=authoritative",
                policy.queue
            );
        }
        if !seen_consumers.contains(&policy.queue) {
            bail!(
                "queue {:?} enables lifecycle materialization but declares no consumer to restore",
                policy.queue
            );
        }
    }
    let consumer_revisions = consumers
        .iter()
        .map(|registration| {
            (
                registration.config.queue.clone(),
                registration.consumer_revision.clone(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let generation = std::env::var("CELLD_QUEUE_DEPLOYMENT_GENERATION")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let mut plan = build_resource_plan(
        namespace,
        policy_map.values().cloned().collect(),
        consumers
            .iter()
            .map(|registration| registration.config.clone())
            .collect(),
        settings.plan_options(),
        generation,
    )?;
    plan.control_mode = settings.control_mode;
    plan.compatibility_projection = settings.compatibility_projection;
    attach_consumer_revisions(&mut plan, &consumers)?;

    let status = QueueRuntimeStatus::new();
    let control = QueueControlRegistry::default();
    let activity = QueueActivityRegistry::default();
    let health = QueueHealth {
        status: status.clone(),
        control: Some(control.clone()),
        activity: Some(activity.clone()),
    };
    let (client, endpoints) = connect_nats(production, status.clone()).await?;
    let context = jetstream::context::ContextBuilder::new()
        .timeout(PUBLISH_TIMEOUT)
        .ack_timeout(PUBLISH_TIMEOUT)
        .max_ack_inflight(settings.publish_concurrency * 100)
        .backpressure_on_inflight(true)
        .build(client);
    context
        .query_account()
        .await
        .context("query JetStream account")?;
    status.record_probe(true, Duration::ZERO);

    let mut resources = BTreeMap::new();
    for planned in &plan.resources {
        match startup_mode {
            QueueStartupMode::Development => {
                reconcile_resource(
                    &context,
                    planned,
                    &plan.deployment_generation,
                    plan.compatibility_projection,
                )
                .await?
            }
            QueueStartupMode::Runtime => validate_resource(&context, planned).await?,
        }
        let resource = resource_from_plan(&plan, planned);
        resources.insert(resource.policy.queue.clone(), resource);
    }
    let control_store = match startup_mode {
        QueueStartupMode::Development => {
            let store = reconcile_initial_control_records(&context, &plan).await?;
            reconcile_initial_lifecycle_records(&store, &plan).await?;
            Some(store)
        }
        QueueStartupMode::Runtime if settings.control_mode.protocol_enabled() => {
            Some(open_admin_store_existing(&context, &plan).await?)
        }
        QueueStartupMode::Runtime => None,
    };

    let mut initialized = Vec::new();
    for registration in consumers {
        let resource = resources
            .get(&registration.config.queue)
            .expect("consumer policy checked")
            .clone();
        let stream = context
            .get_stream(&resource.stream_name)
            .await
            .with_context(|| format!("open queue stream {}", resource.stream_name))?;
        let planned = plan
            .resources
            .iter()
            .find(|planned| planned.logical_queue == registration.config.queue)
            .and_then(|planned| planned.consumer.as_ref())
            .expect("consumer included in resource plan");
        let lifecycle_allows_absent = lifecycle_allows_absent_consumer(
            control_store.as_ref(),
            &plan,
            plan.resources
                .iter()
                .find(|planned| planned.logical_queue == registration.config.queue)
                .expect("consumer resource included in plan"),
        )
        .await?;
        let consumer = if lifecycle_allows_absent {
            open_optional_dormant_consumer(&stream, planned).await?
        } else {
            Some(
                open_consumer(&stream, planned, startup_mode)
                    .await
                    .with_context(|| {
                        format!("open consumer for queue {:?}", registration.config.queue)
                    })?,
            )
        };
        initialized.push((consumer, registration, resource));
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (publish_tx, publish_rx) = mpsc::channel(PUBLISH_CHANNEL_CAPACITY);
    let pending = Arc::new(Semaphore::new(settings.pending_bytes));
    let id_prefix = Arc::<str>::from(random_id_prefix());
    if !crate::js::set_queue_publisher(
        publish_tx,
        pending,
        id_prefix,
        settings.publish_deadline,
        status.clone(),
    ) {
        bail!("queue publisher was already initialized");
    }

    let resources = Arc::new(resources);
    let mut initial_control = BTreeMap::new();
    for resource in resources.values() {
        let stream = context
            .get_stream(&resource.stream_name)
            .await
            .with_context(|| format!("open queue stream {}", resource.stream_name))?;
        let metadata = &stream.cached_info().config.metadata;
        let snapshot = if plan.control_mode == QueueControlMode::Authoritative
            && !plan.compatibility_projection
        {
            QueueControlSnapshot::from_metadata(metadata)
                .fenced("waiting for KV-only authoritative control join gate")
        } else {
            QueueControlSnapshot::from_metadata(metadata)
        };
        if seen_consumers.contains(&resource.policy.queue) && plan.compatibility_projection {
            snapshot
                .active_consumer_revision
                .as_ref()
                .filter(|generation| validate_generation(generation).is_ok())
                .ok_or_else(|| {
                    resource_error(
                        "QUEUE_RESOURCE_MISMATCH",
                        &resource.stream_name,
                        CONSUMER_REVISION_METADATA,
                        serde_json::json!("a valid active consumer revision"),
                        serde_json::json!(metadata.get(CONSUMER_REVISION_METADATA)),
                    )
                })?;
        }
        activity.initialize(&resource.policy.queue, snapshot.pause.ingress, 0);
        initial_control.insert(resource.policy.queue.clone(), snapshot);
    }
    control.replace(initial_control);
    if plan.control_mode.protocol_enabled() {
        bootstrap_distributed_control(
            &context,
            control_store
                .as_ref()
                .expect("protocol mode opened queue-control store"),
            &plan,
            authority
                .as_ref()
                .expect("protocol mode validated runtime identity"),
            &consumer_revisions,
            &control,
            &activity,
        )
        .await
        .context("establish signed queue membership and join ACK")?;
    }
    let plan = Arc::new(plan);
    let consumer_revisions = Arc::new(consumer_revisions);
    let mut tasks = JoinSet::new();
    let publisher_id = QueueComponentId::publisher();
    let publisher_status = status.register(publisher_id.clone());
    tasks.spawn(named_task(
        publisher_id,
        publisher_loop(
            QueuePublisherContext {
                jetstream: context.clone(),
                lifecycle_store: control_store.clone(),
                plan: plan.clone(),
                resources: resources.clone(),
                control: control.clone(),
                status: status.clone(),
                activity: activity.clone(),
            },
            publish_rx,
            shutdown_rx.clone(),
            settings.publish_concurrency,
            publisher_status,
        ),
    ));
    let lifecycle_id = QueueComponentId::lifecycle();
    let lifecycle_status = status.register(lifecycle_id.clone());
    if plan.control_mode.protocol_enabled() {
        tasks.spawn(named_task(
            lifecycle_id,
            distributed_lifecycle_loop(
                context.clone(),
                control_store
                    .as_ref()
                    .expect("protocol mode opened queue-control store")
                    .clone(),
                plan.clone(),
                authority
                    .as_ref()
                    .expect("protocol mode validated runtime identity")
                    .clone(),
                consumer_revisions.clone(),
                control.clone(),
                activity.clone(),
                lifecycle_status,
                shutdown_rx.clone(),
            ),
        ));
        let membership_id = QueueComponentId::membership();
        let membership_status = status.register(membership_id.clone());
        tasks.spawn(named_task(
            membership_id,
            membership_loop(
                control_store
                    .as_ref()
                    .expect("protocol mode opened queue-control store")
                    .clone(),
                plan.clone(),
                authority
                    .as_ref()
                    .expect("protocol mode validated runtime identity")
                    .clone(),
                consumer_revisions.clone(),
                control.clone(),
                activity.clone(),
                resources.clone(),
                membership_status,
                shutdown_rx.clone(),
            ),
        ));
    } else {
        tasks.spawn(named_task(
            lifecycle_id,
            lifecycle_loop(
                context.clone(),
                resources.clone(),
                control.clone(),
                activity.clone(),
                lifecycle_status,
                shutdown_rx.clone(),
            ),
        ));
    }
    let connectivity_id = QueueComponentId::connectivity();
    let connectivity_status = status.register(connectivity_id.clone());
    tasks.spawn(named_task(
        connectivity_id,
        health_loop(
            context.clone(),
            status.clone(),
            connectivity_status,
            shutdown_rx.clone(),
        ),
    ));
    for (consumer, registration, resource) in initialized {
        let consumer_id = QueueComponentId::consumer(&registration.config.queue);
        let consumer_status = status.register(consumer_id.clone());
        tasks.spawn(named_task(
            consumer_id,
            consumer_loop(
                runtime.clone(),
                context.clone(),
                consumer,
                registration,
                resource,
                settings.clone(),
                shutdown_rx.clone(),
                consumer_status,
                control.clone(),
                status.clone(),
                activity.clone(),
            ),
        ));
    }
    let idle_observer_id = QueueComponentId::idle_observer();
    let idle_observer_status = status.register(idle_observer_id.clone());
    tasks.spawn(named_task(
        idle_observer_id,
        idle_observer_loop(
            context.clone(),
            control_store.clone(),
            plan.clone(),
            control.clone(),
            activity.clone(),
            status.clone(),
            idle_observer_status,
            shutdown_rx.clone(),
        ),
    ));
    let (fatal_tx, fatal_rx) = mpsc::unbounded_channel();
    let supervisor_shutdown = shutdown_tx.clone();
    let supervisor = tokio::spawn(supervise_tasks(
        tasks,
        status,
        supervisor_shutdown,
        shutdown_rx,
        fatal_tx,
    ));

    info!(
        event = "queue_ready",
        nats = %endpoints.join(","),
        %namespace,
        queues = resources.len(),
        consumers = seen_consumers.len(),
        replicas = settings.replicas,
        mode = ?startup_mode,
        deployment_generation = %plan.deployment_generation,
        consumer_revisions = ?consumer_revisions,
        "NATS queue bindings ready"
    );
    Ok(QueueManager {
        shutdown: shutdown_tx,
        supervisor,
        fatal: Some(fatal_rx),
        health,
    })
}

async fn named_task<F>(id: QueueComponentId, future: F) -> (QueueComponentId, anyhow::Result<()>)
where
    F: Future<Output = anyhow::Result<()>>,
{
    let result = AssertUnwindSafe(future).catch_unwind().await;
    let result = match result {
        Ok(result) => result,
        Err(_) => Err(anyhow!("component panicked")),
    };
    (id, result)
}

async fn supervise_tasks(
    mut tasks: JoinSet<(QueueComponentId, anyhow::Result<()>)>,
    status: QueueRuntimeStatus,
    shutdown_tx: watch::Sender<bool>,
    mut shutdown: watch::Receiver<bool>,
    fatal: mpsc::UnboundedSender<QueueFatal>,
) {
    let mut watchdog = tokio::time::interval(HEARTBEAT_INTERVAL);
    watchdog.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut stopping = false;
    loop {
        tokio::select! {
            joined = tasks.join_next(), if !tasks.is_empty() => {
                match joined {
                    Some(Ok((id, result))) if !stopping && !*shutdown.borrow() => {
                        let reason = match result {
                            Ok(()) => "component returned unexpectedly".to_string(),
                            Err(error) => format!("component failed: {error:#}"),
                        };
                        fatal_shutdown(&mut tasks, &status, &shutdown_tx, &fatal, id, reason).await;
                        return;
                    }
                    Some(Err(error)) if !stopping && !*shutdown.borrow() => {
                        let id = QueueComponentId::publisher();
                        let reason = format!("supervised task join failed: {error}");
                        fatal_shutdown(&mut tasks, &status, &shutdown_tx, &fatal, id, reason).await;
                        return;
                    }
                    Some(_) => {}
                    None => return,
                }
            }
            _ = watchdog.tick(), if !stopping => {
                if let Some(id) = status.stalled_components().into_iter().next() {
                    fatal_shutdown(
                        &mut tasks,
                        &status,
                        &shutdown_tx,
                        &fatal,
                        id,
                        "component control loop stalled".to_string(),
                    ).await;
                    return;
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    stopping = true;
                    status.begin_shutdown();
                    if tasks.is_empty() {
                        return;
                    }
                }
            }
        }
    }
}

async fn fatal_shutdown(
    tasks: &mut JoinSet<(QueueComponentId, anyhow::Result<()>)>,
    status: &QueueRuntimeStatus,
    shutdown: &watch::Sender<bool>,
    fatal: &mpsc::UnboundedSender<QueueFatal>,
    id: QueueComponentId,
    reason: String,
) {
    status.mark_fatal(&id, &reason);
    warn!(
        event = "queue_component_fatal",
        component = %id.display_name(),
        %reason,
        "queue component cannot continue safely"
    );
    let _ = fatal.send(QueueFatal {
        component: id.display_name(),
        reason,
    });
    let _ = shutdown.send(true);
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
}

impl QueueSettings {
    fn from_environment() -> anyhow::Result<Self> {
        let replicas = environment_integer("CELLD_NATS_REPLICAS", 3, 1, 5)?;
        let pending_bytes = environment_integer(
            "CELLD_NATS_PENDING_BYTES",
            DEFAULT_PENDING_BYTES,
            128 * 1024,
            u32::MAX as usize,
        )?;
        let publish_concurrency = environment_integer(
            "CELLD_NATS_PUBLISH_CONCURRENCY",
            DEFAULT_PUBLISH_CONCURRENCY,
            1,
            1024,
        )?;
        let ack_wait_seconds = environment_integer("CELLD_NATS_ACK_WAIT_S", 60_u64, 3, 600)?;
        let ack_wait = Duration::from_secs(ack_wait_seconds);
        let progress_interval = Duration::from_secs((ack_wait_seconds / 3).max(1));
        let control_mode = match std::env::var("CELLD_QUEUE_CONTROL_MODE")
            .ok()
            .as_deref()
        {
            None | Some("") | Some("legacy") => QueueControlMode::Legacy,
            Some("armed") => QueueControlMode::Armed,
            Some("authoritative") => QueueControlMode::Authoritative,
            Some(value) => bail!(
                "CELLD_QUEUE_CONTROL_MODE must be `legacy`, `armed`, or `authoritative`, not {value:?}"
            ),
        };
        let compatibility_projection = match std::env::var("CELLD_QUEUE_KV_ONLY").ok().as_deref() {
            None | Some("") | Some("off") => true,
            Some("on") => false,
            Some(value) => bail!("CELLD_QUEUE_KV_ONLY must be `on` or `off`, not {value:?}"),
        };
        if !compatibility_projection && control_mode != QueueControlMode::Authoritative {
            bail!("CELLD_QUEUE_KV_ONLY=on requires CELLD_QUEUE_CONTROL_MODE=authoritative");
        }
        Ok(Self {
            replicas,
            pending_bytes,
            publish_concurrency,
            publish_deadline: publish_deadline_from_environment()?,
            ack_wait,
            progress_interval,
            max_policy_bytes: environment_integer(
                "CELLD_NATS_POLICY_MAX_BYTES",
                MAX_MAX_BYTES,
                MIN_MAX_BYTES,
                MAX_MAX_BYTES,
            )?,
            max_policy_messages: environment_integer(
                "CELLD_NATS_POLICY_MAX_MESSAGES",
                MAX_MAX_MESSAGES,
                1,
                MAX_MAX_MESSAGES,
            )?,
            max_policy_age_seconds: environment_integer(
                "CELLD_NATS_POLICY_MAX_AGE_S",
                MAX_MAX_AGE_SECONDS,
                MIN_MAX_AGE_SECONDS,
                MAX_MAX_AGE_SECONDS,
            )?,
            control_mode,
            compatibility_projection,
        })
    }
}

fn publish_deadline_from_environment() -> anyhow::Result<Duration> {
    Ok(Duration::from_millis(environment_integer(
        "CELLD_QUEUE_PUBLISH_DEADLINE_MS",
        DEFAULT_PUBLISH_DEADLINE_MS,
        MIN_PUBLISH_DEADLINE_MS,
        MAX_PUBLISH_DEADLINE_MS,
    )?))
}

async fn connect_nats(
    production: bool,
    status: QueueRuntimeStatus,
) -> anyhow::Result<(async_nats::Client, Vec<String>)> {
    let configured = configured_nats_urls();
    let configured = match configured {
        Some(value) => value,
        None if production => bail!("queue deployments require CELLD_NATS_URLS"),
        None => legacy_nats_url().unwrap_or_else(|| "nats://127.0.0.1:4222".to_string()),
    };
    let mut seeds = configured
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect::<Vec<_>>();
    if seeds.is_empty() {
        bail!("CELLD_NATS_URLS contains no NATS seed URLs");
    }
    let endpoints = seeds
        .iter()
        .map(|seed| nats_endpoint(seed))
        .collect::<Vec<_>>();
    let event_status = status.clone();
    let mut options = ConnectOptions::new().event_callback(move |event| {
        let status = event_status.clone();
        async move {
            match event {
                Event::Connected => {
                    status.set_connected(true);
                    info!(
                        event = "queue_nats_connected",
                        "NATS connection established"
                    );
                }
                Event::Disconnected | Event::Closed => {
                    status.set_connected(false);
                    warn!(event = "queue_nats_disconnected", %event, "NATS connection unavailable");
                }
                Event::SlowConsumer(sid) => warn!(
                    event = "queue_nats_slow_consumer",
                    sid, "NATS client reported a slow consumer"
                ),
                Event::ServerError(error) => warn!(
                    event = "queue_nats_server_error",
                    %error,
                    "NATS server reported an error"
                ),
                Event::ClientError(error) => warn!(
                    event = "queue_nats_client_error",
                    %error,
                    "NATS client reported an error"
                ),
                other => info!(event = "queue_nats_event", %other, "NATS connection event"),
            }
        }
    });

    let url_credentials = extract_url_credentials(&mut seeds)?;
    if environment_path("CELLD_NATS_CREDS_FILE").is_some() && url_credentials.is_some() {
        bail!("configure NATS credentials in either CELLD_NATS_CREDS_FILE or seed URLs, not both");
    }
    if let Some((user, password)) = url_credentials {
        options = options.user_and_password(user, password);
    }
    if let Some(path) = environment_path("CELLD_NATS_CREDS_FILE") {
        options = options
            .credentials_file(path)
            .await
            .context("load CELLD_NATS_CREDS_FILE")?;
    }
    if let Some(path) = environment_path("CELLD_NATS_CA_FILE") {
        options = options.add_root_certificates(path);
    }
    match (
        environment_path("CELLD_NATS_CLIENT_CERT_FILE"),
        environment_path("CELLD_NATS_CLIENT_KEY_FILE"),
    ) {
        (Some(cert), Some(key)) => options = options.add_client_certificate(cert, key),
        (None, None) => {}
        _ => bail!(
            "CELLD_NATS_CLIENT_CERT_FILE and CELLD_NATS_CLIENT_KEY_FILE must be configured together"
        ),
    }
    let allow_insecure = environment_on("CELLD_NATS_ALLOW_INSECURE")?;
    if production && !allow_insecure {
        options = options.require_tls(true);
    }

    let client = tokio::time::timeout(PUBLISH_TIMEOUT, options.connect(seeds.clone()))
        .await
        .context("timed out connecting to NATS")?
        .with_context(|| format!("connect to NATS at {}", endpoints.join(",")))?;
    status.set_connected(true);
    Ok((client, endpoints))
}

fn extract_url_credentials(seeds: &mut [String]) -> anyhow::Result<Option<(String, String)>> {
    let mut credentials = None;
    for seed in seeds {
        let mut url = url::Url::parse(seed).with_context(|| "parse configured NATS seed URL")?;
        let has_credentials = !url.username().is_empty() || url.password().is_some();
        if has_credentials {
            let password = url
                .password()
                .context("NATS seed URL username requires a password")?;
            let pair = (url.username().to_string(), password.to_string());
            if credentials
                .as_ref()
                .is_some_and(|existing| existing != &pair)
            {
                bail!("all NATS seed URLs must use the same credentials");
            }
            credentials = Some(pair);
            url.set_username("")
                .map_err(|_| anyhow!("remove username from NATS seed URL"))?;
            url.set_password(None)
                .map_err(|_| anyhow!("remove password from NATS seed URL"))?;
            *seed = url.to_string();
        }
    }
    Ok(credentials)
}

fn configured_nats_urls() -> Option<String> {
    std::env::var("CELLD_NATS_URLS")
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn legacy_nats_url() -> Option<String> {
    std::env::var("CELLD_NATS_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn queue_resource(namespace_hash: &str, policy: QueuePolicy) -> QueueResource {
    let names = resource_names(namespace_hash, &policy.queue);
    QueueResource {
        policy,
        activation_hint_subject: names.activation_hint_subject,
        namespace_digest: namespace_hash.to_string(),
        consumer: None,
        materialization: QueueMaterializationBarrier::default(),
        stream_name: names.stream_name,
        subject: names.subject,
        dlq_stream_name: names.dlq_stream_name,
        dlq_subject: names.dlq_subject,
    }
}

fn queue_admin_bucket_name(plan: &QueueResourcePlan) -> String {
    format!(
        "CELLD_Q_ADMIN_{}",
        plan.namespace_digest[..12].to_ascii_uppercase()
    )
}

fn admin_kv_config(plan: &QueueResourcePlan) -> jetstream::kv::Config {
    jetstream::kv::Config {
        bucket: queue_admin_bucket_name(plan),
        description: "celld distributed queue control, operations, membership, ACKs, and audit"
            .to_string(),
        history: ADMIN_KV_HISTORY,
        max_age: Duration::ZERO,
        max_bytes: ADMIN_KV_MAX_BYTES,
        max_value_size: ADMIN_KV_MAX_VALUE_BYTES,
        num_replicas: plan
            .resources
            .first()
            .map_or(1, |resource| resource.primary.replicas),
        limit_markers: Some(Duration::from_secs(60)),
        ..Default::default()
    }
}

async fn validate_admin_store(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
) -> anyhow::Result<()> {
    let status = store
        .status()
        .await
        .context("read queue-control KV status")?;
    let expected_replicas = plan
        .resources
        .first()
        .map_or(1, |resource| resource.primary.replicas);
    let config = &status.info.config;
    if status.bucket() != queue_admin_bucket_name(plan)
        || status.history() < ADMIN_KV_HISTORY
        || status.max_age() != Duration::ZERO
        || config.num_replicas != expected_replicas
        || !config.allow_direct
        || config.max_message_size < ADMIN_KV_MAX_VALUE_BYTES
        || config.max_bytes < ADMIN_KV_MAX_BYTES
    {
        bail!(
            "queue-control KV bucket {:?} has incompatible settings (history={}, max_age={:?}, replicas={}, direct={}, max_value={}, max_bytes={}); run `celld queues reconcile` with management credentials",
            status.bucket(),
            status.history(),
            status.max_age(),
            config.num_replicas,
            config.allow_direct,
            config.max_message_size,
            config.max_bytes,
        );
    }
    Ok(())
}

async fn open_admin_store_existing(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
) -> anyhow::Result<jetstream::kv::Store> {
    let store = context
        .get_key_value(queue_admin_bucket_name(plan))
        .await
        .context("open distributed queue-control KV bucket")?;
    validate_admin_store(&store, plan).await?;
    Ok(store)
}

async fn reconcile_admin_store(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
) -> anyhow::Result<jetstream::kv::Store> {
    let desired = admin_kv_config(plan);
    let store = match context.get_key_value(&desired.bucket).await {
        Ok(store) => {
            let status = store
                .status()
                .await
                .context("read queue-control KV status")?;
            let config = &status.info.config;
            let needs_update = status.history() < ADMIN_KV_HISTORY
                || status.max_age() != Duration::ZERO
                || config.num_replicas != desired.num_replicas
                || !config.allow_direct
                || config.max_message_size < ADMIN_KV_MAX_VALUE_BYTES
                || config.max_bytes < ADMIN_KV_MAX_BYTES;
            if needs_update {
                context
                    .update_key_value(desired.clone())
                    .await
                    .context("upgrade distributed queue-control KV bucket")?
            } else {
                store
            }
        }
        Err(_) => match context.create_key_value(desired).await {
            Ok(store) => store,
            Err(_) => context
                .get_key_value(queue_admin_bucket_name(plan))
                .await
                .context("open queue-control KV bucket after concurrent creation")?,
        },
    };
    validate_admin_store(&store, plan).await?;
    Ok(store)
}

async fn reconcile_initial_control_records(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
) -> anyhow::Result<jetstream::kv::Store> {
    let store = reconcile_admin_store(context, plan).await?;
    for resource in &plan.resources {
        let key = control::control_key(&resource.primary.name);
        if !plan.compatibility_projection {
            let entry = store
                .entry(&key)
                .await
                .with_context(|| format!("read KV-only queue-control key {key}"))?
                .with_context(|| {
                    format!(
                        "KV-only migration cannot bootstrap {key}; activate and prove dual-write authority first"
                    )
                })?;
            let existing: control::QueueControlRecord = serde_json::from_slice(&entry.value)
                .with_context(|| format!("decode KV-only queue-control key {key}"))?;
            existing.validate(&control::QueueControlValidationContext {
                namespace_digest: &plan.namespace_digest,
                logical_queue: &resource.logical_queue,
                physical_queue: &resource.primary.name,
                committed_revision: entry.revision,
                previous: None,
            })?;
            if !existing.authority_enabled {
                bail!("KV-only migration requires already-activated authority for {key}");
            }
            continue;
        }
        let stream = context
            .get_stream(&resource.primary.name)
            .await
            .with_context(|| {
                format!(
                    "open queue stream {} for initial control",
                    resource.primary.name
                )
            })?;
        let metadata = &stream.cached_info().config.metadata;
        let snapshot = QueueControlSnapshot::from_metadata(metadata);
        let record = control::QueueControlRecord::bootstrap(
            plan.namespace_digest.clone(),
            resource.logical_queue.clone(),
            resource.primary.name.clone(),
            control::QueueDesiredState {
                ingress_paused: snapshot.pause.ingress,
                delivery_paused: snapshot.pause.delivery,
                active_consumer_revision: snapshot.active_consumer_revision,
            },
            plan.compatibility_projection,
            unix_time_ms(),
        )?;
        let bytes = bytes::Bytes::from(serde_json::to_vec(&record)?);
        match store.create(&key, bytes).await {
            Ok(_) => {}
            Err(_) => {
                let entry = store
                    .entry(&key)
                    .await
                    .with_context(|| format!("read existing queue-control key {key}"))?
                    .with_context(|| {
                        format!("queue-control key {key} vanished during reconcile")
                    })?;
                if entry.operation != jetstream::kv::Operation::Put {
                    bail!("queue-control key {key} is deleted or purged");
                }
                let existing: control::QueueControlRecord = serde_json::from_slice(&entry.value)
                    .with_context(|| format!("decode existing queue-control key {key}"))?;
                existing.validate(&control::QueueControlValidationContext {
                    namespace_digest: &plan.namespace_digest,
                    logical_queue: &resource.logical_queue,
                    physical_queue: &resource.primary.name,
                    committed_revision: entry.revision,
                    previous: None,
                })?;
            }
        }
    }
    Ok(store)
}

async fn reconcile_initial_lifecycle_records(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
) -> anyhow::Result<()> {
    let lifecycle_store = nats_lifecycle::NatsQueueLifecycleStore::new(store);
    for resource in &plan.resources {
        let lifecycle =
            lifecycle::reconcile_lifecycle_record(&lifecycle_store, plan, resource, unix_time_ms())
                .await
                .with_context(|| {
                    format!(
                        "reconcile durable lifecycle record for queue {:?}",
                        resource.logical_queue
                    )
                })?;
        if lifecycle.repaired_corruption {
            warn!(
                event = "queue_lifecycle_record_repair_required",
                queue = %resource.logical_queue,
                revision = lifecycle.revision,
                "replaced an invalid lifecycle record with a fail-closed repair-required record"
            );
        } else if lifecycle.changed {
            info!(
                event = "queue_lifecycle_record_reconciled",
                queue = %resource.logical_queue,
                generation = lifecycle.record.generation,
                revision = lifecycle.revision,
                "reconciled the durable queue lifecycle record"
            );
        }
    }
    Ok(())
}

async fn lifecycle_allows_absent_consumer(
    store: Option<&jetstream::kv::Store>,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> anyhow::Result<bool> {
    if !resource.policy.lifecycle.dormancy_enabled && !resource.policy.lifecycle.archive_enabled {
        return Ok(false);
    }
    let store =
        store.context("queue lifecycle materialization requires the durable lifecycle store")?;
    let Some((_, read)) = nats_lifecycle::load_lifecycle_record(store, plan, resource).await?
    else {
        bail!(
            "queue lifecycle record is missing for materialized queue {:?}",
            resource.logical_queue
        );
    };
    match read {
        lifecycle::QueueLifecycleRead::Valid(record) => Ok(record.state.permits_absent_consumer()),
        lifecycle::QueueLifecycleRead::RepairRequired(repair) => bail!(
            "queue lifecycle record for materialized queue {:?} requires repair: {}",
            resource.logical_queue,
            repair.reason
        ),
    }
}

fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn attach_consumer_revisions(
    plan: &mut QueueResourcePlan,
    registrations: &[QueueConsumerRegistration],
) -> anyhow::Result<()> {
    let revisions = registrations
        .iter()
        .map(|registration| {
            (
                registration.config.queue.as_str(),
                registration.consumer_revision.as_str(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    for resource in &mut plan.resources {
        let Some(consumer) = &mut resource.consumer else {
            continue;
        };
        let revision = revisions
            .get(resource.logical_queue.as_str())
            .ok_or_else(|| {
                anyhow!(
                    "queue {:?} has no consumer revision",
                    resource.logical_queue
                )
            })?;
        consumer.consumer_revision = Some((*revision).to_string());
    }
    Ok(())
}

fn resource_from_plan(plan: &QueueResourcePlan, resource: &QueuePlannedResource) -> QueueResource {
    QueueResource {
        policy: resource.policy.clone(),
        stream_name: resource.primary.name.clone(),
        subject: resource.primary.subject.clone(),
        dlq_stream_name: resource.dlq.name.clone(),
        dlq_subject: resource.dlq.subject.clone(),
        namespace_digest: plan.namespace_digest.clone(),
        activation_hint_subject: lifecycle::activation_hint_subject(plan, resource),
        consumer: resource.consumer.clone(),
        materialization: QueueMaterializationBarrier::default(),
    }
}

async fn reconcile_resource(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
    generation: &str,
    compatibility_projection: bool,
) -> anyhow::Result<()> {
    let mut primary = stream_config(&resource.primary)?;
    let mut existed = false;
    if let Ok(existing) = context.get_stream(&resource.primary.name).await {
        existed = true;
        primary
            .metadata
            .extend(existing.cached_info().config.metadata.clone());
    }
    primary.metadata.insert(
        DEPLOYMENT_GENERATION_METADATA.to_string(),
        generation.to_string(),
    );
    if compatibility_projection {
        if let Some(consumer) = &resource.consumer {
            let desired_revision = consumer.consumer_revision.as_deref().unwrap_or(generation);
            let initial_revision = if existed {
                primary
                    .metadata
                    .get(LEGACY_CONSUMER_GENERATION_METADATA)
                    .cloned()
                    .unwrap_or_else(|| desired_revision.to_string())
            } else {
                desired_revision.to_string()
            };
            primary
                .metadata
                .entry(CONSUMER_REVISION_METADATA.to_string())
                .or_insert(initial_revision);
        }
    } else {
        primary.metadata.remove(PAUSE_INGRESS_METADATA);
        primary.metadata.remove(PAUSE_DELIVERY_METADATA);
        primary.metadata.remove(CONSUMER_REVISION_METADATA);
        primary.metadata.remove(LEGACY_CONSUMER_GENERATION_METADATA);
    }
    upsert_stream(context, primary).await?;
    let mut dlq = stream_config(&resource.dlq)?;
    if let Ok(existing) = context.get_stream(&resource.dlq.name).await {
        dlq.metadata
            .extend(existing.cached_info().config.metadata.clone());
    }
    dlq.metadata.insert(
        DEPLOYMENT_GENERATION_METADATA.to_string(),
        generation.to_string(),
    );
    upsert_stream(context, dlq).await?;
    Ok(())
}

fn stream_config(plan: &QueueStreamPlan) -> anyhow::Result<jetstream::stream::Config> {
    Ok(jetstream::stream::Config {
        name: plan.name.clone(),
        subjects: vec![plan.subject.clone()],
        retention: jetstream::stream::RetentionPolicy::WorkQueue,
        storage: jetstream::stream::StorageType::File,
        discard: jetstream::stream::DiscardPolicy::New,
        max_bytes: i64::try_from(plan.max_bytes).context("queue max_bytes exceeds i64")?,
        max_messages: i64::try_from(plan.max_messages).context("queue max_messages exceeds i64")?,
        // Native JetStream max-age deletion has no per-message settlement
        // record. Keep the broker from silently discarding accepted work;
        // consumers enforce the logical plan TTL and move expired work into
        // the durable DLQ before ACKing the source.
        max_age: Duration::ZERO,
        max_message_size: plan.max_message_bytes,
        max_consumers: 1,
        num_replicas: plan.replicas,
        duplicate_window: DUPLICATE_WINDOW,
        ..Default::default()
    })
}

async fn validate_resource(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
) -> anyhow::Result<()> {
    validate_stream(context, &resource.primary).await?;
    validate_stream(context, &resource.dlq).await?;
    Ok(())
}

async fn validate_stream(
    context: &jetstream::Context,
    expected: &QueueStreamPlan,
) -> anyhow::Result<()> {
    let stream = context.get_stream(&expected.name).await.map_err(|error| {
        resource_error(
            "QUEUE_RESOURCE_MISSING",
            &expected.name,
            "stream",
            serde_json::json!(expected.name),
            serde_json::json!(format!("{error:#}")),
        )
    })?;
    let actual = stream.cached_info().config.clone();
    let expected_config = stream_config(expected)?;
    let fields = stream_config_mismatches(&actual, &expected_config);
    if let Some((field, expected_value, actual)) = fields.into_iter().next() {
        return Err(resource_error(
            "QUEUE_RESOURCE_MISMATCH",
            &expected.name,
            field,
            expected_value,
            actual,
        ));
    }
    Ok(())
}

fn stream_config_mismatches(
    actual: &jetstream::stream::Config,
    expected: &jetstream::stream::Config,
) -> Vec<(&'static str, serde_json::Value, serde_json::Value)> {
    let mut fields = Vec::new();
    macro_rules! compare {
        ($field:ident) => {
            if actual.$field != expected.$field {
                fields.push((
                    stringify!($field),
                    serde_json::json!(format!("{:?}", expected.$field)),
                    serde_json::json!(format!("{:?}", actual.$field)),
                ));
            }
        };
    }
    compare!(subjects);
    compare!(retention);
    compare!(storage);
    compare!(discard);
    compare!(max_bytes);
    compare!(max_messages);
    compare!(max_age);
    compare!(max_message_size);
    compare!(max_consumers);
    compare!(num_replicas);
    compare!(duplicate_window);
    fields
}

async fn open_consumer(
    stream: &jetstream::stream::Stream,
    plan: &QueueConsumerPlan,
    mode: QueueStartupMode,
) -> anyhow::Result<jetstream::consumer::PullConsumer> {
    let config = planned_consumer_config(plan)?;
    match mode {
        QueueStartupMode::Development => Ok(stream.create_consumer(config).await?),
        QueueStartupMode::Runtime => {
            let consumer: jetstream::consumer::PullConsumer = stream
                .get_consumer(&plan.durable_name)
                .await
                .map_err(|error| {
                    resource_error(
                        "QUEUE_RESOURCE_MISSING",
                        &plan.durable_name,
                        "consumer",
                        serde_json::json!(plan.durable_name),
                        serde_json::json!(format!("{error:#}")),
                    )
                })?;
            validate_open_consumer(&consumer, plan, &config)?;
            Ok(consumer)
        }
    }
}

fn validate_open_consumer(
    consumer: &jetstream::consumer::PullConsumer,
    plan: &QueueConsumerPlan,
    expected: &jetstream::consumer::pull::Config,
) -> anyhow::Result<()> {
    let actual = &consumer.cached_info().config;
    if let Some((field, expected, actual)) = consumer_config_mismatches(actual, expected)
        .into_iter()
        .next()
    {
        return Err(resource_error(
            "QUEUE_RESOURCE_MISMATCH",
            &plan.durable_name,
            field,
            expected,
            actual,
        ));
    }
    Ok(())
}

async fn open_optional_dormant_consumer(
    stream: &jetstream::stream::Stream,
    plan: &QueueConsumerPlan,
) -> anyhow::Result<Option<jetstream::consumer::PullConsumer>> {
    let consumer: jetstream::consumer::PullConsumer =
        match stream.get_consumer(&plan.durable_name).await {
            Ok(consumer) => consumer,
            Err(_) => return Ok(None),
        };
    let expected = planned_consumer_config(plan)?;
    validate_open_consumer(&consumer, plan, &expected)?;
    Ok(Some(consumer))
}

fn planned_consumer_config(
    plan: &QueueConsumerPlan,
) -> anyhow::Result<jetstream::consumer::pull::Config> {
    Ok(jetstream::consumer::pull::Config {
        durable_name: Some(plan.durable_name.clone()),
        name: Some(plan.durable_name.clone()),
        filter_subject: plan.filter_subject.clone(),
        ack_policy: jetstream::consumer::AckPolicy::Explicit,
        ack_wait: Duration::from_secs(plan.ack_wait_seconds),
        max_deliver: -1,
        max_batch: i64::try_from(plan.max_batch).context("queue max batch does not fit i64")?,
        ..Default::default()
    })
}

fn consumer_config_mismatches(
    actual: &jetstream::consumer::Config,
    expected: &jetstream::consumer::pull::Config,
) -> Vec<(&'static str, serde_json::Value, serde_json::Value)> {
    let values = [
        (
            "durable_name",
            serde_json::json!(expected.durable_name),
            serde_json::json!(actual.durable_name),
        ),
        (
            "filter_subject",
            serde_json::json!(expected.filter_subject),
            serde_json::json!(actual.filter_subject),
        ),
        (
            "ack_policy",
            serde_json::json!(format!("{:?}", expected.ack_policy)),
            serde_json::json!(format!("{:?}", actual.ack_policy)),
        ),
        (
            "ack_wait",
            serde_json::json!(format!("{:?}", expected.ack_wait)),
            serde_json::json!(format!("{:?}", actual.ack_wait)),
        ),
        (
            "max_deliver",
            serde_json::json!(expected.max_deliver),
            serde_json::json!(actual.max_deliver),
        ),
        (
            "max_batch",
            serde_json::json!(expected.max_batch),
            serde_json::json!(actual.max_batch),
        ),
    ];
    values
        .into_iter()
        .filter(|(_, expected, actual)| expected != actual)
        .collect()
}

fn resource_error(
    code: &'static str,
    resource: &str,
    field: &str,
    expected: serde_json::Value,
    actual: serde_json::Value,
) -> anyhow::Error {
    let detail = serde_json::json!({
        "code": code,
        "resource": resource,
        "field": field,
        "expected": expected,
        "actual": actual,
    });
    anyhow!("__CELLD_QUEUE_RESOURCE_ERROR__:{detail}")
}

async fn upsert_stream(
    context: &jetstream::Context,
    config: jetstream::stream::Config,
) -> anyhow::Result<()> {
    let name = config.name.clone();
    let mut last_error = None;
    for attempt in 0..3 {
        match context.create_or_update_stream(config.clone()).await {
            Ok(info) => {
                let actual = info.config;
                if actual.subjects != config.subjects
                    || actual.retention != config.retention
                    || actual.storage != config.storage
                    || actual.discard != config.discard
                    || actual.max_bytes != config.max_bytes
                    || actual.max_messages != config.max_messages
                    || actual.max_age != config.max_age
                    || actual.max_message_size != config.max_message_size
                    || actual.max_consumers != config.max_consumers
                    || actual.num_replicas != config.num_replicas
                    || actual.duplicate_window != config.duplicate_window
                {
                    bail!("JetStream stream {name} did not accept celld's required configuration");
                }
                return Ok(());
            }
            Err(error) => {
                last_error = Some(format!("{error:#}"));
                if attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(50 * (attempt + 1))).await;
                }
            }
        }
    }
    bail!(
        "create or update JetStream stream {name}: {}",
        last_error.unwrap_or_else(|| "unknown error".to_string())
    )
}

fn planned_publish_resource<'a>(
    plan: &'a QueueResourcePlan,
    queue: &str,
) -> Result<&'a QueuePlannedResource, QueuePublishError> {
    plan.resources
        .iter()
        .find(|resource| resource.logical_queue == queue)
        .ok_or_else(|| {
            QueuePublishError::new(
                "QUEUE_CONFIGURATION",
                format!("queue {queue:?} is missing from its runtime resource plan"),
                false,
            )
        })
}

async fn load_publish_lifecycle_record(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    deadline: tokio::time::Instant,
) -> Result<lifecycle::QueueLifecycleRecord, QueuePublishError> {
    ensure_publish_deadline(&resource.logical_queue, "lifecycle observation", deadline)?;
    let loaded = tokio::time::timeout_at(
        deadline,
        nats_lifecycle::load_lifecycle_record(store, plan, resource),
    )
    .await
    .map_err(|_| publish_deadline_error(&resource.logical_queue, "lifecycle observation"))?
    .map_err(|error| {
        QueuePublishError::new(
            "QUEUE_UNAVAILABLE",
            format!(
                "read lifecycle state for queue {:?}: {error}",
                resource.logical_queue
            ),
            true,
        )
    })?;
    let Some((_revision, read)) = loaded else {
        return Err(QueuePublishError::new(
            "QUEUE_CONFIGURATION",
            format!(
                "queue {:?} has no durable lifecycle record",
                resource.logical_queue
            ),
            false,
        ));
    };
    match read {
        lifecycle::QueueLifecycleRead::Valid(record) => Ok(*record),
        lifecycle::QueueLifecycleRead::RepairRequired(repair) => Err(QueuePublishError::new(
            "QUEUE_CONFIGURATION",
            format!(
                "queue {:?} lifecycle state requires repair: {}",
                resource.logical_queue, repair.reason
            ),
            false,
        )),
    }
}

fn publish_materialization_identity(
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    record: &lifecycle::QueueLifecycleRecord,
) -> Result<MaterializationIdentity, QueuePublishError> {
    let desired = lifecycle::desired_config_digest(plan, resource).map_err(|error| {
        QueuePublishError::new(
            "QUEUE_CONFIGURATION",
            format!(
                "derive desired lifecycle configuration for queue {:?}: {error}",
                resource.logical_queue
            ),
            false,
        )
    })?;
    if record.plan_generation != plan.deployment_generation || record.config_digest != desired {
        return Err(QueuePublishError::new(
            "QUEUE_CONFIGURATION",
            format!(
                "queue {:?} lifecycle record does not match the runtime plan",
                resource.logical_queue
            ),
            false,
        ));
    }
    Ok(MaterializationIdentity {
        generation: record.generation,
        config_digest: desired,
    })
}

fn materialization_validation_error(queue: &str, error: anyhow::Error) -> QueuePublishError {
    QueuePublishError::new(
        "QUEUE_UNAVAILABLE",
        format!("queue {queue:?} materialization is not ready: {error:#}"),
        true,
    )
}

async fn validate_landing_materialization(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
    deadline: tokio::time::Instant,
) -> Result<(), QueuePublishError> {
    tokio::time::timeout_at(deadline, validate_stream(context, &resource.primary))
        .await
        .map_err(|_| publish_deadline_error(&resource.logical_queue, "landing-stream validation"))?
        .map_err(|error| materialization_validation_error(&resource.logical_queue, error))?;
    ensure_publish_deadline(
        &resource.logical_queue,
        "landing-stream validation",
        deadline,
    )
}

async fn validate_active_materialization(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
    deadline: tokio::time::Instant,
) -> Result<(), QueuePublishError> {
    let queue = &resource.logical_queue;
    let expected = resource.consumer.as_ref().ok_or_else(|| {
        QueuePublishError::new(
            "QUEUE_CONFIGURATION",
            format!("lifecycle-enabled queue {queue:?} has no consumer plan"),
            false,
        )
    })?;
    let validate = async {
        validate_stream(context, &resource.primary).await?;
        let stream = context
            .get_stream(&resource.primary.name)
            .await
            .with_context(|| format!("open active queue stream {}", resource.primary.name))?;
        let consumer: jetstream::consumer::PullConsumer = stream
            .get_consumer(&expected.durable_name)
            .await
            .map_err(|error| anyhow!("open active consumer {}: {error}", expected.durable_name))?;
        let expected_config = planned_consumer_config(expected)?;
        validate_open_consumer(&consumer, expected, &expected_config)
    };
    tokio::time::timeout_at(deadline, validate)
        .await
        .map_err(|_| publish_deadline_error(queue, "active materialization validation"))?
        .map_err(|error| materialization_validation_error(queue, error))?;
    ensure_publish_deadline(queue, "active materialization validation", deadline)
}

async fn ensure_landing_materialized(
    context: &jetstream::Context,
    planned: &QueuePlannedResource,
    resource: &QueueResource,
    identity: &MaterializationIdentity,
    deadline: tokio::time::Instant,
) -> Result<(), QueuePublishError> {
    let requirement = MaterializationRequirement::Landing {
        config_digest: identity.config_digest.clone(),
    };
    let mut lease = resource
        .materialization
        .acquire(&planned.logical_queue, &requirement, deadline)
        .await?;
    if lease.cached {
        return ensure_publish_deadline(&planned.logical_queue, "landing-stream cache", deadline);
    }
    validate_landing_materialization(context, planned, deadline).await?;
    lease.mark_landing(&identity.config_digest);
    Ok(())
}

async fn wait_for_active_materialization(
    publisher: &QueuePublisherContext,
    planned: &QueuePlannedResource,
    resource: &QueueResource,
    minimum: MaterializationIdentity,
    durable_messages: Option<usize>,
    deadline: tokio::time::Instant,
) -> Result<MaterializationIdentity, QueuePublishError> {
    let store = publisher
        .lifecycle_store
        .as_ref()
        .expect("lifecycle materialization requires its lifecycle store");
    let started = tokio::time::Instant::now();
    let requirement = MaterializationRequirement::Active(minimum.clone());
    let mut lease = match resource
        .materialization
        .acquire(&planned.logical_queue, &requirement, deadline)
        .await
    {
        Ok(lease) => lease,
        Err(error) => {
            publisher.status.record_materialization_barrier(
                &planned.logical_queue,
                "timeout",
                Some(started.elapsed()),
            );
            return Err(error);
        }
    };
    if lease.cached {
        if lease.waited {
            publisher.status.record_materialization_barrier(
                &planned.logical_queue,
                "coalesced",
                None,
            );
        }
        ensure_publish_deadline(&planned.logical_queue, "materialization cache", deadline)?;
        return Ok(lease
            .guard
            .active
            .clone()
            .expect("active requirement was satisfied without an active cache entry"));
    }

    let mut activation_started = false;
    let mut hint_sent = false;
    let mut next_hint_at = tokio::time::Instant::now();
    let result = loop {
        let record =
            match load_publish_lifecycle_record(store, &publisher.plan, planned, deadline).await {
                Ok(record) => record,
                Err(error) => break Err(error),
            };
        let identity = match publish_materialization_identity(&publisher.plan, planned, &record) {
            Ok(identity) => identity,
            Err(error) => break Err(error),
        };
        if identity.generation < minimum.generation {
            break Err(QueuePublishError::new(
                "QUEUE_UNAVAILABLE",
                format!(
                    "queue {:?} lifecycle generation moved backwards",
                    planned.logical_queue
                ),
                true,
            ));
        }
        match publish_lifecycle_disposition(record.state) {
            PublishLifecycleDisposition::Active => {
                if let Err(error) =
                    validate_active_materialization(&publisher.jetstream, planned, deadline).await
                {
                    break Err(error);
                }
                lease.mark_active(identity.clone());
                break Ok(identity);
            }
            PublishLifecycleDisposition::RetainedLanding => {
                if !activation_started {
                    activation_started = true;
                    publisher.status.record_materialization_barrier(
                        &planned.logical_queue,
                        "leader",
                        None,
                    );
                }
                if !hint_sent && tokio::time::Instant::now() >= next_hint_at {
                    if let Some(messages) = durable_messages {
                        hint_sent = emit_activation_hint(
                            &publisher.jetstream,
                            resource,
                            identity.generation,
                            lifecycle::QueueActivationHintKind::DurablePublish,
                            messages,
                            deadline,
                            &publisher.status,
                        )
                        .await;
                        if !hint_sent {
                            next_hint_at =
                                tokio::time::Instant::now() + ACTIVATION_HINT_RETRY_INTERVAL;
                        }
                    }
                }
            }
            PublishLifecycleDisposition::BlockBeforePublish if durable_messages.is_none() => {
                if !activation_started {
                    activation_started = true;
                    publisher.status.record_materialization_barrier(
                        &planned.logical_queue,
                        "leader",
                        None,
                    );
                }
                // Core NATS publish acceptance does not prove that a
                // controller was subscribed. Unlike dormant queues, an
                // absent stream has no durable backlog for polling recovery,
                // so keep the idempotent request alive until lifecycle state
                // itself proves that restoration began.
                if tokio::time::Instant::now() >= next_hint_at {
                    hint_sent |= emit_activation_hint(
                        &publisher.jetstream,
                        resource,
                        identity.generation,
                        lifecycle::QueueActivationHintKind::MaterializationRequest,
                        0,
                        deadline,
                        &publisher.status,
                    )
                    .await;
                    next_hint_at = tokio::time::Instant::now() + ACTIVATION_HINT_RETRY_INTERVAL;
                }
            }
            PublishLifecycleDisposition::BlockBeforePublish => {
                break Err(QueuePublishError::new(
                    "QUEUE_UNAVAILABLE",
                    format!(
                        "queue {:?} entered {} after persistence; activation did not complete",
                        planned.logical_queue,
                        record.state.label()
                    ),
                    true,
                ));
            }
            PublishLifecycleDisposition::FailClosed => {
                break Err(QueuePublishError::new(
                    "QUEUE_CONFIGURATION",
                    format!(
                        "queue {:?} lifecycle state {} fails closed",
                        planned.logical_queue,
                        record.state.label()
                    ),
                    false,
                ));
            }
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            break Err(publish_deadline_error(
                &planned.logical_queue,
                "consumer materialization",
            ));
        }
        tokio::time::sleep_until(deadline.min(now + MATERIALIZATION_POLL_INTERVAL)).await;
    };

    match &result {
        Ok(_) if activation_started => publisher.status.record_materialization_barrier(
            &planned.logical_queue,
            "ready",
            Some(started.elapsed()),
        ),
        Err(error) if error.code == "QUEUE_TIMEOUT" => {
            publisher.status.record_materialization_barrier(
                &planned.logical_queue,
                "timeout",
                Some(started.elapsed()),
            )
        }
        Err(_) => publisher.status.record_materialization_barrier(
            &planned.logical_queue,
            "failed",
            Some(started.elapsed()),
        ),
        Ok(_) => {}
    }
    result
}

/// Establish the only permit that allows a lifecycle-enabled request to touch
/// its raw JetStream data subject. Retained transitional states may use the
/// still-present stream; archive/hibernation states wait behind the barrier
/// and can never fall through to a direct publish.
async fn ensure_materialized(
    publisher: &QueuePublisherContext,
    resource: &QueueResource,
    deadline: tokio::time::Instant,
) -> Result<QueuePublishMaterializationPermit, QueuePublishError> {
    if !resource.policy.lifecycle.dormancy_enabled && !resource.policy.lifecycle.archive_enabled {
        return Ok(QueuePublishMaterializationPermit { identity: None });
    }
    let store = publisher.lifecycle_store.as_ref().ok_or_else(|| {
        QueuePublishError::new(
            "QUEUE_CONFIGURATION",
            format!(
                "queue {:?} requires a lifecycle store at the publisher boundary",
                resource.policy.queue
            ),
            false,
        )
    })?;
    let planned = planned_publish_resource(&publisher.plan, &resource.policy.queue)?;
    let record = load_publish_lifecycle_record(store, &publisher.plan, planned, deadline).await?;
    let identity = publish_materialization_identity(&publisher.plan, planned, &record)?;
    match publish_lifecycle_disposition(record.state) {
        PublishLifecycleDisposition::Active => {
            let ready = wait_for_active_materialization(
                publisher, planned, resource, identity, None, deadline,
            )
            .await?;
            Ok(QueuePublishMaterializationPermit {
                identity: Some(ready),
            })
        }
        PublishLifecycleDisposition::RetainedLanding => {
            ensure_landing_materialized(
                &publisher.jetstream,
                planned,
                resource,
                &identity,
                deadline,
            )
            .await?;
            Ok(QueuePublishMaterializationPermit {
                identity: Some(identity),
            })
        }
        PublishLifecycleDisposition::BlockBeforePublish => {
            let ready = wait_for_active_materialization(
                publisher, planned, resource, identity, None, deadline,
            )
            .await?;
            Ok(QueuePublishMaterializationPermit {
                identity: Some(ready),
            })
        }
        PublishLifecycleDisposition::FailClosed => Err(QueuePublishError::new(
            "QUEUE_CONFIGURATION",
            format!(
                "queue {:?} lifecycle state {} fails closed",
                resource.policy.queue,
                record.state.label()
            ),
            false,
        )),
    }
}

async fn ensure_materialized_after_publish(
    publisher: &QueuePublisherContext,
    resource: &QueueResource,
    permit: &QueuePublishMaterializationPermit,
    durable_messages: usize,
    deadline: tokio::time::Instant,
) -> Result<(), QueuePublishError> {
    let Some(initial) = &permit.identity else {
        return ensure_publish_deadline(&resource.policy.queue, "completion", deadline);
    };
    let store = publisher
        .lifecycle_store
        .as_ref()
        .expect("lifecycle-enabled publish permit requires its lifecycle store");
    let planned = planned_publish_resource(&publisher.plan, &resource.policy.queue)?;
    let record = load_publish_lifecycle_record(store, &publisher.plan, planned, deadline).await?;
    let current = publish_materialization_identity(&publisher.plan, planned, &record)?;
    if current.generation < initial.generation {
        return Err(QueuePublishError::new(
            "QUEUE_UNAVAILABLE",
            format!(
                "queue {:?} lifecycle generation moved backwards after persistence",
                resource.policy.queue
            ),
            true,
        ));
    }
    match publish_lifecycle_disposition(record.state) {
        PublishLifecycleDisposition::Active => {
            wait_for_active_materialization(publisher, planned, resource, current, None, deadline)
                .await?;
        }
        PublishLifecycleDisposition::RetainedLanding => {
            wait_for_active_materialization(
                publisher,
                planned,
                resource,
                current,
                Some(durable_messages),
                deadline,
            )
            .await?;
        }
        PublishLifecycleDisposition::BlockBeforePublish => {
            publisher.status.record_materialization_barrier(
                &resource.policy.queue,
                "blocked",
                None,
            );
            return Err(QueuePublishError::new(
                "QUEUE_UNAVAILABLE",
                format!(
                    "queue {:?} became {} after persistence; publish success is withheld",
                    resource.policy.queue,
                    record.state.label()
                ),
                true,
            ));
        }
        PublishLifecycleDisposition::FailClosed => {
            return Err(QueuePublishError::new(
                "QUEUE_CONFIGURATION",
                format!(
                    "queue {:?} lifecycle state {} fails closed after persistence",
                    resource.policy.queue,
                    record.state.label()
                ),
                false,
            ));
        }
    }
    ensure_publish_deadline(
        &resource.policy.queue,
        "materialization completion",
        deadline,
    )
}

async fn publisher_loop(
    publisher: QueuePublisherContext,
    mut requests: mpsc::Receiver<QueuePublishReq>,
    mut shutdown: watch::Receiver<bool>,
    concurrency: usize,
    reporter: QueueComponentReporter,
) -> anyhow::Result<()> {
    let mut in_flight = JoinSet::new();
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    reporter.transition(QueueComponentState::Idle, None, 0);
    if run_test_failpoint("publisher").await? {
        return Ok(());
    }
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    reporter.stopping();
                    requests.close();
                    break;
                }
            }
            _ = heartbeat.tick() => {
                reporter.pulse(in_flight.len());
            }
            request = requests.recv(), if in_flight.len() < concurrency => {
                let Some(request) = request else { break };
                request.metrics.mark_in_flight();
                reporter.transition(
                    QueueComponentState::Publishing,
                    None,
                    in_flight.len().saturating_add(1),
                );
                let publisher = publisher.clone();
                in_flight.spawn(async move {
                    let result = publish_messages(&publisher, &request).await;
                    let _ = request.reply.send(result);
                });
            }
            Some(result) = in_flight.join_next(), if !in_flight.is_empty() => {
                if let Err(error) = result {
                    return Err(anyhow!("queue publish task failed: {error}"));
                }
                let state = if in_flight.is_empty() {
                    QueueComponentState::Idle
                } else {
                    QueueComponentState::Publishing
                };
                reporter.transition(state, None, in_flight.len());
            }
        }
    }
    while let Some(request) = requests.recv().await {
        request.metrics.mark_in_flight();
        reporter.pulse(in_flight.len().saturating_add(1));
        let result = publish_messages(&publisher, &request).await;
        let _ = request.reply.send(result);
    }
    while let Some(result) = in_flight.join_next().await {
        if let Err(error) = result {
            return Err(anyhow!(
                "queue publish task failed during shutdown: {error}"
            ));
        }
    }
    Ok(())
}

async fn publish_messages(
    publisher: &QueuePublisherContext,
    request: &QueuePublishReq,
) -> Result<(), QueuePublishError> {
    ensure_publish_deadline(&request.queue, "publisher admission", request.deadline)?;
    let resource = publisher.resources.get(&request.queue).ok_or_else(|| {
        publisher.status.record_publish_messages(
            &request.queue,
            request.messages.len(),
            "configuration",
        );
        QueuePublishError::new(
            "QUEUE_CONFIGURATION",
            format!(
                "queue {:?} has no provisioned JetStream stream",
                request.queue
            ),
            false,
        )
    })?;
    if publisher.control.state(&request.queue).ingress {
        publisher
            .status
            .record_publish_messages(&request.queue, request.messages.len(), "paused");
        return Err(QueuePublishError::new(
            "QUEUE_PAUSED",
            format!("queue {:?} ingress is paused", request.queue),
            true,
        ));
    }
    let admission = publisher.activity.admit(&request.queue).map_err(|_| {
        publisher
            .status
            .record_publish_messages(&request.queue, request.messages.len(), "paused");
        QueuePublishError::new(
            "QUEUE_PAUSED",
            format!("queue {:?} ingress is paused", request.queue),
            true,
        )
    })?;
    if run_test_failpoint(&format!("publisher_after_admission:{}", request.queue))
        .await
        .map_err(|error| QueuePublishError::new("QUEUE_INTERNAL", error.to_string(), true))?
        || run_test_failpoint("publisher_after_admission")
            .await
            .map_err(|error| QueuePublishError::new("QUEUE_INTERNAL", error.to_string(), true))?
    {
        return Err(QueuePublishError::new(
            "QUEUE_UNAVAILABLE",
            "publish stopped at the deterministic post-admission seam",
            true,
        ));
    }
    let materialization = ensure_materialized(publisher, resource, request.deadline).await?;
    for (index, message) in request.messages.iter().enumerate() {
        let message_id = &request.event_ids[index];
        if let Err(error) = publish_durable(
            &publisher.jetstream,
            &resource.subject,
            message.clone(),
            message_id,
            &request.queue,
            Some(request.deadline),
            Some(&publisher.status),
        )
        .await
        {
            for _ in request.messages.iter().skip(index + 1) {
                publisher
                    .status
                    .record_publish_message(&request.queue, metric_error_outcome(&error));
            }
            return Err(error);
        }
    }
    ensure_materialized_after_publish(
        publisher,
        resource,
        &materialization,
        request.messages.len(),
        request.deadline,
    )
    .await?;
    ensure_publish_deadline(&request.queue, "publisher completion", request.deadline)?;
    admission.settle();
    Ok(())
}

async fn emit_activation_hint(
    context: &jetstream::Context,
    resource: &QueueResource,
    observed_generation: u64,
    kind: lifecycle::QueueActivationHintKind,
    durable_messages: usize,
    deadline: tokio::time::Instant,
    status: &QueueRuntimeStatus,
) -> bool {
    let hint = lifecycle::QueueActivationHint {
        schema_version: 1,
        kind,
        namespace_digest: resource.namespace_digest.clone(),
        logical_queue: resource.policy.queue.clone(),
        physical_queue: resource.stream_name.clone(),
        observed_generation: Some(observed_generation),
        durable_messages: u64::try_from(durable_messages).unwrap_or(u64::MAX),
        published_at_ms: unix_time_ms(),
    };
    let payload = match serde_json::to_vec(&hint) {
        Ok(payload) => payload,
        Err(error) => {
            status.record_activation_hint(&resource.policy.queue, "encode_failed");
            warn!(
                event = "queue_activation_hint_failed",
                queue = %resource.policy.queue,
                %error,
                "queue activation hint could not be encoded"
            );
            return false;
        }
    };
    match tokio::time::timeout_at(
        deadline,
        context
            .client()
            .publish(resource.activation_hint_subject.clone(), payload.into()),
    )
    .await
    {
        Ok(Ok(())) if tokio::time::Instant::now() < deadline => {
            status.record_activation_hint(&resource.policy.queue, "sent");
            true
        }
        Err(_) | Ok(Ok(())) => {
            status.record_activation_hint(&resource.policy.queue, "deadline");
            warn!(
                event = "queue_activation_hint_failed",
                queue = %resource.policy.queue,
                "queue activation hint exceeded the request deadline"
            );
            false
        }
        Ok(Err(error)) => {
            status.record_activation_hint(&resource.policy.queue, "send_failed");
            warn!(
                event = "queue_activation_hint_failed",
                queue = %resource.policy.queue,
                %error,
                "queue activation hint send failed; the request will retry while its deadline remains"
            );
            false
        }
    }
}

async fn publish_durable(
    context: &jetstream::Context,
    subject: &str,
    payload: Vec<u8>,
    message_id: &str,
    queue: &str,
    request_deadline: Option<tokio::time::Instant>,
    status: Option<&QueueRuntimeStatus>,
) -> Result<(), QueuePublishError> {
    let mut final_timeout = false;
    let mut last_error = String::new();
    for attempt in 0..=PUBLISH_RETRIES {
        let attempt_deadline = match request_deadline {
            Some(deadline) => capped_publish_deadline(
                queue,
                "persistence acknowledgement",
                deadline,
                PUBLISH_TIMEOUT,
            )?,
            None => tokio::time::Instant::now() + PUBLISH_TIMEOUT,
        };
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(async_nats::header::NATS_MESSAGE_ID, message_id);
        let publish = async {
            let ack = context
                .publish_with_headers(subject.to_string(), headers, payload.clone().into())
                .await
                .map_err(|error| format!("{error:#}"))?;
            let exact_failpoint = format!("publisher_ack_after_persist:{queue}:{attempt}");
            if run_test_failpoint(&exact_failpoint)
                .await
                .map_err(|error| format!("{error:#}"))?
                || run_test_failpoint("publisher_ack_after_persist")
                    .await
                    .map_err(|error| format!("{error:#}"))?
            {
                return Err("injected lost persistence-ACK response".to_string());
            }
            ack.await.map_err(|error| format!("{error:#}"))?;
            Ok::<(), String>(())
        };
        let started = tokio::time::Instant::now();
        match tokio::time::timeout_at(attempt_deadline, publish).await {
            Ok(Ok(())) => {
                if let Some(deadline) = request_deadline {
                    ensure_publish_deadline(queue, "persistence acknowledgement", deadline)?;
                }
                if let Some(status) = status {
                    status.record_publish_ack(queue, started.elapsed());
                    status.record_publish_message(queue, "accepted");
                }
                return Ok(());
            }
            Ok(Err(error)) if queue_capacity_error(&error) => {
                if let Some(status) = status {
                    status.record_publish_ack(queue, started.elapsed());
                    status.record_publish_message(queue, "full");
                }
                warn!(
                    event = "queue_capacity_rejected",
                    %queue,
                    %error,
                    "JetStream rejected a queue publish at its storage limit"
                );
                return Err(QueuePublishError::new(
                    "QUEUE_FULL",
                    format!("queue {queue:?} is at its durable storage limit"),
                    true,
                ));
            }
            Ok(Err(error)) => {
                if let Some(status) = status {
                    status.record_publish_ack(queue, started.elapsed());
                }
                final_timeout = false;
                last_error = error;
            }
            Err(_) => {
                if let Some(status) = status {
                    status.record_publish_ack(queue, started.elapsed());
                }
                final_timeout = true;
                last_error = format!(
                    "JetStream ACK exceeded {} seconds",
                    PUBLISH_TIMEOUT.as_secs()
                );
            }
        }
        if attempt < PUBLISH_RETRIES {
            let delay = Duration::from_millis(250_u64 << attempt.min(5));
            warn!(
                event = "queue_publish_retry",
                %queue,
                attempt = attempt + 1,
                delay_ms = delay.as_millis() as u64,
                error = %last_error,
                "retrying an ambiguous queue publish"
            );
            if let Some(deadline) = request_deadline {
                if let Err(error) = publish_retry_delay(queue, deadline, delay).await {
                    final_timeout = true;
                    last_error = error.message;
                    break;
                }
            } else {
                tokio::time::sleep(delay).await;
            }
        }
    }
    let (code, message) = if final_timeout {
        (
            "QUEUE_TIMEOUT",
            format!("timed out waiting for queue {queue:?} persistence ACK"),
        )
    } else {
        (
            "QUEUE_UNAVAILABLE",
            format!("queue {queue:?} publish failed: {last_error}"),
        )
    };
    let error = QueuePublishError::new(code, message, true);
    if let Some(status) = status {
        status.record_publish_message(queue, metric_error_outcome(&error));
    }
    Err(error)
}

fn metric_error_outcome(error: &QueuePublishError) -> &'static str {
    match error.code {
        "QUEUE_FULL" => "full",
        "QUEUE_TIMEOUT" => "timeout",
        "QUEUE_PAUSED" => "paused",
        "QUEUE_CONFIGURATION" => "configuration",
        "QUEUE_OVERLOADED" => "overloaded",
        "QUEUE_UNAVAILABLE" => "unavailable",
        _ => "internal",
    }
}

fn publish_deadline_error(queue: &str, phase: &str) -> QueuePublishError {
    QueuePublishError::new(
        "QUEUE_TIMEOUT",
        format!("queue {queue:?} publish deadline expired during {phase}"),
        true,
    )
}

fn ensure_publish_deadline(
    queue: &str,
    phase: &str,
    deadline: tokio::time::Instant,
) -> Result<(), QueuePublishError> {
    if tokio::time::Instant::now() < deadline {
        Ok(())
    } else {
        Err(publish_deadline_error(queue, phase))
    }
}

fn capped_publish_deadline(
    queue: &str,
    phase: &str,
    deadline: tokio::time::Instant,
    cap: Duration,
) -> Result<tokio::time::Instant, QueuePublishError> {
    ensure_publish_deadline(queue, phase, deadline)?;
    Ok(deadline.min(tokio::time::Instant::now() + cap))
}

async fn publish_retry_delay(
    queue: &str,
    deadline: tokio::time::Instant,
    delay: Duration,
) -> Result<(), QueuePublishError> {
    let now = tokio::time::Instant::now();
    if now + delay >= deadline {
        return Err(publish_deadline_error(queue, "retry backoff"));
    }
    tokio::time::sleep(delay).await;
    ensure_publish_deadline(queue, "retry backoff", deadline)
}

#[allow(clippy::too_many_arguments)]
async fn consumer_loop(
    runtime: RuntimeManager,
    context: jetstream::Context,
    mut consumer: Option<jetstream::consumer::PullConsumer>,
    registration: QueueConsumerRegistration,
    resource: QueueResource,
    settings: QueueSettings,
    mut shutdown: watch::Receiver<bool>,
    reporter: QueueComponentReporter,
    control: QueueControlRegistry,
    status: QueueRuntimeStatus,
    activity: QueueActivityRegistry,
) -> anyhow::Result<()> {
    reporter.transition(QueueComponentState::Idle, None, 0);
    if run_test_failpoint(&format!("consumer:{}", registration.config.queue)).await?
        || run_test_failpoint("consumer").await?
    {
        return Ok(());
    }
    loop {
        if *shutdown.borrow() {
            reporter.stopping();
            return Ok(());
        }
        if control.dispatch_eligibility(&registration.config.queue, &registration.consumer_revision)
            != DispatchEligibility::StartHandler
        {
            // Drop the client handle while fenced. A dormancy controller may
            // delete and later recreate the durable consumer under the same
            // name; resuming must reopen and validate that new materialization.
            consumer = None;
            reporter.transition(QueueComponentState::Idle, None, 0);
            tokio::select! {
                _ = tokio::time::sleep(HEARTBEAT_INTERVAL) => reporter.pulse(0),
                _ = shutdown.changed() => {
                    reporter.stopping();
                    return Ok(());
                }
            }
            continue;
        }
        let pull_phase_timeout = if registration.config.max_batch_timeout == 0 {
            ZERO_TIMEOUT_LONG_POLL + Duration::from_secs(5)
        } else {
            Duration::from_secs(registration.config.max_batch_timeout.saturating_add(5))
        };
        // Reopening a consumer crosses two JetStream management requests and
        // can outlive a short pull deadline while a stream leader is being
        // elected. Keep that dependency wait bounded and visibly alive; a
        // transient election must become a retry, not a false component stall.
        let pull_phase_timeout = if consumer.is_none() {
            pull_phase_timeout.max(PUBLISH_TIMEOUT + Duration::from_secs(5))
        } else {
            pull_phase_timeout
        };
        reporter.transition(QueueComponentState::Pulling, Some(pull_phase_timeout), 0);
        let result = async {
            if consumer.is_none() {
                let opened = with_component_heartbeat(
                    &reporter,
                    0,
                    tokio::time::timeout(PUBLISH_TIMEOUT, async {
                        let stream = context
                            .get_stream(&resource.stream_name)
                            .await
                            .with_context(|| {
                                format!("open queue stream {}", resource.stream_name)
                            })?;
                        let plan = resource
                            .consumer
                            .as_ref()
                            .context("queue consumer plan disappeared from the runtime resource")?;
                        open_consumer(&stream, plan, QueueStartupMode::Runtime).await
                    }),
                )
                .await
                .context("timed out reopening queue consumer after a dependency change")??;
                consumer = Some(opened);
            }
            consume_batch(
                &runtime,
                &context,
                consumer.as_ref().expect("consumer opened above"),
                &registration,
                &resource,
                &settings,
                &mut shutdown,
                &reporter,
                &control,
                &status,
                &activity,
            )
            .await
        }
        .await;
        if let Err(error) = result {
            consumer = None;
            reporter.dependency_unavailable(QueueErrorClass::Connectivity);
            status.record_consumer_batch(&registration.config.queue, "pull_error");
            warn!(
                event = "queue_consumer_error",
                queue = %registration.config.queue,
                script = %registration.script,
                consumer_revision = %registration.consumer_revision,
                %error,
                "queue consumer paused after an error"
            );
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(1)) => {
                    reporter.pulse(0);
                }
                _ = shutdown.changed() => {
                    reporter.stopping();
                    return Ok(());
                },
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn consume_batch(
    runtime: &RuntimeManager,
    context: &jetstream::Context,
    consumer: &jetstream::consumer::PullConsumer,
    registration: &QueueConsumerRegistration,
    resource: &QueueResource,
    settings: &QueueSettings,
    shutdown: &mut watch::Receiver<bool>,
    reporter: &QueueComponentReporter,
    control: &QueueControlRegistry,
    status: &QueueRuntimeStatus,
    activity: &QueueActivityRegistry,
) -> anyhow::Result<()> {
    let config = &registration.config;
    let mut batch = if config.max_batch_timeout == 0 {
        consumer
            .batch()
            .max_messages(1)
            .expires(ZERO_TIMEOUT_LONG_POLL)
            .messages()
            .await
    } else {
        consumer
            .batch()
            .max_messages(config.max_batch_size)
            .expires(Duration::from_secs(config.max_batch_timeout))
            .messages()
            .await
    }
    .with_context(|| format!("pull queue {:?}", config.queue))?;
    let mut pending = Vec::new();
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let next = tokio::select! {
            message = batch.next() => message,
            _ = heartbeat.tick() => {
                reporter.pulse(pending.len());
                if pending.is_empty() && control.state(&config.queue).delivery {
                    return Ok(());
                }
                continue;
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
        };
        let Some(message) = next else { break };
        let message = message.map_err(|error| anyhow!("read queue {:?}: {error}", config.queue))?;
        if let Some(message) = decode_pending_message(message, config, resource, status).await {
            pending.push(message);
        }
    }
    if config.max_batch_timeout == 0 && !pending.is_empty() && pending.len() < config.max_batch_size
    {
        let mut companions = consumer
            .fetch()
            .max_messages(config.max_batch_size - pending.len())
            .messages()
            .await
            .with_context(|| format!("fetch queue {:?} companions", config.queue))?;
        while let Some(message) = companions.next().await {
            let message =
                message.map_err(|error| anyhow!("read queue {:?}: {error}", config.queue))?;
            if let Some(message) = decode_pending_message(message, config, resource, status).await {
                pending.push(message);
            }
        }
    }
    if pending.is_empty() {
        status.record_consumer_batch(&config.queue, "empty");
        reporter.transition(QueueComponentState::Idle, None, 0);
        return Ok(());
    }

    let already_exhausted = config.max_retries.saturating_add(1);
    let observed_at_ms = unix_time_ms();
    let force_expiry = run_test_failpoint(&format!("consumer_expire:{}", config.queue)).await?;
    let mut deliverable = Vec::new();
    for message in pending {
        if force_expiry
            || accounting::message_expired(
                message.timestamp,
                observed_at_ms,
                resource.policy.max_age_seconds,
            )
        {
            reporter.transition(QueueComponentState::Settling, None, 1);
            with_component_heartbeat(
                reporter,
                1,
                dead_letter(
                    context,
                    resource,
                    message,
                    DeliveryFailure {
                        kind: "expired",
                        status: None,
                        detail: format!(
                            "queue message reached its configured max_age_seconds={}",
                            resource.policy.max_age_seconds.unwrap_or_default(),
                        ),
                    },
                    status,
                ),
            )
            .await;
        } else if message.attempts > already_exhausted {
            reporter.transition(QueueComponentState::Settling, None, 1);
            with_component_heartbeat(
                reporter,
                1,
                dead_letter(
                    context,
                    resource,
                    message,
                    DeliveryFailure {
                        kind: "retry_exhausted",
                        status: None,
                        detail: "retry budget was exhausted before DLQ persistence completed"
                            .to_string(),
                    },
                    status,
                ),
            )
            .await;
        } else {
            deliverable.push(message);
        }
    }
    if deliverable.is_empty() {
        status.record_consumer_batch(&config.queue, "dead_lettered");
        reporter.transition(QueueComponentState::Idle, None, 0);
        return Ok(());
    }

    // This non-production seam makes the dangerous interleaving reproducible:
    // the batch is claimed and decoded, but queue_service has not been called.
    // F-003 uses this boundary to change the observed control snapshot and
    // prove that stale work is NAKed instead of invoking the old handler.
    if run_test_failpoint(&format!("consumer_before_dispatch:{}", config.queue)).await?
        || run_test_failpoint("consumer_before_dispatch").await?
    {
        status.record_consumer_batch(&config.queue, "test_before_dispatch");
        reporter.transition(QueueComponentState::Settling, None, deliverable.len());
        for message in deliverable {
            nak_message(&config.queue, &message.message, None, status).await;
            reporter.pulse(0);
        }
        reporter.transition(QueueComponentState::Idle, None, 0);
        return Ok(());
    }

    if control.dispatch_eligibility(&config.queue, &registration.consumer_revision)
        != DispatchEligibility::StartHandler
    {
        status.record_consumer_batch(&config.queue, "control_fenced");
        reporter.transition(QueueComponentState::Settling, None, deliverable.len());
        for message in deliverable {
            nak_message(&config.queue, &message.message, None, status).await;
            reporter.pulse(0);
        }
        reporter.transition(QueueComponentState::Idle, None, 0);
        return Ok(());
    }

    let handler_activity = activity.handler_started(&config.queue);
    let input = QueueEventInput {
        queue: config.queue.clone(),
        messages: deliverable
            .iter()
            .map(|message| QueueEventMessage {
                id: message.id.clone(),
                timestamp_ms: message.timestamp,
                attempts: message.attempts,
                body: message.body.clone(),
            })
            .collect(),
    };
    let dispatch = runtime.queue_service(&registration.script, input);
    tokio::pin!(dispatch);
    let handler_started = tokio::time::Instant::now();
    status.set_consumer_in_flight(&config.queue, deliverable.len());
    reporter.transition(QueueComponentState::Dispatching, None, deliverable.len());
    let mut progress = tokio::time::interval_at(
        tokio::time::Instant::now() + settings.progress_interval,
        settings.progress_interval,
    );
    let outcome = loop {
        tokio::select! {
            response = &mut dispatch => break Some(response),
            _ = heartbeat.tick() => {
                reporter.pulse(deliverable.len());
            }
            _ = progress.tick() => {
                for message in &deliverable {
                    match message.message.ack_with(jetstream::AckKind::Progress).await {
                        Ok(()) => {
                            status.record_progress_ack(&config.queue, "accepted");
                            status.record_consumer_ack(&config.queue, "progress", "accepted");
                        }
                        Err(error) => {
                            status.record_progress_ack(&config.queue, "failed");
                            status.record_consumer_ack(&config.queue, "progress", "failed");
                            warn!(
                                event = "queue_progress_ack_failed",
                                queue = %config.queue,
                                %error,
                                "queue progress ACK failed"
                            );
                        }
                    }
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break None;
                }
            }
        }
    };
    let Some(outcome) = outcome else {
        status.record_handler_duration(&config.queue, "shutdown", handler_started.elapsed());
        status.record_consumer_batch(&config.queue, "shutdown");
        reporter.transition(QueueComponentState::Settling, None, deliverable.len());
        for message in deliverable {
            nak_message(&config.queue, &message.message, None, status).await;
            reporter.pulse(0);
        }
        status.set_consumer_in_flight(&config.queue, 0);
        return Ok(());
    };

    reporter.transition(QueueComponentState::Settling, None, deliverable.len());
    match outcome {
        Ok(result) => {
            let metric_outcome = queue_handler_outcome(&result);
            status.record_handler_duration(
                &config.queue,
                metric_outcome,
                handler_started.elapsed(),
            );
            status.record_consumer_batch(&config.queue, metric_outcome);
            if let Err(error) = validate_event_result(&deliverable, &result) {
                warn!(
                    event = "queue_handler_result_invalid",
                    queue = %config.queue,
                    script = %registration.script,
                    %error,
                    "native queue result was invalid; retrying the entire uncommitted batch"
                );
                settle_failure(
                    context,
                    resource,
                    config,
                    deliverable,
                    DeliveryFailure {
                        kind: "handler_result_invalid",
                        status: None,
                        detail: truncate_detail(&format!("{error:#}")),
                    },
                    reporter,
                    status,
                )
                .await;
            } else {
                if !result.ok {
                    warn!(
                        event = "queue_handler_failed",
                        queue = %config.queue,
                        script = %registration.script,
                        kind = %result.failure_kind.as_deref().unwrap_or("handler_error"),
                        detail = %result.failure_detail.as_deref().unwrap_or("queue handler failed"),
                        "native queue handler failed; retrying untouched messages"
                    );
                }
                let failure = DeliveryFailure {
                    kind: queue_failure_kind(&result),
                    status: None,
                    detail: truncate_detail(
                        result
                            .failure_detail
                            .as_deref()
                            .unwrap_or("queue handler failed"),
                    ),
                };
                let settlement = partition_event_result(deliverable, &result);
                confirm_acks(&config.queue, settlement.acks, reporter, status).await;
                settle_explicit_retries(
                    context,
                    resource,
                    config,
                    settlement.explicit_retries,
                    reporter,
                    status,
                )
                .await;
                if !settlement.failed.is_empty() {
                    settle_failure(
                        context,
                        resource,
                        config,
                        settlement.failed,
                        failure,
                        reporter,
                        status,
                    )
                    .await;
                }
            }
        }
        Err(error) => {
            status.record_handler_duration(
                &config.queue,
                "handler_error",
                handler_started.elapsed(),
            );
            status.record_consumer_batch(&config.queue, "handler_error");
            let detail = truncate_detail(&format!("{error:#}"));
            let failure = DeliveryFailure {
                kind: "dispatch_error",
                status: None,
                detail,
            };
            warn!(
                event = "queue_handler_failed",
                queue = %config.queue,
                script = %registration.script,
                %error,
                "native queue dispatch failed"
            );
            settle_failure(
                context,
                resource,
                config,
                deliverable,
                failure,
                reporter,
                status,
            )
            .await;
        }
    }
    status.set_consumer_in_flight(&config.queue, 0);
    handler_activity.finish();
    reporter.transition(QueueComponentState::Idle, None, 0);
    Ok(())
}

async fn decode_pending_message(
    message: jetstream::Message,
    config: &QueueConsumerConfig,
    resource: &QueueResource,
    status: &QueueRuntimeStatus,
) -> Option<PendingMessage> {
    let info = match message.info() {
        Ok(info) => info,
        Err(error) => {
            warn!(
                event = "queue_malformed_metadata",
                queue = %config.queue,
                %error,
                "terminating a JetStream message without delivery metadata"
            );
            let result = message.ack_with(jetstream::AckKind::Term).await;
            status.record_consumer_ack(
                &config.queue,
                "term",
                if result.is_ok() { "accepted" } else { "failed" },
            );
            return None;
        }
    };
    let body = match serde_json::from_slice(&message.payload) {
        Ok(body) => body,
        Err(error) => {
            warn!(
                event = "queue_non_json_message",
                queue = %config.queue,
                %error,
                "terminating a non-JSON queue message"
            );
            let result = message.ack_with(jetstream::AckKind::Term).await;
            status.record_consumer_ack(
                &config.queue,
                "term",
                if result.is_ok() { "accepted" } else { "failed" },
            );
            return None;
        }
    };
    let attempts = u32::try_from(info.delivered).unwrap_or(u32::MAX);
    let timestamp =
        i64::try_from(info.published.unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX);
    let id = format!("{}:{}", resource.stream_name, info.stream_sequence);
    Some(PendingMessage {
        message,
        id,
        timestamp,
        attempts,
        body,
    })
}

struct EventSettlement {
    acks: Vec<PendingMessage>,
    explicit_retries: Vec<(PendingMessage, Option<u32>)>,
    failed: Vec<PendingMessage>,
}

fn queue_handler_outcome(result: &QueueEventResult) -> &'static str {
    if result.ok {
        return if result.explicit_retries.is_empty() {
            "accepted"
        } else {
            "partial_retry"
        };
    }
    queue_failure_kind(result)
}

fn queue_failure_kind(result: &QueueEventResult) -> &'static str {
    match result.failure_kind.as_deref() {
        Some("handler_throw") => "handler_throw",
        Some("handler_rejection") => "handler_rejection",
        Some("wait_until_rejection") => "wait_until_rejection",
        _ => "handler_error",
    }
}

fn validate_event_result(
    pending: &[PendingMessage],
    result: &QueueEventResult,
) -> anyhow::Result<()> {
    let ids = pending
        .iter()
        .map(|message| message.id.as_str())
        .collect::<HashSet<_>>();
    if ids.len() != pending.len() {
        bail!("queue batch contains duplicate message IDs");
    }
    let mut decisions = HashSet::new();
    for id in &result.explicit_acks {
        if !ids.contains(id.as_str()) {
            bail!("queue handler acknowledged unknown message {id:?}");
        }
        if !decisions.insert(id.as_str()) {
            bail!("queue handler returned duplicate disposition for {id:?}");
        }
    }
    for retry in &result.explicit_retries {
        if !ids.contains(retry.id.as_str()) {
            bail!("queue handler retried unknown message {:?}", retry.id);
        }
        if !decisions.insert(retry.id.as_str()) {
            bail!(
                "queue handler returned conflicting disposition for {:?}",
                retry.id
            );
        }
        if retry
            .delay_seconds
            .is_some_and(|delay| !(1..=86_400).contains(&delay))
        {
            bail!("queue handler returned an invalid retry delay");
        }
    }
    Ok(())
}

fn partition_event_result(
    pending: Vec<PendingMessage>,
    result: &QueueEventResult,
) -> EventSettlement {
    let acks = result.explicit_acks.iter().cloned().collect::<HashSet<_>>();
    let retries = result
        .explicit_retries
        .iter()
        .map(|retry| (retry.id.clone(), retry.delay_seconds))
        .collect::<HashMap<_, _>>();
    let mut settlement = EventSettlement {
        acks: Vec::new(),
        explicit_retries: Vec::new(),
        failed: Vec::new(),
    };
    for message in pending {
        if acks.contains(&message.id) {
            settlement.acks.push(message);
        } else if let Some(delay) = retries.get(&message.id) {
            settlement.explicit_retries.push((message, *delay));
        } else if result.ok {
            settlement.acks.push(message);
        } else {
            settlement.failed.push(message);
        }
    }
    settlement
}

async fn confirm_acks(
    queue: &str,
    pending: Vec<PendingMessage>,
    reporter: &QueueComponentReporter,
    status: &QueueRuntimeStatus,
) {
    let count = pending.len();
    futures_util::stream::iter(pending)
        .for_each_concurrent(ACK_CONFIRMATION_CONCURRENCY, |pending| async move {
            let started = tokio::time::Instant::now();
            if let Err(error) = pending.message.double_ack().await {
                status.record_consumer_ack(queue, "ack", "failed");
                status.record_ack_confirmation(queue, "failed", started.elapsed());
                warn!(
                    event = "queue_ack_confirmation_failed",
                    %queue,
                    message_id = %pending.id,
                    %error,
                    "queue ACK confirmation is ambiguous; message may be redelivered"
                );
            } else {
                status.record_consumer_ack(queue, "ack", "accepted");
                status.record_ack_confirmation(queue, "accepted", started.elapsed());
            }
        })
        .await;
    if count > 0 {
        reporter.pulse(0);
    }
}

async fn settle_explicit_retries(
    context: &jetstream::Context,
    resource: &QueueResource,
    config: &QueueConsumerConfig,
    pending: Vec<(PendingMessage, Option<u32>)>,
    reporter: &QueueComponentReporter,
    status: &QueueRuntimeStatus,
) {
    for (message, delay_seconds) in pending {
        if message.attempts > config.max_retries {
            with_component_heartbeat(
                reporter,
                1,
                dead_letter(
                    context,
                    resource,
                    message,
                    DeliveryFailure {
                        kind: "explicit_retry",
                        status: None,
                        detail: "queue handler explicitly retried the message".to_string(),
                    },
                    status,
                ),
            )
            .await;
        } else {
            let delay = delay_seconds.map(|seconds| Duration::from_secs(u64::from(seconds)));
            warn!(
                event = "queue_delivery_retry",
                queue = %config.queue,
                attempts = message.attempts,
                explicit = true,
                delay_ms = delay.map(|delay| delay.as_millis() as u64).unwrap_or(0),
                "queue message explicitly scheduled for redelivery"
            );
            nak_message(&config.queue, &message.message, delay, status).await;
        }
        reporter.pulse(0);
    }
}

async fn settle_failure(
    context: &jetstream::Context,
    resource: &QueueResource,
    config: &QueueConsumerConfig,
    pending: Vec<PendingMessage>,
    failure: DeliveryFailure,
    reporter: &QueueComponentReporter,
    status: &QueueRuntimeStatus,
) {
    for message in pending {
        if message.attempts > config.max_retries {
            with_component_heartbeat(
                reporter,
                1,
                dead_letter(context, resource, message, failure.clone(), status),
            )
            .await;
        } else {
            let delay = retry_delay(message.attempts);
            warn!(
                event = "queue_delivery_retry",
                queue = %config.queue,
                attempts = message.attempts,
                delay_ms = delay.as_millis() as u64,
                "queue message scheduled for redelivery"
            );
            nak_message(&config.queue, &message.message, Some(delay), status).await;
        }
        reporter.pulse(0);
    }
}

async fn dead_letter(
    context: &jetstream::Context,
    resource: &QueueResource,
    pending: PendingMessage,
    failure: DeliveryFailure,
    status: &QueueRuntimeStatus,
) {
    let terminal_reason = if failure.kind == "expired" {
        "expiry"
    } else {
        "dlq"
    };
    let dead_letter = DeadLetter {
        schema_version: 1,
        source_queue: resource.policy.queue.clone(),
        source_message_id: pending.id.clone(),
        source_published_at: pending.timestamp,
        attempts: pending.attempts,
        failed_at: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(i64::MAX),
        failure_kind: failure.kind,
        failure_status: failure.status,
        failure_detail: truncate_detail(&failure.detail),
        body: pending.body,
    };
    let body = match serde_json::to_vec(&dead_letter) {
        Ok(body) if body.len() <= DLQ_MAX_MESSAGE_BYTES as usize => body,
        Ok(body) => {
            status.record_terminal_record(
                &resource.policy.queue,
                terminal_reason,
                "encoding_failed",
            );
            warn!(
                event = "queue_dlq_encode_failed",
                queue = %resource.policy.queue,
                bytes = body.len(),
                "dead-letter envelope exceeds the DLQ message limit"
            );
            nak_message(
                &resource.policy.queue,
                &pending.message,
                Some(Duration::from_secs(30)),
                status,
            )
            .await;
            return;
        }
        Err(error) => {
            status.record_terminal_record(
                &resource.policy.queue,
                terminal_reason,
                "encoding_failed",
            );
            warn!(
                event = "queue_dlq_encode_failed",
                queue = %resource.policy.queue,
                %error,
                "could not encode dead-letter envelope"
            );
            nak_message(
                &resource.policy.queue,
                &pending.message,
                Some(Duration::from_secs(30)),
                status,
            )
            .await;
            return;
        }
    };
    let message_id = dead_letter_message_id(&pending.id);
    match publish_durable(
        context,
        &resource.dlq_subject,
        body,
        &message_id,
        &resource.policy.queue,
        None,
        None,
    )
    .await
    {
        Ok(()) => {
            status.record_terminal_record(&resource.policy.queue, terminal_reason, "persisted");
            status.record_consumer_ack(&resource.policy.queue, "dlq_publish", "accepted");
            let started = tokio::time::Instant::now();
            if let Err(error) = pending.message.double_ack().await {
                status.record_terminal_record(
                    &resource.policy.queue,
                    terminal_reason,
                    "source_ambiguous",
                );
                status.record_consumer_ack(&resource.policy.queue, "ack", "failed");
                status.record_ack_confirmation(&resource.policy.queue, "failed", started.elapsed());
                warn!(
                    event = "queue_ack_confirmation_failed",
                    queue = %resource.policy.queue,
                    %error,
                    "source ACK confirmation is ambiguous after durable DLQ transfer"
                );
            } else {
                status.record_terminal_record(
                    &resource.policy.queue,
                    terminal_reason,
                    "source_settled",
                );
                status.record_consumer_ack(&resource.policy.queue, "ack", "accepted");
                status.record_ack_confirmation(
                    &resource.policy.queue,
                    "accepted",
                    started.elapsed(),
                );
                warn!(
                    event = "queue_dead_lettered",
                    queue = %resource.policy.queue,
                    source_message_id = %pending.id,
                    attempts = pending.attempts,
                    terminal_reason,
                    "queue message moved to the durable DLQ"
                );
            }
        }
        Err(error) => {
            status.record_terminal_record(
                &resource.policy.queue,
                terminal_reason,
                "persistence_failed",
            );
            status.record_consumer_ack(&resource.policy.queue, "dlq_publish", "failed");
            warn!(
                event = "queue_dlq_publish_failed",
                queue = %resource.policy.queue,
                code = error.code,
                error = %error.message,
                "source retained because DLQ persistence failed"
            );
            nak_message(
                &resource.policy.queue,
                &pending.message,
                Some(Duration::from_secs(30)),
                status,
            )
            .await;
        }
    }
}

async fn nak_message(
    queue: &str,
    message: &jetstream::Message,
    delay: Option<Duration>,
    status: &QueueRuntimeStatus,
) {
    if let Err(error) = message.ack_with(jetstream::AckKind::Nak(delay)).await {
        status.record_consumer_ack(queue, "nak", "failed");
        warn!(
            event = "queue_nak_failed",
            %queue,
            %error,
            "queue negative acknowledgement failed"
        );
    } else {
        status.record_consumer_ack(queue, "nak", "accepted");
    }
}

async fn health_loop(
    context: jetstream::Context,
    status: QueueRuntimeStatus,
    reporter: QueueComponentReporter,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut probe = tokio::time::interval(Duration::from_secs(5));
    probe.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut failing_since = None;
    reporter.transition(QueueComponentState::Idle, None, 0);
    if run_test_failpoint("connectivity").await? {
        return Ok(());
    }
    loop {
        tokio::select! {
            _ = probe.tick() => {
                let started = tokio::time::Instant::now();
                let ok = tokio::time::timeout(Duration::from_secs(3), context.query_account())
                    .await
                    .is_ok_and(|result| result.is_ok());
                status.record_probe(ok, started.elapsed());
                if ok {
                    let recovered = failing_since.take().is_some();
                    reporter.transition(QueueComponentState::Idle, None, 0);
                    if recovered {
                        info!(event = "queue_health_recovered", "NATS queue health recovered");
                    }
                } else {
                    let since = failing_since.get_or_insert_with(tokio::time::Instant::now);
                    if since.elapsed() >= Duration::from_secs(5) {
                        reporter.dependency_unavailable(QueueErrorClass::Connectivity);
                        warn!(event = "queue_health_failed", "NATS queue health probe failed");
                    }
                }
            }
            _ = heartbeat.tick() => {
                reporter.pulse(0);
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    reporter.stopping();
                    return Ok(());
                }
            }
        }
    }
}

fn queue_lease_identity(
    runtime: &QueueRuntimeIdentity,
    lease: QueueLeaseObservation,
    now_ms: u64,
) -> anyhow::Result<control::QueueLeaseIdentity> {
    if lease.node_id != runtime.node_id
        || lease.process_generation != runtime.process_generation
        || lease.probe_public_key != runtime.probe_public_key
        || lease.lease_etag.is_empty()
        || lease.expires_at_ms <= now_ms
    {
        bail!(
            "node lease does not match this queue-control process generation, etag, probe key, or freshness"
        );
    }
    Ok(control::QueueLeaseIdentity {
        node_id: lease.node_id,
        process_generation: lease.process_generation,
        lease_etag: lease.lease_etag,
        probe_public_key: lease.probe_public_key,
        expires_at_ms: lease.expires_at_ms,
    })
}

async fn read_current_queue_lease(
    runtime: &QueueRuntimeAuthority,
) -> anyhow::Result<control::QueueLeaseIdentity> {
    read_current_queue_lease_at(runtime, unix_time_ms()).await
}

async fn read_current_queue_lease_at(
    runtime: &QueueRuntimeAuthority,
    now_ms: u64,
) -> anyhow::Result<control::QueueLeaseIdentity> {
    let lease = runtime
        .lease_reader
        .read_queue_lease(&runtime.node_id)
        .await?
        .context("this process's node lease is not published")?;
    queue_lease_identity(runtime, lease, now_ms)
}

async fn wait_for_current_queue_lease(
    runtime: &QueueRuntimeAuthority,
) -> anyhow::Result<control::QueueLeaseIdentity> {
    let deadline = tokio::time::Instant::now()
        + Duration::from_millis(runtime.lease_ttl_ms.saturating_mul(2).max(5_000));
    loop {
        let error = match read_current_queue_lease(runtime).await {
            Ok(lease) => return Ok(lease),
            Err(error) => error,
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(error.context("wait for queue-control node lease"));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn participant_capabilities(mode: QueueControlMode) -> BTreeSet<String> {
    let mut capabilities = BTreeSet::from([control::QUEUE_CONTROL_CAPABILITY.to_string()]);
    if mode.authority_ready() {
        capabilities.insert(control::QUEUE_CONTROL_AUTHORITY_CAPABILITY.to_string());
    }
    capabilities
}

async fn persist_runtime_record(
    store: &jetstream::kv::Store,
    key: &str,
    bytes: bytes::Bytes,
) -> anyhow::Result<u64> {
    let mut last_error = None;
    for _ in 0..3 {
        match store.put(key, bytes.clone()).await {
            Ok(revision) => {
                let response_seam = if key.starts_with("ack.") {
                    Some("control_ack_after_persist")
                } else if key.starts_with("member.") {
                    Some("membership_after_persist")
                } else {
                    None
                };
                if let Some(response_seam) = response_seam {
                    if run_test_failpoint(response_seam).await? {
                        last_error = Some(format!(
                            "simulated lost persistence response after revision {revision}"
                        ));
                        if let Ok(Some(entry)) = store.entry(key).await {
                            if entry.operation == jetstream::kv::Operation::Put
                                && entry.value == bytes
                            {
                                info!(
                                    event = "queue_control_record_response_recovered",
                                    %key,
                                    revision = entry.revision,
                                    "recovered a persisted signed record after its response was lost"
                                );
                                return Ok(entry.revision);
                            }
                        }
                        continue;
                    }
                }
                return Ok(revision);
            }
            Err(error) => {
                last_error = Some(error.to_string());
                if let Ok(Some(entry)) = store.entry(key).await {
                    if entry.operation == jetstream::kv::Operation::Put && entry.value == bytes {
                        // The publish ACK was lost after persistence.  Reading
                        // the idempotent key proves the exact signed value won.
                        return Ok(entry.revision);
                    }
                }
            }
        }
    }
    bail!(
        "persist signed runtime queue-control record {key}: {}",
        last_error.unwrap_or_else(|| "unknown KV error".to_string())
    )
}

async fn publish_memberships_once(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    runtime: &QueueRuntimeAuthority,
    consumer_revisions: &BTreeMap<String, String>,
) -> anyhow::Result<control::QueueLeaseIdentity> {
    let lease = read_current_queue_lease(runtime).await?;
    let now_ms = unix_time_ms();
    let expires_at_ms = lease
        .expires_at_ms
        .min(now_ms.saturating_add(runtime.lease_ttl_ms.saturating_mul(2) / 3));
    if expires_at_ms <= now_ms.saturating_add(250) {
        bail!("node lease is too close to expiry for a queue membership heartbeat");
    }
    let identity = control::QueueParticipantIdentity {
        node_id: lease.node_id.clone(),
        process_generation: lease.process_generation.clone(),
        lease_etag: lease.lease_etag.clone(),
        session_id: control::participant_session_id(&lease.node_id, &lease.process_generation),
        probe_public_key: lease.probe_public_key.clone(),
    };
    for resource in &plan.resources {
        let mut record = control::QueueParticipantRecord::new(
            plan.namespace_digest.clone(),
            resource.logical_queue.clone(),
            resource.primary.name.clone(),
            identity.clone(),
            participant_capabilities(plan.control_mode),
            consumer_revisions.get(&resource.logical_queue).cloned(),
            now_ms,
            expires_at_ms,
        );
        record.sign_with(&peer_auth::PeerQueueRecordAuth)?;
        let key = control::participant_key(&resource.primary.name, &identity);
        persist_runtime_record(
            store,
            &key,
            bytes::Bytes::from(serde_json::to_vec(&record)?),
        )
        .await?;
    }
    Ok(lease)
}

async fn legacy_control_snapshot(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
) -> anyhow::Result<QueueControlSnapshot> {
    let stream = context
        .get_stream(&resource.primary.name)
        .await
        .with_context(|| {
            format!(
                "read legacy queue-control projection for {:?}",
                resource.logical_queue
            )
        })?;
    Ok(QueueControlSnapshot::from_metadata(
        &stream.cached_info().config.metadata,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn install_and_ack_control(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    runtime: &QueueRuntimeAuthority,
    lease: &control::QueueLeaseIdentity,
    local_consumer_revision: Option<&str>,
    registry: &QueueControlRegistry,
    activity: &QueueActivityRegistry,
    reporter: Option<&QueueComponentReporter>,
) -> anyhow::Result<()> {
    let key = control::control_key(&resource.primary.name);
    let entry = store
        .entry(&key)
        .await
        .with_context(|| format!("direct-get queue-control key {key}"))?
        .with_context(|| format!("queue-control key {key} is missing"))?;
    if entry.operation != jetstream::kv::Operation::Put {
        bail!("queue-control key {key} is deleted or purged");
    }
    let record: control::QueueControlRecord = serde_json::from_slice(&entry.value)
        .with_context(|| format!("decode queue-control key {key}"))?;
    let previous_snapshot = registry.snapshot().remove(&resource.logical_queue);
    let previous = previous_snapshot.as_ref().and_then(|snapshot| {
        Some(control::PriorQueueControl {
            control_epoch: snapshot.control_epoch?,
            committed_revision: snapshot.committed_revision?,
            payload_digest: snapshot.control_digest.as_deref()?,
        })
    });
    record.validate(&control::QueueControlValidationContext {
        namespace_digest: &plan.namespace_digest,
        logical_queue: &resource.logical_queue,
        physical_queue: &resource.primary.name,
        committed_revision: entry.revision,
        previous,
    })?;

    let mut installed = if record.authority_enabled {
        if !plan.control_mode.authority_ready() {
            bail!(
                "KV queue authority activated before this runtime advertised authority readiness"
            );
        }
        if record.compatibility_projection {
            let legacy = legacy_control_snapshot(context, resource).await?;
            let desired = QueuePauseState {
                ingress: record.desired.ingress_paused,
                delivery: record.desired.delivery_paused,
            };
            if legacy.pause != desired
                || legacy.active_consumer_revision != record.desired.active_consumer_revision
            {
                bail!(
                    "authoritative KV control disagrees with the bounded stream-metadata projection"
                );
            }
        }
        QueueControlSnapshot::from_authority(&record, entry.revision, false)
    } else {
        // The record is deliberately inert.  Continue applying legacy
        // metadata, while exposing and ACKing the schema-capability tuple.
        let mut legacy = legacy_control_snapshot(context, resource).await?;
        legacy.control_epoch = Some(record.control_epoch);
        legacy.committed_revision = Some(entry.revision);
        legacy.control_digest = Some(record.payload_digest.clone());
        legacy.operation_id = Some(record.operation_id.clone());
        legacy
    };

    let barrier = activity.install_ingress_control(
        &resource.logical_queue,
        installed.pause.ingress,
        record.control_epoch,
    );
    registry.install(resource.logical_queue.clone(), installed.clone());

    let settle_deadline = tokio::time::Instant::now()
        + Duration::from_millis(runtime.lease_ttl_ms.saturating_mul(3).max(5_000));
    loop {
        let publishers = activity.publisher_snapshot(&resource.logical_queue);
        let handlers = activity.handlers_in_flight(&resource.logical_queue);
        let publisher_ready = !record.desired.ingress_paused
            || barrier.is_some_and(|target| publishers.settled >= target);
        let delivery_ready = !record.desired.delivery_paused || handlers == 0;
        if publisher_ready && delivery_ready {
            let frozen_identity = record
                .participants
                .iter()
                .find(|participant| {
                    participant.node_id == lease.node_id
                        && participant.process_generation == lease.process_generation
                        && participant.session_id
                            == control::participant_session_id(
                                &lease.node_id,
                                &lease.process_generation,
                            )
                })
                .cloned()
                .unwrap_or_else(|| control::QueueParticipantIdentity {
                    node_id: lease.node_id.clone(),
                    process_generation: lease.process_generation.clone(),
                    lease_etag: lease.lease_etag.clone(),
                    session_id: control::participant_session_id(
                        &lease.node_id,
                        &lease.process_generation,
                    ),
                    probe_public_key: lease.probe_public_key.clone(),
                });
            let now_ms = unix_time_ms();
            let consumer_revision_capable = match record.desired.active_consumer_revision.as_deref()
            {
                Some(required) => local_consumer_revision == Some(required),
                None => true,
            };
            let mut ack = control::QueueControlAck::new(
                &record,
                entry.revision,
                frozen_identity.clone(),
                true,
                handlers,
                publishers.accepted,
                publishers.settled,
                barrier,
                consumer_revision_capable,
                now_ms,
                now_ms.saturating_add(runtime.lease_ttl_ms.saturating_mul(3)),
            );
            ack.sign_with(&peer_auth::PeerQueueRecordAuth)?;
            let ack_key = control::ack_key(&resource.primary.name, &frozen_identity);
            persist_runtime_record(
                store,
                &ack_key,
                bytes::Bytes::from(serde_json::to_vec(&ack)?),
            )
            .await?;
            registry.mark_acknowledged(
                &resource.logical_queue,
                record.control_epoch,
                entry.revision,
                &record.payload_digest,
            );
            return Ok(());
        }
        if tokio::time::Instant::now() >= settle_deadline {
            installed = installed.fenced("local publisher or handler barrier did not settle");
            registry.install(resource.logical_queue.clone(), installed);
            bail!("local queue-control barrier did not settle before its freshness deadline");
        }
        if let Some(reporter) = reporter {
            reporter.pulse(
                usize::try_from(publishers.barrier_lag.saturating_add(handlers))
                    .unwrap_or(usize::MAX),
            );
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn bootstrap_distributed_control(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    runtime: &QueueRuntimeAuthority,
    consumer_revisions: &BTreeMap<String, String>,
    registry: &QueueControlRegistry,
    activity: &QueueActivityRegistry,
) -> anyhow::Result<()> {
    wait_for_current_queue_lease(runtime).await?;
    let lease = publish_memberships_once(store, plan, runtime, consumer_revisions).await?;
    for resource in &plan.resources {
        install_and_ack_control(
            context,
            store,
            plan,
            resource,
            runtime,
            &lease,
            consumer_revisions
                .get(&resource.logical_queue)
                .map(String::as_str),
            registry,
            activity,
            None,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn membership_loop(
    store: jetstream::kv::Store,
    plan: Arc<QueueResourcePlan>,
    runtime: QueueRuntimeAuthority,
    consumer_revisions: Arc<BTreeMap<String, String>>,
    registry: QueueControlRegistry,
    activity: QueueActivityRegistry,
    resources: Arc<BTreeMap<String, QueueResource>>,
    reporter: QueueComponentReporter,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let interval_ms = (runtime.lease_ttl_ms / 4).clamp(250, 5_000);
    let mut heartbeat = tokio::time::interval(Duration::from_millis(interval_ms));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    reporter.transition(QueueComponentState::Idle, None, 0);
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                match publish_memberships_once(&store, &plan, &runtime, &consumer_revisions).await {
                    Ok(_) => reporter.transition(QueueComponentState::Idle, None, 0),
                    Err(error) => {
                        for queue in resources.keys() {
                            activity.install_ingress_control(queue, true, u64::MAX);
                        }
                        registry.fence_all("queue membership or node lease is unavailable");
                        reporter.dependency_unavailable(QueueErrorClass::Connectivity);
                        warn!(event = "queue_membership_fenced", %error, "queue membership lost its lease anchor; ingress and delivery are fenced");
                    }
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    reporter.stopping();
                    return Ok(());
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn distributed_lifecycle_loop(
    context: jetstream::Context,
    store: jetstream::kv::Store,
    plan: Arc<QueueResourcePlan>,
    runtime: QueueRuntimeAuthority,
    consumer_revisions: Arc<BTreeMap<String, String>>,
    registry: QueueControlRegistry,
    activity: QueueActivityRegistry,
    reporter: QueueComponentReporter,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let client = context.client();
    let bucket = queue_admin_bucket_name(&plan);
    let mut notifications = futures_util::stream::SelectAll::new();
    for resource in &plan.resources {
        let subject = format!(
            "$KV.{bucket}.{}",
            control::control_key(&resource.primary.name)
        );
        notifications.push(
            client
                .subscribe(subject)
                .await
                .context("subscribe to exact queue-control notification subject")?,
        );
    }
    let refresh_ms = (runtime.lease_ttl_ms / 4).clamp(250, 3_000);
    let mut refresh = tokio::time::interval(Duration::from_millis(refresh_ms));
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    reporter.transition(QueueComponentState::Idle, None, 0);
    loop {
        let refresh_all = tokio::select! {
            _ = refresh.tick() => true,
            notification = notifications.next() => {
                if notification.is_none() {
                    bail!("exact queue-control notification subscriptions ended");
                }
                if run_test_failpoint("control_notification").await? {
                    info!(
                        event = "queue_control_notification_dropped",
                        "dropped a queue-control notification at the deterministic test seam"
                    );
                    false
                } else {
                    true
                }
            }
            _ = heartbeat.tick() => {
                reporter.pulse(0);
                false
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    reporter.stopping();
                    return Ok(());
                }
                false
            }
        };
        if !refresh_all {
            continue;
        }
        let lease = match read_current_queue_lease(&runtime).await {
            Ok(lease) => lease,
            Err(error) => {
                for resource in &plan.resources {
                    activity.install_ingress_control(&resource.logical_queue, true, u64::MAX);
                }
                registry.fence_all("node lease is unavailable during control refresh");
                reporter.dependency_unavailable(QueueErrorClass::Connectivity);
                warn!(event = "queue_control_lease_refresh_failed", %error, "queue control failed closed");
                continue;
            }
        };
        let mut complete = true;
        for resource in &plan.resources {
            if let Err(error) = install_and_ack_control(
                &context,
                &store,
                &plan,
                resource,
                &runtime,
                &lease,
                consumer_revisions
                    .get(&resource.logical_queue)
                    .map(String::as_str),
                &registry,
                &activity,
                Some(&reporter),
            )
            .await
            {
                complete = false;
                activity.install_ingress_control(&resource.logical_queue, true, u64::MAX);
                if let Some(snapshot) = registry.snapshot().remove(&resource.logical_queue) {
                    registry.install(
                        resource.logical_queue.clone(),
                        snapshot.fenced(format!("control refresh failed: {error:#}")),
                    );
                }
                warn!(event = "queue_control_refresh_failed", queue = %resource.logical_queue, %error, "queue control failed closed");
            }
        }
        if complete {
            reporter.transition(QueueComponentState::Idle, None, 0);
        } else {
            reporter.dependency_unavailable(QueueErrorClass::Connectivity);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn idle_observer_loop(
    context: jetstream::Context,
    store: Option<jetstream::kv::Store>,
    plan: Arc<QueueResourcePlan>,
    control: QueueControlRegistry,
    activity: QueueActivityRegistry,
    status: QueueRuntimeStatus,
    reporter: QueueComponentReporter,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    reporter.transition(QueueComponentState::Idle, None, 0);
    if run_test_failpoint("idle_observer").await? {
        return Ok(());
    }
    let started_at_ms = unix_time_ms();
    for resource in &plan.resources {
        status.initialize_lifecycle_activity(&resource.logical_queue, started_at_ms);
    }
    let interval_seconds = plan
        .resources
        .iter()
        .map(|resource| resource.policy.lifecycle.observation_window_seconds)
        .min()
        .unwrap_or(HEARTBEAT_INTERVAL.as_secs())
        .clamp(1, 60);
    let mut observe = tokio::time::interval(Duration::from_secs(interval_seconds));
    observe.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut detectors = plan
        .resources
        .iter()
        .map(|resource| {
            (
                resource.logical_queue.clone(),
                lifecycle::QueueIdleDetector::default(),
            )
        })
        .collect::<BTreeMap<_, _>>();

    loop {
        tokio::select! {
            _ = observe.tick() => {
                // Clear a previous dependency error before calculating the
                // next health sample, so a successful pass can recover.
                reporter.transition(QueueComponentState::Idle, None, 0);
                let mut complete = true;
                for resource in &plan.resources {
                    let detector = detectors
                        .get_mut(&resource.logical_queue)
                        .expect("detector initialized for every planned queue");
                    let result = with_component_heartbeat(
                        &reporter,
                        1,
                        observe_idle_queue(
                            &context,
                            store.as_ref(),
                            &plan,
                            resource,
                            &control,
                            &activity,
                            &status,
                            detector,
                        ),
                    )
                    .await;
                    if let Err(error) = result {
                        complete = false;
                        warn!(
                            event = "queue_idle_observation_failed",
                            queue = %resource.logical_queue,
                            %error,
                            "observe-only queue lifecycle could not obtain complete evidence"
                        );
                    }
                }
                if complete {
                    reporter.transition(QueueComponentState::Idle, None, 0);
                } else {
                    reporter.dependency_unavailable(QueueErrorClass::Connectivity);
                }
            }
            _ = heartbeat.tick() => reporter.pulse(0),
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    reporter.stopping();
                    return Ok(());
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn observe_idle_queue(
    context: &jetstream::Context,
    store: Option<&jetstream::kv::Store>,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    control: &QueueControlRegistry,
    activity: &QueueActivityRegistry,
    status: &QueueRuntimeStatus,
    detector: &mut lifecycle::QueueIdleDetector,
) -> anyhow::Result<()> {
    let now_ms = unix_time_ms();
    // A missing or stale sample must never look like current headroom. Clear
    // the prior observation before each authoritative poll and repopulate each
    // stream only after its lookup succeeds.
    status.clear_capacity_observations(&resource.logical_queue);
    let operation_status = match store {
        Some(store) => hibernation::inspect_current_operation(
            &nats_lifecycle::NatsQueueLifecycleStore::new(store),
            &plan.namespace_digest,
            &resource.logical_queue,
            &resource.primary.name,
        )
        .await
        .with_context(|| {
            format!(
                "inspect hibernation operation for queue {:?}",
                resource.logical_queue
            )
        })?
        .map_or_else(
            hibernation::QueueHibernationOperationStatus::missing,
            |(revision, read)| read.status(revision),
        ),
        None => hibernation::QueueHibernationOperationStatus::unavailable(),
    };
    let loaded = match store {
        Some(store) => nats_lifecycle::load_lifecycle_record(store, plan, resource)
            .await
            .with_context(|| {
                format!(
                    "load lifecycle record for queue {:?}",
                    resource.logical_queue
                )
            })?,
        None => None,
    };
    let Some((revision, read)) = loaded else {
        *detector = lifecycle::QueueIdleDetector::default();
        status.record_lifecycle_observation(
            &resource.logical_queue,
            QueueLifecycleStatusEntry {
                record_status: if store.is_some() {
                    "missing"
                } else {
                    "unavailable"
                },
                state: lifecycle::QueueLifecycleState::RepairRequired,
                generation: None,
                revision: None,
                config_digest: None,
                operation: operation_status,
                observation: lifecycle::QueueIdleDecision::unavailable(
                    now_ms,
                    lifecycle::QueueIdleVeto::RecordUnavailable,
                ),
            },
        );
        if store.is_some() {
            bail!("durable lifecycle record is missing");
        }
        return Ok(());
    };
    let record = match read {
        lifecycle::QueueLifecycleRead::Valid(record) => *record,
        lifecycle::QueueLifecycleRead::RepairRequired(repair) => {
            *detector = lifecycle::QueueIdleDetector::default();
            status.record_lifecycle_observation(
                &resource.logical_queue,
                QueueLifecycleStatusEntry {
                    record_status: repair.reason,
                    state: lifecycle::QueueLifecycleState::RepairRequired,
                    generation: repair.observed_generation,
                    revision: Some(revision),
                    config_digest: None,
                    operation: operation_status,
                    observation: lifecycle::QueueIdleDecision::unavailable(
                        now_ms,
                        lifecycle::QueueIdleVeto::RecordInvalid,
                    ),
                },
            );
            bail!(
                "durable lifecycle record requires repair: {}",
                repair.reason
            );
        }
    };

    if matches!(
        record.state,
        lifecycle::QueueLifecycleState::Archiving
            | lifecycle::QueueLifecycleState::Hibernated
            | lifecycle::QueueLifecycleState::Activating
    ) {
        // Stream and consumer absence is an intentional materialization state
        // across delete/restore crash boundaries. Keep runtime JSON current
        // without turning that absence into a dependency failure or an idle
        // candidate.
        *detector = lifecycle::QueueIdleDetector::default();
        status.record_lifecycle_observation(
            &resource.logical_queue,
            QueueLifecycleStatusEntry {
                record_status: "valid",
                state: record.state,
                generation: Some(record.generation),
                revision: Some(revision),
                config_digest: Some(record.config_digest),
                operation: operation_status,
                observation: lifecycle::QueueIdleDecision::unavailable(
                    now_ms,
                    lifecycle::QueueIdleVeto::LifecycleState,
                ),
            },
        );
        return Ok(());
    }

    let desired_digest = lifecycle::desired_config_digest(plan, resource)
        .context("derive desired lifecycle configuration digest")?;
    let primary = context
        .get_stream(&resource.primary.name)
        .await
        .with_context(|| format!("observe primary stream {}", resource.primary.name))?;
    let (primary_messages, primary_config_matches) = {
        let info = primary.cached_info();
        record_queue_capacity(
            status,
            &resource.logical_queue,
            "primary",
            now_ms,
            info.state.messages,
            resource.primary.max_messages,
            info.state.bytes,
            resource.primary.max_bytes,
        );
        (
            info.state.messages,
            stream_config_mismatches(&info.config, &stream_config(&resource.primary)?).is_empty(),
        )
    };
    let dlq = context
        .get_stream(&resource.dlq.name)
        .await
        .with_context(|| format!("observe DLQ stream {}", resource.dlq.name))?;
    let (dlq_messages, dlq_config_matches) = {
        let info = dlq.cached_info();
        record_queue_capacity(
            status,
            &resource.logical_queue,
            "dlq",
            now_ms,
            info.state.messages,
            resource.dlq.max_messages,
            info.state.bytes,
            resource.dlq.max_bytes,
        );
        (
            info.state.messages,
            stream_config_mismatches(&info.config, &stream_config(&resource.dlq)?).is_empty(),
        )
    };
    let (pending_messages, ack_pending, consumer_config_matches, consumer_materialized) =
        match &resource.consumer {
            Some(expected) => {
                match primary.get_consumer(&expected.durable_name).await {
                    Ok::<jetstream::consumer::PullConsumer, _>(consumer) => {
                        let info = consumer.cached_info();
                        (
                            info.num_pending,
                            info.num_ack_pending,
                            consumer_config_mismatches(
                                &info.config,
                                &planned_consumer_config(expected)?,
                            )
                            .is_empty(),
                            true,
                        )
                    }
                    Err(_) if record.state.permits_absent_consumer() => {
                        // Consumer absence is the durable dormancy postcondition
                        // and can also occur at either adjacent crash boundary.
                        (0, 0, true, false)
                    }
                    Err(error) => {
                        return Err(anyhow!(
                            "observe consumer {}: {error}",
                            expected.durable_name
                        ));
                    }
                }
            }
            None => (0, 0, true, false),
        };
    let resource_config_matches =
        primary_config_matches && dlq_config_matches && consumer_config_matches;
    let sample = lifecycle::QueueIdleSample {
        observed_at_ms: now_ms,
        config_digest: if resource_config_matches {
            desired_digest
        } else {
            format!("resource_mismatch:{desired_digest}")
        },
        activity: status.lifecycle_activity(&resource.logical_queue),
        primary_messages,
        pending_messages,
        ack_pending: u64::try_from(ack_pending).unwrap_or(u64::MAX),
        in_flight: activity.handlers_in_flight(&resource.logical_queue),
        dlq_messages,
        consumer_configured: consumer_materialized,
        control_ready: control.state(&resource.logical_queue) == QueuePauseState::default(),
        healthy: status.ready(),
    };
    let observation = detector.observe(&record, &sample);
    status.record_lifecycle_observation(
        &resource.logical_queue,
        QueueLifecycleStatusEntry {
            record_status: "valid",
            state: record.state,
            generation: Some(record.generation),
            revision: Some(revision),
            config_digest: Some(record.config_digest.clone()),
            operation: operation_status,
            observation,
        },
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn record_queue_capacity(
    status: &QueueRuntimeStatus,
    queue: &str,
    stream: &'static str,
    observed_at_ms: u64,
    messages: u64,
    max_messages: u64,
    bytes: u64,
    max_bytes: u64,
) {
    let observation = accounting::QueueCapacityObservation::new(
        observed_at_ms,
        messages,
        max_messages,
        bytes,
        max_bytes,
    );
    let pressure_changed = status.record_capacity_observation(queue, stream, observation.clone());
    if pressure_changed && observation.pressure.alerts() {
        warn!(
            event = "queue_capacity_pressure",
            %queue,
            stream,
            level = observation.pressure.label(),
            messages,
            max_messages,
            bytes,
            max_bytes,
            recovery_headroom_ratio = observation.recovery_headroom_ratio,
            "queue stream crossed a soft capacity threshold"
        );
    }
}

async fn lifecycle_loop(
    context: jetstream::Context,
    resources: Arc<BTreeMap<String, QueueResource>>,
    control: QueueControlRegistry,
    activity: QueueActivityRegistry,
    reporter: QueueComponentReporter,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    reporter.transition(QueueComponentState::Idle, None, 0);
    if run_test_failpoint("lifecycle").await? {
        return Ok(());
    }
    let mut refresh = tokio::time::interval(Duration::from_secs(1));
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = refresh.tick() => {
                let mut snapshots = BTreeMap::new();
                let mut complete = true;
                for resource in resources.values() {
                    let result = with_component_heartbeat(
                        &reporter,
                        0,
                        context.get_stream(&resource.stream_name),
                    ).await;
                    match result {
                        Ok(stream) => {
                            snapshots.insert(
                                resource.policy.queue.clone(),
                                QueueControlSnapshot::from_metadata(
                                    &stream.cached_info().config.metadata,
                                ),
                            );
                        }
                        Err(error) => {
                            complete = false;
                            warn!(
                                event = "queue_lifecycle_refresh_failed",
                                queue = %resource.policy.queue,
                                %error,
                                "could not refresh fleet-wide queue pause state"
                            );
                        }
                    }
                }
                if complete {
                    for (queue, snapshot) in &snapshots {
                        activity.install_ingress_control(queue, snapshot.pause.ingress, 0);
                    }
                    control.replace(snapshots);
                    reporter.transition(QueueComponentState::Idle, None, 0);
                } else {
                    reporter.dependency_unavailable(QueueErrorClass::Connectivity);
                }
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    reporter.stopping();
                    return Ok(());
                }
            }
        }
    }
}

fn pause_state(metadata: &std::collections::HashMap<String, String>) -> QueuePauseState {
    QueuePauseState {
        ingress: metadata
            .get(PAUSE_INGRESS_METADATA)
            .is_some_and(|value| value == "true"),
        delivery: metadata
            .get(PAUSE_DELIVERY_METADATA)
            .is_some_and(|value| value == "true"),
    }
}

async fn with_component_heartbeat<F, T>(
    reporter: &QueueComponentReporter,
    in_flight: usize,
    future: F,
) -> T
where
    F: Future<Output = T>,
{
    tokio::pin!(future);
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            result = &mut future => return result,
            _ = heartbeat.tick() => reporter.pulse(in_flight),
        }
    }
}

async fn run_test_failpoint(component: &str) -> anyhow::Result<bool> {
    let Ok(configured) = std::env::var("CELLD_QUEUE_TEST_FAILPOINT") else {
        return Ok(false);
    };
    for spec in configured.split(';').filter(|spec| !spec.is_empty()) {
        let Some((target, action)) = spec.rsplit_once(':') else {
            bail!("CELLD_QUEUE_TEST_FAILPOINT must be COMPONENT:return|panic|freeze|drop|lost-response|wait-file=PATH");
        };
        if target != component {
            continue;
        }
        return match action {
            "return" | "drop" | "lost-response" => Ok(true),
            "panic" => panic!("queue component failpoint: {component}"),
            "freeze" => std::future::pending::<anyhow::Result<bool>>().await,
            action if action.starts_with("wait-file=") => {
                let release =
                    PathBuf::from(action.strip_prefix("wait-file=").expect("prefix checked"));
                if release.as_os_str().is_empty() {
                    bail!("CELLD_QUEUE_TEST_FAILPOINT wait-file path must not be empty");
                }
                let mut entered = release.as_os_str().to_os_string();
                entered.push(".entered");
                std::fs::write(PathBuf::from(entered), b"entered\n")
                    .context("write queue failpoint entered marker")?;
                while !release.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(false)
            }
            _ => bail!("CELLD_QUEUE_TEST_FAILPOINT action must be return, panic, freeze, drop, lost-response, or wait-file=PATH"),
        };
    }
    Ok(false)
}

fn retry_delay(attempts: u32) -> Duration {
    let exponent = attempts.saturating_sub(1).min(7);
    Duration::from_millis((250_u64.saturating_mul(1_u64 << exponent)).min(30_000))
}

fn queue_capacity_error(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    error.contains("maximum messages")
        || error.contains("maximum bytes")
        || error.contains("stream limits exceeded")
        || error.contains("resource limits exceeded")
        || error.contains("maximum storage")
}

fn truncate_detail(value: &str) -> String {
    const MAX_DETAIL_BYTES: usize = 1024;
    if value.len() <= MAX_DETAIL_BYTES {
        return value.to_string();
    }
    let mut boundary = MAX_DETAIL_BYTES;
    while !value.is_char_boundary(boundary) {
        boundary -= 1;
    }
    format!("{}…", &value[..boundary])
}

fn dead_letter_message_id(source_message_id: &str) -> String {
    format!("dlq-{}", &digest(source_message_id)[..32])
}

/// Derive a final event identity once, before a request enters the publisher.
///
/// Explicit idempotency keys remain stable across caller retries. Generated
/// request IDs remain stable across every internal activation/publish retry.
pub(crate) fn queue_event_id(
    request_id: &str,
    index: usize,
    idempotency_key: Option<&str>,
) -> String {
    idempotency_key
        .map(|key| format!("evt-{}", &digest(key)[..48]))
        .unwrap_or_else(|| format!("{request_id}-{index}"))
}

fn random_id_prefix() -> String {
    let mut bytes = [0_u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    let mut output = String::with_capacity(32);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

fn environment_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn environment_on(name: &str) -> anyhow::Result<bool> {
    match std::env::var(name).ok().as_deref() {
        None => Ok(false),
        Some(value) if value.eq_ignore_ascii_case("on") => Ok(true),
        Some(value) if value.eq_ignore_ascii_case("off") => Ok(false),
        Some(value) => bail!("{name} must be `on` or `off`, not {value:?}"),
    }
}

fn environment_integer<T>(name: &str, default: T, min: T, max: T) -> anyhow::Result<T>
where
    T: Copy + Ord + std::str::FromStr + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    let value = match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => value
            .parse::<T>()
            .map_err(|error| anyhow!("parse {name}: {error}"))?,
        _ => default,
    };
    if !(min..=max).contains(&value) {
        bail!("{name} must be between {min} and {max}");
    }
    Ok(value)
}

fn nats_endpoint(value: &str) -> String {
    let Ok(url) = url::Url::parse(value) else {
        return "configured NATS endpoint".to_string();
    };
    let Some(host) = url.host_str() else {
        return format!("{}://configured", url.scheme());
    };
    match url.port() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use celld_queue_core::lifecycle::QueueLifecyclePolicy;
    use celld_queue_core::ports::lease::QueueLeaseReadError;

    const TEST_QUEUE_PROBE_KEY: &str =
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    #[derive(Clone)]
    struct FakeQueueLeaseReader {
        result: Result<Option<QueueLeaseObservation>, QueueLeaseReadError>,
    }

    #[async_trait]
    impl QueueLeaseReader for FakeQueueLeaseReader {
        async fn read_queue_lease(
            &self,
            _node_id: &str,
        ) -> Result<Option<QueueLeaseObservation>, QueueLeaseReadError> {
            self.result.clone()
        }
    }

    fn test_queue_runtime_identity() -> QueueRuntimeIdentity {
        QueueRuntimeIdentity {
            node_id: "node-a".to_string(),
            process_generation: "generation-a".to_string(),
            probe_public_key: TEST_QUEUE_PROBE_KEY.to_string(),
            lease_ttl_ms: 30_000,
            continuous_node_lease: true,
        }
    }

    fn test_queue_lease_observation() -> QueueLeaseObservation {
        QueueLeaseObservation {
            node_id: "node-a".to_string(),
            process_generation: "generation-a".to_string(),
            lease_etag: "etag-a".to_string(),
            probe_public_key: TEST_QUEUE_PROBE_KEY.to_string(),
            expires_at_ms: 2_000,
        }
    }

    fn test_queue_runtime_authority(
        result: Result<Option<QueueLeaseObservation>, QueueLeaseReadError>,
    ) -> QueueRuntimeAuthority {
        QueueRuntimeAuthority {
            identity: test_queue_runtime_identity(),
            lease_reader: Arc::new(FakeQueueLeaseReader { result }),
        }
    }

    #[tokio::test]
    async fn injected_queue_lease_reader_preserves_every_fail_closed_fence() {
        let identity = test_queue_runtime_identity();
        validate_queue_runtime_identity(&identity, || Ok(TEST_QUEUE_PROBE_KEY.to_string()))
            .unwrap();
        let mut discontinuous = identity.clone();
        discontinuous.continuous_node_lease = false;
        assert!(validate_queue_runtime_identity(&discontinuous, || {
            Ok(TEST_QUEUE_PROBE_KEY.to_string())
        })
        .is_err());

        let authority = test_queue_runtime_authority(Ok(Some(test_queue_lease_observation())));
        let lease = read_current_queue_lease_at(&authority, 1_000)
            .await
            .unwrap();
        assert_eq!(lease.node_id, "node-a");
        assert_eq!(lease.process_generation, "generation-a");
        assert_eq!(lease.lease_etag, "etag-a");
        assert_eq!(lease.probe_public_key, TEST_QUEUE_PROBE_KEY);
        assert_eq!(lease.expires_at_ms, 2_000);

        let mut wrong_node = test_queue_lease_observation();
        wrong_node.node_id = "node-b".to_string();
        let mut wrong_generation = test_queue_lease_observation();
        wrong_generation.process_generation = "generation-b".to_string();
        let mut missing_etag = test_queue_lease_observation();
        missing_etag.lease_etag.clear();
        let mut wrong_key = test_queue_lease_observation();
        wrong_key.probe_public_key =
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string();
        let mut expired = test_queue_lease_observation();
        expired.expires_at_ms = 1_000;
        for invalid in [
            wrong_node,
            wrong_generation,
            missing_etag,
            wrong_key,
            expired,
        ] {
            let authority = test_queue_runtime_authority(Ok(Some(invalid)));
            assert!(read_current_queue_lease_at(&authority, 1_000)
                .await
                .is_err());
        }

        let missing = test_queue_runtime_authority(Ok(None));
        assert!(read_current_queue_lease_at(&missing, 1_000).await.is_err());
        let unavailable = test_queue_runtime_authority(Err(QueueLeaseReadError::Backend(
            "synthetic outage".to_string(),
        )));
        assert!(read_current_queue_lease_at(&unavailable, 1_000)
            .await
            .is_err());
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct ModelControl<'a> {
        epoch: u64,
        delivery_paused: bool,
        active_consumer: &'a str,
    }

    #[derive(Debug)]
    struct CutoverModel<'a> {
        requested: Option<ModelControl<'a>>,
        committed: ModelControl<'a>,
        observed: ModelControl<'a>,
        complete: Option<ModelControl<'a>>,
    }

    impl<'a> CutoverModel<'a> {
        fn new(initial: ModelControl<'a>) -> Self {
            Self {
                requested: None,
                committed: initial,
                observed: initial,
                complete: None,
            }
        }

        fn request(&mut self, next: ModelControl<'a>) {
            self.requested = Some(next);
        }

        fn commit(&mut self) {
            self.committed = self.requested.expect("cutover must be requested first");
        }

        fn observe(&mut self) {
            self.observed = self.committed;
        }

        fn mark_complete(&mut self) {
            assert_eq!(self.observed, self.committed);
            self.complete = Some(self.committed);
        }

        fn local_dispatch(&self, candidate_consumer: &str) -> DispatchEligibility {
            dispatch_eligibility(
                QueuePauseState {
                    ingress: false,
                    delivery: self.observed.delivery_paused,
                },
                Some(self.observed.active_consumer),
                candidate_consumer,
            )
        }
    }

    fn settings() -> QueueSettings {
        QueueSettings {
            replicas: 3,
            pending_bytes: DEFAULT_PENDING_BYTES,
            publish_concurrency: DEFAULT_PUBLISH_CONCURRENCY,
            publish_deadline: Duration::from_millis(DEFAULT_PUBLISH_DEADLINE_MS),
            ack_wait: Duration::from_secs(60),
            progress_interval: Duration::from_secs(20),
            max_policy_bytes: MAX_MAX_BYTES,
            max_policy_messages: MAX_MAX_MESSAGES,
            max_policy_age_seconds: MAX_MAX_AGE_SECONDS,
            control_mode: QueueControlMode::Legacy,
            compatibility_projection: true,
        }
    }

    #[test]
    fn durable_names_are_stable_and_queue_specific() {
        assert_eq!(durable_name("jobs"), durable_name("jobs"));
        assert_ne!(durable_name("jobs"), durable_name("other"));
    }

    #[test]
    fn lifecycle_publish_disposition_never_bypasses_absent_stream_states() {
        use lifecycle::QueueLifecycleState as State;

        assert_eq!(
            publish_lifecycle_disposition(State::Active),
            PublishLifecycleDisposition::Active
        );
        for state in [State::Quiescing, State::Dormant, State::Activating] {
            assert_eq!(
                publish_lifecycle_disposition(state),
                PublishLifecycleDisposition::RetainedLanding
            );
        }
        for state in [State::Archiving, State::Hibernated] {
            assert_eq!(
                publish_lifecycle_disposition(state),
                PublishLifecycleDisposition::BlockBeforePublish
            );
        }
        for state in [State::RepairRequired, State::Unknown] {
            assert_eq!(
                publish_lifecycle_disposition(state),
                PublishLifecycleDisposition::FailClosed
            );
        }
    }

    #[test]
    fn event_ids_are_fixed_once_and_explicit_keys_survive_caller_retries() {
        let generated = queue_event_id("request-a", 7, None);
        assert_eq!(generated, queue_event_id("request-a", 7, None));
        assert_ne!(generated, queue_event_id("request-b", 7, None));

        let explicit = queue_event_id("request-a", 7, Some("invoice-42"));
        assert_eq!(explicit, queue_event_id("request-b", 0, Some("invoice-42")));
        assert_ne!(explicit, queue_event_id("request-b", 0, Some("invoice-43")));
    }

    #[tokio::test]
    async fn one_materialization_leader_coalesces_one_hundred_waiters() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let barrier = QueueMaterializationBarrier::default();
        let leaders = Arc::new(AtomicUsize::new(0));
        let coalesced = Arc::new(AtomicUsize::new(0));
        let identity = MaterializationIdentity {
            generation: 42,
            config_digest: "a".repeat(64),
        };
        let mut tasks = JoinSet::new();
        for _ in 0..100 {
            let barrier = barrier.clone();
            let leaders = leaders.clone();
            let coalesced = coalesced.clone();
            let identity = identity.clone();
            tasks.spawn(async move {
                let requirement = MaterializationRequirement::Active(identity.clone());
                let mut lease = barrier
                    .acquire(
                        "jobs",
                        &requirement,
                        tokio::time::Instant::now() + Duration::from_secs(2),
                    )
                    .await
                    .unwrap();
                if !lease.cached {
                    leaders.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    lease.mark_active(identity);
                } else if lease.waited {
                    coalesced.fetch_add(1, Ordering::SeqCst);
                }
                assert!(requirement.is_satisfied_by(&lease.guard));
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        assert_eq!(leaders.load(Ordering::SeqCst), 1);
        assert_eq!(coalesced.load(Ordering::SeqCst), 99);
    }

    #[test]
    fn pre_pull_only_rule_violates_the_observed_cutover_fence() {
        let r1 = ModelControl {
            epoch: 1,
            delivery_paused: false,
            active_consumer: "revision-r1",
        };
        let r2 = ModelControl {
            epoch: 2,
            delivery_paused: false,
            active_consumer: "revision-r2",
        };
        let mut cutover = CutoverModel::new(r1);

        // The current implementation admits the pull under R1 and retains that
        // decision all the way to queue_service.
        let cached_pre_pull_decision = cutover.local_dispatch("revision-r1");
        assert_eq!(cached_pre_pull_decision, DispatchEligibility::StartHandler);

        cutover.request(r2);
        assert_eq!(cutover.committed, r1, "request is not commit");
        cutover.commit();
        assert_eq!(cutover.observed, r1, "commit is not local observation");
        cutover.observe();

        // A deliberately broken pre-pull-only rule would start the stale R1
        // handler here. Re-evaluating the pure predicate at dispatch NAKs it.
        assert_eq!(cached_pre_pull_decision, DispatchEligibility::StartHandler);
        assert_eq!(
            cutover.local_dispatch("revision-r1"),
            DispatchEligibility::NakRecoverable
        );
        assert_eq!(
            cutover.local_dispatch("revision-r2"),
            DispatchEligibility::StartHandler
        );

        cutover.mark_complete();
        assert_eq!(cutover.complete, Some(r2));
    }

    #[test]
    fn local_observation_is_not_a_distributed_commit_barrier() {
        let r1 = ModelControl {
            epoch: 7,
            delivery_paused: false,
            active_consumer: "revision-r1",
        };
        let r2 = ModelControl {
            epoch: 8,
            delivery_paused: false,
            active_consumer: "revision-r2",
        };
        let mut cutover = CutoverModel::new(r1);
        cutover.request(r2);
        cutover.commit();

        // Until F-004 defines membership and acknowledgements, an authority
        // commit can precede this node's observation. The local predicate must
        // not be presented as proof of a fleet-wide completion barrier.
        assert_eq!(cutover.committed, r2);
        assert_eq!(cutover.observed, r1);
        assert_eq!(
            cutover.local_dispatch("revision-r1"),
            DispatchEligibility::StartHandler
        );
    }

    fn consumer_config(queue: &str) -> QueueConsumerConfig {
        QueueConsumerConfig {
            queue: queue.to_string(),
            max_batch_size: 10,
            max_batch_timeout: 2,
            max_retries: 3,
        }
    }

    #[test]
    fn consumer_revision_tracks_artifact_and_every_delivery_input() {
        let baseline_config = consumer_config("jobs");
        let baseline =
            QueueConsumerRegistration::new("worker", "artifact-code-a", baseline_config.clone())
                .unwrap();
        let code_change =
            QueueConsumerRegistration::new("worker", "artifact-code-b", baseline_config.clone())
                .unwrap();
        assert_ne!(baseline.consumer_revision, code_change.consumer_revision);

        let mut cases = Vec::new();
        let mut batch_size = baseline_config.clone();
        batch_size.max_batch_size += 1;
        cases.push(batch_size);
        let mut batch_timeout = baseline_config.clone();
        batch_timeout.max_batch_timeout += 1;
        cases.push(batch_timeout);
        let mut retries = baseline_config;
        retries.max_retries += 1;
        cases.push(retries);
        for changed in cases {
            let registration =
                QueueConsumerRegistration::new("worker", "artifact-code-a", changed).unwrap();
            assert_ne!(baseline.consumer_revision, registration.consumer_revision);
        }
    }

    #[test]
    fn resource_generation_and_per_queue_consumer_revisions_are_independent() {
        let options = QueuePlanOptions {
            replicas: 3,
            ack_wait_seconds: 60,
        };
        let jobs = consumer_config("jobs");
        let reports = consumer_config("reports");
        let policies = vec![
            QueuePolicy::defaults("jobs"),
            QueuePolicy::defaults("reports"),
        ];
        let baseline_plan = build_resource_plan(
            "fleet",
            policies.clone(),
            vec![jobs.clone(), reports.clone()],
            options.clone(),
            None,
        )
        .unwrap();

        // Artifact identity is deliberately absent from resource generation,
        // even though the plan carries each revision for control metadata.
        let code_a = QueueConsumerRegistration::new("worker", "artifact-a", jobs.clone()).unwrap();
        let code_b = QueueConsumerRegistration::new("worker", "artifact-b", jobs.clone()).unwrap();
        assert_ne!(code_a.consumer_revision, code_b.consumer_revision);
        let mut code_a_plan = build_resource_plan(
            "fleet",
            policies.clone(),
            vec![jobs.clone(), reports.clone()],
            options.clone(),
            None,
        )
        .unwrap();
        let reports_code_a =
            QueueConsumerRegistration::new("worker", "artifact-a", reports.clone()).unwrap();
        attach_consumer_revisions(&mut code_a_plan, &[code_a.clone(), reports_code_a]).unwrap();
        let mut code_b_plan = build_resource_plan(
            "fleet",
            policies.clone(),
            vec![jobs.clone(), reports.clone()],
            options.clone(),
            None,
        )
        .unwrap();
        let reports_code_b =
            QueueConsumerRegistration::new("worker", "artifact-a", reports.clone()).unwrap();
        attach_consumer_revisions(&mut code_b_plan, &[code_b.clone(), reports_code_b]).unwrap();
        assert_eq!(
            baseline_plan.deployment_generation,
            code_a_plan.deployment_generation
        );
        assert_eq!(
            code_a_plan.deployment_generation,
            code_b_plan.deployment_generation
        );
        assert_ne!(
            code_a_plan.resources[0]
                .consumer
                .as_ref()
                .unwrap()
                .consumer_revision,
            code_b_plan.resources[0]
                .consumer
                .as_ref()
                .unwrap()
                .consumer_revision
        );

        // A topology-only policy change moves the resource generation without
        // redefining either handler revision.
        let mut topology_policies = policies;
        topology_policies[0].max_messages -= 1;
        let topology_plan = build_resource_plan(
            "fleet",
            topology_policies,
            vec![jobs.clone(), reports.clone()],
            options,
            None,
        )
        .unwrap();
        assert_ne!(
            baseline_plan.deployment_generation,
            topology_plan.deployment_generation
        );
        let jobs_before = QueueConsumerRegistration::new("worker", "artifact-a", jobs).unwrap();
        let reports_before =
            QueueConsumerRegistration::new("worker", "artifact-a", reports.clone()).unwrap();
        assert_eq!(jobs_before.consumer_revision, code_a.consumer_revision);

        // Two queues hosted by the same artifact roll independently when only
        // one queue's delivery behavior changes.
        let mut changed_jobs = jobs_before.config.clone();
        changed_jobs.max_retries += 1;
        let jobs_after =
            QueueConsumerRegistration::new("worker", "artifact-a", changed_jobs).unwrap();
        let reports_after =
            QueueConsumerRegistration::new("worker", "artifact-a", reports).unwrap();
        assert_ne!(jobs_before.consumer_revision, jobs_after.consumer_revision);
        assert_eq!(
            reports_before.consumer_revision,
            reports_after.consumer_revision
        );
    }

    #[test]
    fn legacy_resource_plans_remain_inert_during_schema_rollout() {
        let plan = build_resource_plan(
            "fleet",
            vec![QueuePolicy::defaults("jobs")],
            vec![],
            QueuePlanOptions {
                replicas: 3,
                ack_wait_seconds: 60,
            },
            None,
        )
        .unwrap();
        let mut value = serde_json::to_value(&plan).unwrap();
        value.as_object_mut().unwrap().remove("control_mode");
        value
            .as_object_mut()
            .unwrap()
            .remove("compatibility_projection");
        let migrated: QueueResourcePlan = serde_json::from_value(value).unwrap();
        assert_eq!(migrated.control_mode, QueueControlMode::Legacy);
        assert!(migrated.compatibility_projection);
    }

    fn control_snapshot(
        delivery_paused: bool,
        active_consumer_revision: &str,
    ) -> QueueControlSnapshot {
        QueueControlSnapshot {
            pause: QueuePauseState {
                ingress: false,
                delivery: delivery_paused,
            },
            active_consumer_revision: Some(active_consumer_revision.to_string()),
            observed_at: Instant::now(),
            authority_enabled: false,
            control_epoch: None,
            committed_revision: None,
            control_digest: None,
            operation_id: None,
            acknowledged: false,
            fenced_reason: None,
        }
    }

    #[test]
    fn control_registry_replaces_pause_and_revision_atomically() {
        let registry = QueueControlRegistry::default();
        registry.replace(BTreeMap::from([(
            "jobs".to_string(),
            control_snapshot(false, "revision-r1"),
        )]));
        assert_eq!(
            registry.dispatch_eligibility("jobs", "revision-r1"),
            DispatchEligibility::StartHandler
        );

        registry.replace(BTreeMap::from([(
            "jobs".to_string(),
            control_snapshot(true, "revision-r2"),
        )]));
        let observed = registry.snapshot().remove("jobs").unwrap();
        assert!(observed.pause.delivery);
        assert_eq!(
            observed.active_consumer_revision.as_deref(),
            Some("revision-r2")
        );
        assert_eq!(
            registry.dispatch_eligibility("jobs", "revision-r1"),
            DispatchEligibility::NakRecoverable
        );
    }

    #[test]
    fn queue_health_exports_observed_revision_and_snapshot_age() {
        let registry = QueueControlRegistry::default();
        registry.replace(BTreeMap::from([(
            "jobs".to_string(),
            control_snapshot(false, "revision-r1"),
        )]));
        let health = QueueHealth {
            status: QueueRuntimeStatus::new(),
            control: Some(registry),
            activity: None,
        };
        let json = health.json();
        assert_eq!(json["active_consumer_revisions"]["jobs"], "revision-r1");
        assert!(json["control_snapshot_age_seconds"]["jobs"]
            .as_f64()
            .is_some_and(|age| age >= 0.0));
        let metrics = health.openmetrics();
        assert!(metrics.contains(
            "celld_queue_consumer_revision_info{queue=\"jobs\",revision=\"revision-r1\"} 1"
        ));
        assert!(metrics.contains("celld_queue_control_snapshot_age_seconds{queue=\"jobs\"}"));
    }

    #[test]
    fn stream_names_are_stable_and_isolated_by_namespace_and_queue() {
        let policy = QueuePolicy::defaults("jobs");
        let first = queue_resource(&digest("fleet-a"), policy.clone());
        let repeated = queue_resource(&digest("fleet-a"), policy.clone());
        let other_queue = queue_resource(&digest("fleet-a"), QueuePolicy::defaults("other"));
        let other_fleet = queue_resource(&digest("fleet-b"), policy);

        assert_eq!(first.stream_name, repeated.stream_name);
        assert_eq!(first.subject, repeated.subject);
        assert_ne!(first.stream_name, first.dlq_stream_name);
        assert_ne!(first.subject, first.dlq_subject);
        assert_ne!(first.stream_name, other_queue.stream_name);
        assert_ne!(first.stream_name, other_fleet.stream_name);
        assert_ne!(first.subject, other_queue.subject);
        assert_ne!(first.subject, other_fleet.subject);
    }

    #[test]
    fn policy_normalization_rejects_conflicts() {
        let first = QueuePolicy::defaults("jobs");
        let same = first.clone();
        let mut conflicting = first.clone();
        conflicting.max_messages -= 1;

        let normalized =
            normalize_policies(vec![first.clone(), same], settings().policy_limits()).unwrap();
        assert_eq!(normalized.len(), 1);
        assert_eq!(normalized.get("jobs"), Some(&first));

        let error =
            normalize_policies(vec![first, conflicting], settings().policy_limits()).unwrap_err();
        assert!(error.to_string().contains("conflicting policies"));
    }

    #[test]
    fn policy_normalization_enforces_operator_ceilings() {
        let constrained = QueueSettings {
            max_policy_bytes: 2 * MIN_MAX_BYTES,
            max_policy_messages: 50,
            max_policy_age_seconds: 120,
            ..settings()
        };
        let valid = QueuePolicy {
            queue: "jobs".to_string(),
            max_bytes: constrained.max_policy_bytes,
            max_messages: constrained.max_policy_messages,
            max_age_seconds: Some(constrained.max_policy_age_seconds),
            lifecycle: QueueLifecyclePolicy::default(),
        };
        assert!(normalize_policies(vec![valid.clone()], constrained.policy_limits()).is_ok());

        let mut too_many_bytes = valid.clone();
        too_many_bytes.max_bytes += 1;
        assert!(
            normalize_policies(vec![too_many_bytes], constrained.policy_limits())
                .unwrap_err()
                .to_string()
                .contains("CELLD_NATS_POLICY_MAX_BYTES")
        );

        let mut too_many_messages = valid.clone();
        too_many_messages.max_messages += 1;
        assert!(
            normalize_policies(vec![too_many_messages], constrained.policy_limits())
                .unwrap_err()
                .to_string()
                .contains("CELLD_NATS_POLICY_MAX_MESSAGES")
        );

        let mut too_old = valid;
        too_old.max_age_seconds = Some(121);
        assert!(
            normalize_policies(vec![too_old], constrained.policy_limits())
                .unwrap_err()
                .to_string()
                .contains("CELLD_NATS_POLICY_MAX_AGE_S")
        );
    }

    #[test]
    fn retry_delay_uses_bounded_exponential_backoff() {
        assert_eq!(retry_delay(0), Duration::from_millis(250));
        assert_eq!(retry_delay(1), Duration::from_millis(250));
        assert_eq!(retry_delay(2), Duration::from_millis(500));
        assert_eq!(retry_delay(5), Duration::from_secs(4));
        assert_eq!(retry_delay(8), Duration::from_secs(30));
        assert_eq!(retry_delay(u32::MAX), Duration::from_secs(30));
    }

    #[test]
    fn raft_health_requires_a_leader_and_current_replicas() {
        assert!(raft_group_issues(None, 1).is_empty());
        assert!(raft_group_issues(None, 3)
            .iter()
            .any(|issue| issue.contains("no RAFT cluster metadata")));

        let mut cluster = jetstream::stream::ClusterInfo {
            leader: Some("nats-1".to_string()),
            replicas: vec![
                jetstream::stream::PeerInfo {
                    name: "nats-2".to_string(),
                    current: true,
                    ..Default::default()
                },
                jetstream::stream::PeerInfo {
                    name: "nats-3".to_string(),
                    current: true,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        assert!(raft_group_issues(Some(&cluster), 3).is_empty());

        cluster.replicas[0].lag = Some(1);
        assert!(raft_group_issues(Some(&cluster), 3)
            .iter()
            .any(|issue| issue.contains("lag=1")));
        cluster.replicas[0].lag = None;
        cluster.replicas[1].offline = true;
        assert!(raft_group_issues(Some(&cluster), 3)
            .iter()
            .any(|issue| issue.contains("offline=true")));
    }

    #[test]
    fn capacity_errors_are_classified_without_masking_outages() {
        for error in [
            "maximum messages exceeded",
            "Maximum Bytes exceeded",
            "stream limits exceeded for account",
            "resource limits exceeded",
            "maximum storage reached",
        ] {
            assert!(queue_capacity_error(error), "did not classify {error:?}");
        }
        assert!(!queue_capacity_error("no responders available"));
        assert!(!queue_capacity_error("authorization violation"));
        assert!(!queue_capacity_error("publish acknowledgement timed out"));
    }

    #[test]
    fn logical_expiry_requires_a_consumer_and_disables_silent_broker_expiry() {
        let mut policy = QueuePolicy::defaults("expiring");
        policy.max_age_seconds = Some(60);
        let options = QueuePlanOptions {
            replicas: 1,
            ack_wait_seconds: 30,
        };
        let error = build_resource_plan(
            "expiry-test",
            vec![policy.clone()],
            Vec::new(),
            options.clone(),
            None,
        )
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("explicit expiry terminal accounting requires a consumer"));

        let plan = build_resource_plan(
            "expiry-test",
            vec![policy],
            vec![QueueConsumerConfig {
                queue: "expiring".to_string(),
                max_batch_size: 10,
                max_batch_timeout: 1,
                max_retries: 3,
            }],
            options,
            None,
        )
        .unwrap();
        assert_eq!(plan.resources[0].primary.max_age_seconds, 60);
        assert_eq!(
            stream_config(&plan.resources[0].primary).unwrap().max_age,
            Duration::ZERO,
        );
    }

    #[test]
    fn runtime_stream_validation_covers_every_material_field() {
        type StreamConfigMutation = (&'static str, Box<dyn Fn(&mut jetstream::stream::Config)>);
        let planned = QueueStreamPlan {
            name: "CELLD_Q_TEST".to_string(),
            subject: "celld.q.test.jobs".to_string(),
            max_bytes: 10 * 1024 * 1024,
            max_messages: 10_000,
            max_age_seconds: 60,
            max_message_bytes: 128 * 1024,
            replicas: 3,
        };
        let expected = stream_config(&planned).unwrap();
        let cases: [StreamConfigMutation; 11] = [
            (
                "subjects",
                Box::new(|value| value.subjects.push("other".into())),
            ),
            (
                "retention",
                Box::new(|value| value.retention = jetstream::stream::RetentionPolicy::Limits),
            ),
            (
                "storage",
                Box::new(|value| value.storage = jetstream::stream::StorageType::Memory),
            ),
            (
                "discard",
                Box::new(|value| value.discard = jetstream::stream::DiscardPolicy::Old),
            ),
            ("max_bytes", Box::new(|value| value.max_bytes -= 1)),
            ("max_messages", Box::new(|value| value.max_messages -= 1)),
            (
                "max_age",
                Box::new(|value| value.max_age += Duration::from_secs(1)),
            ),
            (
                "max_message_size",
                Box::new(|value| value.max_message_size -= 1),
            ),
            ("max_consumers", Box::new(|value| value.max_consumers += 1)),
            ("num_replicas", Box::new(|value| value.num_replicas -= 1)),
            (
                "duplicate_window",
                Box::new(|value| value.duplicate_window += Duration::from_secs(1)),
            ),
        ];
        for (field, mutate) in cases {
            let mut actual = expected.clone();
            mutate(&mut actual);
            let mismatches = stream_config_mismatches(&actual, &expected);
            assert_eq!(mismatches.len(), 1, "unexpected mismatches for {field}");
            assert_eq!(mismatches[0].0, field);
        }
    }

    #[test]
    fn runtime_consumer_validation_covers_every_material_field() {
        type ConsumerConfigMutation = (&'static str, Box<dyn Fn(&mut jetstream::consumer::Config)>);
        let expected = jetstream::consumer::pull::Config {
            durable_name: Some("jobs".to_string()),
            name: Some("jobs".to_string()),
            filter_subject: "celld.q.test.jobs".to_string(),
            ack_policy: jetstream::consumer::AckPolicy::Explicit,
            ack_wait: Duration::from_secs(60),
            max_deliver: -1,
            max_batch: 100,
            ..Default::default()
        };
        let actual = jetstream::consumer::Config {
            durable_name: expected.durable_name.clone(),
            name: expected.name.clone(),
            filter_subject: expected.filter_subject.clone(),
            ack_policy: expected.ack_policy,
            ack_wait: expected.ack_wait,
            max_deliver: expected.max_deliver,
            max_batch: expected.max_batch,
            ..Default::default()
        };
        let cases: [ConsumerConfigMutation; 6] = [
            (
                "durable_name",
                Box::new(|value| value.durable_name = Some("other".into())),
            ),
            (
                "filter_subject",
                Box::new(|value| value.filter_subject.push_str(".other")),
            ),
            (
                "ack_policy",
                Box::new(|value| value.ack_policy = jetstream::consumer::AckPolicy::None),
            ),
            (
                "ack_wait",
                Box::new(|value| value.ack_wait += Duration::from_secs(1)),
            ),
            ("max_deliver", Box::new(|value| value.max_deliver = 3)),
            ("max_batch", Box::new(|value| value.max_batch -= 1)),
        ];
        for (field, mutate) in cases {
            let mut value = actual.clone();
            mutate(&mut value);
            let mismatches = consumer_config_mismatches(&value, &expected);
            assert_eq!(mismatches.len(), 1, "unexpected mismatches for {field}");
            assert_eq!(mismatches[0].0, field);
        }
    }

    #[test]
    fn dead_letter_envelope_and_message_id_are_stable() {
        let envelope = DeadLetter {
            schema_version: 1,
            source_queue: "jobs".to_string(),
            source_message_id: "CELLD_Q_ABC:42".to_string(),
            source_published_at: 1_786_000_000_000,
            attempts: 4,
            failed_at: 1_786_000_001_000,
            failure_kind: "handler_status",
            failure_status: Some(503),
            failure_detail: "upstream unavailable".to_string(),
            body: serde_json::json!({"jobId": "job-123"}),
        };
        let value = serde_json::to_value(envelope).unwrap();
        assert_eq!(value["schema_version"], 1);
        assert_eq!(value["source_queue"], "jobs");
        assert_eq!(value["source_message_id"], "CELLD_Q_ABC:42");
        assert_eq!(value["attempts"], 4);
        assert_eq!(value["failure_kind"], "handler_status");
        assert_eq!(value["failure_status"], 503);
        assert_eq!(value["body"]["jobId"], "job-123");

        let first = dead_letter_message_id("CELLD_Q_ABC:42");
        assert_eq!(first, dead_letter_message_id("CELLD_Q_ABC:42"));
        assert_ne!(first, dead_letter_message_id("CELLD_Q_ABC:43"));
        assert_eq!(first.len(), "dlq-".len() + 32);
    }

    #[test]
    fn nats_endpoint_never_displays_credentials() {
        assert_eq!(
            nats_endpoint("nats://token:secret@example.test:4222"),
            "nats://example.test:4222"
        );
    }
}
