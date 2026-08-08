// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! NATS JetStream-backed queue bindings.
//!
//! Producers are exposed to Workers as `env.NAME.send()`/`sendBatch()`. Queue
//! consumers receive Cloudflare-compatible native `queue(batch, env, ctx)`
//! events and settle each message independently.

use crate::js::{
    self, QueueEventInput, QueueEventMessage, QueueEventResult, QueuePublishError, QueuePublishReq,
};
use crate::runtime::RuntimeManager;
use anyhow::{anyhow, bail, Context};
use async_nats::{jetstream, ConnectOptions, Event};
use futures_util::{FutureExt, StreamExt};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{info, warn};

mod admin;
mod embedded;
mod status;

pub use admin::handle_queue_command;
pub(crate) use status::QueueRequestMetricGuard;
use status::{QueueComponentId, QueueComponentReporter, QueueComponentState, QueueErrorClass};
pub use status::{QueueRuntimeStatus, HEARTBEAT_INTERVAL};

pub const REQUIRED_FEATURE: &str = "queues-nats-v2";
pub const DEFAULT_MAX_BATCH_SIZE: usize = 10;
pub const DEFAULT_MAX_BATCH_TIMEOUT: u64 = 5;
pub const DEFAULT_MAX_RETRIES: u32 = 3;
pub const DEFAULT_MAX_BYTES: u64 = 10 * 1024 * 1024 * 1024;
pub const DEFAULT_MAX_MESSAGES: u64 = 1_000_000;
pub const MIN_MAX_BYTES: u64 = 1024 * 1024;
pub const MAX_MAX_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
pub const MAX_MAX_MESSAGES: u64 = 100_000_000;
pub const MIN_MAX_AGE_SECONDS: u64 = 60;
pub const MAX_MAX_AGE_SECONDS: u64 = 365 * 24 * 60 * 60;
const DEFAULT_PENDING_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_PUBLISH_CONCURRENCY: usize = 32;
const PUBLISH_CHANNEL_CAPACITY: usize = 256;
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);
const PUBLISH_RETRIES: u32 = 3;
const DUPLICATE_WINDOW: Duration = Duration::from_secs(10 * 60);
const DLQ_MAX_MESSAGE_BYTES: i32 = 256 * 1024;
const PAUSE_INGRESS_METADATA: &str = "celld.pause_ingress";
const PAUSE_DELIVERY_METADATA: &str = "celld.pause_delivery";
const DEPLOYMENT_GENERATION_METADATA: &str = "celld.deployment_generation";
const CONSUMER_GENERATION_METADATA: &str = "celld.consumer_generation";
const ACK_CONFIRMATION_CONCURRENCY: usize = 32;
const ZERO_TIMEOUT_LONG_POLL: Duration = Duration::from_secs(30);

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

    pub fn label(self) -> &'static str {
        match self {
            Self::Nats => "nats",
            Self::Embedded => "embedded",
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

fn default_max_batch_size() -> usize {
    DEFAULT_MAX_BATCH_SIZE
}

fn default_max_batch_timeout() -> u64 {
    DEFAULT_MAX_BATCH_TIMEOUT
}

fn default_max_retries() -> u32 {
    DEFAULT_MAX_RETRIES
}

/// Normalized consumer configuration retained in deployment metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConsumerConfig {
    pub queue: String,
    #[serde(default = "default_max_batch_size")]
    pub max_batch_size: usize,
    #[serde(default = "default_max_batch_timeout")]
    pub max_batch_timeout: u64,
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
}

/// A normalized logical queue and its durable backlog limits. This is stored
/// in deployment metadata so every fleet node provisions the same JetStream
/// stream rather than deriving policy from its local environment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuePolicy {
    pub queue: String,
    pub max_bytes: u64,
    pub max_messages: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_age_seconds: Option<u64>,
}

impl QueuePolicy {
    pub fn defaults(queue: impl Into<String>) -> Self {
        Self {
            queue: queue.into(),
            max_bytes: DEFAULT_MAX_BYTES,
            max_messages: DEFAULT_MAX_MESSAGES,
            max_age_seconds: None,
        }
    }
}

/// A consumer and the co-hosted Worker script that should receive its batch.
#[derive(Debug, Clone)]
pub struct QueueConsumerRegistration {
    pub script: String,
    pub config: QueueConsumerConfig,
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueStreamPlan {
    pub name: String,
    pub subject: String,
    pub max_bytes: u64,
    pub max_messages: u64,
    pub max_age_seconds: u64,
    pub max_message_bytes: i32,
    pub replicas: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueConsumerPlan {
    pub durable_name: String,
    pub filter_subject: String,
    pub ack_wait_seconds: u64,
    pub max_batch: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuePlannedResource {
    pub logical_queue: String,
    pub policy: QueuePolicy,
    pub primary: QueueStreamPlan,
    pub dlq: QueueStreamPlan,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumer: Option<QueueConsumerPlan>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueResourcePlan {
    pub schema_version: u8,
    pub namespace_digest: String,
    pub deployment_generation: String,
    pub resources: Vec<QueuePlannedResource>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueuePlanOptions {
    pub replicas: usize,
    pub ack_wait_seconds: u64,
}

impl QueuePlanOptions {
    fn from_settings(settings: &QueueSettings) -> Self {
        Self {
            replicas: settings.replicas,
            ack_wait_seconds: settings.ack_wait.as_secs(),
        }
    }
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
    ack_wait: Duration,
    progress_interval: Duration,
    max_policy_bytes: u64,
    max_policy_messages: u64,
    max_policy_age_seconds: u64,
}

#[derive(Clone)]
pub struct QueueHealth {
    status: QueueRuntimeStatus,
    pause: Option<QueuePauseRegistry>,
}

impl QueueHealth {
    pub fn healthy(&self) -> bool {
        self.status.ready()
    }

    pub fn ready(&self) -> bool {
        self.status.ready()
    }

    pub fn live(&self) -> bool {
        self.status.live()
    }

    pub fn json(&self) -> serde_json::Value {
        let mut value = self.status.json();
        if let Some(pause) = &self.pause {
            value["pause"] = serde_json::json!(pause.snapshot());
            value["active_consumer_generations"] = serde_json::json!(pause.generation_snapshot());
        }
        value
    }

    pub fn openmetrics(&self) -> String {
        self.status.openmetrics()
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

#[derive(Clone, Default)]
struct QueuePauseRegistry {
    states: Arc<std::sync::RwLock<BTreeMap<String, QueuePauseState>>>,
    generations: Arc<std::sync::RwLock<BTreeMap<String, String>>>,
}

impl QueuePauseRegistry {
    fn state(&self, queue: &str) -> QueuePauseState {
        self.states
            .read()
            .expect("queue pause registry poisoned")
            .get(queue)
            .copied()
            .unwrap_or_default()
    }

    fn replace(&self, states: BTreeMap<String, QueuePauseState>) {
        *self.states.write().expect("queue pause registry poisoned") = states;
    }

    fn replace_generations(&self, generations: BTreeMap<String, String>) {
        *self
            .generations
            .write()
            .expect("queue generation registry poisoned") = generations;
    }

    fn snapshot(&self) -> BTreeMap<String, QueuePauseState> {
        self.states
            .read()
            .expect("queue pause registry poisoned")
            .clone()
    }

    fn generation_snapshot(&self) -> BTreeMap<String, String> {
        self.generations
            .read()
            .expect("queue generation registry poisoned")
            .clone()
    }

    fn consumer_enabled(&self, queue: &str, generation: &str) -> bool {
        self.generations
            .read()
            .expect("queue generation registry poisoned")
            .get(queue)
            .is_some_and(|active| active == generation)
    }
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

/// Connect to NATS, provision one bounded R3 stream and DLQ per logical
/// queue, install the bounded publisher, and start durable pull consumers.
pub async fn start(
    backend: QueueBackend,
    runtime: RuntimeManager,
    namespace: &str,
    policies: Vec<QueuePolicy>,
    consumers: Vec<QueueConsumerRegistration>,
    production: bool,
) -> anyhow::Result<QueueManager> {
    for registration in &consumers {
        runtime.require_queue_handler(&registration.script)?;
    }
    match backend {
        QueueBackend::Nats => start_nats(runtime, namespace, policies, consumers, production).await,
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
) -> anyhow::Result<QueueManager> {
    if namespace.is_empty() || namespace.len() > 128 {
        bail!("queue namespace must contain 1-128 bytes");
    }
    if production && std::env::var_os("CELLD_QUEUE_TEST_FAILPOINT").is_some() {
        bail!("CELLD_QUEUE_TEST_FAILPOINT is unavailable in production mode");
    }
    let settings = QueueSettings::from_environment()?;
    let startup_mode = QueueStartupMode::from_environment(production)?;
    let policy_map = normalize_policies(policies, &settings)?;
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
    let generation = std::env::var("CELLD_QUEUE_DEPLOYMENT_GENERATION")
        .ok()
        .filter(|value| !value.trim().is_empty());
    let plan = build_resource_plan(
        namespace,
        policy_map.values().cloned().collect(),
        consumers
            .iter()
            .map(|registration| registration.config.clone())
            .collect(),
        QueuePlanOptions::from_settings(&settings),
        generation,
    )?;

    let status = QueueRuntimeStatus::new();
    let pause = QueuePauseRegistry::default();
    let health = QueueHealth {
        status: status.clone(),
        pause: Some(pause.clone()),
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
                reconcile_resource(&context, planned, &plan.deployment_generation).await?
            }
            QueueStartupMode::Runtime => validate_resource(&context, planned).await?,
        }
        let resource = resource_from_plan(planned);
        resources.insert(resource.policy.queue.clone(), resource);
    }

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
        let consumer = open_consumer(&stream, planned, startup_mode)
            .await
            .with_context(|| format!("open consumer for queue {:?}", registration.config.queue))?;
        initialized.push((consumer, registration, resource));
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (publish_tx, publish_rx) = mpsc::channel(PUBLISH_CHANNEL_CAPACITY);
    let pending = Arc::new(Semaphore::new(settings.pending_bytes));
    let id_prefix = Arc::<str>::from(random_id_prefix());
    if !js::set_queue_publisher(publish_tx, pending, id_prefix, status.clone()) {
        bail!("queue publisher was already initialized");
    }

    let resources = Arc::new(resources);
    let mut initial_pause = BTreeMap::new();
    let mut initial_generations = BTreeMap::new();
    for resource in resources.values() {
        let stream = context
            .get_stream(&resource.stream_name)
            .await
            .with_context(|| format!("open queue stream {}", resource.stream_name))?;
        let metadata = &stream.cached_info().config.metadata;
        initial_pause.insert(resource.policy.queue.clone(), pause_state(metadata));
        if seen_consumers.contains(&resource.policy.queue) {
            let generation = metadata
                .get(CONSUMER_GENERATION_METADATA)
                .filter(|generation| validate_generation(generation).is_ok())
                .ok_or_else(|| {
                    resource_error(
                        "QUEUE_RESOURCE_MISMATCH",
                        &resource.stream_name,
                        CONSUMER_GENERATION_METADATA,
                        serde_json::json!("a valid active consumer generation"),
                        serde_json::json!(metadata.get(CONSUMER_GENERATION_METADATA)),
                    )
                })?;
            initial_generations.insert(resource.policy.queue.clone(), generation.clone());
        }
    }
    pause.replace(initial_pause);
    pause.replace_generations(initial_generations);
    let deployment_generation = Arc::<str>::from(plan.deployment_generation.clone());
    let mut tasks = JoinSet::new();
    let publisher_id = QueueComponentId::publisher();
    let publisher_status = status.register(publisher_id.clone());
    tasks.spawn(named_task(
        publisher_id,
        publisher_loop(
            context.clone(),
            resources.clone(),
            publish_rx,
            shutdown_rx.clone(),
            settings.publish_concurrency,
            publisher_status,
            pause.clone(),
            status.clone(),
        ),
    ));
    let lifecycle_id = QueueComponentId::lifecycle();
    let lifecycle_status = status.register(lifecycle_id.clone());
    tasks.spawn(named_task(
        lifecycle_id,
        lifecycle_loop(
            context.clone(),
            resources.clone(),
            pause.clone(),
            lifecycle_status,
            shutdown_rx.clone(),
        ),
    ));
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
                pause.clone(),
                deployment_generation.clone(),
                status.clone(),
            ),
        ));
    }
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
        Ok(Self {
            replicas,
            pending_bytes,
            publish_concurrency,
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
        })
    }
}

fn normalize_policies(
    policies: Vec<QueuePolicy>,
    settings: &QueueSettings,
) -> anyhow::Result<BTreeMap<String, QueuePolicy>> {
    let mut normalized = BTreeMap::new();
    for policy in policies {
        validate_policy(&policy, settings)?;
        match normalized.get(&policy.queue) {
            Some(existing) if existing != &policy => {
                bail!(
                    "queue {:?} has conflicting policies across co-hosted deployments",
                    policy.queue
                )
            }
            Some(_) => {}
            None => {
                normalized.insert(policy.queue.clone(), policy);
            }
        }
    }
    Ok(normalized)
}

fn validate_policy(policy: &QueuePolicy, settings: &QueueSettings) -> anyhow::Result<()> {
    if policy.queue.is_empty() || policy.queue.len() > 128 {
        bail!("queue policy name must contain 1-128 bytes");
    }
    if !(MIN_MAX_BYTES..=MAX_MAX_BYTES).contains(&policy.max_bytes) {
        bail!("queue {:?} max_bytes is outside celld limits", policy.queue);
    }
    if policy.max_bytes > settings.max_policy_bytes {
        bail!(
            "queue {:?} max_bytes={} exceeds CELLD_NATS_POLICY_MAX_BYTES={}",
            policy.queue,
            policy.max_bytes,
            settings.max_policy_bytes
        );
    }
    if !(1..=MAX_MAX_MESSAGES).contains(&policy.max_messages) {
        bail!(
            "queue {:?} max_messages is outside celld limits",
            policy.queue
        );
    }
    if policy.max_messages > settings.max_policy_messages {
        bail!(
            "queue {:?} max_messages={} exceeds CELLD_NATS_POLICY_MAX_MESSAGES={}",
            policy.queue,
            policy.max_messages,
            settings.max_policy_messages
        );
    }
    if let Some(max_age) = policy.max_age_seconds {
        if !(MIN_MAX_AGE_SECONDS..=MAX_MAX_AGE_SECONDS).contains(&max_age) {
            bail!(
                "queue {:?} max_age_seconds is outside celld limits",
                policy.queue
            );
        }
        if max_age > settings.max_policy_age_seconds {
            bail!(
                "queue {:?} max_age_seconds={} exceeds CELLD_NATS_POLICY_MAX_AGE_S={}",
                policy.queue,
                max_age,
                settings.max_policy_age_seconds
            );
        }
    }
    Ok(())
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
    let queue_hash = digest(&policy.queue);
    let suffix = format!(
        "{}_{}",
        namespace_hash[..12].to_ascii_uppercase(),
        queue_hash[..12].to_ascii_uppercase()
    );
    let token = format!("{}.{}", &namespace_hash[..24], &queue_hash[..32]);
    QueueResource {
        policy,
        stream_name: format!("CELLD_Q_{suffix}"),
        subject: format!("celld.q.{token}"),
        dlq_stream_name: format!("CELLD_DLQ_{suffix}"),
        dlq_subject: format!("celld.dlq.{token}"),
    }
}

pub fn build_resource_plan(
    namespace: &str,
    policies: Vec<QueuePolicy>,
    consumers: Vec<QueueConsumerConfig>,
    options: QueuePlanOptions,
    generation: Option<String>,
) -> anyhow::Result<QueueResourcePlan> {
    if namespace.is_empty() || namespace.len() > 128 {
        bail!("queue namespace must contain 1-128 bytes");
    }
    if !(1..=5).contains(&options.replicas) {
        bail!("queue plan replicas must be between 1 and 5");
    }
    if !(3..=600).contains(&options.ack_wait_seconds) {
        bail!("queue plan ack_wait_seconds must be between 3 and 600");
    }
    let namespace_digest = digest(namespace);
    let mut policy_map = BTreeMap::new();
    for policy in policies {
        if policy_map.insert(policy.queue.clone(), policy).is_some() {
            bail!("queue plan contains duplicate policy names");
        }
    }
    let mut consumer_map = BTreeMap::new();
    for consumer in consumers {
        validate_consumer(&consumer)?;
        if !policy_map.contains_key(&consumer.queue) {
            bail!("queue {:?} has a consumer but no policy", consumer.queue);
        }
        if consumer_map
            .insert(consumer.queue.clone(), consumer)
            .is_some()
        {
            bail!("queue plan contains duplicate consumers");
        }
    }
    let resources = policy_map
        .into_values()
        .map(|policy| {
            let resource = queue_resource(&namespace_digest, policy.clone());
            let max_bytes = policy.max_bytes;
            let max_messages = policy.max_messages;
            let max_age_seconds = policy.max_age_seconds.unwrap_or_default();
            let stream = |name: String, subject: String, max_message_bytes| QueueStreamPlan {
                name,
                subject,
                max_bytes,
                max_messages,
                max_age_seconds,
                max_message_bytes,
                replicas: options.replicas,
            };
            let consumer = consumer_map
                .get(&policy.queue)
                .map(|consumer| QueueConsumerPlan {
                    durable_name: durable_name(&policy.queue),
                    filter_subject: resource.subject.clone(),
                    ack_wait_seconds: options.ack_wait_seconds,
                    max_batch: consumer.max_batch_size,
                });
            QueuePlannedResource {
                logical_queue: policy.queue.clone(),
                policy,
                primary: stream(resource.stream_name, resource.subject, 128 * 1024),
                dlq: QueueStreamPlan {
                    max_age_seconds: 0,
                    ..stream(
                        resource.dlq_stream_name,
                        resource.dlq_subject,
                        DLQ_MAX_MESSAGE_BYTES,
                    )
                },
                consumer,
            }
        })
        .collect::<Vec<_>>();
    let computed = digest(&serde_json::to_string(&resources)?)[..24].to_string();
    let deployment_generation = generation.unwrap_or(computed);
    validate_generation(&deployment_generation)?;
    Ok(QueueResourcePlan {
        schema_version: 1,
        namespace_digest,
        deployment_generation,
        resources,
    })
}

fn validate_generation(generation: &str) -> anyhow::Result<()> {
    if generation.is_empty()
        || generation.len() > 128
        || !generation
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        bail!("queue deployment generation must use 1-128 letters, digits, `.`, `_`, or `-`");
    }
    Ok(())
}

fn resource_from_plan(resource: &QueuePlannedResource) -> QueueResource {
    QueueResource {
        policy: resource.policy.clone(),
        stream_name: resource.primary.name.clone(),
        subject: resource.primary.subject.clone(),
        dlq_stream_name: resource.dlq.name.clone(),
        dlq_subject: resource.dlq.subject.clone(),
    }
}

async fn reconcile_resource(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
    generation: &str,
) -> anyhow::Result<()> {
    let mut primary = stream_config(&resource.primary)?;
    if let Ok(existing) = context.get_stream(&resource.primary.name).await {
        primary
            .metadata
            .extend(existing.cached_info().config.metadata.clone());
    }
    primary.metadata.insert(
        DEPLOYMENT_GENERATION_METADATA.to_string(),
        generation.to_string(),
    );
    if resource.consumer.is_some() {
        primary
            .metadata
            .entry(CONSUMER_GENERATION_METADATA.to_string())
            .or_insert_with(|| generation.to_string());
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
        max_age: Duration::from_secs(plan.max_age_seconds),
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
    let config = jetstream::consumer::pull::Config {
        durable_name: Some(plan.durable_name.clone()),
        name: Some(plan.durable_name.clone()),
        filter_subject: plan.filter_subject.clone(),
        ack_policy: jetstream::consumer::AckPolicy::Explicit,
        ack_wait: Duration::from_secs(plan.ack_wait_seconds),
        max_deliver: -1,
        max_batch: i64::try_from(plan.max_batch).context("queue max batch does not fit i64")?,
        ..Default::default()
    };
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
            let actual = &consumer.cached_info().config;
            for (field, expected, actual) in consumer_config_mismatches(actual, &config) {
                return Err(resource_error(
                    "QUEUE_RESOURCE_MISMATCH",
                    &plan.durable_name,
                    field,
                    expected,
                    actual,
                ));
            }
            Ok(consumer)
        }
    }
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

async fn publisher_loop(
    context: jetstream::Context,
    resources: Arc<BTreeMap<String, QueueResource>>,
    mut requests: mpsc::Receiver<QueuePublishReq>,
    mut shutdown: watch::Receiver<bool>,
    concurrency: usize,
    reporter: QueueComponentReporter,
    pause: QueuePauseRegistry,
    status: QueueRuntimeStatus,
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
                let context = context.clone();
                let resources = resources.clone();
                let pause = pause.clone();
                let status = status.clone();
                in_flight.spawn(async move {
                    let result = publish_messages(
                        &context,
                        &resources,
                        &pause,
                        &request,
                        &status,
                    )
                    .await;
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
        let result = publish_messages(&context, &resources, &pause, &request, &status).await;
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
    context: &jetstream::Context,
    resources: &BTreeMap<String, QueueResource>,
    pause: &QueuePauseRegistry,
    request: &QueuePublishReq,
    status: &QueueRuntimeStatus,
) -> Result<(), QueuePublishError> {
    let resource = resources.get(&request.queue).ok_or_else(|| {
        status.record_publish_messages(&request.queue, request.messages.len(), "configuration");
        QueuePublishError::new(
            "QUEUE_CONFIGURATION",
            format!(
                "queue {:?} has no provisioned JetStream stream",
                request.queue
            ),
            false,
        )
    })?;
    if pause.state(&request.queue).ingress {
        status.record_publish_messages(&request.queue, request.messages.len(), "paused");
        return Err(QueuePublishError::new(
            "QUEUE_PAUSED",
            format!("queue {:?} ingress is paused", request.queue),
            true,
        ));
    }
    for (index, message) in request.messages.iter().enumerate() {
        let message_id = request
            .message_ids
            .as_ref()
            .map(|ids| format!("evt-{}", &digest(&ids[index])[..48]))
            .unwrap_or_else(|| format!("{}-{index}", request.id));
        if let Err(error) = publish_durable(
            context,
            &resource.subject,
            message.clone(),
            &message_id,
            &request.queue,
            Some(status),
        )
        .await
        {
            for _ in request.messages.iter().skip(index + 1) {
                status.record_publish_message(&request.queue, metric_error_outcome(&error));
            }
            return Err(error);
        }
    }
    Ok(())
}

async fn publish_durable(
    context: &jetstream::Context,
    subject: &str,
    payload: Vec<u8>,
    message_id: &str,
    queue: &str,
    status: Option<&QueueRuntimeStatus>,
) -> Result<(), QueuePublishError> {
    let mut final_timeout = false;
    let mut last_error = String::new();
    for attempt in 0..=PUBLISH_RETRIES {
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(async_nats::header::NATS_MESSAGE_ID, message_id);
        let publish = async {
            context
                .publish_with_headers(subject.to_string(), headers, payload.clone().into())
                .await
                .map_err(|error| format!("{error:#}"))?
                .await
                .map_err(|error| format!("{error:#}"))?;
            Ok::<(), String>(())
        };
        let started = tokio::time::Instant::now();
        match tokio::time::timeout(PUBLISH_TIMEOUT, publish).await {
            Ok(Ok(())) => {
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
            tokio::time::sleep(delay).await;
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

async fn consumer_loop(
    runtime: RuntimeManager,
    context: jetstream::Context,
    consumer: jetstream::consumer::PullConsumer,
    registration: QueueConsumerRegistration,
    resource: QueueResource,
    settings: QueueSettings,
    mut shutdown: watch::Receiver<bool>,
    reporter: QueueComponentReporter,
    pause: QueuePauseRegistry,
    deployment_generation: Arc<str>,
    status: QueueRuntimeStatus,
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
        if pause.state(&registration.config.queue).delivery
            || !pause.consumer_enabled(&registration.config.queue, &deployment_generation)
        {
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
        reporter.transition(
            QueueComponentState::Pulling,
            Some(if registration.config.max_batch_timeout == 0 {
                ZERO_TIMEOUT_LONG_POLL + Duration::from_secs(5)
            } else {
                Duration::from_secs(registration.config.max_batch_timeout.saturating_add(5))
            }),
            0,
        );
        if let Err(error) = consume_batch(
            &runtime,
            &context,
            &consumer,
            &registration,
            &resource,
            &settings,
            &mut shutdown,
            &reporter,
            &pause,
            &status,
        )
        .await
        {
            reporter.dependency_unavailable(QueueErrorClass::Connectivity);
            status.record_consumer_batch(&registration.config.queue, "pull_error");
            warn!(
                event = "queue_consumer_error",
                queue = %registration.config.queue,
                script = %registration.script,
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

async fn consume_batch(
    runtime: &RuntimeManager,
    context: &jetstream::Context,
    consumer: &jetstream::consumer::PullConsumer,
    registration: &QueueConsumerRegistration,
    resource: &QueueResource,
    settings: &QueueSettings,
    shutdown: &mut watch::Receiver<bool>,
    reporter: &QueueComponentReporter,
    pause: &QueuePauseRegistry,
    status: &QueueRuntimeStatus,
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
                if pending.is_empty() && pause.state(&config.queue).delivery {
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
    let mut deliverable = Vec::new();
    for message in pending {
        if message.attempts > already_exhausted {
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
    )
    .await
    {
        Ok(()) => {
            status.record_consumer_ack(&resource.policy.queue, "dlq_publish", "accepted");
            let started = tokio::time::Instant::now();
            if let Err(error) = pending.message.double_ack().await {
                status.record_consumer_ack(&resource.policy.queue, "ack", "failed");
                status.record_ack_confirmation(&resource.policy.queue, "failed", started.elapsed());
                warn!(
                    event = "queue_ack_confirmation_failed",
                    queue = %resource.policy.queue,
                    %error,
                    "source ACK confirmation is ambiguous after durable DLQ transfer"
                );
            } else {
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
                    "queue message moved to the durable DLQ"
                );
            }
        }
        Err(error) => {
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

async fn lifecycle_loop(
    context: jetstream::Context,
    resources: Arc<BTreeMap<String, QueueResource>>,
    pause: QueuePauseRegistry,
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
                let mut states = BTreeMap::new();
                let mut generations = BTreeMap::new();
                let mut complete = true;
                for resource in resources.values() {
                    let result = with_component_heartbeat(
                        &reporter,
                        0,
                        context.get_stream(&resource.stream_name),
                    ).await;
                    match result {
                        Ok(stream) => {
                            states.insert(
                                resource.policy.queue.clone(),
                                pause_state(&stream.cached_info().config.metadata),
                            );
                            if let Some(generation) = stream
                                .cached_info()
                                .config
                                .metadata
                                .get(CONSUMER_GENERATION_METADATA)
                            {
                                generations.insert(
                                    resource.policy.queue.clone(),
                                    generation.clone(),
                                );
                            }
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
                    pause.replace(states);
                    pause.replace_generations(generations);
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
    let Ok(value) = std::env::var("CELLD_QUEUE_TEST_FAILPOINT") else {
        return Ok(false);
    };
    let Some((target, action)) = value.rsplit_once(':') else {
        bail!("CELLD_QUEUE_TEST_FAILPOINT must be COMPONENT:return|panic|freeze");
    };
    if target != component {
        return Ok(false);
    }
    match action {
        "return" => Ok(true),
        "panic" => panic!("queue component failpoint: {component}"),
        "freeze" => std::future::pending::<anyhow::Result<bool>>().await,
        _ => bail!("CELLD_QUEUE_TEST_FAILPOINT action must be return, panic, or freeze"),
    }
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

fn durable_name(queue: &str) -> String {
    format!("q_{}", &digest(queue)[..32])
}

fn dead_letter_message_id(source_message_id: &str) -> String {
    format!("dlq-{}", &digest(source_message_id)[..32])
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

fn validate_consumer(config: &QueueConsumerConfig) -> anyhow::Result<()> {
    if config.queue.is_empty() || config.queue.len() > 128 {
        bail!("queue consumer name must contain 1-128 bytes");
    }
    if !(1..=100).contains(&config.max_batch_size) {
        bail!("queue max_batch_size must be between 1 and 100");
    }
    if config.max_batch_timeout > 60 {
        bail!("queue max_batch_timeout must be between 0 and 60 seconds");
    }
    if config.max_retries > 100 {
        bail!("queue max_retries must be between 0 and 100");
    }
    Ok(())
}

fn digest(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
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

    fn settings() -> QueueSettings {
        QueueSettings {
            replicas: 3,
            pending_bytes: DEFAULT_PENDING_BYTES,
            publish_concurrency: DEFAULT_PUBLISH_CONCURRENCY,
            ack_wait: Duration::from_secs(60),
            progress_interval: Duration::from_secs(20),
            max_policy_bytes: MAX_MAX_BYTES,
            max_policy_messages: MAX_MAX_MESSAGES,
            max_policy_age_seconds: MAX_MAX_AGE_SECONDS,
        }
    }

    #[test]
    fn durable_names_are_stable_and_queue_specific() {
        assert_eq!(durable_name("jobs"), durable_name("jobs"));
        assert_ne!(durable_name("jobs"), durable_name("other"));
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

        let normalized = normalize_policies(vec![first.clone(), same], &settings()).unwrap();
        assert_eq!(normalized.len(), 1);
        assert_eq!(normalized.get("jobs"), Some(&first));

        let error = normalize_policies(vec![first, conflicting], &settings()).unwrap_err();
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
        };
        assert!(normalize_policies(vec![valid.clone()], &constrained).is_ok());

        let mut too_many_bytes = valid.clone();
        too_many_bytes.max_bytes += 1;
        assert!(normalize_policies(vec![too_many_bytes], &constrained)
            .unwrap_err()
            .to_string()
            .contains("CELLD_NATS_POLICY_MAX_BYTES"));

        let mut too_many_messages = valid.clone();
        too_many_messages.max_messages += 1;
        assert!(normalize_policies(vec![too_many_messages], &constrained)
            .unwrap_err()
            .to_string()
            .contains("CELLD_NATS_POLICY_MAX_MESSAGES"));

        let mut too_old = valid;
        too_old.max_age_seconds = Some(121);
        assert!(normalize_policies(vec![too_old], &constrained)
            .unwrap_err()
            .to_string()
            .contains("CELLD_NATS_POLICY_MAX_AGE_S"));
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
    fn runtime_stream_validation_covers_every_material_field() {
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
        let cases: [(&str, Box<dyn Fn(&mut jetstream::stream::Config)>); 11] = [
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
        let cases: [(&str, Box<dyn Fn(&mut jetstream::consumer::Config)>); 6] = [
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
