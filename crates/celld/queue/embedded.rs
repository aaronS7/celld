use super::*;
use crate::js::{Compat, WorkerConfigOptions};
use crate::runtime::CohostedWorker;
use anyhow::Context;
use celld_queue_core::model::{
    validate_consumer, QueuePolicy, MAX_MAX_AGE_SECONDS, MAX_MAX_BYTES, MAX_MAX_MESSAGES,
    MIN_MAX_AGE_SECONDS, MIN_MAX_BYTES,
};
use serde::{Deserialize, Serialize};

pub(super) const SCRIPT: &str = "__celld_queue_embedded";
const SHARD_CLASS: &str = "CelldEmbeddedQueueShard";
const DEFAULT_SHARDS: usize = 1;
const MAX_SHARDS: usize = 64;
const HEALTH_TIMEOUT: Duration = Duration::from_secs(3);
const VALIDATION_TIMEOUT: Duration = Duration::from_secs(30);
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct EmbeddedSettings {
    shards: usize,
    lease_ms: u64,
    workers: usize,
    pending_bytes: usize,
    publish_concurrency: usize,
    publish_deadline: Duration,
    max_policy_bytes: u64,
    max_policy_messages: u64,
    max_policy_age_seconds: u64,
}

impl EmbeddedSettings {
    fn from_environment() -> anyhow::Result<Self> {
        Ok(Self {
            shards: environment_integer("CELLD_EMBEDDED_SHARDS", DEFAULT_SHARDS, 1, MAX_SHARDS)?,
            lease_ms: environment_integer("CELLD_EMBEDDED_LEASE_S", 30_u64, 3, 600)?
                .saturating_mul(1000),
            workers: environment_integer("CELLD_EMBEDDED_WORKERS", 2, 1, 32)?,
            pending_bytes: aliased_integer(
                "CELLD_QUEUE_PENDING_BYTES",
                "CELLD_NATS_PENDING_BYTES",
                DEFAULT_PENDING_BYTES,
                128 * 1024,
                u32::MAX as usize,
            )?,
            publish_concurrency: aliased_integer(
                "CELLD_QUEUE_PUBLISH_CONCURRENCY",
                "CELLD_NATS_PUBLISH_CONCURRENCY",
                DEFAULT_PUBLISH_CONCURRENCY,
                1,
                1024,
            )?,
            publish_deadline: publish_deadline_from_environment()?,
            max_policy_bytes: aliased_integer(
                "CELLD_QUEUE_POLICY_MAX_BYTES",
                "CELLD_NATS_POLICY_MAX_BYTES",
                MAX_MAX_BYTES,
                MIN_MAX_BYTES,
                MAX_MAX_BYTES,
            )?,
            max_policy_messages: aliased_integer(
                "CELLD_QUEUE_POLICY_MAX_MESSAGES",
                "CELLD_NATS_POLICY_MAX_MESSAGES",
                MAX_MAX_MESSAGES,
                1,
                MAX_MAX_MESSAGES,
            )?,
            max_policy_age_seconds: aliased_integer(
                "CELLD_QUEUE_POLICY_MAX_AGE_S",
                "CELLD_NATS_POLICY_MAX_AGE_S",
                MAX_MAX_AGE_SECONDS,
                MIN_MAX_AGE_SECONDS,
                MAX_MAX_AGE_SECONDS,
            )?,
        })
    }
}

fn aliased_integer<T>(
    preferred: &str,
    legacy: &str,
    default: T,
    min: T,
    max: T,
) -> anyhow::Result<T>
where
    T: Copy + Ord + std::str::FromStr + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    let name = std::env::var(preferred)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .map(|_| preferred)
        .unwrap_or(legacy);
    environment_integer(name, default, min, max)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EmbeddedConfiguration {
    schema_version: u8,
    namespace: String,
    lease_ms: u64,
    queues: BTreeMap<String, EmbeddedQueue>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EmbeddedQueue {
    shards: usize,
    max_bytes: u64,
    max_messages: u64,
    max_age_ms: Option<u64>,
    consumer: Option<EmbeddedConsumer>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct EmbeddedConsumer {
    binding: String,
    max_batch_size: usize,
    max_batch_timeout_ms: u64,
    max_retries: u32,
}

struct EmbeddedPlan {
    configuration: String,
    internal_queue_bindings: Vec<(String, String, String)>,
}

fn build_plan(
    namespace: &str,
    policies: &[QueuePolicy],
    consumers: &[QueueConsumerRegistration],
    settings: &EmbeddedSettings,
) -> anyhow::Result<EmbeddedPlan> {
    if namespace.is_empty()
        || namespace.len() > 128
        || namespace.bytes().any(|byte| byte.is_ascii_control())
    {
        bail!("CELLD_QUEUE_NAMESPACE must contain 1-128 non-control bytes");
    }

    let mut normalized = BTreeMap::new();
    for policy in policies {
        validate_embedded_policy(policy, settings)?;
        match normalized.get(&policy.queue) {
            Some(existing) if existing != policy => {
                bail!("queue {:?} has conflicting durable policies", policy.queue)
            }
            Some(_) => {}
            None => {
                normalized.insert(policy.queue.clone(), policy.clone());
            }
        }
    }
    if normalized.is_empty() {
        bail!("queue runtime started without a logical queue policy");
    }

    let mut registrations = BTreeMap::new();
    for registration in consumers {
        validate_consumer(&registration.config)?;
        if registration.script.is_empty() {
            bail!("embedded queue consumer has an empty script name");
        }
        if !normalized.contains_key(&registration.config.queue) {
            bail!(
                "queue {:?} has a consumer but no durable policy",
                registration.config.queue
            );
        }
        if registrations
            .insert(registration.config.queue.clone(), registration)
            .is_some()
        {
            bail!(
                "queue {:?} has more than one consumer in this fleet",
                registration.config.queue
            );
        }
    }

    let mut internal_queue_bindings = Vec::new();
    let mut queues = BTreeMap::new();
    for (queue, policy) in normalized {
        let consumer = registrations.get(&queue).map(|registration| {
            let binding = format!("CELLD_CONSUMER_{}", &digest(&queue)[..16]).to_uppercase();
            internal_queue_bindings.push((
                binding.clone(),
                queue.clone(),
                registration.script.clone(),
            ));
            EmbeddedConsumer {
                binding,
                max_batch_size: registration.config.max_batch_size,
                max_batch_timeout_ms: registration.config.max_batch_timeout.saturating_mul(1000),
                max_retries: registration.config.max_retries,
            }
        });
        queues.insert(
            queue,
            EmbeddedQueue {
                shards: settings.shards,
                max_bytes: policy.max_bytes,
                max_messages: policy.max_messages,
                max_age_ms: policy
                    .max_age_seconds
                    .map(|seconds| seconds.saturating_mul(1000)),
                consumer,
            },
        );
    }

    Ok(EmbeddedPlan {
        configuration: serde_json::to_string(&EmbeddedConfiguration {
            schema_version: 1,
            namespace: namespace.to_string(),
            lease_ms: settings.lease_ms,
            queues,
        })?,
        internal_queue_bindings,
    })
}

fn validate_embedded_policy(
    policy: &QueuePolicy,
    settings: &EmbeddedSettings,
) -> anyhow::Result<()> {
    if policy.queue.is_empty()
        || policy.queue.len() > 128
        || !policy
            .queue
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        bail!("embedded queue names must contain 1-128 ASCII letters, digits, hyphens, or underscores");
    }
    if !(MIN_MAX_BYTES..=settings.max_policy_bytes).contains(&policy.max_bytes) {
        bail!(
            "queue {:?} max_bytes is outside embedded limits",
            policy.queue
        );
    }
    if !(1..=settings.max_policy_messages).contains(&policy.max_messages) {
        bail!(
            "queue {:?} max_messages is outside embedded limits",
            policy.queue
        );
    }
    if let Some(max_age) = policy.max_age_seconds {
        if !(MIN_MAX_AGE_SECONDS..=settings.max_policy_age_seconds).contains(&max_age) {
            bail!(
                "queue {:?} max_age_seconds is outside embedded limits",
                policy.queue
            );
        }
    }
    let minimum_messages = u64::try_from(settings.shards)
        .unwrap_or(u64::MAX)
        .saturating_mul(2);
    if policy.max_messages < minimum_messages {
        bail!(
            "queue {:?} max_messages must be at least {} for {} embedded shards and reserved DLQ capacity",
            policy.queue,
            minimum_messages,
            settings.shards
        );
    }
    let minimum_bytes = u64::try_from(settings.shards)
        .unwrap_or(u64::MAX)
        .saturating_mul(2)
        .saturating_mul(crate::js::MAX_QUEUE_MESSAGE_BYTES as u64);
    if policy.max_bytes < minimum_bytes {
        bail!(
            "queue {:?} max_bytes must be at least {} for {} embedded shards and 128 KiB messages",
            policy.queue,
            minimum_bytes,
            settings.shards
        );
    }
    Ok(())
}

pub(super) fn worker(
    namespace: &str,
    policies: &[QueuePolicy],
    consumers: &[QueueConsumerRegistration],
    node: &str,
) -> anyhow::Result<CohostedWorker> {
    let settings = EmbeddedSettings::from_environment()?;
    let plan = build_plan(namespace, policies, consumers, &settings)?;
    Ok(CohostedWorker {
        options: WorkerConfigOptions {
            src: include_str!("embedded.js").to_string(),
            script_name: SCRIPT.to_string(),
            do_classes: vec![SHARD_CLASS.to_string()],
            bindings: vec![("SHARDS".to_string(), SHARD_CLASS.to_string())],
            r2_bindings: Vec::new(),
            ai_binding: None,
            queue_bindings: Vec::new(),
            version_metadata_binding: None,
            vars: vec![("CELLD_EMBEDDED_CONFIG".to_string(), plan.configuration)],
            node: node.to_string(),
            text: Vec::new(),
            compat: Compat::default(),
        },
        services: Vec::new(),
        internal_queue_bindings: plan.internal_queue_bindings,
        asset_binding: None,
        workers: settings.workers,
    })
}

pub(super) async fn diagnose(production: bool) -> anyhow::Result<()> {
    if production && std::env::var("CELLD_OUTPUT_GATE").as_deref() == Ok("0") {
        bail!("embedded queues require the Durable Object output gate in production");
    }
    println!("ok embedded queues use Durable Object SQLite and the configured fleet bucket");
    Ok(())
}

pub(super) async fn start(
    runtime: RuntimeManager,
    namespace: &str,
    policies: Vec<QueuePolicy>,
    consumers: Vec<QueueConsumerRegistration>,
    production: bool,
) -> anyhow::Result<QueueManager> {
    if production && runtime.replication().is_none() {
        bail!("embedded queues require fleet-bucket replication in production");
    }
    if production && std::env::var("CELLD_OUTPUT_GATE").as_deref() == Ok("0") {
        bail!("embedded queues require the Durable Object output gate in production");
    }
    let settings = EmbeddedSettings::from_environment()?;
    build_plan(namespace, &policies, &consumers, &settings)?;
    probe_service(&runtime)
        .await
        .context("start embedded queue service")?;

    let status = QueueRuntimeStatus::new_for_backend("embedded");
    status.set_connected(true);
    status.record_probe(true, Duration::ZERO);
    let health = QueueHealth {
        status: status.clone(),
        control: None,
        activity: None,
    };
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (publish_tx, publish_rx) = mpsc::channel(PUBLISH_CHANNEL_CAPACITY);
    let pending = Arc::new(Semaphore::new(settings.pending_bytes));
    let id_prefix = Arc::<str>::from(random_id_prefix());
    if !runtime.host_services().install_queue_publisher(
        publish_tx,
        pending,
        id_prefix,
        settings.publish_deadline,
        status.clone(),
    ) {
        bail!("queue publisher was already initialized");
    }

    let mut tasks = JoinSet::new();
    let publisher_id = QueueComponentId::publisher();
    let publisher_status = status.register(publisher_id.clone());
    tasks.spawn(named_task(
        publisher_id,
        publisher_loop(
            runtime.clone(),
            publish_rx,
            shutdown_rx.clone(),
            settings.publish_concurrency,
            publisher_status,
            status.clone(),
        ),
    ));
    let connectivity_id = QueueComponentId::connectivity();
    let connectivity_status = status.register(connectivity_id.clone());
    tasks.spawn(named_task(
        connectivity_id,
        health_loop(
            runtime,
            status.clone(),
            connectivity_status,
            shutdown_rx.clone(),
        ),
    ));
    let (fatal_tx, fatal_rx) = mpsc::unbounded_channel();
    let supervisor = tokio::spawn(supervise_tasks(
        tasks,
        status,
        shutdown_tx.clone(),
        shutdown_rx,
        fatal_tx,
    ));
    info!(
        event = "queue_ready",
        backend = "embedded",
        %namespace,
        queues = policies.len(),
        consumers = consumers.len(),
        shards = settings.shards,
        "embedded queue bindings ready"
    );
    Ok(QueueManager {
        shutdown: shutdown_tx,
        supervisor,
        fatal: Some(fatal_rx),
        health,
    })
}

async fn publisher_loop(
    runtime: RuntimeManager,
    mut requests: mpsc::Receiver<QueuePublishReq>,
    mut shutdown: watch::Receiver<bool>,
    concurrency: usize,
    reporter: QueueComponentReporter,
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
            _ = heartbeat.tick() => reporter.pulse(in_flight.len()),
            request = requests.recv(), if in_flight.len() < concurrency => {
                let Some(request) = request else { break };
                request.metrics.mark_in_flight();
                reporter.transition(
                    QueueComponentState::Publishing,
                    None,
                    in_flight.len().saturating_add(1),
                );
                let runtime = runtime.clone();
                let status = status.clone();
                in_flight.spawn(async move {
                    let result = publish_messages(&runtime, &request, &status).await;
                    let _ = request.reply.send(result);
                });
            }
            Some(result) = in_flight.join_next(), if !in_flight.is_empty() => {
                result.context("embedded queue publish task")?;
                reporter.transition(
                    if in_flight.is_empty() {
                        QueueComponentState::Idle
                    } else {
                        QueueComponentState::Publishing
                    },
                    None,
                    in_flight.len(),
                );
            }
        }
    }
    while let Some(request) = requests.recv().await {
        request.metrics.mark_in_flight();
        let result = publish_messages(&runtime, &request, &status).await;
        let _ = request.reply.send(result);
    }
    while let Some(result) = in_flight.join_next().await {
        result.context("embedded queue publish task during shutdown")?;
    }
    Ok(())
}

#[derive(Deserialize)]
struct EmbeddedAck {
    accepted: usize,
    deduplicated: usize,
}

#[derive(Deserialize)]
struct EmbeddedFailure {
    code: Option<String>,
    message: Option<String>,
    retryable: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct EmbeddedSnapshot {
    queues: Vec<EmbeddedQueueSnapshot>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct EmbeddedQueueSnapshot {
    queue: String,
    shards: Vec<EmbeddedShardSnapshot>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct EmbeddedShardSnapshot {
    shard: usize,
    messages: u64,
    bytes: u64,
    ready_messages: u64,
    leased_messages: u64,
    attempts: u64,
    dlq_messages: u64,
    dlq_bytes: u64,
    paused_ingress: bool,
    paused_delivery: bool,
    oldest_age_ms: Option<u64>,
    last_error: Option<String>,
    next_alarm_ms: Option<i64>,
}

pub(super) async fn snapshot(runtime: &RuntimeManager) -> anyhow::Result<EmbeddedSnapshot> {
    let response = tokio::time::timeout(
        SNAPSHOT_TIMEOUT,
        runtime.fetch_service(
            SCRIPT,
            "https://embedded-queue.celld.invalid/snapshot".to_string(),
            "GET".to_string(),
            Vec::new(),
            Vec::new(),
            None,
        ),
    )
    .await
    .context("embedded queue snapshot timeout")??;
    if !(200..300).contains(&response.status) {
        bail!("embedded queue snapshot returned HTTP {}", response.status);
    }
    serde_json::from_slice(&response.body).context("decode embedded queue snapshot")
}

pub(super) fn snapshot_openmetrics(snapshot: &EmbeddedSnapshot) -> String {
    let mut output = String::from(
        "# TYPE celld_queue_embedded_shards_configured gauge\n\
         # TYPE celld_queue_embedded_shard_up gauge\n\
         # TYPE celld_queue_embedded_messages gauge\n\
         # TYPE celld_queue_embedded_bytes gauge\n\
         # TYPE celld_queue_embedded_ready_messages gauge\n\
         # TYPE celld_queue_embedded_leased_messages gauge\n\
         # TYPE celld_queue_embedded_attempts gauge\n\
         # TYPE celld_queue_embedded_dlq_messages gauge\n\
         # TYPE celld_queue_embedded_dlq_bytes gauge\n\
         # TYPE celld_queue_embedded_oldest_age_seconds gauge\n\
         # TYPE celld_queue_embedded_alarm_scheduled gauge\n\
         # TYPE celld_queue_embedded_paused gauge\n\
         # TYPE celld_queue_embedded_dlq_full gauge\n",
    );
    for queue in &snapshot.queues {
        let queue_label = metric_label(&queue.queue);
        output.push_str(&format!(
            "celld_queue_embedded_shards_configured{{queue=\"{queue_label}\"}} {}\n",
            queue.shards.len()
        ));
        for shard in &queue.shards {
            let labels = format!("queue=\"{queue_label}\",shard=\"{}\"", shard.shard);
            for (name, value) in [
                ("shard_up", 1),
                ("messages", shard.messages),
                ("bytes", shard.bytes),
                ("ready_messages", shard.ready_messages),
                ("leased_messages", shard.leased_messages),
                ("attempts", shard.attempts),
                ("dlq_messages", shard.dlq_messages),
                ("dlq_bytes", shard.dlq_bytes),
                ("alarm_scheduled", u64::from(shard.next_alarm_ms.is_some())),
                (
                    "dlq_full",
                    u64::from(shard.last_error.as_deref() == Some("DLQ_FULL")),
                ),
            ] {
                output.push_str(&format!(
                    "celld_queue_embedded_{name}{{{labels}}} {value}\n"
                ));
            }
            for (kind, value) in [
                ("ingress", shard.paused_ingress),
                ("delivery", shard.paused_delivery),
            ] {
                output.push_str(&format!(
                    "celld_queue_embedded_paused{{{labels},kind=\"{kind}\"}} {}\n",
                    u8::from(value)
                ));
            }
            if let Some(age_ms) = shard.oldest_age_ms {
                output.push_str(&format!(
                    "celld_queue_embedded_oldest_age_seconds{{{labels}}} {}\n",
                    age_ms as f64 / 1000.0
                ));
            }
        }
    }
    output
}

fn metric_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('"', "\\\"")
}

async fn publish_messages(
    runtime: &RuntimeManager,
    request: &QueuePublishReq,
    status: &QueueRuntimeStatus,
) -> Result<(), QueuePublishError> {
    ensure_publish_deadline(&request.queue, "embedded admission", request.deadline)?;
    let messages = request
        .messages
        .iter()
        .enumerate()
        .map(|(index, body)| {
            let body = serde_json::from_slice::<serde_json::Value>(body).map_err(|error| {
                QueuePublishError::new(
                    "QUEUE_CONFIGURATION",
                    format!("queue message is not valid JSON: {error}"),
                    false,
                )
            })?;
            Ok(serde_json::json!({
                "id": message_id(request, index),
                "body": body,
            }))
        })
        .collect::<Result<Vec<_>, QueuePublishError>>()?;
    let body =
        serde_json::to_vec(&serde_json::json!({ "messages": messages })).map_err(|error| {
            QueuePublishError::new(
                "QUEUE_CONFIGURATION",
                format!("encode embedded queue request: {error}"),
                false,
            )
        })?;
    let mut url = url::Url::parse("https://embedded-queue.celld.invalid/enqueue")
        .expect("static embedded queue URL");
    url.query_pairs_mut().append_pair("queue", &request.queue);

    let mut final_error = QueuePublishError::new(
        "QUEUE_UNAVAILABLE",
        format!("embedded queue {:?} is unavailable", request.queue),
        true,
    );
    for attempt in 0..=PUBLISH_RETRIES {
        let attempt_deadline = capped_publish_deadline(
            &request.queue,
            "embedded persistence",
            request.deadline,
            PUBLISH_TIMEOUT,
        )?;
        let started = tokio::time::Instant::now();
        let response = tokio::time::timeout_at(
            attempt_deadline,
            runtime.fetch_service(
                SCRIPT,
                url.to_string(),
                "POST".to_string(),
                body.clone(),
                vec![("content-type".to_string(), "application/json".to_string())],
                None,
            ),
        )
        .await;
        status.record_publish_ack(&request.queue, started.elapsed());
        match response {
            Ok(Ok(response)) if (200..300).contains(&response.status) => {
                match serde_json::from_slice::<EmbeddedAck>(&response.body) {
                    Ok(ack)
                        if ack.accepted.saturating_add(ack.deduplicated)
                            == request.messages.len() =>
                    {
                        ensure_publish_deadline(
                            &request.queue,
                            "embedded persistence acknowledgement",
                            request.deadline,
                        )?;
                        status.record_publish_messages(
                            &request.queue,
                            request.messages.len(),
                            "accepted",
                        );
                        return Ok(());
                    }
                    Ok(_) | Err(_) => {
                        final_error = QueuePublishError::new(
                            "QUEUE_UNAVAILABLE",
                            format!(
                                "embedded queue {:?} returned an invalid persistence ACK",
                                request.queue
                            ),
                            true,
                        );
                    }
                }
            }
            Ok(Ok(response)) => {
                let failure = serde_json::from_slice::<EmbeddedFailure>(&response.body).ok();
                let code = failure
                    .as_ref()
                    .and_then(|failure| failure.code.as_deref())
                    .map(known_error_code)
                    .unwrap_or("QUEUE_UNAVAILABLE");
                let retryable = failure
                    .as_ref()
                    .and_then(|failure| failure.retryable)
                    .unwrap_or(true);
                let message = failure
                    .and_then(|failure| failure.message)
                    .unwrap_or_else(|| format!("embedded queue returned HTTP {}", response.status));
                final_error = QueuePublishError::new(code, message, retryable);
                if !retryable
                    || matches!(code, "QUEUE_FULL" | "QUEUE_PAUSED" | "QUEUE_CONFIGURATION")
                {
                    break;
                }
            }
            Ok(Err(error)) => {
                final_error = QueuePublishError::new(
                    "QUEUE_UNAVAILABLE",
                    format!(
                        "embedded queue {:?} publish failed: {error:#}",
                        request.queue
                    ),
                    true,
                );
            }
            Err(_) => {
                final_error = if tokio::time::Instant::now() >= request.deadline {
                    publish_deadline_error(&request.queue, "embedded persistence")
                } else {
                    QueuePublishError::new(
                        "QUEUE_TIMEOUT",
                        format!(
                            "timed out waiting for embedded queue {:?} persistence",
                            request.queue
                        ),
                        true,
                    )
                };
            }
        }
        if attempt < PUBLISH_RETRIES {
            if let Err(error) = publish_retry_delay(
                &request.queue,
                request.deadline,
                Duration::from_millis(250_u64 << attempt.min(5)),
            )
            .await
            {
                final_error = error;
                break;
            }
        }
    }
    status.record_publish_messages(
        &request.queue,
        request.messages.len(),
        metric_error_outcome(&final_error),
    );
    Err(final_error)
}

fn message_id(request: &QueuePublishReq, index: usize) -> String {
    request.event_ids[index].clone()
}

fn known_error_code(code: &str) -> &'static str {
    match code {
        "QUEUE_FULL" => "QUEUE_FULL",
        "QUEUE_TIMEOUT" => "QUEUE_TIMEOUT",
        "QUEUE_PAUSED" => "QUEUE_PAUSED",
        "QUEUE_CONFIGURATION" => "QUEUE_CONFIGURATION",
        "QUEUE_OVERLOADED" => "QUEUE_OVERLOADED",
        _ => "QUEUE_UNAVAILABLE",
    }
}

async fn probe_service(runtime: &RuntimeManager) -> anyhow::Result<()> {
    let response = tokio::time::timeout(
        HEALTH_TIMEOUT,
        runtime.fetch_service(
            SCRIPT,
            "https://embedded-queue.celld.invalid/health".to_string(),
            "GET".to_string(),
            Vec::new(),
            Vec::new(),
            None,
        ),
    )
    .await
    .context("embedded queue health timeout")??;
    if !(200..300).contains(&response.status) {
        bail!("embedded queue health returned HTTP {}", response.status);
    }
    Ok(())
}

async fn validate_service(runtime: &RuntimeManager) -> anyhow::Result<Option<String>> {
    let response = tokio::time::timeout(
        HEALTH_TIMEOUT,
        runtime.fetch_service(
            SCRIPT,
            "https://embedded-queue.celld.invalid/validate".to_string(),
            "POST".to_string(),
            b"{}".to_vec(),
            vec![("content-type".to_string(), "application/json".to_string())],
            None,
        ),
    )
    .await
    .context("embedded queue validation timeout")??;
    if (200..300).contains(&response.status) {
        return Ok(None);
    }
    let failure = serde_json::from_slice::<EmbeddedFailure>(&response.body).ok();
    Ok(Some(
        failure
            .and_then(|failure| failure.message)
            .unwrap_or_else(|| {
                format!(
                    "embedded queue validation returned HTTP {}",
                    response.status
                )
            }),
    ))
}

async fn wait_for_validation(
    runtime: &RuntimeManager,
    reporter: &QueueComponentReporter,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + VALIDATION_TIMEOUT;
    loop {
        match validate_service(runtime).await {
            Ok(None) => return Ok(()),
            Ok(Some(message)) => bail!("{message}"),
            Err(error) if tokio::time::Instant::now() < deadline => {
                reporter.pulse(0);
                tokio::time::sleep(Duration::from_millis(100)).await;
                if tokio::time::Instant::now() >= deadline {
                    return Err(error);
                }
            }
            Err(error) => return Err(error),
        }
    }
}

async fn health_loop(
    runtime: RuntimeManager,
    status: QueueRuntimeStatus,
    reporter: QueueComponentReporter,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let mut probe = tokio::time::interval(Duration::from_secs(5));
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    probe.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut failing_since = None;
    if run_test_failpoint("connectivity").await? {
        return Ok(());
    }
    wait_for_validation(&runtime, &reporter)
        .await
        .context("validate embedded queue configuration")?;
    reporter.transition(QueueComponentState::Idle, None, 0);
    loop {
        tokio::select! {
            _ = probe.tick() => {
                let started = tokio::time::Instant::now();
                let ok = probe_service(&runtime).await.is_ok();
                status.record_probe(ok, started.elapsed());
                if ok {
                    failing_since = None;
                    status.set_connected(true);
                    reporter.transition(QueueComponentState::Idle, None, 0);
                } else {
                    let since = failing_since.get_or_insert_with(tokio::time::Instant::now);
                    if since.elapsed() >= Duration::from_secs(5) {
                        status.set_connected(false);
                        reporter.dependency_unavailable(QueueErrorClass::Connectivity);
                    }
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
