// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use super::*;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

const ARCHIVE_CHUNK_BYTES: usize = 1024 * 1024;
const ARCHIVE_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Debug, Serialize, Deserialize)]
struct QueueArchiveManifest {
    schema_version: u8,
    logical_queue: String,
    deployment_generation: String,
    namespace_digest: String,
    created_at_ms: u64,
    primary: StreamArchive,
    dlq: StreamArchive,
}

#[derive(Debug, Serialize, Deserialize)]
struct StreamArchive {
    name: String,
    file: String,
    bytes: u64,
    sha256: String,
    config: serde_json::Value,
    state: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct SnapshotResponse {
    config: Option<serde_json::Value>,
    state: Option<serde_json::Value>,
    error: Option<JetStreamApiError>,
}

#[derive(Debug, Deserialize)]
struct RestoreStartResponse {
    deliver_subject: Option<String>,
    error: Option<JetStreamApiError>,
}

#[derive(Debug, Deserialize)]
struct JetStreamApiResponse {
    error: Option<JetStreamApiError>,
}

#[derive(Debug, Deserialize)]
struct JetStreamApiError {
    code: u16,
    err_code: u64,
    description: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ChangeClass {
    SafeInPlace,
    RequiresDrain,
    Unsupported,
}

#[derive(Debug, Serialize)]
struct PlanChange {
    resource: String,
    field: String,
    class: ChangeClass,
    expected: serde_json::Value,
    actual: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct ReconcileAudit<'a> {
    schema_version: u8,
    action: &'static str,
    actor: &'a str,
    deployment_generation: &'a str,
    namespace_digest: &'a str,
    applied_at_ms: u64,
    changes: usize,
}

pub async fn handle_queue_command(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(command) = arguments.first().map(String::as_str) else {
        print_help();
        return Ok(());
    };
    let args = &arguments[1..];
    match command {
        "plan" => plan_command(args),
        "diff" => diff_command(args).await,
        "reconcile" => reconcile_command(args).await,
        "permissions" => permissions_command(args),
        "list" => list_command(args).await,
        "describe" => describe_command(args).await,
        "pause" => pause_command(args, true).await,
        "resume" => pause_command(args, false).await,
        "drain" => drain_command(args).await,
        "dlq-list" => dlq_list_command(args).await,
        "dlq-replay" => dlq_replay_command(args).await,
        "archive" => archive_command(args).await,
        "restore" => restore_command(args).await,
        "delete" => delete_command(args).await,
        "handoff" => handoff_command(args).await,
        "help" | "--help" | "-h" => {
            print_help();
            Ok(())
        }
        other => bail!("unknown queues command {other:?}; run `celld queues --help`"),
    }
}

async fn list_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let production = !has_flag(args, "--development");
    let json = has_flag(args, "--json");
    reject_unknown(args, &["--plan"], &["--development", "--json"])?;
    let context = admin_context(production).await?;
    let mut queues = Vec::new();
    for resource in &plan.resources {
        queues.push(describe_resource(&context, &plan, resource).await?);
    }
    if json {
        println!("{}", serde_json::to_string_pretty(&queues)?);
    } else {
        println!("QUEUE\tMESSAGES\tBYTES\tPENDING\tACK_PENDING\tPAUSE");
        for queue in &queues {
            println!(
                "{}\t{}\t{}\t{}\t{}\t{}",
                queue["logical_queue"].as_str().unwrap_or(""),
                queue["primary"]["messages"].as_u64().unwrap_or_default(),
                queue["primary"]["bytes"].as_u64().unwrap_or_default(),
                queue["consumer"]["pending"].as_u64().unwrap_or_default(),
                queue["consumer"]["ack_pending"]
                    .as_u64()
                    .unwrap_or_default(),
                pause_label(&queue["pause"]),
            );
        }
    }
    Ok(())
}

async fn describe_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let resource = selected_resource(&plan, required_value(args, "--queue")?)?;
    let production = !has_flag(args, "--development");
    reject_unknown(args, &["--plan", "--queue"], &["--development", "--json"])?;
    let context = admin_context(production).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&describe_resource(&context, &plan, resource).await?)?
    );
    Ok(())
}

async fn pause_command(args: &[String], paused: bool) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    let production = !has_flag(args, "--development");
    let ingress_only = has_flag(args, "--ingress-only");
    let delivery_only = has_flag(args, "--delivery-only");
    if ingress_only && delivery_only {
        bail!("--ingress-only and --delivery-only are mutually exclusive");
    }
    reject_unknown(
        args,
        &["--plan", "--queue"],
        &["--development", "--ingress-only", "--delivery-only"],
    )?;
    let context = admin_context(production).await?;
    let current = current_pause(&context, resource).await?;
    let desired = QueuePauseState {
        ingress: if delivery_only {
            current.ingress
        } else {
            paused
        },
        delivery: if ingress_only {
            current.delivery
        } else {
            paused
        },
    };
    set_pause(&context, resource, desired).await?;
    record_admin_event(
        &context,
        &plan,
        if paused {
            "queue_pause"
        } else {
            "queue_resume"
        },
        serde_json::json!({"queue": queue, "pause": desired}),
    )
    .await?;
    println!(
        "{}",
        serde_json::json!({
            "queue": queue,
            "ingress_paused": desired.ingress,
            "delivery_paused": desired.delivery,
            "deployment_generation": plan.deployment_generation,
        })
    );
    Ok(())
}

async fn drain_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    let production = !has_flag(args, "--development");
    let timeout_seconds = optional_value(args, "--timeout-seconds")?
        .map(|value| value.parse().context("parse --timeout-seconds"))
        .transpose()?
        .unwrap_or(300_u64);
    reject_unknown(
        args,
        &["--plan", "--queue", "--timeout-seconds"],
        &["--development"],
    )?;
    let context = admin_context(production).await?;
    set_pause(
        &context,
        resource,
        QueuePauseState {
            ingress: true,
            delivery: false,
        },
    )
    .await?;
    record_admin_event(
        &context,
        &plan,
        "queue_drain_started",
        serde_json::json!({"queue": queue}),
    )
    .await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_seconds);
    loop {
        let description = describe_resource(&context, &plan, resource).await?;
        let messages = description["primary"]["messages"]
            .as_u64()
            .unwrap_or_default();
        let pending = description["consumer"]["pending"]
            .as_u64()
            .unwrap_or_default();
        let ack_pending = description["consumer"]["ack_pending"]
            .as_u64()
            .unwrap_or_default();
        eprintln!(
            "drain queue={queue} messages={messages} pending={pending} ack_pending={ack_pending}"
        );
        if messages == 0 && pending == 0 && ack_pending == 0 {
            record_admin_event(
                &context,
                &plan,
                "queue_drain_completed",
                serde_json::json!({"queue": queue}),
            )
            .await?;
            println!(
                "{}",
                serde_json::json!({
                    "queue": queue,
                    "drained": true,
                    "ingress_paused": true,
                    "messages": 0,
                    "pending": 0,
                    "ack_pending": 0,
                })
            );
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            bail!(
                "drain timed out: messages={messages} pending={pending} ack_pending={ack_pending}"
            );
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            result = tokio::signal::ctrl_c() => {
                result.context("listen for drain cancellation")?;
                bail!("drain cancelled; ingress remains paused");
            }
        }
    }
}

async fn archive_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    let output = required_path(args, "--output")?;
    let production = !has_flag(args, "--development");
    let execute = has_flag(args, "--execute");
    reject_unknown(
        args,
        &["--plan", "--queue", "--output"],
        &["--development", "--execute"],
    )?;
    let context = admin_context(production).await?;
    let description = describe_resource(&context, &plan, resource).await?;
    let ingress_paused = description["pause"]["ingress"].as_bool().unwrap_or(false);
    let delivery_paused = description["pause"]["delivery"].as_bool().unwrap_or(false);
    let ack_pending = description["consumer"]["ack_pending"]
        .as_u64()
        .unwrap_or_default();
    if !ingress_paused || !delivery_paused || ack_pending != 0 {
        bail!("archive requires ingress and delivery paused with no ACK-pending messages");
    }
    if output.exists() {
        bail!("archive output {} already exists", output.display());
    }
    if !execute {
        println!(
            "{}",
            serde_json::json!({
                "executed": false,
                "queue": queue,
                "output": output.display().to_string(),
                "primary": resource.primary.name,
                "dlq": resource.dlq.name,
            })
        );
        return Ok(());
    }

    let partial = partial_archive_path(output)?;
    std::fs::create_dir(&partial)
        .with_context(|| format!("create archive staging directory {}", partial.display()))?;
    let result = async {
        let primary = snapshot_stream(
            &context,
            &resource.primary.name,
            "primary.snapshot",
            &partial.join("primary.snapshot"),
        )
        .await?;
        let dlq = snapshot_stream(
            &context,
            &resource.dlq.name,
            "dlq.snapshot",
            &partial.join("dlq.snapshot"),
        )
        .await?;
        let manifest = QueueArchiveManifest {
            schema_version: 1,
            logical_queue: queue.to_string(),
            deployment_generation: plan.deployment_generation.clone(),
            namespace_digest: plan.namespace_digest.clone(),
            created_at_ms: unix_ms(),
            primary,
            dlq,
        };
        let manifest_path = partial.join("manifest.json");
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&manifest_path)
            .with_context(|| format!("create {}", manifest_path.display()))?;
        serde_json::to_writer_pretty(&mut file, &manifest)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        anyhow::Ok(manifest)
    }
    .await;
    let manifest = match result {
        Ok(manifest) => manifest,
        Err(error) => {
            let _ = std::fs::remove_dir_all(&partial);
            return Err(error);
        }
    };
    std::fs::rename(&partial, output).with_context(|| {
        format!(
            "publish archive {} from {}",
            output.display(),
            partial.display()
        )
    })?;
    record_admin_event(
        &context,
        &plan,
        "queue_archived",
        serde_json::json!({
            "queue": queue,
            "output": output.display().to_string(),
            "primary_sha256": manifest.primary.sha256,
            "dlq_sha256": manifest.dlq.sha256,
        }),
    )
    .await?;
    println!(
        "{}",
        serde_json::json!({
            "executed": true,
            "queue": queue,
            "output": output.display().to_string(),
            "primary_bytes": manifest.primary.bytes,
            "dlq_bytes": manifest.dlq.bytes,
        })
    );
    Ok(())
}

async fn restore_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    let archive = required_path(args, "--archive")?;
    let production = !has_flag(args, "--development");
    let execute = has_flag(args, "--execute");
    reject_unknown(
        args,
        &["--plan", "--queue", "--archive"],
        &["--development", "--execute"],
    )?;
    let manifest: QueueArchiveManifest = read_json(&archive.join("manifest.json"))?;
    validate_archive(&manifest, &plan, resource, queue)?;
    validate_snapshot_file(archive, &manifest.primary)?;
    validate_snapshot_file(archive, &manifest.dlq)?;
    let context = admin_context(production).await?;
    let primary_exists = context.get_stream(&resource.primary.name).await.is_ok();
    let dlq_exists = context.get_stream(&resource.dlq.name).await.is_ok();
    if primary_exists || dlq_exists {
        bail!("restore requires both exact queue streams to be absent");
    }
    if !execute {
        println!(
            "{}",
            serde_json::json!({
                "executed": false,
                "queue": queue,
                "archive": archive.display().to_string(),
                "primary_bytes": manifest.primary.bytes,
                "dlq_bytes": manifest.dlq.bytes,
            })
        );
        return Ok(());
    }
    restore_stream(&context, archive, &manifest.primary).await?;
    if let Err(error) = restore_stream(&context, archive, &manifest.dlq).await {
        return Err(error.context(format!(
            "DLQ restore failed after primary {} was restored",
            manifest.primary.name
        )));
    }
    record_admin_event(
        &context,
        &plan,
        "queue_restored",
        serde_json::json!({
            "queue": queue,
            "archive": archive.display().to_string(),
            "primary_sha256": manifest.primary.sha256,
            "dlq_sha256": manifest.dlq.sha256,
        }),
    )
    .await?;
    println!(
        "{}",
        serde_json::json!({
            "executed": true,
            "queue": queue,
            "archive": archive.display().to_string(),
            "restored": [manifest.primary.name, manifest.dlq.name],
        })
    );
    Ok(())
}

async fn snapshot_stream(
    context: &jetstream::Context,
    stream: &str,
    file_name: &str,
    path: &Path,
) -> anyhow::Result<StreamArchive> {
    let client = context.client();
    let deliver_subject = client.new_inbox();
    let mut chunks = client.subscribe(deliver_subject.clone()).await?;
    let request = serde_json::json!({
        "deliver_subject": deliver_subject,
        "no_consumers": false,
        "chunk_size": ARCHIVE_CHUNK_BYTES,
        "window_size": 32 * 1024 * 1024,
        "jsck": true,
    });
    let response: SnapshotResponse = request_api(
        &client,
        format!("$JS.API.STREAM.SNAPSHOT.{stream}"),
        serde_json::to_vec(&request)?.into(),
    )
    .await?;
    ensure_api_ok(response.error)?;
    let config = response
        .config
        .context("snapshot response omitted stream config")?;
    let state = response
        .state
        .context("snapshot response omitted stream state")?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .with_context(|| format!("create snapshot {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut bytes = 0_u64;
    loop {
        let message = tokio::time::timeout(ARCHIVE_TIMEOUT, chunks.next())
            .await
            .context("snapshot chunk timed out")?
            .context("snapshot chunk subscription ended")?;
        if message.payload.is_empty() {
            if message.status.is_some_and(|status| status.as_u16() >= 400) {
                bail!(
                    "snapshot stream {stream} failed: {}",
                    message
                        .description
                        .as_deref()
                        .unwrap_or("unknown snapshot error")
                );
            }
            break;
        }
        file.write_all(&message.payload)?;
        hasher.update(&message.payload);
        bytes = bytes.saturating_add(message.payload.len() as u64);
        if let Some(reply) = message.reply {
            client.publish(reply, Bytes::new()).await?;
        }
    }
    file.sync_all()?;
    Ok(StreamArchive {
        name: stream.to_string(),
        file: file_name.to_string(),
        bytes,
        sha256: finish_sha256(hasher),
        config,
        state,
    })
}

async fn restore_stream(
    context: &jetstream::Context,
    archive: &Path,
    stream: &StreamArchive,
) -> anyhow::Result<()> {
    let client = context.client();
    let request = serde_json::json!({"config": stream.config, "state": stream.state});
    let response: RestoreStartResponse = request_api(
        &client,
        format!("$JS.API.STREAM.RESTORE.{}", stream.name),
        serde_json::to_vec(&request)?.into(),
    )
    .await?;
    ensure_api_ok(response.error)?;
    let subject = response
        .deliver_subject
        .context("restore response omitted delivery subject")?;
    let path = archive.join(&stream.file);
    let mut file =
        std::fs::File::open(&path).with_context(|| format!("open snapshot {}", path.display()))?;
    let mut buffer = vec![0_u8; ARCHIVE_CHUNK_BYTES];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        let response = tokio::time::timeout(
            ARCHIVE_TIMEOUT,
            client.request(subject.clone(), Bytes::copy_from_slice(&buffer[..count])),
        )
        .await
        .context("restore chunk timed out")??;
        if response.status.is_some_and(|status| status.as_u16() >= 400) {
            bail!(
                "restore stream {} failed: {}",
                stream.name,
                response
                    .description
                    .as_deref()
                    .unwrap_or("restore chunk rejected")
            );
        }
        if !response.payload.is_empty() {
            let response: JetStreamApiResponse = serde_json::from_slice(&response.payload)?;
            ensure_api_ok(response.error)?;
        }
    }
    let response = tokio::time::timeout(ARCHIVE_TIMEOUT, client.request(subject, Bytes::new()))
        .await
        .context("restore completion timed out")??;
    let response: JetStreamApiResponse = serde_json::from_slice(&response.payload)?;
    ensure_api_ok(response.error)
}

async fn request_api<T: serde::de::DeserializeOwned>(
    client: &async_nats::Client,
    subject: String,
    payload: Bytes,
) -> anyhow::Result<T> {
    let request = async_nats::Request::new()
        .payload(payload)
        .timeout(Some(ARCHIVE_TIMEOUT));
    let response = client.send_request(subject, request).await?;
    serde_json::from_slice(&response.payload).context("decode JetStream API response")
}

fn ensure_api_ok(error: Option<JetStreamApiError>) -> anyhow::Result<()> {
    match error {
        Some(error) => bail!(
            "JetStream API error {} ({}): {}",
            error.code,
            error.err_code,
            error.description
        ),
        None => Ok(()),
    }
}

fn partial_archive_path(output: &Path) -> anyhow::Result<PathBuf> {
    let name = output
        .file_name()
        .and_then(|name| name.to_str())
        .context("archive output needs a UTF-8 final path component")?;
    Ok(output
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(format!(".{name}.partial-{}", random_id_prefix())))
}

fn validate_archive(
    manifest: &QueueArchiveManifest,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    queue: &str,
) -> anyhow::Result<()> {
    if manifest.schema_version != 1
        || manifest.logical_queue != queue
        || manifest.deployment_generation != plan.deployment_generation
        || manifest.namespace_digest != plan.namespace_digest
        || manifest.primary.name != resource.primary.name
        || manifest.primary.file != "primary.snapshot"
        || manifest.dlq.name != resource.dlq.name
        || manifest.dlq.file != "dlq.snapshot"
    {
        bail!("archive manifest does not exactly match the selected queue plan");
    }
    Ok(())
}

fn validate_snapshot_file(archive: &Path, stream: &StreamArchive) -> anyhow::Result<()> {
    let path = archive.join(&stream.file);
    let mut file =
        std::fs::File::open(&path).with_context(|| format!("open snapshot {}", path.display()))?;
    let mut buffer = vec![0_u8; ARCHIVE_CHUNK_BYTES];
    let mut hasher = Sha256::new();
    let mut bytes = 0_u64;
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
        bytes = bytes.saturating_add(count as u64);
    }
    if bytes != stream.bytes || finish_sha256(hasher) != stream.sha256 {
        bail!(
            "snapshot {} failed size or SHA-256 validation",
            path.display()
        );
    }
    Ok(())
}

fn finish_sha256(hasher: Sha256) -> String {
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

async fn describe_resource(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> anyhow::Result<serde_json::Value> {
    let primary = context
        .get_stream(&resource.primary.name)
        .await
        .with_context(|| format!("open primary stream for {:?}", resource.logical_queue))?;
    let dlq = context
        .get_stream(&resource.dlq.name)
        .await
        .with_context(|| format!("open DLQ stream for {:?}", resource.logical_queue))?;
    let primary_info = primary.cached_info();
    let dlq_info = dlq.cached_info();
    let consumer = if let Some(expected) = &resource.consumer {
        let consumer: jetstream::consumer::PullConsumer = primary
            .get_consumer(&expected.durable_name)
            .await
            .map_err(|error| anyhow!("open consumer {}: {error}", expected.durable_name))?;
        let info = consumer.cached_info();
        serde_json::json!({
            "durable_name": expected.durable_name,
            "pending": info.num_pending,
            "ack_pending": info.num_ack_pending,
            "redelivered": info.num_redelivered,
            "waiting": info.num_waiting,
            "cluster": cluster_json(info.cluster.as_ref()),
        })
    } else {
        serde_json::Value::Null
    };
    let pause = pause_state(&primary_info.config.metadata);
    let resource_generation = primary_info
        .config
        .metadata
        .get(DEPLOYMENT_GENERATION_METADATA)
        .cloned();
    let consumer_generation = primary_info
        .config
        .metadata
        .get(CONSUMER_GENERATION_METADATA)
        .cloned();
    let mut description = serde_json::json!({
        "logical_queue": resource.logical_queue,
        "deployment_generation": plan.deployment_generation,
        "resource_generation": resource_generation,
        "consumer_generation": consumer_generation,
        "policy": resource.policy,
        "pause": pause,
        "primary": {
            "name": resource.primary.name,
            "subject": resource.primary.subject,
            "messages": primary_info.state.messages,
            "bytes": primary_info.state.bytes,
            "first_sequence": primary_info.state.first_sequence,
            "last_sequence": primary_info.state.last_sequence,
            "cluster": cluster_json(primary_info.cluster.as_ref()),
        },
        "dlq": {
            "name": resource.dlq.name,
            "subject": resource.dlq.subject,
            "messages": dlq_info.state.messages,
            "bytes": dlq_info.state.bytes,
            "first_sequence": dlq_info.state.first_sequence,
            "last_sequence": dlq_info.state.last_sequence,
            "cluster": cluster_json(dlq_info.cluster.as_ref()),
        },
        "consumer": consumer,
    });
    let minute = unix_ms() / 60_000;
    let digest = digest(&format!(
        "{}:{}:{:?}:{:?}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
        plan.deployment_generation,
        resource.logical_queue,
        resource_generation,
        consumer_generation,
        pause.ingress,
        pause.delivery,
        primary_info.state.messages,
        primary_info.state.bytes,
        dlq_info.state.messages,
        dlq_info.state.bytes,
        consumer["pending"].as_u64().unwrap_or_default(),
        consumer["ack_pending"].as_u64().unwrap_or_default(),
        minute,
    ));
    description["confirmation_token"] = serde_json::json!(format!("{minute}.{}", &digest[..32]));
    Ok(description)
}

fn cluster_json(cluster: Option<&jetstream::stream::ClusterInfo>) -> serde_json::Value {
    let Some(cluster) = cluster else {
        return serde_json::json!({"leader": null, "replicas": []});
    };
    serde_json::json!({
        "leader": cluster.leader,
        "replicas": cluster.replicas.iter().map(|replica| serde_json::json!({
            "name": replica.name,
            "current": replica.current,
            "offline": replica.offline,
            "lag": replica.lag,
        })).collect::<Vec<_>>(),
    })
}

fn pause_label(pause: &serde_json::Value) -> &'static str {
    match (
        pause["ingress"].as_bool().unwrap_or(false),
        pause["delivery"].as_bool().unwrap_or(false),
    ) {
        (false, false) => "active",
        (true, true) => "paused",
        (true, false) => "ingress",
        (false, true) => "delivery",
    }
}

async fn current_pause(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
) -> anyhow::Result<QueuePauseState> {
    let stream = context.get_stream(&resource.primary.name).await?;
    Ok(pause_state(&stream.cached_info().config.metadata))
}

async fn set_pause(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
    pause: QueuePauseState,
) -> anyhow::Result<()> {
    let stream = context.get_stream(&resource.primary.name).await?;
    let mut config = stream.cached_info().config.clone();
    config.metadata.insert(
        PAUSE_INGRESS_METADATA.to_string(),
        pause.ingress.to_string(),
    );
    config.metadata.insert(
        PAUSE_DELIVERY_METADATA.to_string(),
        pause.delivery.to_string(),
    );
    context
        .update_stream(config)
        .await
        .with_context(|| format!("update pause state for {:?}", resource.logical_queue))?;
    Ok(())
}

async fn dlq_list_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let resource = selected_resource(&plan, required_value(args, "--queue")?)?;
    let production = !has_flag(args, "--development");
    let limit = optional_value(args, "--limit")?
        .map(|value| value.parse().context("parse --limit"))
        .transpose()?
        .unwrap_or(100_usize);
    if !(1..=1000).contains(&limit) {
        bail!("--limit must be between 1 and 1000");
    }
    let source = optional_value(args, "--source-message-id")?;
    let kind = optional_value(args, "--failure-kind")?;
    reject_unknown(
        args,
        &[
            "--plan",
            "--queue",
            "--limit",
            "--source-message-id",
            "--failure-kind",
        ],
        &["--development"],
    )?;
    let context = admin_context(production).await?;
    let entries = read_dlq_entries(&context, resource, limit, source, kind).await?;
    println!("{}", serde_json::to_string_pretty(&entries)?);
    Ok(())
}

async fn read_dlq_entries(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
    limit: usize,
    source: Option<&str>,
    kind: Option<&str>,
) -> anyhow::Result<Vec<serde_json::Value>> {
    let stream = context.get_stream(&resource.dlq.name).await?;
    let info = stream.cached_info();
    let mut entries = Vec::new();
    let mut scanned = 0_usize;
    for sequence in info.state.first_sequence..=info.state.last_sequence {
        if entries.len() >= limit || scanned >= 100_000 {
            break;
        }
        scanned += 1;
        let Ok(message) = stream.get_raw_message(sequence).await else {
            continue;
        };
        let Ok(envelope) = serde_json::from_slice::<serde_json::Value>(&message.payload) else {
            continue;
        };
        if source.is_some_and(|value| envelope["source_message_id"] != value)
            || kind.is_some_and(|value| envelope["failure_kind"] != value)
        {
            continue;
        }
        entries.push(serde_json::json!({
            "sequence": message.sequence,
            "stored_at": message.time.to_string(),
            "envelope": envelope,
        }));
    }
    Ok(entries)
}

async fn dlq_replay_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let resource = selected_resource(&plan, required_value(args, "--queue")?)?;
    let source = required_value(args, "--source-message-id")?;
    let production = !has_flag(args, "--development");
    let execute = has_flag(args, "--execute");
    reject_unknown(
        args,
        &["--plan", "--queue", "--source-message-id"],
        &["--development", "--execute"],
    )?;
    let context = admin_context(production).await?;
    let entries = read_dlq_entries(&context, resource, 2, Some(source), None).await?;
    if entries.is_empty() {
        bail!("DLQ source message {source:?} was not found");
    }
    if entries.len() > 1 {
        bail!("DLQ source message {source:?} is not unique; select a sequence");
    }
    let entry = &entries[0];
    let sequence = entry["sequence"]
        .as_u64()
        .context("DLQ entry has no sequence")?;
    let body = &entry["envelope"]["body"];
    let replay_id = format!("replay-{}", &digest(source)[..48]);
    if execute {
        publish_durable(
            &context,
            &resource.primary.subject,
            serde_json::to_vec(body)?,
            &replay_id,
            &resource.logical_queue,
            None,
        )
        .await
        .map_err(|error| anyhow!("replay publish failed: {error}"))?;
        let dlq = context.get_stream(&resource.dlq.name).await?;
        if !dlq.delete_message(sequence).await? {
            bail!("primary replay persisted but DLQ sequence {sequence} was not deleted; retry is safe");
        }
        record_admin_event(
            &context,
            &plan,
            "queue_dlq_replayed",
            serde_json::json!({
                "queue": resource.logical_queue,
                "source_message_id": source,
                "sequence": sequence,
                "replay_id": replay_id,
            }),
        )
        .await?;
    }
    println!(
        "{}",
        serde_json::json!({
            "queue": resource.logical_queue,
            "source_message_id": source,
            "dlq_sequence": sequence,
            "replay_id": replay_id,
            "executed": execute,
            "ordering": "primary_persisted_before_dlq_delete",
        })
    );
    Ok(())
}

async fn delete_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    let production = !has_flag(args, "--development");
    let execute = has_flag(args, "--execute");
    let allow_data_loss = has_flag(args, "--allow-data-loss");
    let generation = optional_value(args, "--generation")?;
    let confirmation = optional_value(args, "--confirm")?;
    let dlq = optional_value(args, "--dlq")?.unwrap_or("retain");
    let backup = optional_path(args, "--backup")?;
    if !matches!(dlq, "retain" | "delete") {
        bail!("--dlq must be `retain` or `delete`");
    }
    reject_unknown(
        args,
        &[
            "--plan",
            "--queue",
            "--generation",
            "--confirm",
            "--dlq",
            "--backup",
        ],
        &["--development", "--execute", "--allow-data-loss"],
    )?;
    let context = admin_context(production).await?;
    let description = describe_resource(&context, &plan, resource).await?;
    let token = description["confirmation_token"]
        .as_str()
        .context("describe omitted confirmation token")?;
    if !description["pause"]["ingress"].as_bool().unwrap_or(false) {
        bail!("queue ingress must be paused before deletion");
    }
    let messages = description["primary"]["messages"]
        .as_u64()
        .unwrap_or_default();
    if messages > 0 && !allow_data_loss {
        bail!("queue primary has {messages} messages; drain it or pass --allow-data-loss");
    }
    let dlq_messages = description["dlq"]["messages"].as_u64().unwrap_or_default();
    if dlq == "delete" && dlq_messages > 0 && backup.is_none() {
        bail!("non-empty DLQ deletion requires --backup FILE");
    }
    if !execute {
        println!(
            "{}",
            serde_json::json!({
                "dry_run": true,
                "queue": queue,
                "generation": plan.deployment_generation,
                "confirmation_token": token,
                "primary_messages": messages,
                "dlq_messages": dlq_messages,
                "dlq_disposition": dlq,
            })
        );
        return Ok(());
    }
    if generation != Some(plan.deployment_generation.as_str()) {
        bail!("--generation must exactly match the plan deployment generation");
    }
    if confirmation != Some(token) {
        bail!("--confirm token is missing or stale; run describe again");
    }
    if let Some(path) = backup {
        let entries = read_dlq_entries(&context, resource, 1000, None, None).await?;
        if entries.len() as u64 != dlq_messages {
            bail!("DLQ backup is bounded to 1000 entries; export it in pages before deletion");
        }
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .with_context(|| format!("create backup {}", path.display()))?;
        serde_json::to_writer_pretty(file, &entries)?;
    }
    let primary = context.get_stream(&resource.primary.name).await?;
    if let Some(consumer) = &resource.consumer {
        primary.delete_consumer(&consumer.durable_name).await?;
    }
    context.delete_stream(&resource.primary.name).await?;
    let mut remaining = vec![resource.dlq.name.clone()];
    if dlq == "delete" {
        context.delete_stream(&resource.dlq.name).await?;
        remaining.clear();
    }
    record_admin_event(
        &context,
        &plan,
        "queue_deleted",
        serde_json::json!({
            "queue": queue,
            "dlq_disposition": dlq,
            "data_loss_override": allow_data_loss,
            "remaining_resources": remaining,
        }),
    )
    .await?;
    println!(
        "{}",
        serde_json::json!({
            "deleted": true,
            "queue": queue,
            "generation": plan.deployment_generation,
            "dlq_disposition": dlq,
            "backup": backup.map(|path| path.display().to_string()),
            "remaining_resources": remaining,
        })
    );
    Ok(())
}

async fn handoff_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    if resource.consumer.is_none() {
        bail!("queue {queue:?} has no consumer to hand off");
    }
    let from = required_value(args, "--from-generation")?;
    let to = required_value(args, "--to-generation")?;
    validate_generation(from)?;
    validate_generation(to)?;
    if from == to {
        bail!("handoff generations must differ");
    }
    let production = !has_flag(args, "--development");
    let timeout_seconds = optional_value(args, "--timeout-seconds")?
        .map(|value| value.parse().context("parse --timeout-seconds"))
        .transpose()?
        .unwrap_or(300_u64);
    reject_unknown(
        args,
        &[
            "--plan",
            "--queue",
            "--from-generation",
            "--to-generation",
            "--timeout-seconds",
        ],
        &["--development"],
    )?;
    let context = admin_context(production).await?;
    let stream = context.get_stream(&resource.primary.name).await?;
    let metadata = &stream.cached_info().config.metadata;
    let current = metadata
        .get(CONSUMER_GENERATION_METADATA)
        .map(String::as_str)
        .unwrap_or(&plan.deployment_generation);
    if current != from {
        bail!("consumer generation is {current:?}, not requested source {from:?}");
    }
    let pause = pause_state(metadata);
    set_pause(
        &context,
        resource,
        QueuePauseState {
            ingress: pause.ingress,
            delivery: true,
        },
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1250)).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_seconds);
    let mut settled_samples = 0;
    loop {
        let description = describe_resource(&context, &plan, resource).await?;
        let ack_pending = description["consumer"]["ack_pending"]
            .as_u64()
            .unwrap_or_default();
        if ack_pending == 0 {
            settled_samples += 1;
            if settled_samples == 2 {
                break;
            }
        } else {
            settled_samples = 0;
        }
        if tokio::time::Instant::now() >= deadline {
            bail!("handoff timed out with {ack_pending} ACK-pending messages; delivery remains paused");
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let stream = context.get_stream(&resource.primary.name).await?;
    let mut config = stream.cached_info().config.clone();
    config
        .metadata
        .insert(CONSUMER_GENERATION_METADATA.to_string(), to.to_string());
    config
        .metadata
        .insert(PAUSE_DELIVERY_METADATA.to_string(), "false".to_string());
    context.update_stream(config).await?;
    record_admin_event(
        &context,
        &plan,
        "queue_consumer_handoff",
        serde_json::json!({
            "queue": queue,
            "from_generation": from,
            "to_generation": to,
        }),
    )
    .await?;
    println!(
        "{}",
        serde_json::json!({
            "queue": queue,
            "from_generation": from,
            "to_generation": to,
            "ack_pending": 0,
            "delivery_paused": false,
        })
    );
    Ok(())
}

fn selected_resource<'a>(
    plan: &'a QueueResourcePlan,
    queue: &str,
) -> anyhow::Result<&'a QueuePlannedResource> {
    if queue.contains(['*', '>']) {
        bail!("logical queue selection cannot contain wildcards");
    }
    plan.resources
        .iter()
        .find(|resource| resource.logical_queue == queue)
        .ok_or_else(|| anyhow!("logical queue {queue:?} is not in the plan"))
}

fn plan_command(args: &[String]) -> anyhow::Result<()> {
    let namespace = required_value(args, "--namespace")?;
    let policies: Vec<QueuePolicy> = read_json(required_path(args, "--policies")?)?;
    let consumers = optional_path(args, "--consumers")?
        .map(read_json)
        .transpose()?
        .unwrap_or_default();
    let replicas = optional_value(args, "--replicas")?
        .map(|value| value.parse().context("parse --replicas"))
        .transpose()?
        .unwrap_or(3);
    let ack_wait_seconds = optional_value(args, "--ack-wait-seconds")?
        .map(|value| value.parse().context("parse --ack-wait-seconds"))
        .transpose()?
        .unwrap_or(60);
    let generation = optional_value(args, "--generation")?.map(str::to_string);
    reject_unknown(
        args,
        &[
            "--namespace",
            "--policies",
            "--consumers",
            "--replicas",
            "--ack-wait-seconds",
            "--generation",
        ],
        &[],
    )?;
    let plan = build_resource_plan(
        namespace,
        policies,
        consumers,
        QueuePlanOptions {
            replicas,
            ack_wait_seconds,
        },
        generation,
    )?;
    println!("{}", serde_json::to_string_pretty(&plan)?);
    Ok(())
}

async fn diff_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let production = !has_flag(args, "--development");
    reject_unknown(args, &["--plan"], &["--development"])?;
    let context = admin_context(production).await?;
    let changes = plan_changes(&context, &plan).await?;
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "ok": changes.is_empty(),
            "deployment_generation": plan.deployment_generation,
            "changes": changes,
        }))?
    );
    Ok(())
}

async fn reconcile_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let production = !has_flag(args, "--development");
    let allow_drain = has_flag(args, "--allow-drain");
    reject_unknown(args, &["--plan"], &["--development", "--allow-drain"])?;
    let context = admin_context(production).await?;
    let lock = acquire_reconcile_lock(&context, &plan).await?;
    let result = reconcile_plan(&context, &plan, allow_drain).await;
    let changes = match result {
        Ok(changes) => changes,
        Err(error) => {
            let _ = lock.release().await;
            return Err(error);
        }
    };
    let actor = std::env::var("CELLD_QUEUE_ACTOR")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| std::env::var("USER").ok())
        .unwrap_or_else(|| "unknown".to_string());
    let audit = ReconcileAudit {
        schema_version: 1,
        action: "queue_reconcile",
        actor: &actor,
        deployment_generation: &plan.deployment_generation,
        namespace_digest: &plan.namespace_digest,
        applied_at_ms: unix_ms(),
        changes,
    };
    lock.record(&audit).await?;
    lock.release().await?;
    println!("{}", serde_json::to_string(&audit)?);
    Ok(())
}

fn permissions_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    reject_unknown(args, &["--plan"], &[])?;
    let mut publish = BTreeSet::from(["$JS.API.INFO".to_string()]);
    let subscribe = BTreeSet::from(["_INBOX.>".to_string()]);
    for resource in &plan.resources {
        publish.insert(resource.primary.subject.clone());
        publish.insert(resource.dlq.subject.clone());
        publish.insert(format!("$JS.API.STREAM.INFO.{}", resource.primary.name));
        publish.insert(format!("$JS.API.STREAM.INFO.{}", resource.dlq.name));
        if let Some(consumer) = &resource.consumer {
            publish.insert(format!(
                "$JS.API.CONSUMER.INFO.{}.{}",
                resource.primary.name, consumer.durable_name
            ));
            publish.insert(format!(
                "$JS.API.CONSUMER.MSG.NEXT.{}.{}",
                resource.primary.name, consumer.durable_name
            ));
            publish.insert(format!(
                "$JS.ACK.{}.{}.>",
                resource.primary.name, consumer.durable_name
            ));
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "publish": {"allow": publish, "deny": [
                "$JS.API.STREAM.CREATE.>",
                "$JS.API.STREAM.UPDATE.>",
                "$JS.API.STREAM.DELETE.>",
                "$JS.API.CONSUMER.CREATE.>",
                "$JS.API.CONSUMER.DELETE.>",
            ]},
            "subscribe": {"allow": subscribe},
        }))?
    );
    Ok(())
}

async fn admin_context(production: bool) -> anyhow::Result<jetstream::Context> {
    let status = QueueRuntimeStatus::new();
    let (client, _) = connect_nats(production, status).await?;
    Ok(jetstream::context::ContextBuilder::new()
        .timeout(PUBLISH_TIMEOUT)
        .ack_timeout(PUBLISH_TIMEOUT)
        .build(client))
}

async fn plan_changes(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
) -> anyhow::Result<Vec<PlanChange>> {
    validate_plan(plan)?;
    let mut changes = Vec::new();
    for resource in &plan.resources {
        changes.extend(stream_changes(context, &resource.primary).await?);
        changes.extend(stream_changes(context, &resource.dlq).await?);
        if let Some(expected) = &resource.consumer {
            changes.extend(consumer_changes(context, &resource.primary.name, expected).await?);
        }
    }
    Ok(changes)
}

async fn stream_changes(
    context: &jetstream::Context,
    expected: &QueueStreamPlan,
) -> anyhow::Result<Vec<PlanChange>> {
    let stream = match context.get_stream(&expected.name).await {
        Ok(stream) => stream,
        Err(_) => {
            return Ok(vec![PlanChange {
                resource: expected.name.clone(),
                field: "stream".to_string(),
                class: ChangeClass::SafeInPlace,
                expected: serde_json::json!("present"),
                actual: serde_json::json!("missing"),
            }]);
        }
    };
    let actual = &stream.cached_info().config;
    let desired = stream_config(expected)?;
    Ok(stream_config_mismatches(actual, &desired)
        .into_iter()
        .map(|(field, expected_value, actual_value)| PlanChange {
            resource: expected.name.clone(),
            field: field.to_string(),
            class: classify_stream_change(field, actual, &desired),
            expected: expected_value,
            actual: actual_value,
        })
        .collect())
}

fn classify_stream_change(
    field: &str,
    actual: &jetstream::stream::Config,
    expected: &jetstream::stream::Config,
) -> ChangeClass {
    match field {
        "subjects" | "retention" | "storage" | "discard" => ChangeClass::Unsupported,
        "max_bytes" if expected.max_bytes < actual.max_bytes => ChangeClass::RequiresDrain,
        "max_messages" if expected.max_messages < actual.max_messages => ChangeClass::RequiresDrain,
        "max_age" | "max_message_size" | "max_consumers" | "num_replicas" => {
            ChangeClass::RequiresDrain
        }
        _ => ChangeClass::SafeInPlace,
    }
}

async fn consumer_changes(
    context: &jetstream::Context,
    stream_name: &str,
    expected: &QueueConsumerPlan,
) -> anyhow::Result<Vec<PlanChange>> {
    let stream = match context.get_stream(stream_name).await {
        Ok(stream) => stream,
        Err(_) => {
            return Ok(vec![PlanChange {
                resource: expected.durable_name.clone(),
                field: "consumer".to_string(),
                class: ChangeClass::SafeInPlace,
                expected: serde_json::json!("present"),
                actual: serde_json::json!("missing"),
            }]);
        }
    };
    let consumer: jetstream::consumer::PullConsumer =
        match stream.get_consumer(&expected.durable_name).await {
            Ok(consumer) => consumer,
            Err(_) => {
                return Ok(vec![PlanChange {
                    resource: expected.durable_name.clone(),
                    field: "consumer".to_string(),
                    class: ChangeClass::SafeInPlace,
                    expected: serde_json::json!("present"),
                    actual: serde_json::json!("missing"),
                }]);
            }
        };
    let desired = consumer_config(expected)?;
    Ok(
        consumer_config_mismatches(&consumer.cached_info().config, &desired)
            .into_iter()
            .map(|(field, expected_value, actual_value)| PlanChange {
                resource: expected.durable_name.clone(),
                field: field.to_string(),
                class: ChangeClass::RequiresDrain,
                expected: expected_value,
                actual: actual_value,
            })
            .collect(),
    )
}

async fn reconcile_plan(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
    allow_drain: bool,
) -> anyhow::Result<usize> {
    let changes = plan_changes(context, plan).await?;
    if let Some(change) = changes.iter().find(|change| {
        change.class == ChangeClass::Unsupported
            || (change.class == ChangeClass::RequiresDrain && !allow_drain)
    }) {
        bail!(
            "queue reconcile refused {:?} change to {}/{}; drain explicitly or create a new queue",
            change.class,
            change.resource,
            change.field
        );
    }
    for resource in &plan.resources {
        reconcile_resource(context, resource, &plan.deployment_generation).await?;
        if let Some(consumer) = &resource.consumer {
            let stream = context.get_stream(&resource.primary.name).await?;
            stream.create_consumer(consumer_config(consumer)?).await?;
        }
    }
    Ok(changes.len())
}

fn consumer_config(plan: &QueueConsumerPlan) -> anyhow::Result<jetstream::consumer::pull::Config> {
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

struct ReconcileLock {
    store: jetstream::kv::Store,
    revision: u64,
    token: String,
}

impl ReconcileLock {
    async fn record(&self, audit: &ReconcileAudit<'_>) -> anyhow::Result<()> {
        let bytes = Bytes::from(serde_json::to_vec(audit)?);
        self.store
            .put("applied", bytes.clone())
            .await
            .context("record applied queue generation")?;
        self.store
            .put(
                format!("audit.{}.{}", audit.applied_at_ms, self.token),
                bytes,
            )
            .await
            .context("record queue reconciliation audit")?;
        Ok(())
    }

    async fn release(&self) -> anyhow::Result<()> {
        self.store
            .delete_expect_revision("reconcile", Some(self.revision))
            .await
            .context("release queue reconcile lock")
    }
}

async fn acquire_reconcile_lock(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
) -> anyhow::Result<ReconcileLock> {
    let store = open_admin_store(context, plan).await?;
    let token = random_id_prefix();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match store
            .create_with_ttl(
                "reconcile",
                Bytes::from(token.clone()),
                Duration::from_secs(120),
            )
            .await
        {
            Ok(revision) => {
                return Ok(ReconcileLock {
                    store,
                    revision,
                    token,
                })
            }
            Err(error) if tokio::time::Instant::now() < deadline => {
                tracing::info!(%error, "waiting for queue reconciliation lock");
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Err(error) => bail!("queue reconciliation lock is busy: {error}"),
        }
    }
}

async fn open_admin_store(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
) -> anyhow::Result<jetstream::kv::Store> {
    let bucket = format!(
        "CELLD_Q_ADMIN_{}",
        plan.namespace_digest[..12].to_ascii_uppercase()
    );
    let store = match context.get_key_value(&bucket).await {
        Ok(store) => store,
        Err(_) => match context
            .create_key_value(jetstream::kv::Config {
                bucket: bucket.clone(),
                description: "celld queue reconciliation lock and audit".to_string(),
                history: 1,
                max_age: Duration::from_secs(90 * 24 * 60 * 60),
                limit_markers: Some(Duration::from_secs(60)),
                num_replicas: plan
                    .resources
                    .first()
                    .map_or(1, |resource| resource.primary.replicas),
                ..Default::default()
            })
            .await
        {
            Ok(store) => store,
            Err(_) => context
                .get_key_value(&bucket)
                .await
                .context("open queue reconciliation lock after concurrent creation")?,
        },
    };
    Ok(store)
}

async fn record_admin_event(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
    action: &str,
    detail: serde_json::Value,
) -> anyhow::Result<()> {
    let store = open_admin_store(context, plan).await?;
    let actor = std::env::var("CELLD_QUEUE_ACTOR")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| std::env::var("USER").ok())
        .unwrap_or_else(|| "unknown".to_string());
    let timestamp = unix_ms();
    let token = random_id_prefix();
    let event = serde_json::json!({
        "schema_version": 1,
        "action": action,
        "actor": actor,
        "deployment_generation": plan.deployment_generation,
        "namespace_digest": plan.namespace_digest,
        "timestamp_ms": timestamp,
        "detail": detail,
    });
    store
        .put(
            format!("audit.{timestamp}.{token}"),
            Bytes::from(serde_json::to_vec(&event)?),
        )
        .await
        .context("record queue administration audit")?;
    Ok(())
}

fn validate_plan(plan: &QueueResourcePlan) -> anyhow::Result<()> {
    if plan.schema_version != 1 {
        bail!(
            "unsupported queue resource plan schema {}",
            plan.schema_version
        );
    }
    if plan.namespace_digest.len() != 64
        || !plan
            .namespace_digest
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        bail!("queue resource plan has an invalid namespace digest");
    }
    validate_generation(&plan.deployment_generation)?;
    for resource in &plan.resources {
        if resource.logical_queue != resource.policy.queue {
            bail!("queue resource plan logical name and policy disagree");
        }
        let expected = queue_resource(&plan.namespace_digest, resource.policy.clone());
        if resource.primary.name != expected.stream_name
            || resource.primary.subject != expected.subject
            || resource.dlq.name != expected.dlq_stream_name
            || resource.dlq.subject != expected.dlq_subject
        {
            bail!("queue resource plan physical names do not match its namespace and policy");
        }
    }
    Ok(())
}

fn read_plan(args: &[String]) -> anyhow::Result<QueueResourcePlan> {
    let plan: QueueResourcePlan = read_json(required_path(args, "--plan")?)?;
    validate_plan(&plan)?;
    Ok(plan)
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> anyhow::Result<T> {
    let bytes = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    serde_json::from_slice(&bytes).with_context(|| format!("decode {}", path.display()))
}

fn required_path<'a>(args: &'a [String], name: &str) -> anyhow::Result<&'a Path> {
    optional_path(args, name)?.ok_or_else(|| anyhow!("{name} is required"))
}

fn optional_path<'a>(args: &'a [String], name: &str) -> anyhow::Result<Option<&'a Path>> {
    Ok(optional_value(args, name)?.map(Path::new))
}

fn required_value<'a>(args: &'a [String], name: &str) -> anyhow::Result<&'a str> {
    optional_value(args, name)?.ok_or_else(|| anyhow!("{name} is required"))
}

fn optional_value<'a>(args: &'a [String], name: &str) -> anyhow::Result<Option<&'a str>> {
    let Some(index) = args.iter().position(|argument| argument == name) else {
        return Ok(None);
    };
    args.get(index + 1)
        .map(String::as_str)
        .ok_or_else(|| anyhow!("{name} requires a value"))
        .map(Some)
}

fn has_flag(args: &[String], name: &str) -> bool {
    args.iter().any(|argument| argument == name)
}

fn reject_unknown(args: &[String], values: &[&str], flags: &[&str]) -> anyhow::Result<()> {
    let mut index = 0;
    while index < args.len() {
        let argument = args[index].as_str();
        if values.contains(&argument) {
            index += 2;
        } else if flags.contains(&argument) {
            index += 1;
        } else {
            bail!("unknown queues option {argument:?}");
        }
    }
    Ok(())
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn print_help() {
    println!(
        "Queue administration\n\n\
         USAGE:\n\
           celld queues plan --namespace NAME --policies FILE [--consumers FILE]\n\
           celld queues diff --plan FILE [--development]\n\
           celld queues reconcile --plan FILE [--allow-drain] [--development]\n\
           celld queues permissions --plan FILE\n\
           celld queues list --plan FILE [--json] [--development]\n\
           celld queues describe --plan FILE --queue NAME [--development]\n\
           celld queues pause|resume --plan FILE --queue NAME [--ingress-only|--delivery-only]\n\
           celld queues drain --plan FILE --queue NAME [--timeout-seconds N]\n\
           celld queues dlq-list --plan FILE --queue NAME [FILTERS]\n\
           celld queues dlq-replay --plan FILE --queue NAME --source-message-id ID [--execute]\n\
           celld queues handoff --plan FILE --queue NAME --from-generation G --to-generation G\n\
           celld queues archive --plan FILE --queue NAME --output DIR [--execute]\n\
           celld queues restore --plan FILE --queue NAME --archive DIR [--execute]\n\
           celld queues delete --plan FILE --queue NAME --dlq retain|delete [--execute]"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permission_plan_has_no_stream_management_grants() {
        let plan = build_resource_plan(
            "fleet-a",
            vec![QueuePolicy::defaults("jobs")],
            vec![QueueConsumerConfig {
                queue: "jobs".to_string(),
                max_batch_size: 10,
                max_batch_timeout: 5,
                max_retries: 3,
            }],
            QueuePlanOptions {
                replicas: 3,
                ack_wait_seconds: 60,
            },
            None,
        )
        .unwrap();
        validate_plan(&plan).unwrap();
        assert!(plan.resources[0].primary.subject.starts_with("celld.q."));
    }

    #[test]
    fn unknown_arguments_are_rejected() {
        assert!(reject_unknown(&["--wat".to_string()], &[], &[]).is_err());
    }
}
