// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use super::adapters::{archive, nats_lifecycle, peer_auth};
use super::*;
use bytes::Bytes;
use celld_queue_core::model::{
    build_resource_plan, QueueConsumerConfig, QueueConsumerPlan, QueuePlanOptions,
    QueuePlannedResource, QueuePolicy, QueueResourcePlan, QueueStreamPlan,
};
use celld_queue_core::{control, hibernation, lifecycle};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};

const ARCHIVE_CHUNK_BYTES: usize = 1024 * 1024;
const ARCHIVE_TIMEOUT: Duration = Duration::from_secs(300);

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

#[derive(Debug, Deserialize)]
struct QueueConsumerPlanInput {
    #[serde(flatten)]
    config: QueueConsumerConfig,
    #[serde(default)]
    artifact_id: Option<String>,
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
        "lifecycle-describe" => lifecycle_describe_command(args).await,
        "lifecycle-repair" => lifecycle_repair_command(args).await,
        "lifecycle-controller" => lifecycle_controller_command(args).await,
        "control-activate" => control_activation_command(args, true).await,
        "control-deactivate" => control_activation_command(args, false).await,
        "operation-resume" => operation_resume_command(args).await,
        "repair" => repair_command(args).await,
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

async fn lifecycle_describe_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let resource = selected_resource(&plan, required_value(args, "--queue")?)?;
    let production = !has_flag(args, "--development");
    reject_unknown(args, &["--plan", "--queue"], &["--development"])?;
    let context = admin_context(production).await?;
    let store = context
        .get_key_value(admin_bucket_name(&plan))
        .await
        .context("open durable queue lifecycle catalog")?;
    let operation = hibernation::inspect_current_operation(
        &nats_lifecycle::NatsQueueLifecycleStore::new(&store),
        &plan.namespace_digest,
        &resource.logical_queue,
        &resource.primary.name,
    )
    .await
    .context("inspect durable queue hibernation operation")?;
    let operation_description = match operation {
        None => serde_json::json!({
            "record_status": "missing",
        }),
        Some((revision, hibernation::QueueHibernationRead::Valid(operation))) => {
            serde_json::json!({
                "record_status": "valid",
                "revision": revision,
                "record": operation,
            })
        }
        Some((revision, hibernation::QueueHibernationRead::RepairRequired(repair))) => {
            serde_json::json!({
                "record_status": "invalid",
                "revision": revision,
                "repair_projection": repair,
                "remediation": "do not resume archive/delete/restore; inspect the immutable archive and seal lifecycle repair evidence",
            })
        }
    };
    let desired_config_digest = lifecycle::desired_config_digest(&plan, resource)
        .context("derive desired lifecycle configuration digest")?;
    let loaded = nats_lifecycle::load_lifecycle_record(&store, &plan, resource)
        .await
        .context("read durable queue lifecycle record")?;
    let mut description = match loaded {
        None => serde_json::json!({
            "logical_queue": resource.logical_queue,
            "physical_queue": resource.primary.name,
            "record_status": "missing",
            "effective_state": lifecycle::QueueLifecycleState::RepairRequired,
            "repairable": false,
            "desired_config_digest": desired_config_digest,
            "remediation": "run queues reconcile to create a sealed lifecycle record",
        }),
        Some((revision, lifecycle::QueueLifecycleRead::RepairRequired(repair))) => {
            serde_json::json!({
                "logical_queue": resource.logical_queue,
                "physical_queue": resource.primary.name,
                "record_status": "invalid",
                "effective_state": lifecycle::QueueLifecycleState::RepairRequired,
                "revision": revision,
                "repairable": false,
                "desired_config_digest": desired_config_digest,
                "repair_projection": repair,
                "remediation": "run queues reconcile to seal corruption evidence, then describe and repair with exact guards",
            })
        }
        Some((revision, lifecycle::QueueLifecycleRead::Valid(record))) => {
            let repairable = record.state == lifecycle::QueueLifecycleState::RepairRequired
                && record.config_digest == desired_config_digest;
            let repair_guard = repairable.then(|| {
                serde_json::json!({
                    "expected_revision": revision,
                    "expected_generation": record.generation,
                    "expected_config_digest": record.config_digest,
                })
            });
            serde_json::json!({
                "logical_queue": resource.logical_queue,
                "physical_queue": resource.primary.name,
                "record_status": "valid",
                "effective_state": record.state,
                "revision": revision,
                "repairable": repairable,
                "matches_desired_config": record.config_digest == desired_config_digest,
                "desired_config_digest": desired_config_digest,
                "repair_guard": repair_guard,
                "record": record,
            })
        }
    };
    description["operation"] = operation_description;
    println!("{}", serde_json::to_string_pretty(&description)?);
    Ok(())
}

async fn lifecycle_repair_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    let expected_revision = required_value(args, "--expected-revision")?
        .parse::<u64>()
        .context("parse --expected-revision")?;
    let expected_generation = required_value(args, "--expected-generation")?
        .parse::<u64>()
        .context("parse --expected-generation")?;
    let expected_config_digest = required_value(args, "--expected-config-digest")?;
    let production = !has_flag(args, "--development");
    let confirmed = has_flag(args, "--confirm-repair-required");
    reject_unknown(
        args,
        &[
            "--plan",
            "--queue",
            "--expected-revision",
            "--expected-generation",
            "--expected-config-digest",
        ],
        &["--development", "--confirm-repair-required"],
    )?;
    if expected_revision == 0 || expected_generation == 0 {
        bail!("lifecycle repair revision and generation guards must be positive");
    }
    if !confirmed {
        bail!(
            "lifecycle repair requires --confirm-repair-required after inspecting lifecycle-describe"
        );
    }

    let context = admin_context(production).await?;
    let lock = acquire_reconcile_lock(&context, &plan).await?;
    let repair_result: anyhow::Result<serde_json::Value> = async {
        let changes = lifecycle_materialization_changes(&context, &plan, resource).await?;
        if !changes.is_empty() {
            bail!(
                "lifecycle repair refused because live resources do not match the plan: {}",
                serde_json::to_string(&changes)?
            );
        }
        let observed_config_digest = lifecycle::desired_config_digest(&plan, resource)
            .context("derive independently observed lifecycle configuration digest")?;
        if observed_config_digest != expected_config_digest {
            bail!(
                "lifecycle repair plan digest does not match --expected-config-digest; describe and retry"
            );
        }
        let lifecycle_store = nats_lifecycle::NatsQueueLifecycleStore::new(&lock.store);
        let outcome = lifecycle::repair_lifecycle_record(
            &lifecycle_store,
            &plan,
            resource,
            lifecycle::QueueLifecycleRepairRequest {
                expected_revision,
                expected_generation,
                expected_config_digest,
                observed_config_digest: &observed_config_digest,
                now_ms: unix_ms(),
            },
        )
        .await
        .context("repair durable queue lifecycle record")?;
        record_admin_event(
            &context,
            &plan,
            "queue_lifecycle_repair",
            serde_json::json!({
                "queue": queue,
                "physical_queue": resource.primary.name,
                "previous_revision": expected_revision,
                "revision": outcome.revision,
                "previous_generation": outcome.previous_generation,
                "generation": outcome.record.generation,
                "config_digest": outcome.record.config_digest,
            }),
        )
        .await?;
        Ok(serde_json::json!({
            "action": "queue_lifecycle_repair",
            "logical_queue": queue,
            "physical_queue": resource.primary.name,
            "previous_revision": expected_revision,
            "revision": outcome.revision,
            "previous_generation": outcome.previous_generation,
            "generation": outcome.record.generation,
            "state": outcome.record.state,
            "config_digest": outcome.record.config_digest,
            "updated_at_ms": outcome.record.updated_at_ms,
        }))
    }
    .await;
    let output = match repair_result {
        Ok(output) => output,
        Err(error) => {
            let _ = lock.release().await;
            return Err(error);
        }
    };
    lock.release().await?;
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

#[derive(Debug)]
struct LifecycleControllerQueueState {
    detector: lifecycle::QueueIdleDetector,
    last_activity_at_ms: u64,
    test_observation_offset_ms: u64,
    wake_hint: bool,
}

#[derive(Debug)]
struct LifecycleControllerConfig {
    controller_id: String,
    poll_interval: Duration,
    operation_timeout: Duration,
    always_active: bool,
    development: bool,
}

#[derive(Debug)]
struct LifecycleMaterialization {
    primary_messages: u64,
    pending_messages: u64,
    ack_pending: u64,
    dlq_messages: u64,
    consumer_present: bool,
    config_matches: bool,
}

#[derive(Debug, Serialize)]
struct LifecycleControllerAction {
    queue: String,
    from: lifecycle::QueueLifecycleState,
    to: lifecycle::QueueLifecycleState,
    generation: u64,
    reason: &'static str,
}

async fn lifecycle_controller_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let production = !has_flag(args, "--development");
    let once = has_flag(args, "--once");
    let always_active =
        has_flag(args, "--always-active") || environment_on("CELLD_QUEUE_DORMANCY_ROLLBACK")?;
    let poll_seconds = optional_value(args, "--poll-seconds")?
        .map(|value| value.parse::<u64>().context("parse --poll-seconds"))
        .transpose()?
        .unwrap_or(1);
    if !(1..=300).contains(&poll_seconds) {
        bail!("--poll-seconds must be between 1 and 300");
    }
    let operation_timeout = operation_timeout(args, 30)?;
    let test_initial_idle_seconds = optional_value(args, "--test-initial-idle-seconds")?
        .map(|value| {
            value
                .parse::<u64>()
                .context("parse --test-initial-idle-seconds")
        })
        .transpose()?;
    if test_initial_idle_seconds.is_some() && production {
        bail!("--test-initial-idle-seconds is available only with --development");
    }
    reject_unknown(
        args,
        &[
            "--plan",
            "--poll-seconds",
            "--timeout-seconds",
            "--test-initial-idle-seconds",
        ],
        &["--development", "--once", "--always-active"],
    )?;
    if plan.control_mode != QueueControlMode::Authoritative {
        bail!("consumer dormancy requires an authoritative queue-control plan");
    }
    for resource in &plan.resources {
        if (resource.policy.lifecycle.dormancy_enabled || resource.policy.lifecycle.archive_enabled)
            && resource.consumer.is_none()
        {
            bail!(
                "queue {:?} enables lifecycle materialization without a declared consumer",
                resource.logical_queue
            );
        }
    }

    let context = admin_context(production).await?;
    let store = open_admin_store(&context, &plan).await?;
    let lease_store = admin_lease_store().await?;
    for resource in &plan.resources {
        let control = read_stored_control(&store, &plan, resource).await?;
        if (resource.policy.lifecycle.dormancy_enabled || resource.policy.lifecycle.archive_enabled)
            && !control.record.authority_enabled
        {
            bail!(
                "queue {:?} has inert KV authority; activate it before starting lifecycle materialization",
                resource.logical_queue
            );
        }
    }

    let config = LifecycleControllerConfig {
        controller_id: format!("lifecycle-controller-{}", random_id_prefix()),
        poll_interval: Duration::from_secs(poll_seconds),
        operation_timeout,
        always_active,
        development: !production,
    };
    let now_ms = unix_ms();
    let initial_offset = test_initial_idle_seconds
        .unwrap_or_default()
        .saturating_mul(1_000);
    let mut queue_state = plan
        .resources
        .iter()
        .map(|resource| {
            (
                resource.logical_queue.clone(),
                LifecycleControllerQueueState {
                    detector: lifecycle::QueueIdleDetector::default(),
                    last_activity_at_ms: now_ms,
                    test_observation_offset_ms: initial_offset,
                    wake_hint: false,
                },
            )
        })
        .collect::<BTreeMap<_, _>>();

    if once {
        let actions = lifecycle_controller_pass(
            &context,
            &store,
            &lease_store,
            &plan,
            &config,
            &mut queue_state,
        )
        .await?;
        println!("{}", serde_json::to_string_pretty(&actions)?);
        return Ok(());
    }

    let hint_subject = format!(
        "_CELLD.QUEUE.ACTIVATE.{}.>",
        plan.namespace_digest[..12].to_ascii_uppercase()
    );
    let mut hints = context
        .client()
        .subscribe(hint_subject)
        .await
        .context("subscribe to lifecycle activation hints")?;
    let mut poll = tokio::time::interval(config.poll_interval);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = poll.tick() => {}
            hint = hints.next() => {
                let Some(hint) = hint else {
                    bail!("lifecycle activation-hint subscription ended");
                };
                receive_activation_hint(
                    &plan,
                    hint.subject.as_str(),
                    &hint.payload,
                    &mut queue_state,
                );
            }
            signal = tokio::signal::ctrl_c() => {
                signal.context("listen for lifecycle-controller shutdown")?;
                return Ok(());
            }
        }
        let actions = lifecycle_controller_pass(
            &context,
            &store,
            &lease_store,
            &plan,
            &config,
            &mut queue_state,
        )
        .await?;
        for action in actions {
            println!("{}", serde_json::to_string(&action)?);
        }
    }
}

fn receive_activation_hint(
    plan: &QueueResourcePlan,
    subject: &str,
    bytes: &[u8],
    queue_state: &mut BTreeMap<String, LifecycleControllerQueueState>,
) {
    let hint = match serde_json::from_slice::<lifecycle::QueueActivationHint>(bytes) {
        Ok(hint) => hint,
        Err(error) => {
            warn!(event = "queue_activation_hint_invalid", %error, "ignored an invalid queue activation hint");
            return;
        }
    };
    let Some(resource) = plan
        .resources
        .iter()
        .find(|resource| resource.logical_queue == hint.logical_queue)
    else {
        warn!(event = "queue_activation_hint_unknown", queue = %hint.logical_queue, "ignored an activation hint for an undeclared queue");
        return;
    };
    if let Err(error) = hint.validate(plan, resource) {
        warn!(event = "queue_activation_hint_invalid", queue = %resource.logical_queue, %error, "ignored a mismatched activation hint");
        return;
    }
    let expected_subject = lifecycle::activation_hint_subject(plan, resource);
    if subject != expected_subject {
        warn!(
            event = "queue_activation_hint_invalid",
            queue = %resource.logical_queue,
            %subject,
            %expected_subject,
            "ignored an activation hint delivered on the wrong subject"
        );
        return;
    }
    if let Some(state) = queue_state.get_mut(&resource.logical_queue) {
        state.last_activity_at_ms = unix_ms();
        state.test_observation_offset_ms = 0;
        state.wake_hint = true;
        state.detector = lifecycle::QueueIdleDetector::default();
    }
}

async fn observe_lifecycle_materialization(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
) -> anyhow::Result<LifecycleMaterialization> {
    let primary = context
        .get_stream(&resource.primary.name)
        .await
        .with_context(|| format!("observe primary stream {}", resource.primary.name))?;
    let primary_info = primary.cached_info();
    let primary_messages = primary_info.state.messages;
    let primary_matches =
        stream_config_mismatches(&primary_info.config, &stream_config(&resource.primary)?)
            .is_empty();
    let dlq = context
        .get_stream(&resource.dlq.name)
        .await
        .with_context(|| format!("observe DLQ stream {}", resource.dlq.name))?;
    let dlq_info = dlq.cached_info();
    let dlq_messages = dlq_info.state.messages;
    let dlq_matches =
        stream_config_mismatches(&dlq_info.config, &stream_config(&resource.dlq)?).is_empty();
    let (pending_messages, ack_pending, consumer_present, consumer_matches) =
        match &resource.consumer {
            Some(expected) => {
                let opened: Result<jetstream::consumer::PullConsumer, _> =
                    primary.get_consumer(&expected.durable_name).await;
                match opened {
                    Ok(consumer) => {
                        let info = consumer.cached_info();
                        (
                            info.num_pending,
                            u64::try_from(info.num_ack_pending).unwrap_or(u64::MAX),
                            true,
                            consumer_config_mismatches(&info.config, &consumer_config(expected)?)
                                .is_empty(),
                        )
                    }
                    Err(_) => (0, 0, false, false),
                }
            }
            None => (0, 0, false, true),
        };
    Ok(LifecycleMaterialization {
        primary_messages,
        pending_messages,
        ack_pending,
        dlq_messages,
        consumer_present,
        config_matches: primary_matches && dlq_matches && consumer_matches,
    })
}

async fn lifecycle_controller_pass(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    lease_store: &crate::ownership_store::BucketOwnership,
    plan: &QueueResourcePlan,
    config: &LifecycleControllerConfig,
    queue_state: &mut BTreeMap<String, LifecycleControllerQueueState>,
) -> anyhow::Result<Vec<LifecycleControllerAction>> {
    let mut actions = Vec::new();
    for resource in &plan.resources {
        let state = queue_state
            .get_mut(&resource.logical_queue)
            .expect("controller state exists for every planned queue");
        if let Some(action) = lifecycle_controller_reconcile_queue(
            context,
            store,
            lease_store,
            plan,
            resource,
            config,
            state,
        )
        .await?
        {
            actions.push(action);
        }
    }
    Ok(actions)
}

async fn load_valid_lifecycle_for_controller(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> anyhow::Result<(u64, lifecycle::QueueLifecycleRecord)> {
    let Some((revision, read)) =
        nats_lifecycle::load_lifecycle_record(store, plan, resource).await?
    else {
        bail!(
            "lifecycle record is missing for queue {:?}",
            resource.logical_queue
        );
    };
    match read {
        lifecycle::QueueLifecycleRead::Valid(record) => Ok((revision, *record)),
        lifecycle::QueueLifecycleRead::RepairRequired(repair) => bail!(
            "lifecycle record for queue {:?} requires repair: {}",
            resource.logical_queue,
            repair.reason
        ),
    }
}

async fn try_install_lifecycle_successor(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    revision: u64,
    current: &lifecycle::QueueLifecycleRecord,
    successor: &lifecycle::QueueLifecycleRecord,
) -> anyhow::Result<Option<u64>> {
    match nats_lifecycle::cas_lifecycle_successor(
        store,
        plan,
        resource,
        lifecycle::QueueLifecycleCasGuard {
            revision,
            generation: current.generation,
            payload_digest: &current.payload_digest,
        },
        successor,
    )
    .await
    {
        Ok(revision) => Ok(Some(revision)),
        Err(
            lifecycle::QueueLifecycleCasError::StaleRevision
            | lifecycle::QueueLifecycleCasError::StaleRecord
            | lifecycle::QueueLifecycleCasError::Conflict,
        ) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn lifecycle_operation_deadline(now_ms: u64, timeout: Duration) -> u64 {
    let timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
    now_ms.saturating_add(timeout_ms.saturating_mul(3).max(30_000))
}

async fn lifecycle_controller_reconcile_queue(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    lease_store: &crate::ownership_store::BucketOwnership,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    config: &LifecycleControllerConfig,
    queue_state: &mut LifecycleControllerQueueState,
) -> anyhow::Result<Option<LifecycleControllerAction>> {
    let (mut revision, mut record) =
        load_valid_lifecycle_for_controller(store, plan, resource).await?;
    let now_ms = unix_ms();
    let restoring_hibernated_resources = record.state == lifecycle::QueueLifecycleState::Activating
        && record.archive.is_some()
        && record.dormancy.is_none();

    if matches!(
        record.state,
        lifecycle::QueueLifecycleState::Quiescing | lifecycle::QueueLifecycleState::Activating
    ) && !restoring_hibernated_resources
    {
        let lease = record
            .operation_lease
            .as_ref()
            .expect("validated transitional lifecycle record has a lease");
        if lease.expires_at_ms > now_ms && lease.owner != config.controller_id {
            return Ok(None);
        }
        if lease.expires_at_ms <= now_ms {
            let successor = record.take_over_expired_operation(
                config.controller_id.clone(),
                now_ms,
                lifecycle_operation_deadline(now_ms, config.operation_timeout),
            )?;
            let Some(next_revision) = try_install_lifecycle_successor(
                store, plan, resource, revision, &record, &successor,
            )
            .await?
            else {
                return Ok(None);
            };
            revision = next_revision;
            record = successor;
        }
    }

    match record.state {
        lifecycle::QueueLifecycleState::Active => {
            let restore_commit_pending = hibernation::load_current_operation(
                &nats_lifecycle::NatsQueueLifecycleStore::new(store),
                &plan.namespace_digest,
                &resource.logical_queue,
                &resource.primary.name,
            )
            .await?
            .is_some_and(|stored| {
                stored.operation.kind == hibernation::QueueHibernationOperationKind::Restore
                    && matches!(
                        stored.operation.phase,
                        hibernation::QueueHibernationPhase::MaterializationVerified
                            | hibernation::QueueHibernationPhase::LifecycleCommitted
                            | hibernation::QueueHibernationPhase::Complete
                    )
                    && hibernation_lifecycle_commit_applied(&record, &stored.operation)
            });
            if restore_commit_pending {
                return drive_hibernated_restore(
                    context,
                    store,
                    plan,
                    resource,
                    config,
                    queue_state,
                    record,
                )
                .await;
            }
            reconcile_owned_dormancy_pause(context, store, lease_store, plan, resource, config)
                .await?;
            if config.always_active || !resource.policy.lifecycle.dormancy_enabled {
                queue_state.detector = lifecycle::QueueIdleDetector::default();
                queue_state.wake_hint = false;
                return Ok(None);
            }
            let materialization = observe_lifecycle_materialization(context, resource).await?;
            let control = read_stored_control(store, plan, resource).await?;
            if materialization.primary_messages > 0
                || materialization.pending_messages > 0
                || materialization.ack_pending > 0
                || queue_state.wake_hint
            {
                queue_state.last_activity_at_ms = now_ms;
                queue_state.test_observation_offset_ms = 0;
            }
            let observed_at_ms = now_ms.saturating_add(queue_state.test_observation_offset_ms);
            let desired_digest = lifecycle::desired_config_digest(plan, resource)?;
            let decision = queue_state.detector.observe(
                &record,
                &lifecycle::QueueIdleSample {
                    observed_at_ms,
                    config_digest: if materialization.config_matches {
                        desired_digest
                    } else {
                        format!("materialization_mismatch:{desired_digest}")
                    },
                    activity: lifecycle::QueueLifecycleActivity {
                        ingress_at_ms: Some(queue_state.last_activity_at_ms),
                        ..Default::default()
                    },
                    primary_messages: materialization.primary_messages,
                    pending_messages: materialization.pending_messages,
                    ack_pending: materialization.ack_pending,
                    in_flight: 0,
                    dlq_messages: materialization.dlq_messages,
                    consumer_configured: materialization.consumer_present,
                    control_ready: control.record.authority_enabled
                        && !control.record.desired.ingress_paused
                        && !control.record.desired.delivery_paused,
                    healthy: materialization.config_matches,
                },
            );
            queue_state.wake_hint = false;
            if !decision.would_quiesce {
                return Ok(None);
            }
            queue_state.test_observation_offset_ms = 0;
            let operation_id = new_operation_id(control::QueueControlOperationKind::DormancyPause);
            let successor = record.begin_quiescing(
                operation_id,
                config.controller_id.clone(),
                now_ms,
                lifecycle_operation_deadline(now_ms, config.operation_timeout),
            )?;
            let Some(next_revision) = try_install_lifecycle_successor(
                store, plan, resource, revision, &record, &successor,
            )
            .await?
            else {
                return Ok(None);
            };
            drive_quiescing(
                context,
                store,
                lease_store,
                plan,
                resource,
                config,
                next_revision,
                successor,
            )
            .await
        }
        lifecycle::QueueLifecycleState::Quiescing => {
            drive_quiescing(
                context,
                store,
                lease_store,
                plan,
                resource,
                config,
                revision,
                record,
            )
            .await
        }
        lifecycle::QueueLifecycleState::Dormant => {
            let evidence = record
                .dormancy
                .as_ref()
                .expect("validated dormant lifecycle record has evidence");
            let current = read_stored_control(store, plan, resource).await?;
            if !dormancy_control_is_exact(&current, evidence) {
                return restore_dormant_after_operator_control(
                    context, store, plan, resource, revision, &record,
                )
                .await;
            }
            let materialization = observe_lifecycle_materialization(context, resource).await?;
            if !config.always_active
                && resource.policy.lifecycle.dormancy_enabled
                && materialization.primary_messages == 0
                && !queue_state.wake_hint
            {
                return Ok(None);
            }
            let operation_id = new_operation_id(control::QueueControlOperationKind::DormancyResume);
            let successor = record.begin_activating(
                operation_id,
                config.controller_id.clone(),
                now_ms,
                lifecycle_operation_deadline(now_ms, config.operation_timeout),
            )?;
            let Some(next_revision) = try_install_lifecycle_successor(
                store, plan, resource, revision, &record, &successor,
            )
            .await?
            else {
                return Ok(None);
            };
            queue_state.wake_hint = false;
            drive_activating(
                context,
                store,
                lease_store,
                plan,
                resource,
                config,
                next_revision,
                successor,
            )
            .await
        }
        lifecycle::QueueLifecycleState::Activating if restoring_hibernated_resources => {
            drive_hibernated_restore(context, store, plan, resource, config, queue_state, record)
                .await
        }
        lifecycle::QueueLifecycleState::Activating => {
            drive_activating(
                context,
                store,
                lease_store,
                plan,
                resource,
                config,
                revision,
                record,
            )
            .await
        }
        lifecycle::QueueLifecycleState::Hibernated => {
            if !queue_state.wake_hint && !config.always_active {
                return Ok(None);
            }
            drive_hibernated_restore(context, store, plan, resource, config, queue_state, record)
                .await
        }
        lifecycle::QueueLifecycleState::RepairRequired => {
            bail!(
                "queue {:?} is repair_required; lifecycle-controller fails closed",
                resource.logical_queue
            )
        }
        lifecycle::QueueLifecycleState::Archiving | lifecycle::QueueLifecycleState::Unknown => {
            Ok(None)
        }
    }
}

async fn drive_hibernated_restore(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    config: &LifecycleControllerConfig,
    queue_state: &mut LifecycleControllerQueueState,
    record: lifecycle::QueueLifecycleRecord,
) -> anyhow::Result<Option<LifecycleControllerAction>> {
    let from = record.state;
    let repository = nats_lifecycle::NatsQueueLifecycleStore::new(store);
    let current_operation = hibernation::load_current_operation(
        &repository,
        &plan.namespace_digest,
        &resource.logical_queue,
        &resource.primary.name,
    )
    .await?;
    if let Some(stored) = &current_operation {
        if stored.operation.phase == hibernation::QueueHibernationPhase::RepairRequired {
            bail!(
                "queue {:?} restore operation {} requires repair: {}",
                resource.logical_queue,
                stored.operation.operation_id,
                stored
                    .operation
                    .repair_reason
                    .as_deref()
                    .unwrap_or("unknown")
            );
        }
        if stored.operation.kind == hibernation::QueueHibernationOperationKind::Restore
            && !stored.operation.phase.terminal()
            && stored
                .operation
                .lease
                .as_ref()
                .is_some_and(|lease| lease.expires_at_ms > unix_ms())
        {
            // Another controller (or an earlier pass still unwinding) owns
            // this exact operation. Publishers remain coalesced behind the
            // lifecycle generation until that owner finishes or expires.
            return Ok(None);
        }
    }

    let archive_uri = record
        .archive
        .as_ref()
        .map(|pointer| pointer.manifest_uri.clone())
        .or_else(|| {
            current_operation.as_ref().and_then(|stored| {
                (record.state == lifecycle::QueueLifecycleState::Active
                    && stored.operation.kind == hibernation::QueueHibernationOperationKind::Restore
                    && matches!(
                        stored.operation.phase,
                        hibernation::QueueHibernationPhase::MaterializationVerified
                            | hibernation::QueueHibernationPhase::LifecycleCommitted
                            | hibernation::QueueHibernationPhase::Complete
                    )
                    && hibernation_lifecycle_commit_applied(&record, &stored.operation))
                .then(|| stored.operation.archive_uri.clone())
            })
        })
        .context("restore boundary omitted both lifecycle and operation archive pointers")?;
    if let Err(error) = restore_queue_from_archive(
        context,
        store,
        plan,
        resource,
        &archive_uri,
        RestoreQueueOptions {
            execute: true,
            operation_timeout: config.operation_timeout,
            development: config.development,
        },
    )
    .await
    {
        let (_, after) = load_valid_lifecycle_for_controller(store, plan, resource).await?;
        if after.state == lifecycle::QueueLifecycleState::RepairRequired {
            return Err(error);
        }
        warn!(
            event = "queue_hibernated_restore_deferred",
            queue = %resource.logical_queue,
            %error,
            "resumable hibernated restore did not finish in this controller pass"
        );
        return Ok(None);
    }

    let (_, restored) = load_valid_lifecycle_for_controller(store, plan, resource).await?;
    if restored.state != lifecycle::QueueLifecycleState::Active {
        bail!(
            "queue {:?} restore completed without active lifecycle state",
            resource.logical_queue
        );
    }
    queue_state.wake_hint = false;
    queue_state.last_activity_at_ms = unix_ms();
    Ok(Some(LifecycleControllerAction {
        queue: resource.logical_queue.clone(),
        from,
        to: lifecycle::QueueLifecycleState::Active,
        generation: restored.generation,
        reason: if config.always_active {
            "always_active_restore"
        } else {
            "materialization_requested"
        },
    }))
}

#[allow(clippy::too_many_arguments)]
async fn ensure_control_operation(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    lease_store: &crate::ownership_store::BucketOwnership,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    config: &LifecycleControllerConfig,
    operation_id: &str,
    kind: control::QueueControlOperationKind,
    desired: control::QueueDesiredState,
) -> anyhow::Result<control::QueueControlOperation> {
    let key = control::operation_key(&resource.primary.name, operation_id);
    let existing = store
        .entry(&key)
        .await
        .with_context(|| format!("inspect lifecycle control operation {operation_id}"))?;
    let operation = if existing
        .is_some_and(|entry| entry.operation == jetstream::kv::Operation::Put)
    {
        resume_control_operation(context, plan, resource, store, lease_store, operation_id).await?
    } else {
        coordinate_control_epoch(
            context,
            plan,
            resource,
            ControlEpochRequest {
                kind,
                desired,
                authority_enabled: true,
                timeout: config.operation_timeout,
                require_consumer_capability: false,
                finalize_on_acks: true,
                development: config.development,
                repair_of: None,
                operation_id: Some(operation_id.to_string()),
            },
        )
        .await?
    };
    if operation.state != control::QueueControlOperationState::Complete {
        bail!(
            "lifecycle control operation {} ended {:?}; committed control remains fail-closed",
            operation.operation_id,
            operation.state
        );
    }
    Ok(operation)
}

async fn ensure_consumer_materialized(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
) -> anyhow::Result<()> {
    let expected = resource
        .consumer
        .as_ref()
        .context("dormancy queue has no consumer plan")?;
    let stream = context
        .get_stream(&resource.primary.name)
        .await
        .with_context(|| format!("open queue stream {}", resource.primary.name))?;
    let expected_config = consumer_config(expected)?;
    stream
        .create_consumer(expected_config.clone())
        .await
        .with_context(|| format!("materialize consumer {}", expected.durable_name))?;
    let consumer: jetstream::consumer::PullConsumer = stream
        .get_consumer(&expected.durable_name)
        .await
        .map_err(|error| {
            anyhow!(
                "reopen materialized consumer {}: {error}",
                expected.durable_name
            )
        })?;
    if let Some((field, expected_value, actual)) =
        consumer_config_mismatches(&consumer.cached_info().config, &expected_config)
            .into_iter()
            .next()
    {
        bail!(
            "materialized consumer {} mismatch at {field}: expected {}, observed {}",
            expected.durable_name,
            expected_value,
            actual
        );
    }
    Ok(())
}

async fn reconcile_owned_dormancy_pause(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    lease_store: &crate::ownership_store::BucketOwnership,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    config: &LifecycleControllerConfig,
) -> anyhow::Result<()> {
    let current = read_stored_control(store, plan, resource).await?;
    if !current.record.desired.delivery_paused
        || !current.record.operation_id.starts_with("dormancy-pause-")
    {
        return Ok(());
    }
    ensure_consumer_materialized(context, resource).await?;
    let operation_id = new_operation_id(control::QueueControlOperationKind::DormancyResume);
    let operation = ensure_control_operation(
        context,
        store,
        lease_store,
        plan,
        resource,
        config,
        &operation_id,
        control::QueueControlOperationKind::DormancyResume,
        control::QueueDesiredState {
            ingress_paused: current.record.desired.ingress_paused,
            delivery_paused: false,
            active_consumer_revision: current.record.desired.active_consumer_revision.clone(),
        },
    )
    .await?;
    info!(
        event = "queue_dormancy_pause_reconciled",
        queue = %resource.logical_queue,
        operation_id = %operation.operation_id,
        "reconciled an owned dormancy pause back to active delivery"
    );
    Ok(())
}

async fn abort_quiescing_after_operator_control(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    revision: u64,
    record: &lifecycle::QueueLifecycleRecord,
    operation_id: &str,
) -> anyhow::Result<Option<LifecycleControllerAction>> {
    // The consumer can already be absent when a controller resumes after the
    // delete-before-lifecycle-CAS crash boundary. Restore it before honoring a
    // newer operator tuple.
    ensure_consumer_materialized(context, resource).await?;
    let successor = record.complete_active(operation_id, unix_ms())?;
    let installed =
        try_install_lifecycle_successor(store, plan, resource, revision, record, &successor)
            .await?;
    Ok(installed.map(|_| LifecycleControllerAction {
        queue: resource.logical_queue.clone(),
        from: lifecycle::QueueLifecycleState::Quiescing,
        to: lifecycle::QueueLifecycleState::Active,
        generation: successor.generation,
        reason: "operator_control_won",
    }))
}

async fn restore_dormant_after_operator_control(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    revision: u64,
    record: &lifecycle::QueueLifecycleRecord,
) -> anyhow::Result<Option<LifecycleControllerAction>> {
    ensure_consumer_materialized(context, resource).await?;
    let successor = record.restore_active_after_control_override(unix_ms())?;
    let installed =
        try_install_lifecycle_successor(store, plan, resource, revision, record, &successor)
            .await?;
    Ok(installed.map(|_| LifecycleControllerAction {
        queue: resource.logical_queue.clone(),
        from: lifecycle::QueueLifecycleState::Dormant,
        to: lifecycle::QueueLifecycleState::Active,
        generation: successor.generation,
        reason: "operator_control_won",
    }))
}

#[allow(clippy::too_many_arguments)]
async fn drive_quiescing(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    lease_store: &crate::ownership_store::BucketOwnership,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    config: &LifecycleControllerConfig,
    revision: u64,
    record: lifecycle::QueueLifecycleRecord,
) -> anyhow::Result<Option<LifecycleControllerAction>> {
    let lease = record
        .operation_lease
        .as_ref()
        .context("quiescing lifecycle record lost its operation lease")?;
    let operation_id = lease.operation_id.clone();
    let current = read_stored_control(store, plan, resource).await?;
    if current.record.desired.ingress_paused
        || (current.record.desired.delivery_paused && current.record.operation_id != operation_id)
    {
        return abort_quiescing_after_operator_control(
            context,
            store,
            plan,
            resource,
            revision,
            &record,
            &operation_id,
        )
        .await;
    }
    let operation = ensure_control_operation(
        context,
        store,
        lease_store,
        plan,
        resource,
        config,
        &operation_id,
        control::QueueControlOperationKind::DormancyPause,
        control::QueueDesiredState {
            ingress_paused: false,
            delivery_paused: true,
            active_consumer_revision: current.record.desired.active_consumer_revision.clone(),
        },
    )
    .await?;

    let current = read_stored_control(store, plan, resource).await?;
    if !operation_control_is_exact(&current, &operation) {
        return abort_quiescing_after_operator_control(
            context,
            store,
            plan,
            resource,
            revision,
            &record,
            &operation_id,
        )
        .await;
    }

    // Development-only seam for proving that ingress arriving after the
    // fleet delivery fence invalidates quiescence without losing the publish.
    run_admin_test_failpoint("lifecycle_quiescing_after_fence", config.development).await?;

    let materialization = observe_lifecycle_materialization(context, resource).await?;
    let idle_still_valid = materialization.primary_messages == 0
        && materialization.pending_messages == 0
        && materialization.ack_pending == 0
        && materialization.dlq_messages == 0
        && (!materialization.consumer_present || materialization.config_matches)
        && !config.always_active
        && resource.policy.lifecycle.dormancy_enabled;
    if !idle_still_valid {
        let successor = record.complete_active(&operation_id, unix_ms())?;
        let Some(_) =
            try_install_lifecycle_successor(store, plan, resource, revision, &record, &successor)
                .await?
        else {
            return Ok(None);
        };
        reconcile_owned_dormancy_pause(context, store, lease_store, plan, resource, config).await?;
        return Ok(Some(LifecycleControllerAction {
            queue: resource.logical_queue.clone(),
            from: lifecycle::QueueLifecycleState::Quiescing,
            to: lifecycle::QueueLifecycleState::Active,
            generation: successor.generation,
            reason: "idle_invalidated",
        }));
    }

    let stream = context.get_stream(&resource.primary.name).await?;
    if materialization.consumer_present {
        let consumer = resource
            .consumer
            .as_ref()
            .context("quiescing queue has no consumer plan")?;
        stream
            .delete_consumer(&consumer.durable_name)
            .await
            .with_context(|| format!("dematerialize consumer {}", consumer.durable_name))?;
    }
    let current = read_stored_control(store, plan, resource).await?;
    if !operation_control_is_exact(&current, &operation) {
        return abort_quiescing_after_operator_control(
            context,
            store,
            plan,
            resource,
            revision,
            &record,
            &operation_id,
        )
        .await;
    }
    let now_ms = unix_ms();
    let evidence = lifecycle::QueueDormancyEvidence {
        control_operation_id: operation.operation_id.clone(),
        control_epoch: operation
            .committed_epoch
            .context("completed dormancy pause has no committed epoch")?,
        control_revision: operation
            .committed_revision
            .context("completed dormancy pause has no committed revision")?,
        control_digest: operation
            .committed_digest
            .clone()
            .context("completed dormancy pause has no committed digest")?,
        consumer_deleted_at_ms: now_ms,
    };
    let successor = record.complete_dormant(&operation_id, evidence, now_ms)?;
    let Some(dormant_revision) =
        try_install_lifecycle_successor(store, plan, resource, revision, &record, &successor)
            .await?
    else {
        bail!(
            "consumer {} was dematerialized but lifecycle CAS changed; repair is required",
            resource.logical_queue
        );
    };
    let current = read_stored_control(store, plan, resource).await?;
    if !operation_control_is_exact(&current, &operation) {
        return restore_dormant_after_operator_control(
            context,
            store,
            plan,
            resource,
            dormant_revision,
            &successor,
        )
        .await;
    }
    if let Err(error) = record_admin_event(
        context,
        plan,
        "queue_consumer_dormant",
        serde_json::json!({
            "queue": resource.logical_queue,
            "generation": successor.generation,
            "operation_id": operation_id,
        }),
    )
    .await
    {
        warn!(event = "queue_dormancy_audit_failed", queue = %resource.logical_queue, %error, "dormancy committed but its secondary audit event failed");
    }
    Ok(Some(LifecycleControllerAction {
        queue: resource.logical_queue.clone(),
        from: lifecycle::QueueLifecycleState::Quiescing,
        to: lifecycle::QueueLifecycleState::Dormant,
        generation: successor.generation,
        reason: "idle_proof_complete",
    }))
}

#[allow(clippy::too_many_arguments)]
async fn drive_activating(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    lease_store: &crate::ownership_store::BucketOwnership,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    config: &LifecycleControllerConfig,
    revision: u64,
    record: lifecycle::QueueLifecycleRecord,
) -> anyhow::Result<Option<LifecycleControllerAction>> {
    let lease = record
        .operation_lease
        .as_ref()
        .context("activating lifecycle record lost its operation lease")?;
    let operation_id = lease.operation_id.clone();
    let evidence = record
        .dormancy
        .as_ref()
        .context("activating lifecycle record lost dormancy evidence")?;
    let current = read_stored_control(store, plan, resource).await?;
    let already_resuming =
        if current.record.operation_id == operation_id && !current.record.desired.delivery_paused {
            let (operation, _) = load_operation(store, resource, &operation_id).await?;
            operation_can_resume_from_control(&current, &operation)
        } else {
            false
        };
    let exact_dormant_fence = dormancy_control_is_exact(&current, evidence);
    if !already_resuming && !exact_dormant_fence {
        bail!(
            "dormant control tuple changed for queue {:?}; activation refuses to overwrite it",
            resource.logical_queue
        );
    }
    // Check the exact dormant fence before mutating JetStream. An unrelated
    // operator epoch must not even cause speculative consumer recreation.
    ensure_consumer_materialized(context, resource).await?;
    let operation = ensure_control_operation(
        context,
        store,
        lease_store,
        plan,
        resource,
        config,
        &operation_id,
        control::QueueControlOperationKind::DormancyResume,
        control::QueueDesiredState {
            ingress_paused: current.record.desired.ingress_paused,
            delivery_paused: false,
            active_consumer_revision: current.record.desired.active_consumer_revision.clone(),
        },
    )
    .await?;
    let materialization = observe_lifecycle_materialization(context, resource).await?;
    if !materialization.consumer_present || !materialization.config_matches {
        bail!(
            "activation operation {} completed without an exact consumer materialization",
            operation.operation_id
        );
    }
    let successor = record.complete_active(&operation_id, unix_ms())?;
    let Some(_) =
        try_install_lifecycle_successor(store, plan, resource, revision, &record, &successor)
            .await?
    else {
        return Ok(None);
    };
    if let Err(error) = record_admin_event(
        context,
        plan,
        "queue_consumer_activated",
        serde_json::json!({
            "queue": resource.logical_queue,
            "generation": successor.generation,
            "operation_id": operation_id,
            "primary_messages": materialization.primary_messages,
        }),
    )
    .await
    {
        warn!(event = "queue_activation_audit_failed", queue = %resource.logical_queue, %error, "activation committed but its secondary audit event failed");
    }
    Ok(Some(LifecycleControllerAction {
        queue: resource.logical_queue.clone(),
        from: lifecycle::QueueLifecycleState::Activating,
        to: lifecycle::QueueLifecycleState::Active,
        generation: successor.generation,
        reason: if config.always_active {
            "always_active_rollback"
        } else {
            "durable_publish_wake"
        },
    }))
}

#[derive(Debug, Clone)]
struct StoredQueueControl {
    record: control::QueueControlRecord,
    revision: u64,
}

fn dormancy_control_is_exact(
    current: &StoredQueueControl,
    evidence: &lifecycle::QueueDormancyEvidence,
) -> bool {
    current.record.operation_id == evidence.control_operation_id
        && current.record.control_epoch == evidence.control_epoch
        && current.revision == evidence.control_revision
        && current.record.payload_digest == evidence.control_digest
        && current.record.desired.delivery_paused
}

fn operation_control_is_exact(
    current: &StoredQueueControl,
    operation: &control::QueueControlOperation,
) -> bool {
    current.record.operation_id == operation.operation_id
        && operation.committed_epoch == Some(current.record.control_epoch)
        && operation.committed_revision == Some(current.revision)
        && operation.committed_digest.as_deref() == Some(current.record.payload_digest.as_str())
        && operation.desired == current.record.desired
}

fn operation_can_resume_from_control(
    current: &StoredQueueControl,
    operation: &control::QueueControlOperation,
) -> bool {
    operation_control_is_exact(current, operation)
        || (operation.state == control::QueueControlOperationState::Requested
            && current.record.operation_id == operation.operation_id
            && current.record.control_epoch == operation.base_epoch.saturating_add(1)
            && current.revision > operation.base_revision
            && current.record.desired == operation.desired
            && current.record.authority_enabled == operation.authority_enabled
            && current.record.compatibility_projection == operation.compatibility_projection
            && current.record.participants == operation.participants)
}

#[derive(Debug, Clone)]
struct ValidatedQueueParticipant {
    record: control::QueueParticipantRecord,
    lease: crate::ownership_store::QueueNodeLease,
}

async fn read_stored_control(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> anyhow::Result<StoredQueueControl> {
    let key = control::control_key(&resource.primary.name);
    let entry = store
        .entry(&key)
        .await
        .with_context(|| format!("read authoritative queue-control key {key}"))?
        .with_context(|| format!("authoritative queue-control key {key} is missing"))?;
    if entry.operation != jetstream::kv::Operation::Put {
        bail!("authoritative queue-control key {key} is deleted or purged");
    }
    let record: control::QueueControlRecord = serde_json::from_slice(&entry.value)
        .with_context(|| format!("decode authoritative queue-control key {key}"))?;
    record.validate(&control::QueueControlValidationContext {
        namespace_digest: &plan.namespace_digest,
        logical_queue: &resource.logical_queue,
        physical_queue: &resource.primary.name,
        committed_revision: entry.revision,
        previous: None,
    })?;
    Ok(StoredQueueControl {
        record,
        revision: entry.revision,
    })
}

async fn admin_lease_store() -> anyhow::Result<crate::ownership_store::BucketOwnership> {
    let bucket = std::env::var("CELLD_TEST_BUCKET")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            std::env::var("CELLD_BUCKET")
                .ok()
                .filter(|value| !value.trim().is_empty())
        })
        .context(
            "distributed queue administration requires CELLD_BUCKET (or CELLD_TEST_BUCKET) to validate node leases",
        )?;
    crate::ownership_store::BucketOwnership::from_environment(
        bucket.trim_start_matches("s3://").to_string(),
        "queue-control-admin".to_string(),
    )
    .await
}

async fn validated_participants(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    lease_store: &crate::ownership_store::BucketOwnership,
    require_authority_capability: bool,
) -> anyhow::Result<Vec<ValidatedQueueParticipant>> {
    // The actor renews the S3 node lease and the queue task then signs the new
    // ETag into its membership heartbeat. Those are necessarily two durable
    // writes, so a coordinator can observe the new lease with the immediately
    // preceding membership for a few milliseconds. Freeze only an exact
    // matching sample, but retry that transient seam within one heartbeat
    // window instead of misclassifying a healthy runtime as incapable.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        match validated_participants_once(
            store,
            plan,
            resource,
            lease_store,
            require_authority_capability,
        )
        .await
        {
            Ok(participants) => return Ok(participants),
            Err(error) if tokio::time::Instant::now() < deadline => {
                tracing::debug!(%error, "waiting for a stable queue participant/lease sample");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn validated_participants_once(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    lease_store: &crate::ownership_store::BucketOwnership,
    require_authority_capability: bool,
) -> anyhow::Result<Vec<ValidatedQueueParticipant>> {
    let now_ms = unix_ms();
    let leases = lease_store
        .list_queue_node_leases()
        .await
        .context("enumerate live node leases for queue-control participant snapshot")?;
    let lease_by_node = leases
        .iter()
        .map(|lease| (lease.node.clone(), lease.clone()))
        .collect::<BTreeMap<_, _>>();
    let prefix = format!("member.{}.", resource.primary.name);
    let mut keys = store.keys().await.context("list queue participant keys")?;
    let mut by_session = BTreeMap::<String, ValidatedQueueParticipant>::new();
    let mut invalid = Vec::new();
    while let Some(key) = keys.next().await {
        let key = key.context("read queue participant key")?;
        if !key.starts_with(&prefix) {
            continue;
        }
        let Some(entry) = store.entry(&key).await.context("read queue participant")? else {
            continue;
        };
        if entry.operation != jetstream::kv::Operation::Put {
            continue;
        }
        let record: control::QueueParticipantRecord = match serde_json::from_slice(&entry.value) {
            Ok(record) => record,
            Err(error) => {
                invalid.push(format!("{key}: malformed record: {error}"));
                continue;
            }
        };
        let Some(lease) = lease_by_node.get(&record.identity.node_id) else {
            continue;
        };
        let lease_identity = control::QueueLeaseIdentity {
            node_id: lease.node.clone(),
            process_generation: lease.generation.clone(),
            lease_etag: lease.etag.clone(),
            probe_public_key: lease.probe_public_key.clone(),
            expires_at_ms: lease.expires_ms,
        };
        if let Err(error) = record.validate_with(
            &plan.namespace_digest,
            &resource.logical_queue,
            &resource.primary.name,
            &lease_identity,
            now_ms,
            &peer_auth::PeerQueueRecordAuth,
        ) {
            invalid.push(format!("{key}: {error}"));
            continue;
        }
        if require_authority_capability
            && !record
                .capabilities
                .contains(control::QUEUE_CONTROL_AUTHORITY_CAPABILITY)
        {
            invalid.push(format!(
                "{key}: runtime did not advertise {}",
                control::QUEUE_CONTROL_AUTHORITY_CAPABILITY
            ));
            continue;
        }
        let session = record.identity.session_id.clone();
        match by_session.get(&session) {
            Some(existing) if existing.record.registered_at_ms >= record.registered_at_ms => {}
            _ => {
                by_session.insert(
                    session,
                    ValidatedQueueParticipant {
                        record,
                        lease: lease.clone(),
                    },
                );
            }
        }
    }

    let missing_live_nodes = leases
        .iter()
        .filter(|lease| {
            !by_session.values().any(|participant| {
                participant.record.identity.node_id == lease.node
                    && participant.record.identity.process_generation == lease.generation
            })
        })
        .map(|lease| format!("{}@{}", lease.node, lease.generation))
        .collect::<Vec<_>>();
    if !missing_live_nodes.is_empty() {
        bail!(
            "queue-control capability gate is blocked by live nodes without a valid participant record: {}; invalid records: {}",
            missing_live_nodes.join(", "),
            if invalid.is_empty() {
                "none".to_string()
            } else {
                invalid.join("; ")
            }
        );
    }
    let mut participants = by_session.into_values().collect::<Vec<_>>();
    participants.sort_by(|left, right| left.record.identity.cmp(&right.record.identity));
    Ok(participants)
}

fn new_operation_id(kind: control::QueueControlOperationKind) -> String {
    let label = match kind {
        control::QueueControlOperationKind::Activate => "activate",
        control::QueueControlOperationKind::Deactivate => "deactivate",
        control::QueueControlOperationKind::Pause => "pause",
        control::QueueControlOperationKind::Resume => "resume",
        control::QueueControlOperationKind::DormancyPause => "dormancy-pause",
        control::QueueControlOperationKind::DormancyResume => "dormancy-resume",
        control::QueueControlOperationKind::Drain => "drain",
        control::QueueControlOperationKind::HandoffPauseOld => "handoff-pause",
        control::QueueControlOperationKind::HandoffInstallNew => "handoff-install",
        control::QueueControlOperationKind::HandoffResumeNew => "handoff-resume",
        control::QueueControlOperationKind::Repair => "repair",
    };
    format!("{label}-{}-{}", unix_ms(), random_id_prefix())
}

async fn create_operation(
    store: &jetstream::kv::Store,
    operation: &control::QueueControlOperation,
) -> anyhow::Result<u64> {
    let key = control::operation_key(&operation.physical_queue, &operation.operation_id);
    store
        .create(key, Bytes::from(serde_json::to_vec(operation)?))
        .await
        .context("persist requested queue-control operation")
}

async fn update_operation(
    store: &jetstream::kv::Store,
    operation: &control::QueueControlOperation,
    expected_revision: u64,
) -> anyhow::Result<u64> {
    let key = control::operation_key(&operation.physical_queue, &operation.operation_id);
    store
        .update(
            key,
            Bytes::from(serde_json::to_vec(operation)?),
            expected_revision,
        )
        .await
        .context("CAS update durable queue-control operation")
}

async fn project_control_metadata(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
    record: &control::QueueControlRecord,
) -> anyhow::Result<()> {
    if !record.compatibility_projection {
        return Ok(());
    }
    let stream = context.get_stream(&resource.primary.name).await?;
    let mut config = stream.cached_info().config.clone();
    config.metadata.insert(
        PAUSE_INGRESS_METADATA.to_string(),
        record.desired.ingress_paused.to_string(),
    );
    config.metadata.insert(
        PAUSE_DELIVERY_METADATA.to_string(),
        record.desired.delivery_paused.to_string(),
    );
    match &record.desired.active_consumer_revision {
        Some(revision) => {
            config
                .metadata
                .insert(CONSUMER_REVISION_METADATA.to_string(), revision.clone());
        }
        None => {
            config.metadata.remove(CONSUMER_REVISION_METADATA);
        }
    }
    context.update_stream(config).await.with_context(|| {
        format!(
            "update compatibility projection for {:?}",
            resource.logical_queue
        )
    })?;
    Ok(())
}

fn stored_control_is_exact(
    observed: &StoredQueueControl,
    expected: &control::QueueControlRecord,
    expected_revision: u64,
) -> bool {
    observed.revision == expected_revision && observed.record == *expected
}

/// Retry the non-authoritative compatibility projection while the exact KV
/// tuple that authorized it remains current.
///
/// A JetStream leader change can lose the response to either the KV read or
/// the stream update even though the authoritative CAS already committed. The
/// operation deadline is the retry budget; a newer control tuple immediately
/// stops retries so this coordinator can never project stale operator intent.
async fn project_committed_control_metadata(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    record: &control::QueueControlRecord,
    committed_revision: u64,
    deadline_at_ms: u64,
) -> anyhow::Result<()> {
    let mut last_error = None;
    loop {
        let now_ms = unix_ms();
        if now_ms >= deadline_at_ms {
            return Err(last_error
                .unwrap_or_else(|| anyhow!("queue-control projection deadline elapsed"))
                .context(
                    "compatibility projection did not converge before the operation deadline",
                ));
        }
        let remaining = Duration::from_millis(deadline_at_ms.saturating_sub(now_ms).max(1));
        let observed =
            match tokio::time::timeout(remaining, read_stored_control(store, plan, resource)).await
            {
                Ok(Ok(observed)) => observed,
                Ok(Err(error)) => {
                    last_error = Some(error.context("verify committed queue-control tuple"));
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
                Err(_) => {
                    last_error = Some(anyhow!(
                        "timed out verifying the committed queue-control tuple"
                    ));
                    continue;
                }
            };
        if !stored_control_is_exact(&observed, record, committed_revision) {
            bail!(
                "authoritative queue-control tuple changed from epoch {} revision {}; refusing a stale compatibility projection (observed epoch {} revision {})",
                record.control_epoch,
                committed_revision,
                observed.record.control_epoch,
                observed.revision,
            );
        }

        let now_ms = unix_ms();
        if now_ms >= deadline_at_ms {
            continue;
        }
        let remaining = Duration::from_millis(deadline_at_ms.saturating_sub(now_ms).max(1));
        match tokio::time::timeout(
            remaining,
            project_control_metadata(context, resource, record),
        )
        .await
        {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(error)) => {
                last_error = Some(error);
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(_) => {
                last_error = Some(anyhow!("timed out updating the compatibility projection"));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn wait_for_operation_acks(
    store: &jetstream::kv::Store,
    lease_store: &crate::ownership_store::BucketOwnership,
    control: &control::QueueControlRecord,
    committed_revision: u64,
    mut operation: control::QueueControlOperation,
    mut operation_revision: u64,
    require_consumer_capability: bool,
    finalize_on_acks: bool,
) -> anyhow::Result<control::QueueControlOperation> {
    loop {
        let now_ms = unix_ms();
        for participant in operation.participants.clone() {
            let key = control::ack_key(&operation.physical_queue, &participant);
            match store.entry(&key).await {
                Ok(Some(entry)) if entry.operation == jetstream::kv::Operation::Put => {
                    match serde_json::from_slice::<control::QueueControlAck>(&entry.value) {
                        Ok(ack) => {
                            let validation = ack.validate_with(
                                &participant,
                                control,
                                committed_revision,
                                now_ms,
                                require_consumer_capability,
                                &peer_auth::PeerQueueRecordAuth,
                            );
                            operation.record_ack(&participant, validation.map(|_| &ack), now_ms)?;
                        }
                        Err(_error) => operation.record_ack(
                            &participant,
                            Err(control::QueueControlValidationError::InvalidSignature),
                            now_ms,
                        )?,
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(%error, %key, "could not read queue-control ACK");
                }
            }

            if operation.valid_acks.contains(&participant.session_id) {
                continue;
            }
            let Some(deadline) = operation
                .participant_deadlines
                .get(&participant.session_id)
                .cloned()
            else {
                continue;
            };
            if now_ms < deadline.registration_expires_at_ms
                || now_ms < deadline.node_lease_expires_at_ms
            {
                continue;
            }
            let matching_process_still_live = lease_store
                .read_queue_node_lease(&participant.node_id)
                .await?
                .is_some_and(|lease| {
                    lease.generation == participant.process_generation
                        && lease.probe_public_key == participant.probe_public_key
                        && lease.expires_ms > now_ms
                });
            if !matching_process_still_live {
                operation.record_exclusion(
                    control::QueueParticipantExclusion {
                        identity: participant.clone(),
                        registration_expired_at_ms: deadline.registration_expires_at_ms,
                        node_lease_expired_at_ms: deadline.node_lease_expires_at_ms,
                        self_fence_observed_at_ms: now_ms,
                        evidence: "signed registration expired; matching node generation is absent or expired after its self-fence deadline".to_string(),
                    },
                    now_ms,
                )?;
            }
        }

        if operation.evidence_complete() {
            if finalize_on_acks {
                operation.mark_complete(
                    "all frozen participants acknowledged the committed tuple",
                    now_ms,
                )?;
            }
            operation_revision = update_operation(store, &operation, operation_revision).await?;
            let _ = operation_revision;
            return Ok(operation);
        }
        if now_ms >= operation.deadline_at_ms {
            operation.mark_timed_out(now_ms)?;
            operation_revision = update_operation(store, &operation, operation_revision).await?;
            let _ = operation_revision;
            return Ok(operation);
        }
        operation_revision = update_operation(store, &operation, operation_revision).await?;
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

struct ControlEpochRequest {
    kind: control::QueueControlOperationKind,
    desired: control::QueueDesiredState,
    authority_enabled: bool,
    timeout: Duration,
    require_consumer_capability: bool,
    finalize_on_acks: bool,
    development: bool,
    repair_of: Option<String>,
    operation_id: Option<String>,
}

async fn coordinate_control_epoch(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    request: ControlEpochRequest,
) -> anyhow::Result<control::QueueControlOperation> {
    let store = open_admin_store(context, plan).await?;
    let lease_store = admin_lease_store().await?;
    let current = read_stored_control(&store, plan, resource).await?;
    if current.record.authority_enabled && plan.control_mode != QueueControlMode::Authoritative {
        bail!("the plan is not authoritative but the queue-control record already is");
    }
    let participants = validated_participants(
        &store,
        plan,
        resource,
        &lease_store,
        request.authority_enabled,
    )
    .await?;
    let identities = participants
        .iter()
        .map(|participant| participant.record.identity.clone())
        .collect::<Vec<_>>();
    let now_ms = unix_ms();
    let operation_id = request
        .operation_id
        .unwrap_or_else(|| new_operation_id(request.kind));
    let mut operation = control::QueueControlOperation::requested(
        operation_id.clone(),
        request.kind,
        &current.record,
        current.revision,
        request.desired.clone(),
        identities.clone(),
        now_ms,
        now_ms.saturating_add(request.timeout.as_millis().try_into().unwrap_or(u64::MAX)),
        request.repair_of,
    )?;
    operation.set_target_authority(request.authority_enabled, plan.compatibility_projection)?;
    for participant in &participants {
        operation.set_participant_deadline(
            &participant.record.identity,
            participant.record.expires_at_ms,
            participant.lease.expires_ms,
        )?;
    }
    let mut operation_revision = create_operation(&store, &operation).await?;
    run_admin_test_failpoint("before_control_cas", request.development).await?;

    let mut target = control::QueueControlRecord {
        schema_version: control::QUEUE_CONTROL_SCHEMA_VERSION,
        namespace_digest: plan.namespace_digest.clone(),
        logical_queue: resource.logical_queue.clone(),
        physical_queue: resource.primary.name.clone(),
        control_epoch: current.record.control_epoch.saturating_add(1),
        operation_id,
        authority_enabled: request.authority_enabled,
        compatibility_projection: plan.compatibility_projection,
        desired: request.desired,
        participants: identities,
        created_at_ms: now_ms,
        payload_digest: String::new(),
    };
    target.seal()?;
    current.record.validate_successor(&target)?;
    let control_key = control::control_key(&resource.primary.name);
    let committed_revision = match store
        .update(
            &control_key,
            Bytes::from(serde_json::to_vec(&target)?),
            current.revision,
        )
        .await
    {
        Ok(revision) => revision,
        Err(error) => {
            let observed = read_stored_control(&store, plan, resource).await?;
            operation.mark_repair_required(
                format!(
                    "stale CAS: observed epoch {} revision {} ({error})",
                    observed.record.control_epoch, observed.revision
                ),
                unix_ms(),
            )?;
            update_operation(&store, &operation, operation_revision).await?;
            bail!(
                "QUEUE_CONTROL_CAS_CONFLICT observed_epoch={} observed_revision={} operation_id={}",
                observed.record.control_epoch,
                observed.revision,
                operation.operation_id,
            );
        }
    };
    run_admin_test_failpoint("after_control_commit", request.development).await?;
    operation.mark_committed(&target, committed_revision, unix_ms())?;
    operation_revision = update_operation(&store, &operation, operation_revision).await?;

    if let Err(error) = project_committed_control_metadata(
        context,
        &store,
        plan,
        resource,
        &target,
        committed_revision,
        operation.deadline_at_ms,
    )
    .await
    {
        operation.mark_repair_required(
            format!("KV committed but compatibility projection failed: {error:#}"),
            unix_ms(),
        )?;
        update_operation(&store, &operation, operation_revision).await?;
        return Err(error.context(format!(
            "control epoch {} revision {} remains committed; repair operation {} is required",
            target.control_epoch, committed_revision, operation.operation_id
        )));
    }
    run_admin_test_failpoint("before_ack_wait", request.development).await?;

    wait_for_operation_acks(
        &store,
        &lease_store,
        &target,
        committed_revision,
        operation,
        operation_revision,
        request.require_consumer_capability,
        request.finalize_on_acks,
    )
    .await
}

fn operation_timeout(args: &[String], default_seconds: u64) -> anyhow::Result<Duration> {
    let seconds = optional_value(args, "--timeout-seconds")?
        .map(|value| value.parse().context("parse --timeout-seconds"))
        .transpose()?
        .unwrap_or(default_seconds);
    if !(1..=86_400).contains(&seconds) {
        bail!("--timeout-seconds must be between 1 and 86400");
    }
    Ok(Duration::from_secs(seconds))
}

async fn control_activation_command(args: &[String], activate: bool) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    let production = !has_flag(args, "--development");
    let timeout = operation_timeout(args, 300)?;
    reject_unknown(
        args,
        &["--plan", "--queue", "--timeout-seconds"],
        &["--development"],
    )?;
    if plan.control_mode != QueueControlMode::Authoritative {
        bail!(
            "control activation and deactivation require --control-mode authoritative in the plan"
        );
    }
    if !plan.compatibility_projection {
        bail!(
            "authority activation/deactivation requires the dual-write compatibility projection; KV-only retirement is a later migration step"
        );
    }
    let context = admin_context(production).await?;
    let store = open_admin_store(&context, &plan).await?;
    let current = read_stored_control(&store, &plan, resource).await?;
    if current.record.authority_enabled == activate {
        bail!(
            "queue {:?} authority is already {} at epoch {} revision {}",
            queue,
            if activate { "enabled" } else { "disabled" },
            current.record.control_epoch,
            current.revision,
        );
    }
    if !activate {
        // Rebuild the bounded compatibility projection before asking runtimes
        // to fall back to it.  Failure here leaves KV authority untouched.
        let mut projected = current.record.clone();
        projected.compatibility_projection = true;
        project_control_metadata(&context, resource, &projected).await?;
    }
    let operation = coordinate_control_epoch(
        &context,
        &plan,
        resource,
        ControlEpochRequest {
            kind: if activate {
                control::QueueControlOperationKind::Activate
            } else {
                control::QueueControlOperationKind::Deactivate
            },
            desired: current.record.desired.clone(),
            authority_enabled: activate,
            timeout,
            require_consumer_capability: false,
            finalize_on_acks: true,
            development: !production,
            repair_of: None,
            operation_id: None,
        },
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&operation)?);
    if operation.state != control::QueueControlOperationState::Complete {
        bail!(
            "authority transition {} ended {:?}; epoch remains committed and requires explicit repair",
            operation.operation_id,
            operation.state
        );
    }
    Ok(())
}

async fn load_operation(
    store: &jetstream::kv::Store,
    resource: &QueuePlannedResource,
    operation_id: &str,
) -> anyhow::Result<(control::QueueControlOperation, u64)> {
    let key = control::operation_key(&resource.primary.name, operation_id);
    let entry = store
        .entry(&key)
        .await
        .with_context(|| format!("read queue-control operation {operation_id}"))?
        .with_context(|| format!("queue-control operation {operation_id} does not exist"))?;
    if entry.operation != jetstream::kv::Operation::Put {
        bail!("queue-control operation {operation_id} is deleted or purged");
    }
    let operation: control::QueueControlOperation = serde_json::from_slice(&entry.value)
        .with_context(|| format!("decode queue-control operation {operation_id}"))?;
    operation.validate()?;
    if operation.physical_queue != resource.primary.name {
        bail!("queue-control operation belongs to another physical queue");
    }
    Ok((operation, entry.revision))
}

async fn finish_resumed_drain(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    store: &jetstream::kv::Store,
    mut operation: control::QueueControlOperation,
) -> anyhow::Result<control::QueueControlOperation> {
    let mut stable_samples = 0_u8;
    loop {
        let description = describe_resource(context, plan, resource).await?;
        let messages = description["primary"]["messages"]
            .as_u64()
            .unwrap_or_default();
        let pending = description["consumer"]["pending"]
            .as_u64()
            .unwrap_or_default();
        let ack_pending = description["consumer"]["ack_pending"]
            .as_u64()
            .unwrap_or_default();
        if messages == 0 && pending == 0 && ack_pending == 0 {
            stable_samples = stable_samples.saturating_add(1);
        } else {
            stable_samples = 0;
        }
        if stable_samples >= 3 {
            operation.mark_complete(
                "resumed drain observed three stable samples primary=0 pending=0 ack_pending=0",
                unix_ms(),
            )?;
            let (_, revision) = load_operation(store, resource, &operation.operation_id).await?;
            update_operation(store, &operation, revision).await?;
            return Ok(operation);
        }
        if unix_ms() >= operation.deadline_at_ms {
            operation.mark_timed_out(unix_ms())?;
            let (_, revision) = load_operation(store, resource, &operation.operation_id).await?;
            update_operation(store, &operation, revision).await?;
            return Ok(operation);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn resume_control_operation(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    store: &jetstream::kv::Store,
    lease_store: &crate::ownership_store::BucketOwnership,
    operation_id: &str,
) -> anyhow::Result<control::QueueControlOperation> {
    let (mut operation, mut operation_revision) =
        load_operation(store, resource, operation_id).await?;
    if operation.state.terminal() {
        return Ok(operation);
    }
    let current = read_stored_control(store, plan, resource).await?;
    let control_record = if operation.state == control::QueueControlOperationState::Requested {
        if current.record.operation_id == operation.operation_id
            && current.record.control_epoch == operation.base_epoch.saturating_add(1)
            && current.record.desired == operation.desired
            && current.record.participants == operation.participants
        {
            operation.mark_committed(&current.record, current.revision, unix_ms())?;
            operation_revision = update_operation(store, &operation, operation_revision).await?;
            current.record
        } else if current.record.control_epoch == operation.base_epoch
            && current.revision == operation.base_revision
        {
            let mut target = control::QueueControlRecord {
                schema_version: control::QUEUE_CONTROL_SCHEMA_VERSION,
                namespace_digest: operation.namespace_digest.clone(),
                logical_queue: operation.logical_queue.clone(),
                physical_queue: operation.physical_queue.clone(),
                control_epoch: operation.base_epoch.saturating_add(1),
                operation_id: operation.operation_id.clone(),
                authority_enabled: operation.authority_enabled,
                compatibility_projection: operation.compatibility_projection,
                desired: operation.desired.clone(),
                participants: operation.participants.clone(),
                created_at_ms: operation.created_at_ms,
                payload_digest: String::new(),
            };
            target.seal()?;
            current.record.validate_successor(&target)?;
            let committed_revision = store
                .update(
                    control::control_key(&resource.primary.name),
                    Bytes::from(serde_json::to_vec(&target)?),
                    current.revision,
                )
                .await
                .map_err(|error| anyhow!("resume control CAS failed: {error}"))?;
            operation.mark_committed(&target, committed_revision, unix_ms())?;
            operation_revision = update_operation(store, &operation, operation_revision).await?;
            target
        } else {
            operation.mark_repair_required(
                format!(
                    "controller restart found epoch {} revision {} instead of base epoch {} revision {}",
                    current.record.control_epoch,
                    current.revision,
                    operation.base_epoch,
                    operation.base_revision,
                ),
                unix_ms(),
            )?;
            update_operation(store, &operation, operation_revision).await?;
            bail!("operation requires a new CAS repair from the latest committed state");
        }
    } else {
        if operation.committed_epoch != Some(current.record.control_epoch)
            || operation.committed_revision != Some(current.revision)
            || operation.committed_digest.as_deref() != Some(current.record.payload_digest.as_str())
        {
            operation.mark_repair_required(
                "latest control no longer matches this committed operation",
                unix_ms(),
            )?;
            update_operation(store, &operation, operation_revision).await?;
            bail!("operation requires repair from the latest committed control tuple");
        }
        current.record
    };
    // A controller can die after the authoritative KV CAS but before updating
    // the bounded stream-metadata projection. Rebuild that idempotent
    // projection on every resume before runtimes are expected to ACK; otherwise
    // authoritative runtimes correctly fail closed on the disagreement and the
    // durable operation can never recover.
    if let Err(error) = project_committed_control_metadata(
        context,
        store,
        plan,
        resource,
        &control_record,
        operation
            .committed_revision
            .expect("committed operation revision"),
        operation.deadline_at_ms,
    )
    .await
    {
        operation.mark_repair_required(
            format!("operation resume could not rebuild compatibility projection: {error:#}"),
            unix_ms(),
        )?;
        update_operation(store, &operation, operation_revision).await?;
        bail!(
            "control epoch {} remains committed; compatibility projection repair failed: {error:#}",
            control_record.control_epoch,
        );
    }
    let require_consumer_capability = matches!(
        operation.kind,
        control::QueueControlOperationKind::HandoffInstallNew
            | control::QueueControlOperationKind::HandoffResumeNew
    );
    let finalize_on_acks = operation.kind != control::QueueControlOperationKind::Drain;
    operation = wait_for_operation_acks(
        store,
        lease_store,
        &control_record,
        operation
            .committed_revision
            .expect("committed operation revision"),
        operation,
        operation_revision,
        require_consumer_capability,
        finalize_on_acks,
    )
    .await?;
    if operation.kind == control::QueueControlOperationKind::Drain
        && operation.state == control::QueueControlOperationState::Committed
    {
        operation = finish_resumed_drain(context, plan, resource, store, operation).await?;
    }
    Ok(operation)
}

async fn operation_resume_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let resource = selected_resource(&plan, required_value(args, "--queue")?)?;
    let operation_id = required_value(args, "--operation-id")?;
    let production = !has_flag(args, "--development");
    reject_unknown(
        args,
        &["--plan", "--queue", "--operation-id"],
        &["--development"],
    )?;
    let context = admin_context(production).await?;
    let store = open_admin_store(&context, &plan).await?;
    let lease_store = admin_lease_store().await?;
    let operation = resume_control_operation(
        &context,
        &plan,
        resource,
        &store,
        &lease_store,
        operation_id,
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&operation)?);
    if operation.state != control::QueueControlOperationState::Complete {
        bail!(
            "resumed operation {} ended {:?}; committed desired state remains in force",
            operation.operation_id,
            operation.state
        );
    }
    Ok(())
}

async fn repair_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let resource = selected_resource(&plan, required_value(args, "--queue")?)?;
    let operation_id = required_value(args, "--operation-id")?;
    let production = !has_flag(args, "--development");
    let timeout = operation_timeout(args, 300)?;
    reject_unknown(
        args,
        &["--plan", "--queue", "--operation-id", "--timeout-seconds"],
        &["--development"],
    )?;
    let context = admin_context(production).await?;
    let store = open_admin_store(&context, &plan).await?;
    let (prior, _) = load_operation(&store, resource, operation_id).await?;
    if !matches!(
        prior.state,
        control::QueueControlOperationState::TimedOut
            | control::QueueControlOperationState::RepairRequired
    ) {
        bail!("only timed_out or repair_required operations can start a repair CAS");
    }
    let current = read_stored_control(&store, &plan, resource).await?;
    let require_consumer_capability = matches!(
        prior.kind,
        control::QueueControlOperationKind::HandoffInstallNew
            | control::QueueControlOperationKind::HandoffResumeNew
    );
    let operation = coordinate_control_epoch(
        &context,
        &plan,
        resource,
        ControlEpochRequest {
            kind: control::QueueControlOperationKind::Repair,
            desired: current.record.desired.clone(),
            authority_enabled: current.record.authority_enabled,
            timeout,
            require_consumer_capability,
            finalize_on_acks: true,
            development: !production,
            repair_of: Some(prior.operation_id),
            operation_id: None,
        },
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&operation)?);
    if operation.state != control::QueueControlOperationState::Complete {
        bail!("repair operation did not complete; latest committed state remains in force");
    }
    Ok(())
}

async fn pause_command(args: &[String], paused: bool) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    let production = !has_flag(args, "--development");
    let ingress_only = has_flag(args, "--ingress-only");
    let delivery_only = has_flag(args, "--delivery-only");
    let compatibility_immediate = has_flag(args, "--compatibility-immediate");
    let timeout = operation_timeout(args, 300)?;
    if ingress_only && delivery_only {
        bail!("--ingress-only and --delivery-only are mutually exclusive");
    }
    reject_unknown(
        args,
        &["--plan", "--queue", "--timeout-seconds"],
        &[
            "--development",
            "--ingress-only",
            "--delivery-only",
            "--compatibility-immediate",
        ],
    )?;
    let context = admin_context(production).await?;
    if plan.control_mode == QueueControlMode::Authoritative && !compatibility_immediate {
        let store = open_admin_store(&context, &plan).await?;
        let current = read_stored_control(&store, &plan, resource).await?;
        if !current.record.authority_enabled {
            bail!("KV queue authority is inert; run `celld queues control-activate` after the fleet capability gate passes");
        }
        let desired = control::QueueDesiredState {
            ingress_paused: if delivery_only {
                current.record.desired.ingress_paused
            } else {
                paused
            },
            delivery_paused: if ingress_only {
                current.record.desired.delivery_paused
            } else {
                paused
            },
            active_consumer_revision: current.record.desired.active_consumer_revision.clone(),
        };
        let operation = coordinate_control_epoch(
            &context,
            &plan,
            resource,
            ControlEpochRequest {
                kind: if paused {
                    control::QueueControlOperationKind::Pause
                } else {
                    control::QueueControlOperationKind::Resume
                },
                desired,
                authority_enabled: true,
                timeout,
                require_consumer_capability: false,
                finalize_on_acks: true,
                development: !production,
                repair_of: None,
                operation_id: None,
            },
        )
        .await?;
        println!("{}", serde_json::to_string_pretty(&operation)?);
        if operation.state != control::QueueControlOperationState::Complete {
            bail!(
                "queue-control operation {} ended {:?}; committed desired state remains in force",
                operation.operation_id,
                operation.state
            );
        }
        return Ok(());
    }
    if production || !compatibility_immediate {
        bail!(
            "immediate stream-metadata pause is development compatibility only; use an authoritative plan or add --development --compatibility-immediate"
        );
    }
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
    let timeout = operation_timeout(args, 300)?;
    let compatibility_immediate = has_flag(args, "--compatibility-immediate");
    reject_unknown(
        args,
        &["--plan", "--queue", "--timeout-seconds"],
        &["--development", "--compatibility-immediate"],
    )?;
    let context = admin_context(production).await?;
    if plan.control_mode == QueueControlMode::Authoritative && !compatibility_immediate {
        let store = open_admin_store(&context, &plan).await?;
        let current = read_stored_control(&store, &plan, resource).await?;
        if !current.record.authority_enabled {
            bail!("drain requires activated KV queue authority");
        }
        let mut operation = coordinate_control_epoch(
            &context,
            &plan,
            resource,
            ControlEpochRequest {
                kind: control::QueueControlOperationKind::Drain,
                desired: control::QueueDesiredState {
                    ingress_paused: true,
                    delivery_paused: false,
                    active_consumer_revision: current
                        .record
                        .desired
                        .active_consumer_revision
                        .clone(),
                },
                authority_enabled: true,
                timeout,
                require_consumer_capability: false,
                finalize_on_acks: false,
                development: !production,
                repair_of: None,
                operation_id: None,
            },
        )
        .await?;
        if operation.state != control::QueueControlOperationState::Committed {
            println!("{}", serde_json::to_string_pretty(&operation)?);
            bail!(
                "drain ingress barrier {} ended {:?}; ingress remains paused",
                operation.operation_id,
                operation.state
            );
        }
        let mut stable_samples = 0_u8;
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
            if messages == 0 && pending == 0 && ack_pending == 0 {
                stable_samples = stable_samples.saturating_add(1);
            } else {
                stable_samples = 0;
            }
            if stable_samples >= 3 {
                operation.mark_complete(
                    "distributed ingress barrier complete and three stable JetStream samples observed primary=0 pending=0 ack_pending=0",
                    unix_ms(),
                )?;
                let key =
                    control::operation_key(&operation.physical_queue, &operation.operation_id);
                let revision = store
                    .entry(&key)
                    .await?
                    .context("drain operation record disappeared")?
                    .revision;
                update_operation(&store, &operation, revision).await?;
                println!("{}", serde_json::to_string_pretty(&operation)?);
                return Ok(());
            }
            if unix_ms() >= operation.deadline_at_ms {
                operation.mark_timed_out(unix_ms())?;
                let key =
                    control::operation_key(&operation.physical_queue, &operation.operation_id);
                let revision = store
                    .entry(&key)
                    .await?
                    .context("drain operation record disappeared")?
                    .revision;
                update_operation(&store, &operation, revision).await?;
                println!("{}", serde_json::to_string_pretty(&operation)?);
                bail!(
                    "drain {} timed out; committed ingress pause remains in force (messages={messages} pending={pending} ack_pending={ack_pending})",
                    operation.operation_id
                );
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                result = tokio::signal::ctrl_c() => {
                    result.context("listen for drain cancellation")?;
                    operation.mark_timed_out(unix_ms())?;
                    let key = control::operation_key(&operation.physical_queue, &operation.operation_id);
                    let revision = store.entry(&key).await?.context("drain operation record disappeared")?.revision;
                    update_operation(&store, &operation, revision).await?;
                    bail!("drain cancelled; ingress remains paused under operation {}", operation.operation_id);
                }
            }
        }
    }
    if production || !compatibility_immediate {
        bail!(
            "immediate metadata drain is development compatibility only; use an authoritative plan or add --development --compatibility-immediate"
        );
    }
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
    let deadline = tokio::time::Instant::now() + timeout;
    let mut stable_samples = 0_u8;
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
            stable_samples = stable_samples.saturating_add(1);
        } else {
            stable_samples = 0;
        }
        if stable_samples >= 3 {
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

struct AcquiredHibernationOperation {
    operation_revision: u64,
    operation: hibernation::QueueHibernationOperation,
    lifecycle_revision: u64,
    lifecycle: lifecycle::QueueLifecycleRecord,
}

fn hibernation_operation_timeout(args: &[String]) -> anyhow::Result<Duration> {
    let seconds = optional_value(args, "--operation-timeout-seconds")?
        .map(|value| {
            value
                .parse::<u64>()
                .context("parse --operation-timeout-seconds")
        })
        .transpose()?
        .unwrap_or(15 * 60);
    if !(1..=24 * 60 * 60).contains(&seconds) {
        bail!("--operation-timeout-seconds must be between 1 and 86400");
    }
    Ok(Duration::from_secs(seconds))
}

fn hibernation_deadline(now_ms: u64, timeout: Duration) -> u64 {
    now_ms.saturating_add(u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX))
}

fn hibernation_operation_owner(kind: hibernation::QueueHibernationOperationKind) -> String {
    format!("queue-{}-{}", kind.label(), random_id_prefix())
}

#[allow(clippy::too_many_arguments)]
fn hibernation_request_matches(
    operation: &hibernation::QueueHibernationOperation,
    kind: hibernation::QueueHibernationOperationKind,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    lifecycle: &lifecycle::QueueLifecycleRecord,
    archive_uri: &str,
    manifest_sha256: Option<&str>,
    dlq_disposition: Option<hibernation::QueueDlqDisposition>,
    data_loss_override: Option<bool>,
    confirmation_digest: Option<&str>,
    dlq_backup_uri: Option<&str>,
) -> bool {
    operation.kind == kind
        && operation.namespace_digest == plan.namespace_digest
        && operation.logical_queue == resource.logical_queue
        && operation.physical_queue == resource.primary.name
        && operation.plan_generation == plan.deployment_generation
        && operation.config_digest == lifecycle.config_digest
        && operation
            .claimed_lifecycle_generation
            .is_none_or(|generation| generation == lifecycle.generation)
        && operation.archive_uri == archive_uri
        && ((kind == hibernation::QueueHibernationOperationKind::Archive
            && manifest_sha256.is_none())
            || operation.manifest_sha256.as_deref() == manifest_sha256)
        && operation.dlq_disposition == dlq_disposition
        && operation.data_loss_override == data_loss_override
        && operation.confirmation_digest.as_deref() == confirmation_digest
        && operation.dlq_backup_uri.as_deref() == dlq_backup_uri
}

/// Whether the lifecycle half of a hibernation operation's two-record commit
/// is already durable.
///
/// Lifecycle and current-operation records are separate KV keys. A process may
/// stop after the lifecycle CAS but before advancing the operation to
/// `lifecycle_committed`; retries must recognize that exact postcondition and
/// advance the operation without attempting the lifecycle transition twice.
fn hibernation_lifecycle_commit_applied(
    lifecycle: &lifecycle::QueueLifecycleRecord,
    operation: &hibernation::QueueHibernationOperation,
) -> bool {
    let exact_claim = operation.claimed_lifecycle_generation == Some(lifecycle.generation)
        && operation.config_digest == lifecycle.config_digest
        && lifecycle.operation_lease.is_none()
        && lifecycle.dormancy.is_none()
        && lifecycle.repair.is_none();
    if !exact_claim {
        return false;
    }

    let exact_archive = |expected_generation| {
        lifecycle.archive.as_ref().is_some_and(|pointer| {
            pointer.manifest_uri == operation.archive_uri
                && operation.manifest_sha256.as_deref() == Some(pointer.manifest_sha256.as_str())
                && pointer.config_digest == lifecycle.config_digest
                && pointer.generation == expected_generation
        })
    };
    match operation.kind {
        hibernation::QueueHibernationOperationKind::Archive => {
            lifecycle.state == lifecycle::QueueLifecycleState::Active
                && exact_archive(lifecycle.generation)
        }
        hibernation::QueueHibernationOperationKind::Delete => {
            lifecycle.state == lifecycle::QueueLifecycleState::Hibernated
                && exact_archive(operation.base_lifecycle_generation)
                && operation.delete_postcondition.is_some()
        }
        hibernation::QueueHibernationOperationKind::Restore => {
            lifecycle.state == lifecycle::QueueLifecycleState::Active
                && lifecycle.archive.is_none()
                && operation
                    .restore_postcondition
                    .as_ref()
                    .is_some_and(|postcondition| {
                        postcondition.config_digest == lifecycle.config_digest
                            && postcondition.primary_present
                            && postcondition.dlq_present
                            && postcondition.consumer_present
                    })
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn acquire_hibernation_operation(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    kind: hibernation::QueueHibernationOperationKind,
    archive_uri: &str,
    manifest_sha256: Option<&str>,
    dlq_disposition: Option<hibernation::QueueDlqDisposition>,
    data_loss_override: Option<bool>,
    confirmation_digest: Option<&str>,
    dlq_backup_uri: Option<&str>,
    owner: &str,
    timeout: Duration,
) -> anyhow::Result<AcquiredHibernationOperation> {
    let repository = nats_lifecycle::NatsQueueLifecycleStore::new(store);
    let (mut lifecycle_revision, mut lifecycle) =
        load_valid_lifecycle_for_controller(store, plan, resource).await?;
    let current = hibernation::load_current_operation(
        &repository,
        &plan.namespace_digest,
        &resource.logical_queue,
        &resource.primary.name,
    )
    .await?;
    let now_ms = unix_ms();
    let expires_at_ms = hibernation_deadline(now_ms, timeout);

    if let Some(mut stored) = current {
        if stored.operation.phase.terminal() {
            hibernation::seal_completed_operation(&repository, &stored.operation).await?;
            if stored.operation.phase == hibernation::QueueHibernationPhase::RepairRequired {
                bail!(
                    "queue hibernation operation {} requires repair: {}",
                    stored.operation.operation_id,
                    stored
                        .operation
                        .repair_reason
                        .as_deref()
                        .unwrap_or("unknown")
                );
            }
            if hibernation_request_matches(
                &stored.operation,
                kind,
                plan,
                resource,
                &lifecycle,
                archive_uri,
                manifest_sha256,
                dlq_disposition,
                data_loss_override,
                confirmation_digest,
                dlq_backup_uri,
            ) {
                return Ok(AcquiredHibernationOperation {
                    operation_revision: stored.revision,
                    operation: stored.operation,
                    lifecycle_revision,
                    lifecycle,
                });
            }
        } else {
            if !hibernation_request_matches(
                &stored.operation,
                kind,
                plan,
                resource,
                &lifecycle,
                archive_uri,
                manifest_sha256,
                dlq_disposition,
                data_loss_override,
                confirmation_digest,
                dlq_backup_uri,
            ) {
                bail!(
                    "queue has resumable {} operation {} at phase {}; finish or repair it first",
                    stored.operation.kind.label(),
                    stored.operation.operation_id,
                    stored.operation.phase.label()
                );
            }
            let lease = stored
                .operation
                .lease
                .as_ref()
                .expect("validated nonterminal operation has a lease");
            if lease.expires_at_ms > now_ms {
                bail!(
                    "queue {} operation {} is leased by {} until {}",
                    kind.label(),
                    stored.operation.operation_id,
                    lease.owner,
                    lease.expires_at_ms
                );
            }

            let successor = stored
                .operation
                .take_over(owner.to_string(), now_ms, expires_at_ms)?;
            stored.revision = hibernation::write_current_operation(
                &repository,
                &successor,
                Some(stored.revision),
            )
            .await?;
            stored.operation = successor;

            if let Some(lease) = lifecycle.operation_lease.as_ref() {
                if lease.operation_id != stored.operation.operation_id {
                    bail!("lifecycle lease belongs to another operation; repair is required");
                }
                if lease.expires_at_ms > now_ms {
                    bail!("operation record expired before its lifecycle lease; retry after the lifecycle lease expires");
                }
                let successor = lifecycle.take_over_expired_operation_preserving_generation(
                    owner.to_string(),
                    now_ms,
                    expires_at_ms,
                )?;
                lifecycle_revision = nats_lifecycle::cas_lifecycle_successor(
                    store,
                    plan,
                    resource,
                    lifecycle::QueueLifecycleCasGuard {
                        revision: lifecycle_revision,
                        generation: lifecycle.generation,
                        payload_digest: &lifecycle.payload_digest,
                    },
                    &successor,
                )
                .await?;
                lifecycle = successor;
                let rebound = stored.operation.rebind_lifecycle(
                    lifecycle_revision,
                    lifecycle.generation,
                    now_ms,
                )?;
                stored.revision = hibernation::write_current_operation(
                    &repository,
                    &rebound,
                    Some(stored.revision),
                )
                .await?;
                stored.operation = rebound;
            }
            return Ok(AcquiredHibernationOperation {
                operation_revision: stored.revision,
                operation: stored.operation,
                lifecycle_revision,
                lifecycle,
            });
        }

        let operation_id = format!("{}-{}", kind.label(), random_id_prefix());
        let operation = hibernation::QueueHibernationOperation::new(
            hibernation::QueueHibernationOperationRequest {
                operation_id: &operation_id,
                kind,
                namespace_digest: &plan.namespace_digest,
                logical_queue: &resource.logical_queue,
                physical_queue: &resource.primary.name,
                plan_generation: &plan.deployment_generation,
                config_digest: &lifecycle.config_digest,
                archive_uri,
                base_lifecycle_revision: lifecycle_revision,
                base_lifecycle_generation: lifecycle.generation,
                owner,
                now_ms,
                expires_at_ms,
                manifest_sha256,
                dlq_disposition,
                data_loss_override,
                confirmation_digest,
                dlq_backup_uri,
            },
        )?;
        let revision =
            hibernation::write_current_operation(&repository, &operation, Some(stored.revision))
                .await?;
        return Ok(AcquiredHibernationOperation {
            operation_revision: revision,
            operation,
            lifecycle_revision,
            lifecycle,
        });
    }

    let operation_id = format!("{}-{}", kind.label(), random_id_prefix());
    let operation = hibernation::QueueHibernationOperation::new(
        hibernation::QueueHibernationOperationRequest {
            operation_id: &operation_id,
            kind,
            namespace_digest: &plan.namespace_digest,
            logical_queue: &resource.logical_queue,
            physical_queue: &resource.primary.name,
            plan_generation: &plan.deployment_generation,
            config_digest: &lifecycle.config_digest,
            archive_uri,
            base_lifecycle_revision: lifecycle_revision,
            base_lifecycle_generation: lifecycle.generation,
            owner,
            now_ms,
            expires_at_ms,
            manifest_sha256,
            dlq_disposition,
            data_loss_override,
            confirmation_digest,
            dlq_backup_uri,
        },
    )?;
    let operation_revision =
        hibernation::write_current_operation(&repository, &operation, None).await?;
    Ok(AcquiredHibernationOperation {
        operation_revision,
        operation,
        lifecycle_revision,
        lifecycle,
    })
}

async fn persist_hibernation_operation(
    store: &jetstream::kv::Store,
    acquired: &mut AcquiredHibernationOperation,
    successor: hibernation::QueueHibernationOperation,
) -> anyhow::Result<()> {
    acquired.operation_revision = hibernation::write_current_operation(
        &nats_lifecycle::NatsQueueLifecycleStore::new(store),
        &successor,
        Some(acquired.operation_revision),
    )
    .await?;
    acquired.operation = successor;
    Ok(())
}

async fn seal_hibernation_repair(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    acquired: &mut AcquiredHibernationOperation,
    reason: &'static str,
) -> anyhow::Result<()> {
    let operation = acquired.operation.mark_repair_required(reason, unix_ms())?;
    let evidence_sha256 = operation.payload_digest.clone();
    persist_hibernation_operation(store, acquired, operation).await?;
    hibernation::seal_completed_operation(
        &nats_lifecycle::NatsQueueLifecycleStore::new(store),
        &acquired.operation,
    )
    .await?;
    let operation_id = acquired
        .lifecycle
        .operation_lease
        .as_ref()
        .map(|_| acquired.operation.operation_id.as_str());
    let successor = acquired.lifecycle.mark_operation_repair_required(
        operation_id,
        reason,
        evidence_sha256,
        unix_ms(),
    )?;
    acquired.lifecycle_revision = nats_lifecycle::cas_lifecycle_successor(
        store,
        plan,
        resource,
        lifecycle::QueueLifecycleCasGuard {
            revision: acquired.lifecycle_revision,
            generation: acquired.lifecycle.generation,
            payload_digest: &acquired.lifecycle.payload_digest,
        },
        &successor,
    )
    .await?;
    acquired.lifecycle = successor;
    Ok(())
}

fn fail_after_hibernation_phase(phase: hibernation::QueueHibernationPhase) -> anyhow::Result<()> {
    if std::env::var("CELLD_QUEUE_TEST_FAIL_AFTER_HIBERNATION_PHASE")
        .ok()
        .as_deref()
        == Some(phase.label())
    {
        bail!(
            "injected queue hibernation crash after phase {}",
            phase.label()
        );
    }
    Ok(())
}

async fn archive_command(args: &[String]) -> anyhow::Result<()> {
    let plan = read_plan(args)?;
    let queue = required_value(args, "--queue")?;
    let resource = selected_resource(&plan, queue)?;
    let output = required_value(args, "--output")?;
    let production = !has_flag(args, "--development");
    let execute = has_flag(args, "--execute");
    let operation_timeout = hibernation_operation_timeout(args)?;
    reject_unknown(
        args,
        &[
            "--plan",
            "--queue",
            "--output",
            "--operation-timeout-seconds",
        ],
        &["--development", "--execute"],
    )?;
    if production && std::env::var_os("CELLD_QUEUE_TEST_FAIL_AFTER_HIBERNATION_PHASE").is_some() {
        bail!("queue hibernation failpoints are available only with --development");
    }
    let context = admin_context(production).await?;
    let admin_store = open_admin_store(&context, &plan).await?;
    let description = describe_resource(&context, &plan, resource).await?;
    let pause = hibernation_pause_state(&context, &admin_store, &plan, resource).await?;
    let ack_pending = description["consumer"]["ack_pending"]
        .as_u64()
        .unwrap_or_default();
    if !pause.ingress || !pause.delivery || ack_pending != 0 {
        bail!("archive requires ingress and delivery paused with no ACK-pending messages");
    }
    let manifest_uri = archive::QueueArchiveStore::target_manifest_uri(output)?;
    if !execute {
        println!(
            "{}",
            serde_json::json!({
                "executed": false,
                "queue": queue,
                "output": output,
                "manifest_uri": manifest_uri,
                "primary": resource.primary.name,
                "dlq": resource.dlq.name,
            })
        );
        return Ok(());
    }

    let owner = hibernation_operation_owner(hibernation::QueueHibernationOperationKind::Archive);
    let mut acquired = acquire_hibernation_operation(
        &admin_store,
        &plan,
        resource,
        hibernation::QueueHibernationOperationKind::Archive,
        &manifest_uri,
        None,
        None,
        None,
        None,
        None,
        &owner,
        operation_timeout,
    )
    .await?;
    if acquired.operation.phase == hibernation::QueueHibernationPhase::Complete {
        if !hibernation_lifecycle_commit_applied(&acquired.lifecycle, &acquired.operation) {
            bail!("completed archive operation violated its active lifecycle postcondition");
        }
        println!(
            "{}",
            serde_json::json!({
                "executed": true,
                "resumed": true,
                "queue": queue,
                "operation_id": acquired.operation.operation_id,
                "manifest_uri": acquired.operation.archive_uri,
                "manifest_sha256": acquired.operation.manifest_sha256,
            })
        );
        return Ok(());
    }
    let archive_config = archive::ArchiveConfig::from_env();
    let mut archive = archive::QueueArchiveStore::create(
        &archive_config,
        output,
        &acquired.operation.operation_id,
    )
    .await?;
    if archive.manifest_uri() != acquired.operation.archive_uri {
        bail!("archive store URI changed after operation acquisition");
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::Planned {
        let lease = acquired
            .operation
            .lease
            .as_ref()
            .expect("planned operation has a lease");
        let successor = acquired.lifecycle.begin_archiving(
            acquired.operation.operation_id.clone(),
            lease.owner.clone(),
            unix_ms(),
            lease.expires_at_ms,
        )?;
        acquired.lifecycle_revision = nats_lifecycle::cas_lifecycle_successor(
            &admin_store,
            &plan,
            resource,
            lifecycle::QueueLifecycleCasGuard {
                revision: acquired.lifecycle_revision,
                generation: acquired.lifecycle.generation,
                payload_digest: &acquired.lifecycle.payload_digest,
            },
            &successor,
        )
        .await?;
        acquired.lifecycle = successor;
        let operation = acquired.operation.claim_lifecycle(
            acquired.lifecycle_revision,
            acquired.lifecycle.generation,
            unix_ms(),
        )?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::LifecycleClaimed)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::LifecycleClaimed {
        let lease_generation = acquired
            .operation
            .lease
            .as_ref()
            .expect("claimed operation has a lease")
            .generation;
        let (primary, pointer) = snapshot_stream(
            &context,
            &archive,
            &resource.primary.name,
            "primary",
            lease_generation,
        )
        .await?;
        let descriptor_bytes = Bytes::from(serde_json::to_vec_pretty(&primary)?);
        let descriptor = archive
            .put_immutable(
                &format!("objects/primary/{lease_generation}/descriptor.json"),
                descriptor_bytes,
            )
            .await?;
        debug_assert_eq!(pointer, primary.sha256);
        let operation = acquired
            .operation
            .record_primary_archive(descriptor, unix_ms())?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::PrimaryArchived)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::PrimaryArchived {
        let lease_generation = acquired
            .operation
            .lease
            .as_ref()
            .expect("archive operation has a lease")
            .generation;
        let (dlq, pointer) = snapshot_stream(
            &context,
            &archive,
            &resource.dlq.name,
            "dlq",
            lease_generation,
        )
        .await?;
        let descriptor = archive
            .put_immutable(
                &format!("objects/dlq/{lease_generation}/descriptor.json"),
                Bytes::from(serde_json::to_vec_pretty(&dlq)?),
            )
            .await?;
        debug_assert_eq!(pointer, dlq.sha256);
        let operation = acquired
            .operation
            .record_dlq_archive(descriptor, unix_ms())?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::DlqArchived)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::DlqArchived {
        let primary = load_archive_stream_descriptor(
            &archive,
            acquired
                .operation
                .primary_descriptor
                .as_ref()
                .expect("primary archive phase has a descriptor"),
        )
        .await?;
        let dlq = load_archive_stream_descriptor(
            &archive,
            acquired
                .operation
                .dlq_descriptor
                .as_ref()
                .expect("DLQ archive phase has a descriptor"),
        )
        .await?;
        let manifest = hibernation::QueueArchiveManifest {
            schema_version: hibernation::QUEUE_ARCHIVE_SCHEMA_VERSION,
            logical_queue: queue.to_string(),
            physical_queue: resource.primary.name.clone(),
            deployment_generation: plan.deployment_generation.clone(),
            lifecycle_generation: acquired.lifecycle.generation,
            namespace_digest: plan.namespace_digest.clone(),
            config_digest: acquired.lifecycle.config_digest.clone(),
            operation_id: acquired.operation.operation_id.clone(),
            created_at_ms: unix_ms(),
            primary,
            dlq,
        };
        let expected_manifest_sha256 = manifest.sha256()?;
        let manifest_pointer = archive
            .publish_manifest(Bytes::from(manifest.encoded()?))
            .await?;
        if manifest_pointer.sha256 != expected_manifest_sha256 {
            bail!("published archive manifest digest changed during serialization");
        }
        let operation = acquired
            .operation
            .record_manifest(manifest_pointer.sha256, unix_ms())?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::ManifestSealed)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::ManifestSealed {
        let manifest = match load_and_validate_archive(
            &archive,
            acquired
                .operation
                .manifest_sha256
                .as_deref()
                .expect("sealed manifest has a digest"),
            &plan,
            resource,
            queue,
            Some(&acquired.operation.operation_id),
        )
        .await
        {
            Ok(manifest) => manifest,
            Err(error) => {
                seal_hibernation_repair(
                    &admin_store,
                    &plan,
                    resource,
                    &mut acquired,
                    "archive_validation_failed",
                )
                .await?;
                return Err(error.context("archive verification failed; lifecycle requires repair"));
            }
        };
        let operation = acquired.operation.advance(
            hibernation::QueueHibernationPhase::ArchiveVerified,
            unix_ms(),
        )?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::ArchiveVerified)?;
        debug_assert_eq!(manifest.config_digest, acquired.lifecycle.config_digest);
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::ArchiveVerified {
        if !hibernation_lifecycle_commit_applied(&acquired.lifecycle, &acquired.operation) {
            let archive_pointer = lifecycle::QueueArchivePointer {
                manifest_uri: acquired.operation.archive_uri.clone(),
                manifest_sha256: acquired
                    .operation
                    .manifest_sha256
                    .clone()
                    .expect("verified archive has manifest digest"),
                config_digest: acquired.lifecycle.config_digest.clone(),
                generation: acquired.lifecycle.generation,
                archived_at_ms: unix_ms(),
            };
            let successor = acquired.lifecycle.complete_archive(
                &acquired.operation.operation_id,
                archive_pointer,
                unix_ms(),
            )?;
            acquired.lifecycle_revision = nats_lifecycle::cas_lifecycle_successor(
                &admin_store,
                &plan,
                resource,
                lifecycle::QueueLifecycleCasGuard {
                    revision: acquired.lifecycle_revision,
                    generation: acquired.lifecycle.generation,
                    payload_digest: &acquired.lifecycle.payload_digest,
                },
                &successor,
            )
            .await?;
            acquired.lifecycle = successor;
            run_admin_test_failpoint("archive_after_lifecycle_commit", !production).await?;
        }
        let operation = acquired.operation.advance(
            hibernation::QueueHibernationPhase::LifecycleCommitted,
            unix_ms(),
        )?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::LifecycleCommitted)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::LifecycleCommitted {
        let operation = acquired
            .operation
            .advance(hibernation::QueueHibernationPhase::Complete, unix_ms())?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        hibernation::seal_completed_operation(
            &nats_lifecycle::NatsQueueLifecycleStore::new(&admin_store),
            &acquired.operation,
        )
        .await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::Complete)?;
    }

    let manifest = load_and_validate_archive(
        &archive,
        acquired
            .operation
            .manifest_sha256
            .as_deref()
            .expect("completed archive has a manifest digest"),
        &plan,
        resource,
        queue,
        Some(&acquired.operation.operation_id),
    )
    .await?;
    record_admin_event(
        &context,
        &plan,
        "queue_archived",
        serde_json::json!({
            "queue": queue,
            "operation_id": acquired.operation.operation_id,
            "manifest_uri": acquired.operation.archive_uri,
            "manifest_sha256": acquired.operation.manifest_sha256,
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
            "operation_id": acquired.operation.operation_id,
            "output": output,
            "manifest_uri": acquired.operation.archive_uri,
            "manifest_sha256": acquired.operation.manifest_sha256,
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
    let archive_target = required_value(args, "--archive")?;
    let production = !has_flag(args, "--development");
    let execute = has_flag(args, "--execute");
    let operation_timeout = hibernation_operation_timeout(args)?;
    reject_unknown(
        args,
        &[
            "--plan",
            "--queue",
            "--archive",
            "--operation-timeout-seconds",
        ],
        &["--development", "--execute"],
    )?;
    if production && std::env::var_os("CELLD_QUEUE_TEST_FAIL_AFTER_HIBERNATION_PHASE").is_some() {
        bail!("queue hibernation failpoints are available only with --development");
    }
    let context = admin_context(production).await?;
    let admin_store = open_admin_store(&context, &plan).await?;
    let output = restore_queue_from_archive(
        &context,
        &admin_store,
        &plan,
        resource,
        archive_target,
        RestoreQueueOptions {
            execute,
            operation_timeout,
            development: !production,
        },
    )
    .await?;
    println!("{}", serde_json::to_string_pretty(&output)?);
    Ok(())
}

#[derive(Debug, Clone, Copy)]
struct RestoreQueueOptions {
    execute: bool,
    operation_timeout: Duration,
    development: bool,
}

async fn restore_queue_from_archive(
    context: &jetstream::Context,
    admin_store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    archive_target: &str,
    options: RestoreQueueOptions,
) -> anyhow::Result<serde_json::Value> {
    let queue = resource.logical_queue.as_str();
    let (_, lifecycle_record) =
        load_valid_lifecycle_for_controller(admin_store, plan, resource).await?;
    let prior_operation = hibernation::load_current_operation(
        &nats_lifecycle::NatsQueueLifecycleStore::new(admin_store),
        &plan.namespace_digest,
        &resource.logical_queue,
        &resource.primary.name,
    )
    .await?;
    let active_restore_boundary = prior_operation.as_ref().is_some_and(|stored| {
        stored.operation.kind == hibernation::QueueHibernationOperationKind::Restore
            && matches!(
                stored.operation.phase,
                hibernation::QueueHibernationPhase::MaterializationVerified
                    | hibernation::QueueHibernationPhase::LifecycleCommitted
                    | hibernation::QueueHibernationPhase::Complete
            )
            && hibernation_lifecycle_commit_applied(&lifecycle_record, &stored.operation)
    });
    if lifecycle_record.state != lifecycle::QueueLifecycleState::Hibernated
        && lifecycle_record.state != lifecycle::QueueLifecycleState::Activating
        && !(lifecycle_record.state == lifecycle::QueueLifecycleState::Active
            && active_restore_boundary)
    {
        bail!(
            "restore requires hibernated or resumable activating lifecycle state, observed {}",
            lifecycle_record.state.label()
        );
    }
    let (pointer_manifest_uri, pointer_manifest_sha256) =
        if let Some(pointer) = lifecycle_record.archive.as_ref() {
            (
                pointer.manifest_uri.clone(),
                pointer.manifest_sha256.clone(),
            )
        } else if lifecycle_record.state == lifecycle::QueueLifecycleState::Active
            && active_restore_boundary
        {
            let operation = &prior_operation
                .as_ref()
                .expect("active restore boundary has an operation")
                .operation;
            (
                operation.archive_uri.clone(),
                operation
                    .manifest_sha256
                    .clone()
                    .context("committed restore operation omitted its manifest digest")?,
            )
        } else {
            bail!("restore lifecycle boundary omitted its archive pointer");
        };
    let manifest_uri = if archive_target.ends_with("/manifest.json")
        && (archive_target.starts_with("s3://") || archive_target.starts_with("file:"))
    {
        archive_target.to_string()
    } else {
        archive::QueueArchiveStore::target_manifest_uri(archive_target)?
    };
    if pointer_manifest_uri != manifest_uri {
        bail!("selected archive URI does not match the lifecycle archive pointer");
    }
    let archive_config = archive::ArchiveConfig::from_env();
    let archive = archive::QueueArchiveStore::open_manifest(&archive_config, &manifest_uri).await?;
    if archive.manifest_uri() != manifest_uri {
        bail!("opened archive store URI does not match the lifecycle pointer");
    }
    // The archive client and immutable manifest URI are fixed, but no manifest
    // or chunk bytes have been fetched or trusted yet. This development-only
    // seam makes a dependency loss during validation deterministic.
    run_admin_test_failpoint("restore_after_archive_open", options.development).await?;
    let manifest_result = load_and_validate_archive(
        &archive,
        &pointer_manifest_sha256,
        plan,
        resource,
        queue,
        None,
    )
    .await;
    if !options.execute {
        let manifest = manifest_result?;
        return Ok(serde_json::json!({
            "executed": false,
            "queue": queue,
            "archive": archive_target,
            "manifest_uri": manifest_uri,
            "manifest_sha256": pointer_manifest_sha256,
            "primary_bytes": manifest.primary.bytes,
            "dlq_bytes": manifest.dlq.bytes,
        }));
    }

    let owner = hibernation_operation_owner(hibernation::QueueHibernationOperationKind::Restore);
    let mut acquired = acquire_hibernation_operation(
        admin_store,
        plan,
        resource,
        hibernation::QueueHibernationOperationKind::Restore,
        &manifest_uri,
        Some(&pointer_manifest_sha256),
        None,
        None,
        None,
        None,
        &owner,
        options.operation_timeout,
    )
    .await?;
    let manifest = match manifest_result {
        Ok(manifest) => manifest,
        Err(error) => {
            if archive_validation_dependency_failed(&error) {
                // A transport or filesystem outage says nothing about the
                // archive's integrity. Keep the planned operation and its
                // lifecycle state resumable; a later lease owner revalidates
                // the same immutable pointer before any restore effect.
                return Err(error.context(
                    "restore archive dependency is unavailable; operation remains resumable",
                ));
            }
            seal_hibernation_repair(
                admin_store,
                plan,
                resource,
                &mut acquired,
                "archive_validation_failed",
            )
            .await?;
            return Err(error.context("restore archive is unsafe; lifecycle requires repair"));
        }
    };
    if acquired.operation.phase == hibernation::QueueHibernationPhase::Complete {
        if !hibernation_lifecycle_commit_applied(&acquired.lifecycle, &acquired.operation) {
            bail!("completed restore operation violated its active lifecycle postcondition");
        }
        return Ok(serde_json::json!({
            "executed": true,
            "resumed": true,
            "queue": queue,
            "operation_id": acquired.operation.operation_id,
            "manifest_uri": manifest_uri,
            "restored": [manifest.primary.name, manifest.dlq.name],
        }));
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::Planned {
        let operation = acquired.operation.advance(
            hibernation::QueueHibernationPhase::ArchiveVerified,
            unix_ms(),
        )?;
        persist_hibernation_operation(admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::ArchiveVerified)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::ArchiveVerified {
        let lease = acquired
            .operation
            .lease
            .as_ref()
            .expect("verified restore operation has a lease");
        let successor = acquired.lifecycle.begin_restoring(
            acquired.operation.operation_id.clone(),
            lease.owner.clone(),
            unix_ms(),
            lease.expires_at_ms,
        )?;
        acquired.lifecycle_revision = nats_lifecycle::cas_lifecycle_successor(
            admin_store,
            plan,
            resource,
            lifecycle::QueueLifecycleCasGuard {
                revision: acquired.lifecycle_revision,
                generation: acquired.lifecycle.generation,
                payload_digest: &acquired.lifecycle.payload_digest,
            },
            &successor,
        )
        .await?;
        acquired.lifecycle = successor;
        let operation = acquired.operation.claim_lifecycle(
            acquired.lifecycle_revision,
            acquired.lifecycle.generation,
            unix_ms(),
        )?;
        persist_hibernation_operation(admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::LifecycleClaimed)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::LifecycleClaimed {
        ensure_stream_restored(context, &archive, &manifest.primary).await?;
        let operation = acquired.operation.advance(
            hibernation::QueueHibernationPhase::PrimaryRestored,
            unix_ms(),
        )?;
        persist_hibernation_operation(admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::PrimaryRestored)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::PrimaryRestored {
        ensure_stream_restored(context, &archive, &manifest.dlq).await?;
        let operation = acquired
            .operation
            .advance(hibernation::QueueHibernationPhase::DlqRestored, unix_ms())?;
        persist_hibernation_operation(admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::DlqRestored)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::DlqRestored {
        // A stream snapshot carries consumers, but a Raft leader loss between
        // stream restore and verification can transiently expose the stream
        // before its durable consumer is available. Reassert the exact plan
        // idempotently while delivery remains lifecycle-fenced. Dependency
        // errors return with the operation resumable instead of being sealed
        // as unsafe archive evidence.
        if resource.consumer.is_some() {
            ensure_consumer_materialized(context, resource).await?;
        }
        let postcondition =
            match prove_restore_postcondition(context, plan, resource, &manifest).await {
                Ok(postcondition) => postcondition,
                Err(error) => {
                    seal_hibernation_repair(
                        admin_store,
                        plan,
                        resource,
                        &mut acquired,
                        "restore_postcondition_failed",
                    )
                    .await?;
                    return Err(
                        error.context("restore postcondition failed; lifecycle requires repair")
                    );
                }
            };
        let operation = acquired
            .operation
            .record_restore_postcondition(postcondition, unix_ms())?;
        persist_hibernation_operation(admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::MaterializationVerified)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::MaterializationVerified {
        if !hibernation_lifecycle_commit_applied(&acquired.lifecycle, &acquired.operation) {
            let successor = acquired
                .lifecycle
                .complete_restored_active(&acquired.operation.operation_id, unix_ms())?;
            acquired.lifecycle_revision = nats_lifecycle::cas_lifecycle_successor(
                admin_store,
                plan,
                resource,
                lifecycle::QueueLifecycleCasGuard {
                    revision: acquired.lifecycle_revision,
                    generation: acquired.lifecycle.generation,
                    payload_digest: &acquired.lifecycle.payload_digest,
                },
                &successor,
            )
            .await?;
            acquired.lifecycle = successor;
            run_admin_test_failpoint("restore_after_lifecycle_commit", options.development).await?;
        }
        let operation = acquired.operation.advance(
            hibernation::QueueHibernationPhase::LifecycleCommitted,
            unix_ms(),
        )?;
        persist_hibernation_operation(admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::LifecycleCommitted)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::LifecycleCommitted {
        let operation = acquired
            .operation
            .advance(hibernation::QueueHibernationPhase::Complete, unix_ms())?;
        persist_hibernation_operation(admin_store, &mut acquired, operation).await?;
        hibernation::seal_completed_operation(
            &nats_lifecycle::NatsQueueLifecycleStore::new(admin_store),
            &acquired.operation,
        )
        .await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::Complete)?;
    }

    record_admin_event(
        context,
        plan,
        "queue_restored",
        serde_json::json!({
            "queue": queue,
            "operation_id": acquired.operation.operation_id,
            "manifest_uri": manifest_uri,
            "manifest_sha256": pointer_manifest_sha256,
            "primary_sha256": manifest.primary.sha256,
            "dlq_sha256": manifest.dlq.sha256,
        }),
    )
    .await?;
    Ok(serde_json::json!({
        "executed": true,
        "queue": queue,
        "operation_id": acquired.operation.operation_id,
        "archive": archive_target,
        "manifest_uri": manifest_uri,
        "restored": [manifest.primary.name, manifest.dlq.name],
    }))
}

async fn snapshot_stream(
    context: &jetstream::Context,
    archive: &archive::QueueArchiveStore,
    stream: &str,
    role: &str,
    attempt: u64,
) -> anyhow::Result<(hibernation::QueueArchiveStream, String)> {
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
    let mut hasher = Sha256::new();
    let mut bytes = 0_u64;
    let mut chunks_manifest = Vec::new();
    let mut chunk_index = 0_u64;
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
        let key = format!("objects/{role}/{attempt}/chunks/{chunk_index:08}.bin");
        let pointer = archive
            .put_immutable(&key, message.payload.clone())
            .await
            .with_context(|| format!("persist snapshot chunk {chunk_index} for {stream}"))?;
        chunks_manifest.push(hibernation::QueueArchiveChunk {
            key: pointer.key,
            bytes: pointer.bytes,
            sha256: pointer.sha256,
        });
        hasher.update(&message.payload);
        bytes = bytes.saturating_add(message.payload.len() as u64);
        chunk_index = chunk_index.saturating_add(1);
        if let Some(reply) = message.reply {
            client.publish(reply, Bytes::new()).await?;
        }
    }
    if chunks_manifest.is_empty() || bytes == 0 {
        bail!("snapshot stream {stream} produced no archive chunks");
    }
    let sha256 = finish_sha256(hasher);
    Ok((
        hibernation::QueueArchiveStream {
            name: stream.to_string(),
            bytes,
            sha256: sha256.clone(),
            config,
            state,
            chunks: chunks_manifest,
        },
        sha256,
    ))
}

async fn restore_stream(
    context: &jetstream::Context,
    archive: &archive::QueueArchiveStore,
    stream: &hibernation::QueueArchiveStream,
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
    for chunk in &stream.chunks {
        let bytes = archive
            .get_verified(&hibernation::QueueArchiveObjectPointer {
                key: chunk.key.clone(),
                bytes: chunk.bytes,
                sha256: chunk.sha256.clone(),
            })
            .await?;
        let response =
            tokio::time::timeout(ARCHIVE_TIMEOUT, client.request(subject.clone(), bytes))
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

async fn ensure_stream_restored(
    context: &jetstream::Context,
    archive: &archive::QueueArchiveStore,
    expected: &hibernation::QueueArchiveStream,
) -> anyhow::Result<()> {
    if let Ok(stream) = context.get_stream(&expected.name).await {
        return validate_restored_stream(&stream, expected);
    }
    restore_stream(context, archive, expected).await?;
    let stream = context
        .get_stream(&expected.name)
        .await
        .with_context(|| format!("open restored stream {}", expected.name))?;
    validate_restored_stream(&stream, expected)
}

fn validate_restored_stream(
    stream: &jetstream::stream::Stream,
    expected: &hibernation::QueueArchiveStream,
) -> anyhow::Result<()> {
    let info = stream.cached_info();
    let expected_messages = expected.state["messages"].as_u64().unwrap_or_default();
    let expected_bytes = expected.state["bytes"].as_u64().unwrap_or_default();
    let expected_first = expected.state["first_seq"]
        .as_u64()
        .or_else(|| expected.state["first_sequence"].as_u64())
        .unwrap_or_default();
    let expected_last = expected.state["last_seq"]
        .as_u64()
        .or_else(|| expected.state["last_sequence"].as_u64())
        .unwrap_or_default();
    if info.config.name != expected.name
        || info.state.messages != expected_messages
        || info.state.bytes != expected_bytes
        || info.state.first_sequence != expected_first
        || info.state.last_sequence != expected_last
    {
        bail!(
            "existing/restored stream {} does not match the archive postcondition",
            expected.name
        );
    }
    Ok(())
}

async fn prove_restore_postcondition(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    manifest: &hibernation::QueueArchiveManifest,
) -> anyhow::Result<hibernation::QueueRestorePostcondition> {
    let changes = lifecycle_materialization_changes(context, plan, resource).await?;
    if !changes.is_empty() {
        bail!(
            "restored queue materialization does not match the desired plan: {}",
            serde_json::to_string(&changes)?
        );
    }
    let primary = context.get_stream(&resource.primary.name).await?;
    let dlq = context.get_stream(&resource.dlq.name).await?;
    validate_restored_stream(&primary, &manifest.primary)?;
    validate_restored_stream(&dlq, &manifest.dlq)?;
    let consumer_present = match &resource.consumer {
        Some(consumer) => {
            let opened: Result<jetstream::consumer::PullConsumer, _> =
                primary.get_consumer(&consumer.durable_name).await;
            opened.is_ok()
        }
        None => true,
    };
    if !consumer_present {
        bail!("restored primary stream omitted its exact durable consumer");
    }
    Ok(hibernation::QueueRestorePostcondition {
        config_digest: lifecycle::desired_config_digest(plan, resource)?,
        primary_present: true,
        dlq_present: true,
        consumer_present,
        observed_at_ms: unix_ms(),
    })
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

fn validate_archive_manifest(
    manifest: &hibernation::QueueArchiveManifest,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    queue: &str,
    expected_operation_id: Option<&str>,
) -> anyhow::Result<()> {
    if manifest.schema_version != hibernation::QUEUE_ARCHIVE_SCHEMA_VERSION
        || manifest.logical_queue != queue
        || manifest.physical_queue != resource.primary.name
        || manifest.deployment_generation != plan.deployment_generation
        || manifest.namespace_digest != plan.namespace_digest
        || manifest.config_digest != lifecycle::desired_config_digest(plan, resource)?
        || manifest.lifecycle_generation == 0
        || manifest.operation_id.is_empty()
        || expected_operation_id.is_some_and(|expected| manifest.operation_id != expected)
        || manifest.primary.name != resource.primary.name
        || manifest.dlq.name != resource.dlq.name
    {
        bail!("archive manifest does not exactly match the selected queue plan");
    }
    validate_archive_stream_shape(&manifest.primary)?;
    validate_archive_stream_shape(&manifest.dlq)?;
    Ok(())
}

fn validate_archive_stream_shape(stream: &hibernation::QueueArchiveStream) -> anyhow::Result<()> {
    if stream.name.is_empty()
        || stream.bytes == 0
        || stream.sha256.len() != 64
        || stream.chunks.is_empty()
        || stream
            .chunks
            .iter()
            .any(|chunk| chunk.bytes == 0 || chunk.sha256.len() != 64 || chunk.key.is_empty())
    {
        bail!("archive stream descriptor is incomplete");
    }
    let described_bytes = stream
        .chunks
        .iter()
        .try_fold(0_u64, |sum, chunk| sum.checked_add(chunk.bytes))
        .context("archive stream byte count overflowed")?;
    if described_bytes != stream.bytes {
        bail!("archive stream descriptor byte total does not match its chunks");
    }
    Ok(())
}

async fn validate_archive_stream_objects(
    archive: &archive::QueueArchiveStore,
    stream: &hibernation::QueueArchiveStream,
) -> anyhow::Result<()> {
    let mut hasher = Sha256::new();
    let mut bytes = 0_u64;
    for chunk in &stream.chunks {
        let body = archive
            .get_verified(&hibernation::QueueArchiveObjectPointer {
                key: chunk.key.clone(),
                bytes: chunk.bytes,
                sha256: chunk.sha256.clone(),
            })
            .await?;
        hasher.update(&body);
        bytes = bytes.saturating_add(body.len() as u64);
    }
    if bytes != stream.bytes || finish_sha256(hasher) != stream.sha256 {
        bail!("snapshot {} failed size or SHA-256 validation", stream.name);
    }
    Ok(())
}

async fn load_archive_stream_descriptor(
    archive: &archive::QueueArchiveStore,
    pointer: &hibernation::QueueArchiveObjectPointer,
) -> anyhow::Result<hibernation::QueueArchiveStream> {
    let bytes = archive.get_verified(pointer).await?;
    let stream: hibernation::QueueArchiveStream =
        serde_json::from_slice(&bytes).context("decode archive stream descriptor")?;
    validate_archive_stream_shape(&stream)?;
    Ok(stream)
}

async fn load_and_validate_archive(
    archive: &archive::QueueArchiveStore,
    manifest_sha256: &str,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    queue: &str,
    expected_operation_id: Option<&str>,
) -> anyhow::Result<hibernation::QueueArchiveManifest> {
    let bytes = archive.read_manifest(manifest_sha256).await?;
    let manifest: hibernation::QueueArchiveManifest =
        serde_json::from_slice(&bytes).context("decode queue archive manifest")?;
    validate_archive_manifest(&manifest, plan, resource, queue, expected_operation_id)?;
    validate_archive_stream_objects(archive, &manifest.primary).await?;
    validate_archive_stream_objects(archive, &manifest.dlq).await?;
    Ok(manifest)
}

/// Whether archive validation failed before bytes could be judged.
///
/// Missing objects, digest mismatches, malformed JSON, and plan mismatches are
/// deterministic unsafe-archive evidence. I/O and object-store errors are
/// dependency failures and must not permanently convert a valid hibernated
/// queue into `repair_required`.
fn archive_validation_dependency_failed(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.downcast_ref::<std::io::Error>().is_some()
            || cause.downcast_ref::<object_store::Error>().is_some()
    })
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
        let opened: Result<jetstream::consumer::PullConsumer, _> =
            primary.get_consumer(&expected.durable_name).await;
        match opened {
            Ok(consumer) => {
                let info = consumer.cached_info();
                serde_json::json!({
                    "durable_name": expected.durable_name,
                    "present": true,
                    "pending": info.num_pending,
                    "ack_pending": info.num_ack_pending,
                    "redelivered": info.num_redelivered,
                    "waiting": info.num_waiting,
                    "cluster": cluster_json(info.cluster.as_ref()),
                })
            }
            Err(error) => serde_json::json!({
                "durable_name": expected.durable_name,
                "present": false,
                "pending": 0,
                "ack_pending": 0,
                "redelivered": 0,
                "waiting": 0,
                "error": error.to_string(),
                "cluster": {"leader": null, "replicas": []},
            }),
        }
    } else {
        serde_json::Value::Null
    };
    let pause = pause_state(&primary_info.config.metadata);
    let resource_generation = primary_info
        .config
        .metadata
        .get(DEPLOYMENT_GENERATION_METADATA)
        .cloned();
    let consumer_revision = primary_info
        .config
        .metadata
        .get(CONSUMER_REVISION_METADATA)
        .or_else(|| {
            primary_info
                .config
                .metadata
                .get(LEGACY_CONSUMER_GENERATION_METADATA)
        })
        .cloned();
    let mut description = serde_json::json!({
        "logical_queue": resource.logical_queue,
        "deployment_generation": plan.deployment_generation,
        "resource_generation": resource_generation,
        "consumer_revision": consumer_revision,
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
    description["distributed_control"] =
        distributed_control_description(context, plan, resource).await;
    let minute = unix_ms() / 60_000;
    let digest = digest(&format!(
        "{}:{}:{:?}:{:?}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
        plan.deployment_generation,
        resource.logical_queue,
        resource_generation,
        consumer_revision,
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

async fn distributed_control_description(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> serde_json::Value {
    let store = match open_admin_store_existing(context, plan).await {
        Ok(store) => store,
        Err(error) => {
            return serde_json::json!({
                "available": false,
                "mode": plan.control_mode,
                "error": error.to_string(),
            });
        }
    };
    let current = match read_stored_control(&store, plan, resource).await {
        Ok(current) => current,
        Err(error) => {
            return serde_json::json!({
                "available": false,
                "mode": plan.control_mode,
                "error": error.to_string(),
            });
        }
    };
    let prefix = format!("operation.{}.", resource.primary.name);
    let mut latest = None::<control::QueueControlOperation>;
    if let Ok(mut keys) = store.keys().await {
        while let Some(Ok(key)) = keys.next().await {
            if !key.starts_with(&prefix) {
                continue;
            }
            let Ok(Some(entry)) = store.entry(&key).await else {
                continue;
            };
            let Ok(operation) =
                serde_json::from_slice::<control::QueueControlOperation>(&entry.value)
            else {
                continue;
            };
            if latest
                .as_ref()
                .is_none_or(|existing| operation.updated_at_ms > existing.updated_at_ms)
            {
                latest = Some(operation);
            }
        }
    }
    serde_json::json!({
        "available": true,
        "mode": plan.control_mode,
        "authority_enabled": current.record.authority_enabled,
        "compatibility_projection": current.record.compatibility_projection,
        "epoch": current.record.control_epoch,
        "committed_revision": current.revision,
        "digest": current.record.payload_digest,
        "operation_id": current.record.operation_id,
        "desired": current.record.desired,
        "frozen_participants": current.record.participants,
        "latest_operation": latest,
    })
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

async fn hibernation_pause_state(
    context: &jetstream::Context,
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> anyhow::Result<QueuePauseState> {
    if plan.control_mode != QueueControlMode::Authoritative {
        return current_pause(context, resource).await;
    }
    let current = read_stored_control(store, plan, resource).await?;
    if !current.record.authority_enabled {
        bail!("archive/delete requires activated authoritative queue control");
    }
    let (operation, _) = load_operation(store, resource, &current.record.operation_id).await?;
    if operation.state != control::QueueControlOperationState::Complete
        || !operation_control_is_exact(&current, &operation)
    {
        bail!(
            "archive/delete requires a completed authoritative fleet pause barrier for the committed tuple"
        );
    }
    Ok(QueuePauseState {
        ingress: current.record.desired.ingress_paused,
        delivery: current.record.desired.delivery_paused,
    })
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
    for (scanned, sequence) in (info.state.first_sequence..=info.state.last_sequence).enumerate() {
        if entries.len() >= limit || scanned >= 100_000 {
            break;
        }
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

fn normalized_file_label(path: &Path) -> anyhow::Result<String> {
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    Ok(path.display().to_string())
}

fn write_immutable_backup(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(mut file) => {
            file.write_all(bytes)?;
            file.sync_all()?;
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let existing = std::fs::read(path)
                .with_context(|| format!("read existing backup {}", path.display()))?;
            if existing == bytes {
                Ok(())
            } else {
                bail!("immutable backup {} already differs", path.display())
            }
        }
        Err(error) => Err(error).with_context(|| format!("create backup {}", path.display())),
    }
}

async fn verify_destructive_lifecycle_guard(
    store: &jetstream::kv::Store,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
    acquired: &AcquiredHibernationOperation,
) -> anyhow::Result<()> {
    let (revision, current) = load_valid_lifecycle_for_controller(store, plan, resource).await?;
    let lease = current
        .operation_lease
        .as_ref()
        .context("destructive lifecycle lease disappeared")?;
    if current.state != lifecycle::QueueLifecycleState::Archiving
        || revision != acquired.lifecycle_revision
        || current.generation
            != acquired
                .operation
                .claimed_lifecycle_generation
                .unwrap_or_default()
        || current.config_digest != acquired.operation.config_digest
        || current.payload_digest != acquired.lifecycle.payload_digest
        || lease.operation_id != acquired.operation.operation_id
        || lease.expires_at_ms <= unix_ms()
    {
        bail!("lifecycle generation or operation lease changed before destructive work");
    }
    Ok(())
}

async fn prove_consumer_absent(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
) -> anyhow::Result<()> {
    let Some(expected) = &resource.consumer else {
        return Ok(());
    };
    let Ok(primary) = context.get_stream(&resource.primary.name).await else {
        return Ok(());
    };
    let opened: Result<jetstream::consumer::PullConsumer, _> =
        primary.get_consumer(&expected.durable_name).await;
    if opened.is_ok() {
        bail!("consumer deletion postcondition failed");
    }
    Ok(())
}

async fn prove_delete_postcondition(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
    disposition: hibernation::QueueDlqDisposition,
) -> anyhow::Result<hibernation::QueueDeletePostcondition> {
    let primary_absent = context.get_stream(&resource.primary.name).await.is_err();
    prove_consumer_absent(context, resource).await?;
    let dlq = context.get_stream(&resource.dlq.name).await;
    let dlq_absent = dlq.is_err();
    let mut remaining_resources = Vec::new();
    match disposition {
        hibernation::QueueDlqDisposition::Delete if !dlq_absent => {
            bail!("DLQ deletion postcondition failed")
        }
        hibernation::QueueDlqDisposition::Retain => {
            let dlq = dlq.context("retained DLQ disappeared during deletion")?;
            if !stream_config_mismatches(&dlq.cached_info().config, &stream_config(&resource.dlq)?)
                .is_empty()
            {
                bail!("retained DLQ no longer matches the selected queue plan");
            }
            remaining_resources.push(resource.dlq.name.clone());
        }
        hibernation::QueueDlqDisposition::Delete => {}
    }
    if !primary_absent {
        bail!("primary stream deletion postcondition failed");
    }
    Ok(hibernation::QueueDeletePostcondition {
        consumer_absent: true,
        primary_absent,
        dlq_absent,
        remaining_resources,
        observed_at_ms: unix_ms(),
    })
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
    let operation_timeout = hibernation_operation_timeout(args)?;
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
            "--operation-timeout-seconds",
        ],
        &["--development", "--execute", "--allow-data-loss"],
    )?;
    if production && std::env::var_os("CELLD_QUEUE_TEST_FAIL_AFTER_HIBERNATION_PHASE").is_some() {
        bail!("queue hibernation failpoints are available only with --development");
    }
    let context = admin_context(production).await?;
    let admin_store = open_admin_store(&context, &plan).await?;
    let repository = nats_lifecycle::NatsQueueLifecycleStore::new(&admin_store);
    let (_, initial_lifecycle) =
        load_valid_lifecycle_for_controller(&admin_store, &plan, resource).await?;
    let pointer = initial_lifecycle
        .archive
        .as_ref()
        .context("delete requires a verified lifecycle archive; run archive first")?;
    let archive_config = archive::ArchiveConfig::from_env();
    let archive =
        archive::QueueArchiveStore::open_manifest(&archive_config, &pointer.manifest_uri).await?;
    let manifest = load_and_validate_archive(
        &archive,
        &pointer.manifest_sha256,
        &plan,
        resource,
        queue,
        None,
    )
    .await?;
    if manifest.lifecycle_generation != pointer.generation {
        bail!("archive manifest lifecycle generation does not match its durable pointer");
    }
    let existing = hibernation::load_current_operation(
        &repository,
        &plan.namespace_digest,
        &resource.logical_queue,
        &resource.primary.name,
    )
    .await?;
    let resumable_delete = execute
        && existing.as_ref().is_some_and(|stored| {
            stored.operation.kind == hibernation::QueueHibernationOperationKind::Delete
        });

    let mut token = None::<String>;
    let mut messages = manifest.primary.state["messages"]
        .as_u64()
        .unwrap_or_default();
    let mut dlq_messages = manifest.dlq.state["messages"].as_u64().unwrap_or_default();
    if !resumable_delete {
        let description = describe_resource(&context, &plan, resource).await?;
        token = Some(
            description["confirmation_token"]
                .as_str()
                .context("describe omitted confirmation token")?
                .to_string(),
        );
        let pause = hibernation_pause_state(&context, &admin_store, &plan, resource).await?;
        if !pause.ingress {
            bail!("queue ingress must be paused before deletion");
        }
        messages = description["primary"]["messages"]
            .as_u64()
            .unwrap_or_default();
        dlq_messages = description["dlq"]["messages"].as_u64().unwrap_or_default();
        if messages > 0 && !allow_data_loss {
            bail!("queue primary has {messages} messages; drain it or pass --allow-data-loss");
        }
        if dlq == "delete" && dlq_messages > 0 && backup.is_none() {
            bail!("non-empty DLQ deletion requires --backup FILE");
        }
    }
    if !execute {
        println!(
            "{}",
            serde_json::json!({
                "dry_run": true,
                "queue": queue,
                "generation": plan.deployment_generation,
                "confirmation_token": token,
                "manifest_uri": pointer.manifest_uri,
                "manifest_sha256": pointer.manifest_sha256,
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
    if !resumable_delete && confirmation != token.as_deref() {
        bail!("--confirm token is missing or stale; run describe again");
    }
    if !resumable_delete {
        if let Some(path) = backup {
            let entries = read_dlq_entries(&context, resource, 1000, None, None).await?;
            if entries.len() as u64 != dlq_messages {
                bail!("DLQ backup is bounded to 1000 entries; export it in pages before deletion");
            }
            let bytes = serde_json::to_vec_pretty(&entries)?;
            write_immutable_backup(path, &bytes)?;
        }
    }

    let disposition = if dlq == "delete" {
        hibernation::QueueDlqDisposition::Delete
    } else {
        hibernation::QueueDlqDisposition::Retain
    };
    let backup_uri = backup.map(normalized_file_label).transpose()?;
    let confirmation_digest = if let Some(stored) = existing.as_ref().filter(|stored| {
        stored.operation.kind == hibernation::QueueHibernationOperationKind::Delete
    }) {
        stored.operation.confirmation_digest.clone()
    } else {
        Some(hibernation::digest_bytes(
            confirmation
                .context("delete confirmation token is required")?
                .as_bytes(),
        ))
    };
    let owner = hibernation_operation_owner(hibernation::QueueHibernationOperationKind::Delete);
    let mut acquired = acquire_hibernation_operation(
        &admin_store,
        &plan,
        resource,
        hibernation::QueueHibernationOperationKind::Delete,
        &pointer.manifest_uri,
        Some(&pointer.manifest_sha256),
        Some(disposition),
        Some(allow_data_loss),
        confirmation_digest.as_deref(),
        backup_uri.as_deref(),
        &owner,
        operation_timeout,
    )
    .await?;
    if acquired.operation.phase == hibernation::QueueHibernationPhase::Complete {
        if !hibernation_lifecycle_commit_applied(&acquired.lifecycle, &acquired.operation) {
            bail!("completed delete operation violated its hibernated lifecycle postcondition");
        }
        let postcondition = acquired
            .operation
            .delete_postcondition
            .as_ref()
            .expect("completed delete has a postcondition");
        println!(
            "{}",
            serde_json::json!({
                "deleted": true,
                "resumed": true,
                "queue": queue,
                "operation_id": acquired.operation.operation_id,
                "generation": plan.deployment_generation,
                "dlq_disposition": disposition.label(),
                "backup": backup_uri,
                "remaining_resources": postcondition.remaining_resources,
            })
        );
        return Ok(());
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::Planned {
        let lease = acquired
            .operation
            .lease
            .as_ref()
            .expect("planned delete has a lease");
        let successor = acquired.lifecycle.begin_deleting(
            acquired.operation.operation_id.clone(),
            lease.owner.clone(),
            unix_ms(),
            lease.expires_at_ms,
        )?;
        acquired.lifecycle_revision = nats_lifecycle::cas_lifecycle_successor(
            &admin_store,
            &plan,
            resource,
            lifecycle::QueueLifecycleCasGuard {
                revision: acquired.lifecycle_revision,
                generation: acquired.lifecycle.generation,
                payload_digest: &acquired.lifecycle.payload_digest,
            },
            &successor,
        )
        .await?;
        acquired.lifecycle = successor;
        let operation = acquired.operation.claim_lifecycle(
            acquired.lifecycle_revision,
            acquired.lifecycle.generation,
            unix_ms(),
        )?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::LifecycleClaimed)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::LifecycleClaimed {
        verify_destructive_lifecycle_guard(&admin_store, &plan, resource, &acquired).await?;
        if let Ok(primary) = context.get_stream(&resource.primary.name).await {
            if let Some(consumer) = &resource.consumer {
                let opened: Result<jetstream::consumer::PullConsumer, _> =
                    primary.get_consumer(&consumer.durable_name).await;
                if opened.is_ok() {
                    primary.delete_consumer(&consumer.durable_name).await?;
                }
            }
        }
        prove_consumer_absent(&context, resource).await?;
        let operation = acquired.operation.advance(
            hibernation::QueueHibernationPhase::ConsumerDeleted,
            unix_ms(),
        )?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::ConsumerDeleted)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::ConsumerDeleted {
        verify_destructive_lifecycle_guard(&admin_store, &plan, resource, &acquired).await?;
        if context.get_stream(&resource.primary.name).await.is_ok() {
            context.delete_stream(&resource.primary.name).await?;
        }
        if context.get_stream(&resource.primary.name).await.is_ok() {
            bail!("primary stream deletion postcondition failed");
        }
        let operation = acquired.operation.advance(
            hibernation::QueueHibernationPhase::PrimaryDeleted,
            unix_ms(),
        )?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::PrimaryDeleted)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::PrimaryDeleted {
        verify_destructive_lifecycle_guard(&admin_store, &plan, resource, &acquired).await?;
        if disposition == hibernation::QueueDlqDisposition::Delete
            && context.get_stream(&resource.dlq.name).await.is_ok()
        {
            context.delete_stream(&resource.dlq.name).await?;
        }
        let operation = acquired
            .operation
            .advance(hibernation::QueueHibernationPhase::DlqDisposed, unix_ms())?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::DlqDisposed)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::DlqDisposed {
        let postcondition = match prove_delete_postcondition(&context, resource, disposition).await
        {
            Ok(postcondition) => postcondition,
            Err(error) => {
                seal_hibernation_repair(
                    &admin_store,
                    &plan,
                    resource,
                    &mut acquired,
                    "delete_postcondition_failed",
                )
                .await?;
                return Err(error.context("delete postcondition failed; lifecycle requires repair"));
            }
        };
        let operation = acquired
            .operation
            .record_delete_postcondition(postcondition, unix_ms())?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::DeleteVerified)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::DeleteVerified {
        if !hibernation_lifecycle_commit_applied(&acquired.lifecycle, &acquired.operation) {
            let successor = acquired
                .lifecycle
                .complete_hibernated(&acquired.operation.operation_id, unix_ms())?;
            acquired.lifecycle_revision = nats_lifecycle::cas_lifecycle_successor(
                &admin_store,
                &plan,
                resource,
                lifecycle::QueueLifecycleCasGuard {
                    revision: acquired.lifecycle_revision,
                    generation: acquired.lifecycle.generation,
                    payload_digest: &acquired.lifecycle.payload_digest,
                },
                &successor,
            )
            .await?;
            acquired.lifecycle = successor;
            run_admin_test_failpoint("delete_after_lifecycle_commit", !production).await?;
        }
        let operation = acquired.operation.advance(
            hibernation::QueueHibernationPhase::LifecycleCommitted,
            unix_ms(),
        )?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::LifecycleCommitted)?;
    }

    if acquired.operation.phase == hibernation::QueueHibernationPhase::LifecycleCommitted {
        let operation = acquired
            .operation
            .advance(hibernation::QueueHibernationPhase::Complete, unix_ms())?;
        persist_hibernation_operation(&admin_store, &mut acquired, operation).await?;
        hibernation::seal_completed_operation(&repository, &acquired.operation).await?;
        fail_after_hibernation_phase(hibernation::QueueHibernationPhase::Complete)?;
    }
    let postcondition = acquired
        .operation
        .delete_postcondition
        .as_ref()
        .expect("completed delete has a postcondition");
    record_admin_event(
        &context,
        &plan,
        "queue_deleted",
        serde_json::json!({
            "queue": queue,
            "operation_id": acquired.operation.operation_id,
            "manifest_uri": pointer.manifest_uri,
            "manifest_sha256": pointer.manifest_sha256,
            "dlq_disposition": disposition.label(),
            "data_loss_override": allow_data_loss,
            "confirmation_digest": confirmation_digest,
            "remaining_resources": postcondition.remaining_resources,
        }),
    )
    .await?;
    println!(
        "{}",
        serde_json::json!({
            "deleted": true,
            "queue": queue,
            "operation_id": acquired.operation.operation_id,
            "generation": plan.deployment_generation,
            "dlq_disposition": disposition.label(),
            "backup": backup_uri,
            "remaining_resources": postcondition.remaining_resources,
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
    let from_revision = optional_value(args, "--from-revision")?
        .or(optional_value(args, "--from-generation")?)
        .context("queue handoff requires --from-revision")?;
    let to_revision = optional_value(args, "--to-revision")?
        .or(optional_value(args, "--to-generation")?)
        .context("queue handoff requires --to-revision")?;
    validate_generation(from_revision)?;
    validate_generation(to_revision)?;
    if from_revision == to_revision {
        bail!("handoff revisions must differ");
    }
    let production = !has_flag(args, "--development");
    let timeout = operation_timeout(args, 300)?;
    let compatibility_immediate = has_flag(args, "--compatibility-immediate");
    reject_unknown(
        args,
        &[
            "--plan",
            "--queue",
            "--from-revision",
            "--to-revision",
            "--from-generation",
            "--to-generation",
            "--timeout-seconds",
        ],
        &["--development", "--compatibility-immediate"],
    )?;
    let context = admin_context(production).await?;
    if plan.control_mode == QueueControlMode::Authoritative && !compatibility_immediate {
        let store = open_admin_store(&context, &plan).await?;
        let current = read_stored_control(&store, &plan, resource).await?;
        if !current.record.authority_enabled {
            bail!("consumer handoff requires activated KV queue authority");
        }
        let current_revision = current
            .record
            .desired
            .active_consumer_revision
            .as_deref()
            .context("authoritative control has no active consumer revision")?;
        let mut operations = Vec::new();
        let ingress_paused = current.record.desired.ingress_paused;
        let mut phase_revision = current_revision.to_string();
        let mut delivery_paused = current.record.desired.delivery_paused;

        if phase_revision == from_revision && !delivery_paused {
            let operation = coordinate_control_epoch(
                &context,
                &plan,
                resource,
                ControlEpochRequest {
                    kind: control::QueueControlOperationKind::HandoffPauseOld,
                    desired: control::QueueDesiredState {
                        ingress_paused,
                        delivery_paused: true,
                        active_consumer_revision: Some(from_revision.to_string()),
                    },
                    authority_enabled: true,
                    timeout,
                    require_consumer_capability: false,
                    finalize_on_acks: true,
                    development: !production,
                    repair_of: None,
                    operation_id: None,
                },
            )
            .await?;
            let complete = operation.state == control::QueueControlOperationState::Complete;
            operations.push(operation);
            if !complete {
                println!(
                    "{}",
                    serde_json::json!({"queue": queue, "phases": operations})
                );
                bail!("handoff stopped after the committed R1 delivery-pause phase");
            }
            delivery_paused = true;
        }

        if phase_revision == from_revision && delivery_paused {
            let operation = coordinate_control_epoch(
                &context,
                &plan,
                resource,
                ControlEpochRequest {
                    kind: control::QueueControlOperationKind::HandoffInstallNew,
                    desired: control::QueueDesiredState {
                        ingress_paused,
                        delivery_paused: true,
                        active_consumer_revision: Some(to_revision.to_string()),
                    },
                    authority_enabled: true,
                    timeout,
                    require_consumer_capability: true,
                    finalize_on_acks: true,
                    development: !production,
                    repair_of: None,
                    operation_id: None,
                },
            )
            .await?;
            let complete = operation.state == control::QueueControlOperationState::Complete;
            operations.push(operation);
            if !complete {
                println!(
                    "{}",
                    serde_json::json!({"queue": queue, "phases": operations})
                );
                bail!("handoff stopped after committing R2 while delivery remains paused");
            }
            phase_revision = to_revision.to_string();
            delivery_paused = true;
        }

        if phase_revision == to_revision && delivery_paused {
            let operation = coordinate_control_epoch(
                &context,
                &plan,
                resource,
                ControlEpochRequest {
                    kind: control::QueueControlOperationKind::HandoffResumeNew,
                    desired: control::QueueDesiredState {
                        ingress_paused,
                        delivery_paused: false,
                        active_consumer_revision: Some(to_revision.to_string()),
                    },
                    authority_enabled: true,
                    timeout,
                    require_consumer_capability: true,
                    finalize_on_acks: true,
                    development: !production,
                    repair_of: None,
                    operation_id: None,
                },
            )
            .await?;
            let complete = operation.state == control::QueueControlOperationState::Complete;
            operations.push(operation);
            if !complete {
                println!(
                    "{}",
                    serde_json::json!({"queue": queue, "phases": operations})
                );
                bail!("handoff stopped after the committed R2 resume phase");
            }
            delivery_paused = false;
        }

        if phase_revision != to_revision || delivery_paused {
            bail!(
                "handoff cannot repair from active revision {:?} with delivery_paused={}; expected R1 active, R1 paused, or R2 paused",
                phase_revision,
                delivery_paused,
            );
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "queue": queue,
                "from_revision": from_revision,
                "to_revision": to_revision,
                "delivery_paused": false,
                "phases": operations,
                "terminal_state": "complete",
            }))?
        );
        return Ok(());
    }
    if production || !compatibility_immediate {
        bail!(
            "single-write metadata handoff is development compatibility only; use an authoritative plan or add --development --compatibility-immediate"
        );
    }
    let stream = context.get_stream(&resource.primary.name).await?;
    let metadata = &stream.cached_info().config.metadata;
    let current = metadata
        .get(CONSUMER_REVISION_METADATA)
        .or_else(|| metadata.get(LEGACY_CONSUMER_GENERATION_METADATA))
        .map(String::as_str)
        .unwrap_or(&plan.deployment_generation);
    if current != from_revision {
        bail!("consumer revision is {current:?}, not requested source {from_revision:?}");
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
    let deadline = tokio::time::Instant::now() + timeout;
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
    config.metadata.insert(
        CONSUMER_REVISION_METADATA.to_string(),
        to_revision.to_string(),
    );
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
            "from_revision": from_revision,
            "to_revision": to_revision,
        }),
    )
    .await?;
    println!(
        "{}",
        serde_json::json!({
            "queue": queue,
            "from_revision": from_revision,
            "to_revision": to_revision,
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
    let consumer_inputs = optional_path(args, "--consumers")?
        .map(read_json)
        .transpose()?
        .unwrap_or_else(Vec::<QueueConsumerPlanInput>::new);
    let consumers = consumer_inputs
        .iter()
        .map(|input| input.config.clone())
        .collect();
    let replicas = optional_value(args, "--replicas")?
        .map(|value| value.parse().context("parse --replicas"))
        .transpose()?
        .unwrap_or(3);
    let ack_wait_seconds = optional_value(args, "--ack-wait-seconds")?
        .map(|value| value.parse().context("parse --ack-wait-seconds"))
        .transpose()?
        .unwrap_or(60);
    let generation = optional_value(args, "--generation")?.map(str::to_string);
    let control_mode = match optional_value(args, "--control-mode")?.unwrap_or("legacy") {
        "legacy" => QueueControlMode::Legacy,
        "armed" => QueueControlMode::Armed,
        "authoritative" => QueueControlMode::Authoritative,
        value => bail!("--control-mode must be legacy, armed, or authoritative, not {value:?}"),
    };
    let compatibility_projection = !has_flag(args, "--kv-only");
    if !compatibility_projection && control_mode != QueueControlMode::Authoritative {
        bail!("--kv-only requires --control-mode authoritative");
    }
    reject_unknown(
        args,
        &[
            "--namespace",
            "--policies",
            "--consumers",
            "--replicas",
            "--ack-wait-seconds",
            "--generation",
            "--control-mode",
        ],
        &["--kv-only"],
    )?;
    let mut plan = build_resource_plan(
        namespace,
        policies,
        consumers,
        QueuePlanOptions {
            replicas,
            ack_wait_seconds,
        },
        generation,
    )?;
    plan.control_mode = control_mode;
    plan.compatibility_projection = compatibility_projection;
    let artifact_count = consumer_inputs
        .iter()
        .filter(|input| input.artifact_id.is_some())
        .count();
    if artifact_count != 0 && artifact_count != consumer_inputs.len() {
        bail!("queue plan consumer artifact_id must be supplied for every consumer or none");
    }
    if artifact_count != 0 {
        let registrations = consumer_inputs
            .into_iter()
            .map(|input| {
                QueueConsumerRegistration::new(
                    "queue-plan",
                    input.artifact_id.expect("artifact count checked"),
                    input.config,
                )
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        attach_consumer_revisions(&mut plan, &registrations)?;
    }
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
    let legacy_only = has_flag(args, "--legacy-only");
    let node = optional_value(args, "--node")?;
    let session = optional_value(args, "--session")?;
    if node.is_some() != session.is_some() {
        bail!("--node and --session must be supplied together");
    }
    reject_unknown(
        args,
        &["--plan", "--node", "--session"],
        &["--legacy-only", "--distributed-control-prototype"],
    )?;
    let distributed_control = !legacy_only || has_flag(args, "--distributed-control-prototype");
    let permissions = runtime_permissions(&plan, distributed_control, node.zip(session));
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "publish": {
                "allow": permissions.publish_allow,
                "deny": permissions.publish_deny,
            },
            "subscribe": {"allow": permissions.subscribe_allow},
        }))?
    );
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RuntimePermissions {
    publish_allow: BTreeSet<String>,
    publish_deny: BTreeSet<String>,
    subscribe_allow: BTreeSet<String>,
}

fn admin_bucket_name(plan: &QueueResourcePlan) -> String {
    queue_admin_bucket_name(plan)
}

fn runtime_permissions(
    plan: &QueueResourcePlan,
    distributed_control: bool,
    session_scope: Option<(&str, &str)>,
) -> RuntimePermissions {
    let mut publish = BTreeSet::from(["$JS.API.INFO".to_string()]);
    let mut deny = BTreeSet::from([
        "$JS.API.STREAM.CREATE.>".to_string(),
        "$JS.API.STREAM.UPDATE.>".to_string(),
        "$JS.API.STREAM.DELETE.>".to_string(),
        "$JS.API.CONSUMER.CREATE.>".to_string(),
        "$JS.API.CONSUMER.DELETE.>".to_string(),
    ]);
    let mut subscribe = BTreeSet::from(["_INBOX.>".to_string()]);
    let admin_bucket = admin_bucket_name(plan);
    let admin_stream = format!("KV_{admin_bucket}");
    if distributed_control {
        publish.insert(format!("$JS.API.STREAM.INFO.{admin_stream}"));
        deny.insert(format!("$KV.{admin_bucket}.control.>"));
        deny.insert(format!("$KV.{admin_bucket}.lifecycle.>"));
        deny.insert(format!("$KV.{admin_bucket}.operation.>"));
        deny.insert(format!("$KV.{admin_bucket}.audit.>"));
        deny.insert(format!("$KV.{admin_bucket}.reconcile"));
        deny.insert(format!("$KV.{admin_bucket}.applied"));
    }
    for resource in &plan.resources {
        publish.insert(resource.primary.subject.clone());
        publish.insert(resource.dlq.subject.clone());
        // A hint cannot mutate lifecycle state and is no more authoritative
        // than the exact queue publish already allowed here. Keeping the exact
        // subject available before opt-in permits a zero-downtime policy flip.
        publish.insert(lifecycle::activation_hint_subject(plan, resource));
        publish.insert(format!("$JS.API.STREAM.INFO.{}", resource.primary.name));
        publish.insert(format!("$JS.API.STREAM.INFO.{}", resource.dlq.name));
        if distributed_control {
            let control_subject = format!("$KV.{admin_bucket}.control.{}", resource.primary.name);
            publish.insert(format!(
                "$JS.API.DIRECT.GET.{admin_stream}.{control_subject}"
            ));
            let lifecycle_subject = format!(
                "$KV.{admin_bucket}.{}",
                lifecycle::lifecycle_key(&resource.primary.name)
            );
            publish.insert(format!(
                "$JS.API.DIRECT.GET.{admin_stream}.{lifecycle_subject}"
            ));
            let lifecycle_operation_subject = format!(
                "$KV.{admin_bucket}.{}",
                hibernation::current_operation_key(&resource.primary.name)
            );
            publish.insert(format!(
                "$JS.API.DIRECT.GET.{admin_stream}.{lifecycle_operation_subject}"
            ));
            let suffix = match session_scope {
                Some((node, session)) => format!(
                    "{}.{}",
                    &control::record_digest(node.as_bytes())[..24],
                    &control::record_digest(session.as_bytes())[..24],
                ),
                None => ">".to_string(),
            };
            let ack_subject = format!(
                "$KV.{admin_bucket}.ack.{}.{}",
                resource.primary.name, suffix
            );
            let member_subject = format!(
                "$KV.{admin_bucket}.member.{}.{}",
                resource.primary.name, suffix
            );
            publish.insert(format!("$JS.API.DIRECT.GET.{admin_stream}.{ack_subject}"));
            publish.insert(format!(
                "$JS.API.DIRECT.GET.{admin_stream}.{member_subject}"
            ));
            publish.insert(ack_subject);
            publish.insert(member_subject);
            subscribe.insert(control_subject);
        }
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
    RuntimePermissions {
        publish_allow: publish,
        publish_deny: deny,
        subscribe_allow: subscribe,
    }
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
        changes.extend(resource_changes(context, resource).await?);
    }
    Ok(changes)
}

async fn resource_changes(
    context: &jetstream::Context,
    resource: &QueuePlannedResource,
) -> anyhow::Result<Vec<PlanChange>> {
    let mut changes = stream_changes(context, &resource.primary).await?;
    changes.extend(stream_changes(context, &resource.dlq).await?);
    if let Some(expected) = &resource.consumer {
        changes.extend(consumer_changes(context, &resource.primary.name, expected).await?);
    }
    Ok(changes)
}

async fn lifecycle_materialization_changes(
    context: &jetstream::Context,
    plan: &QueueResourcePlan,
    resource: &QueuePlannedResource,
) -> anyhow::Result<Vec<PlanChange>> {
    let mut changes = resource_changes(context, resource).await?;
    for stream_plan in [&resource.primary, &resource.dlq] {
        let stream = match context.get_stream(&stream_plan.name).await {
            Ok(stream) => stream,
            Err(_) => continue,
        };
        let actual = stream
            .cached_info()
            .config
            .metadata
            .get(DEPLOYMENT_GENERATION_METADATA)
            .cloned();
        if actual.as_deref() != Some(plan.deployment_generation.as_str()) {
            changes.push(PlanChange {
                resource: stream_plan.name.clone(),
                field: format!("metadata.{DEPLOYMENT_GENERATION_METADATA}"),
                class: ChangeClass::SafeInPlace,
                expected: serde_json::json!(plan.deployment_generation),
                actual: serde_json::json!(actual),
            });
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
    let control_store = if !plan.compatibility_projection {
        // Validate that activated KV authority exists before removing the
        // final metadata projection in this separate compatibility step.
        Some(reconcile_initial_control_records(context, plan).await?)
    } else {
        None
    };
    for resource in &plan.resources {
        reconcile_resource(
            context,
            resource,
            &plan.deployment_generation,
            plan.compatibility_projection,
        )
        .await?;
        if let Some(consumer) = &resource.consumer {
            let stream = context.get_stream(&resource.primary.name).await?;
            stream.create_consumer(consumer_config(consumer)?).await?;
        }
    }
    let store = match control_store {
        Some(store) => store,
        None => reconcile_initial_control_records(context, plan).await?,
    };
    // Move the durable desired digest only after every live resource accepted
    // the plan. A failed stream or consumer reconcile cannot make the catalog
    // claim a configuration that is not materialized.
    reconcile_initial_lifecycle_records(&store, plan).await?;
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
    reconcile_admin_store(context, plan).await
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
    if !plan.compatibility_projection && plan.control_mode != QueueControlMode::Authoritative {
        bail!("KV-only queue control requires an authoritative control plan");
    }
    for resource in &plan.resources {
        if resource.logical_queue != resource.policy.queue {
            bail!("queue resource plan logical name and policy disagree");
        }
        resource.policy.lifecycle.validate().with_context(|| {
            format!(
                "queue resource plan lifecycle policy for {:?} is invalid",
                resource.logical_queue
            )
        })?;
        if let Some(revision) = resource
            .consumer
            .as_ref()
            .and_then(|consumer| consumer.consumer_revision.as_deref())
        {
            validate_generation(revision)?;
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

/// Deterministic development-only seams for executable distributed-control
/// evidence. Multiple stages can be configured with `;`, which lets a harness
/// stop independent coordinator processes at different durable boundaries.
async fn run_admin_test_failpoint(stage: &str, development: bool) -> anyhow::Result<()> {
    let Ok(configured) = std::env::var("CELLD_QUEUE_ADMIN_TEST_FAILPOINT") else {
        return Ok(());
    };
    if !development {
        bail!("CELLD_QUEUE_ADMIN_TEST_FAILPOINT is unavailable in production mode");
    }
    for spec in configured.split(';').filter(|spec| !spec.is_empty()) {
        let Some((target, action)) = spec.rsplit_once(':') else {
            bail!("CELLD_QUEUE_ADMIN_TEST_FAILPOINT must be STAGE:return|panic|wait-file=PATH");
        };
        if target != stage {
            continue;
        }
        match action {
            "return" => bail!("queue admin test failpoint returned at {stage}"),
            "panic" => panic!("queue admin test failpoint: {stage}"),
            action if action.starts_with("wait-file=") => {
                let release =
                    PathBuf::from(action.strip_prefix("wait-file=").expect("prefix checked"));
                if release.as_os_str().is_empty() {
                    bail!("queue admin test failpoint wait-file path must not be empty");
                }
                let mut entered = release.as_os_str().to_os_string();
                entered.push(".entered");
                std::fs::write(PathBuf::from(entered), b"entered\n")
                    .context("write queue admin failpoint entered marker")?;
                while !release.exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            _ => bail!(
                "CELLD_QUEUE_ADMIN_TEST_FAILPOINT action must be return, panic, or wait-file=PATH"
            ),
        }
        return Ok(());
    }
    Ok(())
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
           celld queues plan --namespace NAME --policies FILE [--consumers FILE] [--control-mode legacy|armed|authoritative] [--kv-only]\n\
           celld queues diff --plan FILE [--development]\n\
           celld queues reconcile --plan FILE [--allow-drain] [--development]\n\
           celld queues permissions --plan FILE [--node NODE --session SESSION] [--legacy-only]\n\
           celld queues list --plan FILE [--json] [--development]\n\
           celld queues describe --plan FILE --queue NAME [--development]\n\
           celld queues lifecycle-describe --plan FILE --queue NAME [--development]\n\
           celld queues lifecycle-repair --plan FILE --queue NAME --expected-revision N --expected-generation N --expected-config-digest SHA256 --confirm-repair-required [--development]\n\
           celld queues lifecycle-controller --plan FILE [--poll-seconds N] [--timeout-seconds N] [--once] [--always-active] [--development]\n\
           celld queues control-activate|control-deactivate --plan FILE --queue NAME [--timeout-seconds N]\n\
           celld queues pause|resume --plan FILE --queue NAME [--ingress-only|--delivery-only] [--timeout-seconds N]\n\
           celld queues drain --plan FILE --queue NAME [--timeout-seconds N]\n\
           celld queues operation-resume --plan FILE --queue NAME --operation-id ID\n\
           celld queues repair --plan FILE --queue NAME --operation-id ID [--timeout-seconds N]\n\
           celld queues dlq-list --plan FILE --queue NAME [FILTERS]\n\
           celld queues dlq-replay --plan FILE --queue NAME --source-message-id ID [--execute]\n\
           celld queues handoff --plan FILE --queue NAME --from-revision R --to-revision R\n\
           celld queues archive --plan FILE --queue NAME --output DIR [--execute]\n\
           celld queues restore --plan FILE --queue NAME --archive DIR [--execute]\n\
           celld queues delete --plan FILE --queue NAME --dlq retain|delete [--execute]"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn activation_hint(
        plan: &QueueResourcePlan,
        resource: &QueuePlannedResource,
        kind: lifecycle::QueueActivationHintKind,
        observed_generation: Option<u64>,
        durable_messages: u64,
        published_at_ms: u64,
    ) -> lifecycle::QueueActivationHint {
        lifecycle::QueueActivationHint {
            schema_version: 1,
            kind,
            namespace_digest: plan.namespace_digest.clone(),
            logical_queue: resource.logical_queue.clone(),
            physical_queue: resource.primary.name.clone(),
            observed_generation,
            durable_messages,
            published_at_ms,
        }
    }

    fn test_plan() -> QueueResourcePlan {
        let mut plan = build_resource_plan(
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
        let registration = QueueConsumerRegistration::new(
            "worker",
            "artifact-a",
            QueueConsumerConfig {
                queue: "jobs".to_string(),
                max_batch_size: 10,
                max_batch_timeout: 5,
                max_retries: 3,
            },
        )
        .unwrap();
        attach_consumer_revisions(&mut plan, &[registration]).unwrap();
        plan
    }

    #[test]
    fn runtime_permissions_observe_and_ack_control_without_management() {
        let plan = test_plan();
        validate_plan(&plan).unwrap();
        let permissions = runtime_permissions(&plan, true, None);
        let current_permissions = runtime_permissions(&plan, false, None);
        let resource = &plan.resources[0];
        let bucket = admin_bucket_name(&plan);
        let stream = format!("KV_{bucket}");
        let control = format!("$KV.{bucket}.control.{}", resource.primary.name);
        let lifecycle = format!(
            "$KV.{bucket}.{}",
            lifecycle::lifecycle_key(&resource.primary.name)
        );
        let lifecycle_operation = format!(
            "$KV.{bucket}.{}",
            hibernation::current_operation_key(&resource.primary.name)
        );

        assert!(permissions.subscribe_allow.contains(&control));
        assert!(permissions
            .publish_allow
            .contains(&format!("$JS.API.DIRECT.GET.{stream}.{control}")));
        assert!(permissions
            .publish_allow
            .contains(&format!("$JS.API.DIRECT.GET.{stream}.{lifecycle}")));
        assert!(permissions.publish_allow.contains(&format!(
            "$JS.API.DIRECT.GET.{stream}.{lifecycle_operation}"
        )));
        assert!(permissions
            .publish_allow
            .contains(&format!("$KV.{bucket}.ack.{}.>", resource.primary.name)));
        assert!(permissions
            .publish_allow
            .contains(&format!("$KV.{bucket}.member.{}.>", resource.primary.name)));
        assert!(permissions.publish_allow.contains(&format!(
            "$JS.API.DIRECT.GET.{stream}.$KV.{bucket}.ack.{}.>",
            resource.primary.name
        )));
        assert!(permissions.publish_allow.contains(&format!(
            "$JS.API.DIRECT.GET.{stream}.$KV.{bucket}.member.{}.>",
            resource.primary.name
        )));

        assert!(permissions
            .publish_deny
            .contains(&format!("$KV.{bucket}.control.>")));
        assert!(!current_permissions.subscribe_allow.contains(&control));
        assert!(!current_permissions
            .publish_allow
            .iter()
            .any(|subject| subject.starts_with(&format!("$KV.{bucket}.ack."))));
        assert!(!current_permissions.publish_allow.contains(&format!(
            "$JS.API.DIRECT.GET.{stream}.{lifecycle_operation}"
        )));
        for denied in [
            "$JS.API.STREAM.CREATE.>",
            "$JS.API.STREAM.UPDATE.>",
            "$JS.API.STREAM.DELETE.>",
            "$JS.API.CONSUMER.CREATE.>",
            "$JS.API.CONSUMER.DELETE.>",
        ] {
            assert!(permissions.publish_deny.contains(denied));
            assert!(!permissions.publish_allow.contains(denied));
        }
        for denied in [
            format!("$KV.{bucket}.control.>"),
            format!("$KV.{bucket}.lifecycle.>"),
            format!("$KV.{bucket}.operation.>"),
            format!("$KV.{bucket}.audit.>"),
            format!("$KV.{bucket}.reconcile"),
            format!("$KV.{bucket}.applied"),
        ] {
            assert!(permissions.publish_deny.contains(&denied));
        }
    }

    #[test]
    fn runtime_permissions_can_be_scoped_to_one_signed_process_session() {
        let plan = test_plan();
        let permissions =
            runtime_permissions(&plan, true, Some(("node-a", "session-generation-a")));
        let resource = &plan.resources[0];
        let bucket = admin_bucket_name(&plan);
        let suffix = format!(
            "{}.{}",
            &control::record_digest(b"node-a")[..24],
            &control::record_digest(b"session-generation-a")[..24],
        );
        assert!(permissions.publish_allow.contains(&format!(
            "$KV.{bucket}.member.{}.{}",
            resource.primary.name, suffix
        )));
        assert!(permissions.publish_allow.contains(&format!(
            "$KV.{bucket}.ack.{}.{}",
            resource.primary.name, suffix
        )));
        assert!(permissions.publish_allow.contains(&format!(
            "$JS.API.DIRECT.GET.KV_{bucket}.$KV.{bucket}.ack.{}.{}",
            resource.primary.name, suffix
        )));
        assert!(!permissions.publish_allow.iter().any(|subject| {
            subject.starts_with(&format!("$KV.{bucket}.member.")) && subject.ends_with('>')
        }));
    }

    #[test]
    fn runtime_lifecycle_permissions_are_hint_only_and_observe_only() {
        let mut plan = test_plan();
        plan.resources[0].policy.lifecycle.archive_enabled = true;
        let permissions = runtime_permissions(&plan, true, None);
        let resource = &plan.resources[0];
        let bucket = admin_bucket_name(&plan);
        let admin_stream = format!("KV_{bucket}");
        let hint = lifecycle::activation_hint_subject(&plan, resource);
        let lifecycle_subject = format!(
            "$KV.{bucket}.{}",
            lifecycle::lifecycle_key(&resource.primary.name)
        );
        let lifecycle_operation_subject = format!(
            "$KV.{bucket}.{}",
            hibernation::current_operation_key(&resource.primary.name)
        );
        let lifecycle_get_prefix =
            format!("$JS.API.DIRECT.GET.{admin_stream}.$KV.{bucket}.lifecycle.");

        assert!(permissions.publish_allow.contains(&hint));
        assert!(!permissions.subscribe_allow.contains(&hint));
        assert!(!permissions.publish_allow.iter().any(|subject| {
            subject.starts_with("_CELLD.QUEUE.ACTIVATE.") && subject.ends_with('>')
        }));
        assert!(permissions.publish_allow.contains(&format!(
            "$JS.API.DIRECT.GET.{admin_stream}.{lifecycle_subject}"
        )));
        assert!(permissions.publish_allow.contains(&format!(
            "$JS.API.DIRECT.GET.{admin_stream}.{lifecycle_operation_subject}"
        )));
        assert_eq!(
            permissions
                .publish_allow
                .iter()
                .filter(|subject| subject.starts_with(&lifecycle_get_prefix))
                .cloned()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([
                format!("$JS.API.DIRECT.GET.{admin_stream}.{lifecycle_subject}"),
                format!("$JS.API.DIRECT.GET.{admin_stream}.{lifecycle_operation_subject}"),
            ])
        );
        assert!(!permissions.publish_allow.contains(&lifecycle_subject));
        assert!(!permissions
            .publish_allow
            .contains(&lifecycle_operation_subject));
        assert!(permissions
            .publish_deny
            .contains(&format!("$KV.{bucket}.lifecycle.>")));
        for management in ["$JS.API.CONSUMER.CREATE.>", "$JS.API.CONSUMER.DELETE.>"] {
            assert!(permissions.publish_deny.contains(management));
            assert!(!permissions.publish_allow.contains(management));
        }
    }

    #[test]
    fn activation_hint_delivery_requires_its_exact_subject() {
        let plan = test_plan();
        let resource = &plan.resources[0];
        let hint = activation_hint(
            &plan,
            resource,
            lifecycle::QueueActivationHintKind::DurablePublish,
            Some(3),
            1,
            10_000,
        );
        let bytes = serde_json::to_vec(&hint).unwrap();
        let mut states = BTreeMap::from([(
            resource.logical_queue.clone(),
            LifecycleControllerQueueState {
                detector: lifecycle::QueueIdleDetector::default(),
                last_activity_at_ms: 1,
                test_observation_offset_ms: 60_000,
                wake_hint: false,
            },
        )]);

        receive_activation_hint(&plan, "_CELLD.QUEUE.ACTIVATE.WRONG", &bytes, &mut states);
        assert!(!states[&resource.logical_queue].wake_hint);
        assert_eq!(
            states[&resource.logical_queue].test_observation_offset_ms,
            60_000
        );

        receive_activation_hint(
            &plan,
            &lifecycle::activation_hint_subject(&plan, resource),
            &bytes,
            &mut states,
        );
        assert!(states[&resource.logical_queue].wake_hint);
        assert_eq!(
            states[&resource.logical_queue].test_observation_offset_ms,
            0
        );

        states.get_mut(&resource.logical_queue).unwrap().wake_hint = false;
        let request = activation_hint(
            &plan,
            resource,
            lifecycle::QueueActivationHintKind::MaterializationRequest,
            Some(4),
            0,
            11_000,
        );
        receive_activation_hint(
            &plan,
            &lifecycle::activation_hint_subject(&plan, resource),
            &serde_json::to_vec(&request).unwrap(),
            &mut states,
        );
        assert!(states[&resource.logical_queue].wake_hint);
    }

    #[test]
    fn compatibility_projection_guard_requires_the_exact_committed_tuple() {
        let plan = test_plan();
        let resource = &plan.resources[0];
        let expected = control::QueueControlRecord::bootstrap(
            plan.namespace_digest.clone(),
            resource.logical_queue.clone(),
            resource.primary.name.clone(),
            control::QueueDesiredState {
                ingress_paused: false,
                delivery_paused: true,
                active_consumer_revision: resource
                    .consumer
                    .as_ref()
                    .and_then(|consumer| consumer.consumer_revision.clone()),
            },
            true,
            1_000,
        )
        .unwrap();
        let mut observed = StoredQueueControl {
            record: expected.clone(),
            revision: 7,
        };
        let dormancy = lifecycle::QueueDormancyEvidence {
            control_operation_id: expected.operation_id.clone(),
            control_epoch: expected.control_epoch,
            control_revision: 7,
            control_digest: expected.payload_digest.clone(),
            consumer_deleted_at_ms: 2_000,
        };
        assert!(stored_control_is_exact(&observed, &expected, 7));
        assert!(dormancy_control_is_exact(&observed, &dormancy));
        assert!(!stored_control_is_exact(&observed, &expected, 8));

        observed.record.control_epoch += 1;
        observed.record.operation_id = "operator-pause".to_string();
        observed.record.seal().unwrap();
        assert!(!stored_control_is_exact(&observed, &expected, 7));
        assert!(!dormancy_control_is_exact(&observed, &dormancy));
    }

    #[test]
    fn admin_kv_configuration_is_durable_direct_and_replicated() {
        let plan = test_plan();
        let config = admin_kv_config(&plan);
        assert_eq!(config.bucket, admin_bucket_name(&plan));
        assert_eq!(config.history, ADMIN_KV_HISTORY);
        assert_eq!(config.max_age, Duration::ZERO);
        assert_eq!(config.max_value_size, ADMIN_KV_MAX_VALUE_BYTES);
        assert_eq!(config.max_bytes, ADMIN_KV_MAX_BYTES);
        assert_eq!(config.num_replicas, 3);
    }

    #[test]
    fn unknown_arguments_are_rejected() {
        assert!(reject_unknown(&["--wat".to_string()], &[], &[]).is_err());
    }

    #[test]
    fn archive_validation_only_seals_deterministic_unsafe_evidence() {
        let unavailable = anyhow::Error::new(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "injected archive dependency outage",
        ))
        .context("read immutable archive chunk");
        assert!(archive_validation_dependency_failed(&unavailable));

        for unsafe_archive in [
            anyhow::anyhow!("archive manifest failed SHA-256 validation"),
            anyhow::anyhow!("decode queue archive manifest"),
            anyhow::anyhow!("archive manifest does not exactly match the selected queue plan"),
        ] {
            assert!(!archive_validation_dependency_failed(&unsafe_archive));
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum ModelWriteResult {
        Persisted,
        PersistedResponseLost,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct ModelAck {
        control_revision: u64,
        publisher_accepted: u64,
        publisher_settled: u64,
    }

    #[derive(Debug)]
    struct DistributedControlModel {
        control_revision: u64,
        control_epoch: u64,
        active_revision: &'static str,
        members: BTreeSet<&'static str>,
        participants: BTreeSet<&'static str>,
        observed: BTreeMap<&'static str, u64>,
        acknowledgements: BTreeMap<&'static str, ModelAck>,
        dead: BTreeSet<&'static str>,
        registration_expired: BTreeSet<&'static str>,
        node_lease_fenced: BTreeSet<&'static str>,
    }

    impl DistributedControlModel {
        fn new(members: impl IntoIterator<Item = &'static str>) -> Self {
            Self {
                control_revision: 1,
                control_epoch: 1,
                active_revision: "revision-r1",
                members: members.into_iter().collect(),
                participants: BTreeSet::new(),
                observed: BTreeMap::new(),
                acknowledgements: BTreeMap::new(),
                dead: BTreeSet::new(),
                registration_expired: BTreeSet::new(),
                node_lease_fenced: BTreeSet::new(),
            }
        }

        fn commit(
            &mut self,
            expected_revision: u64,
            active_revision: &'static str,
        ) -> Result<u64, u64> {
            if expected_revision != self.control_revision {
                return Err(self.control_revision);
            }
            self.control_revision += 1;
            self.control_epoch += 1;
            self.active_revision = active_revision;
            self.participants = self.members.clone();
            self.acknowledgements.clear();
            Ok(self.control_revision)
        }

        fn join(&mut self, session: &'static str) {
            self.members.insert(session);
        }

        fn observe_and_ack(
            &mut self,
            session: &'static str,
            publisher_accepted: u64,
            publisher_settled: u64,
            lose_response: bool,
        ) -> ModelWriteResult {
            self.observed.insert(session, self.control_revision);
            self.acknowledgements.insert(
                session,
                ModelAck {
                    control_revision: self.control_revision,
                    publisher_accepted,
                    publisher_settled,
                },
            );
            if lose_response {
                ModelWriteResult::PersistedResponseLost
            } else {
                ModelWriteResult::Persisted
            }
        }

        fn may_dispatch(&self, session: &str, revision: &str) -> bool {
            !self.node_lease_fenced.contains(session)
                && self.observed.get(session) == Some(&self.control_revision)
                && revision == self.active_revision
        }

        fn mark_dead(&mut self, session: &'static str) {
            self.dead.insert(session);
        }

        fn expire_registration(&mut self, session: &'static str) {
            assert!(self.dead.contains(session));
            self.registration_expired.insert(session);
        }

        fn expire_node_lease_and_fence(&mut self, session: &'static str) {
            assert!(self.dead.contains(session));
            self.node_lease_fenced.insert(session);
        }

        fn complete(&self) -> bool {
            self.participants.iter().all(|session| {
                if self.registration_expired.contains(session)
                    && self.node_lease_fenced.contains(session)
                {
                    return true;
                }
                self.acknowledgements.get(session).is_some_and(|ack| {
                    ack.control_revision == self.control_revision
                        && ack.publisher_settled >= ack.publisher_accepted
                })
            })
        }
    }

    #[test]
    fn distributed_model_rejects_stale_writer_and_gates_joining_node() {
        let mut model = DistributedControlModel::new(["node-a/session-1"]);
        let stale_admin_revision = model.control_revision;
        let committed = model.commit(stale_admin_revision, "revision-r2").unwrap();
        assert_eq!(committed, 2);
        assert_eq!(
            model.commit(stale_admin_revision, "revision-r3"),
            Err(committed),
            "a stale admin must not overwrite the committed control record"
        );

        model.join("node-b/session-1");
        assert!(!model.participants.contains("node-b/session-1"));
        assert!(!model.may_dispatch("node-b/session-1", "revision-r2"));
        model.observe_and_ack("node-b/session-1", 0, 0, false);
        assert!(model.may_dispatch("node-b/session-1", "revision-r2"));
    }

    #[test]
    fn distributed_model_waits_for_publishers_and_fences_dead_node_despite_lost_ack() {
        let mut model = DistributedControlModel::new(["node-a/session-1", "node-b/session-1"]);
        model.commit(model.control_revision, "revision-r2").unwrap();

        model.observe_and_ack("node-a/session-1", 7, 6, false);
        assert!(
            !model.complete(),
            "one in-flight publish keeps the barrier open"
        );
        assert_eq!(
            model.observe_and_ack("node-a/session-1", 7, 7, true),
            ModelWriteResult::PersistedResponseLost
        );
        assert!(model.acknowledgements.contains_key("node-a/session-1"));

        model.mark_dead("node-b/session-1");
        assert!(
            !model.complete(),
            "a dead participant is still required before its authority expires"
        );
        model.expire_registration("node-b/session-1");
        assert!(
            !model.complete(),
            "registration expiry alone does not prove node self-fencing"
        );
        model.expire_node_lease_and_fence("node-b/session-1");
        assert!(model.complete());
    }
}
