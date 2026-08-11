// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Runnable celld vertical slice.
//!
//! One actor serializes every event through `celld-logic`; the actor polls its
//! mailbox, timers, and in-flight effect futures together. This is the
//! execution shape required for monotonic lease ticks to fence the node even
//! when a storage operation remains hung, without spawning a task per effect.

mod actor;
mod cli;
mod config;
mod ingress;

use crate as celld;
use actor::{
    random_peer_key, Actor, ActorIdentity, AdmissionLimits, AppHandle, AssetCallFuture,
    CachePruneFuture, ConnectionFuture, DoCallFuture, Message, Ownership, WebSocketFuture,
};
use anyhow::Context as _;
use celld::fleet;
use celld::host::services::HostServiceReceivers;
use celld::host::{ArmGate, HostServices};
use celld::js::{Compat, WorkerConfigOptions};
use celld::ownership_store::{now_ms, S3Ownership};
use celld::peer_auth::{self, PeerAuth};
use celld::runtime::{CohostedWorker, Replication, RuntimeManager, RuntimeOptions};
use celld_logic::NodeLeaseMode;
use celld_queue_core::model::QueuePolicy;
use cli::{action_from_process, print_help, Action};
use config::{BootstrapConfig, ProcessInputs, StartupConfig};
use futures_util::stream::{FuturesUnordered, StreamExt};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use ingress::{
    dispatch_asset_call, dispatch_do_call, dispatch_gate, dispatch_queue_call, dispatch_rpc_call,
    dispatch_service_call, dispatch_service_rpc, handle, outbound_websocket_task,
};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;

async fn shutdown_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .context("install SIGTERM handler")?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.context("install Ctrl-C handler")?,
            _ = terminate.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .context("install Ctrl-C handler")
    }
}

/// The walk is O(cached cells), so keep it off the hot maintenance cadence.
const LOCAL_CACHE_PRUNE_PERIOD: std::time::Duration = std::time::Duration::from_secs(60);

pub fn run() -> anyhow::Result<()> {
    let inputs = ProcessInputs::capture();
    let bootstrap = BootstrapConfig::from_inputs(&inputs);
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if let Some(workers) = bootstrap.tokio_threads {
        builder.worker_threads(workers);
    }
    builder
        .build()?
        .block_on(async_main(inputs, bootstrap.log_filter))
}

async fn async_main(inputs: ProcessInputs, log_filter: String) -> anyhow::Result<()> {
    celld::asyncrt::set_host_handle(tokio::runtime::Handle::current());
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_new(log_filter).unwrap_or_else(|_| "info".into()),
        )
        .init();
    let mut settings = match action_from_process(&inputs)? {
        Action::Deploy(arguments) => return fleet::run_deploy(arguments).await,
        Action::Connect(arguments) => {
            return celld::control_plane::handle_connect_command(arguments).await
        }
        Action::Credentials(arguments) => {
            return celld::control_plane::handle_credentials_command(arguments).await
        }
        Action::Token(arguments) => {
            return celld::control_plane::handle_token_command(arguments).await
        }
        Action::Disconnect(arguments) => {
            return celld::control_plane::handle_disconnect_command(arguments).await
        }
        Action::Queues(arguments) => return celld::queue::handle_queue_command(arguments).await,
        Action::Help => {
            print_help();
            return Ok(());
        }
        Action::Version => {
            let profile = if cfg!(debug_assertions) {
                " (debug)"
            } else {
                ""
            };
            println!("celld {}{profile}", celld::build_metadata::current().id);
            return Ok(());
        }
        Action::Diagnose {
            mut settings,
            peers,
        } => {
            let bound = celld::startup::bind_listener(&celld::startup::RuntimeSettings {
                listen: settings.listen.clone(),
                advertise: settings.advertise.clone(),
                unsafe_public_advertise: settings.unsafe_public_advertise,
            })
            .await?;
            // The bind proves the address is free; diagnose never serves on it,
            // and an operator should not read this line as a running listener.
            println!(
                "ok listen {} (bind check; diagnose does not serve)",
                bound.listen
            );
            println!(
                "ok advertise {} ({}; direct reachability is not inferred)",
                bound.advertise,
                bound.advertise.scope()
            );
            let managed_storage = if settings.control_plane {
                match celld::control_plane::installation_storage().context(
                    "managed diagnostics require an existing enrollment; run `celld --control-plane` first",
                )? {
                    celld::control_plane::InstallationStorageConfig::Managed(storage) => {
                        settings.bucket = Some(storage.bucket.clone());
                        settings.endpoint = Some(storage.endpoint.clone());
                        settings.region = storage.region.clone();
                        Some(storage)
                    }
                    celld::control_plane::InstallationStorageConfig::Byo(storage) => {
                        settings.bucket = Some(storage.bucket);
                        settings.endpoint = storage.endpoint;
                        settings.region = storage.region;
                        None
                    }
                }
            } else {
                None
            };
            let bucket = settings
                .bucket
                .ok_or_else(|| anyhow::anyhow!("celld diagnose requires --bucket"))?;
            let client = fleet::s3_client_with_credentials(
                &bucket,
                settings.endpoint.as_deref(),
                &settings.region,
                managed_storage.as_ref(),
            )?;
            let fleet_result =
                fleet::diagnose(&client, peers, settings.unsafe_public_advertise).await;
            let queue_result = celld::queue::diagnose(true).await;
            return match (fleet_result, queue_result) {
                (Ok(()), Ok(())) => Ok(()),
                (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
                (Err(fleet_error), Err(queue_error)) => Err(anyhow::anyhow!(
                    "fleet diagnostics failed: {fleet_error:#}; NATS diagnostics failed: {queue_error:#}"
                )),
            };
        }
        Action::Run(settings) => settings,
    };
    let startup = StartupConfig::from_inputs(&inputs)?;
    celld::startup::raise_file_limit();
    let max_resident = startup.max_resident;
    let local_cache_max_bytes = startup.local_cache_max_bytes;
    let fail_publish_once = startup.fail_publish_once;
    let bound = celld::startup::bind_listener(&celld::startup::RuntimeSettings {
        listen: settings.listen.clone(),
        advertise: settings.advertise.clone(),
        unsafe_public_advertise: settings.unsafe_public_advertise,
    })
    .await?;
    let advertise = bound.advertise.to_string();
    let listen = bound.listen.to_string();
    let listener = bound.listener;
    let mut adapter_credential_version = None;
    let managed_storage = if settings.control_plane {
        let requested_byo =
            settings
                .bucket
                .as_ref()
                .map(|bucket| celld::control_plane::ByoStorageConfig {
                    bucket: bucket.clone(),
                    endpoint: settings.endpoint.clone(),
                    region: settings.region.clone(),
                });
        celld::control_plane::connect_on_startup_with_storage(requested_byo).await?;
        settings.load_deployment = true;
        let (storage, credential_version) =
            celld::control_plane::installation_storage_with_version()?;
        adapter_credential_version = Some(credential_version);
        match storage {
            celld::control_plane::InstallationStorageConfig::Managed(storage) => {
                settings.bucket = Some(storage.bucket.clone());
                settings.endpoint = Some(storage.endpoint.clone());
                settings.region = storage.region.clone();
                Some(storage)
            }
            celld::control_plane::InstallationStorageConfig::Byo(storage) => {
                settings.bucket = Some(storage.bucket);
                settings.endpoint = storage.endpoint;
                settings.region = storage.region;
                None
            }
        }
    } else {
        None
    };
    let storage_credentials =
        managed_storage
            .as_ref()
            .map(|storage| celld::replication::StorageCredentials {
                access_key_id: storage.access_key_id.clone(),
                secret_access_key: storage.secret_access_key.clone(),
                session_token: storage.session_token.clone(),
            });
    let (tx, rx) = mpsc::unbounded_channel();
    let sample_tx = tx.clone();
    let alarm_tx = tx.clone();
    let alarm_observer: celld::runtime::AlarmObserver = Arc::new(move |cell, at_ms| {
        let _ = alarm_tx.send(Message::AlarmObserved {
            cell,
            at_ms,
            covered: false,
        });
    });
    let (fence_tx, mut fence_rx) = mpsc::unbounded_channel();
    let node = startup.node.clone();
    celld::control_plane::install_reexec_node_session_id(&node)?;
    let probe_public_key = celld::peer_probe::install_signer()?;
    let workers = startup.workers;
    let max_activations = startup.max_activations;
    let max_hibernations = startup.max_hibernations;
    let data_dir = startup.data_dir.clone();
    let mut deploy_agent = None;
    let queue_backend = startup.queue_backend;
    let mut queue_bindings_configured = false;
    let mut queue_consumers = Vec::<celld::queue::QueueConsumerRegistration>::new();
    let mut queue_policies = Vec::<QueuePolicy>::new();
    let mut queue_namespace = startup.queue_namespace.clone();
    // Eager channels must exist before RuntimeManager evaluates the first
    // Worker module. Receivers stay here under the app supervisor; every
    // isolate receives the matching sender bundle through RuntimeManager.
    let (host_services, host_receivers) = HostServices::channels();
    let HostServiceReceivers {
        do_calls: mut do_call_rx,
        gates: mut gate_rx,
        rpc_calls: mut rpc_call_rx,
        service_calls: mut service_call_rx,
        queue_dispatches: mut queue_dispatch_rx,
        service_rpcs: mut service_rpc_rx,
        asset_calls: mut asset_call_rx,
        outbound_websockets: mut outbound_ws_rx,
    } = host_receivers;
    let (runtime, ownership, peer_key, wake_scan, assets, asset_script) = if let Some(bucket) =
        settings.bucket.clone().filter(|_| settings.load_deployment)
    {
        let client = fleet::s3_client_with_credentials(
            &bucket,
            settings.endpoint.as_deref(),
            &settings.region,
            managed_storage.as_ref(),
        )?;
        if settings.control_plane {
            fleet::validate_managed_bucket(&client).await?;
        } else {
            fleet::validate_bucket(&client).await?;
        }
        let lease_client = fleet::s3_lease_client_with_credentials(
            &bucket,
            settings.endpoint.as_deref(),
            &settings.region,
            managed_storage.as_ref(),
        )?;
        if settings.control_plane {
            celld::control_plane::wait_for_initial_deployment(&client).await?;
            deploy_agent = Some(client.clone());
        }
        let peer_key = peer_auth::load_or_create(&client).await?;
        let mut deployment = fleet::load_current_worker(&client, node.clone()).await?;
        let primary_script = deployment.script_name.clone();
        let primary_artifact_id = deployment.artifact_id.clone();
        queue_bindings_configured = !deployment.options.queue_bindings.is_empty();
        queue_policies.append(&mut deployment.queue_policies);
        queue_consumers.extend(
            std::mem::take(&mut deployment.queue_consumers)
                .into_iter()
                .map(|config| {
                    celld::queue::QueueConsumerRegistration::new(
                        primary_script.clone(),
                        primary_artifact_id.clone(),
                        config,
                    )
                })
                .collect::<anyhow::Result<Vec<_>>>()?,
        );
        let mut asset_resolvers = HashMap::new();
        if let Some(resolver) = deployment.assets.take() {
            asset_resolvers.insert(primary_script.clone(), resolver);
        }
        let max_cohosted = startup.max_cohosted;
        let mut visited = BTreeSet::from([primary_script.clone()]);
        let mut queue = deployment
            .services
            .iter()
            .map(|(_, script, _)| script.clone())
            .collect::<VecDeque<_>>();
        let mut cohosted = Vec::new();
        while let Some(target) = queue.pop_front() {
            if target == primary_script || !visited.insert(target.clone()) {
                continue;
            }
            if cohosted.len() >= max_cohosted {
                anyhow::bail!(
                    "service binding graph exceeds CELLD_MAX_COHOSTED={max_cohosted} at {target}"
                );
            }
            let mut loaded = fleet::load_named_worker(&client, &target, node.clone())
                .await
                .with_context(|| format!("load service binding target {target}"))?;
            if loaded.script_name != target {
                anyhow::bail!(
                    "service pointer {target} resolved script {}",
                    loaded.script_name
                );
            }
            queue_bindings_configured |= !loaded.options.queue_bindings.is_empty();
            queue_policies.append(&mut loaded.queue_policies);
            let artifact_id = loaded.artifact_id.clone();
            queue_consumers.extend(
                std::mem::take(&mut loaded.queue_consumers)
                    .into_iter()
                    .map(|config| {
                        celld::queue::QueueConsumerRegistration::new(
                            target.clone(),
                            artifact_id.clone(),
                            config,
                        )
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?,
            );
            queue.extend(loaded.services.iter().map(|(_, script, _)| script.clone()));
            if let Some(resolver) = loaded.assets.take() {
                asset_resolvers.insert(target, resolver);
            }
            cohosted.push(CohostedWorker {
                options: loaded.options,
                services: loaded.services,
                internal_queue_bindings: Vec::new(),
                asset_binding: loaded.asset_binding,
                workers: 2,
            });
        }
        if queue_bindings_configured || !queue_consumers.is_empty() {
            let namespace = queue_namespace
                .as_deref()
                .context("queue bindings require CELLD_QUEUE_NAMESPACE or CELLD_NATS_NAMESPACE")?;
            if let Some(worker) = celld::queue::internal_worker(
                queue_backend,
                namespace,
                &queue_policies,
                &queue_consumers,
                &node,
            )? {
                cohosted.push(worker);
            }
        }
        let wake = Arc::new(celld::wake::WakeFlusher::new());
        if !host_services.install_arm_gate(ArmGate {
            bucket: client.clone(),
            flusher: wake.clone(),
        }) {
            anyhow::bail!("wake-entry arm gate was already initialized");
        }
        // celld treats replication as a node service, not as a property
        // of today's manifest. Start it even for a stateless deployment
        // so a later deployment can introduce cells without changing the
        // durability contract underneath the node.
        let replication = Some(Replication::start(
            client.clone(),
            &data_dir,
            settings.endpoint.clone(),
            settings.region.clone(),
            storage_credentials.clone(),
        )?);
        let asset_script = Some(Arc::<str>::from(primary_script));
        let assets = Arc::new(asset_resolvers);
        deployment.services.extend(embedded_test_services(
            queue_backend,
            startup.embedded_control_binding.as_deref(),
        ));
        let runtime = RuntimeManager::start(RuntimeOptions {
            host_services: host_services.clone(),
            worker: deployment.options,
            services: deployment.services,
            asset_binding: deployment.asset_binding,
            loader_binding: startup.worker_loader_binding.clone(),
            cohosted,
            workers,
            data_dir,
            replication,
            wake: Some(wake.clone()),
            alarm_observer: alarm_observer.clone(),
            node: node.clone(),
            region: settings.region.clone(),
        })?;
        let wake_scan = Some((client.clone(), wake.clone()));
        let ownership = Ownership::S3(Arc::new(
            S3Ownership::with_probe_public_key(
                client,
                lease_client,
                node.clone(),
                probe_public_key.clone(),
            )
            .with_lease_ttl_ms(startup.actor.ttl_ms),
        ));
        (
            Some(runtime),
            Some(ownership),
            peer_key,
            wake_scan,
            assets,
            asset_script,
        )
    } else if let Some(local_worker) = startup.local_worker.as_ref() {
        let source = std::fs::read_to_string(&local_worker.script_path)?;
        let local_artifact_id = local_worker.artifact_id.clone().unwrap_or_else(|| {
            celld::protocol::deployment_version(
                &[("index.js".to_string(), source.as_bytes().to_vec())],
                b"{}",
                None,
            )
        });
        let do_classes = local_worker.do_classes.clone();
        let bindings = local_worker.bindings.clone();
        let queue_bindings = local_worker.queue_bindings.clone();
        let local_queue_consumers = local_worker.queue_consumers.clone();
        queue_namespace = Some(
            startup
                .queue_namespace
                .clone()
                .unwrap_or_else(|| "celld-local".to_string()),
        );
        queue_bindings_configured = !queue_bindings.is_empty();
        let mut local_queue_names = queue_bindings
            .iter()
            .map(|(_, queue)| queue.clone())
            .collect::<BTreeSet<_>>();
        local_queue_names.extend(
            local_queue_consumers
                .iter()
                .map(|consumer| consumer.queue.clone()),
        );
        let local_queue_policies = local_worker.queue_policies.clone().unwrap_or_else(|| {
            local_queue_names
                .into_iter()
                .map(QueuePolicy::defaults)
                .collect()
        });
        queue_policies.extend(local_queue_policies);
        queue_consumers.extend(
            local_queue_consumers
                .into_iter()
                .map(|config| {
                    celld::queue::QueueConsumerRegistration::new(
                        "celld-local",
                        local_artifact_id.clone(),
                        config,
                    )
                })
                .collect::<anyhow::Result<Vec<_>>>()?,
        );
        let options = WorkerConfigOptions {
            src: source,
            script_name: "celld-local".to_string(),
            do_classes,
            bindings,
            r2_bindings: Vec::new(),
            ai_binding: fleet::configured_ai_binding(None),
            queue_bindings,
            version_metadata_binding: None,
            vars: Vec::new(),
            node: node.clone(),
            text: Vec::new(),
            compat: Compat::default(),
        };
        let mut cohosted = Vec::new();
        if queue_bindings_configured || !queue_consumers.is_empty() {
            if let Some(worker) = celld::queue::internal_worker(
                queue_backend,
                queue_namespace.as_deref().expect("local queue namespace"),
                &queue_policies,
                &queue_consumers,
                &node,
            )? {
                cohosted.push(worker);
            }
        }
        let (ownership, peer_key, replication, wake, wake_scan) = match settings.bucket.clone() {
            Some(bucket) => {
                let client = fleet::s3_client_with_credentials(
                    &bucket,
                    settings.endpoint.as_deref(),
                    &settings.region,
                    managed_storage.as_ref(),
                )?;
                let lease_client = fleet::s3_lease_client_with_credentials(
                    &bucket,
                    settings.endpoint.as_deref(),
                    &settings.region,
                    managed_storage.as_ref(),
                )?;
                let peer_key = peer_auth::load_or_create(&client).await?;
                let wake = Arc::new(celld::wake::WakeFlusher::new());
                if !host_services.install_arm_gate(ArmGate {
                    bucket: client.clone(),
                    flusher: wake.clone(),
                }) {
                    anyhow::bail!("wake-entry arm gate was already initialized");
                }
                let wake_scan = Some((client.clone(), wake.clone()));
                let replication = Some(Replication::start(
                    client.clone(),
                    &data_dir,
                    settings.endpoint.clone(),
                    settings.region.clone(),
                    storage_credentials.clone(),
                )?);
                (
                    Some(Ownership::S3(Arc::new(
                        S3Ownership::with_probe_public_key(
                            client,
                            lease_client,
                            node.clone(),
                            probe_public_key.clone(),
                        )
                        .with_lease_ttl_ms(startup.actor.ttl_ms),
                    ))),
                    peer_key,
                    replication,
                    Some(wake),
                    wake_scan,
                )
            }
            None => (None, random_peer_key(), None, None, None),
        };
        (
            Some(RuntimeManager::start(RuntimeOptions {
                host_services: host_services.clone(),
                worker: options,
                services: embedded_test_services(
                    queue_backend,
                    startup.embedded_control_binding.as_deref(),
                ),
                asset_binding: None,
                loader_binding: startup.worker_loader_binding.clone(),
                cohosted,
                workers,
                data_dir,
                replication,
                wake: wake.clone(),
                alarm_observer: alarm_observer.clone(),
                node: node.clone(),
                region: settings.region.clone(),
            })?),
            ownership,
            peer_key,
            wake_scan,
            Arc::new(HashMap::new()),
            None,
        )
    } else {
        let (ownership, peer_key) = match settings.bucket.clone() {
            Some(bucket) => {
                let client = fleet::s3_client_with_credentials(
                    &bucket,
                    settings.endpoint.as_deref(),
                    &settings.region,
                    managed_storage.as_ref(),
                )?;
                let lease_client = fleet::s3_lease_client_with_credentials(
                    &bucket,
                    settings.endpoint.as_deref(),
                    &settings.region,
                    managed_storage.as_ref(),
                )?;
                let peer_key = peer_auth::load_or_create(&client).await?;
                (
                    Some(Ownership::S3(Arc::new(
                        S3Ownership::with_probe_public_key(
                            client,
                            lease_client,
                            node.clone(),
                            probe_public_key.clone(),
                        )
                        .with_lease_ttl_ms(startup.actor.ttl_ms),
                    ))),
                    peer_key,
                )
            }
            None => (None, random_peer_key()),
        };
        (
            None,
            ownership,
            peer_key,
            None,
            Arc::new(HashMap::new()),
            None,
        )
    };
    let peer_auth = Arc::new(PeerAuth::new(peer_key, node.clone())?);
    let actor = Actor::new(
        &startup.actor,
        AdmissionLimits {
            resident: max_resident,
            activations: max_activations,
            hibernations: max_hibernations,
        },
        fail_publish_once,
        fence_tx,
        runtime.clone(),
        ownership,
        ActorIdentity {
            node: node.clone(),
            advertise: advertise.clone(),
            region: settings.region.clone(),
            managed: settings.control_plane,
        },
    )
    .await?;
    let ownership_name = actor.ownership.name();
    let (queue_runtime_identity, queue_lease_reader): (
        Option<celld::queue::QueueRuntimeIdentity>,
        Option<Arc<dyn celld_queue_core::ports::lease::QueueLeaseReader>>,
    ) = match &actor.ownership {
        Ownership::S3(store) => (
            Some(celld::queue::QueueRuntimeIdentity {
                node_id: node.clone(),
                process_generation: actor.lease_spec.generation.clone(),
                probe_public_key: probe_public_key.clone(),
                lease_ttl_ms: actor.lease_spec.ttl_ms,
                continuous_node_lease: actor.lease_spec.mode == NodeLeaseMode::Continuous,
            }),
            Some(Arc::new(
                celld::queue::adapters::ownership_lease::OwnershipQueueLeaseReader::new(
                    store.clone(),
                ),
            )),
        ),
        Ownership::Memory(_) => (None, None),
    };
    let explorer_replication = runtime.as_ref().and_then(RuntimeManager::replication);
    let local_cache_replication = explorer_replication.clone();
    let (websocket_tx, mut websocket_rx) = mpsc::unbounded_channel();
    let mut app = AppHandle {
        tx,
        runtime,
        assets,
        asset_script,
        // Connect-only timeout: a peer request may legitimately run long, but
        // a handshake that never completes provably ran nothing, so failing it
        // fast lets the caller re-resolve the owner and redispatch.
        peer_http: reqwest::Client::builder()
            .connect_timeout(PEER_CONNECT_TIMEOUT)
            .build()
            .unwrap(),
        peer_auth,
        advertise: advertise.clone(),
        websockets: websocket_tx,
        // Opt-in while the write-detection signal is corrected. A fleet run
        // (2026-08-04) showed `write_position` over-reports: it is
        // `sqlite3_total_changes` on the connection, which counts celld's own
        // internal writes (the DO actor name in `kv`, alarm bookkeeping) on
        // activation, so the first request after a takeover trips the gate and
        // fails on the not-yet-replicated fresh epoch. The signal must become
        // the per-request delta of committed app writes before default-on.
        output_gate: startup.output_gate,
        max_outbound_websockets: startup.actor.max_outbound_websockets,
        queue_health: None,
    };
    // Queue membership is anchored in the actor-owned node lease.  Start the
    // actor before the queue observer waits for that first lease publication.
    tokio::spawn(actor.run(rx));
    let mut queue_manager = None;
    let mut queue_fatal_rx = None;
    if queue_bindings_configured || !queue_consumers.is_empty() {
        let queue_runtime = app
            .runtime
            .clone()
            .context("queue bindings require a Worker runtime")?;
        let namespace = queue_namespace
            .as_deref()
            .context("queue bindings have no fleet namespace")?;
        let mut manager = celld::queue::start(
            queue_backend,
            queue_runtime,
            namespace,
            queue_policies,
            queue_consumers,
            settings.load_deployment,
            queue_runtime_identity,
            queue_lease_reader,
        )
        .await?;
        app.queue_health = Some(manager.health());
        queue_fatal_rx = Some(manager.take_fatal_receiver());
        queue_manager = Some(manager);
    }
    // The sampler is a plain ticker: it measures and posts, and decides
    // nothing. Everything downstream of the numbers -- the latch, the target,
    // which cell goes -- is in the core, so a sample sequence replays.
    {
        let period = startup.load_sample_period;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                if sample_tx.send(Message::SampleLoad).is_err() {
                    return;
                }
            }
        });
    }

    if let Some((client, wake)) = wake_scan {
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        while !app.core_healthy().await {
            if Instant::now() >= deadline {
                anyhow::bail!("node authority was not established before wake scan");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        for (cell, due_ms) in celld::wake::due_scan(&client, now_ms() as i64).await {
            wake.adopt(&cell, due_ms);
            let _ = app.tx.send(Message::WakeHint { cell });
        }

        // And again, on a timer, for the rest of the process's life.
        //
        // The boot scan alone only covers alarms that came due while nothing
        // was watching *before this node started*. A node that dies while
        // this one is already running leaves its cells with armed alarms and
        // no owner, and nothing would look at them again until this process
        // restarted -- an alarm silently not firing, which is the one thing a
        // Durable Object is not allowed to do.
        //
        // Every decision about a due entry stays in the core: a hint for a
        // cell this node already serves is ignored, and one for a cell with a
        // live owner elsewhere resolves to that owner rather than stealing
        // it. The scan only reports what the bucket says is due.
        let scan_app = app.clone();
        let waker_node = node.clone();
        let tick_ms = startup.waker_tick_ms;
        let period = std::time::Duration::from_millis(tick_ms);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(period);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            let mut dead_node_gc = celld::dead_node_gc::DeadNodeGc::default();
            loop {
                tick.tick().await;
                dead_node_gc
                    .run_elected_pass(&client, &waker_node, tick_ms)
                    .await;
                for (cell, due_ms) in celld::wake::due_scan(&client, now_ms() as i64).await {
                    wake.adopt(&cell, due_ms);
                    if scan_app.tx.send(Message::WakeHint { cell }).is_err() {
                        return;
                    }
                }
            }
        });
    }

    if let Some(client) = deploy_agent {
        celld::control_plane::start_deploy_agent(client.clone(), Arc::new(AtomicBool::new(true)));
        let presence_app = app.clone();
        celld::control_plane::start_presence_agent(celld::control_plane::PresenceRuntime {
            s3: client,
            replication: explorer_replication,
            node_session_id: node,
            advertise,
            listen,
            credential_version: adapter_credential_version
                .expect("managed adapters have a credential version"),
            snapshot: Arc::new(move || {
                let app = presence_app.clone();
                Box::pin(async move { app.presence().await })
            }),
        });
    }

    println!(
        "celld listening on {} (ownership={ownership_name})",
        listener.local_addr()?
    );
    let (shutdown_tx, mut shutdown_rx) = mpsc::unbounded_channel();
    let mut connections: FuturesUnordered<ConnectionFuture> = FuturesUnordered::new();
    let mut do_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut gate_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut service_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut asset_calls: FuturesUnordered<AssetCallFuture> = FuturesUnordered::new();
    let mut websockets: FuturesUnordered<WebSocketFuture> = FuturesUnordered::new();
    let mut cache_prunes: FuturesUnordered<CachePruneFuture> = FuturesUnordered::new();
    let mut replication_health = tokio::time::interval(std::time::Duration::from_millis(250));
    let mut local_cache_prune = tokio::time::interval_at(
        tokio::time::Instant::now() + LOCAL_CACHE_PRUNE_PERIOD,
        LOCAL_CACHE_PRUNE_PERIOD,
    );
    local_cache_prune.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let shutdown_signal = shutdown_signal();
    tokio::pin!(shutdown_signal);
    let mut queue_failure = None;
    let mut queue_fatal_exit = None::<Pin<Box<tokio::time::Sleep>>>;
    loop {
        tokio::select! {
            connection = listener.accept() => {
                let (stream, _) = connection?;
                let app = app.clone();
                let shutdown = shutdown_tx.clone();
                connections.push(Box::pin(async move {
                    let service = service_fn(move |request| {
                        handle(request, app.clone(), shutdown.clone())
                    });
                    if let Err(error) = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .with_upgrades()
                        .await
                    {
                        eprintln!("celld connection failed: {error}");
                    }
                }));
            }
            Some(()) = connections.next(), if !connections.is_empty() => {}
            call = do_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("Durable Object call channel closed");
                };
                do_calls.push(Box::pin(dispatch_do_call(app.clone(), call)));
            }
            Some(()) = do_calls.next(), if !do_calls.is_empty() => {}
            req = gate_rx.recv() => {
                let Some(req) = req else {
                    anyhow::bail!("output-gate channel closed");
                };
                gate_calls.push(Box::pin(dispatch_gate(app.clone(), req)));
            }
            Some(()) = gate_calls.next(), if !gate_calls.is_empty() => {}
            call = service_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("service call channel closed");
                };
                service_calls.push(Box::pin(dispatch_service_call(app.clone(), call)));
            }
            call = queue_dispatch_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("queue dispatch channel closed");
                };
                service_calls.push(Box::pin(dispatch_queue_call(app.clone(), call)));
            }
            call = service_rpc_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("service RPC channel closed");
                };
                service_calls.push(Box::pin(dispatch_service_rpc(app.clone(), call)));
            }
            Some(()) = service_calls.next(), if !service_calls.is_empty() => {}
            call = rpc_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("Durable Object RPC channel closed");
                };
                do_calls.push(Box::pin(dispatch_rpc_call(app.clone(), call)));
            }
            call = asset_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("asset call channel closed");
                };
                asset_calls.push(Box::pin(dispatch_asset_call(app.clone(), call)));
            }
            Some(()) = asset_calls.next(), if !asset_calls.is_empty() => {}
            socket = websocket_rx.recv() => {
                let Some(socket) = socket else {
                    anyhow::bail!("WebSocket channel closed");
                };
                websockets.push(socket);
            }
            Some(()) = websockets.next(), if !websockets.is_empty() => {}
            _ = local_cache_prune.tick(), if local_cache_replication.is_some()
                && local_cache_max_bytes.is_some() && cache_prunes.is_empty() => {
                let replication = local_cache_replication.clone().unwrap();
                let max_bytes = local_cache_max_bytes.unwrap();
                cache_prunes.push(Box::pin(async move {
                    let result = tokio::task::spawn_blocking(move || {
                        replication.prune_local_cache(max_bytes)
                    }).await;
                    (max_bytes, result)
                }));
            }
            Some((max_bytes, result)) = cache_prunes.next(), if !cache_prunes.is_empty() => {
                match result {
                    Ok((kept, evicted, bytes)) if evicted > 0 => {
                        tracing::info!(
                            event = "local_cache_pruned",
                            kept,
                            evicted,
                            bytes,
                            max_bytes,
                            "pruned least-recently-used hibernation caches"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(%error, "local cache pruning task failed");
                    }
                }
            }
            outbound = outbound_ws_rx.recv() => {
                let Some(outbound) = outbound else {
                    anyhow::bail!("outbound WebSocket channel closed");
                };
                let app = app.clone();
                websockets.push(Box::pin(async move {
                    if let Err(error) = outbound_websocket_task(app, outbound).await {
                        eprintln!("celld outbound WebSocket failed: {error:#}");
                    }
                }));
            }
            _ = shutdown_rx.recv() => break,
            result = &mut shutdown_signal => {
                result?;
                tracing::info!(event = "shutdown_signal", "celld received a shutdown signal");
                break;
            }
            code = fence_rx.recv() => {
                std::process::exit(code.unwrap_or(3));
            }
            fatal = async {
                match queue_fatal_rx.as_mut() {
                    Some(receiver) => receiver.recv().await,
                    None => std::future::pending().await,
                }
            }, if queue_failure.is_none() => {
                queue_failure = Some(fatal.unwrap_or(celld::queue::QueueFatal {
                    component: "supervisor".to_string(),
                    reason: "queue supervisor stopped without a terminal event".to_string(),
                }));
                queue_fatal_exit = Some(Box::pin(tokio::time::sleep(
                    std::time::Duration::from_millis(250),
                )));
            }
            _ = async {
                match queue_fatal_exit.as_mut() {
                    Some(deadline) => deadline.as_mut().await,
                    None => std::future::pending().await,
                }
            }, if queue_fatal_exit.is_some() => {
                break;
            }
            _ = replication_health.tick() => {
                if let Some(runtime) = &app.runtime {
                    match runtime.replication_status() {
                        Ok(None) => {}
                        Ok(Some(status)) => {
                            eprintln!("SELF-FENCE: replication process exited unexpectedly: {status}");
                            std::process::exit(3);
                        }
                        Err(error) => {
                            eprintln!("SELF-FENCE: replication process health check failed: {error}");
                            std::process::exit(3);
                        }
                    }
                }
            }
        }
    }
    if let Some(manager) = queue_manager {
        manager.shutdown(startup.queue_shutdown_grace).await;
    }
    if let Some(failure) = queue_failure {
        anyhow::bail!(
            "queue component {} failed: {}",
            failure.component,
            failure.reason
        );
    }
    Ok(())
}

/// Matches the fleet and ownership-store clients. Long enough to survive a
/// slow but live peer, short enough that a stale address does not hold a
/// request for the kernel's own connect timeout.
const PEER_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

fn embedded_test_services(
    backend: celld::queue::QueueBackend,
    control_binding: Option<&str>,
) -> Vec<(String, String, Option<String>)> {
    if backend != celld::queue::QueueBackend::Embedded {
        return Vec::new();
    }
    control_binding
        .map(|binding| {
            vec![(
                binding.to_string(),
                celld::queue::embedded_service_script().to_string(),
                None,
            )]
        })
        .unwrap_or_default()
}
