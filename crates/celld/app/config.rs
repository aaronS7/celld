// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Validated process input for the celld composition root.
//!
//! Only application-owned startup settings live here. Adapter credentials,
//! re-exec secret handoff, and operation-time test failpoints remain with the
//! adapters that own their lifecycle.

use crate::queue::QueueBackend;
use celld_logic::pressure::PressureConfig;
use celld_logic::{NodeLeaseMode, OwnershipOnEvict};
use celld_queue_core::model::{QueueConsumerConfig, QueuePolicy};
use rand::RngCore as _;
use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::path::PathBuf;
use std::time::Duration;

const DEFAULT_OPERATION_DEADLINE_MS: u64 = 15_000;
const DEFAULT_MAX_CONCURRENT_ACTIVATIONS: usize = 128;
const DEFAULT_MAX_CONCURRENT_HIBERNATIONS: usize = 4;
const DEFAULT_LOCAL_CACHE_MAX_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const DEFAULT_MAX_OUTBOUND_WEBSOCKETS: usize = 32;

/// Application-owned variables captured before the Tokio runtime starts.
///
/// Capture is deliberately allow-listed: copying the entire process
/// environment would retain adapter credentials and re-exec secrets in an
/// unrelated configuration value.
const CAPTURED_ENVIRONMENT: &[&str] = &[
    "AWS_DEFAULT_REGION",
    "AWS_REGION",
    "CELLD_ACTIVATIONS",
    "CELLD_ADDR",
    "CELLD_ADVERTISE",
    "CELLD_ALARM_RESIDENT_MS",
    "CELLD_BUCKET",
    "CELLD_CLOUD",
    "CELLD_HIBERNATIONS",
    "CELLD_IDLE_EVICT_S",
    "CELLD_LAZY_NODE_LEASE",
    "CELLD_LEASE_LINGER_MS",
    "CELLD_LOAD_SAMPLE_MS",
    "CELLD_LOCAL_CACHE_MAX_BYTES",
    "CELLD_MAX_COHOSTED",
    "CELLD_MAX_CPU_PERCENT",
    "CELLD_MAX_OUTBOUND_WEBSOCKETS",
    "CELLD_MAX_RESIDENT_CELLS",
    "CELLD_MAX_RSS_MB",
    "CELLD_NATS_NAMESPACE",
    "CELLD_NATS_SHUTDOWN_GRACE_S",
    "CELLD_NODE",
    "CELLD_OPERATION_DEADLINE_MS",
    "CELLD_OUTPUT_GATE",
    "CELLD_PRESSURE_OWNERSHIP",
    "CELLD_QUEUE_BACKEND",
    "CELLD_QUEUE_NAMESPACE",
    "CELLD_TEST_BUCKET",
    "CELLD_TEST_DATA_DIR",
    "CELLD_TEST_DO_BINDINGS",
    "CELLD_TEST_DO_CLASSES",
    "CELLD_TEST_EMBEDDED_CONTROL_BINDING",
    "CELLD_TEST_FAIL_PUBLISH_ONCE",
    "CELLD_TEST_GENERATION",
    "CELLD_TEST_QUEUE_ARTIFACT_ID",
    "CELLD_TEST_QUEUE_BINDINGS",
    "CELLD_TEST_QUEUE_CONSUMERS",
    "CELLD_TEST_QUEUE_POLICIES",
    "CELLD_TEST_SCRIPT_PATH",
    "CELLD_TOKIO_THREADS",
    "CELLD_TTL_MS",
    "CELLD_UNSAFE_PUBLIC_ADVERTISE",
    "CELLD_VALIDATE",
    "CELLD_WAKER_TICK_MS",
    "CELLD_WATCH",
    "CELLD_WORKER_LOADER",
    "CELLD_WORKERS",
    "RUST_LOG",
    "S3_ENDPOINT",
];

#[derive(Clone, Debug)]
pub(super) struct Environment {
    values: HashMap<OsString, OsString>,
}

impl Environment {
    fn capture() -> Self {
        let values = CAPTURED_ENVIRONMENT
            .iter()
            .filter_map(|name| std::env::var_os(name).map(|value| (OsString::from(name), value)))
            .collect();
        Self { values }
    }

    pub(super) fn var(&self, name: &str) -> Result<String, std::env::VarError> {
        let Some(value) = self.values.get(OsStr::new(name)) else {
            return Err(std::env::VarError::NotPresent);
        };
        value
            .clone()
            .into_string()
            .map_err(std::env::VarError::NotUnicode)
    }

    fn var_os(&self, name: &str) -> Option<OsString> {
        self.values.get(OsStr::new(name)).cloned()
    }

    #[cfg(test)]
    fn from_pairs(values: &[(&str, &str)]) -> Self {
        Self {
            values: values
                .iter()
                .map(|(name, value)| (OsString::from(name), OsString::from(value)))
                .collect(),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct ProcessInputs {
    pub(super) arguments: Vec<String>,
    pub(super) environment: Environment,
}

impl ProcessInputs {
    pub(super) fn capture() -> Self {
        Self {
            arguments: std::env::args().skip(1).collect(),
            environment: Environment::capture(),
        }
    }

    #[cfg(test)]
    pub(super) fn for_test(arguments: &[&str], values: &[(&str, &str)]) -> Self {
        Self {
            arguments: arguments.iter().map(|value| (*value).to_string()).collect(),
            environment: Environment::from_pairs(values),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct BootstrapConfig {
    pub(super) tokio_threads: Option<usize>,
    pub(super) log_filter: String,
}

impl BootstrapConfig {
    pub(super) fn from_inputs(inputs: &ProcessInputs) -> Self {
        let environment = &inputs.environment;
        Self {
            tokio_threads: environment
                .var("CELLD_TOKIO_THREADS")
                .ok()
                .and_then(|value| value.parse().ok())
                .filter(|workers| *workers > 0),
            log_filter: environment
                .var("RUST_LOG")
                .unwrap_or_else(|_| "info".to_string()),
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct ActorStartupConfig {
    pub(super) ttl_ms: u64,
    pub(super) lease_mode: NodeLeaseMode,
    lease_linger_ms: Option<u64>,
    pub(super) test_generation: Option<String>,
    pub(super) operation_deadline_ms: u64,
    pub(super) idle_evict_ms: Option<u64>,
    pub(super) pressure: PressureConfig,
    pub(super) max_outbound_websockets: usize,
    pub(super) ownership_on_evict: OwnershipOnEvict,
    pub(super) validate_invariants: bool,
    pub(super) alarm_resident_ms: u64,
}

impl ActorStartupConfig {
    pub(super) fn lease_linger_ms(&self, managed: bool) -> u64 {
        self.lease_linger_ms
            .unwrap_or(if managed { 0 } else { self.ttl_ms })
    }
}

#[derive(Clone, Debug)]
pub(super) struct LocalWorkerConfig {
    pub(super) script_path: String,
    pub(super) artifact_id: Option<String>,
    pub(super) do_classes: Vec<String>,
    pub(super) bindings: Vec<(String, String)>,
    pub(super) queue_bindings: Vec<(String, String)>,
    pub(super) queue_consumers: Vec<QueueConsumerConfig>,
    pub(super) queue_policies: Option<Vec<QueuePolicy>>,
}

#[derive(Clone, Debug)]
pub(super) struct StartupConfig {
    pub(super) actor: ActorStartupConfig,
    pub(super) max_resident: usize,
    pub(super) local_cache_max_bytes: Option<u64>,
    pub(super) fail_publish_once: bool,
    pub(super) node: String,
    pub(super) workers: usize,
    pub(super) max_activations: usize,
    pub(super) max_hibernations: usize,
    pub(super) data_dir: PathBuf,
    pub(super) queue_backend: QueueBackend,
    pub(super) queue_namespace: Option<String>,
    pub(super) max_cohosted: usize,
    pub(super) worker_loader_binding: Option<String>,
    pub(super) local_worker: Option<LocalWorkerConfig>,
    pub(super) embedded_control_binding: Option<String>,
    pub(super) output_gate: bool,
    pub(super) load_sample_period: Duration,
    pub(super) waker_tick_ms: u64,
    pub(super) queue_shutdown_grace: Duration,
}

impl StartupConfig {
    pub(super) fn from_inputs(inputs: &ProcessInputs) -> anyhow::Result<Self> {
        let environment = &inputs.environment;
        let workers = environment
            .var("CELLD_WORKERS")
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|workers| *workers > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(usize::from)
                    .unwrap_or(1)
            });
        let ttl_ms = environment
            .var("CELLD_TTL_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(10_000);
        let queue_backend = match environment.var("CELLD_QUEUE_BACKEND").ok().as_deref() {
            None | Some("") | Some("nats") => QueueBackend::Nats,
            Some("embedded") => QueueBackend::Embedded,
            Some(value) => {
                anyhow::bail!("CELLD_QUEUE_BACKEND must be `nats` or `embedded`, not {value:?}")
            }
        };
        let queue_namespace = nonempty(environment, "CELLD_QUEUE_NAMESPACE")
            .or_else(|| nonempty(environment, "CELLD_NATS_NAMESPACE"));
        let local_worker = local_worker_config(environment)?;
        let max_outbound_websockets = environment
            .var("CELLD_MAX_OUTBOUND_WEBSOCKETS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(DEFAULT_MAX_OUTBOUND_WEBSOCKETS);

        Ok(Self {
            actor: ActorStartupConfig {
                ttl_ms,
                lease_mode: match environment.var("CELLD_LAZY_NODE_LEASE").as_deref() {
                    Ok("on") => NodeLeaseMode::Lazy,
                    Ok("shadow") => NodeLeaseMode::Shadow,
                    _ => NodeLeaseMode::Continuous,
                },
                lease_linger_ms: environment
                    .var("CELLD_LEASE_LINGER_MS")
                    .ok()
                    .and_then(|value| value.parse().ok()),
                test_generation: environment.var("CELLD_TEST_GENERATION").ok(),
                operation_deadline_ms: environment
                    .var("CELLD_OPERATION_DEADLINE_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(DEFAULT_OPERATION_DEADLINE_MS),
                idle_evict_ms: positive_environment::<u64>(environment, "CELLD_IDLE_EVICT_S")?
                    .map(|seconds| seconds.saturating_mul(1_000)),
                pressure: pressure_config(environment)?,
                max_outbound_websockets,
                ownership_on_evict: ownership_on_evict(environment)?,
                validate_invariants: cfg!(debug_assertions)
                    || environment
                        .var("CELLD_VALIDATE")
                        .is_ok_and(|value| value != "0"),
                alarm_resident_ms: environment
                    .var("CELLD_ALARM_RESIDENT_MS")
                    .ok()
                    .and_then(|value| value.parse::<i64>().ok())
                    .unwrap_or(3_600_000)
                    .max(0) as u64,
            },
            max_resident: environment
                .var("CELLD_MAX_RESIDENT_CELLS")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(usize::MAX),
            local_cache_max_bytes: local_cache_max_bytes(environment)?,
            fail_publish_once: environment.var_os("CELLD_TEST_FAIL_PUBLISH_ONCE").is_some(),
            node: environment
                .var("CELLD_NODE")
                .unwrap_or_else(|_| random_node_session_id()),
            workers,
            max_activations: positive_environment::<usize>(environment, "CELLD_ACTIVATIONS")?
                .unwrap_or_else(|| workers.min(DEFAULT_MAX_CONCURRENT_ACTIVATIONS)),
            max_hibernations: positive_environment::<usize>(environment, "CELLD_HIBERNATIONS")?
                .unwrap_or(DEFAULT_MAX_CONCURRENT_HIBERNATIONS),
            data_dir: environment
                .var_os("CELLD_TEST_DATA_DIR")
                .or_else(|| environment.var_os("CELLD_WATCH"))
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    std::env::temp_dir().join(format!("celld-{}", std::process::id()))
                }),
            queue_backend,
            queue_namespace,
            max_cohosted: environment
                .var("CELLD_MAX_COHOSTED")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(8),
            worker_loader_binding: environment
                .var("CELLD_WORKER_LOADER")
                .ok()
                .filter(|name| !name.is_empty()),
            local_worker,
            embedded_control_binding: nonempty(environment, "CELLD_TEST_EMBEDDED_CONTROL_BINDING"),
            output_gate: environment.var("CELLD_OUTPUT_GATE").as_deref() != Ok("0"),
            load_sample_period: Duration::from_millis(
                environment
                    .var("CELLD_LOAD_SAMPLE_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(1_000),
            ),
            waker_tick_ms: positive_environment::<u64>(environment, "CELLD_WAKER_TICK_MS")?
                .unwrap_or(60_000),
            queue_shutdown_grace: Duration::from_secs(
                positive_environment::<u64>(environment, "CELLD_NATS_SHUTDOWN_GRACE_S")?
                    .unwrap_or(30),
            ),
        })
    }
}

fn local_worker_config(environment: &Environment) -> anyhow::Result<Option<LocalWorkerConfig>> {
    let Ok(script_path) = environment.var("CELLD_TEST_SCRIPT_PATH") else {
        return Ok(None);
    };
    let queue_consumers = match environment.var("CELLD_TEST_QUEUE_CONSUMERS") {
        Ok(value) if !value.trim().is_empty() => serde_json::from_str(&value)
            .map_err(|error| anyhow::anyhow!("decode CELLD_TEST_QUEUE_CONSUMERS: {error}"))?,
        _ => Vec::new(),
    };
    let queue_policies = match environment.var("CELLD_TEST_QUEUE_POLICIES") {
        Ok(value) if !value.trim().is_empty() => Some(
            serde_json::from_str(&value)
                .map_err(|error| anyhow::anyhow!("decode CELLD_TEST_QUEUE_POLICIES: {error}"))?,
        ),
        _ => None,
    };
    Ok(Some(LocalWorkerConfig {
        script_path,
        artifact_id: nonempty(environment, "CELLD_TEST_QUEUE_ARTIFACT_ID"),
        do_classes: environment
            .var("CELLD_TEST_DO_CLASSES")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .collect(),
        bindings: parse_bindings(environment, "CELLD_TEST_DO_BINDINGS"),
        queue_bindings: parse_bindings(environment, "CELLD_TEST_QUEUE_BINDINGS"),
        queue_consumers,
        queue_policies,
    }))
}

fn parse_bindings(environment: &Environment, name: &str) -> Vec<(String, String)> {
    environment
        .var(name)
        .unwrap_or_default()
        .split(',')
        .filter_map(|value| value.split_once('='))
        .map(|(name, target)| (name.trim().to_string(), target.trim().to_string()))
        .filter(|(name, target)| !name.is_empty() && !target.is_empty())
        .collect()
}

fn nonempty(environment: &Environment, name: &str) -> Option<String> {
    environment
        .var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
}

fn ownership_on_evict(environment: &Environment) -> anyhow::Result<OwnershipOnEvict> {
    match environment.var("CELLD_PRESSURE_OWNERSHIP") {
        Err(_) => Ok(OwnershipOnEvict::Release),
        Ok(value) => match value.trim() {
            "release" => Ok(OwnershipOnEvict::Release),
            "sticky" => Ok(OwnershipOnEvict::Sticky),
            other => anyhow::bail!(
                "CELLD_PRESSURE_OWNERSHIP must be `release` or `sticky`, not `{other}`"
            ),
        },
    }
}

fn pressure_config(environment: &Environment) -> anyhow::Result<PressureConfig> {
    let rss_high_bytes = match environment.var("CELLD_MAX_RSS_MB") {
        Err(_) => total_memory_bytes().map(|total| total / 5 * 4),
        Ok(value) => match value.trim().parse::<u64>() {
            Ok(0) => None,
            Ok(megabytes) => Some(megabytes.saturating_mul(1024 * 1024)),
            Err(error) => anyhow::bail!("CELLD_MAX_RSS_MB must be a number: {error}"),
        },
    };
    Ok(PressureConfig {
        rss_high_bytes,
        cpu_high_x100: positive_environment::<u64>(environment, "CELLD_MAX_CPU_PERCENT")?
            .map(|percent| percent.saturating_mul(100)),
    })
}

fn positive_environment<T>(environment: &Environment, name: &str) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr + Default + PartialOrd + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    let Ok(value) = environment.var(name) else {
        return Ok(None);
    };
    let parsed = value
        .trim()
        .parse::<T>()
        .map_err(|error| anyhow::anyhow!("{name} must be a positive number: {error}"))?;
    if parsed <= T::default() {
        anyhow::bail!("{name} must be greater than zero, not {parsed}");
    }
    Ok(Some(parsed))
}

fn local_cache_max_bytes(environment: &Environment) -> anyhow::Result<Option<u64>> {
    let Ok(value) = environment.var("CELLD_LOCAL_CACHE_MAX_BYTES") else {
        return Ok(Some(DEFAULT_LOCAL_CACHE_MAX_BYTES));
    };
    let bytes = value.trim().parse::<u64>().map_err(|error| {
        anyhow::anyhow!("CELLD_LOCAL_CACHE_MAX_BYTES must be a byte count: {error}")
    })?;
    Ok((bytes > 0).then_some(bytes))
}

fn random_node_session_id() -> String {
    let mut bytes = [0_u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    let suffix = bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("node_{suffix}")
}

/// Total memory this process may use: the cgroup limit when one applies
/// (containers), the machine otherwise.
#[cfg(target_os = "linux")]
fn total_memory_bytes() -> Option<u64> {
    for path in [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ] {
        if let Ok(raw) = std::fs::read_to_string(path) {
            if let Ok(limit) = raw.trim().parse::<u64>() {
                if limit < (1 << 50) {
                    return Some(limit);
                }
            }
        }
    }
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    let kb = meminfo
        .lines()
        .find(|line| line.starts_with("MemTotal:"))?
        .split_whitespace()
        .nth(1)?
        .parse::<u64>()
        .ok()?;
    Some(kb.saturating_mul(1024))
}

#[cfg(target_os = "macos")]
fn total_memory_bytes() -> Option<u64> {
    let mut size: u64 = 0;
    let mut len = std::mem::size_of::<u64>();
    let ok = unsafe {
        libc::sysctlbyname(
            c"hw.memsize".as_ptr(),
            (&raw mut size).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    (ok == 0 && size > 0).then_some(size)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn total_memory_bytes() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inputs(values: &[(&str, &str)]) -> ProcessInputs {
        ProcessInputs {
            arguments: Vec::new(),
            environment: Environment::from_pairs(values),
        }
    }

    #[test]
    fn queue_environment_is_snapshotted_with_documented_precedence() {
        let config = StartupConfig::from_inputs(&inputs(&[
            ("CELLD_QUEUE_BACKEND", "embedded"),
            ("CELLD_QUEUE_NAMESPACE", "primary"),
            ("CELLD_NATS_NAMESPACE", "fallback"),
        ]))
        .unwrap();
        assert_eq!(config.queue_backend, QueueBackend::Embedded);
        assert_eq!(config.queue_namespace.as_deref(), Some("primary"));
    }

    #[test]
    fn invalid_positive_setting_fails_during_snapshot_construction() {
        let error = StartupConfig::from_inputs(&inputs(&[("CELLD_ACTIVATIONS", "0")])).unwrap_err();
        assert_eq!(
            error.to_string(),
            "CELLD_ACTIVATIONS must be greater than zero, not 0"
        );
    }

    #[test]
    fn local_worker_contracts_are_parsed_without_runtime_io() {
        let config = StartupConfig::from_inputs(&inputs(&[
            ("CELLD_TEST_SCRIPT_PATH", "/tmp/index.js"),
            ("CELLD_TEST_DO_CLASSES", "Counter, Alarm"),
            ("CELLD_TEST_DO_BINDINGS", "COUNTER=Counter"),
            ("CELLD_TEST_QUEUE_BINDINGS", "JOBS=jobs"),
        ]))
        .unwrap();
        let worker = config.local_worker.unwrap();
        assert_eq!(worker.do_classes, ["Counter", "Alarm"]);
        assert_eq!(worker.bindings, [("COUNTER".into(), "Counter".into())]);
        assert_eq!(worker.queue_bindings, [("JOBS".into(), "jobs".into())]);
    }
}
