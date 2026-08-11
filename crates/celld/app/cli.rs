// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Command-line parsing and help rendering for the celld executable.

use super::config::ProcessInputs;

pub(super) struct Settings {
    pub(super) control_plane: bool,
    pub(super) bucket: Option<String>,
    pub(super) load_deployment: bool,
    pub(super) endpoint: Option<String>,
    pub(super) region: String,
    pub(super) listen: crate::startup::Listen,
    pub(super) advertise: Option<String>,
    pub(super) unsafe_public_advertise: bool,
}

pub(super) enum Action {
    Run(Settings),
    Diagnose {
        settings: Settings,
        peers: Vec<String>,
    },
    Deploy(Vec<String>),
    Connect(Vec<String>),
    Credentials(Vec<String>),
    Token(Vec<String>),
    Disconnect(Vec<String>),
    Queues(Vec<String>),
    Help,
    Version,
}

pub(super) fn action_from_process(inputs: &ProcessInputs) -> anyhow::Result<Action> {
    let mut arguments = inputs.arguments.clone();
    if let Some(action) = arguments.first().map(String::as_str) {
        let arguments = arguments[1..].to_vec();
        match action {
            "deploy" => return Ok(Action::Deploy(arguments)),
            "connect" => return Ok(Action::Connect(arguments)),
            "credentials" => return Ok(Action::Credentials(arguments)),
            "token" => return Ok(Action::Token(arguments)),
            "disconnect" => return Ok(Action::Disconnect(arguments)),
            "queues" => return Ok(Action::Queues(arguments)),
            _ => {}
        }
    }
    let diagnose = arguments.first().is_some_and(|value| value == "diagnose");
    if diagnose {
        arguments.remove(0);
    }
    if matches!(
        arguments.first().map(String::as_str),
        Some("--help" | "-h" | "help")
    ) {
        return Ok(Action::Help);
    }
    if matches!(
        arguments.first().map(String::as_str),
        Some("--version" | "-V" | "version")
    ) {
        return Ok(Action::Version);
    }
    let env = |name: &str| {
        inputs
            .environment
            .var(name)
            .ok()
            .filter(|value| !value.trim().is_empty())
    };
    let celld_bucket = env("CELLD_BUCKET");
    let fixture_bucket = env("CELLD_TEST_BUCKET");
    let control_plane = match env("CELLD_CLOUD").as_deref() {
        Some(value) if value.eq_ignore_ascii_case("on") => true,
        Some(value) if value.eq_ignore_ascii_case("off") => false,
        Some(value) => anyhow::bail!("CELLD_CLOUD must be `on` or `off`, not {value:?}"),
        None => false,
    };
    let configured_listen = env("CELLD_ADDR");
    if !diagnose
        && arguments.is_empty()
        && !control_plane
        && celld_bucket.is_none()
        && fixture_bucket.is_none()
        && configured_listen.is_none()
    {
        return Ok(Action::Help);
    }
    let mut listen_configured = configured_listen.is_some();
    let mut peers = Vec::new();
    let mut settings = Settings {
        control_plane,
        bucket: fixture_bucket
            .or_else(|| celld_bucket.clone())
            .map(|value| value.trim_start_matches("s3://").to_string()),
        load_deployment: celld_bucket.is_some(),
        endpoint: env("S3_ENDPOINT"),
        region: env("AWS_REGION")
            .or_else(|| env("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|| "us-east-1".to_string()),
        // This placeholder is resolved after command-line mode flags. An
        // explicit environment or CLI address always wins; otherwise managed
        // mode selects the first free demo port and standalone uses 8080,
        // matching celld's listener contract.
        listen: configured_listen
            .map(crate::startup::Listen::Explicit)
            .unwrap_or(crate::startup::Listen::AutoLoopback),
        advertise: env("CELLD_ADVERTISE"),
        unsafe_public_advertise: match env("CELLD_UNSAFE_PUBLIC_ADVERTISE").as_deref() {
            Some(value) if value.eq_ignore_ascii_case("on") => true,
            Some(value) if value.eq_ignore_ascii_case("off") => false,
            Some(value) => {
                anyhow::bail!("CELLD_UNSAFE_PUBLIC_ADVERTISE must be `on` or `off`, not {value:?}")
            }
            None => false,
        },
    };
    let mut args = arguments.into_iter();
    while let Some(argument) = args.next() {
        match argument.as_str() {
            "--control-plane" => settings.control_plane = true,
            "--bucket" => {
                let bucket = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--bucket requires a value"))?;
                settings.bucket = Some(bucket.trim_start_matches("s3://").to_string());
                settings.load_deployment = true;
            }
            "--endpoint" => {
                settings.endpoint = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--endpoint requires a value"))?,
                );
            }
            "--region" => {
                settings.region = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--region requires a value"))?;
            }
            "--listen" => {
                settings.listen = crate::startup::Listen::Explicit(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--listen requires a value"))?,
                );
                listen_configured = true;
            }
            "--advertise" => {
                settings.advertise = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--advertise requires a value"))?,
                );
            }
            "--unsafe-public-advertise" => settings.unsafe_public_advertise = true,
            "--peer" if diagnose => {
                let peer = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--peer requires a node-session ID"))?;
                crate::startup::validate_peer_id(&peer)?;
                peers.push(peer);
            }
            "--no-control-plane" => settings.control_plane = false,
            other => {
                anyhow::bail!("unknown command or option: {other}; run `celld --help` for usage")
            }
        }
    }
    if !listen_configured {
        settings.listen = if settings.control_plane {
            crate::startup::Listen::AutoLoopback
        } else {
            crate::startup::Listen::Explicit("127.0.0.1:8080".to_string())
        };
    }
    Ok(if diagnose {
        Action::Diagnose { settings, peers }
    } else {
        Action::Run(settings)
    })
}

pub(super) fn print_help() {
    println!(
        r#"celld — self-hosted, distributed Durable Objects

USAGE:
  celld --bucket s3://NAME [OPTIONS]
  celld deploy [PROJECT] --bucket s3://NAME [OPTIONS]
  celld diagnose --bucket s3://NAME [OPTIONS] [--peer NODE_ID]...
  celld queues COMMAND [OPTIONS]

Production install: celld --bucket s3://NAME [OPTIONS]

OPTIONS:
  --bucket s3://NAME     Fleet bucket; uses the standard AWS credential chain
  --endpoint URL         Optional S3-compatible endpoint
  --region REGION        Storage region (default: AWS_REGION or us-east-1)
  --listen IP:PORT       Listener; explicit conflicts fail (default: 127.0.0.1:8080)
  --advertise ADDR:PORT  Address peers can reach: IP:PORT or HOST:PORT
                         (required when --listen is 0.0.0.0 or ::)
  --peer NODE_ID         Diagnose one node with a signed direct probe; repeatable
  --unsafe-public-advertise
                         Permit a public peer IP without built-in TLS
  -h, --help             Show this help
  -V, --version          Show the celld version

ENVIRONMENT:
  CELLD_BUCKET                    Fleet bucket; same as --bucket
  S3_ENDPOINT                     S3-compatible endpoint; same as --endpoint
  AWS_REGION, AWS_DEFAULT_REGION  Storage region (default: us-east-1)
  AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN
                                  Explicit credentials in the standard AWS chain
  CELLD_ADDR                      Listener; same as --listen
  CELLD_ADVERTISE                 Peer-reachable address; same as --advertise
  CELLD_UNSAFE_PUBLIC_ADVERTISE   `on` permits a literal public peer IP
  CELLD_NODE                      Node-session ID (default: generated)
  CELLD_WATCH                     Local SQLite/replication working directory
  CELLD_ESBUILD                   Override esbuild executable path
  CELLD_WORKERS                   Stateless Worker pool size
  CELLD_ACTIVATIONS               Concurrent cold activations
  CELLD_HIBERNATIONS              Concurrent evictions (default: 4)
  CELLD_MAX_COHOSTED              Service-binding isolate limit (default: 8)
  CELLD_VARS_FILE, CELLD_VAR_*    Worker variable overrides
  CELLD_ASSET_CACHE_DIR           Downloaded static-asset cache directory
  CELLD_ASSET_CACHE_BYTES         Asset cache limit

NATS QUEUES (EXPERIMENTAL):
  CELLD_NATS_URLS                 Comma-separated NATS seed URLs (required in production)
  CELLD_NATS_URL                  Single-server local compatibility alias
  CELLD_NATS_NAMESPACE            Stable fleet namespace (required in production)
  CELLD_NATS_REPLICAS             JetStream replicas per stream (default: 3)
  CELLD_NATS_CREDS_FILE           NATS credentials file
  CELLD_NATS_CA_FILE              Private TLS CA certificate bundle
  CELLD_NATS_CLIENT_CERT_FILE     mTLS client certificate; requires client key
  CELLD_NATS_CLIENT_KEY_FILE      mTLS client key; requires client certificate
  CELLD_NATS_ALLOW_INSECURE       `on` permits non-TLS NATS in production
  CELLD_NATS_PENDING_BYTES        Per-process pending publish bytes (default: 64 MiB)
  CELLD_NATS_PUBLISH_CONCURRENCY  Concurrent persistence ACKs (default: 32)
  CELLD_QUEUE_PUBLISH_DEADLINE_MS Whole publish/materialization deadline (default: 180000)
  CELLD_NATS_ACK_WAIT_S           Consumer ACK deadline (default: 60)
  CELLD_QUEUE_HANDLER_BUDGET_S    Native queue event budget (default: 900)
  CELLD_NATS_SHUTDOWN_GRACE_S     Queue shutdown grace period (default: 30)
  CELLD_NATS_POLICY_MAX_BYTES     Operator ceiling for a queue's max_bytes
  CELLD_NATS_POLICY_MAX_MESSAGES  Operator ceiling for a queue's max_messages
  CELLD_NATS_POLICY_MAX_AGE_S     Operator ceiling for max_age_seconds

TUNING:
  CELLD_TTL_MS                    Node lease lifetime (default: 10000)
  CELLD_IDLE_EVICT_S              Idle-cell eviction age (default: 300)
  CELLD_LOCAL_CACHE_MAX_BYTES     Hibernated SQLite cache limit (default: 2 GiB; 0 disables)
  CELLD_MAX_RESIDENT_CELLS        Resident-cell hard cap, enforced at admission
  CELLD_RESIDENT_LOW_WATER        Deprecated and ignored
  CELLD_PRESSURE_OWNERSHIP        release to rebalance, sticky to cache locally
  CELLD_MAX_RSS_MB                RSS shed threshold (default: 80% of memory; 0 disables)
  CELLD_MAX_CPU_PERCENT           CPU pressure-shedding threshold
  CELLD_ALARM_RESIDENT_MS         Near-alarm residency window
  CELLD_WAKER_TICK_MS             Orphan-alarm scan interval
  CELLD_V8_HEAP_LIMIT_MB          Per-isolate V8 heap limit
  CELLD_FETCH_TIMEOUT_S           Outbound fetch timeout
  CELLD_HANDLER_BUDGET_S          JavaScript handler budget
  CELLD_TOKIO_THREADS             Tokio runtime worker threads
  RUST_LOG                        Runtime log filter (default: info)

EXPERIMENTAL:
  CELLD_WORKER_LOADER             Worker Loader binding name for Code Mode
  CELLD_AI_BINDING, CELLD_AI_URL  AI binding name and endpoint

Documentation: https://celld.dev/docs"#
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_configuration_selects_help() {
        assert!(matches!(
            action_from_process(&ProcessInputs::for_test(&[], &[])).unwrap(),
            Action::Help
        ));
    }

    #[test]
    fn command_line_values_override_the_environment_snapshot() {
        let action = action_from_process(&ProcessInputs::for_test(
            &[
                "--bucket",
                "s3://cli",
                "--region",
                "cli-region",
                "--listen",
                "127.0.0.1:9000",
            ],
            &[
                ("CELLD_BUCKET", "s3://environment"),
                ("AWS_REGION", "environment-region"),
            ],
        ))
        .unwrap();
        let Action::Run(settings) = action else {
            panic!("expected run action");
        };
        assert_eq!(settings.bucket.as_deref(), Some("cli"));
        assert_eq!(settings.region, "cli-region");
        assert_eq!(
            settings.listen,
            crate::startup::Listen::Explicit("127.0.0.1:9000".to_string())
        );
    }

    #[test]
    fn invalid_cloud_mode_is_rejected_before_dispatch() {
        let error = action_from_process(&ProcessInputs::for_test(
            &[],
            &[("CELLD_CLOUD", "sometimes")],
        ))
        .err()
        .expect("invalid mode should fail");
        assert_eq!(
            error.to_string(),
            "CELLD_CLOUD must be `on` or `off`, not \"sometimes\""
        );
    }
}
