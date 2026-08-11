# Production NATS queues

celld queue bindings use NATS JetStream as a separate durable subsystem. The
fleet bucket does not automatically contain NATS queue payloads, DLQ records,
or delivery state and cannot restore them. A Task 3 workflow can reconstruct a
delivery signal when its authoritative job, payload or verified pointer, and
outbox intent are retained in Durable Object state; that does not make an
arbitrary NATS backlog recoverable. A production NATS deployment therefore
still needs its own availability, capacity, monitoring, and backup plan.

This runbook uses three Linux VMs in separate failure domains:

| VM | private names | services |
| --- | --- | --- |
| 1 | `nats-1.internal`, `celld-1.internal` | NATS 1, celld 1 |
| 2 | `nats-2.internal`, `celld-2.internal` | NATS 2, celld 2 |
| 3 | `nats-3.internal`, `celld-3.internal` | NATS 3, celld 3 |

Co-location is convenient, but NATS and celld must have separate service
units, users, data directories, and resource budgets. For a larger deployment,
put NATS on dedicated VMs without changing the celld configuration.

## Network and immutable choices

Allow these paths only on the private network:

| port | source | purpose |
| --- | --- | --- |
| 4222/TCP | celld nodes and operator hosts | TLS NATS clients |
| 6222/TCP | the three NATS nodes | TLS cluster routes |
| 8222/TCP | local monitoring agent only | NATS monitoring HTTP |
| 8080/TCP | ingress and celld peers | celld HTTP and peer traffic |

Use stable private DNS names in certificates and route configuration. Keep the
following choices stable for the lifetime of the queue data:

- the NATS account;
- `CELLD_NATS_NAMESPACE`;
- the logical names under `queues` in Wrangler configuration;
- each NATS server's `server_name` and JetStream `store_dir`.

Changing a namespace or account does not migrate data. It makes celld see a
different, initially empty set of streams.

## Capacity model

Each logical queue creates a primary stream and a DLQ stream. Both have the
declared `max_bytes` and use file storage. With R3 on exactly three servers,
each server normally holds one replica of both streams. A conservative
per-server disk budget is therefore:

```text
2 × sum(queue max_bytes) + 30–50% filesystem and maintenance headroom
```

For example, four queues capped at 10 GiB can require 80 GiB on every NATS VM
before headroom. Across the cluster, R3 stores about three physical copies.
Stream limits are ceilings, not preallocation, but the disk must be able to
reach them during a consumer outage. Use a dedicated filesystem and alert well
before it fills. `max_age_seconds` is a logical TTL enforced by celld when a
consumer claims a message; it is not JetStream's silent stream-deletion timer.
An expired message is durably copied to the DLQ with
`failure_kind=expired` before celld ACK-settles the source. A TTL queue
therefore requires a configured consumer, and an unavailable consumer can
retain over-age work until recovery. DLQ messages do not age out
automatically. Never count the celld S3 bucket as a queue backup.

There are three layers of limits:

1. The Wrangler project's `celld.queues` policy limits an individual queue.
2. `CELLD_NATS_POLICY_MAX_BYTES`, `CELLD_NATS_POLICY_MAX_MESSAGES`, and
   `CELLD_NATS_POLICY_MAX_AGE_S` prevent any project loaded by the fleet from
   requesting more than an operator-approved ceiling.
3. The NATS account claim and each server's `max_file_store` bound the whole
   account and host.

Keep the NATS account and host limits above the sum of allowed streams plus
headroom. A lower hidden platform limit makes publishes fail before the
application's advertised queue limit.

## TLS and credentials

Create a private CA and issue:

- one server certificate per NATS VM, with its private DNS name in the SAN;
- a client certificate for celld if mutual TLS is required;
- a separate certificate for monitoring and backup clients.

Use a NATS operator/account and issue a least-privilege `.creds` file for
celld. The account must have JetStream enabled and enough file storage,
streams, and consumers for the capacity model above. Follow the NATS
[decentralized authorization](https://docs.nats.io/running-a-nats-service/configuration/securing_nats/auth_intro/jwt)
and [account limits](https://docs.nats.io/running-a-nats-service/configuration/resource_management)
documentation to generate the operator, account, user, and resolver
configuration. Keep the account signing keys offline; a celld host needs only
its user credentials.

Install files with narrow permissions:

```text
/etc/nats/nats-server.conf       root:nats 0640
/etc/nats/auth.conf              root:nats 0640
/etc/nats/pki/ca.pem             root:nats 0644
/etc/nats/pki/nats-N.pem         root:nats 0640
/etc/nats/pki/nats-N-key.pem     root:nats 0640
/etc/celld/celld.env             root:celld 0640
/etc/celld/nats.creds            root:celld 0640
/etc/celld/pki/ca.pem            root:celld 0644
/etc/celld/pki/client.pem        root:celld 0640
/etc/celld/pki/client-key.pem    root:celld 0640
```

Do not put a token, user, or password in `CELLD_NATS_URLS`; URLs can appear in
process diagnostics. celld deliberately redacts URL credentials from its
logs, but a credentials file is easier to rotate and audit.

## NATS configuration

Start with this configuration on node 1. Replace the server name, certificate
files, and route list on nodes 2 and 3. Each route list can contain the other
two nodes.

```hcl
server_name: nats-1
listen: 0.0.0.0:4222
http: 127.0.0.1:8222

jetstream {
  store_dir: /var/lib/nats/jetstream
  max_file_store: 250GB
  max_memory_store: 1GB
}

# Generated operator/account resolver and authorization configuration.
include /etc/nats/auth.conf

tls {
  cert_file: /etc/nats/pki/nats-1.pem
  key_file: /etc/nats/pki/nats-1-key.pem
  ca_file: /etc/nats/pki/ca.pem
  verify: true
  timeout: 2
}

cluster {
  name: celld-queues
  listen: 0.0.0.0:6222
  routes: [
    tls://nats-2.internal:6222
    tls://nats-3.internal:6222
  ]
  tls {
    cert_file: /etc/nats/pki/nats-1.pem
    key_file: /etc/nats/pki/nats-1-key.pem
    ca_file: /etc/nats/pki/ca.pem
    verify: true
    timeout: 2
  }
}
```

Bind monitoring to loopback. If a collector is remote, proxy only the needed
monitoring endpoints over an authenticated private channel; the monitoring
port has no built-in authorization.

A minimal dedicated systemd unit is:

```ini
[Unit]
Description=NATS JetStream for celld queues
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=nats
Group=nats
ExecStart=/usr/local/bin/nats-server -c /etc/nats/nats-server.conf
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=2s
TimeoutStopSec=120s
LimitNOFILE=1048576
StateDirectory=nats

[Install]
WantedBy=multi-user.target
```

Validate each config with `nats-server -t -c /etc/nats/nats-server.conf`
before starting it. Start all three servers, then check locally on each VM:

```sh
curl --fail 'http://127.0.0.1:8222/healthz?js-enabled-only=true'
curl --fail 'http://127.0.0.1:8222/jsz?accounts=true&streams=true&consumers=true'
```

Do not create celld queue streams by hand. celld creates or validates their
complete configuration from deployment metadata.

## celld service

Use the same queue environment on every celld node. `/etc/celld/celld.env`
can contain:

```sh
CELLD_BUCKET=s3://production-celld
S3_ENDPOINT=https://OBJECT-STORE-ENDPOINT
AWS_REGION=auto
AWS_ACCESS_KEY_ID=REDACTED
AWS_SECRET_ACCESS_KEY=REDACTED

CELLD_NATS_URLS=tls://nats-1.internal:4222,tls://nats-2.internal:4222,tls://nats-3.internal:4222
CELLD_NATS_NAMESPACE=production-invoice-fleet
CELLD_NATS_REPLICAS=3
CELLD_NATS_CREDS_FILE=/etc/celld/nats.creds
CELLD_NATS_CA_FILE=/etc/celld/pki/ca.pem
CELLD_NATS_CLIENT_CERT_FILE=/etc/celld/pki/client.pem
CELLD_NATS_CLIENT_KEY_FILE=/etc/celld/pki/client-key.pem

CELLD_NATS_PENDING_BYTES=67108864
CELLD_NATS_PUBLISH_CONCURRENCY=32
CELLD_QUEUE_PUBLISH_DEADLINE_MS=180000
CELLD_NATS_ACK_WAIT_S=60
CELLD_NATS_SHUTDOWN_GRACE_S=30
CELLD_NATS_POLICY_MAX_BYTES=107374182400
CELLD_NATS_POLICY_MAX_MESSAGES=10000000
CELLD_NATS_POLICY_MAX_AGE_S=2592000
```

Leave `CELLD_NATS_ALLOW_INSECURE` unset. If mutual TLS is not part of the
server policy, omit both client certificate variables but retain the CA and
credentials file.

`CELLD_QUEUE_PUBLISH_DEADLINE_MS` is one absolute deadline for local
admission, JetStream ACK retries, lifecycle materialization, and binding result
delivery. Size it above the measured activation SLO but below the caller's own
request budget. A timeout is retryable and can be ambiguous if JetStream made
the message durable before consumer activation; callers that retry must reuse
the same idempotency key.

Use a per-node `CELLD_ADVERTISE` in a systemd drop-in, and this common unit:

```ini
[Unit]
Description=celld
After=network-online.target nats-server.service
Wants=network-online.target

[Service]
Type=simple
User=celld
Group=celld
EnvironmentFile=/etc/celld/celld.env
Environment=CELLD_WATCH=/var/lib/celld/state
ExecStart=/usr/local/bin/celld --listen 0.0.0.0:8080
Restart=on-failure
RestartSec=2s
TimeoutStopSec=45s
LimitNOFILE=1048576
StateDirectory=celld

[Install]
WantedBy=multi-user.target
```

For example, node 1's drop-in contains:

```ini
[Service]
Environment=CELLD_ADVERTISE=celld-1.internal:8080
```

`TimeoutStopSec` must be longer than `CELLD_NATS_SHUTDOWN_GRACE_S`. SIGTERM
stops accepting work, sends in-progress messages back for redelivery, drains
publisher tasks, and then exits.

## Application limits and startup

Declare every producer and consumer with an explicit application limit:

```json
{
  "queues": {
    "producers": [
      { "binding": "TASKS", "queue": "invoice-analysis-v3" }
    ],
    "consumers": [
      {
        "queue": "invoice-analysis-v3",
        "max_batch_size": 10,
        "max_batch_timeout": 2,
        "max_retries": 3
      }
    ]
  },
  "celld": {
    "queues": {
      "invoice-analysis-v3": {
        "max_bytes": 10737418240,
        "max_messages": 1000000,
        "max_age_seconds": 604800
      }
    }
  }
}
```

Omitting a policy uses 10 GiB and 1,000,000 messages with no age expiry.
Explicit limits make capacity review and disk planning visible in code.
Primary streams use `DiscardNew`: at a limit, the producer receives retryable
`QueueError` code `QUEUE_FULL`; celld never silently deletes old work to admit
new work. Queue status and OpenMetrics sample primary and DLQ byte/message
ratios independently, report remaining recovery headroom, and classify
pressure as warning at 70%, critical at 90%, and exhausted at the declared
limit. The alert is edge-triggered, so monitoring should evaluate the gauges
rather than depend on repeated log lines.

When `max_age_seconds` is configured, the queue must also appear in
`queues.consumers`. celld deliberately provisions the physical JetStream
stream without native max-age deletion so every expiry has a per-message
terminal record. Size capacity for the oldest plausible consumer outage;
logical TTL does not create disk headroom while delivery is unavailable.

Deploy first, generate and review an exact `celld queues plan`, and apply it
with short-lived provisioning credentials using `celld queues reconcile`.
Production celld nodes default to `CELLD_NATS_MODE=runtime`: they validate the
streams and consumer but do not create or modify them. Restart nodes only
after reconciliation so they load the new deployment and validate its queue
generation. See [Task 2](queues/02-provisioning-credentials.md) for the plan,
diff, permission-generation, and rotation contract.

Run diagnostics with the same service environment:

```sh
sudo -u celld sh -c '
  set -a
  . /etc/celld/celld.env
  exec /usr/local/bin/celld diagnose
'
```

The NATS part checks the authenticated/TLS connection, JetStream account,
discovered cluster size, every queue and DLQ stream, and every existing durable
consumer in the configured namespace. It fails if a RAFT group has no leader,
has the wrong replica count, or has an offline, stale, or lagging replica. It
also reports consumer ACK-pending and redelivery counts. Probe each celld
node's `/__celld/live` for process responsiveness and `/__celld/ready` for
traffic admission. `/__celld/health` remains the compatibility aggregate;
queue connectivity and supervised-component state participate in readiness.

## Monitoring and alerts

Use the official NATS Prometheus exporter or collect the loopback monitoring
endpoints. At minimum, alert on:

- JetStream metadata or stream leader missing;
- any R3 replica offline, not current, or persistently lagging;
- filesystem use above 70% (warning) and 85% (critical);
- stream bytes or messages above 70% and 90% of its declared limit;
- sustained consumer ACK-pending or redelivery growth;
- JetStream API errors, publish ACK latency, final consumer ACK-confirmation
  latency/failures, and `QUEUE_FULL` responses;
- stale `celld_queue_capacity_sample_age_seconds`, nonzero warning/critical
  `celld_queue_capacity_pressure`, low
  `celld_queue_capacity_headroom_ratio`, and changes in
  `celld_queue_terminal_records_total` split by `expiry` versus `dlq`;
- growth in `celld_queue_dependency_failures_total`, labeled by component,
  queue, and error class;
- a non-200 celld `/__celld/ready` response, a failed `/__celld/live` probe,
  or a queue component heartbeat approaching its fatal deadline;
- `queue_health_failed`, `queue_publish_retry`, `queue_capacity_rejected`,
  `queue_dlq_publish_failed`, and `queue_ack_confirmation_failed` log events.

Track primary and DLQ streams separately. A growing DLQ is a correctness or
handler problem even when the primary queue is healthy.

## Backup and restore

R3 survives one server loss; it is not a backup against operator error,
credential compromise, application bugs, or loss of the whole cluster.

- Back up the NATS operator/account configuration, account signing material,
  TLS CA, and server configuration through the secret-management system.
- Use JetStream's stream snapshot/restore API or `nats stream backup` for every
  primary and DLQ stream. Do not copy a live `store_dir` with ordinary file
  tools.
- Back up the celld bucket independently; it contains application code and
  Durable Object state, but no queue payloads.
- Encrypt backups, retain multiple generations outside the three VMs, and run
  a restore drill into an isolated NATS account and namespace.

Before restoring, stop publishers and consumers. Restore both streams for a
logical queue, confirm leaders and replicas are current, start only consumers,
check duplicate-safe processing, and then reopen producers. Because delivery
is at least once, a restore can replay work that the application previously
completed.

## Rolling maintenance

Change one NATS member at a time:

1. Run `celld diagnose` and require every R3 stream to be current.
2. Stop celld on that VM with SIGTERM and wait for its graceful exit.
3. Stop the NATS member. Confirm the remaining cluster elects leaders and
   queue processing continues.
4. Upgrade or maintain the VM without changing `server_name` or `store_dir`.
5. Start NATS and wait until all replicas are current.
6. Start celld, check `/__celld/health`, and rerun `celld diagnose`.
7. Continue to the next VM only after the cluster is fully current.

Never stop a second NATS member while the first is absent or catching up. Test
the exact NATS and celld versions in staging before a rolling upgrade.

## Cleaning up prototype v1 streams

`queues-nats-v2` uses one `CELLD_Q_…` and one `CELLD_DLQ_…` stream per logical
queue. Prototype v1 stream data is not migrated automatically.

1. Stop old publishers.
2. List streams and inspect their subjects, message counts, consumers, and
   ACK-pending state.
3. Drain every legacy stream or deliberately replay it through an idempotent
   consumer.
4. Take a named backup of each exact stream.
5. Delete legacy streams one exact name at a time only after the v2 producer,
   consumer, DLQ, and restore path have been verified.

Do not use a wildcard deletion command. Keep the backups through at least one
full retention and incident-response window.

## Current boundary

The NATS backend now includes supervised runtime tasks, least-privilege
plan/reconcile operation, native Worker `queue()` dispatch, signed distributed
queue control, resumable lifecycle/hibernation commands, explicit
capacity/expiry accounting, local TLS/R3 fault tests, and a Task 3
transactional workflow reference. The Wrangler deployment policy is still the
celld-facing quota API. There is no hosted multi-tenant queue control plane,
dynamic quota endpoint, or Worker DLQ binding. Automated stream hibernation
remains disabled. IQ-008’s local R1/R3 transition-fault matrix now passes,
including restored-primary leader loss, same-operation/same-generation resume,
and exact 100-publisher settlement. The remaining gates are a
production-shaped observe-only/dormant soak, explicit activation/backlog SLOs,
and independent-machine evidence against the intended object store.

Task 3 is an application pattern rather than a generic managed outbox. Its
authoritative workflow state can rebuild delivery signals, but NATS-only
payload, ordering, attempt, and DLQ history remain NATS data unless the
application deliberately retains them elsewhere. The required three-machine
failure-domain gate has also not been run; local R3 processes do not prove
independent disks or zones.

The [production-readiness overview](queues/README.md) records implemented and
pending work, and the [implementation audit](queues/IMPLEMENTATION-AUDIT.md)
maps every Task 1–6 acceptance criterion to current evidence. An optional
experimental embedded backend stores queue state in Durable Object SQLite and
the fleet bucket; it has a substantially lower measured throughput envelope
and is not a drop-in production replacement for JetStream.
