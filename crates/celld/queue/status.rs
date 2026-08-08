// Copyright 2026 Deno Land Inc. Apache-2.0 license.

use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
pub const HEARTBEAT_DEADLINE: Duration = Duration::from_secs(10);
pub const PROBE_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueComponentKind {
    Publisher,
    Connectivity,
    Lifecycle,
    Consumer,
}

impl QueueComponentKind {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Publisher => "publisher",
            Self::Connectivity => "connectivity",
            Self::Lifecycle => "lifecycle",
            Self::Consumer => "consumer",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct QueueComponentId {
    pub kind: QueueComponentKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue: Option<String>,
}

impl QueueComponentId {
    pub fn publisher() -> Self {
        Self {
            kind: QueueComponentKind::Publisher,
            queue: None,
        }
    }

    pub fn connectivity() -> Self {
        Self {
            kind: QueueComponentKind::Connectivity,
            queue: None,
        }
    }

    pub fn consumer(queue: impl Into<String>) -> Self {
        Self {
            kind: QueueComponentKind::Consumer,
            queue: Some(queue.into()),
        }
    }

    pub fn lifecycle() -> Self {
        Self {
            kind: QueueComponentKind::Lifecycle,
            queue: None,
        }
    }

    pub fn display_name(&self) -> String {
        match &self.queue {
            Some(queue) => format!("{}:{queue}", self.kind.label()),
            None => self.kind.label().to_string(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueComponentState {
    Starting,
    Idle,
    Pulling,
    Publishing,
    Dispatching,
    Settling,
    DependencyUnavailable,
    Stopping,
    Fatal,
}

impl QueueComponentState {
    fn label(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Idle => "idle",
            Self::Pulling => "pulling",
            Self::Publishing => "publishing",
            Self::Dispatching => "dispatching",
            Self::Settling => "settling",
            Self::DependencyUnavailable => "dependency_unavailable",
            Self::Stopping => "stopping",
            Self::Fatal => "fatal",
        }
    }

    fn ready(self) -> bool {
        matches!(
            self,
            Self::Idle | Self::Pulling | Self::Publishing | Self::Dispatching | Self::Settling
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueueErrorClass {
    None,
    Connectivity,
    Authorization,
    Timeout,
    Capacity,
    Internal,
}

#[derive(Clone)]
pub struct QueueComponentReporter {
    status: QueueRuntimeStatus,
    id: QueueComponentId,
    generation: u64,
}

#[derive(Debug, Clone)]
struct ComponentEntry {
    generation: u64,
    state: QueueComponentState,
    started_at: Instant,
    last_control_progress: Instant,
    phase_started_at: Instant,
    phase_deadline: Option<Instant>,
    in_flight: usize,
    last_error_class: QueueErrorClass,
    unexpected_exits: u64,
}

#[derive(Debug, Default)]
struct RuntimeFlags {
    stopping: bool,
    fatal: Option<(String, String)>,
    nats_connected: bool,
    last_probe: Option<(Instant, bool)>,
    probe_duration: Duration,
    probe_histogram: Histogram,
}

#[derive(Clone, Debug, Default)]
struct Histogram {
    count: u64,
    sum: f64,
    buckets: [u64; HISTOGRAM_BUCKETS.len()],
}

#[derive(Clone, Debug, Default)]
struct AckConfirmationHistogram {
    count: u64,
    sum: f64,
    buckets: [u64; ACK_CONFIRMATION_HISTOGRAM_BUCKETS.len()],
}

const HISTOGRAM_BUCKETS: [f64; 16] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
    60.0,
];

// A confirmed JetStream ACK is normally much faster than the other queue
// operations measured above, especially on loopback. Keep a dedicated set of
// sub-millisecond buckets so p50/p95/p99 remain useful without adding those
// buckets to every queue histogram.
const ACK_CONFIRMATION_HISTOGRAM_BUCKETS: [f64; 24] = [
    0.000025, 0.00005, 0.000075, 0.0001, 0.00015, 0.0002, 0.0003, 0.0005, 0.00075, 0.001, 0.0015,
    0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

impl Histogram {
    fn observe(&mut self, duration: Duration) {
        let value = duration.as_secs_f64();
        self.count = self.count.saturating_add(1);
        self.sum += value;
        for (bucket, upper) in self.buckets.iter_mut().zip(HISTOGRAM_BUCKETS) {
            if value <= upper {
                *bucket = bucket.saturating_add(1);
            }
        }
    }
}

impl AckConfirmationHistogram {
    fn observe(&mut self, duration: Duration) {
        let value = duration.as_secs_f64();
        self.count = self.count.saturating_add(1);
        self.sum += value;
        for (bucket, upper) in self
            .buckets
            .iter_mut()
            .zip(ACK_CONFIRMATION_HISTOGRAM_BUCKETS)
        {
            if value <= upper {
                *bucket = bucket.saturating_add(1);
            }
        }
    }
}

#[derive(Debug)]
struct ActivePublish {
    started_at: Instant,
    bytes: usize,
    in_flight: bool,
}

#[derive(Debug, Default)]
struct QueueMetricState {
    active_publishes: BTreeMap<String, ActivePublish>,
    publish_requests: BTreeMap<(String, &'static str), u64>,
    publish_messages: BTreeMap<(String, &'static str), u64>,
    publish_ack_duration: BTreeMap<String, Histogram>,
    publish_end_to_end: BTreeMap<(String, &'static str), Histogram>,
    consumer_batches: BTreeMap<(String, &'static str), u64>,
    consumer_handler_duration: BTreeMap<(String, &'static str), Histogram>,
    consumer_progress_acks: BTreeMap<(String, &'static str), u64>,
    consumer_acks: BTreeMap<(String, &'static str, &'static str), u64>,
    consumer_ack_confirmation: BTreeMap<(String, &'static str), AckConfirmationHistogram>,
    consumer_in_flight: BTreeMap<String, (usize, Option<Instant>)>,
}

#[derive(Debug)]
struct QueueRuntimeInner {
    backend: &'static str,
    started_at: Instant,
    components: Mutex<BTreeMap<QueueComponentId, ComponentEntry>>,
    flags: Mutex<RuntimeFlags>,
    metrics: Mutex<QueueMetricState>,
}

#[derive(Clone, Debug)]
pub struct QueueRuntimeStatus {
    inner: Arc<QueueRuntimeInner>,
}

pub(crate) struct QueueRequestMetricGuard {
    status: QueueRuntimeStatus,
    id: String,
    finished: bool,
}

#[derive(Debug, Serialize)]
struct StatusComponent {
    component: String,
    generation: u64,
    state: QueueComponentState,
    uptime_ms: u64,
    heartbeat_age_ms: u64,
    phase_age_ms: u64,
    phase_deadline_remaining_ms: Option<u64>,
    in_flight: usize,
    last_error_class: QueueErrorClass,
    unexpected_exits: u64,
}

impl QueueRuntimeStatus {
    pub fn new() -> Self {
        Self::new_for_backend("nats")
    }

    pub fn new_for_backend(backend: &'static str) -> Self {
        Self {
            inner: Arc::new(QueueRuntimeInner {
                backend,
                started_at: Instant::now(),
                components: Mutex::new(BTreeMap::new()),
                flags: Mutex::new(RuntimeFlags::default()),
                metrics: Mutex::new(QueueMetricState::default()),
            }),
        }
    }

    pub(super) fn backend(&self) -> &'static str {
        self.inner.backend
    }

    pub fn register(&self, id: QueueComponentId) -> QueueComponentReporter {
        let now = Instant::now();
        let mut components = self.inner.components.lock().expect("queue status poisoned");
        let generation = components
            .get(&id)
            .map_or(1, |entry| entry.generation.saturating_add(1));
        components.insert(
            id.clone(),
            ComponentEntry {
                generation,
                state: QueueComponentState::Starting,
                started_at: now,
                last_control_progress: now,
                phase_started_at: now,
                phase_deadline: Some(now + HEARTBEAT_DEADLINE),
                in_flight: 0,
                last_error_class: QueueErrorClass::None,
                unexpected_exits: 0,
            },
        );
        QueueComponentReporter {
            status: self.clone(),
            id,
            generation,
        }
    }

    pub fn set_connected(&self, connected: bool) {
        self.inner
            .flags
            .lock()
            .expect("queue flags poisoned")
            .nats_connected = connected;
    }

    pub fn record_probe(&self, ok: bool, duration: Duration) {
        let mut flags = self.inner.flags.lock().expect("queue flags poisoned");
        flags.last_probe = Some((Instant::now(), ok));
        flags.probe_duration = duration;
        flags.probe_histogram.observe(duration);
    }

    pub(crate) fn begin_publish_request(
        &self,
        id: String,
        bytes: usize,
    ) -> QueueRequestMetricGuard {
        self.inner
            .metrics
            .lock()
            .expect("queue metrics poisoned")
            .active_publishes
            .insert(
                id.clone(),
                ActivePublish {
                    started_at: Instant::now(),
                    bytes,
                    in_flight: false,
                },
            );
        QueueRequestMetricGuard {
            status: self.clone(),
            id,
            finished: false,
        }
    }

    pub(crate) fn record_publish_request(
        &self,
        queue: &str,
        _messages: usize,
        outcome: &'static str,
        duration: Duration,
    ) {
        let mut metrics = self.inner.metrics.lock().expect("queue metrics poisoned");
        increment(
            &mut metrics.publish_requests,
            (queue.to_string(), outcome),
            1,
        );
        metrics
            .publish_end_to_end
            .entry((queue.to_string(), outcome))
            .or_default()
            .observe(duration);
    }

    pub(crate) fn record_publish_messages(
        &self,
        queue: &str,
        messages: usize,
        outcome: &'static str,
    ) {
        increment(
            &mut self
                .inner
                .metrics
                .lock()
                .expect("queue metrics poisoned")
                .publish_messages,
            (queue.to_string(), outcome),
            messages.try_into().unwrap_or(u64::MAX),
        );
    }

    pub(crate) fn record_publish_message(&self, queue: &str, outcome: &'static str) {
        increment(
            &mut self
                .inner
                .metrics
                .lock()
                .expect("queue metrics poisoned")
                .publish_messages,
            (queue.to_string(), outcome),
            1,
        );
    }

    pub(crate) fn record_publish_ack(&self, queue: &str, duration: Duration) {
        self.inner
            .metrics
            .lock()
            .expect("queue metrics poisoned")
            .publish_ack_duration
            .entry(queue.to_string())
            .or_default()
            .observe(duration);
    }

    pub(crate) fn record_consumer_batch(&self, queue: &str, outcome: &'static str) {
        increment(
            &mut self
                .inner
                .metrics
                .lock()
                .expect("queue metrics poisoned")
                .consumer_batches,
            (queue.to_string(), outcome),
            1,
        );
    }

    pub(crate) fn record_handler_duration(
        &self,
        queue: &str,
        outcome: &'static str,
        duration: Duration,
    ) {
        self.inner
            .metrics
            .lock()
            .expect("queue metrics poisoned")
            .consumer_handler_duration
            .entry((queue.to_string(), outcome))
            .or_default()
            .observe(duration);
    }

    pub(crate) fn record_progress_ack(&self, queue: &str, outcome: &'static str) {
        increment(
            &mut self
                .inner
                .metrics
                .lock()
                .expect("queue metrics poisoned")
                .consumer_progress_acks,
            (queue.to_string(), outcome),
            1,
        );
    }

    pub(crate) fn record_consumer_ack(
        &self,
        queue: &str,
        kind: &'static str,
        outcome: &'static str,
    ) {
        increment(
            &mut self
                .inner
                .metrics
                .lock()
                .expect("queue metrics poisoned")
                .consumer_acks,
            (queue.to_string(), kind, outcome),
            1,
        );
    }

    pub(crate) fn record_ack_confirmation(
        &self,
        queue: &str,
        outcome: &'static str,
        duration: Duration,
    ) {
        self.inner
            .metrics
            .lock()
            .expect("queue metrics poisoned")
            .consumer_ack_confirmation
            .entry((queue.to_string(), outcome))
            .or_default()
            .observe(duration);
    }

    pub(crate) fn set_consumer_in_flight(&self, queue: &str, count: usize) {
        let mut metrics = self.inner.metrics.lock().expect("queue metrics poisoned");
        let entry = metrics
            .consumer_in_flight
            .entry(queue.to_string())
            .or_default();
        if count == 0 {
            *entry = (0, None);
        } else {
            entry.0 = count;
            entry.1.get_or_insert_with(Instant::now);
        }
    }

    pub fn begin_shutdown(&self) {
        self.inner
            .flags
            .lock()
            .expect("queue flags poisoned")
            .stopping = true;
        let mut components = self.inner.components.lock().expect("queue status poisoned");
        for entry in components.values_mut() {
            if entry.state != QueueComponentState::Fatal {
                entry.state = QueueComponentState::Stopping;
            }
            entry.last_control_progress = Instant::now();
        }
    }

    pub fn mark_fatal(&self, id: &QueueComponentId, reason: &str) {
        {
            let mut components = self.inner.components.lock().expect("queue status poisoned");
            if let Some(entry) = components.get_mut(id) {
                entry.state = QueueComponentState::Fatal;
                entry.last_error_class = QueueErrorClass::Internal;
                entry.unexpected_exits = entry.unexpected_exits.saturating_add(1);
                entry.last_control_progress = Instant::now();
            }
        }
        let mut flags = self.inner.flags.lock().expect("queue flags poisoned");
        flags
            .fatal
            .get_or_insert_with(|| (id.display_name(), reason.to_string()));
    }

    pub fn ready(&self) -> bool {
        let now = Instant::now();
        let flags = self.inner.flags.lock().expect("queue flags poisoned");
        let probe_ready = flags
            .last_probe
            .is_some_and(|(at, ok)| ok && now.saturating_duration_since(at) <= PROBE_DEADLINE);
        if flags.stopping || flags.fatal.is_some() || !flags.nats_connected || !probe_ready {
            return false;
        }
        drop(flags);
        let components = self.inner.components.lock().expect("queue status poisoned");
        !components.is_empty()
            && components.values().all(|entry| {
                entry.state.ready()
                    && now.saturating_duration_since(entry.last_control_progress)
                        <= HEARTBEAT_DEADLINE
                    && entry.phase_deadline.is_none_or(|deadline| now <= deadline)
            })
    }

    pub fn live(&self) -> bool {
        let flags = self.inner.flags.lock().expect("queue flags poisoned");
        !flags.stopping && flags.fatal.is_none()
    }

    pub fn stalled_components(&self) -> Vec<QueueComponentId> {
        let now = Instant::now();
        self.inner
            .components
            .lock()
            .expect("queue status poisoned")
            .iter()
            .filter(|(_, entry)| {
                entry.state != QueueComponentState::Stopping
                    && entry.state != QueueComponentState::Fatal
                    && (now.saturating_duration_since(entry.last_control_progress)
                        > HEARTBEAT_DEADLINE
                        || entry.phase_deadline.is_some_and(|deadline| now > deadline))
            })
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub fn json(&self) -> serde_json::Value {
        let now = Instant::now();
        let ready = self.ready();
        let live = self.live();
        let flags = self.inner.flags.lock().expect("queue flags poisoned");
        let fatal = flags.fatal.clone();
        let nats_connected = flags.nats_connected;
        let probe_age_ms = flags
            .last_probe
            .map(|(at, _)| millis(now.saturating_duration_since(at)));
        let probe_ok = flags.last_probe.map(|(_, ok)| ok).unwrap_or(false);
        drop(flags);
        let components = self.inner.components.lock().expect("queue status poisoned");
        let components = components
            .iter()
            .map(|(id, entry)| StatusComponent {
                component: id.display_name(),
                generation: entry.generation,
                state: entry.state,
                uptime_ms: millis(now.saturating_duration_since(entry.started_at)),
                heartbeat_age_ms: millis(
                    now.saturating_duration_since(entry.last_control_progress),
                ),
                phase_age_ms: millis(now.saturating_duration_since(entry.phase_started_at)),
                phase_deadline_remaining_ms: entry
                    .phase_deadline
                    .map(|deadline| millis(deadline.saturating_duration_since(now))),
                in_flight: entry.in_flight,
                last_error_class: entry.last_error_class,
                unexpected_exits: entry.unexpected_exits,
            })
            .collect::<Vec<_>>();
        let mut value = serde_json::json!({
            "backend": self.inner.backend,
            "ok": ready,
            "live": live,
            "ready": ready,
            "uptime_ms": millis(now.saturating_duration_since(self.inner.started_at)),
            "dependency_connected": nats_connected,
            "dependency_probe_ok": probe_ok,
            "dependency_probe_age_ms": probe_age_ms,
            "fatal": fatal.map(|(component, reason)| serde_json::json!({
                "component": component,
                "reason": reason,
            })),
            "components": components,
        });
        if self.inner.backend == "nats" {
            value["nats_connected"] = serde_json::json!(nats_connected);
            value["nats_probe_ok"] = serde_json::json!(probe_ok);
            value["nats_probe_age_ms"] = serde_json::json!(probe_age_ms);
        }
        value
    }

    pub fn openmetrics(&self) -> String {
        let now = Instant::now();
        let flags = self.inner.flags.lock().expect("queue flags poisoned");
        let connected = u8::from(flags.nats_connected);
        let probe_seconds = flags.probe_duration.as_secs_f64();
        let probe_histogram = flags.probe_histogram.clone();
        drop(flags);
        let components = self.inner.components.lock().expect("queue status poisoned");
        let backend = metric_escape(self.inner.backend);
        let mut output = String::from(
            "# TYPE celld_queue_dependency_connected gauge\n\
             # TYPE celld_queue_dependency_probe_duration_seconds histogram\n\
             # TYPE celld_queue_component_up gauge\n\
             # TYPE celld_queue_component_heartbeat_age_seconds gauge\n\
             # TYPE celld_queue_component_in_flight gauge\n\
             # TYPE celld_queue_component_unexpected_exits_total counter\n",
        );
        let _ = writeln!(
            output,
            "celld_queue_dependency_connected{{backend=\"{backend}\"}} {connected}"
        );
        write_histogram(
            &mut output,
            "celld_queue_dependency_probe_duration_seconds",
            &format!("backend=\"{backend}\""),
            &probe_histogram,
        );
        let _ = writeln!(
            output,
            "celld_queue_dependency_probe_last_seconds{{backend=\"{backend}\"}} {probe_seconds}"
        );
        if self.inner.backend == "nats" {
            output.push_str(
                "# TYPE celld_queue_nats_connected gauge\n\
                 # TYPE celld_queue_nats_probe_duration_seconds histogram\n",
            );
            let _ = writeln!(output, "celld_queue_nats_connected {connected}");
            write_histogram(
                &mut output,
                "celld_queue_nats_probe_duration_seconds",
                "",
                &probe_histogram,
            );
            let _ = writeln!(
                output,
                "celld_queue_nats_probe_last_seconds {probe_seconds}"
            );
        }
        for (id, entry) in components.iter() {
            let queue = metric_escape(id.queue.as_deref().unwrap_or(""));
            let component = id.kind.label();
            let fresh =
                now.saturating_duration_since(entry.last_control_progress) <= HEARTBEAT_DEADLINE;
            let up = u8::from(entry.state.ready() && fresh);
            let age = now
                .saturating_duration_since(entry.last_control_progress)
                .as_secs_f64();
            let _ = writeln!(
                output,
                "celld_queue_component_up{{component=\"{component}\",queue=\"{queue}\"}} {up}"
            );
            let _ = writeln!(
                output,
                "celld_queue_component_heartbeat_age_seconds{{component=\"{component}\",queue=\"{queue}\"}} {age}"
            );
            let _ = writeln!(
                output,
                "celld_queue_component_in_flight{{component=\"{component}\",queue=\"{queue}\"}} {}",
                entry.in_flight
            );
            let _ = writeln!(
                output,
                "celld_queue_component_unexpected_exits_total{{component=\"{component}\",queue=\"{queue}\",kind=\"internal\"}} {}",
                entry.unexpected_exits
            );
            for state in [
                QueueComponentState::Starting,
                QueueComponentState::Idle,
                QueueComponentState::Pulling,
                QueueComponentState::Publishing,
                QueueComponentState::Dispatching,
                QueueComponentState::Settling,
                QueueComponentState::DependencyUnavailable,
                QueueComponentState::Stopping,
                QueueComponentState::Fatal,
            ] {
                let value = u8::from(entry.state == state);
                let _ = writeln!(
                    output,
                    "celld_queue_component_state{{component=\"{component}\",queue=\"{queue}\",state=\"{}\"}} {value}",
                    state.label()
                );
            }
        }
        drop(components);
        self.write_operation_metrics(&mut output, now);
        output
    }

    fn write_operation_metrics(&self, output: &mut String, now: Instant) {
        let metrics = self.inner.metrics.lock().expect("queue metrics poisoned");
        output.push_str(
            "# TYPE celld_queue_publish_requests_total counter\n\
             # TYPE celld_queue_publish_messages_total counter\n\
             # TYPE celld_queue_publish_ack_duration_seconds histogram\n\
             # TYPE celld_queue_publish_end_to_end_duration_seconds histogram\n\
             # TYPE celld_queue_publisher_pending_requests gauge\n\
             # TYPE celld_queue_publisher_pending_bytes gauge\n\
             # TYPE celld_queue_publisher_in_flight gauge\n\
             # TYPE celld_queue_publisher_oldest_request_age_seconds gauge\n\
             # TYPE celld_queue_consumer_batches_total counter\n\
             # TYPE celld_queue_consumer_handler_duration_seconds histogram\n\
             # TYPE celld_queue_consumer_progress_acks_total counter\n\
             # TYPE celld_queue_consumer_ack_total counter\n\
             # TYPE celld_queue_consumer_ack_confirmation_duration_seconds histogram\n\
             # TYPE celld_queue_consumer_in_flight_messages gauge\n\
             # TYPE celld_queue_consumer_oldest_in_flight_age_seconds gauge\n",
        );
        for ((queue, outcome), value) in &metrics.publish_requests {
            labels_counter(
                output,
                "celld_queue_publish_requests_total",
                queue,
                outcome,
                *value,
            );
        }
        for ((queue, outcome), value) in &metrics.publish_messages {
            labels_counter(
                output,
                "celld_queue_publish_messages_total",
                queue,
                outcome,
                *value,
            );
        }
        for (queue, histogram) in &metrics.publish_ack_duration {
            write_histogram(
                output,
                "celld_queue_publish_ack_duration_seconds",
                &format!("queue=\"{}\"", metric_escape(queue)),
                histogram,
            );
        }
        for ((queue, outcome), histogram) in &metrics.publish_end_to_end {
            write_histogram(
                output,
                "celld_queue_publish_end_to_end_duration_seconds",
                &format!("queue=\"{}\",outcome=\"{outcome}\"", metric_escape(queue)),
                histogram,
            );
        }
        let pending = metrics
            .active_publishes
            .values()
            .filter(|request| !request.in_flight)
            .count();
        let pending_bytes = metrics
            .active_publishes
            .values()
            .map(|request| request.bytes)
            .sum::<usize>();
        let in_flight = metrics
            .active_publishes
            .values()
            .filter(|request| request.in_flight)
            .count();
        let oldest = metrics
            .active_publishes
            .values()
            .map(|request| {
                now.saturating_duration_since(request.started_at)
                    .as_secs_f64()
            })
            .fold(0.0_f64, f64::max);
        let _ = writeln!(output, "celld_queue_publisher_pending_requests {pending}");
        let _ = writeln!(
            output,
            "celld_queue_publisher_pending_bytes {pending_bytes}"
        );
        let _ = writeln!(output, "celld_queue_publisher_in_flight {in_flight}");
        let _ = writeln!(
            output,
            "celld_queue_publisher_oldest_request_age_seconds {oldest}"
        );
        for ((queue, outcome), value) in &metrics.consumer_batches {
            labels_counter(
                output,
                "celld_queue_consumer_batches_total",
                queue,
                outcome,
                *value,
            );
        }
        for ((queue, outcome), histogram) in &metrics.consumer_handler_duration {
            write_histogram(
                output,
                "celld_queue_consumer_handler_duration_seconds",
                &format!("queue=\"{}\",outcome=\"{outcome}\"", metric_escape(queue)),
                histogram,
            );
        }
        for ((queue, outcome), value) in &metrics.consumer_progress_acks {
            labels_counter(
                output,
                "celld_queue_consumer_progress_acks_total",
                queue,
                outcome,
                *value,
            );
        }
        for ((queue, kind, outcome), value) in &metrics.consumer_acks {
            let _ = writeln!(
                output,
                "celld_queue_consumer_ack_total{{queue=\"{}\",kind=\"{kind}\",outcome=\"{outcome}\"}} {value}",
                metric_escape(queue),
            );
        }
        for ((queue, outcome), histogram) in &metrics.consumer_ack_confirmation {
            write_histogram_values(
                output,
                "celld_queue_consumer_ack_confirmation_duration_seconds",
                &format!("queue=\"{}\",outcome=\"{outcome}\"", metric_escape(queue)),
                histogram.count,
                histogram.sum,
                &histogram.buckets,
                &ACK_CONFIRMATION_HISTOGRAM_BUCKETS,
            );
        }
        for (queue, (count, started)) in &metrics.consumer_in_flight {
            let queue = metric_escape(queue);
            let age = started
                .map(|started| now.saturating_duration_since(started).as_secs_f64())
                .unwrap_or_default();
            let _ = writeln!(
                output,
                "celld_queue_consumer_in_flight_messages{{queue=\"{queue}\"}} {count}"
            );
            let _ = writeln!(
                output,
                "celld_queue_consumer_oldest_in_flight_age_seconds{{queue=\"{queue}\"}} {age}"
            );
        }
    }
}

impl QueueRequestMetricGuard {
    pub(crate) fn mark_in_flight(&self) {
        if let Some(request) = self
            .status
            .inner
            .metrics
            .lock()
            .expect("queue metrics poisoned")
            .active_publishes
            .get_mut(&self.id)
        {
            request.in_flight = true;
        }
    }
}

impl Drop for QueueRequestMetricGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.status
                .inner
                .metrics
                .lock()
                .expect("queue metrics poisoned")
                .active_publishes
                .remove(&self.id);
            self.finished = true;
        }
    }
}

impl QueueComponentReporter {
    pub fn transition(
        &self,
        state: QueueComponentState,
        phase_timeout: Option<Duration>,
        in_flight: usize,
    ) {
        let now = Instant::now();
        let mut components = self
            .status
            .inner
            .components
            .lock()
            .expect("queue status poisoned");
        let Some(entry) = components.get_mut(&self.id) else {
            return;
        };
        if entry.generation != self.generation || entry.state == QueueComponentState::Fatal {
            return;
        }
        entry.state = state;
        entry.phase_started_at = now;
        entry.last_control_progress = now;
        entry.phase_deadline = phase_timeout.map(|timeout| now + timeout);
        entry.in_flight = in_flight;
        if state != QueueComponentState::DependencyUnavailable {
            entry.last_error_class = QueueErrorClass::None;
        }
    }

    pub fn pulse(&self, in_flight: usize) {
        let mut components = self
            .status
            .inner
            .components
            .lock()
            .expect("queue status poisoned");
        if let Some(entry) = components.get_mut(&self.id) {
            if entry.generation == self.generation && entry.state != QueueComponentState::Fatal {
                entry.last_control_progress = Instant::now();
                entry.in_flight = in_flight;
            }
        }
    }

    pub fn dependency_unavailable(&self, class: QueueErrorClass) {
        self.transition(QueueComponentState::DependencyUnavailable, None, 0);
        let mut components = self
            .status
            .inner
            .components
            .lock()
            .expect("queue status poisoned");
        if let Some(entry) = components.get_mut(&self.id) {
            entry.last_error_class = class;
        }
    }

    pub fn stopping(&self) {
        self.transition(QueueComponentState::Stopping, None, 0);
    }
}

fn millis(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

fn metric_escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn increment<K: Ord>(map: &mut BTreeMap<K, u64>, key: K, amount: u64) {
    let value = map.entry(key).or_default();
    *value = value.saturating_add(amount);
}

fn labels_counter(output: &mut String, name: &str, queue: &str, outcome: &str, value: u64) {
    let _ = writeln!(
        output,
        "{name}{{queue=\"{}\",outcome=\"{outcome}\"}} {value}",
        metric_escape(queue),
    );
}

fn write_histogram(output: &mut String, name: &str, labels: &str, histogram: &Histogram) {
    write_histogram_values(
        output,
        name,
        labels,
        histogram.count,
        histogram.sum,
        &histogram.buckets,
        &HISTOGRAM_BUCKETS,
    );
}

fn write_histogram_values(
    output: &mut String,
    name: &str,
    labels: &str,
    count: u64,
    sum: f64,
    buckets: &[u64],
    upper_bounds: &[f64],
) {
    let prefix = if labels.is_empty() {
        String::new()
    } else {
        format!("{labels},")
    };
    for (upper, bucket_count) in upper_bounds.iter().zip(buckets) {
        let _ = writeln!(
            output,
            "{name}_bucket{{{prefix}le=\"{upper}\"}} {bucket_count}"
        );
    }
    let _ = writeln!(output, "{name}_bucket{{{prefix}le=\"+Inf\"}} {}", count);
    let braces = (!labels.is_empty())
        .then(|| format!("{{{labels}}}"))
        .unwrap_or_default();
    let _ = writeln!(output, "{name}_sum{braces} {sum}");
    let _ = writeln!(output, "{name}_count{braces} {count}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn idle_heartbeats_keep_readiness_fresh() {
        let status = QueueRuntimeStatus::new();
        let publisher = status.register(QueueComponentId::publisher());
        let connectivity = status.register(QueueComponentId::connectivity());
        publisher.transition(QueueComponentState::Idle, None, 0);
        connectivity.transition(QueueComponentState::Idle, None, 0);
        status.set_connected(true);
        status.record_probe(true, Duration::from_millis(1));
        assert!(status.ready());
        for _ in 0..30 {
            tokio::time::advance(Duration::from_secs(1)).await;
            publisher.pulse(0);
            connectivity.pulse(0);
            status.record_probe(true, Duration::from_millis(1));
        }
        assert!(status.ready());
    }

    #[tokio::test(start_paused = true)]
    async fn stale_component_and_probe_fail_readiness() {
        let status = QueueRuntimeStatus::new();
        let publisher = status.register(QueueComponentId::publisher());
        publisher.transition(QueueComponentState::Idle, None, 0);
        status.set_connected(true);
        status.record_probe(true, Duration::ZERO);
        tokio::time::advance(HEARTBEAT_DEADLINE + Duration::from_millis(1)).await;
        assert!(!status.ready());
        assert_eq!(
            status.stalled_components(),
            vec![QueueComponentId::publisher()]
        );
    }

    #[test]
    fn dependency_failure_recovers_readiness_after_validation() {
        let status = QueueRuntimeStatus::new();
        let lifecycle = status.register(QueueComponentId::lifecycle());
        status.set_connected(true);
        status.record_probe(true, Duration::ZERO);

        lifecycle.dependency_unavailable(QueueErrorClass::Connectivity);
        assert!(!status.ready());

        lifecycle.transition(QueueComponentState::Idle, None, 0);
        assert!(status.ready());
    }

    #[tokio::test(start_paused = true)]
    async fn dependency_failure_clears_an_expired_operation_deadline() {
        let status = QueueRuntimeStatus::new();
        let consumer = status.register(QueueComponentId::consumer("jobs"));
        consumer.transition(
            QueueComponentState::Pulling,
            Some(Duration::from_secs(1)),
            0,
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(
            status.stalled_components(),
            vec![QueueComponentId::consumer("jobs")]
        );

        consumer.dependency_unavailable(QueueErrorClass::Connectivity);
        assert!(status.stalled_components().is_empty());
        assert!(!status.ready());
    }

    #[test]
    fn metrics_escape_deployment_queue_names() {
        assert_eq!(metric_escape("a\\b\"c\n"), "a\\\\b\\\"c\\n");
    }

    #[test]
    fn operation_metrics_cover_pressure_publish_and_consumer_paths() {
        let status = QueueRuntimeStatus::new();
        status.record_probe(true, Duration::from_millis(2));
        let request = status.begin_publish_request("request-1".into(), 512);
        status.record_publish_request("jobs", 2, "accepted", Duration::from_millis(4));
        status.record_publish_messages("jobs", 2, "accepted");
        status.record_publish_ack("jobs", Duration::from_millis(1));
        status.record_consumer_batch("jobs", "accepted");
        status.record_handler_duration("jobs", "accepted", Duration::from_millis(3));
        status.record_progress_ack("jobs", "accepted");
        status.record_consumer_ack("jobs", "ack", "accepted");
        status.record_ack_confirmation("jobs", "accepted", Duration::from_micros(75));
        status.set_consumer_in_flight("jobs", 2);

        let pending = status.openmetrics();
        assert!(pending.contains("celld_queue_publisher_pending_requests 1"));
        assert!(pending.contains("celld_queue_publisher_pending_bytes 512"));
        assert!(pending
            .contains("celld_queue_publish_requests_total{queue=\"jobs\",outcome=\"accepted\"} 1"));
        assert!(pending.contains(
            "celld_queue_consumer_ack_total{queue=\"jobs\",kind=\"ack\",outcome=\"accepted\"} 1"
        ));
        assert!(pending.contains(
            "celld_queue_consumer_ack_confirmation_duration_seconds_bucket{queue=\"jobs\",outcome=\"accepted\",le=\"0.000075\"} 1"
        ));
        assert!(pending.contains("celld_queue_nats_probe_duration_seconds_count 1"));

        request.mark_in_flight();
        let active = status.openmetrics();
        assert!(active.contains("celld_queue_publisher_pending_requests 0"));
        assert!(active.contains("celld_queue_publisher_in_flight 1"));
        drop(request);
        status.set_consumer_in_flight("jobs", 0);
        let settled = status.openmetrics();
        assert!(settled.contains("celld_queue_publisher_in_flight 0"));
        assert!(settled.contains("celld_queue_consumer_in_flight_messages{queue=\"jobs\"} 0"));
    }
}
