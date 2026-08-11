// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Runtime-owned host capabilities used by Worker isolates.
//!
//! Every `RuntimeManager` receives one bundle before it creates an isolate.
//! Eager request channels are therefore scoped to that runtime, while the arm
//! gate and queue publisher use instance-owned late cells for the two services
//! whose concrete handles are not available at initial channel construction.

use super::{HttpResponse, OutboundWsOpen, RequestId, RpcData};
use anyhow::Result;
use celld_queue_core::contracts::{QueueEventInput, QueueEventResult};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

/// A cross-node Durable Object fetch routed by the async host shell.
pub struct DoCallReq {
    pub request_id: Option<RequestId>,
    pub cancel: Option<oneshot::Receiver<()>>,
    pub scope: String,
    pub name: Option<String>,
    pub url: String,
    pub method: String,
    pub body: Vec<u8>,
    pub headers: Vec<(String, String)>,
    pub reply: oneshot::Sender<Result<HttpResponse>>,
}

/// A co-hosted Durable Object output-gate request.
pub struct GateReq {
    pub scope: String,
    pub position: u64,
    pub reply: oneshot::Sender<Result<(), celld_logic::RequestError>>,
}

/// A service-binding fetch request.
pub struct SvcCallReq {
    pub cancel: Option<oneshot::Receiver<()>>,
    pub script: String,
    pub url: String,
    pub method: String,
    pub body: Vec<u8>,
    pub headers: Vec<(String, String)>,
    pub reply: oneshot::Sender<Result<HttpResponse>>,
}

/// A Worker assets-binding request.
pub struct AssetCallReq {
    pub script: String,
    pub url: String,
    pub method: String,
    pub headers: Vec<(String, String)>,
    pub reply: oneshot::Sender<Result<HttpResponse>>,
}

/// A queue producer request after binding validation and message encoding.
pub struct QueuePublishReq {
    pub queue: String,
    pub messages: Vec<Vec<u8>>,
    /// Final message IDs stay fixed through materialization and retries.
    pub event_ids: Vec<String>,
    /// One absolute deadline covers admission, persistence, and retries.
    pub deadline: tokio::time::Instant,
    pub reply: oneshot::Sender<Result<(), QueuePublishError>>,
    pub(crate) metrics: crate::queue::QueueRequestMetricGuard,
    /// Holds the publisher byte budget until persistence or failure settles.
    pub _pending_bytes: tokio::sync::OwnedSemaphorePermit,
}

/// Trusted queue dispatch used only by the embedded queue Worker's binding.
pub struct QueueDispatchReq {
    pub script: String,
    pub input: QueueEventInput,
    pub reply: oneshot::Sender<Result<QueueEventResult>>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct QueuePublishError {
    pub code: &'static str,
    pub message: String,
    pub retryable: bool,
}

impl QueuePublishError {
    pub fn new(code: &'static str, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            code,
            message: message.into(),
            retryable,
        }
    }
}

impl std::fmt::Display for QueuePublishError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let payload = serde_json::to_string(self).map_err(|_| std::fmt::Error)?;
        write!(formatter, "__CELLD_QUEUE_ERROR__:{payload}")
    }
}

/// An RPC call on a named Worker entrypoint of another script.
pub struct SvcRpcReq {
    pub script: String,
    pub entrypoint: String,
    pub method: String,
    pub args: Vec<u8>,
    pub reply: oneshot::Sender<Result<Vec<u8>>>,
}

/// A native Durable Object RPC request.
pub struct RpcCallReq {
    pub scope: String,
    pub name: Option<String>,
    pub method: String,
    pub args: RpcData,
    pub reply: oneshot::Sender<Result<RpcData>>,
}

/// One inbound event for an isolate-polled Worker WebSocket.
pub enum WsPull {
    Open(String),
    Text(String),
    Binary(Vec<u8>),
    Close(u16, String, bool),
}

pub type WsPullReceiver = mpsc::UnboundedReceiver<WsPull>;
pub type WsPullSender = mpsc::UnboundedSender<WsPull>;

/// A request to connect a Worker or Durable Object outbound WebSocket.
pub struct OutboundWsReq {
    pub scope: String,
    pub id: u64,
    pub url: String,
    pub protocols: Vec<String>,
    pub pull: Option<WsPullSender>,
    pub headers: Vec<(String, String)>,
    pub want_response: bool,
    pub reply: oneshot::Sender<Result<OutboundWsOpen>>,
}

/// The concrete queue publisher installed after backend startup.
#[derive(Clone)]
pub(crate) struct QueuePublisher {
    pub(crate) tx: mpsc::Sender<QueuePublishReq>,
    pub(crate) pending: Arc<tokio::sync::Semaphore>,
    pub(crate) id_prefix: Arc<str>,
    pub(crate) request_timeout: Duration,
    pub(crate) status: crate::queue::QueueRuntimeStatus,
}

/// The wake-entry output gate installed when bucket-backed runtime services
/// are available.
#[derive(Clone)]
pub struct ArmGate {
    pub bucket: crate::bucket::Bucket,
    pub flusher: Arc<crate::wake::WakeFlusher>,
}

type ArmGateRx = oneshot::Receiver<Result<(), String>>;

/// Receivers remain at the app composition root. They are deliberately not
/// clonable: exactly one supervisor owns each request family.
pub(crate) struct HostServiceReceivers {
    pub(crate) do_calls: mpsc::UnboundedReceiver<DoCallReq>,
    pub(crate) gates: mpsc::UnboundedReceiver<GateReq>,
    pub(crate) rpc_calls: mpsc::UnboundedReceiver<RpcCallReq>,
    pub(crate) service_calls: mpsc::UnboundedReceiver<SvcCallReq>,
    pub(crate) queue_dispatches: mpsc::UnboundedReceiver<QueueDispatchReq>,
    pub(crate) service_rpcs: mpsc::UnboundedReceiver<SvcRpcReq>,
    pub(crate) asset_calls: mpsc::UnboundedReceiver<AssetCallReq>,
    pub(crate) outbound_websockets: mpsc::UnboundedReceiver<OutboundWsReq>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{service} host service is stopped")]
pub struct HostServiceStopped {
    service: &'static str,
}

/// Cloneable-by-`Arc` service bundle installed in every isolate belonging to
/// one runtime manager.
pub struct HostServices {
    do_calls: mpsc::UnboundedSender<DoCallReq>,
    gates: mpsc::UnboundedSender<GateReq>,
    rpc_calls: mpsc::UnboundedSender<RpcCallReq>,
    service_calls: mpsc::UnboundedSender<SvcCallReq>,
    queue_dispatches: mpsc::UnboundedSender<QueueDispatchReq>,
    service_rpcs: mpsc::UnboundedSender<SvcRpcReq>,
    asset_calls: mpsc::UnboundedSender<AssetCallReq>,
    outbound_websockets: mpsc::UnboundedSender<OutboundWsReq>,
    queue_publisher: OnceLock<QueuePublisher>,
    queue_publish_sequence: AtomicU64,
    arm_gate: OnceLock<ArmGate>,
    pending_arm_gates: Mutex<HashMap<String, Vec<ArmGateRx>>>,
}

impl HostServices {
    /// Construct every eager channel before the runtime creates any Worker.
    pub(crate) fn channels() -> (Arc<Self>, HostServiceReceivers) {
        let (do_calls, do_call_rx) = mpsc::unbounded_channel();
        let (gates, gate_rx) = mpsc::unbounded_channel();
        let (rpc_calls, rpc_call_rx) = mpsc::unbounded_channel();
        let (service_calls, service_call_rx) = mpsc::unbounded_channel();
        let (queue_dispatches, queue_dispatch_rx) = mpsc::unbounded_channel();
        let (service_rpcs, service_rpc_rx) = mpsc::unbounded_channel();
        let (asset_calls, asset_call_rx) = mpsc::unbounded_channel();
        let (outbound_websockets, outbound_websocket_rx) = mpsc::unbounded_channel();
        (
            Arc::new(Self {
                do_calls,
                gates,
                rpc_calls,
                service_calls,
                queue_dispatches,
                service_rpcs,
                asset_calls,
                outbound_websockets,
                queue_publisher: OnceLock::new(),
                queue_publish_sequence: AtomicU64::new(1),
                arm_gate: OnceLock::new(),
                pending_arm_gates: Mutex::new(HashMap::new()),
            }),
            HostServiceReceivers {
                do_calls: do_call_rx,
                gates: gate_rx,
                rpc_calls: rpc_call_rx,
                service_calls: service_call_rx,
                queue_dispatches: queue_dispatch_rx,
                service_rpcs: service_rpc_rx,
                asset_calls: asset_call_rx,
                outbound_websockets: outbound_websocket_rx,
            },
        )
    }

    #[cfg(test)]
    pub(crate) fn disconnected() -> Arc<Self> {
        let (services, receivers) = Self::channels();
        drop(receivers);
        services
    }

    fn stopped(service: &'static str) -> HostServiceStopped {
        HostServiceStopped { service }
    }

    pub(crate) fn submit_do_call(&self, request: DoCallReq) -> Result<(), HostServiceStopped> {
        self.do_calls
            .send(request)
            .map_err(|_| Self::stopped("Durable Object dispatch"))
    }

    pub(crate) fn submit_gate(&self, request: GateReq) -> Result<(), HostServiceStopped> {
        self.gates
            .send(request)
            .map_err(|_| Self::stopped("output gate"))
    }

    pub(crate) fn submit_rpc_call(&self, request: RpcCallReq) -> Result<(), HostServiceStopped> {
        self.rpc_calls
            .send(request)
            .map_err(|_| Self::stopped("Durable Object RPC"))
    }

    pub(crate) fn submit_service_call(
        &self,
        request: SvcCallReq,
    ) -> Result<(), HostServiceStopped> {
        self.service_calls
            .send(request)
            .map_err(|_| Self::stopped("service binding"))
    }

    pub(crate) fn submit_queue_dispatch(
        &self,
        request: QueueDispatchReq,
    ) -> Result<(), HostServiceStopped> {
        self.queue_dispatches
            .send(request)
            .map_err(|_| Self::stopped("queue dispatch"))
    }

    pub(crate) fn submit_service_rpc(&self, request: SvcRpcReq) -> Result<(), HostServiceStopped> {
        self.service_rpcs
            .send(request)
            .map_err(|_| Self::stopped("service RPC"))
    }

    pub(crate) fn submit_asset_call(
        &self,
        request: AssetCallReq,
    ) -> Result<(), HostServiceStopped> {
        self.asset_calls
            .send(request)
            .map_err(|_| Self::stopped("asset binding"))
    }

    pub(crate) fn submit_outbound_websocket(
        &self,
        request: OutboundWsReq,
    ) -> Result<(), HostServiceStopped> {
        self.outbound_websockets
            .send(request)
            .map_err(|_| Self::stopped("outbound WebSocket"))
    }

    pub(crate) fn install_queue_publisher(
        &self,
        tx: mpsc::Sender<QueuePublishReq>,
        pending: Arc<tokio::sync::Semaphore>,
        id_prefix: Arc<str>,
        request_timeout: Duration,
        status: crate::queue::QueueRuntimeStatus,
    ) -> bool {
        self.queue_publisher
            .set(QueuePublisher {
                tx,
                pending,
                id_prefix,
                request_timeout,
                status,
            })
            .is_ok()
    }

    pub(crate) fn queue_publisher(&self) -> Option<QueuePublisher> {
        self.queue_publisher.get().cloned()
    }

    pub(crate) fn next_queue_publish_sequence(&self) -> u64 {
        self.queue_publish_sequence.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn install_arm_gate(&self, gate: ArmGate) -> bool {
        self.arm_gate.set(gate).is_ok()
    }

    pub(crate) fn wake_entry_tracked(&self, cell: &str) -> bool {
        self.arm_gate
            .get()
            .is_some_and(|gate| gate.flusher.tracks(cell))
    }

    pub(crate) fn adopt_wake_entry(&self, cell: &str, at_ms: i64) {
        if let Some(gate) = self.arm_gate.get() {
            gate.flusher.adopt(cell, at_ms);
        }
    }

    pub(crate) async fn reconcile_wake_entry(
        &self,
        cell: &str,
        next_alarm_ms: i64,
        consume_durable: bool,
    ) {
        let Some(gate) = self.arm_gate.get() else {
            return;
        };
        gate.flusher
            .reconcile(&gate.bucket, cell, next_alarm_ms, consume_durable)
            .await;
    }

    /// Launch a wake-entry PUT and register it against this runtime's output
    /// gate. Unit-test bundles legitimately have no arm gate and remain a
    /// no-op, matching the previous behavior.
    pub(crate) fn spawn_arm_gate(&self, cell: &str, at_ms: i64) {
        let Some(gate) = self.arm_gate.get().cloned() else {
            return;
        };
        let Some(celld_logic::wake::Op::Put { key, due_ms }) = gate.flusher.arm_op(cell, at_ms)
        else {
            return;
        };
        let cell = cell.to_string();
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending_arm_gates.lock().unwrap();
            let gates = pending.entry(cell.clone()).or_default();
            gates.retain_mut(|gate| {
                matches!(gate.try_recv(), Err(oneshot::error::TryRecvError::Empty))
            });
            gates.push(rx);
        }
        crate::asyncrt::op_handle().spawn(async move {
            gate.flusher.await_no_inflight_delete(&cell).await;
            let body = format!("{{\"cell\":{cell:?},\"due_ms\":{due_ms}}}");
            let result = gate
                .bucket
                .put(&key, body.into_bytes())
                .await
                .map(|_| gate.flusher.confirm_arm(&cell, due_ms, key))
                .map_err(|error| format!("setAlarm wake entry: {error}"));
            let _ = tx.send(result);
        });
    }

    pub(crate) async fn drain_arm_gates(&self, cell: &str) -> Result<(), String> {
        let gates = self.pending_arm_gates.lock().unwrap().remove(cell);
        let Some(gates) = gates else {
            return Ok(());
        };
        for gate in gates {
            match gate.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(error),
                Err(_) => return Err("wake-entry gate task dropped".into()),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asset_request(script: &str) -> AssetCallReq {
        let (reply, _receive) = oneshot::channel();
        AssetCallReq {
            script: script.to_string(),
            url: "https://example.test/asset".to_string(),
            method: "GET".to_string(),
            headers: Vec::new(),
            reply,
        }
    }

    #[test]
    fn runtime_service_bundles_do_not_cross_talk_and_report_stopped_receivers() {
        let (first, first_receivers) = HostServices::channels();
        let (second, second_receivers) = HostServices::channels();
        let HostServiceReceivers {
            asset_calls: mut first_assets,
            ..
        } = first_receivers;
        let HostServiceReceivers {
            asset_calls: mut second_assets,
            ..
        } = second_receivers;

        first.submit_asset_call(asset_request("first")).unwrap();
        second.submit_asset_call(asset_request("second")).unwrap();
        assert_eq!(first_assets.try_recv().unwrap().script, "first");
        assert_eq!(second_assets.try_recv().unwrap().script, "second");
        assert!(matches!(
            first_assets.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            second_assets.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        drop(first_assets);
        let error = first
            .submit_asset_call(asset_request("stopped"))
            .unwrap_err();
        assert_eq!(error.to_string(), "asset binding host service is stopped");
        assert!(second
            .submit_asset_call(asset_request("still-live"))
            .is_ok());
        assert_eq!(second_assets.try_recv().unwrap().script, "still-live");
    }

    #[test]
    fn late_bound_queue_publishers_are_instance_owned() {
        let (first, _first_receivers) = HostServices::channels();
        let (second, _second_receivers) = HostServices::channels();
        let (first_tx, _first_rx) = mpsc::channel(1);
        let (second_tx, _second_rx) = mpsc::channel(1);

        assert!(first.install_queue_publisher(
            first_tx,
            Arc::new(tokio::sync::Semaphore::new(1)),
            Arc::from("first"),
            Duration::from_secs(1),
            crate::queue::QueueRuntimeStatus::new_for_backend("first"),
        ));
        assert!(first.queue_publisher().is_some());
        assert!(second.queue_publisher().is_none());
        assert_eq!(first.next_queue_publish_sequence(), 1);
        assert_eq!(second.next_queue_publish_sequence(), 1);

        assert!(second.install_queue_publisher(
            second_tx,
            Arc::new(tokio::sync::Semaphore::new(1)),
            Arc::from("second"),
            Duration::from_secs(1),
            crate::queue::QueueRuntimeStatus::new_for_backend("second"),
        ));
        let (duplicate_tx, _duplicate_rx) = mpsc::channel(1);
        assert!(!first.install_queue_publisher(
            duplicate_tx,
            Arc::new(tokio::sync::Semaphore::new(1)),
            Arc::from("duplicate"),
            Duration::from_secs(1),
            crate::queue::QueueRuntimeStatus::new_for_backend("duplicate"),
        ));
    }
}
