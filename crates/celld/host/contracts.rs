// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Value-only records exchanged by host adapters.
//!
//! Channel envelopes, deadlines, permits, and concrete service handles stay
//! with their runtime adapters. These values describe only dispatch input or
//! output and have no V8 or process-global dependency.

use std::pin::Pin;

pub type RequestId = u128;

#[derive(Clone, Copy)]
pub struct FetchRequest<'a> {
    pub url: &'a str,
    pub method: &'a str,
    pub body: &'a [u8],
    pub headers: &'a [(String, String)],
    pub request_id: Option<RequestId>,
}

/// An RPC payload crossing the host boundary. JS stubs marshal by V8
/// structured clone (`V8`); the legacy cross-node JSON envelope and the test
/// harness use `Json`. `__dispatchRpc` answers in the flavor it was asked in.
pub enum RpcData {
    Json(String),
    V8(Vec<u8>),
}

/// The ordinary HTTP response a server sent instead of upgrading. `fetch()`
/// returns it verbatim rather than turning it into a connection error.
pub struct DeclinedUpgrade {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// What an outbound handshake produced.
pub struct OutboundWsOpen {
    pub protocol: Option<String>,
    pub declined: Option<DeclinedUpgrade>,
}

pub type HttpChunkStream =
    Pin<Box<dyn futures_util::Stream<Item = std::result::Result<Vec<u8>, String>> + Send>>;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WsTarget {
    pub id: u64,
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peer_epoch: Option<u64>,
}

pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
    /// A final Worker response that directly forwards an outbound fetch body.
    /// The ingress adapter forwards this stream without materializing it.
    pub stream: Option<HttpChunkStream>,
    pub headers: Vec<(String, String)>,
    pub ws: Option<WsTarget>,
    /// The cell's committed-write position after the handler ran, for a local
    /// Durable Object request. The shell gates the response on durability when
    /// this advanced past the cell's last seen position. `None` for responses
    /// with no cell storage (Worker, asset, or proxied remote).
    pub write_position: Option<u64>,
}

/// Outbound WebSocket traffic from a DO's `ws.send`/`ws.close`.
pub enum WsOut {
    Text(String),
    Binary(Vec<u8>),
    Close(u16, String),
}

/// The result of delivering one `webSocketMessage`. Frames are captured by
/// the output gate; `write_position` identifies the durability fence when the
/// handler wrote.
pub struct WsDispatch {
    pub frames: Vec<(u64, WsOut)>,
    pub write_position: Option<u64>,
}

pub enum WsIn {
    Text(String),
    Binary(Vec<u8>),
}
