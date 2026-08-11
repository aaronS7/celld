// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! HTTP, peer, WebSocket, management, and host-call protocol adaptation.

use super::actor::{AppHandle, Routed};
use crate as celld;
use crate::host::{AssetCallReq, DoCallReq, QueueDispatchReq, RpcCallReq, SvcCallReq, SvcRpcReq};
use crate::host::{
    DeclinedUpgrade, HttpResponse, OutboundWsOpen, RequestId, RpcData, WsIn, WsOut, WsTarget,
};
use crate::peer_auth;
use crate::runtime::{RuntimeFetch, RuntimeManager};
use anyhow::Context as _;
use base64::Engine as _;
use celld_logic::{RequestError, Route, WebSocketKind};
use futures_util::StreamExt;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Bytes, Frame, Incoming};
use hyper::{Request, Response, StatusCode};
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};

type HttpReply = Response<UnsyncBoxBody<Bytes, std::io::Error>>;

const STALE_ROUTE_HEADER: &str = "x-cells-route-error";
const STALE_ROUTE_VALUE: &str = "stale-owner";
const DURABLE_OBJECT_ROUTING_ERROR_MARKER: &str = "__CELLD_DO_ROUTING_ERROR__:";

fn owner_unreachable(scope: &str, owner: &str, source: anyhow::Error) -> anyhow::Error {
    // Record how the attempt failed, not just that it did. `connect` is the
    // one that decides whether a retry is safe -- a request that never left
    // this node may be re-sent, a truncated read may not, because the owner
    // already ran it. Without these an operator cannot tell an unreachable
    // peer from one that answered badly, and neither can a bug report.
    let transport = source.downcast_ref::<reqwest::Error>();
    let cause = source
        .source()
        .map(ToString::to_string)
        .unwrap_or_else(|| source.to_string());
    tracing::warn!(
        %scope,
        %owner,
        error = %source,
        %cause,
        connect = transport.is_some_and(reqwest::Error::is_connect),
        timeout = transport.is_some_and(reqwest::Error::is_timeout),
        request = transport.is_some_and(reqwest::Error::is_request),
        body = transport.is_some_and(reqwest::Error::is_body),
        decode = transport.is_some_and(reqwest::Error::is_decode),
        "peer owner unreachable"
    );
    let detail = serde_json::json!({
        "scope": scope,
        "owner": owner,
    });
    source.context(format!("{DURABLE_OBJECT_ROUTING_ERROR_MARKER}{detail}"))
}

fn response(status: StatusCode, body: impl Into<Bytes>) -> HttpReply {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(
            Full::new(body.into())
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .expect("static HTTP response")
}

fn text_response(
    status: StatusCode,
    content_type: &'static str,
    body: impl Into<Bytes>,
) -> HttpReply {
    Response::builder()
        .status(status)
        .header("content-type", content_type)
        .body(
            Full::new(body.into())
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .expect("static HTTP response")
}

fn asset_response(response: axum::response::Response) -> HttpReply {
    response.map(|body| body.map_err(std::io::Error::other).boxed_unsync())
}

fn peer_response(mut response: HttpReply) -> HttpReply {
    response.headers_mut().insert(
        hyper::header::HeaderName::from_static(peer_auth::RESPONSE_VERSION_HEADER),
        hyper::header::HeaderValue::from_static(peer_auth::PROTOCOL_VERSION_TEXT),
    );
    response
}

fn runtime_response(worker_response: HttpResponse) -> HttpReply {
    let Ok(status) = StatusCode::from_u16(worker_response.status) else {
        return response(StatusCode::INTERNAL_SERVER_ERROR, "invalid Worker status");
    };
    let mut builder = Response::builder().status(status);
    for (name, value) in worker_response.headers {
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "connection" | "content-length" | "transfer-encoding"
        ) {
            continue;
        }
        builder = builder.header(name, value);
    }
    let body = match worker_response.stream {
        Some(stream) => {
            let chunks = stream.map(|chunk| {
                chunk
                    .map(|bytes| Frame::data(Bytes::from(bytes)))
                    .map_err(std::io::Error::other)
            });
            StreamBody::new(chunks).boxed_unsync()
        }
        None => Full::new(Bytes::from(worker_response.body))
            .map_err(|never| match never {})
            .boxed_unsync(),
    };
    builder
        .body(body)
        .unwrap_or_else(|_| response(StatusCode::INTERNAL_SERVER_ERROR, "invalid Worker headers"))
}

fn peer_runtime_response(worker_response: HttpResponse) -> HttpReply {
    let wire_status = if worker_response.status == 101 && worker_response.ws.is_some() {
        StatusCode::OK
    } else {
        let Ok(status) = StatusCode::from_u16(worker_response.status) else {
            return peer_response(response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "invalid Worker status",
            ));
        };
        status
    };
    let mut builder = Response::builder().status(wire_status);
    for (name, value) in worker_response.headers {
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "connection" | "content-length" | "transfer-encoding"
        ) {
            continue;
        }
        builder = builder.header(name, value);
    }
    if let Some(target) = worker_response.ws {
        if let Ok(value) = serde_json::to_string(&target) {
            builder = builder.header("x-celld-ws-target", value);
        }
    }
    // Say whether this body is streamed. The peer reads an unmarked body
    // rather than handing it on, so without this every response looked
    // buffered and streaming was off across the hop.
    if worker_response.stream.is_some() {
        builder = builder.header("x-celld-body-stream", "1");
    }
    let body = match worker_response.stream {
        Some(stream) => {
            let stream = stream.map(|chunk| {
                chunk
                    .map(|bytes| Frame::data(Bytes::from(bytes)))
                    .map_err(std::io::Error::other)
            });
            StreamBody::new(stream).boxed_unsync()
        }
        None => Full::new(Bytes::from(worker_response.body))
            .map_err(|never| match never {})
            .boxed_unsync(),
    };
    peer_response(builder.body(body).expect("Worker peer response"))
}

#[derive(Debug)]
struct StalePeerRoute {
    scope: String,
}

impl std::fmt::Display for StalePeerRoute {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "peer no longer owns {}", self.scope)
    }
}

impl std::error::Error for StalePeerRoute {}

#[derive(Debug)]
struct RoutedRequestError(RequestError);

impl std::fmt::Display for RoutedRequestError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "route failed: {:?}", self.0)
    }
}

impl std::error::Error for RoutedRequestError {}

fn classify_remote_attempt(error: &anyhow::Error) -> celld_logic::routing::Attempt {
    if error.downcast_ref::<StalePeerRoute>().is_some() {
        celld_logic::routing::Attempt::NotOwner
    } else if error
        .downcast_ref::<reqwest::Error>()
        .is_some_and(reqwest::Error::is_connect)
    {
        celld_logic::routing::Attempt::NeverConnected
    } else {
        celld_logic::routing::Attempt::Ambiguous
    }
}

struct WebSocketRouteTiming {
    started: Instant,
    route_resolution_us: u64,
    dispatch_us: u64,
    attempts: u8,
}

impl WebSocketRouteTiming {
    fn emit(
        &self,
        app: &AppHandle,
        scope: &str,
        request_id: Option<RequestId>,
        outcome: &str,
        route: &str,
        peer_node: &str,
    ) {
        let request_id = request_id
            .map(celld::js::request_id_string)
            .unwrap_or_default();
        let (node, region) = app
            .runtime
            .as_ref()
            .map_or(("", ""), |runtime| (runtime.node(), runtime.region()));
        tracing::debug!(
            target: "timing",
            event = "websocket_route_timing",
            outcome,
            route,
            peer_node,
            scope,
            request_id,
            node,
            region,
            runtime_version = env!("CARGO_PKG_VERSION"),
            attempts = self.attempts,
            total_us = self.started.elapsed().as_micros() as u64,
            route_resolution_us = self.route_resolution_us,
            dispatch_us = self.dispatch_us,
            "WebSocket cell request resolved"
        );
    }
}

/// The output gate for the co-hosted (same-isolate) Durable Object fast path.
/// That path runs a resident DO's `fetch` inline, bypassing `dispatch_do_call`;
/// when it writes, the inline handler calls here to hold its response until the
/// cell is durable. Reuses the routed machinery: `request` pins the cell (no
/// eviction mid-wait) and `gate_write` drives the core gate. `Ok` releases the
/// inline response; `Err` breaks the call, as a routed gate failure would.
pub(super) async fn dispatch_gate(app: AppHandle, req: celld::host::GateReq) {
    if !app.output_gate {
        let _ = req.reply.send(Ok(()));
        return;
    }
    let routed = match app.request(req.scope.clone()).await {
        Ok(routed) => routed,
        Err(error) => {
            let _ = req.reply.send(Err(error));
            return;
        }
    };
    // The guard pins the cell and releases the request on drop, so the else
    // branch does not leak the just-acquired request.
    let _activity = app.activity(routed.request, req.scope.clone());
    let result = if routed.route == Route::Local {
        app.gate_write(routed.request, req.position).await
    } else {
        // The owning isolate should route the cell locally; if it moved off the
        // node mid-call, fail closed rather than acknowledge an unproven write.
        Err(RequestError::NodeFenced)
    };
    let _ = req.reply.send(result);
}

pub(super) async fn dispatch_do_call(app: AppHandle, call: DoCallReq) {
    let DoCallReq {
        request_id,
        cancel,
        scope,
        name,
        url,
        method,
        body,
        headers,
        reply,
    } = call;
    let mut cancel = cancel;
    let mut websocket_timing = headers
        .iter()
        .any(|(name, value)| {
            name.eq_ignore_ascii_case("upgrade") && value.eq_ignore_ascii_case("websocket")
        })
        .then(|| WebSocketRouteTiming {
            started: Instant::now(),
            route_resolution_us: 0,
            dispatch_us: 0,
            attempts: 0,
        });
    let operation = async {
        let mut dispatcher = celld_logic::routing::Dispatcher::default();
        loop {
            if let Some(timing) = websocket_timing.as_mut() {
                timing.attempts = timing.attempts.saturating_add(1);
            }
            // Resolve ownership even if a cancellable caller has already
            // disconnected. Once a local route is definite, queue Fetch then
            // AbortFetch in order so a cold actor observes an incoming Request
            // whose signal is already aborted instead of never running at all.
            let route_started = Instant::now();
            let routed = match app.request(scope.clone()).await {
                Ok(routed) => routed,
                Err(error) => {
                    if let Some(timing) = websocket_timing.as_mut() {
                        timing.route_resolution_us = timing
                            .route_resolution_us
                            .saturating_add(route_started.elapsed().as_micros() as u64);
                        timing.emit(&app, &scope, request_id, "route_error", "", "");
                    }
                    break Err(anyhow::Error::new(RoutedRequestError(error)));
                }
            };
            if let Some(timing) = websocket_timing.as_mut() {
                timing.route_resolution_us = timing
                    .route_resolution_us
                    .saturating_add(route_started.elapsed().as_micros() as u64);
            }
            let Routed { request, route } = routed;
            let (node, addr, epoch, peer_protocol) = match route {
                Route::Local => {
                    let dispatch_started = Instant::now();
                    let _activity = app.activity(request, scope.clone());
                    let result = async {
                        let runtime = app.runtime.as_ref().context("no cell runtime")?;
                        let response = runtime
                            .fetch_cell(
                                scope.clone(),
                                name,
                                RuntimeFetch {
                                    url,
                                    method,
                                    body,
                                    headers,
                                    request_id,
                                },
                                cancel.take(),
                            )
                            .await?;
                        if let Some(target) = &response.ws {
                            let kind = if celld::js::ws_hibernatable(target.id).unwrap_or(false) {
                                WebSocketKind::Hibernatable
                            } else {
                                WebSocketKind::Regular
                            };
                            app.websocket_opened(target.scope.clone(), target.id, kind)
                                .await?;
                        }
                        Ok(response)
                    }
                    .await;
                    // Output gate (RPO=0): a handler that advanced the cell's
                    // write position has its response held until the core proves
                    // the cell durable. The request is still pinned (the
                    // activity guard has not dropped), so it fails rather than
                    // acknowledges a write the node cannot prove durable.
                    let result = match result {
                        Ok(response) => match response.write_position.filter(|_| app.output_gate) {
                            Some(position) => match app.gate_write(request, position).await {
                                Ok(()) => Ok(response),
                                Err(error) => Err(anyhow::Error::new(RoutedRequestError(error))),
                            },
                            None => Ok(response),
                        },
                        Err(error) => Err(error),
                    };
                    if let Some(timing) = websocket_timing.as_mut() {
                        timing.dispatch_us = timing
                            .dispatch_us
                            .saturating_add(dispatch_started.elapsed().as_micros() as u64);
                        timing.emit(
                            &app,
                            &scope,
                            request_id,
                            if result.is_ok() { "ok" } else { "error" },
                            "local",
                            app.runtime.as_ref().map_or("", RuntimeManager::node),
                        );
                    }
                    break result;
                }
                Route::Remote {
                    node,
                    addr,
                    epoch,
                    peer_protocol,
                } => (node, addr, epoch, peer_protocol),
            };
            let dispatch_started = Instant::now();
            let remote_call = async {
                anyhow::ensure!(
                    peer_protocol == peer_auth::PROTOCOL_VERSION,
                    "peer {node} speaks incompatible protocol {peer_protocol}"
                );
                let encoded = serde_json::json!({
                    "name": &name,
                    "url": &url,
                    "method": &method,
                    "bodyBase64": base64::engine::general_purpose::STANDARD.encode(&body),
                    "headers": &headers,
                    "requestId": request_id.map(celld::js::request_id_string),
                    "capacityHandoff": epoch == 0,
                });
                let encoded = serde_json::to_vec(&encoded)?;
                let path = format!("/__do/{scope}");
                let request = app.peer_auth.sign(
                    app.peer_http.post(format!("http://{addr}{path}")),
                    "POST",
                    &path,
                    &encoded,
                    &node,
                )?;
                let response =
                    request.body(encoded).send().await.map_err(|error| {
                        owner_unreachable(&scope, &addr, anyhow::Error::new(error))
                    })?;
                peer_auth::validate_response(response.headers())?;
                if response
                    .headers()
                    .get(STALE_ROUTE_HEADER)
                    .is_some_and(|value| value == STALE_ROUTE_VALUE)
                {
                    return Err(owner_unreachable(
                        &scope,
                        &addr,
                        anyhow::Error::new(StalePeerRoute {
                            scope: scope.clone(),
                        }),
                    ));
                }
                let mut websocket: Option<WsTarget> = response
                    .headers()
                    .get("x-celld-ws-target")
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| serde_json::from_str(value).ok());
                if let Some(target) = websocket.as_mut() {
                    target.peer_node = Some(node.clone());
                    target.peer_addr = Some(addr.clone());
                    target.peer_epoch = Some(epoch);
                }
                let status = if websocket.is_some() && response.status() == StatusCode::OK {
                    101
                } else {
                    response.status().as_u16()
                };
                let headers = response
                    .headers()
                    .iter()
                    .filter(|(name, _)| {
                        name.as_str() != "x-celld-ws-target"
                            && name.as_str() != "x-celld-body-stream"
                    })
                    .filter_map(|(name, value)| {
                        value
                            .to_str()
                            .ok()
                            .map(|value| (name.to_string(), value.to_string()))
                    })
                    .collect();
                let (body, stream) = if websocket.is_some() {
                    (Vec::new(), None)
                } else {
                    // Every proxied body streams through, marked or not. The
                    // owner already ran the request, so a failure mid-body is
                    // ambiguous and must surface without a redispatch -- and
                    // streaming makes that structural: the 200 head has gone
                    // out before the failure is known, a chunk error aborts
                    // the client's read instead of ending it cleanly, and
                    // nothing upstream of a sent head can re-send. Buffering
                    // here was the old shape; it turned a truncated body into
                    // a whole-response failure after the owner had committed.
                    (
                        Vec::new(),
                        Some(celld::js::reqwest_response_stream(response)),
                    )
                };
                Ok(HttpResponse {
                    status,
                    headers,
                    body,
                    ws: websocket,
                    stream,
                    // A proxied remote response wrote on the owner, not here.
                    write_position: None,
                })
            };
            let remote = match cancel.as_mut() {
                Some(cancel) => tokio::select! {
                    remote = remote_call => remote,
                    _ = cancel => break Err(anyhow::anyhow!("Durable Object call cancelled")),
                },
                None => remote_call.await,
            };
            if let Some(timing) = websocket_timing.as_mut() {
                timing.dispatch_us = timing
                    .dispatch_us
                    .saturating_add(dispatch_started.elapsed().as_micros() as u64);
            }
            match remote {
                Ok(response) => {
                    if let Some(timing) = websocket_timing.as_ref() {
                        timing.emit(&app, &scope, request_id, "ok", "remote", &node);
                    }
                    break Ok(response);
                }
                Err(error) => {
                    // Epoch zero is a candidate, not an owner. A signed peer
                    // refusal proves this attempt did not execute and should
                    // not consume the ordinary one-owner stale-route budget;
                    // the core excludes that exact load sample before the
                    // next deterministic placement decision.
                    let capacity_refused = epoch == 0
                        && error
                            .chain()
                            .any(|cause| cause.downcast_ref::<StalePeerRoute>().is_some());
                    if capacity_refused {
                        app.invalidate_remote(scope.clone(), node, epoch).await;
                        continue;
                    }
                    let attempt = classify_remote_attempt(&error);
                    if matches!(
                        dispatcher.on_failure(attempt),
                        celld_logic::routing::Next::Redispatch { .. }
                    ) {
                        app.invalidate_remote(scope.clone(), node, epoch).await;
                        continue;
                    }
                    if let Some(timing) = websocket_timing.as_ref() {
                        timing.emit(&app, &scope, request_id, "error", "remote", &node);
                    }
                    break Err(error);
                }
            }
        }
    };
    let result = operation.await;
    let _ = reply.send(result);
}

pub(super) async fn dispatch_rpc_call(app: AppHandle, call: RpcCallReq) {
    let RpcCallReq {
        scope,
        name,
        method,
        args,
        reply,
    } = call;
    let result = async {
        let mut dispatcher = celld_logic::routing::Dispatcher::default();
        loop {
            let Routed { request, route } = app
                .request(scope.clone())
                .await
                .map_err(|error| anyhow::anyhow!("route RPC {scope}: {error:?}"))?;
            let (node, addr, epoch, peer_protocol) = match route {
                Route::Local => {
                    let _activity = app.activity(request, scope.clone());
                    return app
                        .runtime
                        .as_ref()
                        .context("no cell runtime")?
                        .rpc(scope, name, method, args)
                        .await;
                }
                Route::Remote {
                    node,
                    addr,
                    epoch,
                    peer_protocol,
                } => (node, addr, epoch, peer_protocol),
            };
            anyhow::ensure!(
                peer_protocol == peer_auth::PROTOCOL_VERSION,
                "peer {node} speaks incompatible protocol {peer_protocol}"
            );
            let structured = matches!(args, RpcData::V8(_));
            let envelope = match &args {
                RpcData::Json(json) => serde_json::json!({
                    "name": &name,
                    "method": &method,
                    "args": serde_json::from_str::<serde_json::Value>(json)
                        .unwrap_or_else(|_| serde_json::json!([])),
                }),
                RpcData::V8(bytes) => serde_json::json!({
                    "name": &name,
                    "method": &method,
                    "sc": base64::engine::general_purpose::STANDARD.encode(bytes),
                }),
            };
            let encoded = serde_json::to_vec(&envelope)?;
            let path = format!("/__rpc/{scope}");
            let request = app.peer_auth.sign(
                app.peer_http.post(format!("http://{addr}{path}")),
                "POST",
                &path,
                &encoded,
                &node,
            )?;
            let response = request.body(encoded).send().await;
            let response = match response {
                Ok(response) => response,
                Err(error) => {
                    let attempt = classify_remote_attempt(&anyhow::Error::new(error));
                    if matches!(
                        dispatcher.on_failure(attempt),
                        celld_logic::routing::Next::Redispatch { .. }
                    ) {
                        app.invalidate_remote(scope.clone(), node, epoch).await;
                        continue;
                    }
                    return Err(anyhow::anyhow!("remote RPC transport failed"));
                }
            };
            peer_auth::validate_response(response.headers())?;
            if response
                .headers()
                .get(STALE_ROUTE_HEADER)
                .is_some_and(|value| value == STALE_ROUTE_VALUE)
            {
                if matches!(
                    dispatcher.on_failure(celld_logic::routing::Attempt::NotOwner),
                    celld_logic::routing::Next::Redispatch { .. }
                ) {
                    app.invalidate_remote(scope.clone(), node, epoch).await;
                    continue;
                }
                anyhow::bail!("remote RPC owner was stale");
            }
            anyhow::ensure!(
                response.status().is_success(),
                "remote RPC failed with {}",
                response.status()
            );
            return Ok(if structured {
                RpcData::V8(response.bytes().await?.to_vec())
            } else {
                RpcData::Json(response.text().await?)
            });
        }
    }
    .await;
    let _ = reply.send(result);
}

async fn request_payload(
    request: Request<Incoming>,
) -> Result<(String, String, Vec<u8>, Vec<(String, String)>), HttpReply> {
    let (parts, body) = request.into_parts();
    let url = request_url(&parts);
    let body = body.collect().await.map_err(|error| {
        response(
            StatusCode::BAD_REQUEST,
            format!("request body failed: {error}"),
        )
    })?;
    let headers = parts
        .headers
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.to_string(), value.to_string()))
        })
        .collect();
    Ok((
        url,
        parts.method.to_string(),
        body.to_bytes().to_vec(),
        headers,
    ))
}

/// `request.url` must name the URL the client asked for, because applications
/// route on its hostname and build absolute redirects from it. Cloudflare
/// reports the real scheme and host, so celld reads the same sources: the
/// absolute-form URI, then the pair an ingress proxy forwards, then Host.
/// `celld.local` remains the fallback for a request that carries none of them.
fn request_url(parts: &hyper::http::request::Parts) -> String {
    if parts.uri.authority().is_some() {
        return parts.uri.to_string();
    }
    let first = |name| {
        parts
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(',').next())
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    let host = first("x-forwarded-host")
        .or_else(|| first("host"))
        .unwrap_or("celld.local");
    let scheme = first("x-forwarded-proto").unwrap_or("http");
    format!("{scheme}://{host}{}", parts.uri)
}

async fn internal_do(request: Request<Incoming>, app: AppHandle, scope: String) -> HttpReply {
    let method = request.method().clone();
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or_else(|| request.uri().path().to_string(), ToString::to_string);
    let request_headers = request.headers().clone();
    let body = match request.into_body().collect().await {
        Ok(body) => body.to_bytes(),
        Err(error) => {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                format!("invalid body: {error}"),
            ));
        }
    };
    if let Err(error) = app.peer_auth.verify(
        &method,
        &path_and_query,
        &request_headers,
        &body,
        app.peer_auth.source(),
    ) {
        let mut denied = response(error.status(), error.message());
        if matches!(error, peer_auth::VerifyError::WrongTarget) {
            denied.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
        }
        return peer_response(denied);
    }
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                format!("invalid JSON: {error}"),
            ));
        }
    };
    let url = value
        .get("url")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("http://cell/")
        .to_string();
    let method = value
        .get("method")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("GET")
        .to_string();
    let name = value
        .get("name")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    let request_body = value
        .get("bodyBase64")
        .and_then(serde_json::Value::as_str)
        .and_then(|body| base64::engine::general_purpose::STANDARD.decode(body).ok())
        .unwrap_or_default();
    let headers = serde_json::from_value(
        value
            .get("headers")
            .cloned()
            .unwrap_or_else(|| serde_json::json!([])),
    )
    .unwrap_or_default();
    let request_id = value
        .get("requestId")
        .and_then(serde_json::Value::as_str)
        .and_then(celld::js::parse_request_id);
    let capacity_handoff = value
        .get("capacityHandoff")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let routed = if capacity_handoff {
        app.capacity_request(scope.clone()).await
    } else {
        app.request(scope.clone()).await
    };
    let result = match routed {
        Ok(Routed {
            request,
            route: Route::Local,
        }) => {
            let _activity = app.activity(request, scope.clone());
            let Some(runtime) = &app.runtime else {
                return response(StatusCode::SERVICE_UNAVAILABLE, "no cell runtime");
            };
            let abort_scope = scope.clone();
            // The forwarding node hangs up when its own client does, so this
            // connection going away is the cancellation signal reaching the
            // owner -- and it arrives as a drop, which is why it is a guard
            // rather than the channel `fetch_cell` takes. Without it a handler
            // keeps running on the owner for a client that left the node it
            // dialled.
            let mut abort = AbortPeerFetchOnHangUp {
                runtime: runtime.clone(),
                scope: abort_scope,
                request_id,
            };
            match runtime
                .fetch_cell(
                    scope,
                    name,
                    RuntimeFetch {
                        url,
                        method,
                        body: request_body,
                        headers,
                        request_id,
                    },
                    None,
                )
                .await
            {
                Ok(worker_response) => {
                    abort.request_id = None;
                    // Output gate (RPO=0): a peer-served handler that advanced
                    // the cell's committed position holds its reply until the
                    // cell is proven durable, exactly as the local dispatch
                    // path does. This path used to acknowledge unproven writes
                    // — the loss the takeover tests catch. The activity guard
                    // is still alive, so the request stays pinned across the
                    // wait.
                    if let Some(position) =
                        worker_response.write_position.filter(|_| app.output_gate)
                    {
                        if let Err(error) = app.gate_write(request, position).await {
                            return peer_response(response(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                format!("durability unproven: {error:?}"),
                            ));
                        }
                    }
                    if let Some(target) = &worker_response.ws {
                        let kind = if celld::js::ws_hibernatable(target.id).unwrap_or(false) {
                            WebSocketKind::Hibernatable
                        } else {
                            WebSocketKind::Regular
                        };
                        if let Err(error) = app
                            .websocket_opened(target.scope.clone(), target.id, kind)
                            .await
                        {
                            return peer_response(response(
                                StatusCode::SERVICE_UNAVAILABLE,
                                format!("WebSocket core registration failed: {error:#}"),
                            ));
                        }
                    }
                    peer_runtime_response(worker_response)
                }
                Err(error) => response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("cell Worker failed: {error:#}"),
                ),
            }
        }
        Ok(Routed {
            route: Route::Remote { .. },
            ..
        }) => {
            let mut stale = response(StatusCode::CONFLICT, "stale route");
            stale.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
            stale
        }
        Err(RequestError::CapacityExhausted) => {
            let mut stale = response(StatusCode::CONFLICT, "capacity exhausted");
            stale.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
            stale
        }
        Err(error) => response(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("route failed: {error:?}"),
        ),
    };
    peer_response(result)
}

async fn internal_abort(request: Request<Incoming>, app: AppHandle, path: String) -> HttpReply {
    let (parts, body) = request.into_parts();
    let body = match body.collect().await {
        Ok(body) => body.to_bytes(),
        Err(error) => {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                format!("invalid abort body: {error}"),
            ));
        }
    };
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        &parts.method,
        &path_and_query,
        &parts.headers,
        &body,
        app.peer_auth.source(),
    ) {
        let mut denied = response(error.status(), error.message());
        if matches!(error, peer_auth::VerifyError::WrongTarget) {
            denied.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
        }
        return peer_response(denied);
    }
    if parts.method != hyper::Method::POST {
        return peer_response(response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        ));
    }
    let Some((encoded_scope, encoded_request)) = path
        .strip_prefix("/__abort/")
        .and_then(|rest| rest.rsplit_once('/'))
    else {
        return peer_response(response(StatusCode::BAD_REQUEST, "invalid abort target"));
    };
    let scope = match percent_encoding::percent_decode_str(encoded_scope).decode_utf8() {
        Ok(scope) => scope.into_owned(),
        Err(_) => return peer_response(response(StatusCode::BAD_REQUEST, "invalid abort scope")),
    };
    let Some(request_id) = celld::js::parse_request_id(encoded_request) else {
        return peer_response(response(StatusCode::BAD_REQUEST, "invalid request id"));
    };
    let result = match app.request(scope.clone()).await {
        Ok(Routed {
            request,
            route: Route::Local,
        }) => {
            let _activity = app.activity(request, scope.clone());
            match &app.runtime {
                Some(runtime) => {
                    runtime.abort_fetch(&scope, request_id);
                    response(StatusCode::NO_CONTENT, Bytes::new())
                }
                None => response(StatusCode::SERVICE_UNAVAILABLE, "no cell runtime"),
            }
        }
        Ok(Routed {
            route: Route::Remote { .. },
            ..
        }) => {
            let mut stale = response(StatusCode::CONFLICT, "stale route");
            stale.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
            stale
        }
        Err(error) => response(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("abort route failed: {error:?}"),
        ),
    };
    peer_response(result)
}

async fn internal_rpc(request: Request<Incoming>, app: AppHandle, scope: String) -> HttpReply {
    let method = request.method().clone();
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or_else(|| request.uri().path().to_string(), ToString::to_string);
    let request_headers = request.headers().clone();
    let body = match request.into_body().collect().await {
        Ok(body) => body.to_bytes(),
        Err(error) => {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                format!("invalid body: {error}"),
            ));
        }
    };
    if let Err(error) = app.peer_auth.verify(
        &method,
        &path_and_query,
        &request_headers,
        &body,
        app.peer_auth.source(),
    ) {
        let mut denied = response(error.status(), error.message());
        if matches!(error, peer_auth::VerifyError::WrongTarget) {
            denied.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
        }
        return peer_response(denied);
    }
    let value: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(error) => {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                format!("invalid JSON: {error}"),
            ));
        }
    };
    let name = value
        .get("name")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    let rpc_method = value
        .get("method")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string();
    let args = match value.get("sc").and_then(serde_json::Value::as_str) {
        Some(bytes) => RpcData::V8(
            base64::engine::general_purpose::STANDARD
                .decode(bytes)
                .unwrap_or_default(),
        ),
        None => RpcData::Json(
            value
                .get("args")
                .cloned()
                .unwrap_or_else(|| serde_json::json!([]))
                .to_string(),
        ),
    };
    let result = match app.request(scope.clone()).await {
        Ok(Routed {
            request,
            route: Route::Local,
        }) => {
            let _activity = app.activity(request, scope.clone());
            let Some(runtime) = &app.runtime else {
                return peer_response(response(StatusCode::SERVICE_UNAVAILABLE, "no cell runtime"));
            };
            runtime.rpc(scope, name, rpc_method, args).await
        }
        Ok(Routed {
            route: Route::Remote { .. },
            ..
        }) => {
            let mut stale = response(StatusCode::CONFLICT, "stale route");
            stale.headers_mut().insert(
                hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
                hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
            );
            return peer_response(stale);
        }
        Err(error) => Err(anyhow::anyhow!("route failed: {error:?}")),
    };
    match result {
        Ok(RpcData::Json(json)) => peer_response(
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/json")
                .body(
                    Full::new(Bytes::from(json))
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .expect("RPC JSON response"),
        ),
        Ok(RpcData::V8(bytes)) => peer_response(
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/octet-stream")
                .body(
                    Full::new(Bytes::from(bytes))
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                )
                .expect("RPC clone response"),
        ),
        Err(error) => peer_response(response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("RPC failed: {error:#}"),
        )),
    }
}

async fn dispatch_ws_message(
    app: &AppHandle,
    scope: &str,
    ws_id: u64,
    data: WsIn,
) -> anyhow::Result<()> {
    let Routed { request, route } = app
        .request(scope.to_string())
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    let activity = app.activity(request, scope.to_string());
    let dispatch = app
        .runtime
        .as_ref()
        .context("no cell runtime")?
        .ws_message(scope.to_string(), ws_id, data)
        .await?;
    // The gate captured the handler's outbound frames. With the gate armed, hand
    // them to the cell's barrier queue; else flush them as the handler produced
    // them. Either way the frames only reach a socket from here.
    if !app.output_gate {
        celld::js::ws_emit_batch(dispatch.frames);
    } else if !dispatch.frames.is_empty() || dispatch.write_position.is_some() {
        app.ws_output(
            request,
            scope.to_string(),
            dispatch.frames,
            dispatch.write_position,
        )
        .await;
    }
    drop(activity);
    Ok(())
}

async fn dispatch_ws_closed(
    app: &AppHandle,
    scope: &str,
    ws_id: u64,
    code: u16,
    reason: String,
    was_clean: bool,
) -> anyhow::Result<()> {
    let Routed { request, route } = app
        .request(scope.to_string())
        .await
        .map_err(|error| anyhow::anyhow!("route WebSocket close {scope}: {error:?}"))?;
    anyhow::ensure!(route == Route::Local, "WebSocket owner moved off node");
    let _activity = app.activity(request, scope.to_string());
    app.runtime
        .as_ref()
        .context("no cell runtime")?
        .ws_closed(scope.to_string(), ws_id, code, reason, was_clean)
        .await
}

async fn finish_websocket(
    app: &AppHandle,
    target: &WsTarget,
    code: u16,
    reason: String,
    was_clean: bool,
) {
    let _ = dispatch_ws_closed(app, &target.scope, target.id, code, reason, was_clean).await;
    app.websocket_closed(target.scope.clone(), target.id);
    celld::js::ws_unregister(target.id);
}

enum OutboundWebSocketSink {
    Cell { app: Box<AppHandle>, scope: String },
    Isolate(celld::host::WsPullSender),
}

impl OutboundWebSocketSink {
    async fn open(&self, websocket: u64, protocol: String) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, scope } => {
                let Routed { request, route } = app
                    .request(scope.clone())
                    .await
                    .map_err(|error| anyhow::anyhow!("route outbound WebSocket: {error:?}"))?;
                anyhow::ensure!(
                    route == Route::Local,
                    "outbound WebSocket cell moved off node"
                );
                let _activity = app.activity(request, scope.clone());
                app.websocket_opened(scope.clone(), websocket, WebSocketKind::Outbound)
                    .await?;
                let result = app
                    .runtime
                    .as_ref()
                    .context("no cell runtime")?
                    .ws_open(scope.clone(), websocket, protocol)
                    .await;
                if result.is_err() {
                    app.websocket_closed(scope.clone(), websocket);
                }
                result
            }
            Self::Isolate(tx) => tx
                .send(celld::host::WsPull::Open(protocol))
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn message(&self, websocket: u64, data: WsIn) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, scope } => dispatch_ws_message(app, scope, websocket, data).await,
            Self::Isolate(tx) => tx
                .send(match data {
                    WsIn::Text(text) => celld::host::WsPull::Text(text),
                    WsIn::Binary(bytes) => celld::host::WsPull::Binary(bytes),
                })
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    async fn closed(
        &self,
        websocket: u64,
        code: u16,
        reason: String,
        was_clean: bool,
    ) -> anyhow::Result<()> {
        match self {
            Self::Cell { app, scope } => {
                let result =
                    dispatch_ws_closed(app, scope, websocket, code, reason, was_clean).await;
                app.websocket_closed(scope.clone(), websocket);
                result
            }
            Self::Isolate(tx) => tx
                .send(celld::host::WsPull::Close(code, reason, was_clean))
                .map_err(|_| anyhow::anyhow!("isolate stopped reading WebSocket")),
        }
    }

    fn scope(&self) -> &str {
        match self {
            Self::Cell { scope, .. } => scope,
            Self::Isolate(_) => "",
        }
    }
}

pub(super) async fn outbound_websocket_task(
    app: AppHandle,
    request: celld::host::OutboundWsReq,
) -> anyhow::Result<()> {
    use fastwebsockets::OpCode;
    use hyper::header::{HeaderMap, HeaderName, HeaderValue, SEC_WEBSOCKET_PROTOCOL};

    let celld::host::OutboundWsReq {
        scope,
        id,
        url,
        protocols,
        pull,
        headers,
        want_response,
        reply,
    } = request;
    let sink = match pull {
        Some(pull) => OutboundWebSocketSink::Isolate(pull),
        None => OutboundWebSocketSink::Cell {
            app: Box::new(app),
            scope: scope.clone(),
        },
    };
    let mut handshake = HeaderMap::new();
    for (name, value) in &headers {
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "upgrade"
                | "connection"
                | "sec-websocket-key"
                | "sec-websocket-version"
                | "sec-websocket-protocol"
                | "host"
        ) {
            continue;
        }
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) else {
            continue;
        };
        handshake.insert(name, value);
    }
    if !protocols.is_empty() {
        handshake.insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_str(&protocols.join(", "))
                .context("invalid WebSocket subprotocol")?,
        );
    }
    let timeout = std::time::Duration::from_secs(10);
    let connected = tokio::time::timeout(timeout, celld::ws_client::connect(&url, handshake)).await;
    let connection = match connected {
        Ok(Ok(connection)) => connection,
        Ok(Err(celld::ws_client::Error::Declined(declined))) if want_response => {
            let declined = DeclinedUpgrade {
                status: declined.status.as_u16(),
                headers: declined
                    .headers
                    .iter()
                    .map(|(name, value)| {
                        (
                            name.as_str().to_string(),
                            value.to_str().unwrap_or_default().to_string(),
                        )
                    })
                    .collect(),
                body: declined.body,
            };
            let _ = reply.send(Ok(OutboundWsOpen {
                protocol: None,
                declined: Some(declined),
            }));
            return Ok(());
        }
        Ok(Err(error)) => {
            let _ = reply.send(Err(anyhow::anyhow!("{error}")));
            return Ok(());
        }
        Err(_) => {
            let _ = reply.send(Err(anyhow::anyhow!(
                "outbound WebSocket handshake timed out after {}ms",
                timeout.as_millis()
            )));
            return Ok(());
        }
    };
    let mut socket = fastwebsockets::FragmentCollector::new(connection.socket);
    let protocol = connection
        .headers
        .get(SEC_WEBSOCKET_PROTOCOL)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if protocol
        .as_ref()
        .is_some_and(|selected| !protocols.iter().any(|offered| offered == selected))
    {
        let _ = reply.send(Err(anyhow::anyhow!(
            "server selected an unrequested WebSocket subprotocol"
        )));
        return Ok(());
    }

    let (outbound, mut outputs) = mpsc::unbounded_channel();
    if matches!(sink, OutboundWebSocketSink::Cell { .. }) {
        celld::js::ws_register_outbound(id, sink.scope());
    }
    celld::js::ws_register(id, outbound);
    if let Err(error) = sink
        .open(id, protocol.as_deref().unwrap_or_default().to_string())
        .await
    {
        celld::js::ws_unregister(id);
        let _ = reply.send(Err(error));
        return Ok(());
    }
    if reply
        .send(Ok(OutboundWsOpen {
            protocol,
            declined: None,
        }))
        .is_err()
    {
        let _ = sink
            .closed(id, 1006, "opening event was cancelled".into(), false)
            .await;
        celld::js::ws_unregister(id);
        return Ok(());
    }

    let mut close = (1006, String::new(), false);
    loop {
        tokio::select! {
            // Ping is answered by the collector's auto-pong, as the previous
            // client library also did unprompted.
            incoming = socket.read_frame() => {
                let Ok(frame) = incoming else { break };
                let delivered = match frame.opcode {
                    OpCode::Text => sink.message(
                        id,
                        WsIn::Text(
                            String::from_utf8_lossy(&frame.payload).into_owned(),
                        ),
                    ).await,
                    OpCode::Binary => sink.message(
                        id,
                        WsIn::Binary(frame.payload.to_vec()),
                    ).await,
                    OpCode::Close => {
                        close = websocket_close_details(&frame.payload);
                        break;
                    }
                    _ => Ok(()),
                };
                if delivered.is_err() { break; }
            }
            output = outputs.recv() => {
                let Some(output) = output else { break };
                if let WsOut::Close(code, reason) = &output {
                    close = (*code, reason.clone(), true);
                }
                if !write_ws_out(&mut socket, output).await { break; }
            }
        }
    }
    let _ = sink.closed(id, close.0, close.1, close.2).await;
    celld::js::ws_unregister(id);
    Ok(())
}

fn websocket_close_details(payload: &[u8]) -> (u16, String, bool) {
    match payload {
        [] => (1005, String::new(), true),
        [_] => (1002, String::new(), false),
        [first, second, reason @ ..] => match std::str::from_utf8(reason) {
            Ok(reason) => (
                u16::from_be_bytes([*first, *second]),
                reason.to_string(),
                true,
            ),
            Err(_) => (1007, String::new(), false),
        },
    }
}

async fn write_ws_out<S>(ws: &mut fastwebsockets::FragmentCollector<S>, out: WsOut) -> bool
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use fastwebsockets::Frame;
    let keep_open = matches!(out, WsOut::Text(_) | WsOut::Binary(_));
    let frame = match out {
        WsOut::Text(text) => Frame::text(text.into_bytes().into()),
        WsOut::Binary(data) => Frame::binary(data.into()),
        WsOut::Close(code, reason) => Frame::close(code, reason.as_bytes()),
    };
    ws.write_frame(frame).await.is_ok() && keep_open
}

async fn websocket_task<S>(
    app: AppHandle,
    target: WsTarget,
    mut socket: fastwebsockets::WebSocket<S>,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use fastwebsockets::OpCode;
    socket.set_auto_close(false);
    let mut socket = fastwebsockets::FragmentCollector::new(socket);
    let (outbound, mut outputs) = mpsc::unbounded_channel();
    celld::js::ws_register(target.id, outbound);
    let mut close = (1006, String::new(), false);
    loop {
        tokio::select! {
            frame = socket.read_frame() => {
                let Ok(frame) = frame else { break };
                let result = match frame.opcode {
                    OpCode::Text => dispatch_ws_message(
                        &app,
                        &target.scope,
                        target.id,
                        WsIn::Text(String::from_utf8_lossy(&frame.payload).into_owned()),
                    ).await,
                    OpCode::Binary => dispatch_ws_message(
                        &app,
                        &target.scope,
                        target.id,
                        WsIn::Binary(frame.payload.to_vec()),
                    ).await,
                    OpCode::Close => {
                        close = websocket_close_details(&frame.payload);
                        break;
                    }
                    _ => Ok(()),
                };
                if result.is_err() { break; }
            }
            output = outputs.recv() => {
                let Some(output) = output else { break };
                if !write_ws_out(&mut socket, output).await { break; }
            }
        }
    }
    if let Err(error) = dispatch_ws_closed(
        &app,
        &target.scope,
        target.id,
        close.0,
        close.1.clone(),
        close.2,
    )
    .await
    {
        tracing::warn!(
            %error,
            scope = %target.scope,
            websocket = target.id,
            "WebSocket close dispatch failed"
        );
    }

    // The close handler is allowed to choose the response code and reason.
    // Its output is queued while dispatch_ws_closed drives V8, so flush it
    // before unregistering the socket or considering a protocol-level echo.
    let mut handler_sent_close = false;
    while let Ok(output) = outputs.try_recv() {
        handler_sent_close |= matches!(output, WsOut::Close(_, _));
        if !write_ws_out(&mut socket, output).await {
            break;
        }
    }
    if let Some(code) =
        celld_logic::schedule::websocket_echo_close(close.0, close.2, handler_sent_close)
    {
        let _ = write_ws_out(&mut socket, WsOut::Close(code, close.1)).await;
    }
    app.websocket_closed(target.scope.clone(), target.id);
    celld::js::ws_unregister(target.id);
}

async fn remote_websocket_task<S>(
    app: AppHandle,
    target: WsTarget,
    mut client: fastwebsockets::WebSocket<S>,
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use fastwebsockets::{FragmentCollector, Frame as WsFrame, OpCode};

    let mut node = target
        .peer_node
        .clone()
        .context("remote WebSocket target has no node")?;
    let mut addr = target
        .peer_addr
        .clone()
        .context("remote WebSocket target has no address")?;
    let mut epoch = target
        .peer_epoch
        .context("remote WebSocket target has no owner epoch")?;
    let mut dispatcher = celld_logic::routing::Dispatcher::default();
    let mut peer = loop {
        let path = format!("/__ws/{}?id={}&epoch={epoch}", target.scope, target.id);
        let signed = app.peer_auth.signed_headers("GET", &path, &[], &node)?;
        match celld::ws_client::connect(&format!("ws://{addr}{path}"), signed).await {
            Ok(peer) => {
                peer_auth::validate_response(&peer.headers)?;
                break peer.socket;
            }
            Err(celld::ws_client::Error::Declined(declined))
                if declined
                    .headers
                    .get(STALE_ROUTE_HEADER)
                    .is_some_and(|value| value == STALE_ROUTE_VALUE) =>
            {
                let celld_logic::routing::Next::Redispatch { .. } =
                    dispatcher.on_failure(celld_logic::routing::Attempt::NotOwner)
                else {
                    anyhow::bail!("stale WebSocket route retry exhausted for {}", target.scope);
                };
                app.invalidate_remote(target.scope.clone(), node.clone(), epoch)
                    .await;
                let routed = app
                    .request(target.scope.clone())
                    .await
                    .map_err(|error| anyhow::anyhow!("refresh WebSocket route: {error:?}"))?;
                match routed.route {
                    Route::Remote {
                        node: fresh_node,
                        addr: fresh_addr,
                        epoch: fresh_epoch,
                        peer_protocol,
                    } => {
                        anyhow::ensure!(
                            peer_protocol == peer_auth::PROTOCOL_VERSION,
                            "peer {fresh_node} speaks incompatible protocol {peer_protocol}"
                        );
                        node = fresh_node;
                        addr = fresh_addr;
                        epoch = fresh_epoch;
                    }
                    Route::Local => {
                        drop(app.activity(routed.request, target.scope.clone()));
                        anyhow::bail!(
                            "WebSocket ownership moved local after remote target was created"
                        );
                    }
                }
            }
            Err(error) => {
                return Err(anyhow::anyhow!("{error}"))
                    .with_context(|| format!("connect WebSocket tunnel to peer {node} at {addr}"));
            }
        }
    };

    // Both halves speak the same implementation, so a frame crosses the hop
    // as itself. The one rewrite left is the close code: 1005 means "no code
    // was sent" and is not transmissible, so it becomes a plain 1000.
    client.set_auto_close(false);
    peer.set_auto_close(false);
    let mut client = FragmentCollector::new(client);
    let mut peer = FragmentCollector::new(peer);
    let mut client_open = true;
    loop {
        tokio::select! {
            frame = client.read_frame(), if client_open => {
                let frame = frame.context("read client WebSocket frame")?;
                let frame = match frame.opcode {
                    OpCode::Text | OpCode::Binary | OpCode::Ping | OpCode::Pong => frame,
                    OpCode::Close => {
                        client_open = false;
                        let (code, reason, _) = websocket_close_details(&frame.payload);
                        WsFrame::close(if code == 1005 { 1000 } else { code }, reason.as_bytes())
                    }
                    _ => continue,
                };
                if peer.write_frame(frame).await.is_err() {
                    if client_open {
                        let _ = client
                            .write_frame(WsFrame::close(1012, b"owner unavailable"))
                            .await;
                    }
                    break;
                }
            }
            frame = peer.read_frame() => {
                let frame = match frame {
                    Ok(frame) => frame,
                    Err(error) => {
                        if client_open {
                            let _ = client
                                .write_frame(WsFrame::close(1012, b"owner unavailable"))
                                .await;
                        }
                        return Err(anyhow::anyhow!("{error}"))
                            .context("read owner WebSocket frame");
                    }
                };
                let closing = frame.opcode == OpCode::Close;
                let frame = if closing {
                    let (code, reason, _) = websocket_close_details(&frame.payload);
                    WsFrame::close(if code == 1005 { 1000 } else { code }, reason.as_bytes())
                } else {
                    frame
                };
                client
                    .write_frame(frame)
                    .await
                    .context("write client WebSocket frame")?;
                if closing {
                    break;
                }
            }
        }
    }
    Ok(())
}

async fn handle_peer_websocket(
    mut request: Request<Incoming>,
    app: AppHandle,
    path: &str,
) -> HttpReply {
    let path_and_query = request
        .uri()
        .path_and_query()
        .map_or_else(|| path.to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        request.method(),
        &path_and_query,
        request.headers(),
        &[],
        app.peer_auth.source(),
    ) {
        return peer_response(response(error.status(), error.message()));
    }
    let Some(encoded_scope) = path.strip_prefix("/__ws/") else {
        return peer_response(response(StatusCode::NOT_FOUND, "missing WebSocket scope"));
    };
    let scope = match percent_encoding::percent_decode_str(encoded_scope).decode_utf8() {
        Ok(scope) => scope.into_owned(),
        Err(_) => return peer_response(response(StatusCode::BAD_REQUEST, "invalid scope")),
    };
    let query: BTreeMap<String, String> = request
        .uri()
        .query()
        .map(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect()
        })
        .unwrap_or_default();
    let websocket = query.get("id").and_then(|value| value.parse::<u64>().ok());
    let epoch = query
        .get("epoch")
        .and_then(|value| value.parse::<u64>().ok());
    let (Some(websocket), Some(epoch)) = (websocket, epoch) else {
        return peer_response(response(
            StatusCode::BAD_REQUEST,
            "invalid WebSocket target",
        ));
    };
    let Some(runtime) = &app.runtime else {
        return peer_response(response(StatusCode::SERVICE_UNAVAILABLE, "no cell runtime"));
    };
    if runtime.published_epoch(&scope) != Some(epoch) {
        let mut stale = peer_response(response(StatusCode::CONFLICT, "stale route"));
        stale.headers_mut().insert(
            hyper::header::HeaderName::from_static(STALE_ROUTE_HEADER),
            hyper::header::HeaderValue::from_static(STALE_ROUTE_VALUE),
        );
        return stale;
    }
    let (upgrade_response, upgrade) = match fastwebsockets::upgrade::upgrade(&mut request) {
        Ok(upgrade) => upgrade,
        Err(error) => {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                format!("ws upgrade: {error}"),
            ));
        }
    };
    let target = WsTarget {
        id: websocket,
        scope,
        peer_node: None,
        peer_addr: None,
        peer_epoch: None,
    };
    let task_app = app.clone();
    let task = Box::pin(async move {
        match upgrade.await {
            Ok(socket) => websocket_task(task_app, target, socket).await,
            Err(error) => eprintln!("celld peer WebSocket upgrade failed: {error}"),
        }
    });
    if app.websockets.send(task).is_err() {
        return peer_response(response(
            StatusCode::SERVICE_UNAVAILABLE,
            "WebSocket executor stopped",
        ));
    }
    peer_response(upgrade_response.map(|body| body.map_err(|never| match never {}).boxed_unsync()))
}

async fn handle_websocket(mut request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let started = Instant::now();
    let request_id = celld::js::next_request_id();
    let (upgrade_response, upgrade) = match fastwebsockets::upgrade::upgrade(&mut request) {
        Ok(upgrade) => upgrade,
        Err(error) => return response(StatusCode::BAD_REQUEST, format!("ws upgrade: {error}")),
    };
    let runtime = app.runtime.as_ref().expect("WebSocket runtime checked");
    let body_started = Instant::now();
    let (url, method, body, headers) = match request_payload(request).await {
        Ok(payload) => payload,
        Err(response) => return response,
    };
    let body_read_us = body_started.elapsed().as_micros() as u64;
    let worker_started = Instant::now();
    let worker_response = match runtime
        .fetch_worker_pool(url, method, body, headers, request_id)
        .await
    {
        Ok(response) => response,
        Err(error) => {
            emit_websocket_connection_timing(
                runtime,
                request_id,
                started,
                body_read_us,
                worker_started.elapsed().as_micros() as u64,
                WebSocketConnectionOutcome {
                    outcome: "worker_error",
                    route: "",
                    scope: "",
                    status: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
                },
            );
            return response(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Worker failed: {error:#}"),
            );
        }
    };
    let worker_dispatch_us = worker_started.elapsed().as_micros() as u64;
    let Some(target) = worker_response.ws else {
        emit_websocket_connection_timing(
            runtime,
            request_id,
            started,
            body_read_us,
            worker_dispatch_us,
            WebSocketConnectionOutcome {
                outcome: "rejected",
                route: "",
                scope: "",
                status: worker_response.status,
            },
        );
        return runtime_response(worker_response);
    };
    if worker_response.status != 101 {
        emit_websocket_connection_timing(
            runtime,
            request_id,
            started,
            body_read_us,
            worker_dispatch_us,
            WebSocketConnectionOutcome {
                outcome: "rejected",
                route: "",
                scope: &target.scope,
                status: worker_response.status,
            },
        );
        return response(StatusCode::BAD_GATEWAY, "unsupported WebSocket route");
    }
    emit_websocket_connection_timing(
        runtime,
        request_id,
        started,
        body_read_us,
        worker_dispatch_us,
        WebSocketConnectionOutcome {
            outcome: "accepted",
            route: if target.peer_node.is_some() {
                "remote"
            } else {
                "local"
            },
            scope: &target.scope,
            status: 101,
        },
    );
    let task_app = app.clone();
    let task = Box::pin(async move {
        match upgrade.await {
            Ok(socket) if target.peer_node.is_some() => {
                if let Err(error) = remote_websocket_task(task_app, target, socket).await {
                    eprintln!("celld remote WebSocket tunnel failed: {error:#}");
                }
            }
            Ok(socket) => websocket_task(task_app, target, socket).await,
            Err(error) => {
                eprintln!("celld WebSocket upgrade failed: {error}");
                if target.peer_node.is_none() {
                    finish_websocket(&task_app, &target, 1006, String::new(), false).await;
                }
            }
        }
    });
    if app.websockets.send(task).is_err() {
        return response(
            StatusCode::SERVICE_UNAVAILABLE,
            "WebSocket executor stopped",
        );
    }
    upgrade_response.map(|body| body.map_err(|never| match never {}).boxed_unsync())
}

struct WebSocketConnectionOutcome<'a> {
    outcome: &'a str,
    route: &'a str,
    scope: &'a str,
    status: u16,
}

fn emit_websocket_connection_timing(
    runtime: &RuntimeManager,
    request_id: RequestId,
    started: Instant,
    body_read_us: u64,
    worker_dispatch_us: u64,
    event_outcome: WebSocketConnectionOutcome<'_>,
) {
    let WebSocketConnectionOutcome {
        outcome,
        route,
        scope,
        status,
    } = event_outcome;
    tracing::debug!(
        target: "timing",
        event = "websocket_connection_timing",
        outcome,
        route,
        scope,
        request_id = %celld::js::request_id_string(request_id),
        node = runtime.node(),
        region = runtime.region(),
        runtime_version = env!("CARGO_PKG_VERSION"),
        status,
        total_us = started.elapsed().as_micros() as u64,
        body_read_us,
        worker_dispatch_us,
        "WebSocket connection resolved"
    );
}

async fn handle_ingress(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    if matches!(*request.method(), hyper::Method::GET | hyper::Method::HEAD) {
        if let Some(resolver) = app
            .asset_script
            .as_deref()
            .and_then(|script| app.assets.get(script))
        {
            let path = request.uri().path();
            if !resolver.should_run_worker_first(path) {
                let head = request.method() == hyper::Method::HEAD;
                match resolver
                    .ingress_response(path, request.uri().query(), head, request.headers())
                    .await
                {
                    Ok(Some(response)) => return asset_response(response),
                    Ok(None) if resolver.asset_only() => {
                        return response(StatusCode::NOT_FOUND, "Not found");
                    }
                    Ok(None) => {}
                    Err(error) => {
                        eprintln!("celld asset response failed for {path}: {error:#}");
                        return response(
                            StatusCode::BAD_GATEWAY,
                            "Active deployment asset is unavailable",
                        );
                    }
                }
            }
        }
    }

    let (url, method, body, headers) = match request_payload(request).await {
        Ok(payload) => payload,
        Err(response) => return response,
    };
    match app.fetch_worker(url, method, body, headers).await {
        Ok(worker_response) => runtime_response(worker_response),
        Err(error) => response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Worker failed: {error:#}"),
        ),
    }
}

pub(super) async fn dispatch_asset_call(app: AppHandle, call: AssetCallReq) {
    let response = match app.assets.get(&call.script) {
        Some(resolver) => {
            resolver
                .binding_response(&call.url, &call.method, &call.headers)
                .await
        }
        None => Err(anyhow::anyhow!(
            "no asset resolver for script {}",
            call.script
        )),
    };
    let _ = call.reply.send(response);
}

pub(super) async fn dispatch_service_call(app: AppHandle, call: SvcCallReq) {
    let response = match &app.runtime {
        Some(runtime) => {
            runtime
                .fetch_service(
                    &call.script,
                    call.url,
                    call.method,
                    call.body,
                    call.headers,
                    call.cancel,
                )
                .await
        }
        None => Err(anyhow::anyhow!("no Worker runtime")),
    };
    let _ = call.reply.send(response);
}

pub(super) async fn dispatch_queue_call(app: AppHandle, call: QueueDispatchReq) {
    let response = match &app.runtime {
        Some(runtime) => runtime.queue_service(&call.script, call.input).await,
        None => Err(anyhow::anyhow!("no Worker runtime")),
    };
    let _ = call.reply.send(response);
}

pub(super) async fn dispatch_service_rpc(app: AppHandle, call: SvcRpcReq) {
    let response = match &app.runtime {
        Some(runtime) => {
            runtime
                .rpc_service(&call.script, call.entrypoint, call.method, call.args)
                .await
        }
        None => Err(anyhow::anyhow!("no Worker runtime")),
    };
    let _ = call.reply.send(response);
}

async fn internal_probe(request: Request<Incoming>, app: AppHandle) -> HttpReply {
    let (parts, body) = request.into_parts();
    let body = match body.collect().await {
        Ok(body) => body.to_bytes(),
        Err(error) => {
            return peer_response(response(
                StatusCode::BAD_REQUEST,
                format!("invalid probe body: {error}"),
            ));
        }
    };
    let path_and_query = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    if let Err(error) = app.peer_auth.verify(
        &parts.method,
        &path_and_query,
        &parts.headers,
        &body,
        app.peer_auth.source(),
    ) {
        return peer_response(response(error.status(), error.message()));
    }
    if parts.method != hyper::Method::GET {
        return peer_response(response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        ));
    }
    let Some(challenge) = parts
        .headers
        .get("x-cells-probe-challenge")
        .and_then(|value| value.to_str().ok())
    else {
        return peer_response(response(StatusCode::BAD_REQUEST, "missing probe challenge"));
    };
    match celld::peer_probe::respond(app.peer_auth.source(), &app.advertise, challenge) {
        Ok(probe) => match serde_json::to_vec(&probe) {
            Ok(body) => peer_response(response(StatusCode::OK, body)),
            Err(_) => peer_response(response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "encode probe response",
            )),
        },
        Err(_) => peer_response(response(StatusCode::BAD_REQUEST, "invalid probe challenge")),
    }
}

pub(super) async fn handle(
    request: Request<Incoming>,
    app: AppHandle,
    shutdown: mpsc::UnboundedSender<()>,
) -> Result<HttpReply, Infallible> {
    let path = request.uri().path().to_string();
    if path.starts_with("/__ws/") && fastwebsockets::upgrade::is_upgrade_request(&request) {
        return Ok(handle_peer_websocket(request, app, &path).await);
    }
    if app.runtime.is_some() && fastwebsockets::upgrade::is_upgrade_request(&request) {
        return Ok(handle_websocket(request, app).await);
    }
    let result = match path.as_str() {
        "/js" if app.runtime.is_some() => {
            let runtime = app.runtime.as_ref().expect("checked runtime");
            let (url, method, body, headers) = match request_payload(request).await {
                Ok(payload) => payload,
                Err(response) => return Ok(response),
            };
            match runtime.fetch_worker(url, method, body, headers).await {
                Ok(worker_response) => runtime_response(worker_response),
                Err(error) => response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Worker failed: {error:#}"),
                ),
            }
        }
        "/__celld/live" if app.live().await => response(StatusCode::OK, "{\"ok\":true}"),
        "/__celld/live" => response(StatusCode::SERVICE_UNAVAILABLE, "{\"ok\":false}"),
        "/__celld/ready" if app.healthy().await => response(StatusCode::OK, "{\"ok\":true}"),
        "/__celld/ready" => response(StatusCode::SERVICE_UNAVAILABLE, "{\"ok\":false}"),
        "/__celld/health" if app.healthy().await => response(StatusCode::OK, "{\"ok\":true}"),
        "/__celld/health" => response(StatusCode::SERVICE_UNAVAILABLE, "{\"ok\":false}"),
        "/__celld/queues/status" => response(StatusCode::OK, app.queue_status().await),
        "/__celld/metrics" => text_response(
            StatusCode::OK,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
            app.queue_metrics().await,
        ),
        "/__celld/probe" => internal_probe(request, app).await,
        "/health" if app.runtime.is_none() && app.healthy().await => {
            response(StatusCode::OK, "{\"ok\":true}")
        }
        "/health" if app.runtime.is_none() => {
            response(StatusCode::SERVICE_UNAVAILABLE, "{\"ok\":false}")
        }
        "/state" => response(StatusCode::OK, app.snapshot().await),
        "/shutdown" => {
            let _ = shutdown.send(());
            response(StatusCode::OK, "{\"ok\":true}")
        }
        _ if path.starts_with("/__abort/") && app.runtime.is_some() => {
            internal_abort(request, app, path).await
        }
        _ if path.starts_with("/__do/") && app.runtime.is_some() => {
            internal_do(request, app, path[6..].to_string()).await
        }
        _ if path.starts_with("/__rpc/") && app.runtime.is_some() => {
            internal_rpc(request, app, path[7..].to_string()).await
        }
        _ if path.starts_with("/do/") && app.runtime.is_some() => {
            let runtime = app.runtime.as_ref().expect("checked runtime");
            let cell = match runtime.cell_scope(&path[4..]) {
                Ok(cell) => cell,
                Err(error) => {
                    return Ok(response(StatusCode::BAD_REQUEST, format!("{error:#}")));
                }
            };
            let (url, method, body, headers) = match request_payload(request).await {
                Ok(payload) => payload,
                Err(response) => return Ok(response),
            };
            // The same dispatcher a Durable Object call from inside a Worker
            // goes through. Public ingress used to resolve the route itself
            // and, on finding another owner, answer with a 307 and a JSON
            // description of where the cell lived -- with no Location header,
            // so nothing could follow it. A fleet behind a load balancer
            // serves a cell only from the node that happens to own it, which
            // is to say it does not serve a fleet at all.
            //
            // Going through `dispatch_do_call` also inherits the redispatch
            // policy and the cancellation channel, so a client that hangs up
            // reaches the owner rather than only the node it connected to.
            let (reply, receive) = oneshot::channel();
            let (cancel_tx, cancel) = oneshot::channel();
            let accepted = runtime.submit_do_call(celld::host::DoCallReq {
                // Named, and named here: the abort fires only for a call that
                // carries both an id and a cancel signal, so leaving this None
                // silently costs the cancellation rather than failing.
                request_id: Some(celld::js::next_request_id()),
                cancel: Some(cancel),
                scope: cell,
                name: None,
                url,
                method,
                body,
                headers,
                reply,
            });
            if !accepted {
                return Ok(response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{\"error\":\"dispatcher unavailable\"}",
                ));
            }
            let _hangup = HangUp(Some(cancel_tx));
            match receive.await {
                Ok(Ok(worker_response)) => runtime_response(worker_response),
                Ok(Err(error)) => match error.downcast_ref::<RoutedRequestError>() {
                    Some(error) => response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("{{\"error\":\"{:?}\"}}", error.0),
                    ),
                    None => response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("cell Worker failed: {error:#}"),
                    ),
                },
                Err(_) => response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{\"error\":\"dispatcher dropped the call\"}",
                ),
            }
        }
        _ if path.starts_with("/cell/") => {
            let cell = path[6..].to_string();
            match app.request(cell.clone()).await {
                Ok(Routed {
                    request,
                    route: Route::Local,
                }) => {
                    let _activity = app.activity(request, cell.clone());
                    response(
                        StatusCode::OK,
                        format!("{{\"route\":\"local\",\"cell\":{cell:?}}}"),
                    )
                }
                Ok(Routed {
                    route:
                        Route::Remote {
                            node,
                            addr,
                            epoch,
                            peer_protocol,
                        },
                    ..
                }) => response(
                    StatusCode::TEMPORARY_REDIRECT,
                    format!(
                        "{{\"route\":\"remote\",\"node\":{node:?},\"addr\":{addr:?},\"epoch\":{epoch},\"peer_protocol\":{peer_protocol}}}"
                    ),
                ),
                Err(error) => response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("{{\"error\":\"{error:?}\"}}"),
                ),
            }
        }
        _ if path.starts_with("/evict/") => {
            app.evict(path[7..].to_string()).await;
            response(StatusCode::OK, "{\"ok\":true}")
        }
        _ if app.runtime.is_some() => handle_ingress(request, app).await,
        _ => response(StatusCode::NOT_FOUND, "{\"error\":\"not_found\"}"),
    };
    Ok(result)
}

/// Signals cancellation when the connection handling this request goes away.
struct HangUp(Option<oneshot::Sender<()>>);

impl Drop for HangUp {
    fn drop(&mut self) {
        if let Some(tx) = self.0.take() {
            let _ = tx.send(());
        }
    }
}

/// Abandons a forwarded fetch on the owner when the peer connection carrying
/// it goes away. Disarmed by clearing the id once the fetch has answered.
struct AbortPeerFetchOnHangUp {
    runtime: RuntimeManager,
    scope: String,
    request_id: Option<RequestId>,
}

impl Drop for AbortPeerFetchOnHangUp {
    fn drop(&mut self) {
        if let Some(request_id) = self.request_id {
            self.runtime.abort_fetch(&self.scope, request_id);
        }
    }
}
