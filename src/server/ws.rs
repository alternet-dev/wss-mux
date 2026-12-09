use std::borrow::Cow;
use std::collections::HashMap;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::{FutureExt, Sink, SinkExt, Stream, StreamExt};
use hyper_util::rt::TokioIo;
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;
use tokio::time::{self, Instant};
use tokio_stream::StreamMap;
use tokio_tungstenite::tungstenite::error::CapacityError;
use tokio_tungstenite::tungstenite::handshake::server::create_response_with_body;
use tokio_tungstenite::tungstenite::protocol::{
    frame::coding::CloseCode, CloseFrame, Role, WebSocketConfig,
};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::WebSocketStream;

use crate::auth::{audience_admits, AuthError, Claims};
use crate::config::WS_REPLY_HEADROOM;
use crate::connection::{
    control_channel, event_channel, ConnId, Outbound, OutboundRx, OutboundTx, QueuedEvent,
};
use crate::dispatcher::{dispatch, EventOrigin};
use crate::envelope::{ClientFrame, ClientFrameKind, ClientMessage, EventEnvelope};
use crate::error::ProtocolError;
use crate::manifest::Manifest;
use crate::ratelimit::TokenBucket;
use crate::server::metrics::{
    ConnectionLimit, ConnectionLimitLabel, RevokeReason, RevokeReasonLabel,
};
use crate::server::relay::{spawn_relay, RelayBatch};
use crate::server::AppState;

pub const SUBPROTOCOL: &str = "wss-mux";
pub const SUBPROTOCOL_CBOR: &str = "wss-mux.cbor";

/// Per-connection wire encoding, fixed at subprotocol negotiation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    /// `wss-mux` — frames as UTF-8 JSON text messages.
    Json,
    /// `wss-mux.cbor` — frames as CBOR binary messages.
    Cbor,
}

pub async fn ws_handler(State(state): State<AppState>, mut request: Request) -> Response {
    if request.method() != Method::GET {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let mut response = match create_response_with_body(&request, Body::empty) {
        Ok(response) => response,
        Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
    };
    let Some(codec) = negotiate_codec(request.headers()) else {
        return (
            StatusCode::BAD_REQUEST,
            "subprotocol required: wss-mux or wss-mux.cbor",
        )
            .into_response();
    };
    let Some(upgrade) = request
        .extensions_mut()
        .remove::<hyper::upgrade::OnUpgrade>()
    else {
        return StatusCode::UPGRADE_REQUIRED.into_response();
    };
    response.headers_mut().insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(match codec {
            Codec::Json => SUBPROTOCOL,
            Codec::Cbor => SUBPROTOCOL_CBOR,
        }),
    );
    let max = state.config().max_frame_bytes;
    let config = WebSocketConfig {
        max_frame_size: Some(max),
        max_message_size: Some(max),
        ..WebSocketConfig::default()
    };
    tokio::spawn(async move {
        if let Ok(upgraded) = upgrade.await {
            let activity =
                (!state.config().ping_interval.is_zero()).then(|| Mutex::new(Instant::now()));
            let io = ActivityIo {
                inner: TokioIo::new(upgraded),
                last_read: activity.as_ref(),
            };
            let socket = WebSocketStream::from_raw_socket(io, Role::Server, Some(config)).await;
            handle_socket(socket, state, codec, activity.as_ref()).await;
        }
    });
    response
}

// The codec can consume multiple fragments before producing one message.
// Record inbound activity at the transport so every read counts.
struct ActivityIo<'a, T> {
    inner: T,
    last_read: Option<&'a Mutex<Instant>>,
}

impl<T: AsyncRead + Unpin> AsyncRead for ActivityIo<'_, T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let result = Pin::new(&mut this.inner).poll_read(cx, buf);
        if matches!(result, Poll::Ready(Ok(()))) && buf.filled().len() > before {
            if let Some(last_read) = this.last_read {
                *last_read.lock().unwrap() = Instant::now();
            }
        }
        result
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for ActivityIo<'_, T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, bytes)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

/// Pick the codec from the client's `Sec-WebSocket-Protocol` offer. CBOR
/// wins if offered anywhere in the list; otherwise plain `wss-mux`
/// selects JSON. `None` means no compatible subprotocol was offered.
fn negotiate_codec(headers: &HeaderMap) -> Option<Codec> {
    let offered = headers
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())?;
    let mut has_json = false;
    for proto in offered.split(',').map(str::trim) {
        if proto == SUBPROTOCOL_CBOR {
            return Some(Codec::Cbor);
        }
        if proto == SUBPROTOCOL {
            has_json = true;
        }
    }
    has_json.then_some(Codec::Json)
}

/// Encode a server frame for the connection's codec.
fn encode_frame(codec: Codec, frame: &impl Serialize) -> Option<Message> {
    match codec {
        Codec::Json => serde_json::to_string(frame).ok().map(Message::Text),
        Codec::Cbor => {
            let mut buf = Vec::new();
            ciborium::into_writer(frame, &mut buf).ok()?;
            Some(Message::Binary(buf))
        }
    }
}

/// Effective per-subscription send-queue depth: the stream's manifest
/// `queue_depth` if set (`0` ⇒ unlimited), else the global default
/// (`WSS_MUX_QUEUE_DEPTH`, also `0` ⇒ unlimited). The value is passed
/// straight to `outbound_channel` (which treats `0` as unbounded).
fn effective_cap(manifest: Option<&Manifest>, stream: &str, global: usize) -> usize {
    manifest
        .and_then(|m| m.stream(stream).and_then(|s| s.queue_depth))
        .unwrap_or(global)
}

// Update the writer's live receivers in place so subscription churn
// cannot build up a second queue of receiver registrations.
#[derive(Default)]
struct SubscriptionReceivers {
    streams: Mutex<StreamMap<String, OutboundRx<QueuedEvent>>>,
    changed: Notify,
}

impl SubscriptionReceivers {
    fn insert(&self, id: String, rx: OutboundRx<QueuedEvent>) {
        self.streams.lock().unwrap().insert(id, rx);
        self.changed.notify_one();
    }

    fn remove(&self, id: &str) {
        self.streams.lock().unwrap().remove(id);
    }

    async fn next(&self) -> QueuedEvent {
        loop {
            tokio::select! {
                _ = self.changed.notified() => {}
                item = poll_fn(|cx| match self.streams.lock().unwrap().poll_next_unpin(cx) {
                    Poll::Ready(Some((_, item))) => Poll::Ready(item),
                    _ => Poll::Pending,
                }) => return item,
            }
        }
    }
}

enum ReadEnd {
    Close(Outbound, Option<ConnectionLimit>),
    PeerClose,
    Disconnected,
}

impl ReadEnd {
    fn protocol_error(error: ProtocolError) -> Self {
        Self::Close(error.to_outbound(), None)
    }

    fn auth_timeout() -> Self {
        let close = ProtocolError::Unauthenticated { id: None }
            .to_outbound_with_message("sign-in deadline exceeded");
        Self::Close(close, Some(ConnectionLimit::AuthTimeout))
    }
}

async fn handle_socket(
    socket: WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    state: AppState,
    codec: Codec,
    activity: Option<&Mutex<Instant>>,
) {
    let conn_id = state.next_conn_id();
    let cfg = state.config();
    let reply_full = Arc::new(Notify::new());
    let (control_tx, control_rx) = control_channel(WS_REPLY_HEADROOM, reply_full.clone());
    let (revocation_tx, revocation_rx) = control_channel(cfg.max_subscriptions, reply_full.clone());
    state.register_control(conn_id, control_tx.clone());
    state.metrics().connections_total.inc();
    state.metrics().connections_active.inc();

    let receivers = SubscriptionReceivers::default();
    let mut subs = HashMap::new();
    let (mut sink, stream) = socket.split();
    let mut peer_closed = false;
    let limit = {
        let reader = reader_loop(
            stream,
            conn_id,
            &state,
            Replies {
                ordinary: &control_tx,
                revocations: &revocation_tx,
            },
            &receivers,
            &mut subs,
            codec,
        );
        let writer = writer_loop(
            &mut sink,
            control_rx,
            revocation_rx,
            &receivers,
            cfg.write_timeout,
            cfg.ping_interval,
            codec,
        );
        tokio::pin!(reader, writer);
        let run = async {
            tokio::select! {
                biased;
                result = &mut writer => result.err(),
                end = &mut reader => match end {
                    ReadEnd::Close(close, limit) => {
                        let _ = control_tx.try_send(close);
                        writer.await.err().or(limit)
                    }
                    ReadEnd::PeerClose => {
                        peer_closed = true;
                        None
                    }
                    ReadEnd::Disconnected => None,
                },
                _ = async {
                    wait_for_inactivity(activity.unwrap(), cfg.ping_interval).await
                }, if activity.is_some() => Some(ConnectionLimit::PingTimeout),
            }
        };
        // Keep the overload signal armed even while a typed close drains.
        tokio::select! {
            biased;
            _ = reply_full.notified() => Some(ConnectionLimit::ReplyQueue),
            limit = run => limit,
        }
    };

    if limit == Some(ConnectionLimit::ReplyQueue) {
        // The queue may have filled during a stalled write. Flush the
        // policy close if immediately writable, then drop the socket.
        let send = sink.send(close_message(1008, "reply_queue".into()));
        let _ = tokio::task::unconstrained(send).now_or_never();
    } else if peer_closed {
        // Tungstenite has already queued the response to the peer's close.
        let _ = sink.flush().now_or_never();
    }
    drop(sink);
    state.remove_connection(conn_id);
    for (id, (stream, _)) in subs {
        state.registry().unsubscribe(&stream, conn_id, &id);
        state.metrics().subscriptions_active.dec();
    }
    if let Some(limit) = limit {
        state
            .metrics()
            .connections_limited
            .get_or_create(&ConnectionLimitLabel { limit })
            .inc();
    }
    state.metrics().connections_active.dec();
}

async fn wait_for_inactivity(last_read: &Mutex<Instant>, interval: Duration) {
    let deadline = || *last_read.lock().unwrap() + interval * 2;
    loop {
        time::sleep_until(deadline()).await;
        // Transport reads may refresh the deadline without producing a message.
        if Instant::now() >= deadline() {
            return;
        }
    }
}

fn close_message(code: u16, reason: String) -> Message {
    Message::Close(Some(CloseFrame {
        code: CloseCode::from(code),
        reason: Cow::Owned(reason),
    }))
}

async fn writer_loop(
    writer: &mut (impl Sink<Message, Error = WsError> + Unpin),
    mut control_rx: OutboundRx,
    mut revocation_rx: OutboundRx,
    subs: &SubscriptionReceivers,
    write_timeout: Duration,
    ping_interval: Duration,
    codec: Codec,
) -> Result<(), ConnectionLimit> {
    let mut pings = (!ping_interval.is_zero()).then(|| {
        let mut pings = time::interval_at(Instant::now() + ping_interval, ping_interval);
        pings.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
        pings
    });
    loop {
        let outbound = tokio::select! {
            biased;
            _ = async { pings.as_mut().unwrap().tick().await }, if pings.is_some() => {
                if !write_message(writer, Message::Ping(Vec::new()), write_timeout).await? {
                    return Ok(());
                }
                continue;
            }
            revocation = revocation_rx.recv() => match revocation {
                Some(item) => item,
                None => return Ok(()),
            },
            control = control_rx.recv() => match control {
                Some(item) => item,
                None => return Ok(()),
            },
            event = subs.next() => {
                if let Some(message) = encode_frame(codec, &event.envelope.frame(&event.id)) {
                    if !write_message(writer, message, write_timeout).await? {
                        return Ok(());
                    }
                }
                continue;
            },
        };
        let message = match outbound {
            Outbound::Frame(frame) => encode_frame(codec, &frame),
            Outbound::Close {
                code,
                reason,
                frame,
            } => {
                if let Some(message) = frame.and_then(|frame| encode_frame(codec, &frame)) {
                    if !write_message(writer, message, write_timeout).await? {
                        return Ok(());
                    }
                }
                write_message(writer, close_message(code, reason), write_timeout).await?;
                return Ok(());
            }
        };
        if let Some(message) = message {
            if !write_message(writer, message, write_timeout).await? {
                return Ok(());
            }
        }
    }
}

// The boolean distinguishes an open socket from a transport error.
async fn write_message(
    writer: &mut (impl Sink<Message, Error = WsError> + Unpin),
    message: Message,
    deadline: Duration,
) -> Result<bool, ConnectionLimit> {
    let send = writer.send(message);
    let result = if deadline.is_zero() {
        send.await
    } else {
        time::timeout(deadline, send)
            .await
            .map_err(|_| ConnectionLimit::WriteTimeout)?
    };
    Ok(result.is_ok())
}

/// The correlation id to echo in an `error` frame for a given client
/// frame — `subscribe`/`unsubscribe`/`publish` carry one, `auth` does
/// not.
fn client_frame_id(frame: &ClientFrame) -> Option<String> {
    match frame {
        ClientFrame::Auth { .. } => None,
        ClientFrame::Subscribe { id, .. }
        | ClientFrame::Unsubscribe { id }
        | ClientFrame::Publish { id, .. } => Some(id.clone()),
    }
}

/// On a hot-reload, decide whether an existing subscription survives the
/// new manifest snapshot. `None` means it's still valid; `Some(reason)`
/// distinguishes a removed stream from an audience that no longer
/// intersects the connection's principals.
fn revoke_reason(
    manifest: Option<&Manifest>,
    principals: &[String],
    stream: &str,
) -> Option<RevokeReason> {
    match manifest.and_then(|m| m.stream(stream)) {
        None => Some(RevokeReason::UnknownStream),
        Some(s) if !audience_admits(principals, &s.subscribe) => Some(RevokeReason::Unauthorized),
        Some(_) => None,
    }
}

fn prune_retired_subscriptions(
    state: &AppState,
    conn_id: ConnId,
    receivers: &SubscriptionReceivers,
    subs: &mut HashMap<String, (String, usize)>,
) {
    subs.retain(|id, _| {
        if state.subscription_sender(conn_id, id).is_some() {
            return true;
        }
        receivers.remove(id);
        state.metrics().subscriptions_active.dec();
        false
    });
}

fn resize_subscription(
    state: &AppState,
    conn_id: ConnId,
    receivers: &SubscriptionReceivers,
    id: &str,
    cap: usize,
) -> bool {
    let (tx, rx) = event_channel(cap);
    if state.replace_event_sender(conn_id, id, tx, cap) {
        receivers.insert(id.to_owned(), rx);
        true
    } else {
        false
    }
}

fn reload_subscriptions(
    state: &AppState,
    conn_id: ConnId,
    receivers: &SubscriptionReceivers,
    subs: &mut HashMap<String, (String, usize)>,
    manifest: Option<&Manifest>,
    principals: &[String],
    revocations: &OutboundTx,
) {
    subs.retain(|id, (stream, cap)| {
        if let Some(reason) = revoke_reason(manifest, principals, stream) {
            // Overflow may have already removed the binding and sent an error.
            if state.remove_live_sub_sender(conn_id, id) {
                state.registry().unsubscribe(stream, conn_id, id);
                let error = match reason {
                    RevokeReason::UnknownStream => ProtocolError::UnknownStream { id: id.clone() },
                    RevokeReason::Unauthorized => {
                        ProtocolError::UnauthorizedSubscribe { id: id.clone() }
                    }
                };
                let _ = revocations.try_send(error.to_outbound());
                state
                    .metrics()
                    .subscriptions_revoked
                    .get_or_create(&RevokeReasonLabel { reason })
                    .inc();
            }
        } else {
            let new_cap = effective_cap(manifest, stream, state.config().queue_depth);
            if new_cap == *cap {
                if state.subscription_sender(conn_id, id).is_some() {
                    return true;
                }
            } else if resize_subscription(state, conn_id, receivers, id, new_cap) {
                // Replacing the receiver drops any events still queued there.
                *cap = new_cap;
                return true;
            }
        }
        receivers.remove(id);
        state.metrics().subscriptions_active.dec();
        false
    });
}

struct Replies<'a> {
    ordinary: &'a OutboundTx,
    revocations: &'a OutboundTx,
}

async fn reader_loop(
    mut reader: impl Stream<Item = Result<Message, WsError>> + Unpin,
    conn_id: ConnId,
    state: &AppState,
    replies: Replies<'_>,
    receivers: &SubscriptionReceivers,
    subs: &mut HashMap<String, (String, usize)>,
    codec: Codec,
) -> ReadEnd {
    let mut signed_in: Option<Claims> = None;
    // Per-connection inbound limiter. `rate == 0` disables it entirely.
    let cfg = state.config();
    let auth_deadline = (!cfg.auth_timeout.is_zero()).then(|| Instant::now() + cfg.auth_timeout);
    let mut rate_limiter = (cfg.inbound_rate_per_sec > 0).then(|| {
        TokenBucket::new(
            cfg.inbound_burst,
            cfg.inbound_rate_per_sec,
            std::time::Instant::now(),
        )
    });

    // Mark the current manifest as seen so changed() only fires on a real
    // SIGHUP swap, not the value already in place when this task starts.
    let mut manifest_rx = state.subscribe_manifest();
    let mut manifest_active = true;
    loop {
        let msg = tokio::select! {
            biased;
            _ = async { time::sleep_until(auth_deadline.unwrap()).await }, if signed_in.is_none() && auth_deadline.is_some() => {
                break ReadEnd::auth_timeout();
            }
            res = manifest_rx.changed(), if manifest_active => {
                if res.is_err() {
                    manifest_active = false;
                    continue;
                }
                let snapshot = manifest_rx.borrow_and_update().clone();
                if let Some(claims) = signed_in.as_ref() {
                    reload_subscriptions(
                        state,
                        conn_id,
                        receivers,
                        subs,
                        snapshot.as_deref(),
                        &claims.principals,
                        replies.revocations,
                    );
                }
                continue;
            }
            msg = reader.next() => match msg {
                Some(m) => m,
                None => break ReadEnd::Disconnected,
            }
        };

        // Decode per the negotiated codec. A wire-type mismatch (text on
        // a CBOR connection or binary on a JSON one) is `bad_frame`, the
        // same close-4400 path as a malformed body.
        let msg = match msg {
            Ok(msg) => msg,
            Err(err) => {
                if matches!(err, WsError::Capacity(CapacityError::MessageTooLong { .. })) {
                    break ReadEnd::Close(
                        Outbound::Close {
                            code: 1009,
                            reason: "max_frame_bytes".into(),
                            frame: None,
                        },
                        Some(ConnectionLimit::MaxFrameBytes),
                    );
                }
                break ReadEnd::Disconnected;
            }
        };
        let message = match &msg {
            Message::Text(text) if codec == Codec::Json => ClientMessage::Json(text),
            Message::Binary(bytes) if codec == Codec::Cbor => ClientMessage::Cbor(bytes),
            Message::Text(_) | Message::Binary(_) => {
                break ReadEnd::protocol_error(ProtocolError::BadFrame)
            }
            Message::Close(_) => break ReadEnd::PeerClose,
            Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
        };

        let Ok(kind) = message.kind() else {
            break ReadEnd::protocol_error(ProtocolError::BadFrame);
        };
        if signed_in.is_none() && kind != ClientFrameKind::Auth {
            let id = match kind {
                ClientFrameKind::Subscribe
                | ClientFrameKind::Unsubscribe
                | ClientFrameKind::Publish => message.id(),
                _ => None,
            };
            break ReadEnd::protocol_error(ProtocolError::Unauthenticated { id });
        }
        if kind == ClientFrameKind::Unknown {
            break ReadEnd::protocol_error(ProtocolError::UnknownFrameType);
        }
        let Ok(frame) = message.parse(kind) else {
            break ReadEnd::protocol_error(ProtocolError::BadFrame);
        };

        // Rate-limit gate: a throttled frame is dropped (not processed),
        // the client gets a keep-open `rate_limited` error, and the
        // connection survives.
        if let Some(bucket) = rate_limiter.as_mut() {
            if !bucket.try_take(std::time::Instant::now()) {
                let _ = replies.ordinary.try_send(
                    ProtocolError::RateLimited {
                        id: client_frame_id(&frame),
                    }
                    .to_outbound(),
                );
                state.metrics().frames_rate_limited.inc();
                continue;
            }
        }

        match (frame, signed_in.as_ref()) {
            (ClientFrame::Auth { token }, None) => {
                // Issuer XOR handshake — exactly one verifier is set.
                let auth_result = match (state.handshake_verifier(), state.oidc_verifier()) {
                    (Some(v), _) => v.validate(&token),
                    (_, Some(o)) => o.validate(&token, &state.jwks()),
                    (None, None) => Err(AuthError::Invalid("no token validator configured".into())),
                };
                if auth_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                    break ReadEnd::auth_timeout();
                }
                match auth_result {
                    Ok(claims) => {
                        let claims = signed_in.insert(claims);
                        tracing::debug!(conn_id, sub = %claims.sub, "authenticated");
                    }
                    Err(AuthError::Expired) => {
                        break ReadEnd::protocol_error(ProtocolError::ExpiredToken);
                    }
                    Err(AuthError::Invalid(_)) => {
                        break ReadEnd::protocol_error(ProtocolError::Unauthenticated { id: None });
                    }
                }
            }
            (ClientFrame::Subscribe { id, stream, key }, Some(claims)) => {
                let Some(audience) = state
                    .manifest()
                    .and_then(|m| m.stream(&stream).map(|s| s.subscribe.clone()))
                else {
                    let _ = replies
                        .ordinary
                        .try_send(ProtocolError::UnknownStream { id }.to_outbound());
                    continue;
                };
                if !audience_admits(&claims.principals, &audience) {
                    let _ = replies
                        .ordinary
                        .try_send(ProtocolError::UnauthorizedSubscribe { id }.to_outbound());
                    continue;
                }
                if subs.len() >= cfg.max_subscriptions || subs.contains_key(&id) {
                    prune_retired_subscriptions(state, conn_id, receivers, subs);
                }
                if subs.contains_key(&id) {
                    let _ = replies
                        .ordinary
                        .try_send(ProtocolError::DuplicateSubscriptionId { id }.to_outbound());
                    continue;
                }
                if subs.len() >= cfg.max_subscriptions {
                    let reply =
                        ProtocolError::RateLimited { id: Some(id) }.to_outbound_with_message(
                            format!("subscription limit of {} exceeded", cfg.max_subscriptions),
                        );
                    let _ = replies.ordinary.try_send(reply);
                    continue;
                }
                // (c): one channel per subscription, sized from the
                // stream's effective queue_depth at subscribe time. The
                // receiver is handed to the writer's StreamMap.
                let cap = effective_cap(
                    state.manifest().as_deref(),
                    &stream,
                    state.config().queue_depth,
                );
                let (sub_tx, sub_rx) = event_channel(cap);
                state.register_event_sender(conn_id, &id, sub_tx, cap);
                receivers.insert(id.clone(), sub_rx);
                state
                    .registry()
                    .subscribe(&stream, conn_id, id.clone(), key.clone());
                state.metrics().subscriptions_active.inc();
                subs.insert(id, (stream, cap));
            }
            (ClientFrame::Unsubscribe { id }, Some(_)) => {
                if let Some((stream, _)) = subs.remove(&id) {
                    state.remove_sub_sender(conn_id, &id);
                    receivers.remove(&id);
                    state.registry().unsubscribe(&stream, conn_id, &id);
                    state.metrics().subscriptions_active.dec();
                }
            }
            // WS publish shares the dispatch path with HTTP `POST /events`:
            // stream lookup + payload-cap check, then `dispatch` to the
            // registry and `spawn_relay` for peer fanout. The wire surface
            // it adds on top of that is the `publish`-audience check
            // against the connection's principals.
            (
                ClientFrame::Publish {
                    id,
                    stream,
                    key,
                    payload,
                },
                Some(claims),
            ) => {
                let Some(stream_cfg) = state.manifest().and_then(|m| m.stream(&stream).cloned())
                else {
                    let _ = replies
                        .ordinary
                        .try_send(ProtocolError::UnknownStream { id }.to_outbound());
                    continue;
                };
                if !audience_admits(&claims.principals, &stream_cfg.publish) {
                    let _ = replies
                        .ordinary
                        .try_send(ProtocolError::UnauthorizedPublish { id }.to_outbound());
                    continue;
                }
                if let Some(cap) = stream_cfg.max_payload_bytes {
                    // Stable across producer/relay wire codecs: measure the
                    // payload's JSON serialization, same as HTTP push.
                    let size = serde_json::to_vec(&payload)
                        .map(|b| b.len() as u64)
                        .unwrap_or(0);
                    if size > cap {
                        let _ = replies
                            .ordinary
                            .try_send(ProtocolError::PublishPayloadTooLarge { id }.to_outbound());
                        continue;
                    }
                }
                // Per-source rate limit. Only consulted when configured
                // (`ws_publish_limiter()` is `Some` iff
                // `ws_publish_rate_per_sec > 0`). Source key resolution:
                //
                //   - JWT `sub` non-empty                            ⇒ `sub:<sub>`
                //   - JWT `sub` empty AND require_sub == false       ⇒ `conn:<id>`
                //   - JWT `sub` empty AND require_sub == true        ⇒ unauthorized_publish
                //
                // Two WS sessions with the same `sub` share one bucket
                // (the pool's keying contract).
                if let Some(limiter) = state.ws_publish_limiter() {
                    let source = match claims.sub.as_str() {
                        sub if !sub.is_empty() => format!("sub:{sub}"),
                        _ if cfg.ws_publish_require_sub => {
                            let _ = replies
                                .ordinary
                                .try_send(ProtocolError::UnauthorizedPublish { id }.to_outbound());
                            continue;
                        }
                        _ => format!("conn:{conn_id}"),
                    };
                    if !limiter.try_take(&source, std::time::Instant::now()) {
                        state.metrics().ws_publish_rate_limited.inc();
                        let _ = replies
                            .ordinary
                            .try_send(ProtocolError::RateLimited { id: Some(id) }.to_outbound());
                        continue;
                    }
                }
                let envelope = EventEnvelope {
                    stream,
                    key,
                    payload,
                };
                dispatch(state, envelope.clone(), EventOrigin::Producer);
                spawn_relay(
                    state,
                    RelayBatch {
                        events: vec![envelope],
                    },
                );
            }
            (ClientFrame::Auth { .. }, Some(_)) => {}
            (frame, None) => {
                break ReadEnd::protocol_error(ProtocolError::Unauthenticated {
                    id: client_frame_id(&frame),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, HandshakeKeyConfig};
    use crate::connection::outbound_channel;
    use jsonwebtoken::{encode, EncodingKey, Header};

    fn config() -> Config {
        Config::new(
            "test-push".into(),
            HandshakeKeyConfig {
                hs256_secret: Some("test-handshake".into()),
                ed25519_public_pem: None,
            },
            "test.yaml".into(),
        )
    }

    #[tokio::test]
    async fn sign_in_must_finish_before_the_deadline() {
        let mut cfg = config();
        cfg.auth_timeout = Duration::from_millis(100);
        let state = AppState::new(cfg);
        let iat = jsonwebtoken::get_current_timestamp();
        let claims = Claims {
            iss: "test".into(),
            sub: "test".into(),
            exp: iat + 60,
            iat,
            principals: vec![],
        };
        let token = encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(b"test-handshake"),
        )
        .unwrap();
        let mut auth = Some(Message::Text(
            serde_json::to_string(&ClientFrame::Auth { token }).unwrap(),
        ));
        let input = futures_util::stream::poll_fn(|_| {
            if auth.is_some() {
                // Resolve the input read after the deadline within one poll.
                std::thread::sleep(Duration::from_millis(150));
            }
            Poll::Ready(auth.take().map(Ok))
        });
        let (control, _replies) = outbound_channel(8);

        let end = reader_loop(
            input,
            1,
            &state,
            Replies {
                ordinary: &control,
                revocations: &control,
            },
            &SubscriptionReceivers::default(),
            &mut HashMap::new(),
            Codec::Json,
        )
        .await;

        assert!(matches!(
            end,
            ReadEnd::Close(
                Outbound::Close { code: 4401, .. },
                Some(ConnectionLimit::AuthTimeout)
            )
        ));
    }

    #[test]
    fn reload_resize_cannot_restore_a_retired_subscription() {
        let state = AppState::new(config());
        let receivers = SubscriptionReceivers::default();
        let (tx, rx) = event_channel(1);
        state.register_event_sender(1, "s", tx, 1);
        receivers.insert("s".into(), rx);
        state.registry().subscribe("events", 1, "s".into(), None);

        // Dispatch retires the subscription after reload sees it live.
        assert!(state.subscription_sender(1, "s").is_some());
        for _ in 0..2 {
            dispatch(
                &state,
                EventEnvelope {
                    stream: "events".into(),
                    key: None,
                    payload: serde_json::Value::Null,
                },
                EventOrigin::Producer,
            );
        }
        assert_eq!(state.registry().binding_count("events"), 0);
        assert!(!resize_subscription(&state, 1, &receivers, "s", 2));
        assert!(state.subscription_sender(1, "s").is_none());
    }
}
