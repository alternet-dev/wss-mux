use std::borrow::Cow;
use std::future::{pending, poll_fn, Future};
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
use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;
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
    control_channel, ConnId, ControlRx, ControlTx, ErrorReply, Outbound, OutboundRx, QueuedEvent,
    SendError,
};
use crate::dispatcher::{dispatch, EventOrigin};
use crate::envelope::{ClientFrame, ClientFrameKind, ClientMessage, EventEnvelope, ServerFrame};
use crate::error::ProtocolError;
use crate::manifest::Manifest;
use crate::ratelimit::TokenBucket;
use crate::registry::Binding;
use crate::server::metrics::{
    ConnectionLimit, ConnectionLimitLabel, RevokeReason, RevokeReasonLabel,
};
use crate::server::relay::{spawn_relay, RelayBatch};
use crate::server::{AppState, SubscribeError};

const SUBPROTOCOL: &str = "wss-mux";
const SUBPROTOCOL_CBOR: &str = "wss-mux.cbor";

/// Per-connection wire encoding, fixed at subprotocol negotiation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Codec {
    /// `wss-mux` — frames as UTF-8 JSON text messages.
    Json,
    /// `wss-mux.cbor` — frames as CBOR binary messages.
    Cbor,
}

fn missing_subprotocol() -> Response {
    (
        StatusCode::BAD_REQUEST,
        "subprotocol required: wss-mux or wss-mux.cbor",
    )
        .into_response()
}

pub(super) async fn ws_route(State(state): State<AppState>, mut request: Request) -> Response {
    if request.method() != Method::GET {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    let mut response = match create_response_with_body(&request, Body::empty) {
        Ok(response) => response,
        Err(err) => return (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
    };
    let Some(codec) = negotiate_codec(request.headers()) else {
        return missing_subprotocol();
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
/// (`WSS_MUX_QUEUE_DEPTH`, also `0` ⇒ unlimited).
fn effective_cap(manifest: Option<&Manifest>, stream: &str, global: usize) -> usize {
    manifest
        .and_then(|m| m.stream(stream).and_then(|s| s.queue_depth))
        .unwrap_or(global)
}

// Update the writer's live receivers in place so subscription churn
// cannot build up a second queue of receiver registrations.
#[derive(Default)]
struct SubscriptionReceivers {
    streams: Mutex<StreamMap<String, OutboundRx>>,
    changed: Notify,
}

impl SubscriptionReceivers {
    fn insert(&self, id: String, rx: OutboundRx, limit: usize) {
        let mut streams = self.streams.lock().unwrap();
        if streams.len() >= limit {
            // A writer stalled in a send has not polled away retired
            // receivers. Reclaim those slots before admitting a new one.
            let retired: Vec<_> = streams
                .iter()
                .filter(|(_, rx)| rx.is_retired())
                .map(|(id, _)| id.clone())
                .collect();
            for id in retired {
                streams.remove(&id);
            }
        }
        streams.insert(id, rx);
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
    Close(Outbound),
    MaxFrameBytes,
    AuthTimeout,
    PeerClose,
    Disconnected,
}

impl ReadEnd {
    fn protocol_error(error: ProtocolError) -> Self {
        Self::Close(error.to_outbound())
    }
}

enum SocketEnd {
    Finished(Option<ConnectionLimit>),
    AuthTimeout,
    PeerClose,
}

impl From<SendError> for SocketEnd {
    fn from(error: SendError) -> Self {
        Self::Finished(match error {
            SendError::Full => Some(ConnectionLimit::ReplyQueue),
            SendError::Closed => None,
        })
    }
}

struct SocketOutput {
    replies: ControlTx,
    receivers: SubscriptionReceivers,
    pong_pending: Notify,
    pong_flushed: Notify,
}

async fn handle_socket(
    socket: impl Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Unpin,
    state: AppState,
    codec: Codec,
    activity: Option<&Mutex<Instant>>,
) {
    let auth_state = state.clone();
    handle_socket_with_verifier(socket, state, codec, activity, move |token| {
        match (auth_state.handshake_verifier(), auth_state.oidc_verifier()) {
            (Some(v), _) => v.validate(&token),
            (_, Some(o)) => o.validate(&token, &auth_state.jwks()),
            (None, None) => Err(AuthError::Invalid("no token validator configured".into())),
        }
    })
    .await;
}

async fn handle_socket_with_verifier(
    socket: impl Stream<Item = Result<Message, WsError>> + Sink<Message, Error = WsError> + Unpin,
    state: AppState,
    codec: Codec,
    activity: Option<&Mutex<Instant>>,
    validate: impl FnOnce(String) -> Result<Claims, AuthError> + Send + 'static,
) {
    let cfg = state.config();
    let reply_full = Arc::new(Notify::new());
    let (control_tx, control_rx) = control_channel(
        cfg.max_subscriptions + WS_REPLY_HEADROOM,
        Some(reply_full.clone()),
    );
    let conn_id = state.open_connection_with_control(Some(control_tx.clone()));
    state.metrics().connections_total.inc();
    state.metrics().connections_active.inc();

    let output = SocketOutput {
        replies: control_tx,
        receivers: SubscriptionReceivers::default(),
        pong_pending: Notify::new(),
        pong_flushed: Notify::new(),
    };
    let (mut sink, mut stream) = socket.split();
    let connection_limit = async {
        tokio::select! {
            biased;
            _ = reply_full.notified() => ConnectionLimit::ReplyQueue,
            _ = async {
                if let Some(activity) = activity {
                    wait_for_inactivity(activity, cfg.ping_interval).await;
                } else {
                    pending::<()>().await;
                }
            } => ConnectionLimit::PingTimeout,
        }
    };
    tokio::pin!(connection_limit);

    let end = {
        let reader = reader_loop(&mut stream, conn_id, &state, &output, codec, validate);
        let writer = writer_loop(
            &mut sink,
            control_rx,
            &output,
            cfg.write_timeout,
            cfg.ping_interval,
            codec,
        );
        tokio::pin!(reader, writer);
        let run = async {
            tokio::select! {
                biased;
                result = &mut writer => SocketEnd::Finished(result.err()),
                end = &mut reader => match end {
                    Ok(ReadEnd::Close(close)) => {
                        state.remove_connection(conn_id);
                        match output.replies.try_send(close) {
                            Ok(()) => SocketEnd::Finished(writer.await.err()),
                            Err(error) => error.into(),
                        }
                    }
                    Ok(ReadEnd::MaxFrameBytes) => SocketEnd::Finished(Some(ConnectionLimit::MaxFrameBytes)),
                    Ok(ReadEnd::AuthTimeout) => SocketEnd::AuthTimeout,
                    Ok(ReadEnd::PeerClose) => SocketEnd::PeerClose,
                    Ok(ReadEnd::Disconnected) => SocketEnd::Finished(None),
                    Err(error) => error.into(),
                },
            }
        };
        // Connection limits stay armed during a pending write or typed close.
        tokio::select! {
            biased;
            limit = &mut connection_limit => SocketEnd::Finished(Some(limit)),
            end = run => end,
        }
    };
    // Release the split sink and its pending frame before writing a final close.
    let mut socket = sink
        .reunite(stream)
        .expect("socket halves came from the same split");
    state.remove_connection(conn_id);
    drop(output);
    let limit = match end {
        SocketEnd::Finished(limit) => limit,
        SocketEnd::AuthTimeout => {
            let Outbound::Close {
                code,
                reason,
                frame,
            } = (ProtocolError::Unauthenticated { id: None })
                .to_outbound_with_message("sign-in deadline exceeded")
            else {
                unreachable!("unauthenticated ends the connection");
            };
            tokio::select! {
                biased;
                _ = &mut connection_limit => {}
                _ = write_close(&mut socket, code, reason, frame, cfg.write_timeout, codec) => {}
            }
            Some(ConnectionLimit::AuthTimeout)
        }
        SocketEnd::PeerClose => tokio::select! {
            biased;
            limit = &mut connection_limit => Some(limit),
            result = write_with_deadline(socket.flush(), cfg.write_timeout) => result.err(),
        },
    };

    let limit_close = match limit {
        Some(ConnectionLimit::ReplyQueue) => Some((1008, "reply_queue", Duration::ZERO)),
        Some(ConnectionLimit::MaxFrameBytes) => Some((1009, "max_frame_bytes", cfg.write_timeout)),
        _ => None,
    };
    if let Some((code, reason, deadline)) = limit_close {
        let send = socket.send(close_message(code, reason.into()));
        if deadline.is_zero() {
            // Attempt the close once when there is no deadline to bound it.
            let _ = tokio::task::unconstrained(send).now_or_never();
        } else {
            tokio::select! {
                biased;
                _ = &mut connection_limit => {}
                _ = write_with_deadline(send, deadline) => {}
            }
        }
    }
    drop(socket);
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
    mut control_rx: ControlRx,
    output: &SocketOutput,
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
            _ = output.pong_pending.notified() => {
                if !write_with_deadline(writer.flush(), write_timeout).await? {
                    return Ok(());
                }
                output.pong_flushed.notify_one();
                continue;
            }
            _ = async { pings.as_mut().unwrap().tick().await }, if pings.is_some() => {
                if !write_message(writer, Message::Ping(Vec::new()), write_timeout).await? {
                    return Ok(());
                }
                continue;
            }
            control = control_rx.next() => match control {
                Some(item) => item,
                None => return Ok(()),
            },
            event = output.receivers.next() => {
                let message = encode_frame(codec, &event.envelope().frame(event.id()));
                if let Some(message) = message {
                    if !write_message(writer, message, write_timeout).await? {
                        return Ok(());
                    }
                }
                continue;
            },
        };
        let message = match outbound {
            Outbound::Error(reply) => encode_frame(codec, &ServerFrame::from(reply)),
            Outbound::Close {
                code,
                reason,
                frame,
            } => {
                return write_close(writer, code, reason, frame, write_timeout, codec).await;
            }
        };
        if let Some(message) = message {
            if !write_message(writer, message, write_timeout).await? {
                return Ok(());
            }
        }
    }
}

async fn write_close(
    writer: &mut (impl Sink<Message, Error = WsError> + Unpin),
    code: u16,
    reason: String,
    frame: ErrorReply,
    write_timeout: Duration,
    codec: Codec,
) -> Result<(), ConnectionLimit> {
    if let Some(message) = encode_frame(codec, &ServerFrame::from(frame)) {
        if !write_message(writer, message, write_timeout).await? {
            return Ok(());
        }
    }
    write_message(writer, close_message(code, reason), write_timeout).await?;
    Ok(())
}

// The boolean distinguishes an open socket from a transport error.
async fn write_message(
    writer: &mut (impl Sink<Message, Error = WsError> + Unpin),
    message: Message,
    deadline: Duration,
) -> Result<bool, ConnectionLimit> {
    write_with_deadline(writer.send(message), deadline).await
}

async fn write_with_deadline(
    write: impl Future<Output = Result<(), WsError>>,
    deadline: Duration,
) -> Result<bool, ConnectionLimit> {
    let result = if deadline.is_zero() {
        write.await
    } else {
        time::timeout(deadline, write)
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

fn reload_subscriptions(
    state: &AppState,
    conn_id: ConnId,
    manifest: Option<&Manifest>,
    principals: &[String],
    replies: &ControlTx,
    receivers: &SubscriptionReceivers,
) -> Result<(), SendError> {
    for (id, stream, cap) in state.live_subscriptions(conn_id) {
        if let Some(reason) = revoke_reason(manifest, principals, &stream) {
            // Overflow may have already removed the binding and sent an error.
            let revoked = state.discard_subscription(conn_id, &id, &stream, None, None);
            receivers.remove(&id);
            if revoked {
                let error = match reason {
                    RevokeReason::UnknownStream => ProtocolError::UnknownStream { id },
                    RevokeReason::Unauthorized => ProtocolError::UnauthorizedSubscribe { id },
                };
                state
                    .metrics()
                    .subscriptions_revoked
                    .get_or_create(&RevokeReasonLabel { reason })
                    .inc();
                replies.try_send(error.to_outbound())?;
            }
        } else {
            let new_cap = effective_cap(manifest, &stream, state.config().queue_depth);
            if new_cap != cap {
                if let Some(rx) = state.resize_subscription(conn_id, &id, new_cap) {
                    receivers.insert(id, rx, state.config().max_subscriptions);
                }
            }
        }
    }
    Ok(())
}

enum SignInError {
    Deadline,
    Token(AuthError),
}

async fn authenticate_before_deadline(
    validate: impl FnOnce() -> Result<Claims, AuthError> + Send + 'static,
    deadline: Option<Instant>,
    slots: &Arc<Semaphore>,
) -> Result<Claims, SignInError> {
    let validation = async {
        let permit = slots
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore stays open");
        let mut jobs = JoinSet::new();
        jobs.spawn_blocking(move || {
            let _permit = permit;
            validate()
        });
        jobs.join_next()
            .await
            .expect("one verification job was submitted")
            .unwrap_or_else(|error| Err(AuthError::Invalid(error.to_string())))
    };
    let result = if let Some(deadline) = deadline {
        time::timeout_at(deadline, validation)
            .await
            .map_err(|_| SignInError::Deadline)?
    } else {
        validation.await
    };
    if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
        return Err(SignInError::Deadline);
    }
    result.map_err(SignInError::Token)
}

async fn reader_loop(
    mut reader: impl Stream<Item = Result<Message, WsError>> + Unpin,
    conn_id: ConnId,
    state: &AppState,
    output: &SocketOutput,
    codec: Codec,
    validate: impl FnOnce(String) -> Result<Claims, AuthError> + Send + 'static,
) -> Result<ReadEnd, SendError> {
    let mut signed_in: Option<Claims> = None;
    // Per-connection inbound limiter. `rate == 0` disables it entirely.
    let cfg = state.config();
    let auth_deadline = (!cfg.auth_timeout.is_zero()).then(|| Instant::now() + cfg.auth_timeout);
    let mut validate = Some(validate);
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
    let mut awaiting_pong = false;
    let replies = &output.replies;
    let receivers = &output.receivers;
    Ok(loop {
        let msg = tokio::select! {
            biased;
            _ = async { time::sleep_until(auth_deadline.unwrap()).await }, if signed_in.is_none() && auth_deadline.is_some() => {
                break ReadEnd::AuthTimeout;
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
                        snapshot.as_deref(),
                        &claims.principals,
                        replies,
                        receivers,
                    )?;
                }
                continue;
            }
            _ = output.pong_flushed.notified(), if awaiting_pong => {
                awaiting_pong = false;
                continue;
            }
            msg = reader.next(), if !awaiting_pong => match msg {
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
                    break ReadEnd::MaxFrameBytes;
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
            // Tungstenite queues the matching Pong during the read. Pause
            // reads so only the writer can flush it, under its deadline.
            Message::Ping(_) => {
                awaiting_pong = true;
                output.pong_pending.notify_one();
                continue;
            }
            Message::Pong(_) | Message::Frame(_) => continue,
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
                state.metrics().frames_rate_limited.inc();
                replies.try_send(
                    ProtocolError::RateLimited {
                        id: client_frame_id(&frame),
                    }
                    .to_outbound(),
                )?;
                continue;
            }
        }

        match (frame, signed_in.as_ref()) {
            (ClientFrame::Auth { token }, None) => {
                let validate = validate.take().expect("first sign-in attempt");
                match authenticate_before_deadline(
                    move || validate(token),
                    auth_deadline,
                    &state.inner.ws_auth_slots,
                )
                .await
                {
                    Ok(claims) => {
                        let claims = signed_in.insert(claims);
                        tracing::debug!(conn_id, sub = %claims.sub, "authenticated");
                    }
                    Err(SignInError::Deadline) => break ReadEnd::AuthTimeout,
                    Err(SignInError::Token(err)) => {
                        break ReadEnd::protocol_error(match err {
                            AuthError::Expired => ProtocolError::ExpiredToken,
                            AuthError::Invalid(_) => ProtocolError::Unauthenticated { id: None },
                        });
                    }
                }
            }
            (ClientFrame::Subscribe { id, stream, key }, Some(claims)) => {
                let Some(audience) = state
                    .manifest()
                    .and_then(|m| m.stream(&stream).map(|s| s.subscribe.clone()))
                else {
                    replies.try_send(ProtocolError::UnknownStream { id }.to_outbound())?;
                    continue;
                };
                if !audience_admits(&claims.principals, &audience) {
                    replies.try_send(ProtocolError::UnauthorizedSubscribe { id }.to_outbound())?;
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
                let binding = Binding {
                    conn_id,
                    sub_id: id.clone(),
                    key,
                };
                let reply = match state.subscribe(&stream, binding, cap) {
                    Ok(sub_rx) => {
                        receivers.insert(id, sub_rx, cfg.max_subscriptions);
                        continue;
                    }
                    Err(SubscribeError::DuplicateId) => {
                        ProtocolError::DuplicateSubscriptionId { id }.to_outbound()
                    }
                    Err(SubscribeError::LimitReached) => {
                        ProtocolError::RateLimited { id: Some(id) }.to_outbound_with_message(
                            format!("subscription limit of {} exceeded", cfg.max_subscriptions),
                        )
                    }
                    Err(SubscribeError::ConnectionClosed) => break ReadEnd::Disconnected,
                };
                replies.try_send(reply)?;
            }
            (ClientFrame::Unsubscribe { id }, Some(_)) => {
                state.remove_sub_sender(conn_id, &id);
                receivers.remove(&id);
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
                    replies.try_send(ProtocolError::UnknownStream { id }.to_outbound())?;
                    continue;
                };
                if !audience_admits(&claims.principals, &stream_cfg.publish) {
                    replies.try_send(ProtocolError::UnauthorizedPublish { id }.to_outbound())?;
                    continue;
                }
                if let Some(cap) = stream_cfg.max_payload_bytes {
                    // Stable across producer/relay wire codecs: measure the
                    // payload's JSON serialization, same as HTTP push.
                    let size = serde_json::to_vec(&payload)
                        .map(|b| b.len() as u64)
                        .unwrap_or(0);
                    if size > cap {
                        replies
                            .try_send(ProtocolError::PublishPayloadTooLarge { id }.to_outbound())?;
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
                            replies.try_send(
                                ProtocolError::UnauthorizedPublish { id }.to_outbound(),
                            )?;
                            continue;
                        }
                        _ => format!("conn:{conn_id}"),
                    };
                    if !limiter.try_take(&source, std::time::Instant::now()) {
                        state.metrics().ws_publish_rate_limited.inc();
                        replies
                            .try_send(ProtocolError::RateLimited { id: Some(id) }.to_outbound())?;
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
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, HandshakeKeyConfig};
    use crate::server::metrics::StreamLabel;
    use jsonwebtoken::{encode, EncodingKey, Header};
    use std::collections::HashSet;
    use std::path::Path;
    use tokio::io::DuplexStream;

    async fn poll_once<F: Future>(mut future: Pin<&mut F>) -> Poll<F::Output> {
        poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
    }

    async fn drive_until(connection: Pin<&mut impl Future<Output = ()>>, ready: impl Fn() -> bool) {
        let wait = async {
            while !ready() {
                time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            biased;
            _ = connection => panic!("connection closed before reaching the expected state"),
            result = time::timeout(Duration::from_secs(2), wait) => result.unwrap(),
        }
    }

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

    fn test_token() -> String {
        let iat = jsonwebtoken::get_current_timestamp();
        encode(
            &Header::default(),
            &Claims {
                iss: "test".into(),
                sub: "test".into(),
                exp: iat + 60,
                iat,
                principals: vec!["role:member".into()],
            },
            &EncodingKey::from_secret(b"test-handshake"),
        )
        .unwrap()
    }

    fn allow_events(state: &AppState) {
        state.set_manifest(
            Manifest::from_str(
                "version: 1\nstreams:\n  - stream: events\n    subscribe: [role:member]\n    publish: [role:member]\n",
                Path::new("test.yaml"),
            )
            .unwrap(),
        );
    }

    async fn sign_in_and_subscribe(client: &mut WebSocketStream<DuplexStream>) {
        for frame in [
            ClientFrame::Auth {
                token: test_token(),
            },
            ClientFrame::Subscribe {
                id: "s".into(),
                stream: "events".into(),
                key: None,
            },
        ] {
            client
                .send(encode_frame(Codec::Json, &frame).unwrap())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn automatic_pong_obeys_the_write_deadline() {
        let mut cfg = config();
        cfg.write_timeout = Duration::from_millis(50);
        cfg.ping_interval = Duration::ZERO;
        let state = AppState::new(cfg);
        allow_events(&state);
        let (server, client) = tokio::io::duplex(512);
        let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        // Fill the outbound transport before the writer starts.
        server.send(Message::Text("x".repeat(508))).await.unwrap();
        let connection = handle_socket(server, state.clone(), Codec::Json, None);
        tokio::pin!(connection);
        sign_in_and_subscribe(&mut client).await;
        drive_until(connection.as_mut(), || {
            state.metrics().subscriptions_active.get() == 1
        })
        .await;

        client.send(Message::Ping(b"echo".to_vec())).await.unwrap();
        time::timeout(Duration::from_secs(1), &mut connection)
            .await
            .expect("automatic Pong missed the deadline without ending the connection");
        assert_eq!(state.metrics().connections_active.get(), 0);
        assert_eq!(state.metrics().subscriptions_active.get(), 0);
        assert!(state.metrics().encode().contains("limit=\"write_timeout\""));
    }

    #[tokio::test(start_paused = true)]
    async fn socket_keeps_reading_while_a_pong_waits_for_a_write() {
        let mut cfg = config();
        cfg.write_timeout = Duration::ZERO;
        let interval = Duration::from_secs(5);
        cfg.ping_interval = interval;
        let state = AppState::new(cfg);
        allow_events(&state);
        let (server, client) = tokio::io::duplex(512);
        let last_read = Mutex::new(Instant::now());
        let server = ActivityIo {
            inner: server,
            last_read: Some(&last_read),
        };
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let connection = handle_socket(server, state.clone(), Codec::Json, Some(&last_read));
        tokio::pin!(connection);
        sign_in_and_subscribe(&mut client).await;
        drive_until(connection.as_mut(), || {
            state.metrics().subscriptions_active.get() == 1
        })
        .await;

        let replies = state.control_sender(1).unwrap();
        replies.try_send(padded_reply()).unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());
        client.send(Message::Ping(b"echo".to_vec())).await.unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());

        for _ in 0..3 {
            time::advance(interval).await;
            client.send(Message::Pong(Vec::new())).await.unwrap();
            assert!(poll_once(connection.as_mut()).await.is_pending());
        }
        assert_eq!(state.metrics().subscriptions_active.get(), 1);

        let read_pong = async {
            assert!(matches!(client.next().await, Some(Ok(Message::Text(_)))));
            assert_eq!(
                client.next().await.unwrap().unwrap(),
                Message::Pong(b"echo".to_vec())
            );
        };
        tokio::select! {
            _ = &mut connection => panic!("connection closed before sending the Pong"),
            result = time::timeout(interval, read_pong) => result.unwrap(),
        }
    }

    #[tokio::test]
    async fn stalled_pong_replies_respect_the_reply_queue_limit() {
        let mut cfg = config();
        cfg.write_timeout = Duration::ZERO;
        cfg.ping_interval = Duration::ZERO;
        cfg.max_subscriptions = 1;
        let limit = cfg.max_subscriptions + WS_REPLY_HEADROOM;
        let state = AppState::new(cfg);
        let (server, client) = tokio::io::duplex(512);
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let connection = handle_socket(server, state.clone(), Codec::Json, None);
        tokio::pin!(connection);
        assert!(poll_once(connection.as_mut()).await.is_pending());

        let replies = state.control_sender(1).unwrap();
        replies.try_send(padded_reply()).unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());
        replies.try_send(padded_reply()).unwrap();
        for _ in 1..limit {
            client.send(Message::Ping(Vec::new())).await.unwrap();
            assert!(poll_once(connection.as_mut()).await.is_pending());
        }

        client.send(Message::Ping(Vec::new())).await.unwrap();
        time::timeout(Duration::from_secs(1), &mut connection)
            .await
            .expect("the pending Pongs exceeded the reply limit");
        assert_eq!(state.metrics().connections_active.get(), 0);
        assert!(state.metrics().encode().contains("limit=\"reply_queue\""));
    }

    #[tokio::test]
    async fn refused_reply_stops_the_reader_before_the_next_message() {
        let mut cfg = config();
        cfg.write_timeout = Duration::ZERO;
        cfg.ping_interval = Duration::ZERO;
        cfg.max_subscriptions = 1;
        let state = AppState::new(cfg);
        allow_events(&state);
        let (server, client) = tokio::io::duplex(512);
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let connection = handle_socket(server, state.clone(), Codec::Json, None);
        tokio::pin!(connection);
        sign_in_and_subscribe(&mut client).await;
        drive_until(connection.as_mut(), || {
            state.metrics().subscriptions_active.get() == 1
        })
        .await;

        let replies = state.control_sender(1).unwrap();
        replies.try_send(padded_reply()).unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());
        for _ in 0..state.config().max_subscriptions + WS_REPLY_HEADROOM {
            replies.try_send(padded_reply()).unwrap();
        }
        for frame in [
            ClientFrame::Subscribe {
                id: "over-limit".into(),
                stream: "events".into(),
                key: None,
            },
            ClientFrame::Publish {
                id: "next".into(),
                stream: "events".into(),
                key: None,
                payload: serde_json::Value::Null,
            },
        ] {
            client
                .feed(encode_frame(Codec::Json, &frame).unwrap())
                .await
                .unwrap();
        }
        client.flush().await.unwrap();

        time::timeout(Duration::from_secs(1), &mut connection)
            .await
            .expect("refused reply did not end the connection");
        assert_eq!(
            state
                .metrics()
                .events_dispatched
                .get_or_create(&StreamLabel {
                    stream: "events".into(),
                })
                .get(),
            0,
            "the buffered publish was dispatched after the reply was refused"
        );
        assert_eq!(state.metrics().connections_active.get(), 0);
        assert_eq!(state.metrics().subscriptions_active.get(), 0);
        assert!(state.metrics().encode().contains("limit=\"reply_queue\""));
    }

    #[tokio::test]
    async fn idle_deadline_stays_armed_while_a_typed_close_waits() {
        let mut cfg = config();
        cfg.write_timeout = Duration::ZERO;
        cfg.ping_interval = Duration::from_millis(100);
        let state = AppState::new(cfg);
        allow_events(&state);
        let (server, client) = tokio::io::duplex(512);
        let last_read = Mutex::new(Instant::now());
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let connection = handle_socket(server, state.clone(), Codec::Json, Some(&last_read));
        tokio::pin!(connection);
        sign_in_and_subscribe(&mut client).await;
        drive_until(connection.as_mut(), || {
            state.metrics().subscriptions_active.get() == 1
        })
        .await;
        let replies = state.control_sender(1).unwrap();
        replies.try_send(padded_reply()).unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());
        client
            .send(Message::Text("bad frame".into()))
            .await
            .unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());
        assert_eq!(
            replies.capacity(),
            Some(state.config().max_subscriptions + WS_REPLY_HEADROOM - 1)
        );
        assert_eq!(state.metrics().subscriptions_active.get(), 0);
        assert_eq!(state.registry().binding_count("events"), 0);

        time::timeout(Duration::from_secs(1), &mut connection)
            .await
            .expect("idle socket still registered while a close waits");
        assert_eq!(state.metrics().connections_active.get(), 0);
        assert!(state.metrics().encode().contains("limit=\"ping_timeout\""));
    }

    #[tokio::test]
    async fn normal_close_waits_for_the_socket_to_accept_the_acknowledgment() {
        let mut cfg = config();
        cfg.write_timeout = Duration::from_secs(1);
        cfg.ping_interval = Duration::ZERO;
        let state = AppState::new(cfg);
        let (server, client) = tokio::io::duplex(16);
        let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let pending = Message::Text("x".repeat(14));
        server.send(pending.clone()).await.unwrap();
        let connection = handle_socket(server, state, Codec::Json, None);
        tokio::pin!(connection);

        let close = close_message(1000, "done".into());
        client.send(close.clone()).await.unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());
        assert_eq!(client.next().await.unwrap().unwrap(), pending);
        connection.await;
        assert_eq!(client.next().await.unwrap().unwrap(), close);
    }

    fn padded_reply() -> Outbound {
        Outbound::Error(ErrorReply {
            code: "rate_limited",
            message: "x".repeat(1024),
            id: None,
        })
    }

    #[tokio::test]
    async fn full_reply_queue_ends_the_connection_at_the_shared_limit() {
        let mut cfg = config();
        cfg.write_timeout = Duration::ZERO;
        cfg.ping_interval = Duration::ZERO;
        let limit = cfg.max_subscriptions + WS_REPLY_HEADROOM;
        let state = AppState::new(cfg);
        let (server, client) = tokio::io::duplex(512);
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let connection = handle_socket(server, state.clone(), Codec::Json, None);
        tokio::pin!(connection);
        assert!(poll_once(connection.as_mut()).await.is_pending());

        let _subscription = state
            .subscribe(
                "events",
                Binding {
                    conn_id: 1,
                    sub_id: "s".into(),
                    key: None,
                },
                1,
            )
            .unwrap();
        let replies = state.control_sender(1).unwrap();
        for _ in 0..limit {
            replies.try_send(padded_reply()).unwrap();
        }
        assert_eq!(state.metrics().subscriptions_active.get(), 1);
        assert!(matches!(
            replies.try_send(padded_reply()),
            Err(crate::connection::SendError::Full)
        ));

        time::timeout(Duration::from_secs(1), &mut connection)
            .await
            .expect("full reply queue did not end the connection");
        assert_eq!(state.metrics().connections_active.get(), 0);
        assert_eq!(state.metrics().subscriptions_active.get(), 0);
        assert_eq!(state.registry().binding_count("events"), 0);
        assert!(state.metrics().encode().contains("limit=\"reply_queue\""));
        let Some(Ok(Message::Close(Some(close)))) = client.next().await else {
            panic!("expected the reply-queue close");
        };
        assert_eq!(u16::from(close.code), 1008);
        time::timeout(
            Duration::from_secs(1),
            tokio::io::copy(client.get_mut(), &mut tokio::io::sink()),
        )
        .await
        .expect("server still owns the transport")
        .expect("expected transport EOF");
    }

    #[tokio::test]
    async fn frame_limit_releases_subscriptions_while_a_write_is_stalled() {
        const FRAME_LIMIT: usize = 512;
        let mut cfg = config();
        cfg.max_frame_bytes = FRAME_LIMIT;
        cfg.write_timeout = Duration::ZERO;
        cfg.ping_interval = Duration::ZERO;
        let size_limits = WebSocketConfig {
            max_frame_size: Some(cfg.max_frame_bytes),
            max_message_size: Some(cfg.max_frame_bytes),
            ..WebSocketConfig::default()
        };
        let state = AppState::new(cfg);
        state.set_manifest(
            Manifest::from_str(
                "version: 1\nstreams:\n  - stream: events\n    subscribe: [role:member]\n",
                Path::new("test.yaml"),
            )
            .unwrap(),
        );
        let (server, client) = tokio::io::duplex(1024);
        let server =
            WebSocketStream::from_raw_socket(server, Role::Server, Some(size_limits)).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let connection = handle_socket(server, state.clone(), Codec::Json, None);
        tokio::pin!(connection);

        for frame in [
            ClientFrame::Auth {
                token: test_token(),
            },
            ClientFrame::Subscribe {
                id: "s".into(),
                stream: "events".into(),
                key: None,
            },
        ] {
            client
                .send(encode_frame(Codec::Json, &frame).unwrap())
                .await
                .unwrap();
        }
        drive_until(connection.as_mut(), || {
            state.metrics().subscriptions_active.get() == 1
        })
        .await;

        let replies = state.control_sender(1).unwrap();
        replies.try_send(padded_reply()).unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());
        assert_eq!(
            replies.capacity(),
            Some(state.config().max_subscriptions + WS_REPLY_HEADROOM)
        );
        client
            .send(Message::Text("x".repeat(FRAME_LIMIT + 1)))
            .await
            .unwrap();

        time::timeout(Duration::from_secs(1), &mut connection)
            .await
            .expect("frame limit waited for the stalled write");
        assert_eq!(state.metrics().connections_active.get(), 0);
        assert_eq!(state.metrics().subscriptions_active.get(), 0);
        assert_eq!(state.registry().binding_count("events"), 0);
        assert!(state
            .metrics()
            .encode()
            .contains("limit=\"max_frame_bytes\""));
    }

    #[tokio::test]
    async fn all_manifest_revocations_fit_with_reply_headroom_used() {
        let mut cfg = config();
        cfg.write_timeout = Duration::ZERO;
        cfg.ping_interval = Duration::ZERO;
        cfg.inbound_rate_per_sec = 0;
        let max_subscriptions = cfg.max_subscriptions;
        let state = AppState::new(cfg);
        let manifest = |stream| {
            Manifest::from_str(
                &format!(
                    "version: 1\nstreams:\n  - stream: {stream}\n    subscribe: [role:member]\n"
                ),
                Path::new("test.yaml"),
            )
            .unwrap()
        };
        state.set_manifest(manifest("events"));
        let (server, client) = tokio::io::duplex(512);
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let connection = handle_socket(server, state.clone(), Codec::Json, None);
        tokio::pin!(connection);

        client
            .send(
                encode_frame(
                    Codec::Json,
                    &ClientFrame::Auth {
                        token: test_token(),
                    },
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());
        for n in 0..max_subscriptions {
            let subscribe = ClientFrame::Subscribe {
                id: n.to_string(),
                stream: "events".into(),
                key: None,
            };
            client
                .send(encode_frame(Codec::Json, &subscribe).unwrap())
                .await
                .unwrap();
            drive_until(connection.as_mut(), || {
                state.registry().binding_count("events") == n + 1
            })
            .await;
        }
        assert_eq!(state.registry().binding_count("events"), max_subscriptions);

        // Stall one write, then queue 64 ordinary replies ahead of the reload.
        let replies = state.control_sender(1).unwrap();
        replies.try_send(padded_reply()).unwrap();
        assert!(poll_once(connection.as_mut()).await.is_pending());
        for _ in 0..WS_REPLY_HEADROOM {
            replies.try_send(padded_reply()).unwrap();
        }
        assert_eq!(replies.capacity(), Some(max_subscriptions));
        state.set_manifest(manifest("remaining"));
        drive_until(connection.as_mut(), || {
            state.registry().binding_count("events") == 0
        })
        .await;
        assert_eq!(replies.capacity(), Some(0));

        let read_replies = async {
            let mut revoked = HashSet::new();
            let mut ordinary = 0;
            for _ in 0..max_subscriptions + WS_REPLY_HEADROOM + 1 {
                let message = client.next().await.unwrap().unwrap();
                let ServerFrame::Error { code, id, .. } =
                    serde_json::from_str(message.to_text().unwrap()).unwrap()
                else {
                    panic!("expected a control reply");
                };
                match code.as_str() {
                    "unknown_stream" => assert!(revoked.insert(id.unwrap())),
                    "rate_limited" => ordinary += 1,
                    _ => panic!("unexpected error code {code}"),
                }
            }
            assert_eq!(revoked.len(), max_subscriptions);
            assert_eq!(ordinary, WS_REPLY_HEADROOM + 1);
        };
        tokio::select! {
            _ = &mut connection => panic!("connection closed during manifest reload"),
            result = time::timeout(Duration::from_secs(2), read_replies) => result.unwrap(),
        }
        let subscribe = ClientFrame::Subscribe {
            id: "still-open".into(),
            stream: "remaining".into(),
            key: None,
        };
        client
            .send(encode_frame(Codec::Json, &subscribe).unwrap())
            .await
            .unwrap();
        drive_until(connection.as_mut(), || {
            state.registry().binding_count("remaining") == 1
        })
        .await;
    }

    #[tokio::test]
    async fn sign_in_must_finish_before_the_deadline() {
        let mut cfg = config();
        cfg.auth_timeout = Duration::from_millis(500);
        cfg.ping_interval = Duration::ZERO;
        let state = AppState::new(cfg);
        let auth_state = state.clone();
        let (server, client) = tokio::io::duplex(512);
        let server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let (started, verification_started) = tokio::sync::oneshot::channel();
        let (release, wait_for_release) = std::sync::mpsc::channel();

        client
            .send(
                encode_frame(
                    Codec::Json,
                    &ClientFrame::Auth {
                        token: test_token(),
                    },
                )
                .unwrap(),
            )
            .await
            .unwrap();

        let connection = tokio::spawn(handle_socket_with_verifier(
            server,
            state.clone(),
            Codec::Json,
            None,
            move |token| {
                let claims = auth_state.handshake_verifier().unwrap().validate(&token);
                started.send(()).unwrap();
                let _ = wait_for_release.recv();
                claims
            },
        ));
        time::timeout(Duration::from_secs(2), async {
            verification_started.await.unwrap();
            let message = client.next().await.unwrap().unwrap();
            assert!(matches!(
                serde_json::from_str::<ServerFrame>(message.to_text().unwrap()).unwrap(),
                ServerFrame::Error { code, .. } if code == "unauthenticated"
            ));
            let Some(Ok(Message::Close(Some(close)))) = client.next().await else {
                panic!("expected close while verification was still running");
            };
            assert_eq!(u16::from(close.code), 4401);
            connection.await.unwrap();
            assert_eq!(state.metrics().connections_active.get(), 0);
            assert!(state.metrics().encode().contains("limit=\"auth_timeout\""));
        })
        .await
        .expect("the sign-in deadline waited for verification to finish");
        release.send(()).unwrap();
    }

    #[test]
    fn retiring_a_subscription_does_not_wait_for_the_writer_map() {
        let state = AppState::new(config());
        let conn_id = state.open_connection();
        let receivers = SubscriptionReceivers::default();
        let rx = state
            .subscribe(
                "events",
                Binding {
                    conn_id,
                    sub_id: "s".into(),
                    key: None,
                },
                1,
            )
            .unwrap();
        receivers.insert("s".into(), rx, 1);
        let writer_map = receivers.streams.lock().unwrap();
        let (done, result) = std::sync::mpsc::channel();
        let dispatch_state = state.clone();
        let dispatch = std::thread::spawn(move || {
            let push = || {
                dispatch(
                    &dispatch_state,
                    EventEnvelope {
                        stream: "events".into(),
                        key: None,
                        payload: serde_json::Value::Null,
                    },
                    EventOrigin::Producer,
                )
            };
            assert_eq!(push().delivered, 1);
            done.send(push().dropped_full).unwrap();
        });
        let result = result.recv_timeout(Duration::from_secs(1));
        drop(writer_map);
        dispatch.join().unwrap();
        assert_eq!(result.expect("retirement waited for the writer map"), 1);
        assert_eq!(state.metrics().subscriptions_active.get(), 0);
        let next_rx = state
            .subscribe(
                "events",
                Binding {
                    conn_id,
                    sub_id: "next".into(),
                    key: None,
                },
                1,
            )
            .unwrap();
        receivers.insert("next".into(), next_rx, 1);
        let streams = receivers.streams.lock().unwrap();
        assert_eq!(streams.len(), 1, "receiver slots must remain bounded");
        assert!(streams.contains_key("next"));
    }

    #[tokio::test]
    async fn reload_resize_cannot_restore_a_retired_subscription() {
        let state = AppState::new(config());
        let conn_id = state.open_connection();
        let receivers = SubscriptionReceivers::default();
        let rx = state
            .subscribe(
                "events",
                Binding {
                    conn_id,
                    sub_id: "s".into(),
                    key: None,
                },
                1,
            )
            .unwrap();
        receivers.insert("s".into(), rx, 1);

        // Dispatch retires the subscription after reload sees it live.
        assert!(state.sub_sender(conn_id, "s").is_some());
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
        assert!(state.resize_subscription(conn_id, "s", 2).is_none());
        assert!(state.sub_sender(conn_id, "s").is_none());
        let next = receivers.next();
        tokio::pin!(next);
        assert!(poll_once(next.as_mut()).await.is_pending());
        assert!(receivers.streams.lock().unwrap().is_empty());
    }
}
