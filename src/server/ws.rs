use std::borrow::Cow;
use std::collections::HashMap;
use std::future::poll_fn;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde::Serialize;
use tokio::sync::Notify;
use tokio::time::{self, Instant};
use tokio_stream::StreamMap;
use tokio_tungstenite::tungstenite::{error::CapacityError, Error as WsError};

use crate::auth::{audience_admits, AuthError};
use crate::connection::{
    control_channel, outbound_channel, ConnId, Outbound, OutboundRx, OutboundTx,
};
use crate::dispatcher::{dispatch, EventOrigin};
use crate::envelope::{ClientFrame, ClientMessage, EventEnvelope};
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

pub async fn ws_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    State(state): State<AppState>,
) -> Response {
    let Some(codec) = negotiate_codec(&headers) else {
        return (
            StatusCode::BAD_REQUEST,
            "subprotocol required: wss-mux or wss-mux.cbor",
        )
            .into_response();
    };
    // Server preference order: CBOR first, so a client offering both
    // gets CBOR — matching negotiate_codec.
    ws.protocols([SUBPROTOCOL_CBOR, SUBPROTOCOL])
        .max_frame_size(state.config().max_frame_bytes)
        .max_message_size(state.config().max_frame_bytes)
        .on_upgrade(move |socket| handle_socket(socket, state, codec))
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
    streams: Mutex<StreamMap<String, OutboundRx>>,
    changed: Notify,
}

impl SubscriptionReceivers {
    fn insert(&self, id: String, rx: OutboundRx) {
        self.streams.lock().unwrap().insert(id, rx);
        self.changed.notify_one();
    }

    fn remove(&self, id: &str) {
        self.streams.lock().unwrap().remove(id);
    }

    async fn next(&self) -> Outbound {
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
    Idle,
}

impl ReadEnd {
    fn protocol_error(error: ProtocolError) -> Self {
        Self::Close(error.to_outbound(), None)
    }
}

async fn handle_socket(socket: WebSocket, state: AppState, codec: Codec) {
    let conn_id = state.next_conn_id();
    let cfg = state.config();
    let reply_full = Arc::new(Notify::new());
    let (control_tx, control_rx) =
        control_channel(cfg.websocket_reply_capacity(), reply_full.clone());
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
            &control_tx,
            &receivers,
            &mut subs,
            codec,
        );
        let writer = writer_loop(
            &mut sink,
            control_rx,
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
                    ReadEnd::Idle => Some(ConnectionLimit::PingTimeout),
                    ReadEnd::Disconnected => None,
                },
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

fn close_message(code: u16, reason: String) -> Message {
    Message::Close(Some(CloseFrame {
        code,
        reason: Cow::Owned(reason),
    }))
}

async fn writer_loop(
    writer: &mut SplitSink<WebSocket, Message>,
    mut control_rx: OutboundRx,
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
            control = control_rx.recv() => match control {
                Some(item) => item,
                None => return Ok(()),
            },
            event = subs.next() => event,
        };
        let message = match outbound {
            Outbound::Event { id, envelope } => encode_frame(codec, &envelope.frame(&id)),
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
    writer: &mut SplitSink<WebSocket, Message>,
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
        if state.sub_sender(conn_id, id).is_some() {
            return true;
        }
        receivers.remove(id);
        state.metrics().subscriptions_active.dec();
        false
    });
}

async fn reader_loop(
    mut reader: SplitStream<WebSocket>,
    conn_id: ConnId,
    state: &AppState,
    control_tx: &OutboundTx,
    receivers: &SubscriptionReceivers,
    subs: &mut HashMap<String, (String, usize)>,
    codec: Codec,
) -> ReadEnd {
    let mut principals: Option<Vec<String>> = None;
    // JWT `sub` captured at auth time. Used by the WS publish handler
    // to key the per-source rate limiter — two WS sessions with the
    // same `sub` share one budget. `None` means "haven't authed yet";
    // an empty string here means "authed, but the token carried no
    // `sub`" (some IdPs leave it blank).
    let mut auth_sub: Option<String> = None;
    // Per-connection inbound limiter. `rate == 0` disables it entirely.
    let cfg = state.config();
    let auth_deadline = Instant::now() + cfg.auth_timeout;
    let mut last_received = Instant::now();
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
            _ = time::sleep_until(auth_deadline), if principals.is_none() && !cfg.auth_timeout.is_zero() => {
                let close = ProtocolError::Unauthenticated { id: None }
                    .to_outbound_with_message("sign-in deadline exceeded");
                break ReadEnd::Close(close, Some(ConnectionLimit::AuthTimeout));
            }
            _ = time::sleep_until(last_received + cfg.ping_interval * 2), if !cfg.ping_interval.is_zero() => {
                break ReadEnd::Idle;
            }
            res = manifest_rx.changed(), if manifest_active => {
                if res.is_err() {
                    manifest_active = false;
                    continue;
                }
                let snapshot = manifest_rx.borrow_and_update().clone();
                if let Some(p) = principals.as_ref() {
                    prune_retired_subscriptions(state, conn_id, receivers, subs);
                    // (a) Revoke subscriptions the new manifest no
                    //     longer admits (unknown stream / lost audience).
                    let revoked: Vec<(String, String, RevokeReason)> = subs
                        .iter()
                        .filter_map(|(sub_id, (stream, _))| {
                            revoke_reason(snapshot.as_deref(), p, stream)
                                .map(|reason| (sub_id.clone(), stream.clone(), reason))
                        })
                        .collect();
                    for (sub_id, stream, reason) in revoked {
                        let err = match &reason {
                            RevokeReason::UnknownStream => {
                                ProtocolError::UnknownStream { id: sub_id.clone() }
                            }
                            RevokeReason::Unauthorized => {
                                ProtocolError::UnauthorizedSubscribe { id: sub_id.clone() }
                            }
                        };
                        let _ = control_tx.try_send(err.to_outbound());
                        state.remove_sub_sender(conn_id, &sub_id);
                        receivers.remove(&sub_id);
                        state.registry().unsubscribe(&stream, conn_id, &sub_id);
                        state.metrics().subscriptions_active.dec();
                        state
                            .metrics()
                            .subscriptions_revoked
                            .get_or_create(&RevokeReasonLabel { reason })
                            .inc();
                        subs.remove(&sub_id);
                    }
                    // (b) Survivors whose effective queue_depth changed:
                    //     recreate the channel at the new size and
                    //     re-register. The writer's StreamMap.insert
                    //     drops the old receiver; any frames buffered in
                    //     the old channel are dropped (acceptable per
                    //     the at-most-once contract; SIGHUP is rare).
                    let global = state.config().queue_depth;
                    let resized: Vec<(String, usize)> = subs
                        .iter()
                        .filter_map(|(sub_id, (stream, cur_cap))| {
                            let new_cap = effective_cap(snapshot.as_deref(), stream, global);
                            (new_cap != *cur_cap).then(|| (sub_id.clone(), new_cap))
                        })
                        .collect();
                    for (sub_id, new_cap) in resized {
                        let (sub_tx, sub_rx) = outbound_channel(new_cap);
                        state.register_sub_sender(conn_id, &sub_id, sub_tx, new_cap);
                        receivers.insert(sub_id.clone(), sub_rx);
                        if let Some(entry) = subs.get_mut(&sub_id) {
                            entry.1 = new_cap;
                        }
                    }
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
                if matches!(
                    err.into_inner().downcast_ref::<WsError>(),
                    Some(WsError::Capacity(CapacityError::MessageTooLong { .. }))
                ) {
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
        last_received = Instant::now();
        let message = match &msg {
            Message::Text(text) if codec == Codec::Json => ClientMessage::Json(text),
            Message::Binary(bytes) if codec == Codec::Cbor => ClientMessage::Cbor(bytes),
            Message::Text(_) | Message::Binary(_) => {
                break ReadEnd::protocol_error(ProtocolError::BadFrame)
            }
            Message::Close(_) => break ReadEnd::PeerClose,
            Message::Ping(_) | Message::Pong(_) => continue,
        };

        let frame = match message.parse(principals.is_some()) {
            Ok(f) => f,
            Err(err) => break ReadEnd::protocol_error(err),
        };

        // Rate-limit gate: a throttled frame is dropped (not processed),
        // the client gets a keep-open `rate_limited` error, and the
        // connection survives.
        if let Some(bucket) = rate_limiter.as_mut() {
            if !bucket.try_take(std::time::Instant::now()) {
                let _ = control_tx.try_send(
                    ProtocolError::RateLimited {
                        id: client_frame_id(&frame),
                    }
                    .to_outbound(),
                );
                state.metrics().frames_rate_limited.inc();
                continue;
            }
        }

        match frame {
            ClientFrame::Auth { token } => {
                if principals.is_some() {
                    continue;
                }
                // Issuer XOR handshake — exactly one verifier is set.
                let auth_result = match (state.handshake_verifier(), state.oidc_verifier()) {
                    (Some(v), _) => v.validate(&token),
                    (_, Some(o)) => o.validate(&token, &state.jwks()),
                    (None, None) => Err(AuthError::Invalid("no token validator configured".into())),
                };
                match auth_result {
                    Ok(claims) => {
                        tracing::debug!(conn_id, sub = %claims.sub, "authenticated");
                        auth_sub = Some(claims.sub);
                        principals = Some(claims.principals);
                    }
                    Err(AuthError::Expired) => {
                        break ReadEnd::protocol_error(ProtocolError::ExpiredToken);
                    }
                    Err(AuthError::Invalid(_)) => {
                        break ReadEnd::protocol_error(ProtocolError::Unauthenticated { id: None });
                    }
                }
            }
            ClientFrame::Subscribe { id, stream, key } => {
                let p = principals
                    .as_ref()
                    .expect("subscribe requires authentication");
                let Some(audience) = state
                    .manifest()
                    .and_then(|m| m.stream(&stream).map(|s| s.subscribe.clone()))
                else {
                    let _ = control_tx.try_send(ProtocolError::UnknownStream { id }.to_outbound());
                    continue;
                };
                if !audience_admits(p, &audience) {
                    let _ = control_tx
                        .try_send(ProtocolError::UnauthorizedSubscribe { id }.to_outbound());
                    continue;
                }
                if subs.len() >= cfg.max_subscriptions || subs.contains_key(&id) {
                    prune_retired_subscriptions(state, conn_id, receivers, subs);
                }
                if subs.contains_key(&id) {
                    let _ = control_tx
                        .try_send(ProtocolError::DuplicateSubscriptionId { id }.to_outbound());
                    continue;
                }
                if subs.len() >= cfg.max_subscriptions {
                    let reply =
                        ProtocolError::RateLimited { id: Some(id) }.to_outbound_with_message(
                            format!("subscription limit of {} exceeded", cfg.max_subscriptions),
                        );
                    let _ = control_tx.try_send(reply);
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
                let (sub_tx, sub_rx) = outbound_channel(cap);
                state.register_sub_sender(conn_id, &id, sub_tx, cap);
                receivers.insert(id.clone(), sub_rx);
                state
                    .registry()
                    .subscribe(&stream, conn_id, id.clone(), key.clone());
                state.metrics().subscriptions_active.inc();
                subs.insert(id, (stream, cap));
            }
            ClientFrame::Unsubscribe { id } => {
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
            ClientFrame::Publish {
                id,
                stream,
                key,
                payload,
            } => {
                let p = principals
                    .as_ref()
                    .expect("publish requires authentication");
                let Some(stream_cfg) = state.manifest().and_then(|m| m.stream(&stream).cloned())
                else {
                    let _ = control_tx.try_send(ProtocolError::UnknownStream { id }.to_outbound());
                    continue;
                };
                if !audience_admits(p, &stream_cfg.publish) {
                    let _ = control_tx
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
                        let _ = control_tx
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
                    let source = match auth_sub.as_deref() {
                        Some(s) if !s.is_empty() => format!("sub:{s}"),
                        _ if cfg.ws_publish_require_sub => {
                            let _ = control_tx
                                .try_send(ProtocolError::UnauthorizedPublish { id }.to_outbound());
                            continue;
                        }
                        _ => format!("conn:{conn_id}"),
                    };
                    if !limiter.try_take(&source, std::time::Instant::now()) {
                        state.metrics().ws_publish_rate_limited.inc();
                        let _ = control_tx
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
        }
    }
}
