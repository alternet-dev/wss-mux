use std::collections::HashSet;
use std::path::Path;
use std::time::Duration;

use axum::{routing::get, Router};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio_tungstenite::tungstenite::protocol::frame::{
    coding::{Data, OpCode},
    Frame, FrameHeader,
};
use tokio_tungstenite::tungstenite::Message;
use wss_mux::config::Config;
use wss_mux::dispatcher::{dispatch, EventOrigin};
use wss_mux::envelope::{ClientFrame, EventEnvelope, ServerFrame};
use wss_mux::manifest::Manifest;
use wss_mux::server::{build_app, AppState};

use crate::common::{
    connect_ws, connect_ws_cbor, poll_until, recv_close_code, recv_error_frame, recv_event,
    sample_manifest, send_frame, sign_token, spawn_server, test_config, Ws,
};

const WAIT: Duration = Duration::from_secs(2);
const STREAM: &str = "chat_messages";
const FRAME_LIMIT: usize = 4 * 1024;
const SUBSCRIPTION_LIMIT: usize = 256;

async fn spawn_embedded(state: AppState) -> std::net::SocketAddr {
    let app = Router::new()
        .route("/", get(|| async { "embedder" }))
        .merge(build_app(state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    addr
}

async fn start(cfg: Config) -> (AppState, std::net::SocketAddr) {
    let state = AppState::new(cfg);
    state.set_manifest(sample_manifest());
    let addr = spawn_server(state.clone()).await;
    (state, addr)
}

#[tokio::test]
async fn embedded_router_keeps_the_frame_limit() {
    let mut cfg = test_config();
    cfg.max_frame_bytes = FRAME_LIMIT;
    let state = AppState::new(cfg);
    let addr = spawn_embedded(state).await;

    let mut ws = connect_ws_cbor(addr).await;
    ws.send(Message::Binary(padded_auth(FRAME_LIMIT + 1, true)))
        .await
        .unwrap();
    assert_eq!(recv_close_code(&mut ws).await, 1009);
}

async fn auth(ws: &mut Ws) {
    send_frame(
        ws,
        &ClientFrame::Auth {
            token: sign_token(&["role:member"]),
        },
    )
    .await;
}

async fn subscribe(ws: &mut Ws, id: &str, stream: &str, key: Option<String>) {
    send_frame(
        ws,
        &ClientFrame::Subscribe {
            id: id.into(),
            stream: stream.into(),
            key,
        },
    )
    .await;
}

async fn assert_subscriptions(state: &AppState, count: i64) {
    assert!(poll_until(WAIT, || state.metrics().subscriptions_active.get() == count).await);
}

fn assert_limited(state: &AppState, limit: &str) {
    assert!(state.metrics().encode().contains(&format!(
        "wss_mux_connections_limited_total{{limit=\"{limit}\"}} 1"
    )));
}

fn padded_auth(len: usize, cbor: bool) -> Vec<u8> {
    let mut frame = json!({"type": "auth", "token": sign_token(&["role:member"]), "padding": ""});
    let encode = |frame: &serde_json::Value| {
        if cbor {
            let mut bytes = Vec::new();
            ciborium::into_writer(frame, &mut bytes).unwrap();
            bytes
        } else {
            serde_json::to_vec(frame).unwrap()
        }
    };
    // CBOR's text header grows by two bytes at this size.
    let extra = if cbor { 2 } else { 0 };
    frame["padding"] = json!("x".repeat(len - encode(&frame).len() - extra));
    let bytes = encode(&frame);
    assert_eq!(bytes.len(), len);
    bytes
}

async fn check_message_size(cbor: bool, fragmented: bool) {
    let mut cfg = test_config();
    cfg.max_frame_bytes = FRAME_LIMIT;
    let (state, addr) = start(cfg).await;
    for len in [FRAME_LIMIT, FRAME_LIMIT + 1] {
        let mut ws = if cbor {
            connect_ws_cbor(addr).await
        } else {
            connect_ws(addr).await
        };
        if fragmented {
            let bytes = padded_auth(len, cbor);
            let (first, last) = bytes.split_at(len / 2);
            let kind = if cbor { Data::Binary } else { Data::Text };
            ws.send(Message::Frame(Frame::message(
                first.to_vec(),
                OpCode::Data(kind),
                false,
            )))
            .await
            .unwrap();
            ws.send(Message::Frame(Frame::message(
                last.to_vec(),
                OpCode::Data(Data::Continue),
                true,
            )))
            .await
            .unwrap();
        } else if len == FRAME_LIMIT {
            let bytes = padded_auth(len, cbor);
            let message = if cbor {
                Message::Binary(bytes)
            } else {
                Message::Text(String::from_utf8(bytes).unwrap())
            };
            ws.send(message).await.unwrap();
        } else {
            // A frame limit must reject the declared size before reading the body.
            let header = FrameHeader {
                is_final: true,
                opcode: OpCode::Data(if cbor { Data::Binary } else { Data::Text }),
                mask: Some([0; 4]),
                ..FrameHeader::default()
            };
            let mut wire = Vec::new();
            header.format(len as u64, &mut wire).unwrap();
            ws.get_mut().write_all(&wire).await.unwrap();
        }
        if len == FRAME_LIMIT {
            let sub = ClientFrame::Subscribe {
                id: "at-limit".into(),
                stream: STREAM.into(),
                key: None,
            };
            if cbor {
                crate::common::send_frame_cbor(&mut ws, &sub).await;
            } else {
                send_frame(&mut ws, &sub).await;
            }
            assert_subscriptions(&state, 1).await;
            ws.close(None).await.unwrap();
            assert_subscriptions(&state, 0).await;
        } else {
            assert_eq!(recv_close_code(&mut ws).await, 1009);
            assert_limited(&state, "max_frame_bytes");
        }
    }
}

#[tokio::test]
async fn json_frame_and_message_size_limit() {
    check_message_size(false, false).await;
    check_message_size(false, true).await;
}

#[tokio::test]
async fn cbor_frame_and_message_size_limit() {
    check_message_size(true, false).await;
    check_message_size(true, true).await;
}

#[tokio::test]
async fn every_non_auth_frame_closes_before_rate_limiting() {
    for burst in [0, 1] {
        let mut cfg = test_config();
        cfg.inbound_rate_per_sec = 1;
        cfg.inbound_burst = burst;
        let (_, addr) = start(cfg).await;
        for body in [
            json!({"type": "subscribe", "id": "s", "stream": STREAM}),
            json!({"type": "unsubscribe", "id": "u"}),
            json!({"type": "publish", "id": "p", "stream": STREAM, "payload": null}),
            json!({"type": "unrecognized"}),
        ] {
            let mut ws = connect_ws(addr).await;
            ws.send(Message::Text(body.to_string())).await.unwrap();
            assert_eq!(
                recv_error_frame(&mut ws).await,
                (
                    "unauthenticated".into(),
                    body["id"].as_str().map(String::from)
                )
            );
            assert_eq!(recv_close_code(&mut ws).await, 4401);
        }
    }
}

#[tokio::test]
async fn sign_in_deadline_applies_until_auth_succeeds() {
    let mut cfg = test_config();
    cfg.auth_timeout = Duration::from_millis(500);
    let (state, addr) = start(cfg).await;
    let mut signed = connect_ws(addr).await;
    auth(&mut signed).await;
    subscribe(&mut signed, "ok", STREAM, None).await;
    assert_subscriptions(&state, 1).await;

    // Start the unsigned connection after the signed one has an active
    // subscription, so its close also puts the signed one past its deadline.
    let mut unsigned = connect_ws(addr).await;
    assert_eq!(
        recv_error_frame(&mut unsigned).await,
        ("unauthenticated".into(), None)
    );
    assert_eq!(recv_close_code(&mut unsigned).await, 4401);
    assert_limited(&state, "auth_timeout");
    subscribe(&mut signed, "still-open", STREAM, None).await;
    assert_subscriptions(&state, 2).await;
}

#[tokio::test]
async fn pong_keeps_an_idle_connection_open() {
    let mut cfg = test_config();
    cfg.ping_interval = Duration::from_millis(500);
    let (state, addr) = start(cfg).await;
    let mut alive = connect_ws(addr).await;
    let mut silent = connect_ws(addr).await;
    auth(&mut alive).await;
    auth(&mut silent).await;
    subscribe(&mut alive, "alive", STREAM, None).await;
    subscribe(&mut silent, "silent", STREAM, None).await;
    assert_subscriptions(&state, 2).await;

    for _ in 0..3 {
        let message = tokio::time::timeout(WAIT, alive.next())
            .await
            .expect("expected a Ping");
        assert!(matches!(message, Some(Ok(Message::Ping(_)))), "{message:?}");
        alive.flush().await.expect("flush automatic Pong");
    }
    assert_subscriptions(&state, 1).await;
    assert_eq!(state.metrics().connections_active.get(), 1);
    assert_limited(&state, "ping_timeout");
    subscribe(&mut alive, "still-open", STREAM, None).await;
    assert_subscriptions(&state, 2).await;
}

#[tokio::test]
async fn client_pings_receive_matching_pongs_without_server_pings() {
    let mut cfg = test_config();
    cfg.ping_interval = Duration::ZERO;
    let (state, addr) = start(cfg).await;
    let mut ws = connect_ws(addr).await;
    auth(&mut ws).await;
    let payloads = [b"first".to_vec(), b"second".to_vec()];
    for payload in &payloads {
        ws.feed(Message::Ping(payload.clone())).await.unwrap();
    }
    ws.flush().await.unwrap();

    for payload in payloads {
        let reply = tokio::time::timeout(WAIT, ws.next())
            .await
            .expect("expected matching Pong")
            .unwrap()
            .unwrap();
        assert_eq!(reply, Message::Pong(payload));
    }
    subscribe(&mut ws, "still-open", STREAM, None).await;
    assert_subscriptions(&state, 1).await;
}

#[tokio::test]
async fn subscription_limit_preserves_existing_subscriptions_and_unsubscribe_frees_a_slot() {
    let (state, addr) = start(test_config()).await;
    let mut ws = connect_ws(addr).await;
    auth(&mut ws).await;
    for i in 0..SUBSCRIPTION_LIMIT {
        subscribe(&mut ws, &i.to_string(), STREAM, Some(i.to_string())).await;
    }
    assert_subscriptions(&state, SUBSCRIPTION_LIMIT as i64).await;
    subscribe(&mut ws, "extra", STREAM, None).await;
    let ServerFrame::Error { code, id, message } = recv_event(&mut ws).await else {
        panic!("expected subscription limit error");
    };
    assert_eq!(code, "rate_limited");
    assert_eq!(id.as_deref(), Some("extra"));
    assert!(message.contains("subscription limit"));
    let stats = dispatch(
        &state,
        EventEnvelope {
            stream: STREAM.into(),
            key: Some("0".into()),
            payload: json!("event"),
        },
        EventOrigin::Producer,
    );
    assert_eq!(stats.delivered, 1);
    assert!(matches!(recv_event(&mut ws).await, ServerFrame::Event { id, .. } if id == "0"));

    send_frame(&mut ws, &ClientFrame::Unsubscribe { id: "0".into() }).await;
    subscribe(&mut ws, "extra", STREAM, Some("replacement".into())).await;
    assert!(
        poll_until(WAIT, || state
            .registry()
            .matches(STREAM, Some("replacement"))
            .len()
            == 1)
        .await
    );
    assert_subscriptions(&state, SUBSCRIPTION_LIMIT as i64).await;
}

#[tokio::test]
async fn overflowed_subscription_frees_a_slot() {
    let mut cfg = test_config();
    cfg.max_subscriptions = 1;
    cfg.queue_depth = 1;
    let (state, addr) = start(cfg).await;
    let mut ws = connect_ws(addr).await;
    auth(&mut ws).await;
    subscribe(&mut ws, "old", STREAM, None).await;
    assert_subscriptions(&state, 1).await;
    for _ in 0..2 {
        dispatch(
            &state,
            EventEnvelope {
                stream: STREAM.into(),
                key: None,
                payload: json!(null),
            },
            EventOrigin::Producer,
        );
    }
    assert_eq!(
        recv_error_frame(&mut ws).await,
        ("overflow".into(), Some("old".into()))
    );
    assert_eq!(state.metrics().subscriptions_active.get(), 0);
    subscribe(&mut ws, "new", STREAM, Some("replacement".into())).await;
    assert!(
        poll_until(WAIT, || !state
            .registry()
            .matches(STREAM, Some("replacement"))
            .is_empty())
        .await
    );
    assert_subscriptions(&state, 1).await;
}

async fn subscribed_nonreader(cfg: Config) -> (AppState, Ws) {
    let (state, addr) = start(cfg).await;
    let mut ws = connect_ws(addr).await;
    auth(&mut ws).await;
    subscribe(&mut ws, "s", STREAM, None).await;
    assert_subscriptions(&state, 1).await;
    (state, ws)
}

async fn assert_nonreader_torn_down(state: &AppState, limit: &str) {
    assert!(poll_until(WAIT, || state.metrics().connections_active.get() == 0).await);
    assert_subscriptions(state, 0).await;
    assert_eq!(state.registry().binding_count(STREAM), 0);
    assert_limited(state, limit);
}

#[tokio::test]
async fn stalled_write_releases_both_socket_halves_and_gauges() {
    let mut cfg = test_config();
    cfg.write_timeout = Duration::from_millis(500);
    cfg.ping_interval = Duration::ZERO;
    let (state, mut ws) = subscribed_nonreader(cfg).await;
    let payload = json!("x".repeat(1024 * 1024));
    for _ in 0..32 {
        let stats = dispatch(
            &state,
            EventEnvelope {
                stream: STREAM.into(),
                key: None,
                payload: payload.clone(),
            },
            EventOrigin::Producer,
        );
        assert_eq!(stats.delivered, 1);
    }
    assert_nonreader_torn_down(&state, "write_timeout").await;

    // Drain the transport through EOF to confirm the server released the socket.
    tokio::time::timeout(WAIT, tokio::io::copy(ws.get_mut(), &mut tokio::io::sink()))
        .await
        .expect("server still owns the socket")
        .expect("expected transport EOF");
}

#[tokio::test]
async fn overflow_replies_can_use_shared_queue_capacity() {
    const OVERFLOWING_SUBSCRIPTIONS: usize = 65;
    let mut cfg = test_config();
    cfg.write_timeout = Duration::ZERO;
    cfg.queue_depth = 1;
    let (state, addr) = start(cfg).await;
    let mut ws = connect_ws(addr).await;
    auth(&mut ws).await;
    for n in 0..OVERFLOWING_SUBSCRIPTIONS {
        subscribe(&mut ws, &n.to_string(), STREAM, Some("busy".into())).await;
    }
    subscribe(&mut ws, "other", STREAM, Some("other".into())).await;
    assert_subscriptions(&state, OVERFLOWING_SUBSCRIPTIONS as i64 + 1).await;

    // Dispatch both events on the current-thread runtime before the writer can
    // drain. Each matching subscription generates one ordinary overflow reply.
    let event = EventEnvelope {
        stream: STREAM.into(),
        key: Some("busy".into()),
        payload: json!(null),
    };
    let queued = dispatch(&state, event.clone(), EventOrigin::Producer);
    assert_eq!(queued.delivered, OVERFLOWING_SUBSCRIPTIONS);
    let overflowed = dispatch(&state, event, EventOrigin::Producer);
    assert_eq!(overflowed.dropped_full, OVERFLOWING_SUBSCRIPTIONS);
    assert_eq!(state.metrics().subscriptions_active.get(), 1);

    let mut ids = HashSet::new();
    for _ in 0..OVERFLOWING_SUBSCRIPTIONS {
        let (code, id) = recv_error_frame(&mut ws).await;
        assert_eq!(code, "overflow");
        assert!(ids.insert(id.unwrap()));
    }
    assert_eq!(state.metrics().connections_active.get(), 1);
    let healthy = dispatch(
        &state,
        EventEnvelope {
            stream: STREAM.into(),
            key: Some("other".into()),
            payload: json!(null),
        },
        EventOrigin::Producer,
    );
    assert_eq!(healthy.delivered, 1);
    assert!(matches!(recv_event(&mut ws).await, ServerFrame::Event { id, .. } if id == "other"));
}

#[tokio::test]
async fn fragmented_message_counts_as_inbound_activity() {
    let mut cfg = test_config();
    cfg.ping_interval = Duration::from_millis(200);
    let (state, addr) = start(cfg).await;
    assert_fragmented_activity(&state, addr).await;
}

#[tokio::test]
async fn embedded_router_counts_fragmented_message_as_inbound_activity() {
    let mut cfg = test_config();
    cfg.ping_interval = Duration::from_millis(200);
    let state = AppState::new(cfg);
    state.set_manifest(sample_manifest());
    let addr = spawn_embedded(state.clone()).await;
    assert_fragmented_activity(&state, addr).await;
}

async fn assert_fragmented_activity(state: &AppState, addr: std::net::SocketAddr) {
    let mut ws = connect_ws(addr).await;
    auth(&mut ws).await;
    let subscribe = serde_json::to_vec(&ClientFrame::Subscribe {
        id: "fragmented".into(),
        stream: STREAM.into(),
        key: None,
    })
    .unwrap();
    for (i, chunk) in subscribe.chunks(10).enumerate() {
        let kind = if i == 0 { Data::Text } else { Data::Continue };
        let final_fragment = (i + 1) * 10 >= subscribe.len();
        ws.send(Message::Frame(Frame::message(
            chunk.to_vec(),
            OpCode::Data(kind),
            final_fragment,
        )))
        .await
        .unwrap();
        if !final_fragment {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    assert_subscriptions(state, 1).await;
}

#[tokio::test]
async fn manifest_reload_revokes_every_subscription_and_keeps_the_connection_open() {
    let (state, addr) = start(test_config()).await;
    let mut ws = connect_ws(addr).await;
    auth(&mut ws).await;
    for i in 0..SUBSCRIPTION_LIMIT {
        subscribe(&mut ws, &i.to_string(), STREAM, None).await;
    }
    assert_subscriptions(&state, SUBSCRIPTION_LIMIT as i64).await;

    state.set_manifest(
        Manifest::from_str(
            "version: 1\nstreams:\n  - stream: other\n    subscribe: [role:member]\n",
            Path::new("test.yaml"),
        )
        .unwrap(),
    );

    let mut revoked = HashSet::new();
    for _ in 0..SUBSCRIPTION_LIMIT {
        let (code, id) = recv_error_frame(&mut ws).await;
        assert_eq!(code, "unknown_stream");
        assert!(revoked.insert(id.unwrap()));
    }
    assert_subscriptions(&state, 0).await;
    subscribe(&mut ws, "still-open", "other", None).await;
    assert_subscriptions(&state, 1).await;
}
