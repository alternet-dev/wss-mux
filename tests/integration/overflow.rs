use std::time::Duration;

use wss_mux::envelope::{ClientFrame, ServerFrame};
use wss_mux::manifest::Manifest;
use wss_mux::server::AppState;

use crate::common::{
    connect_ws, poll_until, recv_error_frame, recv_event, sample_manifest, send_frame, sign_token,
    spawn_server, test_config, PUSH_TOKEN,
};

/// v0.4 per-subscription model: a subscriber that keeps up receives far
/// more than `queue_depth` events on a single subscription.
///
/// This only holds if the writer releases each subscription's in-flight
/// slot after writing the frame. Without release, the dispatcher's
/// per-subscription reservation count grows monotonically and the
/// subscription "overflows" after just `queue_depth` cumulative events —
/// even though the client is draining every one.
#[tokio::test]
async fn steady_consumer_receives_far_more_than_queue_depth() {
    let mut cfg = test_config();
    cfg.queue_depth = 4; // small cap so a missing release trips fast
    let state = AppState::new(cfg);
    state.set_manifest(sample_manifest());
    let addr = spawn_server(state.clone()).await;

    let mut ws = connect_ws(addr).await;
    send_frame(
        &mut ws,
        &ClientFrame::Auth {
            token: sign_token(&["role:member"]),
        },
    )
    .await;
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "s1".into(),
            stream: "chat_messages".into(),
            key: None,
        },
    )
    .await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state.registry().binding_count("chat_messages") >= 1
        })
        .await,
        "subscription did not register"
    );

    let http = reqwest::Client::new();
    let total = 20; // 5x the cap
    for i in 0..total {
        let resp = http
            .post(format!("http://{addr}/events"))
            .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
            .json(&serde_json::json!({
                "stream": "chat_messages",
                "payload": {"i": i}
            }))
            .send()
            .await
            .expect("push");
        assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

        let frame = recv_event(&mut ws).await;
        let ServerFrame::Event { id, payload, .. } = frame else {
            panic!(
                "event {i}: expected an Event frame, got {frame:?} — \
                 a steady consumer must never overflow"
            );
        };
        assert_eq!(id, "s1");
        assert_eq!(payload["i"], i);
    }

    // Subscription still alive, connection still open.
    assert_eq!(state.registry().binding_count("chat_messages"), 1);
}

/// Global `WSS_MUX_QUEUE_DEPTH=0` ⇒ the per-connection channel is
/// unbounded: a burst far larger than any bounded default is buffered
/// and fully delivered with no overflow, even though the client does
/// not read until the whole burst has been pushed.
///
/// Deterministic: an unbounded channel never drops, so every pushed
/// event is still there when the client finally drains.
#[tokio::test]
async fn global_queue_depth_zero_is_unbounded_no_drops() {
    let mut cfg = test_config();
    cfg.queue_depth = 0; // explicit "unlimited"
    let state = AppState::new(cfg);
    state.set_manifest(sample_manifest());
    let addr = spawn_server(state.clone()).await;

    let mut ws = connect_ws(addr).await;
    send_frame(
        &mut ws,
        &ClientFrame::Auth {
            token: sign_token(&["role:member"]),
        },
    )
    .await;
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "s1".into(),
            stream: "chat_messages".into(),
            key: None,
        },
    )
    .await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state.registry().binding_count("chat_messages") >= 1
        })
        .await,
        "subscription did not register"
    );

    // Push a big burst WITHOUT reading any of it yet.
    let http = reqwest::Client::new();
    let total = 200;
    for i in 0..total {
        let resp = http
            .post(format!("http://{addr}/events"))
            .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
            .json(&serde_json::json!({
                "stream": "chat_messages",
                "payload": {"i": i}
            }))
            .send()
            .await
            .expect("push");
        assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);
    }

    // Now drain: every event is present, in order, none dropped.
    for i in 0..total {
        let frame = recv_event(&mut ws).await;
        let ServerFrame::Event { id, payload, .. } = frame else {
            panic!(
                "event {i}: expected an Event frame, got {frame:?} — \
                 an unbounded connection must never overflow"
            );
        };
        assert_eq!(id, "s1");
        assert_eq!(payload["i"], i);
    }
    assert_eq!(state.registry().binding_count("chat_messages"), 1);
}

fn manifest_with_depth(depth: &str) -> Manifest {
    Manifest::from_str(
        &format!(
            "version: 1\nstreams:\n  - stream: chat_messages\n    \
             subscribe: [role:member]\n    queue_depth: {depth}\n"
        ),
        std::path::Path::new("t.yaml"),
    )
    .expect("valid manifest")
}

/// (c) + hot-reload caps: a SIGHUP `queue_depth` change must resize an
/// *existing* subscription's channel, not just future ones. Start at a
/// tiny cap, hot-reload to unlimited, and prove a burst that would have
/// overflowed the old cap is now fully delivered.
#[tokio::test]
async fn sighup_queue_depth_change_resizes_an_existing_subscription() {
    let mut cfg = test_config();
    cfg.queue_depth = 8;
    let state = AppState::new(cfg);
    state.set_manifest(manifest_with_depth("2"));
    let addr = spawn_server(state.clone()).await;

    let mut ws = connect_ws(addr).await;
    send_frame(
        &mut ws,
        &ClientFrame::Auth {
            token: sign_token(&["role:member"]),
        },
    )
    .await;
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "s1".into(),
            stream: "chat_messages".into(),
            key: None,
        },
    )
    .await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state.registry().binding_count("chat_messages") >= 1
        })
        .await
    );
    let (initial, depth) = state.sub_sender(1, "s1").expect("live subscription sender");
    assert_eq!(depth, 2);
    assert_eq!(initial.capacity(), Some(2));
    // A reply to a subsequent request confirms the reader processed
    // the manifest change before processing another client frame.
    state.set_manifest(manifest_with_depth("0"));
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "barrier".into(),
            stream: "missing".into(),
            key: None,
        },
    )
    .await;
    assert_eq!(
        recv_error_frame(&mut ws).await,
        ("unknown_stream".into(), Some("barrier".into()))
    );
    let (resized, depth) = state
        .sub_sender(1, "s1")
        .expect("resized subscription sender");
    assert_eq!(depth, 0);
    assert_eq!(resized.capacity(), None);
    assert!(matches!(
        initial.try_send(wss_mux::connection::Outbound::normal_close()),
        Err(wss_mux::connection::SendError::Closed)
    ));

    // Dispatch in one burst before the writer can drain the queue.
    for i in 0..50 {
        let stats = wss_mux::dispatcher::dispatch(
            &state,
            wss_mux::envelope::EventEnvelope {
                stream: "chat_messages".into(),
                key: None,
                payload: serde_json::json!({"i": i}),
            },
            wss_mux::dispatcher::EventOrigin::Producer,
        );
        assert_eq!(stats.delivered, 1);
    }
    for i in 0..50 {
        let frame = recv_event(&mut ws).await;
        let ServerFrame::Event { id, payload, .. } = frame else {
            panic!("event {i}: expected an Event frame, got {frame:?}");
        };
        assert_eq!(id, "s1");
        assert_eq!(payload["i"], i);
    }
    assert_eq!(state.registry().binding_count("chat_messages"), 1);
}
