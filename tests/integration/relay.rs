use std::net::SocketAddr;
use std::time::Duration;

use futures_util::StreamExt;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use wss_mux::envelope::{ClientFrame, ServerFrame};
use wss_mux::manifest::Manifest;
use wss_mux::peers::{PeerUrl, Scheme};
use wss_mux::server::relay::{refresh_peer_interests, InterestRequest, InterestSnapshot};
use wss_mux::server::AppState;

use crate::common::{
    connect_ws, poll_metrics_for, poll_until, recv_event, sample_manifest, send_frame, sign_token,
    spawn_server, test_config, test_state, test_state_with_manifest, Ws, PEER_INTEREST_TOKEN,
    PUSH_TOKEN,
};

/// A loopback `PeerUrl` pointing at a spawned test server.
fn peer(addr: SocketAddr) -> PeerUrl {
    PeerUrl {
        scheme: Scheme::Http,
        host: addr.ip().to_string(),
        port: addr.port(),
    }
}

/// Asserts no further event/data frame arrives within `dur` (ping/pong
/// ignored). Used to prove the one-hop guard — a relayed event must not
/// bounce back as a duplicate.
async fn assert_no_more_events(ws: &mut Ws, dur: Duration) {
    match tokio::time::timeout(dur, async {
        loop {
            match ws.next().await {
                Some(Ok(WsMessage::Ping(_))) | Some(Ok(WsMessage::Pong(_))) => continue,
                other => return other,
            }
        }
    })
    .await
    {
        Err(_) => {} // timed out with nothing — correct
        Ok(other) => panic!("expected no further events, got {other:?}"),
    }
}

/// A port with nothing listening: bind then drop, so connections are
/// refused fast (best-effort relay failure path, no timeout wait).
async fn dead_peer() -> PeerUrl {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    peer(addr)
}

/// CBOR-encode a `{"events":[...]}` batch the way a peer (or PR4's
/// producer-side relay) will: serialize canonical envelopes, no
/// envelope-path coupling.
fn cbor_batch(value: &serde_json::Value) -> Vec<u8> {
    let mut buf = Vec::new();
    ciborium::into_writer(value, &mut buf).expect("cbor encode");
    buf
}

fn selective_state() -> AppState {
    let state = test_state();
    state.set_manifest(
        Manifest::from_str(
            r#"
version: 1
streams:
  - stream: chat_messages
    subscribe: [role:member]
    selective_relay: true
"#,
            std::path::Path::new("test.yaml"),
        )
        .expect("selective manifest"),
    );
    state
}

#[tokio::test]
async fn relay_receive_delivers_to_local_subscribers() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state.clone()).await;

    let mut client = connect_ws(addr).await;
    send_frame(
        &mut client,
        &ClientFrame::Auth {
            token: sign_token(&["role:member"]),
        },
    )
    .await;
    send_frame(
        &mut client,
        &ClientFrame::Subscribe {
            id: "s1".into(),
            stream: "chat_messages".into(),
            key: Some("room-42".into()),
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

    let body = cbor_batch(&serde_json::json!({
        "events": [
            {"stream": "chat_messages", "key": "room-42",
             "payload": {"from": "peer", "text": "relayed"}}
        ]
    }));
    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr}/internal/relay"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .header("Content-Type", "application/cbor")
        .body(body)
        .send()
        .await
        .expect("relay post");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    match recv_event(&mut client).await {
        ServerFrame::Event {
            stream,
            key,
            payload,
            ..
        } => {
            assert_eq!(stream, "chat_messages");
            assert_eq!(key.as_deref(), Some("room-42"));
            assert_eq!(
                payload,
                serde_json::json!({"from": "peer", "text": "relayed"})
            );
        }
        other => panic!("expected event frame, got {other:?}"),
    }
}

#[tokio::test]
async fn relay_receive_requires_push_token() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let body = cbor_batch(&serde_json::json!({"events": []}));
    let http = reqwest::Client::new();

    let missing = http
        .post(format!("http://{addr}/internal/relay"))
        .body(body.clone())
        .send()
        .await
        .expect("post");
    assert_eq!(missing.status(), reqwest::StatusCode::UNAUTHORIZED);

    let wrong = http
        .post(format!("http://{addr}/internal/relay"))
        .header("Authorization", "Bearer not-the-token")
        .body(body)
        .send()
        .await
        .expect("post");
    assert_eq!(wrong.status(), reqwest::StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn relay_receive_rejects_invalid_cbor() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr}/internal/relay"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .body(vec![0xff, 0x00, 0x13, 0x37])
        .send()
        .await
        .expect("post");
    assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn relay_receive_unknown_stream_is_404_all_or_nothing() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let body = cbor_batch(&serde_json::json!({
        "events": [
            {"stream": "chat_messages", "payload": {}},
            {"stream": "no_such_stream", "payload": {}}
        ]
    }));
    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr}/internal/relay"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .body(body)
        .send()
        .await
        .expect("post");
    assert_eq!(resp.status(), reqwest::StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn relay_receive_without_manifest_returns_503() {
    let state = test_state(); // server up, manifest never set
    let addr = spawn_server(state).await;
    let body = cbor_batch(&serde_json::json!({
        "events": [{"stream": "chat_messages", "payload": {}}]
    }));
    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr}/internal/relay"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .body(body)
        .send()
        .await
        .expect("post");
    assert_eq!(resp.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn interest_endpoint_requires_auth_and_advertises_aggregate_keys() {
    let state = selective_state();
    let addr = spawn_server(state.clone()).await;
    let client = subscribe(addr).await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state.registry().binding_count("chat_messages") == 1
        })
        .await,
        "subscription did not register"
    );

    let mut body = Vec::new();
    ciborium::into_writer(
        &InterestRequest {
            streams: vec!["chat_messages".into()],
        },
        &mut body,
    )
    .expect("encode interest request");
    let http = reqwest::Client::new();
    let unauthorized = http
        .post(format!("http://{addr}/internal/interest"))
        .body(body.clone())
        .send()
        .await
        .expect("interest request");
    assert_eq!(unauthorized.status(), reqwest::StatusCode::UNAUTHORIZED);

    let producer_token = http
        .post(format!("http://{addr}/internal/interest"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .body(body.clone())
        .send()
        .await
        .expect("interest request with producer token");
    assert_eq!(producer_token.status(), reqwest::StatusCode::UNAUTHORIZED);

    let response = http
        .post(format!("http://{addr}/internal/interest"))
        .header("Authorization", format!("Bearer {PEER_INTEREST_TOKEN}"))
        .header("Content-Type", "application/cbor")
        .body(body)
        .send()
        .await
        .expect("interest request");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("Content-Type")
            .and_then(|value| value.to_str().ok()),
        Some("application/cbor")
    );
    let bytes = response.bytes().await.expect("interest body");
    let snapshot: InterestSnapshot =
        ciborium::from_reader(bytes.as_ref()).expect("decode interest response");
    assert_eq!(snapshot.streams.len(), 1);
    assert_eq!(snapshot.streams[0].stream, "chat_messages");
    assert!(!snapshot.streams[0].all_keys);
    assert_eq!(snapshot.streams[0].keys, ["room-42"]);

    drop(client);
}

#[test]
fn producer_and_interest_credentials_must_be_distinct() {
    let mut config = test_config();
    config.peer_interest_auth_token = Some(config.push_auth_token.clone());
    assert!(
        AppState::try_new(config).is_err(),
        "accepted a shared producer and interest token"
    );
}

#[test]
fn padded_interest_credentials_are_rejected_at_startup() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_wss-mux"))
        .env_clear()
        .env("WSS_MUX_PUSH_AUTH_TOKEN", " shared ")
        .env("WSS_MUX_PEER_INTEREST_AUTH_TOKEN", " shared ")
        .env("WSS_MUX_HANDSHAKE_SIGNING_KEY", "test-key")
        .env("WSS_MUX_STREAMS_MANIFEST_PATH", "missing-test-manifest")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("must differ"),
        "expected credential validation before manifest loading"
    );

    let mut config = test_config();
    config.push_auth_token = " shared ".into();
    config.peer_interest_auth_token = Some("shared".into());
    assert!(AppState::try_new(config).is_err());
}

#[tokio::test]
async fn static_discovery_excludes_the_listener_and_preserves_other_ports() {
    use wss_mux::peers::{discover_with, parse_static_peers};

    let mut config = test_config().peers;
    config.static_peers = parse_static_peers(
        "http://127.0.0.1:8080,http://localhost:8080,https://localhost:8443,http://192.0.2.4:8080",
    )
    .unwrap();
    let peers = discover_with(&config, 8080, || None, |ip| ip.is_loopback().then_some(ip)).await;
    assert_eq!(peers, config.static_peers[2..]);
}

#[tokio::test]
async fn interest_refresh_skips_plaintext_peers() {
    let state = selective_state();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer = peer(listener.local_addr().unwrap());
    state.set_peers(vec![peer]);
    // The interest client must skip HTTP before it opens a connection.
    tokio::select! {
        biased;
        result = listener.accept() => panic!("interest refresh connected to an HTTP peer: {result:?}"),
        () = refresh_peer_interests(&state) => {}
    }
}

#[tokio::test]
async fn interest_response_discloses_keys_only_for_locally_selective_streams() {
    let state = selective_state();
    let mut manifest = (*state.manifest().unwrap()).clone();
    let mut broadcast = sample_manifest().streams.remove(0);
    broadcast.name = "broadcast".into();
    manifest.streams.push(broadcast);
    state.set_manifest(manifest);
    for stream in ["chat_messages", "broadcast"] {
        state
            .registry()
            .subscribe(stream, 1, "sub".into(), Some("room-42".into()));
    }
    let addr = spawn_server(state).await;
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/internal/interest"))
        .bearer_auth(PEER_INTEREST_TOKEN)
        .body(cbor_batch(
            &serde_json::json!({"streams": ["broadcast", "chat_messages", "unknown"]}),
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let bytes = response.bytes().await.unwrap();
    let snapshot: InterestSnapshot = ciborium::from_reader(bytes.as_ref()).unwrap();
    for name in ["broadcast", "unknown"] {
        let entry = snapshot
            .streams
            .iter()
            .find(|s| s.stream == name)
            .expect("explicit wildcard");
        assert!(
            entry.all_keys && entry.keys.is_empty(),
            "expected wildcard for {name}"
        );
    }
    let selected = snapshot
        .streams
        .iter()
        .find(|s| s.stream == "chat_messages")
        .unwrap();
    assert_eq!(selected.keys, ["room-42"]);
    assert!(!selected.all_keys);
}

// ---- Outbound relay (the keystone) ------------------------------

async fn subscribe(addr: SocketAddr) -> Ws {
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
            key: Some("room-42".into()),
        },
    )
    .await;
    ws
}

#[tokio::test]
async fn producer_push_relays_to_peer_instance() {
    let state_a = test_state_with_manifest();
    let state_b = test_state_with_manifest();
    let addr_a = spawn_server(state_a.clone()).await;
    let addr_b = spawn_server(state_b.clone()).await;

    // A relays to B; B has no peers (default).
    state_a.set_peers(vec![peer(addr_b)]);

    let mut client_b = subscribe(addr_b).await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state_b.registry().binding_count("chat_messages") >= 1
        })
        .await,
        "subscription on B did not register"
    );

    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr_a}/events"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .json(&serde_json::json!({
            "stream": "chat_messages", "key": "room-42",
            "payload": {"text": "via-relay"}
        }))
        .send()
        .await
        .expect("push to A");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    match recv_event(&mut client_b).await {
        ServerFrame::Event {
            stream, payload, ..
        } => {
            assert_eq!(stream, "chat_messages");
            assert_eq!(payload, serde_json::json!({"text": "via-relay"}));
        }
        other => panic!("expected relayed event on B, got {other:?}"),
    }

    assert!(
        poll_metrics_for(addr_a, "wss_mux_relay_sent_total 1", Duration::from_secs(2)).await,
        "A should have metered exactly one successful relay"
    );
}

#[tokio::test]
async fn selective_relay_skips_nonmatching_key_and_sends_matching_key() {
    let state_a = selective_state();
    let state_b = selective_state();
    let addr_a = spawn_server(state_a.clone()).await;
    let addr_b = spawn_server(state_b.clone()).await;
    let peer_b = peer(addr_b);
    state_a.set_peers(vec![peer_b.clone()]);

    let mut client_b = subscribe(addr_b).await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state_b.registry().binding_count("chat_messages") == 1
        })
        .await,
        "subscription on B did not register"
    );
    // Exercise the receiver behind its TLS termination point, then install
    // the returned advertisement with the same scope as the request.
    let request = serde_json::json!({"streams": ["chat_messages"]});
    let bytes = reqwest::Client::new()
        .post(format!("http://{addr_b}/internal/interest"))
        .bearer_auth(PEER_INTEREST_TOKEN)
        .body(cbor_batch(&request))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let snapshot = ciborium::from_reader(bytes.as_ref()).unwrap();
    state_a.set_peer_interest(&peer_b, Some(snapshot), &["chat_messages".into()]);

    let http = reqwest::Client::new();
    let skipped = http
        .post(format!("http://{addr_a}/events"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .json(&serde_json::json!({
            "stream": "chat_messages", "key": "room-other",
            "payload": {"n": 1}
        }))
        .send()
        .await
        .expect("nonmatching push");
    assert_eq!(skipped.status(), reqwest::StatusCode::NO_CONTENT);
    assert_no_more_events(&mut client_b, Duration::from_millis(250)).await;
    assert!(
        poll_metrics_for(
            addr_a,
            "wss_mux_relay_events_skipped_total 1",
            Duration::from_secs(2)
        )
        .await,
        "sender should meter the skipped peer delivery"
    );

    let sent = http
        .post(format!("http://{addr_a}/events"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .json(&serde_json::json!({
            "stream": "chat_messages", "key": "room-42",
            "payload": {"n": 2}
        }))
        .send()
        .await
        .expect("matching push");
    assert_eq!(sent.status(), reqwest::StatusCode::NO_CONTENT);
    match recv_event(&mut client_b).await {
        ServerFrame::Event { payload, .. } => assert_eq!(payload, serde_json::json!({"n": 2})),
        other => panic!("expected matching relayed event, got {other:?}"),
    }
}

#[tokio::test]
async fn selective_relay_without_interest_snapshot_fails_open() {
    let state_a = selective_state();
    let state_b = selective_state();
    let addr_a = spawn_server(state_a.clone()).await;
    let addr_b = spawn_server(state_b.clone()).await;
    state_a.set_peers(vec![peer(addr_b)]);

    let mut client_b = subscribe(addr_b).await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state_b.registry().binding_count("chat_messages") == 1
        })
        .await,
        "subscription on B did not register"
    );

    let response = reqwest::Client::new()
        .post(format!("http://{addr_a}/events"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .json(&serde_json::json!({
            "stream": "chat_messages", "key": "room-42", "payload": {"ok": true}
        }))
        .send()
        .await
        .expect("push");
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
    assert!(matches!(
        recv_event(&mut client_b).await,
        ServerFrame::Event { .. }
    ));
}

#[tokio::test]
async fn selective_relay_for_an_unqueried_stream_fails_open() {
    let state_a = selective_state();
    let state_b = selective_state();
    let addr_a = spawn_server(state_a.clone()).await;
    let addr_b = spawn_server(state_b.clone()).await;
    let peer_b = peer(addr_b);
    state_a.set_peers(vec![peer_b.clone()]);
    // A stale refresh from a manifest that did not yet select
    // `chat_messages` must not make its absent entry look unwanted.
    state_a.set_peer_interest(
        &peer_b,
        Some(InterestSnapshot::default()),
        &["another_stream".into()],
    );

    let mut client_b = subscribe(addr_b).await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state_b.registry().binding_count("chat_messages") == 1
        })
        .await,
        "subscription on B did not register"
    );

    let response = reqwest::Client::new()
        .post(format!("http://{addr_a}/events"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .json(&serde_json::json!({
            "stream": "chat_messages", "key": "room-42", "payload": {"ok": true}
        }))
        .send()
        .await
        .expect("push");
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
    assert!(matches!(
        recv_event(&mut client_b).await,
        ServerFrame::Event { .. }
    ));
}

#[tokio::test]
async fn nonselective_stream_ignores_known_empty_interest() {
    let state_a = test_state_with_manifest();
    let state_b = test_state_with_manifest();
    let mut manifest = sample_manifest();
    let mut selected = manifest.streams[0].clone();
    selected.name = "selected".into();
    selected.selective_relay = true;
    manifest.streams.push(selected);
    state_a.set_manifest(manifest.clone());
    state_b.set_manifest(manifest);
    let addr_a = spawn_server(state_a.clone()).await;
    let addr_b = spawn_server(state_b.clone()).await;
    let peer_b = peer(addr_b);
    state_a.set_peers(vec![peer_b.clone()]);
    state_a.set_peer_interest(
        &peer_b,
        Some(InterestSnapshot::default()),
        &["chat_messages".into(), "selected".into()],
    );

    let mut client_b = subscribe(addr_b).await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state_b.registry().binding_count("chat_messages") == 1
        })
        .await,
        "subscription on B did not register"
    );

    let response = reqwest::Client::new()
        .post(format!("http://{addr_a}/events/batch"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .json(&serde_json::json!({
            "events": [
                {"stream": "selected", "payload": {}},
                {"stream": "chat_messages", "key": "room-42", "payload": {"ok": true}}
            ]
        }))
        .send()
        .await
        .expect("push");
    assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);
    assert!(matches!(
        recv_event(&mut client_b).await,
        ServerFrame::Event { .. }
    ));
    assert_eq!(state_a.metrics().relay_events_skipped.get(), 1);
}

#[tokio::test]
async fn relay_receipt_is_not_re_relayed_one_hop_guard() {
    let state_a = test_state_with_manifest();
    let state_b = test_state_with_manifest();
    let addr_a = spawn_server(state_a.clone()).await;
    let addr_b = spawn_server(state_b.clone()).await;

    // Cross-pointed: if B re-relayed peer receipts, the event would loop
    // back to A (and forever). The one-hop guard must stop it.
    state_a.set_peers(vec![peer(addr_b)]);
    state_b.set_peers(vec![peer(addr_a)]);

    let mut client_a = subscribe(addr_a).await;
    let mut client_b = subscribe(addr_b).await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state_a.registry().binding_count("chat_messages") >= 1
                && state_b.registry().binding_count("chat_messages") >= 1
        })
        .await,
        "subscriptions did not register"
    );

    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr_a}/events"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .json(&serde_json::json!({
            "stream": "chat_messages", "key": "room-42",
            "payload": {"n": 1}
        }))
        .send()
        .await
        .expect("push to A");
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    // Each side gets exactly one copy: A locally, B via the single relay.
    for client in [&mut client_a, &mut client_b] {
        match recv_event(client).await {
            ServerFrame::Event { payload, .. } => {
                assert_eq!(payload, serde_json::json!({"n": 1}));
            }
            other => panic!("expected one event, got {other:?}"),
        }
    }
    // No bounce-back: B did not re-relay to A, A did not re-relay its
    // own /internal receipt, etc.
    assert_no_more_events(&mut client_a, Duration::from_millis(400)).await;
    assert_no_more_events(&mut client_b, Duration::from_millis(400)).await;
}

#[tokio::test]
async fn relay_failure_is_best_effort_and_metered() {
    let state_a = test_state_with_manifest();
    let addr_a = spawn_server(state_a.clone()).await;
    state_a.set_peers(vec![dead_peer().await]);

    let mut client_a = subscribe(addr_a).await;
    assert!(
        poll_until(Duration::from_secs(2), || {
            state_a.registry().binding_count("chat_messages") >= 1
        })
        .await,
        "subscription did not register"
    );

    let http = reqwest::Client::new();
    let resp = http
        .post(format!("http://{addr_a}/events"))
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .json(&serde_json::json!({
            "stream": "chat_messages", "key": "room-42",
            "payload": {"ok": true}
        }))
        .send()
        .await
        .expect("push to A");
    // Producer never sees backpressure from a dead peer.
    assert_eq!(resp.status(), reqwest::StatusCode::NO_CONTENT);

    // Local delivery is unaffected by the relay failure.
    match recv_event(&mut client_a).await {
        ServerFrame::Event { payload, .. } => {
            assert_eq!(payload, serde_json::json!({"ok": true}));
        }
        other => panic!("expected local event, got {other:?}"),
    }

    assert!(
        poll_metrics_for(addr_a, "wss_mux_relay_failed_total", Duration::from_secs(3)).await,
        "the failed relay should be metered"
    );
}
