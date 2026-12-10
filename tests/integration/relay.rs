use std::net::SocketAddr;
use std::time::Duration;

use futures_util::StreamExt;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use wss_mux::config::Config;
use wss_mux::connection::OutboundRx;
use wss_mux::envelope::{ClientFrame, ServerFrame};
use wss_mux::manifest::Manifest;
use wss_mux::peers::{PeerUrl, Scheme};
use wss_mux::registry::Binding;
use wss_mux::server::relay::{refresh_peer_interests, spawn_peer_refresher};
use wss_mux::server::{build_server, serve, AppState};

use crate::common::{
    connect_ws, poll_metrics_for, poll_until, recv_event, sample_manifest, send_frame, sign_token,
    spawn_server, spawn_server_on, test_config, test_state, test_state_with_manifest, Ws,
    PUSH_TOKEN, SIGNING_KEY,
};

const PEER_INTEREST_TOKEN: &str = "test-peer-interest-token";

fn add_interest_subscription(state: &AppState, stream: &str, key: Option<String>) -> OutboundRx {
    state
        .subscribe(
            stream,
            Binding {
                conn_id: state.next_conn_id(),
                sub_id: "sub".into(),
                key,
            },
            1,
        )
        .unwrap()
}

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

fn selective_manifest() -> Manifest {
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
    .expect("selective manifest")
}

fn interest_config() -> Config {
    let mut config = test_config();
    config.peer_interest_auth_token = Some(PEER_INTEREST_TOKEN.into());
    config
}

fn selective_state() -> AppState {
    let state = AppState::new(interest_config());
    state.set_manifest(selective_manifest());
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
async fn default_startup_leaves_peer_interest_disabled() {
    let state = test_state();
    state.set_manifest(selective_manifest());
    let addr = spawn_server(state).await;
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/internal/interest"))
        .header("X-Forwarded-Proto", "https")
        .bearer_auth(PEER_INTEREST_TOKEN)
        .body(cbor_batch(
            &serde_json::json!({"streams": ["chat_messages"]}),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.text().await.unwrap(),
        "peer interest authentication is not configured"
    );
}

#[tokio::test]
async fn interest_requires_a_loopback_backend_and_https_proxy() {
    let state = selective_state();
    let _subscription = add_interest_subscription(&state, "chat_messages", Some("room-42".into()));
    let http = reqwest::Client::new();
    let body = cbor_batch(&serde_json::json!({"streams": ["chat_messages"]}));
    for (bind, forwarded_schemes) in [
        ("127.0.0.1:0", vec![]),
        ("127.0.0.1:0", vec!["http"]),
        ("127.0.0.1:0", vec!["https", "http"]),
        ("0.0.0.0:0", vec!["https"]),
    ] {
        let addr = spawn_server_on(state.clone(), bind).await;
        let mut request = http
            .post(format!(
                "http://127.0.0.1:{}/internal/interest",
                addr.port()
            ))
            .bearer_auth(PEER_INTEREST_TOKEN)
            .body(body.clone());
        for scheme in forwarded_schemes {
            request = request.header("X-Forwarded-Proto", scheme);
        }
        let response = request.send().await.unwrap();
        assert_eq!(
            response.status(),
            reqwest::StatusCode::NOT_FOUND,
            "listener {bind}"
        );
    }
}

#[tokio::test]
async fn embedded_interest_server_supports_graceful_shutdown() {
    let state = selective_state();
    let http = reqwest::Client::new();
    let body = cbor_batch(&serde_json::json!({"streams": ["chat_messages"]}));
    for (bind, expected) in [
        ("127.0.0.1:0", reqwest::StatusCode::OK),
        ("0.0.0.0:0", reqwest::StatusCode::NOT_FOUND),
    ] {
        let listener = tokio::net::TcpListener::bind(bind).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (shutdown, signal) = tokio::sync::oneshot::channel();
        let server = build_server(listener, state.clone()).unwrap();
        let task = tokio::spawn(async move {
            server
                .with_graceful_shutdown(async { signal.await.unwrap() })
                .await
        });

        let response = http
            .post(format!("http://127.0.0.1:{port}/internal/interest"))
            .bearer_auth(PEER_INTEREST_TOKEN)
            .header("X-Forwarded-Proto", "https")
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), expected, "listener {bind}");
        response.bytes().await.unwrap();

        shutdown.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("server did not stop after the shutdown signal")
            .unwrap()
            .unwrap();
    }
}

#[test]
fn embedded_interest_token_uses_the_environment_normalization() {
    for (value, expected) in [("", None), ("  \t", None), (" fleet ", Some("fleet"))] {
        let mut config = test_config();
        config.peer_interest_auth_token = Some(value.into());
        let state = AppState::try_new(config).unwrap();
        assert_eq!(state.config().peer_interest_auth_token.as_deref(), expected);
    }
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

    let body = cbor_batch(&serde_json::json!({"streams": ["chat_messages"]}));
    let http = reqwest::Client::new();
    let unauthorized = http
        .post(format!("http://{addr}/internal/interest"))
        .header("X-Forwarded-Proto", "https")
        .body(body.clone())
        .send()
        .await
        .expect("interest request");
    assert_eq!(unauthorized.status(), reqwest::StatusCode::UNAUTHORIZED);

    let producer_token = http
        .post(format!("http://{addr}/internal/interest"))
        .header("X-Forwarded-Proto", "https")
        .header("Authorization", format!("Bearer {PUSH_TOKEN}"))
        .body(body.clone())
        .send()
        .await
        .expect("interest request with producer token");
    assert_eq!(producer_token.status(), reqwest::StatusCode::UNAUTHORIZED);

    let response = http
        .post(format!("http://{addr}/internal/interest"))
        .header("X-Forwarded-Proto", "https")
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
    let snapshot: serde_json::Value =
        ciborium::from_reader(bytes.as_ref()).expect("decode interest response");
    assert_eq!(
        snapshot,
        serde_json::json!({"streams": [
            {"stream": "chat_messages", "all_keys": false, "keys": ["room-42"]}
        ]})
    );

    drop(client);
}

#[tokio::test]
async fn interest_response_budget_preserves_small_and_absent_streams() {
    let state = AppState::new(interest_config());
    state.set_manifest(
        Manifest::from_str(
            "version: 1\nstreams:\n  - {stream: a_large, subscribe: [member], selective_relay: true}\n  - {stream: b_large, subscribe: [member], selective_relay: true}\n  - {stream: small, subscribe: [member], selective_relay: true}\n  - {stream: absent, subscribe: [member], selective_relay: true}\n",
            std::path::Path::new("test.yaml"),
        )
        .unwrap(),
    );
    let prefix = "k".repeat(300 * 1024);
    let mut subscriptions = Vec::new();
    for stream in ["a_large", "b_large"] {
        for n in 0..2 {
            subscriptions.push(add_interest_subscription(
                &state,
                stream,
                Some(format!("{prefix}{n}")),
            ));
        }
    }
    subscriptions.push(add_interest_subscription(
        &state,
        "small",
        Some("exact".into()),
    ));
    let addr = spawn_server(state).await;
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/internal/interest"))
        .header("X-Forwarded-Proto", "https")
        .bearer_auth(PEER_INTEREST_TOKEN)
        .body(cbor_batch(&serde_json::json!({
            "streams": ["a_large", "b_large", "small", "absent", "small"]
        })))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let bytes = response.bytes().await.unwrap();
    assert!(
        bytes.len() <= 1024 * 1024,
        "response was {} bytes",
        bytes.len()
    );
    let snapshot: serde_json::Value = ciborium::from_reader(bytes.as_ref()).unwrap();
    let streams = snapshot["streams"].as_array().unwrap();
    assert_eq!(streams.len(), 3);
    assert_eq!(streams[0]["stream"], "a_large");
    assert_eq!(streams[0]["all_keys"], false);
    assert_eq!(streams[0]["keys"].as_array().unwrap().len(), 2);
    assert_eq!(
        streams[1],
        serde_json::json!({"stream": "b_large", "all_keys": true, "keys": []})
    );
    assert_eq!(
        streams[2],
        serde_json::json!({"stream": "small", "all_keys": false, "keys": ["exact"]})
    );
}

#[tokio::test]
async fn interest_response_rejects_unrepresentable_stream_names() {
    let addr = spawn_server(selective_state()).await;
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/internal/interest"))
        .header("X-Forwarded-Proto", "https")
        .bearer_auth(PEER_INTEREST_TOKEN)
        .body(cbor_batch(
            &serde_json::json!({"streams": ["s".repeat(1024 * 1024)]}),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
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

#[test]
fn read_and_interest_credentials_must_be_distinct_at_binary_startup() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_wss-mux"))
        .env_clear()
        .env("WSS_MUX_PUSH_AUTH_TOKEN", "producer-token")
        .env("WSS_MUX_READ_AUTH_TOKEN", " shared ")
        .env("WSS_MUX_PEER_INTEREST_AUTH_TOKEN", " shared ")
        .env("WSS_MUX_HANDSHAKE_SIGNING_KEY", "test-key")
        .env("WSS_MUX_STREAMS_MANIFEST_PATH", "missing-test-manifest")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("WSS_MUX_READ_AUTH_TOKEN"),
        "binary startup must reject a shared read and interest token before loading the manifest"
    );
}

#[test]
fn read_and_interest_credentials_must_be_distinct_at_embedded_startup() {
    let mut config = test_config();
    config.read_auth_token = Some("shared".into());
    config.peer_interest_auth_token = Some(" shared ".into());
    assert!(
        AppState::try_new(config).is_err(),
        "embedded startup accepted a shared read and interest token"
    );
}

#[test]
fn signing_key_and_interest_bearer_must_be_distinct_at_binary_startup() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_wss-mux"))
        .env_clear()
        .env("WSS_MUX_PUSH_AUTH_TOKEN", PUSH_TOKEN)
        .env(
            "WSS_MUX_PEER_INTEREST_AUTH_TOKEN",
            format!(" {SIGNING_KEY} "),
        )
        .env("WSS_MUX_HANDSHAKE_SIGNING_KEY", SIGNING_KEY)
        .env("WSS_MUX_STREAMS_MANIFEST_PATH", "missing-test-manifest")
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success());
    assert!(
        error.contains("must differ") && error.contains("WSS_MUX_HANDSHAKE_SIGNING_KEY"),
        "binary startup must reject a shared signing key before loading the manifest"
    );
    assert!(!error.contains(SIGNING_KEY));
}

#[test]
fn signing_key_and_interest_bearer_must_be_distinct_at_embedded_startup() {
    for signing_key in [SIGNING_KEY.to_owned(), format!(" {SIGNING_KEY} ")] {
        let mut config = test_config();
        config.handshake_keys.hs256_secret = Some(signing_key);
        config.peer_interest_auth_token = Some(format!(" {SIGNING_KEY} "));
        assert!(
            AppState::try_new(config).is_err(),
            "embedded startup accepted a shared signing key and interest bearer"
        );
    }
}

#[tokio::test]
async fn port_only_discovery_preserves_configured_peers_when_bind_ip_is_unknown() {
    use wss_mux::peers::{discover, discover_with, parse_static_peers};

    let mut config = test_config().peers;
    config.static_peers = parse_static_peers("127.0.0.2:8080,https://localhost:8080").unwrap();
    let port = "8080";
    assert_eq!(
        discover(&config, port.parse().unwrap()).await,
        config.static_peers
    );
    assert_eq!(
        discover_with(&config, port.parse().unwrap(), || None, Some).await,
        config.static_peers
    );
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
        () = refresh_peer_interests(&state, state.config().listen_addr) => {}
    }
}

#[tokio::test]
async fn manual_interest_refresh_respects_disabled_relay() {
    let mut config = interest_config();
    config.peers.relay_enabled = false;
    let state = AppState::new(config);
    state.set_manifest(selective_manifest());
    let local = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    state.set_peers(vec![PeerUrl {
        scheme: Scheme::Https,
        ..peer(listener.local_addr().unwrap())
    }]);

    tokio::select! {
        biased;
        result = listener.accept() => panic!("disabled relay attempted an interest connection: {result:?}"),
        () = refresh_peer_interests(&state, local.local_addr().unwrap()) => {}
    }
    assert!(
        !state
            .metrics()
            .encode()
            .contains("wss_mux_relay_interest_refresh_total{result="),
        "disabled relay attempted an interest refresh"
    );
}

#[tokio::test]
async fn producer_push_respects_disabled_relay_with_manually_set_peers() {
    use wss_mux::envelope::EventEnvelope;
    use wss_mux::server::relay::{spawn_relay, RelayBatch};

    let mut config = interest_config();
    config.peers.relay_enabled = false;
    let state = AppState::new(config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    state.set_peers(vec![wss_mux::peers::parse_peer_url(&format!(
        "http://{address}"
    ))
    .unwrap()]);
    spawn_relay(
        &state,
        RelayBatch {
            events: vec![EventEnvelope {
                stream: "messages".into(),
                key: None,
                payload: serde_json::Value::Null,
            }],
        },
    );
    assert_eq!(state.metrics().relay_events_relayed.get(), 0);
}

#[tokio::test]
async fn manual_interest_refresh_skips_its_own_listener() {
    let state = selective_state();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let local_peer = PeerUrl {
        scheme: Scheme::Https,
        ..peer(local_addr)
    };
    state.set_peers(vec![local_peer.clone()]);

    tokio::select! {
        biased;
        result = listener.accept() => panic!("interest refresh connected to its own listener: {result:?}"),
        () = refresh_peer_interests(&state, local_addr) => {}
    }
    assert_eq!(state.peers().as_slice(), [local_peer]);
}

#[tokio::test]
async fn canceling_embedded_server_stops_peer_refresher() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();
    let remote = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = interest_config();
    config.peers.static_peers = vec![PeerUrl {
        scheme: Scheme::Https,
        ..peer(remote.local_addr().unwrap())
    }];
    let state = AppState::new(config);
    state.set_manifest(sample_manifest());

    let (started, running) = tokio::sync::oneshot::channel();
    let server_state = state.clone();
    let server = tokio::spawn(async move {
        let _refresher = spawn_peer_refresher(server_state.clone(), local_addr).unwrap();
        started.send(()).unwrap();
        serve(listener, server_state).await.unwrap();
    });
    running.await.unwrap();
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());

    // A detached worker wakes when the manifest enables selective relay.
    state.set_manifest(selective_manifest());
    assert!(
        tokio::time::timeout(Duration::from_millis(500), remote.accept())
            .await
            .is_err(),
        "peer refresher attempted a connection after the serving task was canceled"
    );
}

#[tokio::test]
async fn interest_response_discloses_keys_only_for_locally_selective_streams() {
    let state = selective_state();
    let mut manifest = (*state.manifest().unwrap()).clone();
    let mut broadcast = sample_manifest().streams.remove(0);
    broadcast.name = "broadcast".into();
    manifest.streams.push(broadcast);
    let mut keyless = manifest.streams[0].clone();
    keyless.name = "keyless".into();
    manifest.streams.push(keyless);
    state.set_manifest(manifest);
    let _subscriptions = [
        add_interest_subscription(&state, "chat_messages", Some("room-42".into())),
        add_interest_subscription(&state, "broadcast", Some("room-42".into())),
        add_interest_subscription(&state, "keyless", None),
    ];
    let addr = spawn_server(state).await;
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/internal/interest"))
        .header("X-Forwarded-Proto", "https")
        .bearer_auth(PEER_INTEREST_TOKEN)
        .body(cbor_batch(
            &serde_json::json!({"streams": ["broadcast", "chat_messages", "keyless", "unknown"]}),
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let bytes = response.bytes().await.unwrap();
    let snapshot: serde_json::Value = ciborium::from_reader(bytes.as_ref()).unwrap();
    let streams = snapshot["streams"].as_array().unwrap();
    for name in ["broadcast", "unknown"] {
        assert!(
            streams.contains(&serde_json::json!({
                "stream": name, "broadcast": true, "all_keys": true, "keys": []
            })),
            "expected broadcast opt-out for {name}"
        );
    }
    assert!(streams.contains(&serde_json::json!({
        "stream": "chat_messages", "all_keys": false, "keys": ["room-42"]
    })));
    assert!(streams.contains(&serde_json::json!({
        "stream": "keyless", "all_keys": true, "keys": []
    })));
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
async fn static_startup_broadcast_delivers_once_to_local_and_remote_subscribers() {
    let state_b = test_state_with_manifest();
    let addr_b = spawn_server(state_b.clone()).await;
    let mut client_b = subscribe(addr_b).await;

    for coalesce_ms in [0, 1] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener.local_addr().unwrap();
        let mut config = test_config();
        config.peers.static_peers = vec![peer(addr_a), peer(addr_b)];
        config.relay_coalesce_ms = coalesce_ms;
        let state_a = AppState::new(config);
        state_a.set_manifest(sample_manifest());
        let _refresher = spawn_peer_refresher(state_a.clone(), addr_a);
        wss_mux::server::relay::spawn_relay_flusher(state_a.clone());
        let server = tokio::spawn(serve(listener, state_a.clone()));
        let mut client_a = subscribe(addr_a).await;
        assert!(
            poll_until(Duration::from_secs(2), || {
                state_a.registry().binding_count("chat_messages") == 1
                    && state_b.registry().binding_count("chat_messages") == 1
            })
            .await,
            "subscriptions did not register"
        );

        let payload = serde_json::json!({"coalesce_ms": coalesce_ms});
        let response = reqwest::Client::new()
            .post(format!("http://{addr_a}/events"))
            .bearer_auth(PUSH_TOKEN)
            .json(&serde_json::json!({
                "stream": "chat_messages", "key": "room-42", "payload": payload
            }))
            .send()
            .await
            .expect("push to the origin");
        assert_eq!(response.status(), reqwest::StatusCode::NO_CONTENT);

        for client in [&mut client_a, &mut client_b] {
            match recv_event(client).await {
                ServerFrame::Event { payload: got, .. } => assert_eq!(got, payload),
                other => panic!("expected one broadcast event, got {other:?}"),
            }
        }
        tokio::join!(
            assert_no_more_events(&mut client_a, Duration::from_millis(400)),
            assert_no_more_events(&mut client_b, Duration::from_millis(400)),
        );
        server.abort();
    }
}

#[tokio::test]
async fn selective_relay_broadcasts_to_http_peers_after_refresh() {
    let state_a = selective_state();
    let state_b = selective_state();
    let addr_a = spawn_server(state_a.clone()).await;
    let addr_b = spawn_server(state_b.clone()).await;
    state_a.set_peers(vec![peer(addr_b)]);

    // B has no subscribers at refresh time. Plaintext peers remain on broadcast.
    refresh_peer_interests(&state_a, addr_a).await;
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
