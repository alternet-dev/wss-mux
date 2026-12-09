use super::*;
use std::time::Duration;
use wss_mux::config::HandshakeKeyConfig;
use wss_mux::peers::parse_static_peers;

fn static_config() -> Config {
    let mut config = Config::new(
        "push".into(),
        HandshakeKeyConfig {
            hs256_secret: Some("key".into()),
            ed25519_public_pem: None,
        },
        "test.yaml".into(),
    );
    config.peers.static_peers = parse_static_peers("localhost:8080,127.0.0.2:8080").unwrap();
    config.peer_interest_auth_token = Some("interest".into());
    config
}

fn manifest(selective: bool) -> Manifest {
    let yaml = format!("version: 1\nstreams:\n  - stream: s\n    subscribe: [member]\n    selective_relay: {selective}\n  - stream: broadcast\n    subscribe: [member]\n");
    Manifest::from_str(&yaml, Path::new("test.yaml")).unwrap()
}

#[tokio::test]
async fn broadcast_static_membership_preserves_same_port_hostnames() {
    let state = AppState::new(static_config());
    state.set_manifest(manifest(false));
    let _refresher = spawn_peer_refresher(state.clone(), "127.0.0.1:8080".parse().unwrap());
    assert_eq!(state.peers().as_slice(), state.config().peers.static_peers);
}

#[tokio::test]
async fn static_startup_without_interest_token_keeps_hostname_without_refreshing() {
    let mut config = static_config();
    config.peer_interest_auth_token = None;
    let state = AppState::new(config);
    state.set_manifest(manifest(true));
    let refresher = spawn_peer_refresher(state.clone(), "127.0.0.1:8080".parse().unwrap());
    assert_eq!(state.peers().as_slice(), state.config().peers.static_peers);
    assert!(
        refresher.is_none(),
        "broadcast uses the configured hostname"
    );
}

#[tokio::test]
async fn static_startup_excludes_the_listener_and_relays_to_other_peers() {
    use wss_mux::envelope::EventEnvelope;
    use wss_mux::server::relay::{spawn_relay, RelayBatch};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = listener.local_addr().unwrap();
    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = origin.local_addr().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let app = axum::Router::new().route(
        "/internal/relay",
        axum::routing::post(move |body: axum::body::Bytes| {
            let tx = tx.clone();
            async move {
                let batch: RelayBatch = ciborium::from_reader(body.as_ref()).unwrap();
                tx.send(batch).await.unwrap();
            }
        }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    for (token, selective) in [
        (None, false),
        (Some("interest".into()), false),
        (None, true),
        (Some("interest".into()), true),
    ] {
        let mut config = static_config();
        config.peer_interest_auth_token = token;
        config.peers.static_peers =
            parse_static_peers(&format!("{local_addr},https://{local_addr},{peer_addr}")).unwrap();
        let state = AppState::new(config);
        state.set_manifest(manifest(selective));
        let _refresher = spawn_peer_refresher(state.clone(), local_addr);
        assert_eq!(
            state.peers().as_slice(),
            &state.config().peers.static_peers[2..],
            "relay destinations must exclude the origin listener"
        );
        assert_eq!(state.metrics().peers_known.get(), 1);

        let batch = RelayBatch {
            events: vec![EventEnvelope {
                stream: "s".into(),
                key: None,
                payload: "broadcast push".into(),
            }],
        };
        spawn_relay(&state, batch.clone());
        let received = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("broadcast must reach the other static peer");
        assert_eq!(received, Some(batch));
    }
}

#[tokio::test]
async fn broadcast_reaches_static_ip_before_selective_discovery_runs() {
    use wss_mux::envelope::EventEnvelope;
    use wss_mux::server::relay::{spawn_relay, RelayBatch};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let app = axum::Router::new().route(
        "/internal/relay",
        axum::routing::post(move |body: axum::body::Bytes| {
            let tx = tx.clone();
            async move {
                let batch: RelayBatch = ciborium::from_reader(body.as_ref()).unwrap();
                tx.send(batch).await.unwrap();
            }
        }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let local = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = local.local_addr().unwrap();
    let mut config = static_config();
    config.peers.static_peers =
        parse_static_peers(&format!("127.0.0.1:{port},localhost:{}", local_addr.port())).unwrap();
    let state = AppState::new(config);
    state.set_manifest(manifest(true));

    // This push occurs before the single-threaded runtime can poll discovery.
    let _refresher = spawn_peer_refresher(state.clone(), local_addr);
    let batch = RelayBatch {
        events: vec![EventEnvelope {
            stream: "broadcast".into(),
            key: None,
            payload: "first push".into(),
        }],
    };
    spawn_relay(&state, batch.clone());
    let received = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("the first broadcast push must reach the static IP peer");
    assert_eq!(received, Some(batch));
}

#[tokio::test]
async fn selective_events_reach_same_port_http_peer_before_discovery() {
    use wss_mux::envelope::EventEnvelope;
    use wss_mux::server::relay::{spawn_relay, spawn_relay_flusher, RelayBatch};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let peer_addr = listener.local_addr().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let app = axum::Router::new().route(
        "/internal/relay",
        axum::routing::post(move |body: axum::body::Bytes| {
            let tx = tx.clone();
            async move {
                let batch: RelayBatch = ciborium::from_reader(body.as_ref()).unwrap();
                tx.send(batch).await.unwrap();
            }
        }),
    );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    for coalesce_ms in [0, 1] {
        let local_addr = std::net::SocketAddr::from(([127, 0, 0, 2], peer_addr.port()));
        let mut config = static_config();
        config.peers.static_peers = parse_static_peers(&peer_addr.to_string()).unwrap();
        config.relay_coalesce_ms = coalesce_ms;
        let state = AppState::new(config);
        state.set_manifest(manifest(true));

        // Keep the startup routing snapshot for both direct sends and coalescer flushes.
        spawn_peer_refresher(state.clone(), local_addr)
            .unwrap()
            .abort();
        spawn_relay_flusher(state.clone());
        let batch = RelayBatch {
            events: vec![EventEnvelope {
                stream: "s".into(),
                key: None,
                payload: "first selective push".into(),
            }],
        };
        spawn_relay(&state, batch.clone());
        let received = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap_or_else(|_| {
                panic!("same-port peer missed the startup push (coalesce_ms={coalesce_ms})")
            });
        assert_eq!(received, Some(batch));
    }
}
