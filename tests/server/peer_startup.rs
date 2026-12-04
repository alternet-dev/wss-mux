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
    let yaml = format!("version: 1\nstreams:\n  - stream: s\n    subscribe: [member]\n    selective_relay: {selective}\n");
    Manifest::from_str(&yaml, Path::new("test.yaml")).unwrap()
}

#[tokio::test]
async fn broadcast_static_membership_preserves_same_port_hostnames() {
    let state = AppState::new(static_config());
    state.set_manifest(manifest(false));
    spawn_peer_refresher(state.clone(), "127.0.0.1:8080".parse().unwrap());
    tokio::task::yield_now().await;
    assert_eq!(state.peers().as_slice(), state.config().peers.static_peers);
}

#[tokio::test]
async fn selective_stream_without_interest_token_keeps_static_broadcast_membership() {
    let mut config = static_config();
    config.peer_interest_auth_token = None;
    let state = AppState::new(config);
    state.set_manifest(manifest(true));
    spawn_peer_refresher(state.clone(), "127.0.0.1:8080".parse().unwrap());
    tokio::task::yield_now().await;
    assert_eq!(state.peers().as_slice(), state.config().peers.static_peers);
}

#[tokio::test]
async fn selective_startup_schedules_static_dns_without_waiting_for_membership() {
    let config = static_config();
    let expected = config.peers.static_peers[1].clone();
    let state = AppState::new(config);
    state.set_manifest(manifest(true));

    // On this single-threaded runtime the worker can run only after we yield.
    spawn_peer_refresher(state.clone(), "127.0.0.1:8080".parse().unwrap());
    assert!(state.peers().is_empty());
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.peers().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("startup must schedule discovery independently of serving");
    assert_eq!(state.peers().as_slice(), [expected]);
}
