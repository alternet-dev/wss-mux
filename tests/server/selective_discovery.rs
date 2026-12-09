use super::*;
use crate::config::{Config, HandshakeKeyConfig};
use crate::manifest::Manifest;
use crate::peers::parse_peer_url;
use std::future::ready;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn active_refresh_rechecks_a_hostname_that_previously_resolved_to_self() {
    let mut config = Config::new(
        "push".into(),
        HandshakeKeyConfig {
            hs256_secret: Some("key".into()),
            ed25519_public_pem: None,
        },
        "test.yaml".into(),
    );
    let peer = parse_peer_url("http://rotating.test:8080").unwrap();
    config.peers.static_peers = vec![peer.clone()];
    config.peer_interest_auth_token = Some("interest".into());
    let state = AppState::new(config);
    state.set_peers(vec![peer.clone()]);
    state.set_manifest(
        Manifest::from_str(
            "version: 1\nstreams:\n  - {stream: s, subscribe: [member], selective_relay: true}\n",
            std::path::Path::new("test.yaml"),
        )
        .unwrap(),
    );
    let listener = "127.0.0.1:8080".parse().unwrap();
    let interval = Duration::from_secs(1);
    let remote = Arc::new(AtomicBool::new(false));
    let remote_for_lookup = remote.clone();
    let worker = tokio::spawn(refresh_static_peers(
        state.clone(),
        listener,
        interval,
        move |_| {
            let address = if remote_for_lookup.load(Ordering::Relaxed) {
                "192.0.2.7:8080".parse().unwrap()
            } else {
                listener
            };
            ready(vec![address])
        },
    ));
    tokio::task::yield_now().await;
    assert!(!state.relay_routing().accepts_selective(&peer));

    remote.store(true, Ordering::Relaxed);
    tokio::time::advance(interval).await;
    tokio::task::yield_now().await;
    assert!(state.relay_routing().accepts_selective(&peer));
    assert_eq!(state.peers().as_slice(), [peer]);
    worker.abort();
}
