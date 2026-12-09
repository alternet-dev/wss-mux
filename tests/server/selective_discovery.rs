use super::*;
use crate::config::{Config, HandshakeKeyConfig};
use crate::manifest::Manifest;
use crate::peers::{parse_peer_url, StaticInterestAddress};
use std::future::ready;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn config_with_peer(peer: &PeerUrl) -> Config {
    let mut config = Config::new(
        "push".into(),
        HandshakeKeyConfig {
            hs256_secret: Some("key".into()),
            ed25519_public_pem: None,
        },
        "test.yaml".into(),
    );
    config.peers.static_peers = vec![peer.clone()];
    config
}

fn opt_in_stream(state: &AppState) {
    state.set_manifest(
        Manifest::from_str(
            "version: 1\nstreams:\n  - {stream: s, subscribe: [member], selective_relay: true}\n",
            std::path::Path::new("test.yaml"),
        )
        .unwrap(),
    );
}

#[tokio::test(start_paused = true)]
async fn stopped_peer_refresher_cannot_leave_an_indefinitely_negative_snapshot() {
    use crate::envelope::EventEnvelope;
    use crate::server::relay::{InterestSnapshot, RelayChunk};
    use crate::server::CachedPeerInterest;

    let listener = "127.0.0.1:8080".parse().unwrap();
    let peer = parse_peer_url("https://127.0.0.1:8443").unwrap();
    let events = [EventEnvelope {
        stream: "s".into(),
        key: Some("new-subscriber".into()),
        payload: serde_json::Value::Null,
    }];

    for abort in [false, true] {
        let mut config = config_with_peer(&peer);
        config.peer_interest_auth_token = Some("interest".into());
        let max_age = config.peers.dns_refresh + config.peers.relay_timeout;
        let state = AppState::new(config);
        opt_in_stream(&state);
        let refresher = spawn_peer_refresher(state.clone(), listener).unwrap();
        state.set_peer_interest(
            &peer,
            Some(CachedPeerInterest::new(
                InterestSnapshot::default(),
                &["s".into()],
                "127.0.0.1:8443".parse().unwrap(),
                state.interest_client().unwrap().clone(),
            )),
        );
        let routing = state.relay_routing();
        let delivery = RelayChunk::new(&state, &events, &routing)
            .filtered_delivery(&peer)
            .expect("the fresh negative advertisement should be used");
        assert!(delivery.runs.is_empty());

        if abort {
            refresher.abort();
        } else {
            drop(refresher);
        }
        tokio::time::advance(max_age).await;
        assert_eq!(state.peers().as_slice(), std::slice::from_ref(&peer));
        assert!(
            RelayChunk::new(&state, &events, &routing)
                .filtered_delivery(&peer)
                .is_none(),
            "an expired negative must fall back to broadcast (aborted={abort})"
        );
    }
}

#[tokio::test]
async fn selective_refresh_preserves_http_relay_before_the_next_lookup() {
    use crate::envelope::EventEnvelope;
    use crate::server::relay::{spawn_relay, RelayBatch};
    use axum::{body::Bytes, routing::post, Router};

    let remote = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = remote.local_addr().unwrap();
    let listener = SocketAddr::from(([127, 0, 0, 2], address.port()));
    let peer = parse_peer_url(&format!("http://localhost:{}", address.port())).unwrap();
    let mut config = config_with_peer(&peer);
    config.peer_interest_auth_token = Some("interest".into());
    let state = AppState::new(config);
    state.set_peers(vec![peer]);
    state.set_manifest(
        Manifest::from_str(
            "version: 1\nstreams:\n  - {stream: s, subscribe: [member], selective_relay: true}\n  - {stream: broadcast, subscribe: [member]}\n",
            std::path::Path::new("test.yaml"),
        )
        .unwrap(),
    );
    let worker = tokio::spawn(refresh_static_peers(
        state.clone(),
        listener,
        Duration::from_secs(60),
        move |_| ready(vec![listener]),
    ));
    // Finish the interest discovery round with a stale answer for this hostname.
    tokio::task::yield_now().await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let app = Router::new().route(
        "/internal/relay",
        post(move |body: Bytes| async move {
            tx.send(ciborium::from_reader::<RelayBatch, _>(body.as_ref()).unwrap())
                .unwrap();
        }),
    );
    let server = tokio::spawn(async move { axum::serve(remote, app).await.unwrap() });
    let events = ["broadcast", "s"]
        .map(|stream| EventEnvelope {
            stream: stream.into(),
            key: None,
            payload: serde_json::Value::Null,
        })
        .to_vec();
    // The relay client's normal resolver can already reach the remote HTTP peer.
    spawn_relay(
        &state,
        RelayBatch {
            events: events.clone(),
        },
    );
    let delivered = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("ordinary HTTP relay should reach the peer before the next refresh")
        .unwrap();
    assert_eq!(delivered.events, events);
    worker.abort();
    server.abort();
}

#[tokio::test(start_paused = true)]
async fn active_refresh_rechecks_a_hostname_that_previously_resolved_to_self() {
    use crate::envelope::EventEnvelope;
    use crate::server::relay::RelayChunk;

    let peer = parse_peer_url("https://rotating.test:8080").unwrap();
    let mut config = config_with_peer(&peer);
    config.peer_interest_auth_token = Some("interest".into());
    let state = AppState::new(config);
    state.set_peers(vec![peer.clone()]);
    opt_in_stream(&state);
    let listener = "127.0.0.1:8080".parse().unwrap();
    let interval = Duration::from_secs(1);
    let remote = "127.0.0.2:8080".parse().unwrap();
    let readdressed = Arc::new(AtomicBool::new(false));
    let readdressed_for_lookup = readdressed.clone();
    let worker = tokio::spawn(refresh_static_peers(
        state.clone(),
        listener,
        interval,
        move |_| {
            let address = if readdressed_for_lookup.load(Ordering::Relaxed) {
                remote
            } else {
                listener
            };
            ready(vec![address])
        },
    ));
    tokio::task::yield_now().await;
    assert_eq!(state.peers().as_slice(), std::slice::from_ref(&peer));
    assert_eq!(
        state.relay_routing().static_interest_addresses[&peer],
        StaticInterestAddress::Listener
    );

    readdressed.store(true, Ordering::Relaxed);
    // Ordinary delivery can resolve the hostname to the remote peer before
    // interest discovery runs again. The old listener result is not an ad.
    let events = [EventEnvelope {
        stream: "s".into(),
        key: None,
        payload: serde_json::Value::Null,
    }];
    let routing = state.relay_routing();
    assert!(state.peer_interest(&peer).is_none());
    assert!(
        RelayChunk::new(&state, &events, &routing)
            .filtered_delivery(&peer)
            .is_none(),
        "a cached listener address must leave the event on ordinary relay"
    );

    tokio::time::advance(interval).await;
    tokio::task::yield_now().await;
    assert_eq!(
        state.relay_routing().static_interest_addresses[&peer],
        StaticInterestAddress::Remote(remote)
    );
    assert_eq!(state.peers().as_slice(), [peer]);
    worker.abort();
}

#[tokio::test(start_paused = true)]
async fn broadcast_membership_keeps_configured_hostname_across_selective_reload() {
    let peer = parse_peer_url("https://local.test:8080").unwrap();
    let mut config = config_with_peer(&peer);
    config.peer_interest_auth_token = Some("interest".into());
    let state = AppState::new(config);
    let broadcast = Manifest::from_str(
        "version: 1\nstreams:\n  - {stream: s, subscribe: [member]}\n",
        std::path::Path::new("test.yaml"),
    )
    .unwrap();
    state.set_manifest(broadcast.clone());
    state.set_peers(vec![peer.clone()]);
    let listener = "127.0.0.1:8080".parse().unwrap();
    let lookups = Arc::new(AtomicUsize::new(0));
    let lookups_for_resolver = lookups.clone();
    let worker = tokio::spawn(refresh_static_peers(
        state.clone(),
        listener,
        Duration::from_secs(1),
        move |_| {
            lookups_for_resolver.fetch_add(1, Ordering::Relaxed);
            ready(vec![listener])
        },
    ));

    tokio::task::yield_now().await;
    assert_eq!(state.peers().as_slice(), std::slice::from_ref(&peer));
    assert_eq!(lookups.load(Ordering::Relaxed), 0);

    opt_in_stream(&state);
    tokio::task::yield_now().await;
    assert_eq!(state.peers().as_slice(), std::slice::from_ref(&peer));
    assert_eq!(
        state.relay_routing().static_interest_addresses[&peer],
        StaticInterestAddress::Listener
    );
    assert_eq!(lookups.load(Ordering::Relaxed), 1);

    state.set_manifest(broadcast);
    tokio::task::yield_now().await;
    assert_eq!(state.peers().as_slice(), [peer]);
    assert!(state.relay_routing().static_interest_addresses.is_empty());
    assert_eq!(lookups.load(Ordering::Relaxed), 1);
    worker.abort();
}

#[tokio::test]
async fn https_interest_uses_the_same_address_checked_for_self() {
    assert_https_interest_pins_resolver_answer(true).await;
}

#[tokio::test]
async fn https_interest_on_a_different_port_uses_the_refresh_resolver() {
    assert_https_interest_pins_resolver_answer(false).await;
}

async fn assert_https_interest_pins_resolver_answer(same_port: bool) {
    let remote = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = remote.local_addr().unwrap();
    let backend = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener_port = if same_port {
        address.port()
    } else {
        backend.local_addr().unwrap().port()
    };
    let listener = SocketAddr::from(([127, 0, 0, 2], listener_port));
    let peer = parse_peer_url(&format!("https://peer.invalid:{}", address.port())).unwrap();
    let mut config = config_with_peer(&peer);
    config.peer_interest_auth_token = Some("interest".into());
    let state = AppState::new(config);
    state.set_peers(vec![peer.clone()]);
    opt_in_stream(&state);
    let lookups = Arc::new(AtomicUsize::new(0));
    let lookups_for_resolver = lookups.clone();
    let worker = tokio::spawn(refresh_static_peers(
        state.clone(),
        listener,
        Duration::from_secs(60),
        move |_| {
            lookups_for_resolver.fetch_add(1, Ordering::Relaxed);
            ready(vec![address])
        },
    ));

    // The reserved hostname cannot resolve to this listener through system DNS.
    let (_connection, _) = tokio::time::timeout(Duration::from_secs(3), remote.accept())
        .await
        .expect("the interest request should connect to the refresh resolver's address")
        .unwrap();
    assert_eq!(lookups.load(Ordering::Relaxed), 1);
    assert_eq!(state.peers().as_slice(), [peer]);
    worker.abort();
}
