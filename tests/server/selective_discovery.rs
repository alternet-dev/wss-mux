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

    let listener: SocketAddr = "127.0.0.1:8080".parse().unwrap();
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
    let listener: SocketAddr = "127.0.0.1:8080".parse().unwrap();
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
    let listener: SocketAddr = "127.0.0.1:8080".parse().unwrap();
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

#[tokio::test]
async fn late_refresh_failure_cannot_clear_newer_different_port_interest() {
    use crate::server::relay::{refresh_peer_interests_with, InterestSnapshot};
    use crate::server::CachedPeerInterest;

    let listener: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let address = "127.0.0.1:8443".parse().unwrap();
    let peer = parse_peer_url("https://rotating.test:8443").unwrap();
    let mut config = config_with_peer(&peer);
    config.peer_interest_auth_token = Some("interest".into());
    let state = AppState::new(config);
    state.set_peers(vec![peer.clone()]);
    opt_in_stream(&state);

    let (old_resolving, resolving) = tokio::sync::oneshot::channel();
    let (release, proceed) = tokio::sync::oneshot::channel();
    let old = tokio::spawn({
        let state = state.clone();
        async move {
            let resolver = std::sync::Mutex::new(Some((old_resolving, proceed)));
            refresh_peer_interests_with(&state, listener, |_| {
                let (old_resolving, proceed) = resolver.lock().unwrap().take().unwrap();
                async move {
                    old_resolving.send(()).unwrap();
                    proceed.await.unwrap();
                    Vec::new()
                }
            })
            .await;
        }
    });
    resolving.await.unwrap();
    refresh_peer_interests_with(&state, listener, |_| ready(Vec::new())).await;

    // Install the newer round's result without relying on system DNS or TLS.
    state.set_peer_interest(
        &peer,
        Some(CachedPeerInterest::new(
            InterestSnapshot::default(),
            &["s".into()],
            address,
            state.interest_client().unwrap().clone(),
        )),
    );
    release.send(()).unwrap();
    old.await.unwrap();
    assert_eq!(state.peer_interest(&peer).unwrap().address, address);
}

#[tokio::test]
async fn hostname_pin_can_connect_after_the_startup_ca_file_is_removed() {
    use crate::server::relay::refresh_peer_interests_with;

    let ca = std::env::current_dir()
        .unwrap()
        .join("tests/server/peer-test-ca.pem");
    let remote = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = remote.local_addr().unwrap();
    let listener = SocketAddr::from(([127, 0, 0, 2], address.port()));
    let peer = parse_peer_url(&format!("https://peer.invalid:{}", address.port())).unwrap();
    let mut config = config_with_peer(&peer);
    config.peer_interest_auth_token = Some("interest".into());
    let directory = std::env::temp_dir().join(format!("wss-mux-peer-ca-{}", std::process::id()));
    std::fs::create_dir(&directory).unwrap();
    let ca_copy = directory.join("ca.pem");
    std::fs::copy(ca, &ca_copy).unwrap();
    config.peers.ca_file = Some(ca_copy.clone());
    let state = AppState::new(config);
    std::fs::remove_file(ca_copy).unwrap();
    std::fs::remove_dir(directory).unwrap();
    state.set_peers(vec![peer]);
    opt_in_stream(&state);

    let refresh = refresh_peer_interests_with(&state, listener, |_| ready(vec![address]));
    let accept = async {
        let (connection, _) = remote.accept().await.unwrap();
        drop(connection);
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(refresh, accept)
    })
    .await
    .expect("DNS pinning must use the CA already loaded at startup");
}

#[tokio::test]
async fn stalled_same_port_dns_does_not_delay_other_interest_requests() {
    use crate::server::relay::refresh_peer_interests_with;

    let remote = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = remote.local_addr().unwrap();
    let listener = SocketAddr::from(([127, 0, 0, 2], address.port()));
    let ip_peer = parse_peer_url(&format!("https://{address}")).unwrap();
    let mut config = config_with_peer(&ip_peer);
    config.peer_interest_auth_token = Some("interest".into());
    let state = AppState::new(config);
    state.set_peers(vec![
        parse_peer_url(&format!("https://first.invalid:{}", listener.port())).unwrap(),
        parse_peer_url(&format!("https://second.invalid:{}", listener.port())).unwrap(),
        ip_peer,
    ]);
    opt_in_stream(&state);

    let (started, mut lookups) = tokio::sync::mpsc::unbounded_channel();
    let refresh = refresh_peer_interests_with(&state, listener, |peer| {
        started.send(peer.host.clone()).unwrap();
        std::future::pending()
    });
    let observe = async {
        let (accepted, hostname) = tokio::join!(remote.accept(), lookups.recv());
        accepted.unwrap();
        let mut hosts = [hostname.unwrap(), lookups.recv().await.unwrap()];
        hosts.sort();
        assert_eq!(hosts, ["first.invalid", "second.invalid"]);
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::select! {
            () = refresh => panic!("refresh completed with DNS still pending"),
            () = observe => {}
        }
    })
    .await
    .expect("both lookups and the IP request must start independently");
}

#[tokio::test]
#[ignore = "requires Python 3 and OpenSSL for the loopback TLS peer"]
async fn hostname_verified_interest_and_selected_relay_use_the_same_pin() {
    use crate::envelope::EventEnvelope;
    use crate::server::relay::{refresh_peer_interests_with, RelayChunk};
    use std::io::{BufRead, BufReader};
    use std::process::{Child, Command, Stdio};

    struct TlsPeer(Child);
    impl Drop for TlsPeer {
        fn drop(&mut self) {
            drop(self.0.stdin.take());
            let _ = self.0.wait();
        }
    }

    let mut fixture = TlsPeer(
        Command::new("python3")
            .args(["tests/e2e/peer_interest.py", "--hostname-fixture"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut startup = BufReader::new(fixture.0.stdout.take().unwrap()).lines();
    let port: u16 = startup.next().unwrap().unwrap().parse().unwrap();
    let directory = std::path::PathBuf::from(startup.next().unwrap().unwrap());
    let ca = directory.join("ca.pem");
    let client_cert = directory.join("client.pem");
    let client_key = directory.join("client.key");
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let other_port = if port == 8080 { 8443 } else { 8080 };
    let peer = parse_peer_url(&format!("https://peer.invalid:{port}")).unwrap();
    let wrong_name = parse_peer_url(&format!("https://wrong.invalid:{port}")).unwrap();
    let ip_peer = parse_peer_url(&format!("https://{address}")).unwrap();
    let mut config = config_with_peer(&peer);
    config.peers.ca_file = Some(ca.clone());
    config.peers.client_cert = Some(client_cert.clone());
    config.peers.client_key = Some(client_key.clone());
    config.peer_interest_auth_token = Some("interest".into());
    let events =
        [("room", "wanted-at-pin"), ("missing", "unwanted-at-pin")].map(|(key, payload)| {
            EventEnvelope {
                stream: "s".into(),
                key: Some(key.into()),
                payload: payload.into(),
            }
        });

    let states = [AppState::new(config.clone()), AppState::new(config)];
    std::fs::write(ca, include_bytes!("peer-test-ca.pem")).unwrap();
    std::fs::remove_file(client_cert).unwrap();
    std::fs::remove_file(client_key).unwrap();
    for (state, listener_port) in states.into_iter().zip([port, other_port]) {
        state.set_peers(vec![peer.clone(), wrong_name.clone(), ip_peer.clone()]);
        opt_in_stream(&state);
        let listener = SocketAddr::from(([192, 0, 2, 1], listener_port));
        refresh_peer_interests_with(&state, listener, |_| ready(vec![address])).await;

        assert_eq!(state.peer_interest(&peer).unwrap().address, address);
        assert_eq!(state.peer_interest(&ip_peer).unwrap().address, address);
        assert!(state.peer_interest(&wrong_name).is_none());
        let routing = state.relay_routing();
        let chunk = RelayChunk::new(&state, &events, &routing);
        let delivery = chunk.filtered_delivery(&peer).unwrap();
        assert_eq!(delivery.runs.len(), 1);
        assert!(delivery.runs[0].pinned);
        assert_eq!(delivery.runs[0].events, [&events[0]]);
        let _ = chunk.send_to(&peer, false).await;
        assert_eq!(state.metrics().relay_sent.get(), 1);
    }
}
