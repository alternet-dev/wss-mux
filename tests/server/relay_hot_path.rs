use super::*;
use crate::config::{Config, HandshakeKeyConfig};

#[test]
fn broadcast_chunk_skips_peer_filtering_with_selective_streams_enabled() {
    let mut config = Config::new(
        "push".into(),
        HandshakeKeyConfig {
            hs256_secret: Some("key".into()),
            ed25519_public_pem: None,
        },
        "test.yaml".into(),
    );
    config.peer_interest_auth_token = Some("interest".into());
    let state = AppState::new(config);
    state.set_manifest(
        Manifest::from_str(
            "version: 1\nstreams:\n  - {stream: selective, subscribe: [member], selective_relay: true}\n  - {stream: broadcast, subscribe: [member]}\n",
            std::path::Path::new("test.yaml"),
        )
        .unwrap(),
    );
    let routing = state.relay_routing();
    let mut events = vec![EventEnvelope {
        stream: "broadcast".into(),
        key: None,
        payload: serde_json::Value::Null,
    }];
    assert!(!RelayChunk::new(&state, &events, &routing).has_selective_events);
    events.push(EventEnvelope {
        stream: "selective".into(),
        ..events[0].clone()
    });
    assert!(RelayChunk::new(&state, &events, &routing).has_selective_events);
}

#[test]
fn mixed_chunk_uses_broadcast_transport_if_all_selective_events_are_rejected() {
    let mut config = Config::new(
        "push".into(),
        HandshakeKeyConfig {
            hs256_secret: Some("key".into()),
            ed25519_public_pem: None,
        },
        "test.yaml".into(),
    );
    config.peer_interest_auth_token = Some("interest".into());
    let state = AppState::new(config);
    state.set_manifest(
        Manifest::from_str(
            "version: 1\nstreams:\n  - {stream: selective, subscribe: [member], selective_relay: true}\n  - {stream: broadcast, subscribe: [member]}\n",
            std::path::Path::new("test.yaml"),
        )
        .unwrap(),
    );
    let peer = crate::peers::parse_peer_url("https://127.0.0.1:8443").unwrap();
    state.set_peers(vec![peer.clone()]);
    state.set_peer_interest(
        &peer,
        Some(CachedPeerInterest::new(
            InterestSnapshot::default(),
            &["selective".into()],
            "127.0.0.1:8443".parse().unwrap(),
            state.interest_client().unwrap().clone(),
        )),
    );
    let events = ["selective", "broadcast"].map(|stream| EventEnvelope {
        stream: stream.into(),
        key: None,
        payload: serde_json::Value::Null,
    });
    let routing = state.relay_routing();
    let (body, pinned) = RelayChunk::new(&state, &events, &routing)
        .delivery_for(&peer)
        .unwrap();
    let received: RelayBatch = ciborium::from_reader(body.as_ref()).unwrap();
    assert_eq!(received.events, events[1..]);
    assert!(
        pinned.is_none(),
        "broadcast must use the ordinary relay client"
    );
}
