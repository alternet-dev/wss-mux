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
