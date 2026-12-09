use crate::config::PeerConfig;
use crate::server::AppState;

#[cfg(test)]
#[path = "../../../tests/server/selective_discovery.rs"]
mod selective_discovery;

/// Both workers use the configured cadence. Disabling relay silences both.
fn peer_refresh_interval(peer_cfg: &PeerConfig) -> Option<std::time::Duration> {
    peer_cfg.relay_enabled.then_some(peer_cfg.dns_refresh)
}

/// Start discovery and outbound interest refresh for this listener. An
/// embedder can abort the returned task when its server shuts down.
pub fn spawn_peer_refresher(
    state: AppState,
    listener: std::net::SocketAddr,
) -> Option<tokio::task::JoinHandle<()>> {
    let peer_cfg = state.config().peers.clone();
    let Some(refresh_interval) = peer_refresh_interval(&peer_cfg) else {
        tracing::info!("peer relay disabled (WSS_MUX_PEER_RELAY=off)");
        return None;
    };
    if peer_cfg.static_peers.is_empty() {
        // DNS discovery yields HTTP peers, which always receive broadcast.
        return Some(tokio::spawn(async move {
            loop {
                let peers = crate::peers::discover(&peer_cfg, listener.port()).await;
                tracing::debug!(peers = peers.len(), "peer set refreshed");
                state.set_peers(peers);
                tokio::time::sleep(refresh_interval).await;
            }
        }));
    }
    if state.config().peer_interest_auth_token.is_none() {
        state.set_peers(peer_cfg.static_peers);
        return None;
    }
    // Publish membership before yielding to DNS. Selective events can
    // reach any configured destination that has not been identified as
    // the listener.
    let eligible = crate::peers::initial_static_peers(&peer_cfg.static_peers, listener);
    state.set_relay_peers(
        peer_cfg.static_peers.clone(),
        Some(eligible.into_iter().collect()),
    );
    let mut manifests = state.subscribe_manifest();
    Some(tokio::spawn(async move {
        let mut was_selective = false;
        loop {
            manifests.borrow_and_update();
            let selective = !state.relay_routing().selective_streams.is_empty();
            if selective && !was_selective {
                state.set_selective_peers(
                    crate::peers::static_peers_for_listener(&peer_cfg.static_peers, listener).await,
                );
            }
            was_selective = selective;
            super::refresh_peer_interests(&state).await;
            tokio::select! {
                _ = tokio::time::sleep(refresh_interval), if selective => {}
                changed = manifests.changed() => if changed.is_err() { break; }
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peers::{PeerUrl, Scheme};
    use std::time::Duration;

    #[test]
    fn static_peer_fleet_keeps_peer_refresher_active() {
        let interval = Duration::from_secs(7);
        let peer_cfg = PeerConfig {
            static_peers: vec![PeerUrl {
                scheme: Scheme::Http,
                host: "peer.example".into(),
                port: 8080,
            }],
            dns_refresh: interval,
            ..PeerConfig::default()
        };

        assert_eq!(peer_refresh_interval(&peer_cfg), Some(interval));
    }

    #[test]
    fn disabled_relay_has_no_peer_refresher_interval() {
        let peer_cfg = PeerConfig {
            relay_enabled: false,
            ..PeerConfig::default()
        };

        assert_eq!(peer_refresh_interval(&peer_cfg), None);
    }
}
