use crate::config::PeerConfig;
use crate::peers::PeerUrl;
use crate::server::AppState;
use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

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
    let peer_cfg = &state.config().peers;
    let Some(refresh_interval) = peer_refresh_interval(peer_cfg) else {
        tracing::info!("peer relay disabled (WSS_MUX_PEER_RELAY=off)");
        return None;
    };
    if peer_cfg.static_peers.is_empty() {
        // DNS discovery yields HTTP peers, which always receive broadcast.
        return Some(tokio::spawn(async move {
            let peer_cfg = &state.config().peers;
            loop {
                let peers = crate::peers::discover(peer_cfg, listener.port()).await;
                tracing::debug!(peers = peers.len(), "peer set refreshed");
                state.set_peers(peers);
                tokio::time::sleep(refresh_interval).await;
            }
        }));
    }
    // IP literals can identify the listener without waiting for DNS.
    let peers = crate::peers::initial_static_peers(&peer_cfg.static_peers, listener);
    let check_hostnames = peers
        .iter()
        .any(|peer| peer.port == listener.port() && peer.host.parse::<std::net::IpAddr>().is_err());
    state.set_peers(peers);
    if !check_hostnames && state.config().peer_interest_auth_token.is_none() {
        return None;
    }
    let timeout = peer_cfg.relay_timeout;
    Some(tokio::spawn(refresh_static_peers(
        state,
        listener,
        refresh_interval,
        move |peer| {
            let peer = peer.clone();
            async move { super::resolve_peer_addresses(&peer, timeout).await }
        },
    )))
}

async fn refresh_static_peers<F>(
    state: AppState,
    listener: SocketAddr,
    refresh_interval: Duration,
    resolve: impl Fn(&PeerUrl) -> F,
) where
    F: Future<Output = Vec<SocketAddr>>,
{
    let mut manifests = state.subscribe_manifest();
    let has_interest_token = state.config().peer_interest_auth_token.is_some();
    let mut initial = true;
    loop {
        manifests.borrow_and_update();
        let selective = has_interest_token && !state.relay_routing().selective_streams.is_empty();
        if initial || selective {
            let (peers, addresses) = crate::peers::static_peers_for_listener(
                &state.config().peers.static_peers,
                listener,
                &resolve,
            )
            .await;
            state.set_peers(peers);
            initial = false;
            if selective {
                super::refresh_peer_interests_with(&state, &addresses).await;
            }
        }
        if !selective {
            state.clear_peer_interests();
        }
        if !has_interest_token {
            return;
        }
        tokio::select! {
            _ = tokio::time::sleep(refresh_interval), if selective => {}
            changed = manifests.changed() => if changed.is_err() { break; }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peers::Scheme;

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
