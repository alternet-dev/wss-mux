use crate::config::PeerConfig;
use crate::peers::{static_peer_is_listener, ListenerScope, PeerUrl};
use crate::server::AppState;
use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

#[cfg(test)]
#[path = "../../../tests/server/selective_discovery.rs"]
mod selective_discovery;

/// Both workers use the configured cadence. Disabling relay silences both.
fn peer_refresh_interval(peer_cfg: &PeerConfig) -> Option<std::time::Duration> {
    peer_cfg.relay_enabled.then_some(peer_cfg.dns_refresh)
}

/// Owns a peer discovery and interest refresh task. Dropping this handle
/// aborts the task, including when the enclosing serving task is canceled.
pub struct PeerRefresher(JoinHandle<()>);

impl PeerRefresher {
    /// Abort discovery and interest refresh. Cached advertisements expire
    /// on their normal schedule.
    pub fn abort(&self) {
        self.0.abort();
    }
}

impl Drop for PeerRefresher {
    fn drop(&mut self) {
        self.abort();
    }
}

/// Start discovery and outbound interest refresh for this listener.
/// Keep the returned handle for the lifetime of the server.
/// Use [`spawn_peer_refresher_on`] when the listening socket is available.
#[must_use = "dropping the peer refresher stops discovery and interest refresh"]
pub fn spawn_peer_refresher(state: AppState, listener: SocketAddr) -> Option<PeerRefresher> {
    spawn_peer_refresher_with_scope(state, listener.into())
}

/// Start discovery using the socket's actual IPv4 coverage for an IPv6 wildcard.
pub fn spawn_peer_refresher_on(
    state: AppState,
    listener: &TcpListener,
) -> std::io::Result<Option<PeerRefresher>> {
    Ok(spawn_peer_refresher_with_scope(
        state,
        ListenerScope::from_listener(listener)?,
    ))
}

fn spawn_peer_refresher_with_scope(
    state: AppState,
    listener: ListenerScope,
) -> Option<PeerRefresher> {
    let peer_cfg = &state.config().peers;
    let Some(refresh_interval) = peer_refresh_interval(peer_cfg) else {
        tracing::info!("peer relay disabled (WSS_MUX_PEER_RELAY=off)");
        return None;
    };
    let task = if peer_cfg.static_peers.is_empty() {
        // DNS discovery yields HTTP peers, which always receive broadcast.
        tokio::spawn(async move {
            let peer_cfg = &state.config().peers;
            loop {
                let peers = crate::peers::discover(peer_cfg, listener.address.port()).await;
                tracing::debug!(peers = peers.len(), "peer set refreshed");
                state.set_peers(peers);
                tokio::time::sleep(refresh_interval).await;
            }
        })
    } else {
        state.set_peers(
            peer_cfg
                .static_peers
                .iter()
                .filter(|peer| !static_peer_is_listener(peer, listener))
                .cloned()
                .collect(),
        );
        state.config().peer_interest_auth_token.as_ref()?;
        let timeout = peer_cfg.relay_timeout;
        tokio::spawn(refresh_static_peers(
            state,
            listener,
            refresh_interval,
            move |peer| {
                let peer = peer.clone();
                async move { super::resolve_peer_addresses(&peer, timeout).await }
            },
        ))
    };
    Some(PeerRefresher(task))
}

async fn refresh_static_peers<F>(
    state: AppState,
    listener: impl Into<ListenerScope>,
    refresh_interval: Duration,
    resolve: impl Fn(&PeerUrl) -> F,
) where
    F: Future<Output = Vec<SocketAddr>>,
{
    let listener = listener.into();
    let mut manifests = state.subscribe_manifest();
    loop {
        manifests.borrow_and_update();
        let selective = !state.relay_routing().selective_streams.is_empty();
        super::refresh_peer_interests_with(&state, listener, &resolve).await;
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
    fn static_peer_fleet_uses_configured_refresh_interval() {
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
