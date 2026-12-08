//! Peer discovery for cross-instance event relay.
//!
//! An instance that receives a producer push relays it once to its
//! discovered peers; every instance fans out to its own clients. This
//! module owns *discovery* — turning configuration into a concrete set
//! of peer base URLs — plus the relay HTTP client builder. It does
//! **not** perform the relay itself; that lives in the server layer
//! (`server::http`). Every piece here is free of `AppState` coupling so
//! it is unit testable in isolation.
//!
//! Sources, in priority order:
//! 1. `WSS_MUX_PEER_RELAY=off` — relay disabled entirely.
//! 2. static `WSS_MUX_PEERS` CSV — a fixed fleet, no DNS polling.
//! 3. `WSS_MUX_PEER_DNS` — an explicit FQDN, resolved on the refresh
//!    interval.
//! 4. composed `{service}.{namespace}.svc.{cluster_domain}` — the
//!    zero-config conventional k8s headless Service.
//!
//! Resolving nothing yields an empty peer set ⇒ behaviour is
//! byte-identical to a single instance.
//!
//! Layout: `url` (parsing + `PeerUrl`), `discovery` (FQDN / namespace /
//! DNS / self-exclusion), `client` (relay HTTP client). The
//! orchestration that ties them together (`discover`) lives here.

mod client;
mod discovery;
#[cfg(test)]
#[path = "../../tests/peers/static_discovery.rs"]
mod static_discovery_tests;
mod url;

pub(crate) use client::build_interest_client;
pub use client::build_relay_client;
pub use discovery::{
    compose_fqdn, exclude_self, os_source_ip, resolve_fqdn, resolve_namespace,
    SERVICEACCOUNT_NAMESPACE_PATH,
};
pub use url::{parse_peer_url, parse_static_peers, PeerUrl, PeerUrlError, Scheme};

use std::net::{IpAddr, SocketAddr};

use crate::config::PeerConfig;

/// Default headless Service name. The operations runbook ships a
/// `Service` named exactly this so the conventional deploy needs zero
/// peer configuration.
pub const DEFAULT_PEER_SERVICE: &str = "wss-mux-headless";

/// Default k8s cluster DNS domain.
pub const DEFAULT_CLUSTER_DOMAIN: &str = "cluster.local";

/// Default per-relay request timeout. In-cluster pod-to-pod RTT is
/// single-digit ms; 500ms is wide headroom for GC/scheduling jitter
/// while still cutting a degraded peer loose quickly.
pub const DEFAULT_RELAY_TIMEOUT_MS: u64 = 500;

/// Default DNS re-resolution interval. k8s propagates pod readiness in
/// ~1-2s and CoreDNS answers are cached/cheap, so a tight window beats
/// a long scale-up/down blind spot.
pub const DEFAULT_DNS_REFRESH_SECS: u64 = 3;

/// Pass a port to publish a static list as configured without looking up
/// hostnames. Pass the listener's socket address to exclude it from the list.
#[derive(Debug, Clone, Copy)]
pub struct DiscoveryListener {
    port: u16,
    bind_ip: Option<IpAddr>,
}

impl From<SocketAddr> for DiscoveryListener {
    fn from(addr: SocketAddr) -> Self {
        Self {
            port: addr.port(),
            bind_ip: Some(addr.ip()),
        }
    }
}

impl From<u16> for DiscoveryListener {
    fn from(port: u16) -> Self {
        Self {
            port,
            bind_ip: None,
        }
    }
}

/// Resolve the live peer set from configuration. Precedence: relay-off
/// ⇒ none; static list ⇒ use the configured URLs (exclude self if given a
/// socket address); explicit `peer_dns` ⇒ resolve;
/// otherwise compose the conventional headless-Service FQDN from the
/// resolved namespace and resolve that. DNS-discovered peers are plain
/// `http` (the in-cluster norm). Self is dropped via `probe`. `read_ns`
/// and `probe` are injected for testability.
pub async fn discover_with<R, P>(
    cfg: &PeerConfig,
    listener: impl Into<DiscoveryListener>,
    read_ns: R,
    probe: P,
) -> Vec<PeerUrl>
where
    R: FnOnce() -> Option<String>,
    P: Fn(IpAddr) -> Option<IpAddr>,
{
    if !cfg.relay_enabled {
        return Vec::new();
    }
    let listener = listener.into();
    if !cfg.static_peers.is_empty() {
        return exclude_static_self(&cfg.static_peers, listener, probe, |peer| {
            resolve_fqdn(&peer.host, peer.port)
        })
        .await;
    }
    let fqdn = match &cfg.peer_dns {
        Some(dns) => dns.clone(),
        None => match resolve_namespace(cfg.namespace_override.as_deref(), read_ns) {
            Some(ns) => compose_fqdn(&cfg.service, &ns, &cfg.cluster_domain),
            None => return Vec::new(),
        },
    };
    let resolved = resolve_fqdn(&fqdn, listener.port).await;
    exclude_self(resolved, probe)
        .into_iter()
        .map(|sa| PeerUrl {
            scheme: Scheme::Http,
            host: sa.ip().to_string(),
            port: sa.port(),
        })
        .collect()
}

/// Production discovery: real ServiceAccount-file namespace read and
/// real OS source-IP probe.
pub async fn discover(cfg: &PeerConfig, listener: impl Into<DiscoveryListener>) -> Vec<PeerUrl> {
    discover_with(
        cfg,
        listener,
        || std::fs::read_to_string(SERVICEACCOUNT_NAMESPACE_PATH).ok(),
        os_source_ip,
    )
    .await
}

/// Keep hostnames eligible until discovery resolves them. An IP literal
/// can identify the listener before the asynchronous lookup starts.
pub(crate) fn initial_static_peers(configured: &[PeerUrl], listener: SocketAddr) -> Vec<PeerUrl> {
    configured
        .iter()
        .filter(|peer| {
            peer.port != listener.port()
                || !peer
                    .host
                    .parse()
                    .is_ok_and(|ip| is_listener_ip(listener.ip(), ip, &os_source_ip))
        })
        .cloned()
        .collect()
}

fn is_listener_ip(bound: IpAddr, ip: IpAddr, probe: &impl Fn(IpAddr) -> Option<IpAddr>) -> bool {
    let bound = bound.to_canonical();
    let ip = ip.to_canonical();
    if bound.is_unspecified() {
        (bound.is_ipv6() || ip.is_ipv4()) && probe(ip) == Some(ip)
    } else {
        ip == bound
    }
}

async fn exclude_static_self<'a, F>(
    configured: &'a [PeerUrl],
    listener: DiscoveryListener,
    probe: impl Fn(IpAddr) -> Option<IpAddr>,
    resolve: impl Fn(&'a PeerUrl) -> F,
) -> Vec<PeerUrl>
where
    F: std::future::Future<Output = Vec<SocketAddr>>,
{
    let Some(bound) = listener.bind_ip else {
        return configured.to_vec();
    };
    let is_self = |ip| is_listener_ip(bound, ip, &probe);
    let mut peers = Vec::new();
    for peer in configured {
        if peer.port == listener.port {
            let local = match peer.host.parse::<IpAddr>() {
                Ok(ip) => is_self(ip),
                Err(_) => resolve(peer).await.iter().any(|addr| is_self(addr.ip())),
            };
            if local {
                continue;
            }
        }
        // Preserve the hostname for TLS and keep unresolved peers eligible.
        peers.push(peer.clone());
    }
    peers
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PeerConfig;

    #[tokio::test]
    async fn discover_relay_off_is_empty() {
        let cfg = PeerConfig {
            relay_enabled: false,
            static_peers: vec![PeerUrl {
                scheme: Scheme::Http,
                host: "a".into(),
                port: 1,
            }],
            ..PeerConfig::default()
        };
        let peers = discover_with(
            &cfg,
            8080,
            || panic!("ns read must not happen when relay is off"),
            |_| panic!("probe must not happen when relay is off"),
        )
        .await;
        assert!(peers.is_empty());
    }

    #[tokio::test]
    async fn static_addresses_bypass_cluster_dns() {
        let statics = vec![
            PeerUrl {
                scheme: Scheme::Http,
                host: "10.0.0.1".into(),
                port: 8080,
            },
            PeerUrl {
                scheme: Scheme::Https,
                host: "10.0.0.2".into(),
                port: 9090,
            },
        ];
        let cfg = PeerConfig {
            static_peers: statics.clone(),
            ..PeerConfig::default()
        };
        let peers = discover_with(
            &cfg,
            8080,
            || panic!("ns read must not happen for static peers"),
            |_| None,
        )
        .await;
        assert_eq!(peers, statics);
    }

    #[tokio::test]
    async fn discover_no_namespace_is_inert() {
        // No static, no peer_dns, no namespace override, file read fails
        // ⇒ nothing to compose ⇒ empty (single-instance-equivalent).
        let cfg = PeerConfig::default();
        let peers = discover_with(&cfg, 8080, || None, |_| None).await;
        assert!(peers.is_empty());
    }

    #[tokio::test]
    async fn discover_peer_dns_resolves_and_excludes_self() {
        // localhost resolves to loopback; the real probe reports loopback
        // as self ⇒ every resolved address is excluded ⇒ empty.
        let cfg = PeerConfig {
            peer_dns: Some("localhost".into()),
            ..PeerConfig::default()
        };
        let peers = discover_with(
            &cfg,
            8080,
            || panic!("ns read must not happen when peer_dns is set"),
            os_source_ip,
        )
        .await;
        assert!(peers.is_empty(), "loopback peers must be self-excluded");
    }

    #[tokio::test]
    async fn discover_composes_fqdn_from_namespace_and_is_inert_on_nxdomain() {
        // namespace present ⇒ composed FQDN is resolved. Pin the domain to
        // the RFC 6761 reserved `.invalid` TLD so the lookup is a fast,
        // deterministic NXDOMAIN (a real `.cluster.local` name triggers
        // slow resolver search retries). Empty result proves the compose
        // path is taken without error.
        let cfg = PeerConfig {
            namespace_override: Some("team-a".into()),
            cluster_domain: "invalid".into(),
            ..PeerConfig::default()
        };
        let peers = discover_with(
            &cfg,
            8080,
            || None,
            |_| Some("203.0.113.1".parse().unwrap()),
        )
        .await;
        assert!(peers.is_empty());
    }
}
