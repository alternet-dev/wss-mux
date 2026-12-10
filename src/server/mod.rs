pub mod http;
pub mod metrics;
pub mod relay;
pub mod ws;

use self::metrics::Metrics;

use std::collections::{BTreeSet, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{connect_info::IntoMakeServiceWithConnectInfo, ConnectInfo, State};
use axum::http::StatusCode;
use axum::middleware::AddExtension;
use axum::routing::{get, post};
use axum::Router;
use dashmap::DashMap;
use jsonwebtoken::jwk::JwkSet;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::auth::{HandshakeVerifier, OidcVerifier};
use crate::config::Config;
use crate::connection::{ConnId, OutboundTx};
use crate::envelope::EventEnvelope;
use crate::manifest::{Manifest, ManifestError};
use crate::peers::{
    PeerClientSettings, PeerUrl, Scheme, StaticInterestAddress, StaticInterestAddresses,
};
use crate::ratelimit::{PerSourceRateLimiter, PushOverloadLimiter};
use crate::registry::Registry;
use crate::server::relay::{InterestSnapshot, RelayBatch};

struct CachedPeerInterest {
    snapshot: InterestSnapshot,
    requested_streams: BTreeSet<String>,
    address: SocketAddr,
    client: reqwest::Client,
    received_at: tokio::time::Instant,
}

impl CachedPeerInterest {
    fn new(
        snapshot: InterestSnapshot,
        requested_streams: &[String],
        address: SocketAddr,
        client: reqwest::Client,
    ) -> Self {
        Self {
            snapshot: snapshot.sanitize(requested_streams),
            requested_streams: requested_streams.iter().cloned().collect(),
            address,
            client,
            received_at: tokio::time::Instant::now(),
        }
    }

    /// `None` means the stream was outside the request or the receiver
    /// opted out, so use ordinary broadcast rather than selective routing.
    fn wants(&self, event: &EventEnvelope) -> Option<bool> {
        if !self.requested_streams.contains(&event.stream) {
            return None;
        }
        self.snapshot.wants(event)
    }
}

#[derive(Clone, Default)]
struct RelayRouting {
    peers: Arc<Vec<PeerUrl>>,
    selective_streams: BTreeSet<String>,
    static_interest_addresses: StaticInterestAddresses,
}

impl RelayRouting {
    fn accepts_interest(&self, peer: &PeerUrl, address: SocketAddr) -> bool {
        self.static_interest_addresses
            .get(peer)
            .map_or(true, |known| {
                *known == StaticInterestAddress::Remote(address)
            })
    }
}

#[derive(Clone)]
pub struct AppState {
    inner: Arc<Inner>,
}

struct Inner {
    config: Config,
    // Swappable so SIGHUP can hot-reload. `watch` gives both a cheap
    // borrow() read on the dispatch/subscribe path and a change signal
    // connections subscribe to for re-validation.
    manifest_tx: watch::Sender<Option<Arc<Manifest>>>,
    // Each send takes one snapshot of membership and manifest opt-ins.
    routing: watch::Sender<Arc<RelayRouting>>,
    // Latest aggregate interest for each peer URL, paired with the
    // client bound to the address that advertised it. Missing or expired
    // interest falls back to broadcast on selective streams.
    peer_interests: DashMap<PeerUrl, Arc<CachedPeerInterest>>,
    // Coordinates publication between background and manual refresh rounds.
    interest_refresh_generation: Mutex<u64>,
    // All peer clients use the TLS material loaded at startup. DNS-pinned
    // clients are built during refresh and live alongside their snapshots.
    relay_client: reqwest::Client,
    interest_client: Option<reqwest::Client>,
    peer_client_settings: PeerClientSettings,
    // Built once at startup from the configured handshake key(s); a
    // bad key fails startup loudly. `None` when OIDC is configured
    // (issuer XOR handshake — there is no handshake key to build).
    handshake_verifier: Option<HandshakeVerifier>,
    // Built at startup when OIDC is configured (`Some` iff
    // `handshake_verifier` is `None` — issuer XOR handshake).
    oidc_verifier: Option<OidcVerifier>,
    // Cached OIDC JWKS, refreshed by `spawn_oidc_jwks_refresher`. Same
    // watch pattern as the manifest: cheap borrow() on the validate path,
    // single writer (the refresher / tests via set_jwks). Empty until
    // the first successful fetch (OIDC disabled ⇒ stays empty, inert).
    jwks_tx: watch::Sender<Arc<JwkSet>>,
    registry: Registry,
    // Per-connection control channel: connection-level frames, typed
    // closes, and the keep-open `overflow` error (sent here because the
    // overflowing subscription's own channel is the thing that's full).
    // Unbounded — these are low-volume and must never be shed.
    control: DashMap<ConnId, OutboundTx>,
    // One channel per (connection, subscription) — the (c) model. Value
    // is the sender plus the depth it was created with (`0` ⇒
    // unbounded) for the send-queue-depth metric. The dispatcher sends
    // events here; the writer drains a `StreamMap` of the receivers.
    sub_senders: DashMap<(ConnId, String), (OutboundTx, usize)>,
    next_conn_id: AtomicU64,
    metrics: Metrics,
    // Relay coalescing queue. `Some` only when peer-relay is enabled
    // AND WSS_MUX_RELAY_COALESCE_MS > 0. `accept_events` enqueues here;
    // the supervised flush task drains it. `None` ⇒ coalescing off,
    // relay spawned per push (pre-v0.5 behaviour).
    relay_tx: Option<tokio::sync::mpsc::Sender<RelayBatch>>,
    // Receiver, taken once by the flush-task spawner at startup.
    relay_rx: Mutex<Option<tokio::sync::mpsc::Receiver<RelayBatch>>>,
    // Per-source WS publish rate limiter. `Some` only when
    // `Config::ws_publish_rate_per_sec > 0`. `None` ⇒ no per-source
    // publish limiting (byte-identical pre-feature behaviour). The
    // idle-eviction sweep is spawned at startup when this is `Some`.
    ws_publish_limiter: Option<Arc<PerSourceRateLimiter>>,
    // One process-wide bucket for opt-in HTTP producer overload signaling.
    // `None` when disabled, which leaves the pre-feature push path intact.
    push_overload_limiter: Option<Arc<PushOverloadLimiter>>,
}

impl AppState {
    /// Fallible constructor: builds the relay HTTP client from the peer
    /// TLS config, so a bad CA/cert path fails startup loudly rather
    /// than silently degrading.
    pub fn try_new(mut config: Config) -> anyhow::Result<Self> {
        config.normalize_peer_interest_token()?;
        let peer_client_settings = PeerClientSettings::load(&config.peers)?;
        let relay_client = peer_client_settings.build_relay_client()?;
        let interest_client = config
            .peer_interest_auth_token
            .as_ref()
            .map(|_| peer_client_settings.build_interest_client(None))
            .transpose()?;
        // OIDC is mutually exclusive with the handshake key: build the
        // handshake verifier only when OIDC is not configured.
        let handshake_verifier = if config.oidc.is_none() {
            Some(HandshakeVerifier::new(
                config.handshake_keys.hs256_secret.as_deref(),
                config.handshake_keys.ed25519_public_pem.as_deref(),
            )?)
        } else {
            None
        };
        let oidc_verifier = config.oidc.as_ref().map(OidcVerifier::from_config);
        let (manifest_tx, _) = watch::channel(None);
        let (routing, _) = watch::channel(Arc::default());
        let (jwks_tx, _) = watch::channel(Arc::new(JwkSet { keys: Vec::new() }));
        let (relay_tx, relay_rx) = if config.peers.relay_enabled && config.relay_coalesce_ms > 0 {
            let (tx, rx) = tokio::sync::mpsc::channel(config.relay_queue_depth.max(1));
            (Some(tx), Mutex::new(Some(rx)))
        } else {
            (None, Mutex::new(None))
        };
        // The per-source publish limiter is built only when the feature
        // is configured. `rate == 0` ⇒ disabled and inert — no map, no
        // eviction task. The eviction task is spawned by `main.rs` when
        // this is `Some`, on a cadence of one-tenth `idle_ttl`.
        let ws_publish_limiter = (config.ws_publish_rate_per_sec > 0).then(|| {
            Arc::new(PerSourceRateLimiter::new(
                config.ws_publish_burst,
                config.ws_publish_rate_per_sec,
                config.ws_publish_idle_ttl,
            ))
        });
        let push_overload_limiter = (config.push_overload_rate_per_sec > 0).then(|| {
            // `push_overload_burst == 0` means the caller did not set it.
            // Apply the same "twice the rate" default that env parsing uses so
            // that programmatic callers get a working bucket, not a
            // zero-capacity one that rejects every request.
            let burst = if config.push_overload_burst == 0 {
                config.push_overload_rate_per_sec.saturating_mul(2)
            } else {
                config.push_overload_burst
            };
            Arc::new(PushOverloadLimiter::new(
                burst,
                config.push_overload_rate_per_sec,
            ))
        });
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                manifest_tx,
                routing,
                peer_interests: DashMap::new(),
                interest_refresh_generation: Mutex::new(0),
                relay_client,
                interest_client,
                peer_client_settings,
                handshake_verifier,
                oidc_verifier,
                jwks_tx,
                registry: Registry::new(),
                control: DashMap::new(),
                sub_senders: DashMap::new(),
                next_conn_id: AtomicU64::new(1),
                metrics: Metrics::default(),
                relay_tx,
                relay_rx,
                ws_publish_limiter,
                push_overload_limiter,
            }),
        })
    }

    /// Infallible constructor for tests and call sites with a known-good
    /// (default/plaintext) peer config.
    pub fn new(config: Config) -> Self {
        Self::try_new(config).expect("invalid server configuration")
    }

    pub fn metrics(&self) -> &Metrics {
        &self.inner.metrics
    }

    pub fn config(&self) -> &Config {
        &self.inner.config
    }

    /// Per-source WS publish rate limiter, `Some` only when the feature
    /// is configured (`Config::ws_publish_rate_per_sec > 0`). Held in an
    /// `Arc` so the publish handler can hand the same instance to the
    /// idle-eviction task at startup.
    pub fn ws_publish_limiter(&self) -> Option<&Arc<PerSourceRateLimiter>> {
        self.inner.ws_publish_limiter.as_ref()
    }

    /// Consume one token from the process-wide HTTP producer overload bucket.
    /// Returns `None` when the operator has not opted in (pushes are
    /// unlimited). Returns `Some(Ok(()))` when the request is admitted and
    /// `Some(Err(duration))` when the bucket is empty, where `duration` is
    /// the whole-second `Retry-After` value to include in the 503 response.
    fn check_push_overload(&self) -> Option<Result<(), Duration>> {
        let limiter = self.inner.push_overload_limiter.as_ref()?;
        Some(limiter.try_take(Instant::now()))
    }

    /// Current manifest snapshot. The returned `Arc` is independent of any
    /// concurrent hot-reload, so a holder (e.g. the dispatcher) can keep
    /// using it across a swap.
    pub fn manifest(&self) -> Option<Arc<Manifest>> {
        self.inner.manifest_tx.borrow().clone()
    }

    /// Install/replace the manifest. Called once at startup and again on
    /// each successful SIGHUP reload.
    pub fn set_manifest(&self, manifest: Manifest) {
        self.inner.manifest_tx.send_modify(|current| {
            if self.interest_client().is_some() {
                let streams = manifest
                    .streams
                    .iter()
                    .filter(|stream| stream.selective_relay)
                    .map(|stream| stream.name.clone())
                    .collect();
                self.inner.routing.send_modify(|routing| {
                    Arc::make_mut(routing).selective_streams = streams;
                });
            }
            *current = Some(Arc::new(manifest));
        });
    }

    /// A receiver connections `select!` on to re-validate their
    /// subscriptions when the manifest changes.
    pub fn subscribe_manifest(&self) -> watch::Receiver<Option<Arc<Manifest>>> {
        self.inner.manifest_tx.subscribe()
    }

    /// Current peer-set snapshot. Cheap `Arc` clone, independent of a
    /// concurrent discovery refresh.
    pub fn peers(&self) -> Arc<Vec<PeerUrl>> {
        self.inner.routing.borrow().peers.clone()
    }

    /// Replace the peer set (discovery refresh task, or tests). Also
    /// publishes the `wss_mux_peers_known` gauge so it tracks the live
    /// set from a single place.
    pub fn set_peers(&self, peers: Vec<PeerUrl>) {
        self.inner.routing.send_if_modified(|current| {
            if current.peers.as_slice() == peers {
                return false;
            }
            let current = Arc::make_mut(current);
            if !self.inner.peer_interests.is_empty()
                || !current.static_interest_addresses.is_empty()
            {
                let live: HashSet<_> = peers.iter().collect();
                self.inner
                    .peer_interests
                    .retain(|peer, _| live.contains(peer));
                current
                    .static_interest_addresses
                    .retain(|peer, _| live.contains(peer));
            }
            self.inner.metrics.peers_known.set(peers.len() as i64);
            current.peers = Arc::new(peers);
            true
        });
    }

    fn set_static_interest_address(&self, peer: &PeerUrl, address: Option<StaticInterestAddress>) {
        self.inner.routing.send_if_modified(|current| {
            if current.static_interest_addresses.get(peer).copied() == address
                || !current.peers.contains(peer)
            {
                return false;
            }
            let current = Arc::make_mut(current);
            if let Some(address) = address {
                current
                    .static_interest_addresses
                    .insert(peer.clone(), address);
            } else {
                current.static_interest_addresses.remove(peer);
            }
            let stale = self
                .inner
                .peer_interests
                .get(peer)
                .is_some_and(|interest| !current.accepts_interest(peer, interest.address));
            if stale {
                self.inner.peer_interests.remove(peer);
            }
            true
        });
    }

    fn relay_routing(&self) -> Arc<RelayRouting> {
        self.inner.routing.borrow().clone()
    }

    /// Install a peer's latest valid aggregate-interest snapshot, or
    /// remove it when refresh failed so selective routing fails open.
    fn set_peer_interest(&self, peer: &PeerUrl, interest: Option<CachedPeerInterest>) {
        if let Some(entry) = interest.filter(|_| peer.scheme == Scheme::Https) {
            // Hold the routing read lock through insertion so a completed
            // request cannot restore interest for a removed peer or stale pin.
            let routing = self.inner.routing.borrow();
            if routing.peers.contains(peer) && routing.accepts_interest(peer, entry.address) {
                self.inner
                    .peer_interests
                    .insert(peer.clone(), Arc::new(entry));
            }
        } else {
            self.inner.peer_interests.remove(peer);
        }
    }

    fn peer_interest(&self, peer: &PeerUrl) -> Option<Arc<CachedPeerInterest>> {
        let peers = &self.config().peers;
        // Give the next refresh one request timeout after its scheduled interval.
        let max_age = peers.dns_refresh.saturating_add(peers.relay_timeout);
        self.inner
            .peer_interests
            .get(peer)
            .filter(|entry| entry.received_at.elapsed() < max_age)
            .map(|entry| Arc::clone(&entry))
    }

    fn clear_peer_interests(&self) {
        self.inner.routing.send_if_modified(|current| {
            self.inner.peer_interests.clear();
            if current.static_interest_addresses.is_empty() {
                return false;
            }
            Arc::make_mut(current).static_interest_addresses.clear();
            true
        });
    }

    fn begin_interest_refresh(&self) -> u64 {
        let mut generation = self
            .inner
            .interest_refresh_generation
            .lock()
            .expect("interest refresh generation mutex");
        *generation = generation.wrapping_add(1);
        *generation
    }

    fn with_current_interest_refresh<T>(
        &self,
        generation: u64,
        update: impl FnOnce() -> T,
    ) -> Option<T> {
        let current = self
            .inner
            .interest_refresh_generation
            .lock()
            .expect("interest refresh generation mutex");
        (*current == generation).then(update)
    }

    /// Current OIDC JWKS snapshot. Cheap `Arc` clone, independent of a
    /// concurrent refresh.
    pub fn jwks(&self) -> Arc<JwkSet> {
        self.inner.jwks_tx.borrow().clone()
    }

    /// Replace the cached JWKS (refresher task, or tests). Publishes the
    /// `wss_mux_oidc_jwks_keys` gauge from one place.
    pub fn set_jwks(&self, jwks: JwkSet) {
        self.inner
            .metrics
            .oidc_jwks_keys
            .set(jwks.keys.len() as i64);
        self.inner.jwks_tx.send_replace(Arc::new(jwks));
    }

    /// The shared relay HTTP client (per-relay timeout + optional TLS).
    pub fn relay_client(&self) -> &reqwest::Client {
        &self.inner.relay_client
    }

    fn interest_client(&self) -> Option<&reqwest::Client> {
        self.inner.interest_client.as_ref()
    }

    fn build_pinned_interest_client(
        &self,
        host: &str,
        address: SocketAddr,
    ) -> anyhow::Result<reqwest::Client> {
        self.inner
            .peer_client_settings
            .build_interest_client(Some((host, address)))
    }

    /// Relay-coalescing sender (clone per enqueue). `None` means direct
    /// relay when enabled, or no relay when disabled.
    pub fn relay_tx(&self) -> Option<tokio::sync::mpsc::Sender<RelayBatch>> {
        self.inner.relay_tx.clone()
    }

    /// Take the relay-coalescing receiver. Returns `Some` at most once
    /// (the flush-task spawner owns it); `None` thereafter or when
    /// coalescing is disabled.
    pub fn take_relay_rx(&self) -> Option<tokio::sync::mpsc::Receiver<RelayBatch>> {
        self.inner.relay_rx.lock().expect("relay_rx mutex").take()
    }

    /// Load the manifest from `path` and swap it in. Returns the stream
    /// count on success. On failure the previous manifest is retained
    /// (the error is returned for the caller to log/meter).
    pub fn reload_manifest(&self, path: &Path) -> Result<usize, ManifestError> {
        let manifest = Manifest::load_for_server(path)?;
        let count = manifest.streams.len();
        self.set_manifest(manifest);
        Ok(count)
    }

    pub fn registry(&self) -> &Registry {
        &self.inner.registry
    }

    /// The handshake-token verifier built at startup from the
    /// configured HS256 / Ed25519 key(s). `None` when OIDC is
    /// configured instead (mutually exclusive).
    pub fn handshake_verifier(&self) -> Option<&HandshakeVerifier> {
        self.inner.handshake_verifier.as_ref()
    }

    /// The OIDC verifier, built at startup when `WSS_MUX_OIDC_ISSUER`
    /// is set (mutually exclusive with the handshake verifier).
    pub fn oidc_verifier(&self) -> Option<&OidcVerifier> {
        self.inner.oidc_verifier.as_ref()
    }

    pub fn next_conn_id(&self) -> ConnId {
        self.inner.next_conn_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Register the per-connection control sender (connection-level
    /// frames, typed closes, keep-open `overflow` errors).
    pub fn register_control(&self, conn_id: ConnId, tx: OutboundTx) {
        self.inner.control.insert(conn_id, tx);
    }

    /// The control sender for a connection, if it is still registered.
    pub fn control_sender(&self, conn_id: ConnId) -> Option<OutboundTx> {
        self.inner.control.get(&conn_id).map(|e| e.clone())
    }

    /// Register (or replace) the per-subscription event sender. Replace
    /// is used on a SIGHUP `queue_depth` change to swap in a
    /// freshly-sized channel; the old sender is dropped, which the
    /// writer observes and evicts.
    pub fn register_sub_sender(&self, conn_id: ConnId, sub_id: &str, tx: OutboundTx, cap: usize) {
        self.inner
            .sub_senders
            .insert((conn_id, sub_id.to_string()), (tx, cap));
    }

    /// The per-subscription sender and the depth it was built with
    /// (`0` ⇒ unbounded), if the subscription is still live.
    pub fn sub_sender(&self, conn_id: ConnId, sub_id: &str) -> Option<(OutboundTx, usize)> {
        self.inner
            .sub_senders
            .get(&(conn_id, sub_id.to_string()))
            .map(|e| e.clone())
    }

    /// Drop a subscription's sender (unsubscribe / revoke / overflow).
    /// Dropping it ends the receiver, so the writer evicts that
    /// subscription from its `StreamMap` on the next poll.
    pub fn remove_sub_sender(&self, conn_id: ConnId, sub_id: &str) {
        self.inner
            .sub_senders
            .remove(&(conn_id, sub_id.to_string()));
    }

    /// Tear the connection down: drop its control sender and every
    /// per-subscription sender. With all senders gone, the writer's
    /// control channel and `StreamMap` all close and it exits.
    pub fn remove_connection(&self, conn_id: ConnId) {
        self.inner.control.remove(&conn_id);
        self.inner.sub_senders.retain(|(c, _), _| *c != conn_id);
    }
}

/// Serve the ordinary HTTP routes. A loopback-only listener can also receive
/// the local TLS terminator's peer-interest requests.
pub async fn serve(listener: TcpListener, state: AppState) -> std::io::Result<()> {
    build_server(listener, state)?.await
}

/// The Axum server for a specific listener, with connection addresses
/// available to its handlers.
pub type Server = axum::serve::Serve<
    IntoMakeServiceWithConnectInfo<Router, SocketAddr>,
    AddExtension<Router, ConnectInfo<SocketAddr>>,
>;

/// Prepare a server that the caller can configure with Axum's graceful
/// shutdown hook. The interest route is mounted only for loopback binds,
/// and the resulting server owns the listener used for that check.
pub fn build_server(listener: TcpListener, state: AppState) -> std::io::Result<Server> {
    let mut app = routes();
    if listener.local_addr()?.ip().to_canonical().is_loopback() {
        app = app.route("/internal/interest", post(http::relay_interest));
    }
    Ok(axum::serve(
        listener,
        app.with_state(state).into_make_service_with_connect_info(),
    ))
}

/// HTTP routes suitable for an arbitrary listener. Use [`build_server`] for a
/// loopback backend behind a same-host peer TLS terminator.
pub fn build_app(state: AppState) -> Router {
    routes().with_state(state)
}

fn routes() -> Router<AppState> {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/metrics", get(http::metrics))
        .route("/events", post(http::push_event))
        .route("/events/batch", post(http::push_batch))
        .route("/events/:stream", get(http::sse_read))
        .route("/internal/relay", post(http::relay_receive))
        .route("/stream", get(ws::ws_handler))
}

async fn health() -> &'static str {
    "ok"
}

async fn ready(State(state): State<AppState>) -> (StatusCode, &'static str) {
    if state.manifest().is_none() {
        return (StatusCode::SERVICE_UNAVAILABLE, "not ready");
    }
    // With OIDC enabled, a never-fetched (empty) JWKS would 401 every
    // client — keep the pod out of rotation until keys are cached.
    if state.config().oidc.is_some() && state.jwks().keys.is_empty() {
        return (StatusCode::SERVICE_UNAVAILABLE, "not ready: oidc jwks");
    }
    (StatusCode::OK, "ready")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> Config {
        let mut c = Config::new(
            "t".into(),
            crate::config::HandshakeKeyConfig {
                hs256_secret: Some("k".into()),
                ed25519_public_pem: None,
            },
            "p".into(),
        );
        c.queue_depth = 8;
        c.inbound_rate_per_sec = 0;
        c.inbound_burst = 0;
        c
    }

    fn manifest(yaml: &str) -> Manifest {
        Manifest::from_str(yaml, Path::new("test.yaml")).expect("valid manifest")
    }

    #[test]
    fn sub_senders_and_control_register_and_remove() {
        use crate::connection::outbound_channel;
        let state = AppState::new(cfg());
        let (ctl, _ctl_rx) = outbound_channel(0);
        state.register_control(1, ctl);
        assert!(state.control_sender(1).is_some());

        let (tx, _rx) = outbound_channel(8);
        state.register_sub_sender(1, "s1", tx, 8);
        assert!(matches!(state.sub_sender(1, "s1"), Some((_, 8))));

        state.remove_sub_sender(1, "s1");
        assert!(state.sub_sender(1, "s1").is_none());

        // Connection teardown drops control + any remaining sub senders.
        let (tx2, _rx2) = outbound_channel(0);
        state.register_sub_sender(1, "s2", tx2, 0);
        state.remove_connection(1);
        assert!(state.control_sender(1).is_none());
        assert!(state.sub_sender(1, "s2").is_none());
    }

    #[test]
    fn relay_channel_absent_when_coalescing_off() {
        let state = AppState::new(cfg()); // cfg() has relay_coalesce_ms: 0
        assert!(state.relay_tx().is_none());
        assert!(state.take_relay_rx().is_none());
    }

    #[test]
    fn relay_channel_present_when_coalescing_on_and_rx_taken_once() {
        let mut c = cfg();
        c.relay_coalesce_ms = 10;
        // cfg()'s PeerConfig::default() has relay_enabled = true.
        let state = AppState::new(c);
        assert!(state.relay_tx().is_some());
        assert!(state.take_relay_rx().is_some(), "rx available once");
        assert!(state.take_relay_rx().is_none(), "rx taken only once");
    }

    #[test]
    fn manifest_starts_unset_then_set_and_is_swappable() {
        let state = AppState::new(cfg());
        assert!(state.manifest().is_none());

        state.set_manifest(manifest(
            "version: 1\nstreams:\n  - stream: a\n    subscribe: [role:x]\n",
        ));
        assert!(state.manifest().expect("set").stream("a").is_some());

        // A second set swaps — the old OnceLock would have errored here.
        state.set_manifest(manifest(
            "version: 1\nstreams:\n  - stream: b\n    subscribe: [role:y]\n",
        ));
        let m = state.manifest().expect("swapped");
        assert!(m.stream("a").is_none());
        assert!(m.stream("b").is_some());
    }

    #[test]
    fn reload_manifest_swaps_from_file_and_retains_old_on_error() {
        let state = AppState::new(cfg());
        let path = std::env::temp_dir().join(format!(
            "wss-mux-reload-{}-{}.yaml",
            std::process::id(),
            std::thread::current().name().unwrap_or("t")
        ));
        std::fs::write(
            &path,
            "version: 1\nstreams:\n  - stream: live\n    subscribe: [role:x]\n",
        )
        .expect("write fixture");

        let count = state.reload_manifest(&path).expect("reload ok");
        assert_eq!(count, 1);
        assert!(state.manifest().expect("loaded").stream("live").is_some());

        // Missing file: error surfaced, previous manifest retained.
        let missing = std::env::temp_dir().join("wss-mux-reload-absent-zzzz.yaml");
        assert!(state.reload_manifest(&missing).is_err());
        assert!(state.manifest().expect("retained").stream("live").is_some());

        let _ = std::fs::remove_file(&path);
    }
}
