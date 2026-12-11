pub mod http;
pub mod metrics;
pub mod relay;
mod ws;

use self::metrics::Metrics;

use std::collections::{hash_map::Entry, BTreeSet, HashMap, HashSet};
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
use tokio::sync::{watch, Semaphore};

use crate::auth::{HandshakeVerifier, OidcVerifier};
use crate::config::Config;
use crate::connection::{event_channel, ConnId, ControlTx, Outbound, OutboundRx, OutboundTx};
use crate::envelope::EventEnvelope;
use crate::manifest::{Manifest, ManifestError};
use crate::peers::{
    PeerClientSettings, PeerUrl, Scheme, StaticInterestAddress, StaticInterestAddresses,
};
use crate::ratelimit::{PerSourceRateLimiter, PushOverloadLimiter};
use crate::registry::{Binding, Registry};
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

/// Shared state for the server's routes and event dispatcher.
/// The connection writer owns its control queue.
///
/// ```compile_fail
/// use wss_mux::server::AppState;
///
/// fn control_sender(state: &AppState, conn_id: u64) {
///     let _ = state.control_sender(conn_id);
/// }
/// ```
#[derive(Clone)]
pub struct AppState {
    inner: Arc<Inner>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum SubscribeError {
    #[error("subscription ID already in use")]
    DuplicateId,
    #[error("connection has reached its subscription limit")]
    LimitReached,
    #[error("connection is closed")]
    ConnectionClosed,
}

#[derive(Default)]
struct Connection {
    closing: bool,
    control: Option<ControlTx>,
    subscriptions: HashMap<String, Subscription>,
}

struct Subscription {
    tx: OutboundTx,
    cap: usize,
    stream: String,
}

pub(crate) struct MatchedSubscription {
    pub conn_id: ConnId,
    pub id: String,
    pub sender: Option<(OutboundTx, usize)>,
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
    // Bound the amount of WebSocket verification submitted to the blocking pool.
    ws_auth_slots: Arc<Semaphore>,
    registry: Registry,
    // Admission and teardown share the connection's map guard.
    connections: DashMap<ConnId, Connection>,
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
        config.validate_websocket_limits()?;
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
            let burst = if config.ws_publish_burst == 0 {
                Config::default_ws_publish_burst(config.ws_publish_rate_per_sec)
            } else {
                config.ws_publish_burst
            };
            Arc::new(PerSourceRateLimiter::new(
                burst,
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
                ws_auth_slots: Arc::new(Semaphore::new(
                    std::thread::available_parallelism().map_or(1, |count| count.get()),
                )),
                registry: Registry::new(),
                connections: DashMap::new(),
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

    /// Read-only view of the subscription bindings.
    /// Use [`Self::subscribe`] and [`Self::remove_sub_sender`] to update
    /// bindings, event queues, and active counts together.
    ///
    /// ```compile_fail
    /// use wss_mux::{registry::Binding, server::AppState};
    ///
    /// fn add_binding(state: &AppState) {
    ///     let binding = Binding { conn_id: 1, sub_id: "s1".into(), key: None };
    ///     let _ = state.registry().subscribe_if("events", binding, || Ok::<_, ()>(()));
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// use wss_mux::server::AppState;
    ///
    /// fn remove_binding(state: &AppState) {
    ///     state.registry().unsubscribe_if("events", 1, "s1", || true);
    /// }
    /// ```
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

    /// Register a connection and return its ID for subscription admission.
    pub fn open_connection(&self) -> ConnId {
        self.open_connection_with_control(None)
    }

    pub(crate) fn open_connection_with_control(&self, control: Option<ControlTx>) -> ConnId {
        let conn_id = self.inner.next_conn_id.fetch_add(1, Ordering::Relaxed);
        self.inner.connections.insert(
            conn_id,
            Connection {
                control,
                ..Connection::default()
            },
        );
        conn_id
    }

    #[cfg(test)]
    fn control_sender(&self, conn_id: ConnId) -> Option<ControlTx> {
        self.inner.connections.get(&conn_id)?.control.clone()
    }

    /// Look up a live subscription's event sender and configured queue depth.
    pub fn sub_sender(&self, conn_id: ConnId, sub_id: &str) -> Option<(OutboundTx, usize)> {
        let connection = self.inner.connections.get(&conn_id)?;
        let sub = connection.subscriptions.get(sub_id)?;
        Some((sub.tx.clone(), sub.cap))
    }

    /// Register a binding on an open connection and return its event receiver.
    /// Refuses IDs already in use on the connection and enforces its
    /// subscription limit before allocating a queue.
    pub fn subscribe(
        &self,
        stream: &str,
        binding: Binding,
        cap: usize,
    ) -> Result<OutboundRx, SubscribeError> {
        let conn_id = binding.conn_id;
        let id = binding.sub_id.clone();
        self.inner.registry.subscribe_if(stream, binding, || {
            // Different streams can hold different registry locks, so check
            // teardown, subscription IDs, and the limit under the connection guard.
            let Some(mut connection) = self.inner.connections.get_mut(&conn_id) else {
                return Err(SubscribeError::ConnectionClosed);
            };
            if connection.closing {
                return Err(SubscribeError::ConnectionClosed);
            }
            let subs = &mut connection.subscriptions;
            let at_limit = subs.len() >= self.config().max_subscriptions;
            let Entry::Vacant(slot) = subs.entry(id) else {
                return Err(SubscribeError::DuplicateId);
            };
            if at_limit {
                return Err(SubscribeError::LimitReached);
            }
            let (tx, rx) = event_channel(cap);
            slot.insert(Subscription {
                tx,
                cap,
                stream: stream.to_owned(),
            });
            self.metrics().subscriptions_active.inc();
            Ok(rx)
        })
    }

    pub(crate) fn matching_subscriptions(
        &self,
        stream: &str,
        key: Option<&str>,
    ) -> Vec<MatchedSubscription> {
        self.inner
            .registry
            .map_matches(stream, key, |binding| MatchedSubscription {
                conn_id: binding.conn_id,
                id: binding.sub_id.clone(),
                sender: self.sub_sender(binding.conn_id, &binding.sub_id),
            })
    }

    fn subscription_stream(&self, conn_id: ConnId, sub_id: &str) -> Option<String> {
        let connection = self.inner.connections.get(&conn_id)?;
        Some(connection.subscriptions.get(sub_id)?.stream.clone())
    }

    pub(crate) fn live_subscriptions(&self, conn_id: ConnId) -> Vec<(String, String, usize)> {
        let Some(connection) = self.inner.connections.get(&conn_id) else {
            return Vec::new();
        };
        connection
            .subscriptions
            .iter()
            .map(|(id, sub)| (id.clone(), sub.stream.clone(), sub.cap))
            .collect()
    }

    pub(crate) fn resize_subscription(
        &self,
        conn_id: ConnId,
        sub_id: &str,
        cap: usize,
    ) -> Option<OutboundRx> {
        let mut connection = self.inner.connections.get_mut(&conn_id)?;
        if connection.closing {
            return None;
        }
        let sub = connection.subscriptions.get_mut(sub_id)?;
        let (tx, rx) = event_channel(cap);
        sub.tx.retire();
        sub.tx = tx;
        sub.cap = cap;
        Some(rx)
    }

    /// Drop a subscription and release its registry binding and active count.
    pub fn remove_sub_sender(&self, conn_id: ConnId, sub_id: &str) {
        if let Some(stream) = self.subscription_stream(conn_id, sub_id) {
            self.discard_subscription(conn_id, sub_id, &stream, None, None);
        }
    }

    /// Retire the channel observed by a dispatch. A subscription may
    /// have already been replaced before the dispatch reaches this step.
    pub(crate) fn discard_subscription(
        &self,
        conn_id: ConnId,
        sub_id: &str,
        stream: &str,
        sender: Option<&OutboundTx>,
        reply: Option<Outbound>,
    ) -> bool {
        self.inner
            .registry
            .unsubscribe_if(stream, conn_id, sub_id, || {
                let Some(mut connection) = self.inner.connections.get_mut(&conn_id) else {
                    return false;
                };
                let Some(current) = connection.subscriptions.get(sub_id) else {
                    return false;
                };
                if sender.is_some_and(|sender| !current.tx.same_channel(sender))
                    || current.stream != stream
                {
                    return false;
                }
                let removed = connection
                    .subscriptions
                    .remove(sub_id)
                    .expect("subscription checked under the same guard");
                // Keep the overflow reply ordered before a new binding with this ID.
                if let (Some(reply), Some(control)) = (reply, &connection.control) {
                    let _ = control.try_send(reply);
                }
                removed.tx.retire();
                self.metrics().subscriptions_active.dec();
                true
            })
    }

    /// Drop a connection's control sender and all of its subscription senders.
    pub fn remove_connection(&self, conn_id: ConnId) {
        {
            let Some(mut connection) = self.inner.connections.get_mut(&conn_id) else {
                return;
            };
            if connection.closing {
                return;
            }
            connection.closing = true;
            connection.control = None;
        }
        // Release the connection guard before taking any registry lock.
        for (id, stream, _) in self.live_subscriptions(conn_id) {
            self.discard_subscription(conn_id, &id, &stream, None, None);
        }
        self.inner.connections.remove(&conn_id);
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
    let mut app = build_app(state.clone());
    if listener.local_addr()?.ip().to_canonical().is_loopback() {
        app = app.route(
            "/internal/interest",
            post(http::relay_interest).with_state(state),
        );
    }
    Ok(axum::serve(
        listener,
        app.into_make_service_with_connect_info(),
    ))
}

/// Build the application router, including the WebSocket upgrade at `/stream`.
/// To embed this server in another Axum application, merge this router into it.
/// The router also handles `GET` on `/health`, `/ready`, `/metrics`, and
/// `/events/:stream`, and `POST` on `/events`, `/events/batch`, and
/// `/internal/relay`. Axum panics when merged routes overlap, so remove or move
/// the host's own handlers for these routes and `GET /stream` before merging.
/// Use [`build_server`] for a loopback backend behind a same-host peer TLS terminator.
///
/// ```compile_fail
/// use wss_mux::server::ws::ws_route;
/// ```
pub fn build_app(state: AppState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route("/metrics", get(http::metrics))
        .route("/events", post(http::push_event))
        .route("/events/batch", post(http::push_batch))
        .route("/events/:stream", get(http::sse_read))
        .route("/internal/relay", post(http::relay_receive))
        .route("/stream", get(ws::ws_route))
        .with_state(state)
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
        use crate::connection::control_channel;
        let state = AppState::new(cfg());
        let (ctl, _ctl_rx) = control_channel(0, None);
        let conn_id = state.open_connection_with_control(Some(ctl));
        assert!(state.control_sender(conn_id).is_some());

        let subscribe = |id: &str, cap| {
            state
                .subscribe(
                    "events",
                    Binding {
                        conn_id,
                        sub_id: id.into(),
                        key: None,
                    },
                    cap,
                )
                .unwrap()
        };
        let _rx = subscribe("s1", 8);
        assert!(matches!(state.sub_sender(conn_id, "s1"), Some((_, 8))));

        state.remove_sub_sender(conn_id, "s1");
        assert!(state.sub_sender(conn_id, "s1").is_none());

        // Connection teardown drops control + any remaining sub senders.
        let _rx2 = subscribe("s2", 0);
        state.remove_connection(conn_id);
        assert!(state.control_sender(conn_id).is_none());
        assert!(state.sub_sender(conn_id, "s2").is_none());
    }

    #[test]
    fn connection_teardown_refuses_a_concurrent_subscription() {
        let state = AppState::new(cfg());
        let (control, _replies) = crate::connection::control_channel(1, None);
        let conn_id = state.open_connection_with_control(Some(control));
        let subscribe = |stream: &str| {
            state.subscribe(
                stream,
                Binding {
                    conn_id,
                    sub_id: stream.into(),
                    key: None,
                },
                1,
            )
        };
        let _existing = subscribe("existing").unwrap();

        std::thread::scope(|scope| {
            // Keep the existing binding locked until teardown has started.
            state.registry().map_matches("existing", None, |_| {
                // The late subscription must use a different registry shard.
                let late = (0..256)
                    .map(|n| format!("late-{n}"))
                    .find(|stream| state.registry().can_lock_stream_for_write(stream))
                    .expect("another registry shard is available");
                scope.spawn(|| state.remove_connection(conn_id));
                let deadline = Instant::now() + Duration::from_secs(1);
                while state.control_sender(conn_id).is_some() {
                    assert!(Instant::now() < deadline, "teardown did not start");
                    std::thread::yield_now();
                }
                assert!(state.inner.connections.get(&conn_id).unwrap().closing);
                assert!(matches!(
                    subscribe(&late),
                    Err(SubscribeError::ConnectionClosed)
                ));
                assert_eq!(state.registry().binding_count(&late), 0);
            });
        });
        assert_eq!(state.registry().binding_count("existing"), 0);
        assert_eq!(state.metrics().subscriptions_active.get(), 0);
        assert!(matches!(
            subscribe("after-close"),
            Err(SubscribeError::ConnectionClosed)
        ));
    }

    #[test]
    fn concurrent_callers_cannot_share_a_subscription_id() {
        use crate::dispatcher::{dispatch, EventOrigin};

        let state = AppState::new(cfg());
        for _ in 0..100 {
            let conn_id = state.open_connection();
            for streams in [["first", "second"], ["first", "first"]] {
                let start = std::sync::Barrier::new(2);
                let subscribe = |stream| {
                    start.wait();
                    let binding = Binding {
                        conn_id,
                        sub_id: "s".into(),
                        key: None,
                    };
                    state.subscribe(stream, binding, 8).map(|rx| (stream, rx))
                };
                let mut registered: Vec<(&str, OutboundRx)> = std::thread::scope(|scope| {
                    streams
                        .map(|stream| scope.spawn(move || subscribe(stream)))
                        .into_iter()
                        .filter_map(|caller| caller.join().unwrap().ok())
                        .collect()
                });
                assert_eq!(registered.len(), 1, "both callers registered the same ID");
                assert_eq!(state.metrics().subscriptions_active.get(), 1);

                for stream in ["first", "second"] {
                    dispatch(
                        &state,
                        EventEnvelope {
                            stream: stream.into(),
                            key: None,
                            payload: serde_json::Value::Null,
                        },
                        EventOrigin::Producer,
                    );
                }
                let (stream, mut rx) = registered.pop().unwrap();
                assert_eq!(rx.try_recv().unwrap().envelope().stream, stream);
                assert!(rx.try_recv().is_err(), "expected one event from {stream}");

                state.remove_sub_sender(conn_id, "s");
                assert_eq!(state.registry().binding_count("first"), 0);
                assert_eq!(state.registry().binding_count("second"), 0);
                assert_eq!(state.metrics().subscriptions_active.get(), 0);
            }
            state.remove_connection(conn_id);
        }
    }

    #[test]
    fn concurrent_callers_cannot_exceed_the_subscription_limit() {
        let mut config = cfg();
        config.max_subscriptions = 2;
        let state = AppState::new(config);
        let conn_id = state.open_connection();
        let subscribe = |stream: &str| {
            state.subscribe(
                stream,
                Binding {
                    conn_id,
                    sub_id: stream.into(),
                    key: None,
                },
                8,
            )
        };
        let _existing = subscribe("existing").unwrap();
        let start = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            let start = &start;
            let subscribe = &subscribe;
            ["first", "second"]
                .map(|stream| {
                    scope.spawn(move || {
                        start.wait();
                        subscribe(stream)
                    })
                })
                .map(|caller| caller.join().unwrap())
        });
        assert_eq!(results.iter().flatten().count(), 1);
        assert!(results
            .iter()
            .any(|result| matches!(result, Err(SubscribeError::LimitReached))));
        assert_eq!(state.metrics().subscriptions_active.get(), 2);
        assert_eq!(
            state.registry().binding_count("first") + state.registry().binding_count("second"),
            1
        );
        assert!(matches!(
            subscribe("existing"),
            Err(SubscribeError::DuplicateId)
        ));
        state.remove_sub_sender(conn_id, "existing");
        assert!(subscribe("replacement").is_ok());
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
