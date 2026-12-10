//! Outbound peer-relay: the relay wire batch, the per-push relay
//! decision, and (v0.5) the coalescing flush worker.

use axum::body::Bytes;
use axum::http::header;
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::ops::ControlFlow;
use std::sync::{Arc, OnceLock};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use crate::envelope::EventEnvelope;
use crate::manifest::Manifest;
use crate::peers::{
    os_source_ip, resolve_fqdn, static_interest_address, unique_peer_address, ListenerScope,
    PeerUrl, Scheme, StaticInterestAddress,
};
use crate::registry::Registry;
use crate::server::metrics::{RelayFailure, RelayFailureLabel, ReloadResult, ReloadResultLabel};
use crate::server::{AppState, CachedPeerInterest, RelayRouting};

mod discovery;
pub use discovery::{spawn_peer_refresher, spawn_peer_refresher_on, PeerRefresher};

#[cfg(test)]
#[path = "../../tests/server/relay_hot_path.rs"]
mod relay_hot_path;

/// Maximum exact keys advertised for one stream. Above this bound the
/// peer advertises `all_keys`, preserving delivery while bounding each
/// cached snapshot.
const MAX_INTEREST_KEYS_PER_STREAM: usize = 4096;
/// Shared CBOR response limit for peer-interest senders and receivers.
const MAX_INTEREST_RESPONSE_BYTES: usize = 1024 * 1024;

mod wire {
    use serde::{Deserialize, Serialize};

    // Receivers own their events. Senders can borrow a chunk or a selection
    // of its events. Both use this CBOR map.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct RelayBatch<Events> {
        pub events: Events,
    }
}

/// Internal relay body: a batch of already-canonical envelopes,
/// CBOR-encoded. Independent of the producer-facing `WSS_MUX_ENVELOPE_*`
/// config — peers exchange canonical envelopes, so receiving a relay
/// needs no envelope-path coupling. A single producer event relays as a
/// one-element batch so relay code stays uniform.
pub type RelayBatch = wire::RelayBatch<Vec<EventEnvelope>>;

/// Streams for which a sender wants aggregate peer interest. Keeping
/// this request explicit avoids advertising unused non-selective
/// streams and stays safe across mixed-manifest rolling deploys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct InterestRequest {
    pub(super) streams: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StreamInterest {
    stream: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    broadcast: bool,
    all_keys: bool,
    keys: Vec<String>,
}

/// Aggregate, identity-free subscription interest advertised by one
/// peer. An absent requested stream means that peer has no matching subscriber.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct InterestSnapshot {
    streams: Vec<StreamInterest>,
}

impl InterestSnapshot {
    pub(super) fn from_registry(
        registry: &Registry,
        manifest: &Manifest,
        requested: &[String],
    ) -> Option<Self> {
        let requested: std::collections::BTreeSet<_> = requested.iter().collect();
        // Reserve the response envelope (16 bytes) and space for each
        // stream map, field names, booleans, and CBOR headers (43 bytes
        // beyond the stream name). Every requested stream can then
        // advertise a wildcard or opt out even if earlier streams used the key budget.
        let mut key_bytes = requested
            .iter()
            .try_fold(MAX_INTEREST_RESPONSE_BYTES - 16, |remaining, stream| {
                remaining.checked_sub(43)?.checked_sub(stream.len())
            })?;
        let streams = requested
            .into_iter()
            .filter_map(|stream| {
                let broadcast = !manifest.stream(stream).is_some_and(|s| s.selective_relay);
                if !broadcast {
                    let interest =
                        registry.interest(stream, MAX_INTEREST_KEYS_PER_STREAM, key_bytes)?;
                    // A text item within the response limit has at most
                    // five bytes of CBOR framing in addition to its content.
                    let encoded_keys: usize = interest.keys.iter().map(|key| key.len() + 5).sum();
                    if let Some(remaining) = key_bytes.checked_sub(encoded_keys) {
                        key_bytes = remaining;
                        return Some(StreamInterest {
                            stream: stream.clone(),
                            broadcast,
                            all_keys: interest.all_keys,
                            keys: interest.keys,
                        });
                    }
                }
                Some(StreamInterest {
                    stream: stream.clone(),
                    broadcast,
                    all_keys: true,
                    keys: Vec::new(),
                })
            })
            .collect();
        Some(Self { streams })
    }

    /// Restrict an untrusted peer response to requested streams, sort
    /// and deduplicate keys, and collapse oversized data to fail-open
    /// wildcard interest.
    pub(super) fn sanitize(self, requested: &[String]) -> Self {
        use std::collections::{BTreeMap, BTreeSet};

        let requested: BTreeSet<&str> = requested.iter().map(String::as_str).collect();
        let mut merged: BTreeMap<String, StreamInterest> = BTreeMap::new();
        for mut interest in self.streams {
            if !requested.contains(interest.stream.as_str()) {
                continue;
            }
            interest.keys.sort();
            interest.keys.dedup();
            if interest.keys.len() > MAX_INTEREST_KEYS_PER_STREAM {
                interest.all_keys = true;
                interest.keys.clear();
            }
            let entry = merged
                .entry(interest.stream.clone())
                .or_insert_with(|| StreamInterest {
                    stream: interest.stream.clone(),
                    broadcast: false,
                    all_keys: false,
                    keys: Vec::new(),
                });
            if interest.broadcast || interest.all_keys {
                entry.broadcast |= interest.broadcast;
                entry.all_keys = true;
                entry.keys.clear();
            } else if !entry.all_keys {
                entry.keys.extend(interest.keys);
                entry.keys.sort();
                entry.keys.dedup();
                if entry.keys.len() > MAX_INTEREST_KEYS_PER_STREAM {
                    entry.all_keys = true;
                    entry.keys.clear();
                }
            }
        }
        Self {
            streams: merged.into_values().collect(),
        }
    }

    /// `None` means the receiver opted out and wants ordinary broadcast.
    pub(super) fn wants(&self, event: &EventEnvelope) -> Option<bool> {
        let Some(interest) = self
            .streams
            .iter()
            .find(|interest| interest.stream == event.stream)
        else {
            return Some(false);
        };
        if interest.broadcast {
            return None;
        }
        Some(
            interest.all_keys
                || event.key.as_ref().is_some_and(|key| {
                    interest
                        .keys
                        .binary_search_by(|candidate| candidate.as_str().cmp(key.as_str()))
                        .is_ok()
                }),
        )
    }
}

/// Fire-and-forget relay of a producer batch to discovered peers.
/// Selective streams may omit peers with a known non-matching interest
/// snapshot. Best-effort and never awaited by the request path:
/// backpressure or a degraded peer must never reach the producer. With
/// no peers it is a no-op ⇒ byte-identical to a single instance.
pub fn spawn_relay(state: &AppState, batch: RelayBatch) {
    if !state.config().peers.relay_enabled {
        return;
    }
    let routing = state.relay_routing();
    if routing.peers.is_empty() {
        return; // no peers ⇒ inert, byte-identical to single instance
    }
    state
        .metrics()
        .relay_events_relayed
        .inc_by(batch.events.len() as u64);

    if let Some(tx) = state.relay_tx() {
        // Coalescing on: enqueue; the flush task batches + POSTs.
        if tx.try_send(batch).is_err() {
            // Queue full (or closed) ⇒ drop this batch + meter. Never
            // inward backpressure (best-effort, at-most-once).
            state.metrics().relay_queue_dropped.inc();
        }
        return;
    }

    // Coalescing off: each push has its own task. Runs to a peer are
    // sent in order within that batch. Tasks for separate pushes can overlap.
    let state = state.clone();
    tokio::spawn(async move {
        let chunk = RelayChunk::new(&state, &batch.events, &routing);
        for peer in routing.peers.iter() {
            let _ = chunk.send_to(peer, false).await;
        }
    });
}

/// Refresh aggregate interest for the current peer set. Only the newest-started
/// round can update the cache. In that round, invalid, unavailable, or
/// non-success responses remove the cached entry and restore ordinary broadcast.
/// This also supports rolling upgrades where some peers lack the endpoint.
/// Pass the bound listener address to skip interest requests to that listener.
/// Use [`refresh_peer_interests_on`] when the listening socket is available.
pub async fn refresh_peer_interests(state: &AppState, listener: SocketAddr) {
    refresh_peer_interests_with_scope(state, listener.into()).await;
}

/// Refresh interest using the socket's actual IPv4 coverage for an IPv6 wildcard.
pub async fn refresh_peer_interests_on(
    state: &AppState,
    listener: &TcpListener,
) -> std::io::Result<()> {
    refresh_peer_interests_with_scope(state, ListenerScope::from_listener(listener)?).await;
    Ok(())
}

async fn refresh_peer_interests_with_scope(state: &AppState, listener: ListenerScope) {
    let timeout = state.config().peers.relay_timeout;
    refresh_peer_interests_with(state, listener, |peer| {
        let peer = peer.clone();
        async move { resolve_peer_addresses(&peer, timeout).await }
    })
    .await;
}

async fn refresh_peer_interests_with<F>(
    state: &AppState,
    listener: impl Into<ListenerScope>,
    resolve: impl Fn(&PeerUrl) -> F,
) where
    F: Future<Output = Vec<SocketAddr>>,
{
    if !state.config().peers.relay_enabled {
        return;
    }
    let generation = state.begin_interest_refresh();
    let routing = state.relay_routing();
    if routing.selective_streams.is_empty() || routing.peers.is_empty() {
        state.with_current_interest_refresh(generation, || state.clear_peer_interests());
        return;
    }
    let (Some(token), Some(client)) = (
        state.config().peer_interest_auth_token.as_deref(),
        state.interest_client(),
    ) else {
        state.with_current_interest_refresh(generation, || state.clear_peer_interests());
        return;
    };
    let request = InterestRequest {
        streams: routing.selective_streams.iter().cloned().collect(),
    };
    let mut body = Vec::new();
    if ciborium::into_writer(&request, &mut body).is_err() {
        state.with_current_interest_refresh(generation, || state.clear_peer_interests());
        return;
    }
    let body = Bytes::from(body);
    let listener = listener.into();
    let https_peers = routing
        .peers
        .iter()
        .filter(|peer| peer.scheme == Scheme::Https);
    let fetches = https_peers.map(|peer| {
        let body = body.clone();
        let streams = &request.streams;
        let resolve = &resolve;
        async move {
            let endpoint =
                peer_interest_endpoint(state, peer, client, listener, resolve, generation).await;
            let interest = match endpoint {
                Ok(Some((address, client))) => {
                    let response = client
                        .post(format!("{}/internal/interest", peer.base()))
                        .bearer_auth(token)
                        .header(header::CONTENT_TYPE, "application/cbor")
                        .body(body)
                        .send()
                        .await;
                    match response {
                        Ok(response)
                            if response.status().is_success()
                                && response.remote_addr() == Some(address) =>
                        {
                            bounded_interest_body(response)
                                .await
                                .and_then(|bytes| decode_interest_snapshot(&bytes))
                                .map(|snapshot| {
                                    CachedPeerInterest::new(snapshot, streams, address, client)
                                })
                        }
                        _ => None,
                    }
                }
                Ok(None) => {
                    state.with_current_interest_refresh(generation, || {
                        state.set_peer_interest(peer, None);
                    });
                    return;
                }
                Err(error) => {
                    tracing::warn!(peer = %peer.base(), error = %error,
                        "could not build pinned peer interest client");
                    None
                }
            };
            let result = if interest.is_some() {
                ReloadResult::Ok
            } else {
                ReloadResult::Error
            };
            state.with_current_interest_refresh(generation, || {
                state.set_peer_interest(peer, interest);
            });
            state
                .metrics()
                .relay_interest_refresh
                .get_or_create(&ReloadResultLabel { result })
                .inc();
        }
    });
    join_all(fetches).await;
}

/// An advertisement can suppress delivery only to the endpoint that supplied
/// it. Resolve hostnames before querying and leave ambiguous DNS on broadcast.
async fn peer_interest_endpoint<F>(
    state: &AppState,
    peer: &PeerUrl,
    ip_client: &reqwest::Client,
    listener: ListenerScope,
    resolve: impl Fn(&PeerUrl) -> F,
    generation: u64,
) -> anyhow::Result<Option<(SocketAddr, reqwest::Client)>>
where
    F: Future<Output = Vec<SocketAddr>>,
{
    let Ok(url) = reqwest::Url::parse(&peer.base()) else {
        return Ok(None);
    };
    let Some(host) = url.host_str() else {
        return Ok(None);
    };
    let discovered = static_interest_address(peer, listener, os_source_ip, &resolve).await;
    if state
        .with_current_interest_refresh(generation, || {
            state.set_static_interest_address(peer, discovered);
        })
        .is_none()
    {
        return Ok(None);
    }
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
        return Ok((discovered != Some(StaticInterestAddress::Listener))
            .then(|| (SocketAddr::new(ip, peer.port), ip_client.clone())));
    }

    let address = match discovered {
        Some(StaticInterestAddress::Remote(address)) => address,
        Some(StaticInterestAddress::Listener | StaticInterestAddress::Unpinnable) => {
            return Ok(None)
        }
        None => {
            let Some(address) = unique_peer_address(&resolve(peer).await) else {
                return Ok(None);
            };
            address
        }
    };
    let Some(cached_client) = state.with_current_interest_refresh(generation, || {
        let cached = state.peer_interest(peer)?;
        if cached.address == address {
            return Some(cached.client.clone());
        }
        state.set_peer_interest(peer, None);
        None
    }) else {
        return Ok(None);
    };
    let client = match cached_client {
        Some(client) => client,
        None => state
            .inner
            .peer_client_settings
            .build_interest_client(Some((host, address)))?,
    };
    Ok(Some((address, client)))
}

fn decode_interest_snapshot(mut bytes: &[u8]) -> Option<InterestSnapshot> {
    let snapshot = ciborium::from_reader(&mut bytes).ok()?;
    bytes.is_empty().then_some(snapshot)
}

async fn resolve_peer_addresses(peer: &PeerUrl, timeout: std::time::Duration) -> Vec<SocketAddr> {
    let Ok(url) = reqwest::Url::parse(&peer.base()) else {
        return Vec::new();
    };
    let Some(host) = url.host_str() else {
        return Vec::new();
    };
    tokio::time::timeout(timeout, resolve_fqdn(host, peer.port))
        .await
        .unwrap_or_default()
}

/// Read a successful interest response without letting a discovered peer
/// force an unbounded allocation. `Content-Length` is only an early exit;
/// the streamed byte count is the enforced limit.
async fn bounded_interest_body(mut response: reqwest::Response) -> Option<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|length| length > MAX_INTEREST_RESPONSE_BYTES as u64)
    {
        return None;
    }

    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if body
            .len()
            .checked_add(chunk.len())
            .map_or(true, |length| length > MAX_INTEREST_RESPONSE_BYTES)
        {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    Some(body)
}

/// Spawn the relay flush task. No-op if coalescing is off (rx
/// absent). The loop body is panic-free by construction (every
/// network/encode error is metered, no `unwrap`s on the hot path),
/// so no in-process supervisor is needed. If the task does ever die,
/// `Sender::try_send` will return `Closed` for every subsequent
/// producer push — `relay_queue_dropped_total` climbs and
/// `relay_sent_total` flatlines, which is the operator-visible signal.
pub fn spawn_relay_flusher(state: AppState) {
    let Some(mut rx) = state.take_relay_rx() else {
        return;
    };
    tokio::spawn(async move {
        relay_flush_loop(&state, &mut rx).await;
    });
}

/// Drain the relay queue, batching by window-or-size, until the
/// channel closes (all senders dropped ⇒ shutdown).
async fn relay_flush_loop(state: &AppState, rx: &mut mpsc::Receiver<RelayBatch>) {
    let window = std::time::Duration::from_millis(state.config().relay_coalesce_ms.max(1));
    let max_events = state.config().relay_coalesce_max_events.max(1);
    loop {
        let Some(first) = rx.recv().await else {
            return; // all senders dropped → exit cleanly
        };
        let mut pending: Vec<EventEnvelope> = first.events;
        let deadline = tokio::time::Instant::now() + window;
        while pending.len() < max_events {
            tokio::select! {
                _ = tokio::time::sleep_until(deadline) => break,
                maybe = rx.recv() => match maybe {
                    Some(b) => pending.extend(b.events),
                    None => break, // closed: flush what we have, then exit
                },
            }
        }
        flush_to_peers(state, pending, max_events).await;
        state.metrics().relay_flushes.inc();
        state.metrics().relay_queue_depth.set(rx.len() as i64);
        if rx.is_closed() && rx.is_empty() {
            return;
        }
    }
}

/// Finish all peer POSTs for one source chunk before encoding the next.
async fn flush_to_peers(state: &AppState, events: Vec<EventEnvelope>, max_events: usize) {
    let routing = state.relay_routing();
    if routing.peers.is_empty() {
        return;
    }
    let mut interruptions = HashMap::new();
    let mut remaining = events.as_slice();
    for chunk_events in events.chunks(max_events) {
        remaining = &remaining[chunk_events.len()..];
        let chunk = RelayChunk::new(state, chunk_events, &routing);
        let deliveries = routing.peers.iter().filter_map(|peer| {
            let earlier = interruptions.get(peer);
            if earlier == Some(&InterruptedRelay::Selective) {
                return None;
            }
            let ordinary_uncertain = earlier == Some(&InterruptedRelay::Ordinary);
            let chunk = &chunk;
            Some(async move { (peer, chunk.send_to(peer, ordinary_uncertain).await) })
        });
        for (peer, result) in join_all(deliveries).await {
            if let ControlFlow::Break(mut interruption) = result {
                if peer.scheme != Scheme::Https
                    || routing.selective_streams.is_empty()
                    || remaining.is_empty()
                {
                    continue;
                }
                // Preserve the peer's ordinary delivery path unless a run
                // uses the pin. Keep track of uncertainty in case refresh
                // introduces a pinned run while this flush is in flight.
                if interruption == InterruptedRelay::Ordinary
                    && chunk.has_pinned_delivery(peer, remaining)
                {
                    interruption = InterruptedRelay::Selective;
                }
                interruptions.insert(peer, interruption);
            }
        }
    }
}

/// Full deliveries share one encoding. Partial deliveries encode only the
/// matching events in this chunk and release their body after the POST.
/// Chunks without selective events skip peer interest lookups during delivery.
/// After an uncertain ordinary HTTPS POST, the flush can still check interest
/// to determine whether remaining events would use pinned delivery.
struct RelayChunk<'a> {
    state: &'a AppState,
    events: &'a [EventEnvelope],
    routing: &'a RelayRouting,
    has_selective_events: bool,
    broadcast: OnceLock<Option<Bytes>>,
}

struct RelayRun<'a> {
    events: Vec<&'a EventEnvelope>,
    pinned: bool,
}

struct FilteredDelivery<'a> {
    runs: Vec<RelayRun<'a>>,
    interest: Arc<CachedPeerInterest>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum InterruptedRelay {
    Ordinary,
    Selective,
}

impl<'a> RelayChunk<'a> {
    fn new(state: &'a AppState, events: &'a [EventEnvelope], routing: &'a RelayRouting) -> Self {
        let has_selective_events = !routing.selective_streams.is_empty()
            && events
                .iter()
                .any(|event| routing.selective_streams.contains(&event.stream));
        Self {
            state,
            events,
            routing,
            has_selective_events,
            broadcast: OnceLock::new(),
        }
    }

    fn broadcast_body(&self) -> Option<Bytes> {
        self.broadcast
            .get_or_init(|| encode_batch(self.state, self.events))
            .clone()
    }

    fn peer_interest(&self, peer: &PeerUrl) -> Option<Arc<CachedPeerInterest>> {
        if peer.scheme != Scheme::Https {
            return None;
        }
        // Discovery addresses determine which peers can supply a snapshot.
        // Without one, ordinary delivery resolves the peer at send time.
        self.state
            .peer_interest(peer)
            .filter(|interest| self.routing.accepts_interest(peer, interest.address))
    }

    fn has_pinned_delivery(&self, peer: &PeerUrl, events: &[EventEnvelope]) -> bool {
        !events.is_empty()
            && !self.routing.selective_streams.is_empty()
            && self.peer_interest(peer).is_some_and(|interest| {
                events.iter().any(|event| {
                    self.routing.selective_streams.contains(&event.stream)
                        && interest.wants(event) == Some(true)
                })
            })
    }

    fn filtered_delivery(&self, peer: &PeerUrl) -> Option<FilteredDelivery<'a>> {
        if !self.has_selective_events {
            return None;
        }
        let interest = self.peer_interest(peer)?;

        let mut runs: Vec<RelayRun<'_>> = Vec::new();
        let mut skipped = 0;
        for event in self.events {
            let mut pinned = false;
            if self.routing.selective_streams.contains(&event.stream) {
                match interest.wants(event) {
                    Some(false) => {
                        skipped += 1;
                        continue;
                    }
                    Some(true) => pinned = true,
                    None => {}
                }
            }
            // Preserve the order of retained events while giving each run
            // the transport appropriate for its routing decision.
            if let Some(run) = runs.last_mut().filter(|run| run.pinned == pinned) {
                run.events.push(event);
            } else {
                runs.push(RelayRun {
                    events: vec![event],
                    pinned,
                });
            }
        }
        if skipped != 0 {
            self.state.metrics().relay_events_skipped.inc_by(skipped);
        }
        Some(FilteredDelivery { runs, interest })
    }

    async fn send_to(
        &self,
        peer: &PeerUrl,
        ordinary_uncertain: bool,
    ) -> ControlFlow<InterruptedRelay> {
        if self.events.is_empty() {
            return ControlFlow::Continue(());
        }
        let ordinary = self.state.relay_client();
        let Some(delivery) = self.filtered_delivery(peer) else {
            if let Some(body) = self.broadcast_body() {
                self.post(peer, ordinary, body, InterruptedRelay::Ordinary)
                    .await?;
            }
            return ControlFlow::Continue(());
        };
        let interruption = if delivery.runs.iter().any(|run| run.pinned) {
            if ordinary_uncertain {
                return ControlFlow::Break(InterruptedRelay::Selective);
            }
            InterruptedRelay::Selective
        } else {
            InterruptedRelay::Ordinary
        };
        for run in delivery.runs {
            let client = if run.pinned {
                &delivery.interest.client
            } else {
                ordinary
            };
            let body = if run.events.len() == self.events.len() {
                self.broadcast_body()
            } else {
                encode_batch(self.state, &run.events)
            };
            if let Some(body) = body {
                self.post(peer, client, body, interruption).await?;
            }
        }
        ControlFlow::Continue(())
    }

    async fn post(
        &self,
        peer: &PeerUrl,
        client: &reqwest::Client,
        body: Bytes,
        interruption: InterruptedRelay,
    ) -> ControlFlow<InterruptedRelay> {
        let state = self.state;
        let token = &state.config().push_auth_token;
        let result = client
            .post(format!("{}/internal/relay", peer.base()))
            .bearer_auth(token)
            .header(header::CONTENT_TYPE, "application/cbor")
            .body(body)
            .send()
            .await;
        match result {
            Ok(resp) if resp.status().is_success() => {
                state.metrics().relay_sent.inc();
            }
            Ok(_) => {
                state
                    .metrics()
                    .relay_failed
                    .get_or_create(&RelayFailureLabel {
                        reason: RelayFailure::Status,
                    })
                    .inc();
            }
            Err(e) => {
                let reason = if e.is_timeout() {
                    RelayFailure::Timeout
                } else if e.is_connect() {
                    RelayFailure::Connect
                } else {
                    RelayFailure::Other
                };
                let delivery_uncertain = reason != RelayFailure::Connect;
                state
                    .metrics()
                    .relay_failed
                    .get_or_create(&RelayFailureLabel { reason })
                    .inc();
                if delivery_uncertain {
                    // The peer may still dispatch this POST. Stop this batch
                    // for that peer so later events cannot overtake it.
                    return ControlFlow::Break(interruption);
                }
            }
        }
        ControlFlow::Continue(())
    }
}

fn encode_batch<T: Serialize>(state: &AppState, events: &[T]) -> Option<Bytes> {
    let mut body = Vec::new();
    if ciborium::into_writer(&wire::RelayBatch { events }, &mut body).is_err() {
        state
            .metrics()
            .relay_failed
            .get_or_create(&RelayFailureLabel {
                reason: RelayFailure::Other,
            })
            .inc();
        return None;
    }
    Some(Bytes::from(body))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::peers::{PeerUrl, Scheme};

    fn coalescing_config() -> Config {
        let mut c = Config::new(
            "t".into(),
            crate::config::HandshakeKeyConfig {
                hs256_secret: Some("k".into()),
                ed25519_public_pem: None,
            },
            "p".into(),
        );
        c.peer_interest_auth_token = Some("interest".into());
        c.queue_depth = 8;
        c.inbound_rate_per_sec = 0;
        c.inbound_burst = 0;
        c.relay_coalesce_ms = 10;
        c.relay_queue_depth = 4;
        c
    }

    fn a_peer() -> PeerUrl {
        PeerUrl {
            scheme: Scheme::Http,
            host: "127.0.0.1".into(),
            port: 9,
        }
    }

    fn cache_interest(
        state: &AppState,
        peer: &PeerUrl,
        snapshot: InterestSnapshot,
        streams: &[String],
    ) {
        let address = SocketAddr::new(peer.host.parse().unwrap(), peer.port);
        let client = state.interest_client().unwrap().clone();
        state.set_peer_interest(
            peer,
            Some(CachedPeerInterest::new(snapshot, streams, address, client)),
        );
    }

    fn one_event_batch() -> RelayBatch {
        RelayBatch {
            events: vec![EventEnvelope {
                stream: "s".into(),
                key: None,
                payload: serde_json::json!({}),
            }],
        }
    }

    #[tokio::test]
    async fn enqueue_when_coalescing_on_and_peers_present() {
        let state = AppState::new(coalescing_config());
        let mut rx = state.take_relay_rx().expect("rx");
        state.set_peers(vec![a_peer()]);
        spawn_relay(&state, one_event_batch());
        let got = rx.try_recv().expect("a batch was enqueued");
        assert_eq!(got.events.len(), 1);
    }

    #[tokio::test]
    async fn no_peers_short_circuits_even_with_coalescing_on() {
        let state = AppState::new(coalescing_config());
        let mut rx = state.take_relay_rx().expect("rx");
        // No peers ⇒ peers().is_empty() ⇒ nothing enqueued.
        spawn_relay(&state, one_event_batch());
        assert!(rx.try_recv().is_err(), "no peers ⇒ inert, nothing enqueued");
    }

    #[tokio::test]
    async fn full_queue_drops_and_meters() {
        let state = AppState::new(coalescing_config()); // relay_queue_depth: 4
        let _rx = state.take_relay_rx().expect("rx"); // never drained
        state.set_peers(vec![a_peer()]);
        for _ in 0..10 {
            spawn_relay(&state, one_event_batch());
        }
        let body = state.metrics().encode();
        assert!(
            body.contains("wss_mux_relay_queue_dropped_total")
                && !body.contains("wss_mux_relay_queue_dropped_total 0"),
            "expected non-zero queue-full drops metered, got:\n{body}"
        );
    }

    #[tokio::test]
    async fn flush_loop_batches_until_size_cap_then_posts_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        let posts = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(AtomicUsize::new(0));
        let posts2 = posts.clone();
        let events2 = events.clone();

        let app = axum::Router::new().route(
            "/internal/relay",
            axum::routing::post(move |body: axum::body::Bytes| {
                let posts2 = posts2.clone();
                let events2 = events2.clone();
                async move {
                    let b: RelayBatch = ciborium::from_reader(body.as_ref()).unwrap();
                    posts2.fetch_add(1, Ordering::SeqCst);
                    events2.fetch_add(b.events.len(), Ordering::SeqCst);
                    axum::http::StatusCode::NO_CONTENT
                }
            }),
        );
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

        let mut c = coalescing_config();
        c.relay_coalesce_ms = 30;
        c.relay_coalesce_max_events = 3; // size cap forces an early flush
        c.relay_queue_depth = 64; // headroom for the 6-event burst
        let state = AppState::new(c);
        state.set_peers(vec![PeerUrl {
            scheme: Scheme::Http,
            host: peer_addr.ip().to_string(),
            port: peer_addr.port(),
        }]);
        spawn_relay_flusher(state.clone());

        for _ in 0..6 {
            spawn_relay(&state, one_event_batch());
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert_eq!(events.load(Ordering::SeqCst), 6, "all events delivered");
        let p = posts.load(Ordering::SeqCst);
        assert!((1..=3).contains(&p), "coalesced into few POSTs, got {p}");
        assert!(state
            .metrics()
            .encode()
            .contains("wss_mux_relay_flushes_total"));
    }

    #[test]
    fn relay_batch_cbor_roundtrips() {
        let batch = RelayBatch {
            events: vec![
                EventEnvelope {
                    stream: "chat_messages".into(),
                    key: Some("room-42".into()),
                    payload: serde_json::json!({"text": "hi"}),
                },
                EventEnvelope {
                    stream: "presence".into(),
                    key: None,
                    payload: serde_json::json!({"who": "alice"}),
                },
            ],
        };
        let mut buf = Vec::new();
        ciborium::into_writer(&batch, &mut buf).expect("cbor encode");
        let back: RelayBatch = ciborium::from_reader(&buf[..]).expect("cbor decode");
        assert_eq!(back, batch);
    }

    #[test]
    fn interest_snapshot_matches_wildcard_and_exact_keys() {
        let snapshot = InterestSnapshot {
            streams: vec![
                StreamInterest {
                    stream: "all".into(),
                    broadcast: false,
                    all_keys: true,
                    keys: vec![],
                },
                StreamInterest {
                    stream: "keyed".into(),
                    broadcast: false,
                    all_keys: false,
                    keys: vec!["a".into(), "b".into()],
                },
            ],
        };
        let event = |stream: &str, key: Option<&str>| EventEnvelope {
            stream: stream.into(),
            key: key.map(str::to_string),
            payload: serde_json::json!({}),
        };
        assert_eq!(snapshot.wants(&event("all", None)), Some(true));
        assert_eq!(snapshot.wants(&event("all", Some("anything"))), Some(true));
        assert_eq!(snapshot.wants(&event("keyed", Some("b"))), Some(true));
        assert_eq!(snapshot.wants(&event("keyed", Some("c"))), Some(false));
        assert_eq!(snapshot.wants(&event("keyed", None)), Some(false));
        assert_eq!(snapshot.wants(&event("missing", Some("a"))), Some(false));
    }

    #[test]
    fn sanitizing_oversized_peer_interest_fails_open() {
        let snapshot = InterestSnapshot {
            streams: vec![StreamInterest {
                stream: "s".into(),
                broadcast: false,
                all_keys: false,
                keys: (0..=MAX_INTEREST_KEYS_PER_STREAM)
                    .map(|i| format!("key-{i}"))
                    .collect(),
            }],
        }
        .sanitize(&["s".into()]);
        assert_eq!(snapshot.streams.len(), 1);
        assert!(snapshot.streams[0].all_keys);
        assert!(snapshot.streams[0].keys.is_empty());
    }

    #[tokio::test]
    async fn late_interest_response_cannot_restore_a_removed_peer() {
        let state = AppState::new(coalescing_config());
        let peer = PeerUrl {
            scheme: Scheme::Https,
            ..a_peer()
        };
        let streams = ["s".into()];
        state.set_peers(vec![peer.clone()]);
        cache_interest(&state, &peer, InterestSnapshot::default(), &streams);
        state.set_peers(vec![]);
        cache_interest(&state, &peer, InterestSnapshot::default(), &streams);
        state.set_peers(vec![peer.clone()]);
        assert!(state.peer_interest(&peer).is_none());
    }

    #[tokio::test]
    async fn chunk_filters_only_queried_selective_streams_per_https_peer() {
        let state = AppState::new(coalescing_config());
        let manifest = Manifest::from_str(
            r#"
version: 1
streams:
  - {stream: s, subscribe: [member], selective_relay: true}
  - {stream: broadcast, subscribe: [member]}
  - {stream: new, subscribe: [member], selective_relay: true}
"#,
            std::path::Path::new("test.yaml"),
        )
        .unwrap();
        let http = a_peer();
        let keyed = PeerUrl {
            scheme: Scheme::Https,
            ..a_peer()
        };
        let empty = PeerUrl {
            port: 10,
            ..keyed.clone()
        };
        let unknown = PeerUrl {
            port: 11,
            ..keyed.clone()
        };
        state.set_peers(vec![
            http.clone(),
            keyed.clone(),
            empty.clone(),
            unknown.clone(),
        ]);
        let scope = ["s".into(), "broadcast".into()];
        cache_interest(
            &state,
            &keyed,
            InterestSnapshot {
                streams: vec![StreamInterest {
                    stream: "s".into(),
                    broadcast: false,
                    all_keys: false,
                    keys: vec!["z".into(), "a".into(), "b".into()],
                }],
            },
            &scope,
        );
        cache_interest(&state, &empty, InterestSnapshot::default(), &scope);
        cache_interest(&state, &http, InterestSnapshot::default(), &scope);
        assert!(state.peer_interest(&http).is_none());

        let events: Vec<_> = [
            ("s", "z"),
            ("s", "x"),
            ("broadcast", "x"),
            ("new", "x"),
            ("s", "a"),
        ]
        .into_iter()
        .map(|(stream, key)| EventEnvelope {
            stream: stream.into(),
            key: Some(key.into()),
            payload: serde_json::Value::Null,
        })
        .collect();
        state.set_manifest(manifest);
        let routing = state.relay_routing();
        let chunk = RelayChunk::new(&state, &events, &routing);
        let keyed = chunk.filtered_delivery(&keyed).unwrap().runs;
        assert_eq!(keyed.len(), 3);
        assert!(keyed[0].pinned);
        assert_eq!(keyed[0].events, [&events[0]]);
        assert!(!keyed[1].pinned);
        assert_eq!(keyed[1].events, [&events[2], &events[3]]);
        assert!(keyed[2].pinned);
        assert_eq!(keyed[2].events, [&events[4]]);
        let empty = chunk.filtered_delivery(&empty).unwrap().runs;
        assert_eq!(empty.len(), 1);
        assert!(!empty[0].pinned);
        assert_eq!(empty[0].events, [&events[2], &events[3]]);
        assert!(chunk.filtered_delivery(&http).is_none());
        assert!(chunk.filtered_delivery(&unknown).is_none());
        let body = chunk.broadcast_body().unwrap();
        assert_eq!(
            ciborium::from_reader::<RelayBatch, _>(body.as_ref())
                .unwrap()
                .events,
            events
        );
        assert_eq!(state.metrics().relay_events_skipped.get(), 4);
        assert_eq!(body.as_ptr(), chunk.broadcast_body().unwrap().as_ptr());
    }

    #[tokio::test]
    async fn failed_interest_refresh_clears_snapshot_to_fail_open() {
        let mut config = coalescing_config();
        config.relay_coalesce_ms = 0;
        let state = AppState::new(config);
        state.set_manifest(
            crate::manifest::Manifest::from_str(
                "version: 1\nstreams:\n  - stream: s\n    subscribe: [role:x]\n    selective_relay: true\n",
                std::path::Path::new("test.yaml"),
            )
            .expect("manifest"),
        );
        let peer = PeerUrl {
            scheme: Scheme::Https,
            ..a_peer()
        };
        state.set_peers(vec![peer.clone()]);
        cache_interest(&state, &peer, InterestSnapshot::default(), &["s".into()]);
        assert!(state.peer_interest(&peer).is_some());

        refresh_peer_interests(&state, state.config().listen_addr).await;
        assert!(state.peer_interest(&peer).is_none());
        assert!(state
            .metrics()
            .encode()
            .contains("wss_mux_relay_interest_refresh_total{result=\"error\"} 1"));
    }

    #[tokio::test]
    async fn oversized_chunked_interest_body_is_rejected() {
        use axum::body::{Body, Bytes};
        use axum::routing::post;
        use axum::Router;
        use std::convert::Infallible;

        let chunks = vec![
            Ok::<_, Infallible>(Bytes::from(vec![0; MAX_INTEREST_RESPONSE_BYTES / 2])),
            Ok::<_, Infallible>(Bytes::from(vec![0; (MAX_INTEREST_RESPONSE_BYTES / 2) + 1])),
        ];
        let app = Router::new().route(
            "/internal/interest",
            post(move || {
                let chunks = chunks.clone();
                async move { Body::from_stream(futures_util::stream::iter(chunks)) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listen");
        let addr = listener.local_addr().expect("address");
        tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
        let response = reqwest::Client::new()
            .post(format!("http://{addr}/internal/interest"))
            .send()
            .await
            .expect("chunked response");
        assert!(bounded_interest_body(response).await.is_none());
    }
}
