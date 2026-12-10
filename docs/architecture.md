# Architecture

A single binary built around a few small components.

```
         +-----------------+
         |   HTTP server   |  POST /events           (push)
         |                 |  POST /events/batch     (push)
         |                 |  GET  /events/:stream   (SSE read)
         +--------+--------+  GET  /health, /ready
                  |
                  v
         +-----------------+
         |   Dispatcher    |  events -> matching subscriptions
         +--------+--------+
                  |
                  v
         +-----------------+
         |    Registry     |  connections + subscriptions
         +--------+--------+   (WS and SSE bindings)
                  ^
                  |
         +-----------------+
         |    WS server    |  /stream
         |                 |  subscribe + publish + unsubscribe
         |                 |  per-connection task
         +-----------------+
```

**Unified dispatch.** HTTP `POST /events`, WS `publish`, WS `subscribe`,
and SSE `GET /events/:stream` all share the same dispatcher and the
same registry. A WS-published event takes the same code path
downstream as one pushed over HTTP; an SSE consumer registers a
subscription binding indistinguishable from a WS subscriber's. The
four wire surfaces differ only in framing — schema, audience
matching, per-subscription queue, and overflow semantics are one
implementation.

## Components

### HTTP server

Accepts producer pushes on `POST /events` and the batched
`POST /events/batch`. Bearer-token authenticated against a shared
secret. An optional `X-Producer-Id` becomes an opaque fairness key;
absent headers resolve to one shared identity. The header does not
authenticate a request and is not forwarded over peer relay. Validates the
event envelope, forwards to the dispatcher.
Stateless.

An optional process-wide token bucket can reject authenticated producer
requests before validation with `503`, a whole-second `Retry-After`,
and `Connection: close`. It is disabled by default and does not gate
internal peer relay receipts, so it adds no producer backpressure until
an operator explicitly configures it.

The configuration layer reserves `WSS_MUX_PUSH_RATE` and
`WSS_MUX_PUSH_BURST` for a future keyed producer-fairness limiter. This
release parses and validates those settings but does not construct a keyed
bucket, reject requests, or emit per-producer limiter metrics.

`GET /events/:stream` exposes the same event stream as a
Server-Sent Events response — the consumer story for backends that
don't want a long-lived WebSocket (a separate `presence_svc`, an
admin dashboard, a sidecar). Auth supports a shared bearer
(`WSS_MUX_READ_AUTH_TOKEN`, parallel to the producer token) or a
JWT whose principals intersect the stream's `subscribe` audience
(parallel to WS subscribe). Each SSE response registers a
subscription binding in the registry exactly as a WS subscribe
would; the dispatcher writes to it transparently. See
`docs/embedding.md` for the wire shape and auth matrix.

Also serves `/health` (200 if the process is alive) and `/ready`
(200 once the manifest is loaded and the WS listener is up).

### Dispatcher

Receives validated events from the HTTP server. For each event, looks
up the set of subscriptions matching the event's `stream` (and `key`,
if narrowed) in the registry. Each subscription has its own event
queue (sized at subscribe time from the stream's effective
`queue_depth`). The dispatcher sends a reference to the shared event
envelope over every subscription channel. WebSocket and SSE writers
serialize directly from the envelope.

The dispatcher does not block on slow consumers. A subscription that
cannot reserve a slot is dropped, and its `overflow` error uses the
control reply queue. If that queue is already full on a WebSocket
connection, the reply-queue limit ends the connection and releases its
remaining subscriptions.

### Registry

Concurrent map keyed by stream name. Each entry holds the set of
(connection-id, subscription-id, optional-key) bindings.

- Adding/removing a subscription: O(1) amortized.
- Dispatching an event: O(matching subscriptions).

For very large subscription sets, a future version may add a
secondary index keyed by `key` to accelerate keyed-dispatch. v0.1
scans linearly within a stream.

### WS server

Accepts WebSocket connections at `/stream`. For each connection:

- One reader task handles client frames (`auth`, `subscribe`,
  `unsubscribe`, `publish`).
  - On `subscribe`, the reader creates the subscription's channel
    and hands the receiver to the writer.
  - On `publish`, the reader audience-checks the stream's
    `publish` field, applies the per-stream payload cap and the
    optional per-source rate limit, then forwards the event to the
    dispatcher — the same code path HTTP `POST /events` uses.
- Each subscription has its own channel. One bounded control channel
  carries manifest revocations, closes, and other replies.
- The writer prioritizes control replies and uses a
  `tokio_stream::StreamMap` to merge event queues fairly. The reader and
  writer keep the receiver set inside the connection, and the
  dispatcher signals retirement through the subscription's channel.

When a subscription exceeds its send-queue depth, the server sends an
`error` frame with `code: overflow` (carrying that subscription's
`id`) and drops only that subscription; the connection stays open.
WS publish rejections (`unauthorized_publish`,
`publish_payload_too_large`, `rate_limited`) are likewise keep-open —
a single bad frame does not close the connection.

### Auth

Two pure-function checks:

1. **Token validation** at connection auth time. Signature + TTL.
   Signed-handshake tokens verify against the configured HS256 and/or
   Ed25519 key (`alg`-selected). The mutually-exclusive OIDC mode
   instead verifies the JWT against the issuer's JWKS by `kid` and
   pins `aud`; the JWKS is fetched and refreshed by a background task,
   so this check itself stays local.
2. **Audience intersection** at subscribe time. Connection's
   principals ∩ stream's audience. OIDC maps the token's groups claim
   to those principals; signed-handshake tokens carry them directly.

Neither makes a network call on the request path. Both read from the
connection's state plus the manifest — OIDC additionally from the
background-refreshed JWKS, never an inline fetch.

### Manifest

Loaded at startup from a YAML file. Validated:

- Version `1`.
- Every stream has a non-empty audience.
- No duplicate stream names.

**Hot-reload (`SIGHUP`).** Sending `SIGHUP` re-reads and re-validates the
manifest file. A successful reload atomically swaps the in-memory manifest
(stored behind a `tokio::sync::watch`, so reads stay cheap and connections
get a change signal). A failed reload (missing file, invalid schema) is
logged and metered (`wss_mux_manifest_reloads_total{result="error"}`) but
the previous manifest keeps serving — a bad edit never takes the process
down.

On reload, every connection re-validates its active subscriptions against
the new manifest. A subscription whose stream was removed, or whose
stream's audience no longer intersects the connection's principals, is
revoked: the client receives an `error` frame (`unknown_stream` or
`unauthorized_subscribe`, carrying the subscription `id`), the binding is
dropped from the registry, and `wss_mux_subscriptions_revoked_total` is
incremented. The connection itself stays open — unaffected subscriptions
on it keep working, and the client may re-subscribe.

## Concurrency model

- One Tokio task per WebSocket connection polls the reader and writer
  concurrently. A terminal socket error or connection limit cancels
  pending I/O and releases the connection's subscriptions. If the
  connection ends because a message or frame is too large, cleanup
  happens before the `1009` write is attempted.
- WebSocket token verification runs on Tokio's blocking pool, with at
  most one submitted job per available CPU. Time waiting for a worker
  counts toward the sign-in deadline, and a connection can close while
  its verifier is still running.
- One shared `Arc<Registry>` (using a concurrent map like `DashMap`).
- One `watch`-held `Arc<Manifest>` — immutable between `SIGHUP` reloads;
  a reload swaps the `Arc` atomically.
- HTTP and WebSocket share the listen port (the HTTP server upgrades
  on the WebSocket path).

No locks are held across awaits.

## Memory bounds

Each WebSocket connection can hold up to `WSS_MUX_MAX_SUBSCRIPTIONS`
active subscription records (default 256) and up to that many event
queue receivers. For bounded queues, the total number of queued event
references is bounded by the sum of the retained receivers' queue
depths. Include retired receivers that still hold buffered events after
their subscriptions are removed. Dropping a receiver releases its
buffered references. With the default subscription limit and all queue
depths set to 1,024, the event queues can hold up to 262,144 references
per connection. Fanout shares each event envelope across matching
subscriptions, and each queue entry carries its subscription ID.

The connection also holds up to `WSS_MUX_MAX_SUBSCRIPTIONS + 64` queued
control replies (default 320). Ordinary replies can use all free slots.
A full set of manifest revocations fits alongside up to 64 pending replies.

Inbound WebSocket frames and reassembled messages are capped by
`WSS_MUX_MAX_FRAME_BYTES` (default 2 MiB). That cap also bounds the
encoded input from which subscription IDs and reply IDs are parsed.
For a byte budget, include queue entry and ID storage, the distinct
queued payloads and their source-specific size limits, the event being
written, and the connection's read and write buffers. A global or
per-stream `queue_depth` of `0` allows an unbounded event queue for that
subscription.

`wss_mux_connections_limited_total` counts WebSocket connection
terminations by `limit`. Values are `max_frame_bytes`, `auth_timeout`,
`reply_queue`, `write_timeout`, and `ping_timeout`. A subscription
refusal keeps the connection open.

## What's NOT in the binary

- **Storage.** No database, no embedded KV.
- **Replicated state.** Instances share no subscription/connection
  identities, counts, or durable state. The cross-instance mechanism is
  peer-relay (v0.3): an instance relays a producer push once to its
  DNS-discovered peers so each fans out to its own clients —
  best-effort, one-hop, no gossip. Resolving no peers ⇒ inert
  (single-instance behavior). In v0.5 the relay can optionally coalesce:
  `WSS_MUX_RELAY_COALESCE_MS > 0` batches per-push relays through a
  bounded queue drained by a single **supervised** flush task (a
  panic is metered `wss_mux_relay_flush_restarts_total` and the task
  restarts), POSTing peers concurrently; `0` / no peers ⇒ inert. The
  flush SPOF is bounded to multi-instance deployments only. Fleet
  stream-sparsity is observable as
  `wss_mux_relay_events_unwanted_total` (peer-origin events with no
  local subscriber) over `wss_mux_relay_events_relayed_total`. See
  `docs/operations.md`. A stream can opt into selective relay: peers
  expose bounded, aggregate stream/key interest snapshots, and senders
  use them for up to one refresh interval plus one relay request timeout.
  When selective relay is active, the refresh loop waits for the configured
  interval or a manifest change after each round. Fixed fleets exclude static IP
  entries that match the listener at startup. Interest refresh checks same-port
  HTTPS hostnames for listener addresses and reuses the lookups to pin interest
  requests. Hostnames that resolve only to the listener stay on ordinary
  broadcast and receive no interest requests.
  These snapshots contain aggregate keys and stay in memory. Missing or
  expired data and receiver opt-outs use ordinary broadcast. The HTTPS client
  uses a dedicated peer-interest bearer distinct from the producer and SSE read tokens.
  A snapshot records its request scope; streams outside that scope fail open
  rather than looking unwanted.
  The counters are process-wide and unlabeled: the unwanted/relayed ratio
  measures aggregate waste, not a specific stream.
  `wss_mux_relay_events_skipped_total` counts aggregate event-peer
  deliveries suppressed by a known non-matching snapshot;
  `wss_mux_relay_interest_refresh_total{result}` cumulatively counts
  per-peer refresh attempts by result, not current snapshot availability.
- **Token issuance.** Only validation.
- **Producer adapters.** No Kafka consumer, no Redis subscriber.
- **TLS termination.** Client-edge TLS is done at the reverse proxy
  (peer-to-peer TLS is a separate, optional axis — see operations).

The default build links one piece of non-Rust code: `ring` (C +
assembly), pulled transitively for crypto (`jsonwebtoken` token
validation since v0.1, incl. Ed25519 + OIDC JWKS verification since
v0.4; `rustls` peer-TLS since v0.3, which also carries the OIDC JWKS
fetch). It needs no external service to run — OIDC, when enabled,
validates against the operator's existing identity provider.
