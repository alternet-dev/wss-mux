# Protocol

The wss-mux protocol runs over a single WebSocket connection. Every
frame is a JSON object with a `type` field. Frames are sent as
WebSocket text messages, one frame per message.

## Frame types

### `auth` (client → server)

First protocol frame on every connection. The server closes with
`4401` if it receives any other protocol frame type before auth succeeds,
regardless of the inbound rate limit. If the shared reply queue rejects
this close because it is full, the server attempts `1008`.

```json
{ "type": "auth", "token": "<signed-token>" }
```

The server validates the token signature and time claims. With the
signed-handshake configuration, the token is a JWT signed with **HS256**
or **Ed25519 (EdDSA)**; the accepted algorithm is pinned to the server's
configured key (the token's `alg` only selects which configured key, never
widening what is accepted). With OIDC configuration, the token must carry
a `kid` that selects a current JWK. Handshake tokens omit `aud`. Both
token types allow up to 30 seconds of clock difference for an optional
`nbf` claim and apply no clock allowance to `exp`. See `docs/embedding.md`
for key configuration.

- **Success**: connection enters the authenticated state. No ack frame
  is sent — the absence of a `close` is the ack.
- **Failure**: connection is closed with WebSocket close code `4401`
  ("unauthenticated"). An invalid token reports `auth failed`. Sending
  another frame before signing in reports `non-auth frame before auth`.
  Expired tokens use the `expired_token` error code.

### OIDC JWKS rotation

When OIDC validation is configured, the `auth` frame is validated against
the process's current cached JWKS. The cache has the following contract:

- **Refresh timing.** A fetch starts when the process starts. After every
  fetch attempt, whether it succeeded or failed, the process waits
  `WSS_MUX_OIDC_JWKS_REFRESH` seconds before the next attempt (300 seconds
  by default). The interval is therefore a delay after an attempt, not a
  cache-expiry deadline. Each instance refreshes independently.
- **Atomic replacement, no added grace.** A successful fetch atomically
  replaces the entire cached set; keys are not merged across responses.
  There is no separate grace-period setting. A token signed by a retired
  key remains eligible only until the next *successful* refresh on that
  instance publishes a set without that key, after which new `auth` frames
  using that `kid` fail even if the token has not expired.
- **Multiple active keys.** Every usable JWK in the current set is active.
  A token is accepted when its `kid` selects a current JWK and it satisfies
  the normal signature, algorithm, issuer, audience, and time-claim checks.
  This permits an issuer to publish old and new keys together during a
  rotation. Issuers must use a distinct `kid` for each active key.
  When present, `use` must be `sig` and `key_ops` must include `verify`.
  The server skips unusable keys individually and logs a warning with
  their `kid` when available. A nonempty response with no usable key
  counts as a failed fetch. An explicitly empty key list clears the cache.
- **Fetch failures.** A failed fetch does not clear or age out a
  previously successful cache; its keys remain usable indefinitely, subject
  to the token's own claim validation, until another fetch succeeds or the
  process restarts. When the cache is empty, `/ready` returns `503`.
  Discovery and JWKS requests each have a 5-second connect timeout, a
  10-second total timeout, and a 1 MiB response body limit. Exceeding any
  limit counts as a failed fetch.
- **Established connections.** JWKS changes affect future `auth` frames
  only. A connection authenticated before a refresh is not revalidated or
  disconnected when keys change.

See `docs/embedding.md` for the rotation procedure and configuration.

### `subscribe` (client → server)

Binds a subscription within the connection.

```json
{
  "type": "subscribe",
  "id": "sub-1",
  "stream": "chat_messages",
  "key": "room-42"
}
```

Fields:

- `id` — client-chosen subscription identifier, unique within the
  connection. Echoed back on every event delivered to this
  subscription so the client can demultiplex.
- `stream` — the stream name. Must exist in the manifest.
- `key` — optional. Omit to subscribe to all events on the stream;
  provide to narrow to one specific key value.

The server checks the connection's principals against the stream's
audience. A principal is admitted if it satisfies any audience entry:
an exact match, a trailing-`*` prefix match (`role:*` admits
`role:member`), or the bare `*` which admits any authenticated
connection (even one whose token carries no principals). A `*` anywhere
but a single trailing position is rejected at manifest load.

- **Success**: subscription is active. No ack frame.
- **Failure**: an `error` frame is returned with the appropriate code.
  No subscription is created. The connection stays open.

### `unsubscribe` (client → server)

Removes a subscription.

```json
{ "type": "unsubscribe", "id": "sub-1" }
```

Idempotent. No error if the subscription doesn't exist.

### `publish` (client → server)

WS-side publish: a connected client emits an event without dropping
back to HTTP `POST /events`. Useful for client-side use cases that
already have a WebSocket open (chat send, presence beacons, collab
edits) — the publish shares the connection with subscribe rather
than opening a parallel HTTP path.

```json
{
  "type": "publish",
  "id": "pub-1",
  "stream": "chat_messages",
  "key": "room-42",
  "payload": { "from": "alice", "text": "hello" }
}
```

Fields:

- `id` — client-chosen, opaque correlation identifier. Echoed back on
  any `error` frame so the client can match a failure to a specific
  publish call.
- `stream` — stream name. Must exist in the manifest.
- `key` — optional. Same semantics as `subscribe` and HTTP push.
- `payload` — forwarded verbatim, identical to HTTP push's payload.

The server checks the connection's principals against the stream's
`publish` audience (separate from the read-side `subscribe` audience).
Same matching rules: exact, trailing-`*` prefix, or bare `*`. Default-
deny when `publish` is absent from the manifest — opt-in per stream.

- **Success**: dispatched to local and peer subscribers. No ack frame —
  the publisher's own subscription (if any matches) receives the
  event through the normal event-frame path.
- **Failure**: an `error` frame is returned with `id` echoed. The
  connection stays open. Possible codes:
  - `unauthorized_publish` — principals do not intersect the
    stream's `publish` audience.
  - `unknown_stream` — stream not in the manifest.
  - `publish_payload_too_large` — payload exceeds the stream's
    `max_payload_bytes` (same cap HTTP push enforces).
  - `rate_limited` — per-source publish rate limit exceeded.

The publish path shares the same downstream fanout as HTTP `POST /events`
— same registry matching, same per-subscription queue, same relay
coalescing, same peer fanout. Source identity for the per-source rate
limit is the JWT's `sub` claim from the connection's auth frame.

### `event` (server → client)

Delivers an event to a matching subscription.

```json
{
  "type": "event",
  "id": "sub-1",
  "stream": "chat_messages",
  "key": "room-42",
  "payload": { "from": "alice", "text": "hello" }
}
```

`id` echoes the client's chosen subscription identifier. `payload` is
forwarded verbatim from the producer — `wss-mux` never inspects or
modifies it.

### `error` (server → client)

Reports a problem.

```json
{
  "type": "error",
  "code": "unauthorized_subscribe",
  "message": "principals do not intersect stream audience",
  "id": "sub-1"
}
```

`id` is included when the error pertains to a specific frame, absent
otherwise.

## Error codes

`code` is the machine-readable field clients use to handle errors.
The table lists every code a v1 server can send. Each code string, its
meaning, and its WebSocket close behavior are stable throughout v1.
`message` is human-readable diagnostic text and its wording may change.

| Code | When | WebSocket close behavior |
|---|---|---|
| `unknown_frame_type` | authenticated client sent an unrecognized `type` | close with `4400` |
| `bad_frame` | frame failed parsing or schema validation | close with `4400` |
| `unauthenticated` | non-auth frame before auth, auth failed, or sign-in deadline expired | close with `4401` |
| `expired_token` | auth token's `exp` claim has passed | close with `4401` |
| `unknown_stream` | subscribe or publish to a stream not in the manifest | keep open |
| `unauthorized_subscribe` | principals do not intersect stream audience | keep open |
| `unauthorized_publish` | principals do not intersect stream `publish` audience | keep open |
| `duplicate_subscription_id` | subscribe with an `id` already in use | keep open |
| `publish_payload_too_large` | publish payload exceeds the stream's `max_payload_bytes` | keep open |
| `rate_limited` | inbound frame rate, per-source publish rate, or per-connection subscription limit exceeded | keep open |
| `overflow` | a subscription exceeded its send-queue depth | keep open |

wss-mux reserves `4400` through `4499` for application error closes.
Every future application error close stays in that range. Unassigned
values have no defined meaning. A new assignment, or a change to an existing
assignment, requires a major release.

`rate_limited` is keep-open: the offending frame is dropped (not
processed), an `error` frame is returned (echoing the frame's `id`
when it has one), and the connection stays usable. The limiter is a
per-connection token bucket; see `WSS_MUX_INBOUND_RATE` /
`WSS_MUX_INBOUND_BURST` in `docs/embedding.md`. Rate limiting is off
when `WSS_MUX_INBOUND_RATE` is `0`.

`overflow` is keep-open and **per-subscription**. Each subscription
has an in-flight send-queue cap: the stream's manifest `queue_depth`
if set, otherwise the global `WSS_MUX_QUEUE_DEPTH` default. When a
subscription exceeds its cap (a consumer too slow for that stream's
event rate), only that subscription is dropped — an `error` frame
with `code: "overflow"` and the subscription's `id` is sent, the
subscription is removed server-side, and the connection and its other
subscriptions continue. A client that still wants the stream simply
`subscribe`s again. Before v0.4 a single slow subscription closed the
whole connection with WebSocket code `4429`; that connection-level
overflow close no longer exists.

A `queue_depth` of `0` at either scope means **unlimited** (explicit
opt-in): that subscription is never overflow-dropped for depth. A
global `WSS_MUX_QUEUE_DEPTH=0` makes the per-connection buffer
unbounded — no `overflow` is ever emitted, at the cost of the
per-connection memory bound (a stalled client can OOM the instance).
See `docs/embedding.md`.

## HTTP producer overload response

`POST /events` and `POST /events/batch` normally return `204 No
Content` after accepting an authenticated producer request. The
process-wide producer overload limiter is disabled by default. When an
operator enables it and its token bucket is empty, either endpoint
returns:

```http
503 Service Unavailable
Retry-After: <whole seconds>
Connection: close

overloaded
```

The request is rejected before envelope validation and dispatch: no
event from it reaches local subscribers or peer relay. `Retry-After`
is the ceiling of the time until one request token refills. `Connection:
close` asks HTTP/1.1 clients to release a keep-alive connection so a
retry can select another pod. The limiter applies only after producer
bearer authentication succeeds and does not apply to the internal
one-hop peer relay receipt endpoint.

This is an explicit operator opt-in. With the limiter disabled, no
overload response, extra headers, or producer-side rate gate exists.

## Connection lifecycle

```
        [WS upgrade]
             |
             v
      [awaiting auth] ----[non-auth frame, bad token, or timeout]----> [closed]
             |
             | valid auth
             v
      [authenticated, 0 subs] <----------------+
             |                                  |
             | subscribe (admit)                | unsubscribe
             v                                  |
      [authenticated, N subs] -----------------+
             |
             | client close / connection limit / shutdown
             v
          [closed]
```

A connection must sign in within `WSS_MUX_AUTH_TIMEOUT_SECS` (default
10 seconds, `0` disables). If the deadline expires, the server sends
`unauthenticated` and closes with `4401`. An authenticated connection
may hold up to `WSS_MUX_MAX_SUBSCRIPTIONS` subscriptions (default 256).
A subscribe refused at the limit receives `rate_limited` with its
request `id`. Existing subscriptions continue delivering events, and
unsubscribing makes room for another subscription.

### WebSocket limits and keepalive

- `WSS_MUX_MAX_FRAME_BYTES` bounds both individual WebSocket frames and
  reassembled messages (default 2 MiB). If either exceeds the limit,
  the server releases the connection's subscriptions and attempts to
  send `1009`. The entire WebSocket publish message must fit, even if
  the stream's `max_payload_bytes` is higher.
- One queue holds up to `WSS_MUX_MAX_SUBSCRIPTIONS + 64` control
  replies per connection (320 by default), including pending Pong
  flushes. A full set of manifest revocations fits alongside up to 64
  pending replies. When another reply arrives at a full queue, the
  server ends the connection and makes one immediate attempt to send
  `1008`.
- Socket writes use a `WSS_MUX_WRITE_TIMEOUT_SECS` deadline (default
  30 seconds, `0` disables), with the immediate `1008` attempt as an
  exception. The server ends the connection when a write misses its
  deadline. If the write timeout is disabled, the server makes one
  immediate attempt to send `1009`.
- The server sends a WebSocket Ping every `WSS_MUX_PING_INTERVAL_SECS`
  (default 30 seconds, `0` disables). It ends the connection after two
  intervals without inbound activity. Any inbound bytes count, including
  fragments of an unfinished message. Clients can stay idle by
  responding with WebSocket Pong frames.

## Token expiry behavior

The server checks the `exp` claim only at auth time. It does not
re-validate during the connection. The token's TTL effectively caps
how long any single connection can live before requiring a fresh
token.

Embedders should choose TTL with that tradeoff in mind:

- **Short TTL** (e.g. 1 minute): low replay window, frequent
  re-auth-and-reconnect. Good for sensitive deployments.
- **Long TTL** (e.g. 1 hour): stable connections, longer replay
  window if a token is leaked. Good for typical apps.

5 minutes is a reasonable default.

## Wire format

- One protocol frame per WebSocket message.
- WebSocket compression (`permessage-deflate`) is supported and
  recommended for production.
- The encoding is fixed per connection by the negotiated subprotocol
  (see below): JSON over text frames, or CBOR over binary frames.

### Binary framing (CBOR)

A connection that negotiates the `wss-mux.cbor` subprotocol carries
every frame as a CBOR (RFC 8949) binary message instead of UTF-8 JSON
text. The frame *shapes* are identical — same `auth`/`subscribe`/
`unsubscribe`/`event`/`error` fields — only the encoding differs. CBOR
is self-describing, so producers and clients need no shared schema.

The codec is per-connection and fixed at negotiation: on a CBOR
connection a text message is a wire-type mismatch and is rejected with
`bad_frame` (close `4400`); likewise a binary message on a JSON
(`wss-mux`) connection. `bad_frame` vs `unknown_frame_type` stays
distinguishable on both codecs (a well-formed CBOR map with an
unrecognized `type` is `unknown_frame_type`).

## Subprotocol negotiation

Clients send `Sec-WebSocket-Protocol` on the upgrade request with one
or both of:

- `wss-mux` — JSON text framing.
- `wss-mux.cbor` — CBOR binary framing.

If a client offers both, the server selects `wss-mux.cbor`. The
server MUST reject upgrades that don't negotiate a compatible
subprotocol (HTTP `400`).

The subprotocol identifier carries **no version** — wire-protocol
version is implicit in the server release (per the client/server
lockstep model) rather than negotiated. Breaking wire changes between
releases are documented in the CHANGELOG; clients pinned to a server
release are paired with a server that speaks the same wire.

## Manifest schema compatibility

The stream manifest is a versioned configuration contract, separate
from the WebSocket wire protocol. Its required top-level `version`
field is the manifest **schema** version, not the `wss-mux` release
version. A server accepts only schema versions it explicitly supports;
for example, the current parser accepts only `version: 1` and rejects
`version: 2` rather than guessing how to interpret it.

At v1.0 and later, manifest changes follow these SemVer rules:

- **Add an optional key** at the top level or inside a stream: minor
  version, provided its default preserves the behavior of manifests
  that omit it.
- **Add a required key; remove, rename, or change a key's type,
  meaning, default, or validation rules**: major version and a new
  manifest schema version.

When the server loads or reloads a version 1 manifest, it ignores
unknown keys at the top level and in stream entries. It logs one
warning per unknown key and includes the stream name for stream keys.
The server logs these warnings even if the decoded manifest fails
validation. Rejecting unknown keys at server load time requires a
new manifest schema version.

`wss-mux validate-manifest` and the Rust library's `Manifest::load`
reject unknown keys. Run `validate-manifest` with the target release
before deployment to catch misspelled options and keys that the target
release does not recognize. Upgrade every server to a release that
recognizes a new key before relying on that key.

## Internal peer interest protocol

Streams may opt into selective cross-instance relay in the manifest:

```yaml
version: 1
streams:
  - stream: chat_messages
    subscribe: [role:member]
    selective_relay: true
```

`selective_relay` defaults to `false`, preserving unconditional relay
for every existing manifest. When enabled, a peer's interest can suppress
an event or select it for delivery over pinned HTTPS with redirects disabled.
That transport also applies when the peer would have received the event through
ordinary broadcast.

When at least one local stream is selective, an instance periodically
asks each HTTPS peer with a single destination address for aggregate interest
using `POST /internal/interest`. The request and response are CBOR and use the
dedicated `WSS_MUX_PEER_INTEREST_AUTH_TOKEN` bearer. Startup rejects an
interest token equal to `WSS_MUX_PUSH_AUTH_TOKEN`,
`WSS_MUX_READ_AUTH_TOKEN`, or `WSS_MUX_HANDSHAKE_SIGNING_KEY` after
trimming whitespace for the comparison. The sender uses the same direct
HTTPS address for the advertisement and the relay of events selected by that
advertisement. DNS hostnames still supply the TLS identity. Both requests
ignore redirects. Broadcast events, events outside a snapshot's scope, and
events for which the receiver opted out use the ordinary relay client's
redirect policy. A batch with both kinds of delivery is split into consecutive
POSTs in event order within a direct producer batch or a coalesced flush.
Separate direct batches can overlap. At fixed-fleet startup, relay membership
excludes static IP entries that match the bound listener. During interest
discovery, a same-port HTTPS hostname whose resolved addresses all point at
the listener is ineligible for interest requests. That hostname uses ordinary
relay, which resolves it at delivery time. HTTP peers and HTTPS hostnames
with zero or multiple resolved addresses also receive unconditional broadcast.
The receiving TLS proxy forwards the request
with `X-Forwarded-Proto: https` over a loopback-only backend. Network-facing
HTTP listeners return 404 for this route. On the proxy path, an unset or
blank interest token yields 503 and senders broadcast.

Request:

```text
{ "streams": ["chat_messages", "tenant_events", "activity"] }
```

Response:

```text
{
  "streams": [
    { "stream": "chat_messages", "all_keys": true, "keys": [] },
    {
      "stream": "tenant_events",
      "all_keys": false,
      "keys": ["tenant-1", "tenant-2"]
    },
    { "stream": "activity", "broadcast": true, "all_keys": true, "keys": [] }
  ]
}
```

For a stream included in the request, an omitted entry has no local
subscribers. A sender treats a stream outside its most recent request as
unknown and relays to that peer. For requested streams outside its own
manifest opt-in, the responder returns `broadcast: true`, `all_keys: true`,
and empty `keys` regardless of local subscriptions. The `broadcast` flag takes
precedence over interest and keeps mixed manifests on ordinary broadcast
without disclosing demand. A receiver without a loaded manifest returns 503.
When `broadcast` is absent or `false`, `all_keys: true` is a selective
wildcard, such as one from a keyless subscription. For an exact-key
advertisement, an event is wanted only when its key appears in `keys`; a
keyless event is not wanted by key-specific subscriptions. Advertisements
contain no connection IDs, subscriber identities, or subscription counts.

The responder caps the CBOR response at 1 MiB and each key set at 4,096
distinct keys. If a stream's exact keys exceed either budget, its
advertisement uses `all_keys: true`. Other streams can still advertise
exact keys within the remaining budget. The responder returns 413 if
the requested stream names cannot fit within the reserved response budget.
The sender enforces the same 1 MiB limit before CBOR decoding. Missing,
oversized, invalid, unauthorized, or unreachable responses are treated
as unknown and fail open to unconditional relay.
This makes rolling upgrades and temporary coordination failures delivery-safe.

With selective streams active, the fixed-fleet worker waits up to
`WSS_MUX_PEER_DNS_REFRESH_SECS` after each completed round. A manifest change
can start the next round sooner. Each snapshot expires one refresh interval
after receipt, plus `WSS_MUX_PEER_RELAY_TIMEOUT_MS`.
Delivery falls back to ordinary broadcast when a snapshot expires.
`WSS_MUX_PEER_RELAY=off` disables outbound interest requests, including
manual refreshes. DNS lookup and request time add to the interval between
rounds. A new subscription can miss selective events until a later refresh
completes or the snapshot expires. An unsubscribe can leave stale interest and
cause unnecessary relay traffic to its peer without delivery to the removed
subscription. This staleness is part of the best-effort, at-most-once
peer-relay contract.

## Forward compatibility

Until v1.0, the protocol may break between minor versions. The
subprotocol identifier (`wss-mux` / `wss-mux.cbor`) stays stable —
each breaking change is communicated by a server release (and matching
client) rather than by bumping the subprotocol string. Clients pinned
to a release version are paired with a server that speaks the matching
wire.

At v1.0 the protocol becomes stable. Subsequent additions follow
these rules:

- **Adding a new frame type**: minor version. Old clients ignore
  unknown types if marked optional.
- **Adding a field to an existing frame**: minor version. Old
  clients ignore unknown fields.
- **Adding a new error code or error close-code assignment**: major
  version. The v1 error taxonomy is closed so typed clients may model it
  exhaustively.
- **Changing or removing anything**: major version.
