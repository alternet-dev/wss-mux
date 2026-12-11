# wss-mux

A small, infrastructure-agnostic WebSocket multiplexer for server-driven
event fanout. Accepts events from a producer, fans them out to
authenticated WebSocket clients that hold multiplexed subscriptions
over a single connection.

```
producer ----push events----> wss-mux <----WebSocket---- clients
                                  |
                                  +- many subscriptions per client
                                  +- per-subscription audience check
                                  +- per-subscription overflow backpressure
```

## Why

A single WebSocket carries one logical channel. Real apps need many:
chat + presence + notifications, dashboards from several feeds, an
ops console with logs and alerts. Doing this naively means one
WebSocket per topic (wasteful, hits browser per-origin limits) or
inventing an ad-hoc multiplexing scheme on every project.

`wss-mux` is the multiplexing scheme, extracted. It also fans an event
out across every subscribed client, so the producer publishes once and
every viewer sees it.

## Core concepts (1-minute version)

- **Connection** — one WebSocket between a client and the mux.
- **Stream** — a named flow of events (e.g. `chat_messages`,
  `presence`). Streams are declared at startup.
- **Subscription** — a connection's binding to a stream (optionally
  narrowed by a key, e.g. one chat room).
- **Event** — a discrete message, produced externally, routed to
  matching subscriptions.
- **Frame** — a protocol message on a connection (`auth`,
  `subscribe`, `unsubscribe`, `event`, `error`).

Each connection multiplexes many subscriptions; each event fans out
across many connections. Two dimensions of multiplexing, one binary.

For depth, see [docs/concepts.md](docs/concepts.md).

## What it is — and isn't

It IS:
- A WebSocket multiplexer with declarative streams.
- A fanout broker for events from a producer (or producers).
- An audience-gated dispatcher (per-stream role check on subscribe).
- An at-most-once, non-replayable, ephemeral event tier.

It IS NOT:
- A message broker. Bring your own event source.
- A persistence layer. No durable subscriptions, no replay.
- An auth server. Bring your own token issuer (signed-handshake or OIDC).
- A bidirectional command transport.
- A presence service. (Add a stream for it and publish to that stream
  yourself.)

## Quick start

From source:

```bash
cargo build --release

# minimum config: shared secrets + a manifest file
WSS_MUX_PUSH_AUTH_TOKEN=<secret> \
WSS_MUX_HANDSHAKE_SIGNING_KEY=<secret> \
WSS_MUX_STREAMS_MANIFEST_PATH=./streams.yaml \
./target/release/wss-mux
```

Or via the prebuilt multi-arch container:

```bash
docker run --rm -p 8080:8080 \
  -e WSS_MUX_PUSH_AUTH_TOKEN=<secret> \
  -e WSS_MUX_HANDSHAKE_SIGNING_KEY=<secret> \
  -e WSS_MUX_STREAMS_MANIFEST_PATH=/etc/wss-mux/streams.yaml \
  -v $(pwd)/streams.yaml:/etc/wss-mux/streams.yaml:ro \
  ghcr.io/alternet-dev/wss-mux:latest
```

`streams.yaml`:

```yaml
version: 1
streams:
  - stream: chat_messages
    audience: [role:member]
  - stream: presence
    audience: [role:member]
```

Publish:

```bash
curl -X POST http://localhost:8080/events \
  -H "Authorization: Bearer <push-token>" \
  -H "Content-Type: application/json" \
  -d '{"stream":"chat_messages","key":"room-42","payload":{"text":"hi"}}'
```

Producers in an operator-controlled fleet may add `X-Producer-Id` as an
opaque fairness key; producers that omit it share the default identity. See
[embedding](docs/embedding.md#producer-identity) for its trust boundary and
validation rules.

Subscribe (client) — using the TypeScript SDK
([`@alternet/wss-mux-client`](clients/typescript/)):

```javascript
import { WssMuxClient } from "@alternet/wss-mux-client";
const client = new WssMuxClient({
  wssUrl: "ws://localhost:8080/stream",
  getToken: async () => "<jwt>",
});
await client.subscribe("chat_messages", "room-42", (event) => {
  console.log(event.payload);
});
// And publish back over the same connection:
await client.publish("chat_messages", "room-42", { text: "hi" });
```

The repo also ships a Rust SDK at [`clients/rust/`](clients/rust/)
(crates.io: `wss-mux-client`) with a symmetric API. Or, if you want
a backend that doesn't keep a long-lived WebSocket open at all,
read the same event stream over HTTP via SSE:

```bash
curl -N -H "Authorization: Bearer <read-token>" \
  http://localhost:8080/events/chat_messages
```

## Configuration

All configuration is environment variables, read once at startup.

| Var | Default | Meaning |
|---|---|---|
| `WSS_MUX_PUSH_AUTH_TOKEN` | — (required) | shared bearer secret for `POST /events*` |
| `WSS_MUX_PEER_INTEREST_AUTH_TOKEN` | — | fleet-wide bearer for HTTPS interest requests. Must differ from the push token, SSE read token, and HS256 signing key |
| `WSS_MUX_HANDSHAKE_SIGNING_KEY` | — | HS256 client-token secret; optional if an Ed25519 key is set |
| `WSS_MUX_HANDSHAKE_ED25519_PUBLIC_KEY` | — | Ed25519 (EdDSA) client-token public key, inline PEM |
| `WSS_MUX_HANDSHAKE_ED25519_PUBLIC_KEY_FILE` | — | path to the Ed25519 public-key PEM file (alternative to inline) |
| `WSS_MUX_OIDC_ISSUER` | — | OIDC issuer URL; enables OIDC token validation (mutually exclusive with the handshake keys) |
| `WSS_MUX_OIDC_AUDIENCE` | — | required when OIDC is enabled: the `aud` tokens must carry |
| `WSS_MUX_OIDC_DISCOVERY_URL` | — | discovery base; absent ⇒ uses `WSS_MUX_OIDC_ISSUER`. Lets the public iss diverge from the in-cluster endpoint (Keycloak BACKCHANNEL_DYNAMIC, etc.) |
| `WSS_MUX_OIDC_JWKS_URL` | — | explicit JWKS endpoint; absent ⇒ discovered from the discovery base |
| `WSS_MUX_OIDC_GROUPS_CLAIM` | `groups` | array claim mapped to principals |
| `WSS_MUX_OIDC_PRINCIPAL_PREFIX` | — | prefix applied to each group value (e.g. `role:`) |
| `WSS_MUX_OIDC_JWKS_REFRESH` | `300` | JWKS re-fetch interval (seconds) |
| `WSS_MUX_STREAMS_MANIFEST_PATH` | — (required) | path to the YAML stream manifest |
| `WSS_MUX_LISTEN_ADDR` | `0.0.0.0:8080` | bind address for HTTP + WebSocket |
| `WSS_MUX_QUEUE_DEPTH` | `1024` | default per-subscription send-queue depth; `0` = unlimited; per-stream `queue_depth` overrides |
| `WSS_MUX_ENVELOPE_STREAM_PATH` | `stream` | dotted path to the stream name in the push body |
| `WSS_MUX_ENVELOPE_KEY_PATH` | `key` | dotted path to the optional key |
| `WSS_MUX_ENVELOPE_PAYLOAD_PATH` | `payload` | dotted path to the payload |
| `WSS_MUX_INBOUND_RATE` | `50` | inbound client-frame rate (frames/sec/conn); `0` disables |
| `WSS_MUX_INBOUND_BURST` | `100` | inbound token-bucket capacity (burst) |
| `WSS_MUX_MAX_FRAME_BYTES` | `2097152` (2 MiB) | maximum inbound WebSocket frame and whole message size in bytes, including the publish envelope; must be positive |
| `WSS_MUX_AUTH_TIMEOUT_SECS` | `10` | seconds to authenticate after WebSocket upgrade; `0` disables |
| `WSS_MUX_WRITE_TIMEOUT_SECS` | `30` | deadline in seconds for WebSocket writes (`0` disables the deadline). The reply-queue `1008` close gets one immediate attempt |
| `WSS_MUX_PING_INTERVAL_SECS` | `30` | seconds between server Pings; closes after two intervals without inbound activity; `0` disables |
| `WSS_MUX_MAX_SUBSCRIPTIONS` | `256` | maximum subscriptions per WebSocket connection; must be positive |
| `WSS_MUX_PUSH_RATE` | `0` | reserved per-producer push-rate setting; parsed at startup but not enforced yet |
| `WSS_MUX_PUSH_BURST` | `min(2 × RATE, 4,294,967,295)` | reserved burst setting; parsed when `WSS_MUX_PUSH_RATE` is nonzero but not enforced yet |
| `WSS_MUX_PUSH_OVERLOAD_RATE` | `0` | opt-in, process-wide HTTP producer request rate; exhausted requests receive `503` + `Retry-After` and are not dispatched |
| `WSS_MUX_PUSH_OVERLOAD_BURST` | `2 × RATE` | producer overload token-bucket capacity; only meaningful when `WSS_MUX_PUSH_OVERLOAD_RATE` is nonzero |
| `WSS_MUX_PEER_RELAY` | (on) | `off` disables cross-instance relay + discovery |
| `WSS_MUX_PEER_SERVICE` | `wss-mux-headless` | headless Service name for the composed discovery FQDN |
| `WSS_MUX_PEER_NAMESPACE` | (auto) | namespace override; else auto-read from the ServiceAccount |
| `WSS_MUX_CLUSTER_DOMAIN` | `cluster.local` | cluster DNS domain |
| `WSS_MUX_PEER_DNS` | — | full peer FQDN override (skips composition) |
| `WSS_MUX_PEERS` | — | static peer CSV. Active selective relay resolves HTTPS hostnames each round for interest refresh. |
| `WSS_MUX_PEER_DNS_REFRESH_SECS` | `3` | peer re-resolution interval |
| `WSS_MUX_PEER_RELAY_TIMEOUT_MS` | `500` | per-relay request timeout |
| `WSS_MUX_PEER_CA_FILE` | — | private CA to trust for `https://` peers |
| `WSS_MUX_PEER_CLIENT_CERT` | — | client certificate for peer mutual TLS |
| `WSS_MUX_PEER_CLIENT_KEY` | — | client key for peer mutual TLS |
| `WSS_MUX_RELAY_COALESCE_MS` | `0` | batch relayed events per peer over this window (ms); `0` = off (per-push relay, pre-v0.5 behaviour) |
| `WSS_MUX_RELAY_COALESCE_MAX_EVENTS` | `1024` | max events per coalesced relay POST (size flush trigger + lost-POST blast-radius bound) |
| `WSS_MUX_RELAY_QUEUE_DEPTH` | `1024` | bounded relay-coalescing queue; full ⇒ dropped + metered, never producer backpressure |

Operational notes:

- **`validate-manifest`** subcommand: `wss-mux validate-manifest <path>`
  parses and validates a streams manifest without starting the server.
  Exits 0 on success with a one-line summary, non-zero on failure with
  the validation error. Intended for embedders' CI pre-flight when a
  manifest is codegenned and you want the upstream parser to be the
  source of truth.

- **`SIGHUP`** reloads and re-validates the manifest without dropping
  connections; subscriptions invalidated by the new manifest get an
  `error` frame and are dropped, the connection stays open. A failed
  reload keeps the previous manifest serving.
- **Binary framing.** Clients may negotiate the `wss-mux.cbor`
  subprotocol for CBOR instead of JSON; frame shapes are identical.
- **`GET /metrics`** exposes Prometheus/OpenMetrics counters;
  `/health` and `/ready` are the liveness/readiness probes.
- **Producer overload signal.** Set `WSS_MUX_PUSH_OVERLOAD_RATE` to
  opt in to a per-pod HTTP producer budget. A saturated pod responds
  `503 Service Unavailable` with `Retry-After` in whole seconds and
  `Connection: close`; the rejected request is never dispatched.
- **Reserved producer fairness settings.** `WSS_MUX_PUSH_RATE` and
  `WSS_MUX_PUSH_BURST` establish the startup configuration contract for
  future per-producer limiting. This release does not enforce them or
  return `429` responses.
- **Token validation.** Signed-handshake tokens (HS256 and/or
  Ed25519/EdDSA — the token's `alg` picks the key) *or*, mutually
  exclusively, OIDC: the `auth` token is validated against an OIDC
  issuer's JWKS and a groups claim maps to principals (`WSS_MUX_OIDC_*`,
  opt-in and inert until `WSS_MUX_OIDC_ISSUER` is set). `wss-mux` only
  validates tokens; it never mints them.
- **Peer-relay.** Run >1 instance and a producer push is relayed once
  to discovered peers so every subscriber sees it, with zero new
  infrastructure. Active by default, inert with no resolvable peers
  (byte-identical to single-instance). The conventional Kubernetes
  deploy needs no peer configuration at all. Streams with sparse peer
  interest can opt into `selective_relay: true` in the manifest; the
  default remains unconditional broadcast. Selective filtering also
  requires HTTPS peers and a fleet-shared `WSS_MUX_PEER_INTEREST_AUTH_TOKEN`
  distinct from the push token, SSE read token, and HS256 signing key.
  Each receiver runs behind a same-host TLS terminator with a loopback
  backend. See
  [docs/operations.md](docs/operations.md#selective-relay-opt-in) for
  the data gate and staleness tradeoff.

The envelope-path and rate-limit knobs are detailed in
[docs/embedding.md](docs/embedding.md); running multiple instances is
covered end-to-end in [docs/operations.md](docs/operations.md).

## Reading order

1. [docs/concepts.md](docs/concepts.md) — first principles + vocabulary
2. [docs/protocol.md](docs/protocol.md) — wire format
3. [docs/embedding.md](docs/embedding.md) — how to integrate
4. [docs/architecture.md](docs/architecture.md) — implementation shape
5. [docs/operations.md](docs/operations.md) — running it (incl. multi-instance)
6. [docs/deployment-patterns.md](docs/deployment-patterns.md) — choosing a fleet topology
7. [docs/releasing.md](docs/releasing.md) — publishing and verifying release assets

LLM agents: start with [AGENTS.md](AGENTS.md).

## Performance

Hot-path microbenchmarks (`cargo bench`) run on every push; results are
published and tracked over time at the
[benchmark dashboard](https://alternet-dev.github.io/wss-mux/dev/bench/).

For host-level sizing, the load harness can run the connection,
throughput, and slow-consumer memory sweeps in one self-contained command:

```bash
cargo run --release --bin wss-mux-loadgen -- \
  sizing-run --instance-label c7g.medium --out sizing/c7g.medium.json
```

The command isolates the server in a child process, so CPU and peak RSS exclude
the load generator. Its one JSON document contains the measured saturation
signals, resource recommendations (requests at 70% of saturation and limits at
150%), checkout commit and dirty state, build profile, and the complete
methodology used by the run. The safety ceilings and workload parameters shown
by `wss-mux-loadgen sizing-run --help` can be overridden for constrained hosts.
`saturated: true` requires observed event drops, a CPU ceiling, or a latency
cliff. The memory sweep reopens unread subscribers at the start of every step
and counts overflow reports only from subscribers that read, including reports
received during setup between steps. The latency probe counts deliveries
against accepted pushes and keeps samples spaced across the whole step. A
missed event rate, failed push, exhausted load
generator, or missing latency delivery (`latency_samples_missing`) stops
the sweep. Without independent evidence of saturation, the result is
`saturated: false` and server capacity is still unknown.
In that case, `saturation_point` is the last attempted workload, and resource
recommendations describe only its observed usage; do not treat them as measured
capacity limits. A `sweep_limit` signal likewise means no saturation was observed.

## Status

v0.x — pre-stable. Contracts may break between minor versions until
v1.0.

## License

Dual MIT / Apache-2.0.
