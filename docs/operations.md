# Operations

Running `wss-mux` in production: when you need more than one instance,
how cross-instance fanout works, how to deploy it with zero
configuration on Kubernetes, and how to diagnose it when something
looks wrong.

For choosing between broadcast, concentrated, and keyed subscriber
topologies before deploying a fleet, read
[Deployment patterns](deployment-patterns.md).

## WebSocket idle timeouts

Set load balancer and reverse proxy idle timeouts above
`WSS_MUX_PING_INTERVAL_SECS` (30 seconds by default) so server Pings
can keep idle WebSockets open. Clients must respond with Pong or send
other traffic within two intervals. A value of `0` disables server
Pings and the server's idle timeout.

## Single vs. multi-instance

One instance is the simple case and the right default. Each instance
is single-instance-coherent: it only knows its own connected clients.
You need more than one instance when:

| Driver | Detail |
|---|---|
| Connection count | A single process saturates (~100k+ concurrent WebSockets, or you hit fd/CPU limits). |
| High availability | A node/pod failure must not take down all clients. |
| Autoscaling | An HPA scales replicas with load. |

Going multi-instance introduces one problem: a producer pushes an
event to *one* instance, but subscribers for that event are spread
across *all* instances. `wss-mux` solves this with **peer-relay** — no
external infrastructure, no producer changes.

If you run a single instance, none of the rest of this document
applies: there are no peers, discovery resolves nothing, and behaviour
is byte-identical to having no peer-relay code at all.

## How peer-relay works

```
producer --push--> instance A --relay(once)--> instance B, C, ...
                       |                            |
                       +--> A's own clients         +--> their own clients
```

1. A producer `POST`s to any instance (`POST /events`), unchanged.
2. That instance dispatches to its own subscribers **and** relays the
   event once to every discovered peer (`POST /internal/relay`,
   CBOR, authenticated with the same `WSS_MUX_PUSH_AUTH_TOKEN`). A
   stream explicitly configured for selective relay may skip peers
   whose current advertisement has no matching interest.
3. Each peer dispatches to *its* own subscribers and does **not**
   re-relay. The distinct receipt path is a structural one-hop guard —
   there is no gossip, no multi-hop, no loop.

Properties:

- Producer write-count is O(1) in the instance count (one push, as
  before). The producer contract never changes.
- Relay is **best-effort and fire-and-forget**. A slow or dead peer
  never reaches the producer (the `204` returns as soon as the event
  is accepted locally). A failed relay is dropped and metered, never
  retried. This is consistent with the at-most-once, ephemeral
  contract.
- Resolving no peers ⇒ no relay ⇒ behaviour byte-identical to a single
  instance.

## Zero-config Kubernetes deployment

Deploy the manifest below **unchanged** and peer-relay works with no
environment configuration, no downward API, and no sidecars. The
instance auto-detects its namespace from the mounted ServiceAccount,
composes the conventional FQDN
`wss-mux-headless.<namespace>.svc.cluster.local`, resolves it on a
short interval, and excludes its own address automatically.

```yaml
# Client/producer traffic (load-balanced, normal ClusterIP).
apiVersion: v1
kind: Service
metadata:
  name: wss-mux
spec:
  selector: { app: wss-mux }
  ports:
    - { name: http, port: 8080, targetPort: 8080 }
---
# Peer discovery ONLY. Headless (clusterIP: None) so DNS returns one
# A record per ready pod. The name MUST be `wss-mux-headless` for the
# zero-config path; rename it and you must set WSS_MUX_PEER_SERVICE.
apiVersion: v1
kind: Service
metadata:
  name: wss-mux-headless
spec:
  clusterIP: None
  selector: { app: wss-mux }
  ports:
    - { name: http, port: 8080, targetPort: 8080 }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: wss-mux
spec:
  replicas: 3
  selector: { matchLabels: { app: wss-mux } }
  template:
    metadata:
      labels: { app: wss-mux }
    spec:
      containers:
        - name: wss-mux
          image: ghcr.io/alternet-dev/wss-mux:latest
          ports: [{ containerPort: 8080 }]
          env:
            - { name: WSS_MUX_PUSH_AUTH_TOKEN, valueFrom: { secretKeyRef: { name: wss-mux, key: push-token } } }
            - { name: WSS_MUX_HANDSHAKE_SIGNING_KEY, valueFrom: { secretKeyRef: { name: wss-mux, key: signing-key } } }
            - { name: WSS_MUX_STREAMS_MANIFEST_PATH, value: /etc/wss-mux/streams.yaml }
          volumeMounts:
            - { name: manifest, mountPath: /etc/wss-mux, readOnly: true }
          readinessProbe: { httpGet: { path: /ready, port: 8080 } }
          livenessProbe:  { httpGet: { path: /health, port: 8080 } }
      volumes:
        - name: manifest
          configMap: { name: wss-mux-streams }
```

- A plain `Deployment` is sufficient. No `StatefulSet`, no sticky
  sessions, no pod identity: any instance can receive any producer
  push and relay it.
- Clients and producers use the regular `wss-mux` Service. The
  `wss-mux-headless` Service is *only* for instance-to-instance
  discovery — do not point clients at it.
- `clusterIP: None` is required: a headless Service is what makes DNS
  return per-pod A records. A normal ClusterIP Service resolves to a
  single virtual IP, not the individual pods, so discovery cannot
  enumerate the fleet ⇒ no fanout.

### File-descriptor limit

Each accepted WebSocket consumes a file descriptor (FD). The `~100k+`
connection figure assumes the process has a correspondingly raised
`RLIMIT_NOFILE`; do not assume a container's default is sufficient.
Many Linux environments start processes with a soft limit of only
`1024` FDs.

Size the limit before load testing or deploying a high-connection
instance:

```
LimitNOFILE >= max_connections + peers + headroom
```

`peers` covers concurrent peer-relay connections. Leave headroom for
producer requests, Prometheus scrapes, readiness and liveness probes,
log files, DNS, and other process or runtime handles. A 100,000-client
instance should normally set a limit above 100,000 rather than exactly
equal to its connection target. Inspect the live soft and hard limits
inside the process environment with `ulimit -Sn` and `ulimit -Hn`.

Kubernetes `securityContext` has no field for `RLIMIT_NOFILE`; adding
one to a Pod spec cannot raise the limit. Configure the node's
container runtime or its service manager so the runtime launches
containers with the required limit, then verify it inside a running
pod. For a systemd-managed runtime or non-container service, use a
drop-in such as:

```ini
[Service]
LimitNOFILE=120000
```

For a direct Docker deployment, pass the same soft and hard limit when
starting the container:

```sh
docker run --ulimit nofile=120000:120000 ghcr.io/alternet-dev/wss-mux:latest
```

For a process started directly from a shell, raise the shell's soft
limit before `exec`-ing `wss-mux`, for example `ulimit -n 120000` when
the hard limit permits it. Raising the process limit does not raise a
lower limit imposed by a host, container runtime, or service manager.

### Discovery knobs

All optional. The defaults are what make the manifest above
zero-config.

| Env var | Default | Meaning |
|---|---|---|
| `WSS_MUX_PEER_RELAY` | (on) | `off` disables relay entirely and silences the discovery query. |
| `WSS_MUX_PEER_SERVICE` | `wss-mux-headless` | Headless Service name for the composed FQDN. |
| `WSS_MUX_PEER_NAMESPACE` | (auto) | Overrides the namespace auto-read from the ServiceAccount file. |
| `WSS_MUX_CLUSTER_DOMAIN` | `cluster.local` | Cluster DNS domain. |
| `WSS_MUX_PEER_DNS` | — | Full FQDN override; skips composition (non-conventional Service names). |
| `WSS_MUX_PEERS` | — | Static CSV (`http://h1:8080,https://h2:8080`). Active selective relay resolves HTTPS hostnames each round for interest refresh. |
| `WSS_MUX_PEER_DNS_REFRESH_SECS` | `3` | Re-resolution interval. |
| `WSS_MUX_PEER_RELAY_TIMEOUT_MS` | `500` | Per-relay request timeout. |
| `WSS_MUX_PEER_CA_FILE` | — | Trust a private CA for `https://` peers. |
| `WSS_MUX_PEER_CLIENT_CERT` / `_KEY` | — | Client cert + key for mutual TLS to peers. |

### Peer TLS / mTLS

In-cluster pod-to-pod traffic is plaintext `http://` by default — the
norm, and what the zero-config path uses. For a private-CA or
zero-trust network, list each peer’s TLS terminator in `WSS_MUX_PEERS`.
Peer A can reach two other instances with this configuration.

```yaml
env:
  # `https://` peers signed by a private cluster CA:
  - { name: WSS_MUX_PEERS, value: "https://peer-b.internal:8443,https://peer-c.internal:8443" }
  - { name: WSS_MUX_PEER_CA_FILE, value: /etc/wss-mux-tls/ca.pem }
  # ...and mutual TLS (both must be set, or startup fails):
  - { name: WSS_MUX_PEER_CLIENT_CERT, value: /etc/wss-mux-tls/client.pem }
  - { name: WSS_MUX_PEER_CLIENT_KEY,  value: /etc/wss-mux-tls/client-key.pem }
```

A bad CA/cert path fails startup loudly rather than silently
degrading. Client-edge TLS termination is unchanged and remains the
reverse proxy's job — this is a separate axis.

## Autoscaling (HPA)

With the conventional `wss-mux-headless` Service, autoscaling works
out of the box: a new pod becomes a DNS A record once Ready, every
instance picks it up on a later refresh cycle, and it then both relays
to and receives relays from the rest of the fleet. The worker sleeps for
the configured interval after each DNS lookup. Headless DNS discovery
produces HTTP peers and makes no interest requests.

### Recommended target: active connections

Use `wss_mux_connections_active` as the primary HPA signal. It is a
per-pod gauge of currently open WebSocket connections, so it reflects
connection bursts before an IO-bound mux necessarily uses enough CPU to
trigger a CPU-based HPA. Expose the gauge through a custom-metrics adapter
(for example, Prometheus Adapter) as a `Pods` metric. The adapter must retain
the Prometheus scrape target's `namespace` and `pod` labels so Kubernetes can
associate each sample with its pod.

This recipe starts at 10,000 connections per pod, keeps three replicas for
availability, permits a fleet of up to 20, and uses a five-minute scale-down
stabilization window. Treat 10,000 as a starting point, not a capacity claim:
run the connection and event workload that matches your deployment, then set
the target below the first observed latency, CPU, memory, file-descriptor, or
drop limit.

```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: wss-mux
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: wss-mux
  minReplicas: 3
  maxReplicas: 20
  metrics:
    - type: Pods
      pods:
        metric:
          name: wss_mux_connections_active
        target:
          type: AverageValue
          averageValue: "10000"
  behavior:
    scaleUp:
      stabilizationWindowSeconds: 0
      selectPolicy: Max
      policies:
        - type: Percent
          value: 100
          periodSeconds: 60
        - type: Pods
          value: 4
          periodSeconds: 60
    scaleDown:
      stabilizationWindowSeconds: 300
      policies:
        - type: Percent
          value: 25
          periodSeconds: 60
```

The scale-up policy allows either a doubling or four new pods per minute,
whichever is larger; change it if node provisioning or connection churn calls
for a different ramp. During scale-down, the stabilization window makes the
HPA choose the highest recommendation recorded in the preceding five minutes,
which reduces flapping after a connection burst. It is not a five-minute
cooldown: when there is no recent higher recommendation, the HPA can scale down
immediately and disconnect that pod's clients.

CPU utilization is a useful secondary guardrail, but not the primary target:
WebSocket connection load can grow before CPU does. Add a throughput metric
when the event rate, rather than the connection count, limits a deployment.
For example, have the adapter expose a per-pod
`wss_mux_events_dispatched_per_second` metric derived from
`sum(rate(wss_mux_events_dispatched_total[2m])) by (namespace, pod)`, then add
it as another `Pods` metric. HPA chooses the largest replica recommendation
from its metrics, so this complements the connection target instead of
replacing it. Set its target from a representative load test; event payload
size, stream fanout, and subscriber mix make a universal events-per-second
value misleading.

An HPA creates a pod before it can receive client traffic, but peer discovery
still has its own delay: a Ready pod is discovered only on a later refresh
cycle. `WSS_MUX_PEER_DNS_REFRESH_SECS` (three seconds by default) is the
sleep after each DNS lookup. Include lookup time when sizing the scale-up
policy and connection headroom. The new pod's clients can miss
relayed events until discovery converges.

> **If you rename the headless Service and set neither
> `WSS_MUX_PEER_SERVICE` nor `WSS_MUX_PEER_DNS`, discovery resolves
> nothing.** Every instance then behaves single-instance: a producer
> push reaches only the one instance it landed on, so roughly
> **(N−1)/N of clients miss every event** on an N-replica deployment.
> There is no error — delivery just silently degrades. Always confirm
> `wss_mux_peers_known` ≈ N−1 on each pod after a deploy.

### Scale-down and reconnection

When a pod terminates, its WebSocket connections drop. Subscriptions
are **ephemeral** — there is no server-side persistence (by design;
durability is the producer's responsibility, see `docs/concepts.md`).
Clients must reconnect (ideally with jittered backoff) and re-send
their `auth` + `subscribe` frames. Plan for reconnect storms on rolling restarts;
make sure your client library re-subscribes automatically.

A terminating pod may linger in peers' sets until a later discovery refresh
removes it. Relays to it fail fast (connection refused / timeout within
`WSS_MUX_PEER_RELAY_TIMEOUT_MS`), are metered as
`wss_mux_relay_failed_total`, and dropped. This is expected and
harmless during scale-down — it does not affect the producer or
delivery to live instances.

### DNS-staleness cadence

Membership is *polled*, not pushed. Both blind spots last until a later
discovery operation completes:

- **Scale-up:** a new pod is invisible to peers until the next
  discovery refresh — its clients can miss relayed events until then.
- **Scale-down:** a dead pod lingers in the set until the next
  refresh; relays to it fail and are absorbed best-effort.

`WSS_MUX_PEER_DNS_REFRESH_SECS` (default 3s) is the sleep between completed
cycles. Lowering it reduces the idle part of the normal wait at the cost of
more (cached, cheap) DNS queries; it does not impose a hard staleness bound,
because DNS resolution also takes time. Per-relay
delivery failure is *not* polled — it is handled inline per request.

### Relay coalescing (event-volume ceiling)

Every instance processes every relayed event, so event-ingest
throughput does not scale horizontally. `WSS_MUX_RELAY_COALESCE_MS`
(default `0` = off) batches the per-push peer relay over a short
window; `WSS_MUX_RELAY_COALESCE_MAX_EVENTS` caps events per POST (and
bounds loss if a relay POST fails); `WSS_MUX_RELAY_QUEUE_DEPTH` bounds
the in-process queue (full ⇒ batches dropped, metered
`wss_mux_relay_queue_dropped_total`, never producer backpressure). The
flush loop is panic-free by construction; if it ever stopped,
`wss_mux_relay_queue_dropped_total` climbs and `wss_mux_relay_sent_total`
flatlines — the operator-visible signal.

To measure waste, sum the rate of each counter across the same fleet and
time window. Divide the two sums when the outbound rate is positive.

```promql
sum(rate(wss_mux_relay_events_unwanted_total[5m]))
/
sum(rate(wss_mux_relay_events_relayed_total[5m]))
```

The result counts unwanted incoming peer events per locally produced event
handed to outbound relay. One event can reach multiple peers, so the ratio
can exceed one. On a single replica, uneven producer traffic can dominate
the denominator. The counters have no stream labels.

### Selective relay (opt-in)

Unconditional broadcast is still the default and is the right choice
for balanced streams: it has no coordination window and often has near
zero waste. Enable selective relay only when a representative load test,
application knowledge, or external per-stream telemetry identifies a stream
with sparse peer interest:

```yaml
version: 1
streams:
  - stream: tenant_events
    subscribe: [tenant:*]
    selective_relay: true
```

There is no automatic toggle. The operator chooses after observing
`wss_mux_relay_events_unwanted_total` divided by
`wss_mux_relay_events_relayed_total` to assess aggregate fleet waste, then
uses per-stream workload information to choose a stream. The built-in ratio
has no stream label, so it cannot make that choice on its own. Absent or
`false` keeps the pre-feature broadcast path.

Configure HTTPS peer URLs in `WSS_MUX_PEERS` and set one fleet-shared
`WSS_MUX_PEER_INTEREST_AUTH_TOKEN`. Give each peer a dedicated address
that routes both internal endpoints to the same instance. An HTTPS
hostname must resolve to one address for filtering. A hostname with
multiple addresses stays on broadcast. The server rejects a value equal to
`WSS_MUX_PUSH_AUTH_TOKEN`, `WSS_MUX_READ_AUTH_TOKEN`, or
`WSS_MUX_HANDSHAKE_SIGNING_KEY` at startup. Senders
skip interest requests to HTTP peers, including peers from DNS discovery,
and broadcast to them.
A missing, blank, or mismatched interest token also leaves the peer on broadcast.

On each receiver, bind `WSS_MUX_LISTEN_ADDR` to a loopback endpoint such as
`127.0.0.1:8080`. Put the TLS terminator in the same network namespace.
Expose `POST /internal/interest` only on its HTTPS frontend. On every request
the proxy forwards, overwrite `X-Forwarded-Proto` with the client connection's
scheme. For example, nginx uses `proxy_set_header X-Forwarded-Proto $scheme;`.
The receiver accepts a single `https` value from a loopback connection.
This setup trusts processes with access to the loopback backend and keeps
the decrypted hop on the receiver's host. A wildcard or external bind
returns 404 for the interest route, even with the fleet bearer.

```bash
WSS_MUX_PEER_INTEREST_AUTH_TOKEN=<separate-fleet-secret>
```

For streams selected by both manifests, the receiving peer advertises
aggregate local interest as all keys or a set of exact keys. Advertisements carry
no connection IDs, subscription IDs, subscriber identities, or counts.
Streams outside the receiver's opt-in advertise `broadcast: true` and keep
using the ordinary relay client, including its redirect policy.
A keyless subscription, more than 4,096 distinct keys on a stream, or a
key set that would exceed the remaining 1 MiB response budget produces
a wildcard for that stream.

In a static fleet with active selective relay, each eligible HTTPS peer's
interest request starts as soon as its own address is ready. The worker reuses
same-port lookups to identify the listener and to pin interest requests. Slow
lookups can delay the next round while other peers proceed in the current round.
After all lookups and requests finish, the worker waits up to
`WSS_MUX_PEER_DNS_REFRESH_SECS` (default 3 seconds). A manifest change can start
the next round sooner. Each cached advertisement expires one refresh interval
after receipt, plus `WSS_MUX_PEER_RELAY_TIMEOUT_MS` (default 500 ms). If refresh
is late or stops, expired advertisements fall back to ordinary broadcast. Set
`WSS_MUX_PEER_RELAY=off` to disable outbound relay and interest requests.

Filtering happens after coalescing. A mixed batch can produce multiple POSTs
to a peer in event order within a direct producer batch or a coalesced flush.
Separate direct batches can overlap. If a POST has an uncertain outcome, such
as a timeout, the sender stops sending the current chunk to that peer, which
may still be processing the POST. For later chunks in the same coalesced flush,
the sender skips pinned deliveries to that peer and still attempts ordinary
delivery, including ordinary events in mixed chunks.
Ordinary broadcast uses the relay client's redirect policy. Events selected by
a peer snapshot use the pinned HTTPS client with redirects disabled.

The freshness tradeoff is explicit:

- A new subscription can miss selective events while a fresh advertisement
  still records no matching interest. A later refresh or the advertisement's
  expiry lets delivery resume.
- An unsubscribe can leave stale interest until a later refresh completes,
  causing extra peer relay traffic without delivery to the removed
  subscription.
- A missing, invalid, unauthorized, or unreachable interest response is
  treated as unknown and fails open to unconditional relay. This keeps
  rolling upgrades and coordination failures delivery-safe.

`wss_mux_relay_events_skipped_total` counts event-peer deliveries omitted
by selective relay across all streams. Compare its aggregate growth with the
unwanted-event ratio to confirm that the configuration benefits the fleet; it
does not attribute skipped deliveries to a stream. A stream with frequent new
subscriptions and strict first-event delivery should remain on unconditional
broadcast even when its workload contributes to high aggregate waste.
`wss_mux_relay_interest_refresh_total{result="error"}` cumulatively counts
failed per-peer refresh attempts. Only the newest-started round can update the
cache. A failure in that round clears the peer's snapshot and restores ordinary
broadcast until a later success. A failure from a superseded round still raises
the counter, and a newer successful snapshot can continue filtering.

## Non-Kubernetes / fixed fleet

For a fixed fleet on bare metal, Compose, or VMs, list the peer URLs
explicitly.

```
WSS_MUX_PEERS=http://10.0.0.11:8080,http://10.0.0.12:8080
```

List only the other instances on each node, using their hostnames, IP
addresses, or TLS terminators. At startup, the server excludes static IP
entries that match its bound listener and counts the published destinations
in `wss_mux_peers_known`. With active selective relay, the
worker skips interest requests to same-port HTTPS hostnames that point only
at the listener. Delivery to those hostnames uses ordinary relay and its normal
DNS resolution. A hostname that moves to a remote peer can receive events
before the next interest refresh.

Share `WSS_MUX_PUSH_AUTH_TOKEN` across the fleet. For selective filtering,
list the other instances' HTTPS terminators on each node and configure a
distinct fleet-wide `WSS_MUX_PEER_INTEREST_AUTH_TOKEN`. The interest worker
refreshes advertisements on `WSS_MUX_PEER_DNS_REFRESH_SECS`.

## Why peer-relay and not Redis

An early design slated a Redis pub/sub adapter for
cross-instance fanout. It was rejected:

- **Infrastructure-agnostic pitch.** Redis imposes external infra to
  run, secure, monitor, and scale — exactly what `wss-mux` exists to
  avoid. Peer-relay rides the HTTP stack and cluster DNS you already
  have: zero new infrastructure, zero new dependency class.
- **Contract fit.** `wss-mux` is at-most-once and ephemeral.
  Best-effort, drop-on-failure relay matches that exactly; a durable
  broker would be contract-mismatched weight.
- **Operational surface.** Peer-relay has no broker to fail
  independently of the mux, no connection pool to a stateful service,
  no failover semantics to reason about.

State replication beyond this optional event relay remains an explicit
non-goal. Durable subscriptions are **deliberately excluded** — they
contradict the stateless, ephemeral identity; durability is the
producer's responsibility (see `docs/concepts.md`).

## Observability

Scrape `GET /metrics` (Prometheus/OpenMetrics). Peer-relay signals:

| Metric | Healthy | Investigate when |
|---|---|---|
| `wss_mux_peers_known` (gauge) | ≈ replicas − 1 on every pod | `0` (or far below N−1) in a multi-instance deploy |
| `wss_mux_relay_sent_total` | rising with producer traffic | flat while events flow and peers exist |
| `wss_mux_relay_failed_total{reason}` | ~0 steady state; brief blips on scale-down | sustained/climbing outside a scale event |
| `wss_mux_relay_events_skipped_total` | rises after intentionally selective streams omit peer deliveries | sustained increases after all streams return to broadcast, or flat while selective streams have confirmed nonmatching demand |
| `wss_mux_relay_interest_refresh_total{result="error"}` | stable; ideally 0 since process start | a sustained nonzero error rate; the cumulative total does not report current snapshot availability |
| `wss_mux_events_rejected_total{reason="payload_too_large"}` | 0 | rising — producers exceeding a stream's `max_payload_bytes` |
| `wss_mux_push_overload_rejected_total` | 0 unless the opt-in producer budget is intentionally shedding | rising — producer requests are receiving `503`; lower ingress, add replicas, or raise the configured budget |

`reason` on relay failure is `timeout`, `connect`, `status`, or
`other`. Sustained `connect` usually means a NetworkPolicy or a wrong
peer port; `status` means peers are up but rejecting (often auth/token
skew); `timeout` means peers are overloaded or
`WSS_MUX_PEER_RELAY_TIMEOUT_MS` is too tight.

## Symptoms → cause → fix

| Symptom | Likely cause | Fix |
|---|---|---|
| Clients on some pods miss events after scale-up; `wss_mux_peers_known` low/0 | Headless Service renamed without `WSS_MUX_PEER_SERVICE`/`_DNS`; or not headless (`clusterIP` not `None`); or `WSS_MUX_PEER_RELAY=off`; or wrong namespace | Restore the conventional Service or set the knob; ensure `clusterIP: None`; confirm relay is on |
| `wss_mux_peers_known` = 0 single-instance | Expected — no peers | Nothing; behaviour is correct |
| `wss_mux_relay_failed_total{reason="connect"}` sustained | NetworkPolicy blocking pod-to-pod `:8080`; wrong port; peers not Ready | Allow intra-deployment `:8080`; verify port; check readiness |
| `…{reason="status"}` sustained | `WSS_MUX_PUSH_AUTH_TOKEN` differs across pods | Use one shared secret fleet-wide |
| `…{reason="timeout"}` sustained | Peers overloaded; or timeout too tight | Scale out; raise `WSS_MUX_PEER_RELAY_TIMEOUT_MS` |
| All relays fail right after enabling TLS | Bad CA / client cert path or PEM | Check `WSS_MUX_PEER_CA_FILE` / `_CLIENT_CERT` / `_KEY`; startup also logs this |
| Brief relay-failure spike during a rollout | Terminating pods still in the peer set | Expected; resolves after a later discovery refresh removes the pod |
| Selective stream still broadcasts to every peer | Interest endpoint unavailable/invalid, or peer running an older version; filtering fails open | Verify the HTTPS peer URL, TLS trust, loopback backend, proxy scheme header, matching interest tokens, and opt-in on both manifests |
| Newly subscribed peer misses the first selective events | Interest advertisement has not refreshed yet | Keep this stream on unconditional broadcast if the first-event window is unacceptable; otherwise lower `WSS_MUX_PEER_DNS_REFRESH_SECS` |
| Producer sees latency or timeouts | **Not** peer-relay — it is fire-and-forget and never blocks the producer | Look at the producer path, manifest load (`/ready`), or the client side |
| `413` from `POST /events` | Payload exceeds the stream's `max_payload_bytes` | Raise the cap in the manifest or shrink the payload |
| `503` with `Retry-After` from `POST /events` | The opt-in per-pod producer budget is exhausted | Wait at least `Retry-After`, retry through the load balancer, then tune `WSS_MUX_PUSH_OVERLOAD_RATE` / `_BURST` or add capacity |
| Duplicate events at a client | Should not happen (one-hop guard). Almost always an external loop | Ensure nothing re-`POST`s to `/internal/relay`; it is internal-only |
| Reconnect storm on every deploy | Expected with ephemeral connections on rolling restart | Ensure clients reconnect with jittered backoff and auto-resubscribe |

## Traffic oddities — a consumer runbook

Real traffic is messy: clients stall, payloads bloat, peers vanish,
whole fleets reconnect at once. `wss-mux` degrades *gracefully* under
each — it sheds the offending load, meters it, and keeps everything
else running. This runbook maps each anomaly to **what you observe**,
**what `wss-mux` is doing**, and **the fix** — which is almost always
embedder- or operator-side, not a `wss-mux` change.

Every oddity here is reproducible with the in-repo load harness; see
[Reproducing these](#reproducing-these) at the end.

### A slow consumer

- **Observe.** One subscription stops receiving. That client gets an
  `error` frame with `code: "overflow"` and the subscription `id`;
  `wss_mux_events_dropped_total{reason="overflow"}` climbs. The
  connection and the client's *other* subscriptions keep running.
- **What `wss-mux` is doing.** That subscription's send queue filled —
  the client read slower than the stream's event rate. The depth is
  the stream's manifest `queue_depth`, else `WSS_MUX_QUEUE_DEPTH`
  (default `1024`). On overflow `wss-mux` drops **only that
  subscription**, keep-open: overflow is per-subscription, never
  per-connection.
- **Fix.** The client should drain its WebSocket faster. If the stream
  is legitimately bursty, raise its `queue_depth` in the manifest or
  the global `WSS_MUX_QUEUE_DEPTH`; `queue_depth: 0` is unbounded — no
  overflow ever, at the cost of an unbounded memory footprint if the
  client stalls. After an overflow the client may `subscribe` again to
  resume.

### A payload over the cap

- **Observe.** A producer `POST /events` returns `413 Payload Too
  Large`; `wss_mux_events_rejected_total{reason="payload_too_large"}`
  climbs.
- **What `wss-mux` is doing.** The event's payload exceeded the
  stream's `max_payload_bytes` (measured as the JSON-serialized payload
  length, so the cap is codec-stable). It is rejected at ingest, before
  any dispatch or relay. In a batch, one oversized event rejects the
  whole batch — all-or-nothing.
- **Fix.** Keep payloads under the cap, or raise `max_payload_bytes` on
  that stream in the manifest (absent ⇒ no cap). The cap exists to
  bound fanout amplification, so shrinking the payload is usually the
  right call.

### An inbound frame flood

- **Observe.** A client gets `error` frames with `code:
  "rate_limited"`; `wss_mux_frames_rate_limited_total` climbs.
- **What `wss-mux` is doing.** That connection sent inbound frames
  (`auth` / `subscribe` / `unsubscribe`) faster than
  `WSS_MUX_INBOUND_RATE` allows — a token bucket of capacity
  `WSS_MUX_INBOUND_BURST`. Excess frames are dropped, **keep-open**:
  the connection stays usable and admission resumes as the bucket
  refills.
- **Fix.** The client should pace or batch its frames — a normal
  `auth` plus a handful of `subscribe`s is well within the defaults, so
  a flood usually means a buggy client. The operator can raise
  `WSS_MUX_INBOUND_RATE` / `WSS_MUX_INBOUND_BURST` (size `BURST` to the
  largest legitimate reconnect-resubscribe spike), or set
  `WSS_MUX_INBOUND_RATE=0` to disable the limiter.

### A reconnect storm

- **Observe.** After a network blip or a rolling restart, many clients
  reconnect at once. Some connections fail; reconnect latency spikes
  into seconds.
- **What `wss-mux` is doing.** A single instance's TCP accept backlog
  cannot absorb thousands of *simultaneous* connects — the OS drops
  SYNs and clients retransmit on a backoff. `wss-mux` does not crash or
  leak connections; the accept path is the bottleneck. (The harness
  measured a 10k-simultaneous herd to one instance losing ~4.5% of
  connects with multi-second tail latency — and the *same* 10k,
  staggered over a 250 ms window, connecting 100%.)
- **Fix.** This one `wss-mux` cannot solve for you — it cannot
  de-synchronize your clients. Two levers, both yours: have clients
  **reconnect with jitter** (a random delay of a few hundred
  milliseconds, not a lockstep retry), and **scale horizontally** so a
  load balancer spreads the herd across instances.

### A dead or unreachable peer

- **Observe.** In a multi-instance fleet,
  `wss_mux_relay_failed_total{reason="connect"}` (or `"timeout"`)
  climbs. Producers see no slowdown.
- **What `wss-mux` is doing.** A peer in the relay set is down or
  unreachable. Peer-relay is best-effort and fire-and-forget: a dead
  peer never back-pressures the producer (the `204` returns as soon as
  the event is accepted locally) and never affects local delivery. The
  failed relay is dropped and metered.
- **Fix.** Usually nothing — a brief blip during scale-down is
  expected and self-heals once discovery drops the dead pod (within
  `WSS_MUX_PEER_DNS_REFRESH_SECS`). *Sustained* `connect` failures
  outside a scale event are a real problem: a NetworkPolicy blocking
  pod-to-pod traffic, or a wrong peer port — see [Symptoms → cause →
  fix](#symptoms--cause--fix).

### A saturated relay-coalescing queue

- **Observe.** With relay coalescing enabled
  (`WSS_MUX_RELAY_COALESCE_MS > 0`),
  `wss_mux_relay_queue_dropped_total` climbs.
- **What `wss-mux` is doing.** Producer pushes are arriving faster than
  the coalescing flush worker drains the bounded relay queue
  (`WSS_MUX_RELAY_QUEUE_DEPTH`). When the queue is full, whole batches
  are dropped and metered — **never** producer back-pressure.
  `wss_mux_relay_flushes_total` keeps advancing, so the worker is
  alive; it simply cannot keep up.
- **Fix.** Raise `WSS_MUX_RELAY_QUEUE_DEPTH` to ride out bursts, or
  shorten `WSS_MUX_RELAY_COALESCE_MS` so the window flushes sooner. If
  it is sustained, the peers themselves are slow to accept relays — see
  the dead-peer entry above.

### Reproducing these

Every oddity above is a scenario in the in-repo load harness
(`src/bin/loadgen/`, the `wss-mux-loadgen` binary). Each run drives the
pathological condition and prints an expected-vs-observed verdict:

```bash
cargo run --bin wss-mux-loadgen -- slow-consumer
cargo run --bin wss-mux-loadgen -- payload-cap
cargo run --bin wss-mux-loadgen -- rate-limit
cargo run --bin wss-mux-loadgen -- reconnect-storm   # --jitter-ms 0 for a pure herd
cargo run --bin wss-mux-loadgen -- dead-peer
cargo run --bin wss-mux-loadgen -- coalesce-saturate
```

For throughput, latency, and connection-count ceilings on your own
hardware, the harness also has `throughput`, `latency`, and
`connections` scenarios. Point them at a real instance with `--target`
to measure the server with the load generator in a separate process. The
target instance must have no other traffic during the run because throughput
and relay figures use server-wide counters. The harness waits for new
subscriptions above the count observed before it connects.

The latency scenario allows up to 64 outstanding HTTP pushes. It reports
scheduled pushes skipped at that limit separately from failed requests.
Subscribers drain for up to two seconds after the last HTTP push finishes.

Hot-path microbenchmarks are tracked over time at the
[benchmark dashboard](https://alternet-dev.github.io/wss-mux/dev/bench/).
