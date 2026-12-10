# wss-mux-client

Rust client for the [wss-mux](https://github.com/alternet-dev/wss-mux)
WebSocket multiplexer.

- Minimal dependency surface: `tokio`, `tokio-tungstenite`, `serde`,
  `serde_json`, `thiserror`, `futures-util`.
- Subscribe **and** publish over a single WebSocket connection.
- Automatic reconnect with exponential backoff; subscriptions replay
  on reconnect.
- Async token-source callback, refreshed on close-code `4401`
  (`expired_token`).
- Typed errors for the documented wss-mux error codes.

## Install

```toml
[dependencies]
wss-mux-client = "0.5"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Quickstart

```rust,no_run
use wss_mux_client::{WssMuxClient, WssMuxError};

#[tokio::main]
async fn main() -> Result<(), WssMuxError> {
    let client = WssMuxClient::builder()
        .url("wss://realtime.example.com/stream")
        .get_token(|| async { Ok("your-jwt-here".to_string()) })
        .build()
        .await?;

    let mut sub = client.subscribe("notification_banner", Some("room-42")).await?;
    while let Some(event) = sub.recv().await {
        match event {
            Ok(ev) => println!("{:?}", ev.payload),
            Err(e) => {
                eprintln!("subscription error: {e}");
                break;
            }
        }
    }

    client.close().await
}
```

The client calls `get_token` on the initial connect. When it reads a
`4401` close, it clears the cached token and calls `get_token` on the
next reconnect attempt. Other reconnects reuse the cached token.

## API

### `WssMuxClient::builder()`

Returns a `ClientBuilder`. Required: `.url(...)` and `.get_token(...)`.
Optional:

- `.reconnect(ReconnectOptions { .. })` overrides the default backoff
  (`1s` initial, `30s` cap, `2x` multiplier, no attempt cap). Each
  retry waits a random duration from zero through the current backoff.
  Receiving an event or staying connected for five seconds resets the
  attempt count.
- `.publish_settle(Duration)` overrides the publish settle window
  (default `250 ms`).
- `.subscription_capacity(usize)` limits the number of buffered events
  per subscription (default 1024, minimum 1).
- `.token_timeout(Duration)` limits the token request.
  `.connect_timeout(Duration)` covers the WebSocket upgrade and auth
  write together. Both default to `30s`. A timeout fails the initial
  build or consumes a reconnect attempt.
- `.ping_interval(Duration)` sets the WebSocket Ping interval (default
  `30s`, must be positive). Two intervals without an incoming frame
  end the connection with code `1006`. The client reconnects if the
  retry budget allows. If reconnects are disabled or the budget is
  exhausted, active subscriptions and calls waiting for a connection
  receive `WssMuxError::ReconnectExhausted`.

Authentication is acknowledged by absence. The drive task writes auth
and enters `Ready`, then replays subscriptions and processes calls
waiting on that connection. Heartbeat timing starts after the auth write.

### `client.subscribe(stream, key) -> Subscription`

Binds a subscription. `key` is `Option<&str>` — pass `None` to receive
all events on the stream. During an outage, the call waits for a
connection. Dropping a queued call removes it from the queue.

### `client.publish(stream, key, payload) -> ()`

Emits an event on `stream`. Same downstream dispatch path as the
server's HTTP `POST /events` — same per-subscription delivery, same
peer fanout. The connection's principals must intersect the stream's
`publish` audience on the server; otherwise the call rejects with
`WssMuxError::Protocol { code: ErrorCode::UnauthorizedPublish, .. }`.

The server acknowledges publishes by absence. A matching error frame
processed before settlement rejects the publish with the corresponding
`Protocol` error. The drive can return `Ok(())` once the settle window
(`publish_settle`, default 250 ms) elapses. It gives a due settle timer a
turn after 32 consecutive reads, even if more frames are buffered.

A queued publish waits for the next connection during an outage. If its
caller stops waiting while the client is `Ready`, it stays queued for
sending. If its caller stops waiting during an outage, it is removed from
the queue. After the last client handle is dropped, the client sends
queued publishes on its current connection and does not reconnect for the
rest. A write already in progress may still reach the server.

Once the SDK takes a publish from the queue to write it, a failed write
or a disconnect before settlement rejects with
`WssMuxError::ConnectionClosed`. A publish still in the queue when the
connection drops, such as during subscription replay, waits for recovery.

### `Subscription::recv() -> Option<Result<EventFrame, WssMuxError>>`

Receives the next event or per-subscription error. Returns `None` when
the subscription is terminated (server-side fatal error, explicit
unsubscribe, or client close).

Per-subscription fatal codes (`unauthorized_subscribe`, `unknown_stream`,
`duplicate_subscription_id`, `overflow`) deliver one `Err(Protocol { .. })`
after any buffered events. If a subscribe is `rate_limited`, the SDK
resends it after a backoff, up to eight retries on that connection.
If the last retry is throttled, `recv()` yields the `rate_limited` error
and then `None`.

If another event arrives while the local buffer is full, the SDK sends
`unsubscribe` for that subscription. `recv()` drains the buffer,
yields one `Protocol` error with `ErrorCode::Overflow`, and then
returns `None`.

Dropping a subscription cancels its pending retry and sends a best-effort
unsubscribe. During an outage, a dropped subscription is skipped on
replay.

### `client.close() -> ()`

Graceful shutdown. Takes priority over queued calls and interrupts an
in-progress token request, connect, or backoff. Sends a best-effort close
frame on an open socket and returns within two seconds. If the drive
cannot confirm shutdown in time, the call returns a transport error.

### `client.state() -> ConnectionState`

Current lifecycle phase. Cheap snapshot — no await, no clone.

### `client.state_changes() -> watch::Receiver<ConnectionState>`

Drive UI affordances ("reconnecting…" spinner, publish-disabled guard
until `Ready`, etc.) off the transition stream:

```rust,no_run
# async fn run(client: wss_mux_client::WssMuxClient) {
let mut rx = client.state_changes();
while rx.changed().await.is_ok() {
    println!("state -> {:?}", *rx.borrow_and_update());
}
# }
```

Variants — `Idle`, `Connecting`, `Authenticating`, `Ready`,
`Reconnecting`, `Closing`, `Closed` — match the TypeScript SDK's
`onStateChange` callback vocabulary for parity across transports.

`watch::Receiver` coalesces rapid transitions: a consumer parked on
`changed().await` reads the *latest* state when it wakes. If the
drive task crosses two phases between two polls (e.g. the brief
`Authenticating` window on a fast loopback connect), the receiver
sees only the later one. For "always Ready or not" UI logic the
coalescing is the right behavior; for transition-stream logging
where every step matters, sample more often or accept that the
sequence you see may be a sparse subset of the true path. The
sender itself emits every transition unconditionally.

## Error handling

`WssMuxError::Protocol { code, message, id }` wraps server-sent error
frames and local subscription overflow. The `code` field is a typed
`ErrorCode` enum covering every code documented in `docs/protocol.md`.

`WssMuxError::ConnectionClosed { code, reason }` is surfaced when the
server closes with code `4400` (`bad_frame`) — which indicates a
protocol bug on the client side and where the SDK does not reconnect —
or as the rejection reason for a `publish()` whose connection dropped
after the SDK took it from the queue to write and before it could settle.

`WssMuxError::ReconnectExhausted` reaches active subscriptions and
calls waiting for a connection when the configured `max_attempts` cap
is hit.

## Development

End-to-end against a real server lives in
[`tests/e2e/`](../../tests/e2e/) at the repo root — `tests/e2e/run.sh`
boots a `wss-mux` binary, mints a JWT, and runs the SDK's gated
`tests/e2e.rs` suite (alongside the TS SDK's).

```bash
cargo build
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --all -- --check
```

## Benches

`cargo bench --bench sdk_e2e` spins up an in-process `wss-mux` server
on an ephemeral port and runs the SDK against it. The numbers are
full-stack: SDK serialize → WS write → server parse + audience + dispatch
→ WS read → SDK deserialize → channel hand-off.

| Bench                     | Measures                                |
|---------------------------|-----------------------------------------|
| `publish_self_roundtrip`  | Publish-to-self-subscribe latency       |
| `publish_throughput/{N}`  | Sustained events/sec for N back-to-back |
| `subscribe_one`           | One subscribe + drop+unsubscribe        |

`wss-mux`, `axum`, `jsonwebtoken`, and `criterion` are dev-only deps —
the published SDK's runtime dependency graph is unaffected. The
report-only `perf.yml` workflow tracks these alongside the server's
microbenches.

## License

MIT OR Apache-2.0.
