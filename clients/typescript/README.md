# @alternet/wss-mux-client

Browser TypeScript client for the [wss-mux](https://github.com/alternet-dev/wss-mux)
WebSocket multiplexer.

- Zero runtime dependencies.
- Browser-first (uses `globalThis.WebSocket`; injectable for other hosts).
- Automatic reconnect with jittered exponential backoff.
- Token refresh via a caller-provided `getToken` callback on initial connect
  and on close-code `4401` (`expired_token`).
- Subscribe **and** publish over a single WebSocket connection.
- Typed errors for the documented wss-mux error codes and close codes.

## Install

```bash
npm install @alternet/wss-mux-client
```

## Quickstart

```ts
import { WssMuxClient } from "@alternet/wss-mux-client";

const client = new WssMuxClient({
  // Whatever path your wss-mux deployment serves the WebSocket on; the
  // handshake response from your auth endpoint is the canonical source.
  wssUrl: "wss://realtime.example.com/stream",
  getToken: async () => kcAuth.token,            // your token source
  onError: (err) => console.warn(err.code, err.message),
});

const sid = await client.subscribe("notification_banner", (event) => {
  console.log(event.payload);
});

// Publish over the same connection.
await client.publish("chat_messages", "room-42", {
  from: "alice",
  text: "hello",
});

// later...
await client.unsubscribe(sid);
await client.close();
```

The `getToken` callback is called on the initial connect and whenever the
server closes the connection with code `4401`. Other reconnects reuse the
cached token.

### `getToken` contract (in detail)

1. **Initial connection.** The SDK calls `getToken()` before sending the
   first `auth` frame. If the request fails, waiting calls reject with
   that error, their subscriptions are removed, and the client returns
   to `idle`. The next call starts a new token request.
2. **Reconnect after close code 4401.** The SDK requests a fresh token,
   sends it in the new connection's `auth` frame, and replays
   subscriptions. If the request fails, it counts toward
   `reconnect.maxAttempts` and the SDK requests a fresh token on the
   next attempt after backoff. Reconnects after other close codes reuse
   the cached token.

This is the safety net the SDK provides for token rotation: the consumer
keeps the latest token reachable from inside the callback — typically a
React ref, an atom, a signal, or whatever your framework's "read the
current value" primitive is — and `getToken` returns whatever is
current at refresh time. The SDK calls it for you when it matters; you
don't have to re-mount the client.

Pre-emptive token refresh (refreshing before the server says 4401) is
out of scope — it's an app-layer concern. The 4401-driven path above is
the safety net for when that pre-emptive refresh missed.

## API

### `new WssMuxClient(options)`

| Option | Type | Default | Description |
|---|---|---|---|
| `wssUrl` | `string` | required | Full WebSocket URL: `wss://host[:port]/path`. |
| `getToken` | `() => string \| Promise<string>` | required | Returns the auth token. |
| `WebSocket` | `typeof WebSocket` | `globalThis.WebSocket` | Constructor override for non-browser hosts. |
| `reconnect.maxAttempts` | `number` | `Infinity` | Cap on reconnect attempts. |
| `reconnect.initialBackoffMs` | `number` | `1000` | Upper bound for the first backoff delay. |
| `reconnect.maxBackoffMs` | `number` | `30000` | Cap on the backoff delay. |
| `reconnect.backoffMultiplier` | `number` | `2` | Backoff multiplier per attempt. |
| `onError` | `(err: ProtocolError) => void` | — | Called when the server sends an `error` frame. |
| `onStateChange` | `(state: ConnectionState) => void` | — | Called on connection state transitions. |
| `publishSettleMs` | `number` | `250` | How long `publish()` waits for a possible error frame before resolving. |

Each reconnect waits a random delay between zero and the current
exponential backoff limit. The attempt count resets when an event
arrives or the socket has been open for five seconds. If the client
exhausts `reconnect.maxAttempts`, it enters `closed` and waiting calls
reject. The client removes subscriptions from those waiting calls.
Established subscriptions remain available to `unsubscribe()`.

### `client.subscribe(stream, [key], callback) → Promise<SubscriptionId>`

Binds a subscription. The callback is invoked for every matching event.
Omit `key` to receive all events on the stream.

If sending the subscription frame on a ready socket throws, the call
rejects and the client keeps the subscription for replay on reconnect.

### `client.unsubscribe(id) → Promise<void>`

Removes a subscription. Idempotent.

### `client.publish(stream, [key], payload) → Promise<void>`

Emits an event on `stream`. Same downstream dispatch path as the server's
HTTP `POST /events` — same per-subscription delivery, same coalescing,
same peer fanout. The connection's principals must intersect the stream's
`publish` audience on the server; otherwise the call rejects with a
`ProtocolError` whose `code` is `unauthorized_publish`.

Ack-by-absence: the server does not send a success frame. The returned
promise resolves once the settle window (`publishSettleMs`, default
250 ms) elapses without an error frame matching the publish's id. If an
error frame arrives within the window the promise rejects with the
matching `ProtocolError`. If the connection drops while pending, it
rejects with `ConnectionClosedError`.

### `client.close() → Promise<void>`

Graceful shutdown. After calling `close()`, no further `subscribe()` calls
are accepted.

### `client.connectionState`

Current state: `"idle" | "connecting" | "authenticating" | "ready" |
"reconnecting" | "closing" | "closed"`.

## Error handling

`ProtocolError` wraps server-sent `error` frames. The `code` field is one
of the documented wss-mux error codes (`unauthorized_subscribe`,
`unauthorized_publish`, `publish_payload_too_large`, `unknown_stream`,
`duplicate_subscription_id`, `rate_limited`, `overflow`, etc.). For
per-subscription fatal codes the SDK automatically removes the
subscription from its local map; for publish errors the awaited
`publish()` promise rejects (and `onError` still fires for parity).

When `rate_limited` names an active subscription, the SDK retries it
with the same jittered backoff as reconnects. Each subscription gets
up to eight retries per connection. If the eighth retry is throttled,
the SDK removes the subscription.
`onError` fires for every error frame. Unsubscribing or closing cancels
the pending retry. Disconnecting cancels pending retries. On the new
connection, replayed subscriptions each get a fresh retry budget.

`ConnectionClosedError` is surfaced when the server closes with code
`4400` (`bad_frame`), which indicates a protocol bug — the SDK does not
reconnect in that case.

## Development

```bash
npm install
npm run typecheck
npm run build
npm test          # unit tests via node:test
npm run test:e2e  # against a real wss-mux instance; see tests/e2e.test.mjs
                  # — the repo-level harness at `tests/e2e/run.sh` boots a
                  # wss-mux binary and exports the env vars this suite reads.
```

## License

MIT OR Apache-2.0.
