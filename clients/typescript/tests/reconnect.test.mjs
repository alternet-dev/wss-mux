// Reconnect + token-refresh behaviour.

import { test } from "node:test";
import assert from "node:assert/strict";
import { setImmediate as nextTurn } from "node:timers/promises";
import { WebSocketServer, WebSocket as WsClient } from "ws";

import {
  WssMuxClient,
  CLOSE_UNAUTHENTICATED,
} from "../dist/index.js";

// The wire subprotocol the SDK negotiates. Not part of the public API
// (intentionally not re-exported from index); hardcoded here to match
// what the SDK actually sends on upgrade.
const SUBPROTOCOL_JSON = "wss-mux";

function startServer(onConnection) {
  const wss = new WebSocketServer({
    port: 0,
    handleProtocols: (protocols) =>
      protocols.has(SUBPROTOCOL_JSON) ? SUBPROTOCOL_JSON : false,
  });
  wss.on("connection", (ws) => onConnection(ws));
  return new Promise((resolve) => {
    wss.on("listening", () => {
      resolve({
        wss,
        url: `ws://127.0.0.1:${wss.address().port}`,
        close: () =>
          new Promise((res) => {
            wss.clients.forEach((c) => c.terminate());
            wss.close(() => res());
          }),
      });
    });
  });
}

test("replays subscriptions on reconnect", async () => {
  const connections = [];
  const srv = await startServer((ws) => {
    const conn = { authFrame: null, subFrames: [] };
    connections.push(conn);
    ws.on("message", (data) => {
      const frame = JSON.parse(data.toString());
      if (frame.type === "auth") conn.authFrame = frame;
      if (frame.type === "subscribe") conn.subFrames.push(frame);
    });
  });

  const client = new WssMuxClient({
    wssUrl: srv.url,
    getToken: async () => "tok",
    WebSocket: WsClient,
    reconnect: { initialBackoffMs: 5, maxBackoffMs: 20 },
  });

  await client.subscribe("alpha", "k1", () => {});
  await client.subscribe("beta", () => {});
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(connections.length, 1);
  assert.equal(connections[0].subFrames.length, 2);

  // Force-close server-side: client sees a close, should reconnect.
  for (const c of srv.wss.clients) c.terminate();
  await new Promise((r) => setTimeout(r, 60));

  assert.equal(connections.length, 2, "client reconnected");
  assert.deepEqual(
    connections[1].subFrames.map((f) => f.stream).sort(),
    ["alpha", "beta"],
  );

  await client.close();
  await srv.close();
});

test("4401 close triggers fresh getToken() call", async () => {
  let connectionCount = 0;
  const srv = await startServer((ws) => {
    connectionCount += 1;
    if (connectionCount === 1) {
      // First connection: read the auth, then close with 4401.
      ws.once("message", () => ws.close(CLOSE_UNAUTHENTICATED, "expired_token"));
    }
    // Subsequent connections: stay open.
  });

  const tokens = [];
  const client = new WssMuxClient({
    wssUrl: srv.url,
    getToken: async () => {
      const t = `tok-${tokens.length + 1}`;
      tokens.push(t);
      return t;
    },
    WebSocket: WsClient,
    reconnect: { initialBackoffMs: 5, maxBackoffMs: 20 },
  });

  await client.subscribe("chat", () => {});
  await new Promise((r) => setTimeout(r, 80));

  assert.equal(connectionCount, 2, "reconnected after 4401");
  assert.equal(tokens.length, 2, "getToken called twice (initial + 4401 refresh)");
  assert.notEqual(tokens[0], tokens[1]);

  await client.close();
  await srv.close();
});

test("4401 reconnect sends the freshly-fetched token on the wire", async () => {
  // The weaker existing test only checks `getToken` was called twice.
  // That misses a class of regression where the SDK *fetches* the new
  // token but then sends the old one (cache invalidation order bug,
  // stale closure capture, etc.). Inspect the auth frame on the
  // post-4401 connection and assert the wire value matches the latest
  // getToken() return.
  let connectionCount = 0;
  const authFrames = []; // per-connection
  const srv = await startServer((ws) => {
    connectionCount += 1;
    const idx = connectionCount - 1;
    authFrames[idx] = null;
    ws.on("message", (data) => {
      const frame = JSON.parse(data.toString());
      if (frame.type === "auth") authFrames[idx] = frame;
    });
    if (connectionCount === 1) {
      // Close with 4401 after the auth frame lands.
      ws.once("message", () => ws.close(CLOSE_UNAUTHENTICATED, "expired_token"));
    }
  });

  // Token source rotates on every call so the wire value is
  // distinguishable across connections.
  let counter = 0;
  const client = new WssMuxClient({
    wssUrl: srv.url,
    getToken: async () => {
      counter += 1;
      return `tok-${counter}`;
    },
    WebSocket: WsClient,
    reconnect: { initialBackoffMs: 5, maxBackoffMs: 20 },
  });

  await client.subscribe("chat", () => {});
  await new Promise((r) => setTimeout(r, 80));

  assert.equal(connectionCount, 2, "reconnected after 4401");
  assert.equal(authFrames[0]?.token, "tok-1", "first connection auth'd with initial token");
  assert.equal(
    authFrames[1]?.token,
    "tok-2",
    "post-4401 connection auth'd with the freshly-fetched token, not a stale cache",
  );

  await client.close();
  await srv.close();
});

test("non-4401 reconnect does NOT call getToken again", async () => {
  let connectionCount = 0;
  const srv = await startServer((ws) => {
    connectionCount += 1;
    if (connectionCount === 1) {
      // Drop with a generic 1006-ish close (use 1011 server error).
      ws.once("message", () => ws.close(1011, "server error"));
    }
  });

  let getTokenCalls = 0;
  const client = new WssMuxClient({
    wssUrl: srv.url,
    getToken: async () => {
      getTokenCalls += 1;
      return "tok";
    },
    WebSocket: WsClient,
    reconnect: { initialBackoffMs: 5, maxBackoffMs: 20 },
  });

  await client.subscribe("chat", () => {});
  await new Promise((r) => setTimeout(r, 80));

  assert.equal(connectionCount, 2, "reconnected after server-side drop");
  assert.equal(
    getTokenCalls,
    1,
    "getToken called only on initial connect (cached on non-4401)",
  );

  await client.close();
  await srv.close();
});

test("maxAttempts: gives up after the configured cap", async () => {
  // No server: connect fails immediately every time.
  const url = "ws://127.0.0.1:1"; // port 1 is reliably refused
  const states = [];
  const client = new WssMuxClient({
    wssUrl: url,
    getToken: async () => "tok",
    WebSocket: WsClient,
    reconnect: { initialBackoffMs: 5, maxBackoffMs: 20, maxAttempts: 2 },
    onStateChange: (s) => states.push(s),
  });

  await assert.rejects(() => client.subscribe("chat", () => {}));
  assert.ok(states.includes("closed"));
});

// Control socket events independently of token resolution and the retry clock.
function controlledClient(t, options = {}) {
  const sockets = [];
  const states = [];
  class Socket extends EventTarget {
    OPEN = 1;
    readyState = 0;
    frames = [];

    constructor() {
      super();
      sockets.push(this);
    }

    open() {
      this.readyState = this.OPEN;
      this.dispatchEvent(new Event("open"));
    }

    close(code = 1006) {
      this.readyState = 3;
      this.dispatchEvent(Object.assign(new Event("close"), { code, reason: "" }));
    }

    receive(frame) {
      this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify(frame) }));
    }

    send(data) {
      this.frames.push(JSON.parse(data));
    }
  }

  t.mock.timers.enable({ apis: ["setTimeout"] });
  const random = t.mock.method(Math, "random", () => 0.5);
  const client = new WssMuxClient({
    wssUrl: "ws://example.test/stream",
    getToken: () => "token",
    WebSocket: Socket,
    onStateChange: (state) => states.push(state),
    ...options,
    reconnect: { initialBackoffMs: 100, ...options.reconnect },
  });
  t.after(() => client.close());
  return { client, sockets, states, random };
}

async function subscribeAndOpen(client, sockets) {
  const subscription = client.subscribe("chat", () => {});
  await nextTurn();
  sockets[0].open();
  return subscription;
}

async function assertSettled(promise) {
  const pending = Symbol("pending");
  assert.notEqual(await Promise.race([promise, nextTurn(pending)]), pending);
}

for (const waitForConnection of [true, false]) {
  const callers = waitForConnection ? "with a waiting call" : "without waiting calls";
  test(`close during reconnect backoff ${callers}`, async (t) => {
    const { client, sockets } = controlledClient(t);
    await subscribeAndOpen(client, sockets);
    sockets[0].close();
    assert.equal(client.connectionState, "reconnecting");
    const waiting = waitForConnection
      ? assert.rejects(client.subscribe("new", () => {}), /client closed/)
      : Promise.resolve();

    await client.close();
    await assertSettled(waiting);
    t.mock.timers.tick(100);
    assert.equal(sockets.length, 1);
    assert.equal(client.connectionState, "closed");
  });
}

test("close during a pending token request rejects all waiting calls before the token arrives", async (t) => {
  let resolveToken;
  const { client, sockets, states } = controlledClient(t, {
    getToken: () => new Promise((resolve) => { resolveToken = resolve; }),
  });
  const waiting = Promise.all([
    assert.rejects(client.subscribe("chat", () => {}), /client closed/),
    assert.rejects(client.publish("chat", {}), /client closed/),
  ]);

  await client.close();
  try {
    await assertSettled(waiting);
  } finally {
    resolveToken("token");
    await nextTurn();
  }
  assert.deepEqual(states, ["connecting", "closing", "closed"]);
  assert.equal(sockets.length, 0);
  assert.equal(client.subscriptionCount, 0);
});

test("close during a background token refresh leaves no socket or unhandled rejection", async (t) => {
  let resolveToken;
  const { client, sockets, states, random } = controlledClient(t, {
    getToken: () => sockets.length === 0
      ? "token"
      : new Promise((resolve) => { resolveToken = resolve; }),
  });
  random.mock.mockImplementation(() => 1);
  await subscribeAndOpen(client, sockets);
  sockets[0].close(CLOSE_UNAUTHENTICATED);
  t.mock.timers.tick(100);
  assert.equal(client.connectionState, "connecting");

  await client.close();
  resolveToken("fresh token");
  await nextTurn();
  assert.equal(sockets.length, 1);
  assert.deepEqual(states.slice(-2), ["closing", "closed"]);
});

test("close before the socket opens keeps the socket and client closed", async (t) => {
  const { client, sockets, states } = controlledClient(t);
  const waiting = assert.rejects(client.subscribe("chat", () => {}), /client closed/);
  await nextTurn();
  assert.equal(sockets.length, 1);

  await client.close();
  await assertSettled(waiting);
  sockets[0].open();
  assert.equal(sockets[0].readyState, 3);
  assert.deepEqual(sockets[0].frames, []);
  assert.deepEqual(states, ["connecting", "closing", "closed"]);
});

test("initial token failure rejects waiting calls, removes their subscriptions, and permits a new connect", async (t) => {
  let rejectToken;
  let tokenRequests = 0;
  const error = new Error("token unavailable");
  const { client, sockets, states } = controlledClient(t, {
    getToken: () => ++tokenRequests === 1
      ? new Promise((_, reject) => { rejectToken = reject; })
      : "new token",
  });
  const waiting = Promise.all([
    assert.rejects(client.subscribe("first", () => {}), (err) => err === error),
    assert.rejects(client.subscribe("second", () => {}), (err) => err === error),
    assert.rejects(client.publish("chat", {}), (err) => err === error),
  ]);

  rejectToken(error);
  await assertSettled(waiting);
  assert.equal(client.connectionState, "idle");
  assert.deepEqual(states, ["connecting", "idle"]);
  assert.equal(client.subscriptionCount, 0);
  assert.equal(sockets.length, 0);

  const id = await subscribeAndOpen(client, sockets);
  assert.equal(tokenRequests, 2);
  assert.deepEqual(sockets[0].frames, [
    { type: "auth", token: "new token" },
    { type: "subscribe", id, stream: "chat" },
  ]);
});

test("failed token refresh backs off and requests a fresh token before replaying subscriptions", async (t) => {
  let tokenRequests = 0;
  const { client, sockets, random } = controlledClient(t, {
    getToken: () => {
      if (++tokenRequests === 2) throw new Error("token unavailable");
      return `token-${tokenRequests}`;
    },
    reconnect: { maxAttempts: 2 },
  });
  random.mock.mockImplementation(() => 1);
  const id = await subscribeAndOpen(client, sockets);
  sockets[0].close(CLOSE_UNAUTHENTICATED);

  t.mock.timers.tick(100);
  await nextTurn();
  assert.equal(client.connectionState, "reconnecting");
  assert.equal(tokenRequests, 2);
  assert.equal(sockets.length, 1);
  const waiting = client.subscribe("new", () => {});

  t.mock.timers.tick(199);
  assert.equal(tokenRequests, 2);
  t.mock.timers.tick(1);
  await nextTurn();
  assert.equal(tokenRequests, 3);
  sockets[1].open();
  const newId = await waiting;
  assert.deepEqual(sockets[1].frames, [
    { type: "auth", token: "token-3" },
    { type: "subscribe", id, stream: "chat" },
    { type: "subscribe", id: newId, stream: "new" },
  ]);

  // A failed refresh consumed one of the two attempts.
  sockets[1].close(CLOSE_UNAUTHENTICATED);
  assert.equal(client.connectionState, "closed");
});

test("a failed token refresh stops at maxAttempts and retains existing subscriptions", async (t) => {
  let tokenRequests = 0;
  const closedCounts = [];
  const { client, sockets } = controlledClient(t, {
    getToken: () => {
      if (++tokenRequests === 1) return "token";
      return Promise.reject(new Error("token unavailable"));
    },
    reconnect: { maxAttempts: 1 },
    onStateChange: (state) => {
      if (state === "closed") closedCounts.push(client.subscriptionCount);
    },
  });
  await subscribeAndOpen(client, sockets);
  sockets[0].close(CLOSE_UNAUTHENTICATED);
  const waiting = Promise.all([
    assert.rejects(client.publish("chat", {}), /reconnect attempts exhausted/),
    assert.rejects(client.subscribe("new", () => {}), /reconnect attempts exhausted/),
  ]);

  t.mock.timers.tick(50);
  await assertSettled(waiting);
  assert.equal(client.connectionState, "closed");
  assert.deepEqual(closedCounts, [1]);
  assert.equal(client.subscriptionCount, 1);
  t.mock.timers.tick(1000);
  assert.equal(tokenRequests, 2);
});

test("refused tokens increase the retry delay limit and exhaust maxAttempts", async (t) => {
  const closedCounts = [];
  const { client, sockets, random } = controlledClient(t, {
    reconnect: { maxAttempts: 3, maxBackoffMs: 250 },
    onStateChange: (state) => {
      if (state === "closed") closedCounts.push(client.subscriptionCount);
    },
  });
  random.mock.mockImplementation(() => 1);
  const id = await subscribeAndOpen(client, sockets);

  for (const [attempt, delay] of [100, 200, 250].entries()) {
    sockets[attempt].close(CLOSE_UNAUTHENTICATED);
    t.mock.timers.tick(delay - 1);
    await nextTurn();
    assert.equal(sockets.length, attempt + 1);
    t.mock.timers.tick(1);
    await nextTurn();
    assert.equal(sockets.length, attempt + 2);
    sockets[attempt + 1].open();
  }
  sockets[3].close(CLOSE_UNAUTHENTICATED);
  assert.equal(client.connectionState, "closed");
  assert.deepEqual(closedCounts, [1]);
  assert.equal(client.subscriptionCount, 1);
  t.mock.timers.tick(1000);
  assert.equal(sockets.length, 4);

  await client.close();
  assert.equal(client.subscriptionCount, 1);
  assert.deepEqual(closedCounts, [1]);

  await client.unsubscribe(id);
  assert.equal(client.subscriptionCount, 0);
});

for (const signal of ["an event", "five seconds open"]) {
  test(`retry budget resets after ${signal}`, async (t) => {
    let now = 0;
    t.mock.method(performance, "now", () => now);
    const { client, sockets, random } = controlledClient(t, {
      reconnect: { maxAttempts: 2 },
    });
    random.mock.mockImplementation(() => 1);
    const id = await subscribeAndOpen(client, sockets);
    sockets[0].close();
    t.mock.timers.tick(100);
    sockets[1].open();

    // Time on a previous socket cannot count toward the new socket.
    now += 4999;
    t.mock.timers.tick(4999);
    sockets[1].close();
    t.mock.timers.tick(199);
    assert.equal(sockets.length, 2);
    t.mock.timers.tick(1);
    sockets[2].open();

    if (signal === "an event") {
      sockets[2].receive({ type: "event", id, stream: "chat", payload: null });
    } else {
      now += 5000;
      t.mock.timers.tick(5000);
    }

    sockets[2].close();
    t.mock.timers.tick(99);
    assert.equal(sockets.length, 3);
    t.mock.timers.tick(1);
    assert.equal(sockets.length, 4);
  });
}

test("five seconds open restores the retry budget before timers run", async (t) => {
  let now = 0;
  t.mock.method(performance, "now", () => now);
  const { client, sockets, random } = controlledClient(t, {
    reconnect: { maxAttempts: 1 },
  });
  random.mock.mockImplementation(() => 1);
  await subscribeAndOpen(client, sockets);
  sockets[0].close();
  t.mock.timers.tick(100);
  sockets[1].open();

  // Advance elapsed time while the timer queue is paused.
  now += 5000;
  sockets[1].close();
  assert.equal(client.connectionState, "reconnecting");
  t.mock.timers.tick(100);
  assert.equal(sockets.length, 3);
});

test("the ready callback can remove a subscription before replay", async (t) => {
  let removed;
  const { client, sockets } = controlledClient(t, {
    onStateChange: (state) => {
      if (state === "ready" && sockets.length === 2) {
        void client.unsubscribe(removed);
      }
    },
  });
  removed = await subscribeAndOpen(client, sockets);
  const retained = await client.subscribe("retained", () => {});
  sockets[0].close();
  t.mock.timers.tick(50);
  sockets[1].open();

  assert.deepEqual(
    subscriptionFrames(sockets[1]).map((frame) => frame.id),
    [retained],
  );
});

test("the first ready callback preserves the initial subscription dispatch order", async (t) => {
  let added;
  const { client, sockets } = controlledClient(t, {
    onStateChange: (state) => {
      if (state === "ready") added = client.subscribe("added", () => {});
    },
  });

  const initial = await subscribeAndOpen(client, sockets);
  const addedFrame = { type: "subscribe", id: await added, stream: "added" };
  assert.deepEqual(sockets[0].frames, [
    { type: "auth", token: "token" },
    addedFrame,
    { type: "subscribe", id: initial, stream: "chat" },
    addedFrame,
  ]);
});

test("a subscription added by the ready callback during reconnect is sent once", async (t) => {
  let added;
  const { client, sockets } = controlledClient(t, {
    onStateChange: (state) => {
      if (state === "ready" && sockets.length === 2) {
        added = client.subscribe("added", () => {});
      }
    },
  });

  const initial = await subscribeAndOpen(client, sockets);
  sockets[0].close();
  const waiting = client.subscribe("waiting", () => {});
  t.mock.timers.tick(50);
  sockets[1].open();
  assert.deepEqual(
    subscriptionFrames(sockets[1]).map((frame) => frame.id).sort(),
    [initial, await waiting, await added].sort(),
  );
});

test("a failed subscribe send on a ready socket keeps the subscription for replay", async (t) => {
  const { client, sockets } = controlledClient(t);
  await subscribeAndOpen(client, sockets);
  const [initial] = subscriptionFrames(sockets[0]);
  const error = new Error("WebSocket send failed");
  const send = t.mock.method(sockets[0], "send");
  send.mock.mockImplementationOnce(() => { throw error; });

  const onEvent = t.mock.fn();
  await assert.rejects(client.subscribe("new", onEvent), (err) => err === error);
  const failed = JSON.parse(send.mock.calls[0].arguments[0]);
  assert.equal(client.subscriptionCount, 2);

  sockets[0].close();
  t.mock.timers.tick(50);
  sockets[1].open();
  assert.deepEqual(subscriptionFrames(sockets[1]), [initial, failed]);
  const event = { type: "event", id: failed.id, stream: "new", payload: "replayed" };
  sockets[1].receive(event);
  assert.deepEqual(onEvent.mock.calls.map(({ arguments: args }) => args), [[event]]);
});

test("reconnect delay samples zero, half, and nearly all of the computed limit", async (t) => {
  const { client, sockets, random } = controlledClient(t, {
    reconnect: { initialBackoffMs: 1000, maxBackoffMs: 1000, maxAttempts: 3 },
  });
  await subscribeAndOpen(client, sockets);

  for (const [attempt, [sample, delay]] of [[0, 0], [0.5, 500], [0.999, 999]].entries()) {
    random.mock.mockImplementation(() => sample);
    sockets[attempt].close();
    if (delay > 0) {
      t.mock.timers.tick(delay - 1);
      assert.equal(sockets.length, attempt + 1);
      t.mock.timers.tick(1);
    } else {
      t.mock.timers.tick(0);
    }
    assert.equal(sockets.length, attempt + 2);
    sockets[attempt + 1].open();
  }
});

function throttle(socket, id) {
  socket.receive({ type: "error", code: "rate_limited", message: "throttled", id });
}

function subscriptionFrames(socket) {
  return socket.frames.filter((frame) => frame.type === "subscribe");
}

test("a failed throttled retry send backs off and can recover", async (t) => {
  const { client, sockets } = controlledClient(t);
  const id = await subscribeAndOpen(client, sockets);
  const [socket] = sockets;
  const send = t.mock.method(socket, "send");
  send.mock.mockImplementationOnce(() => { throw new Error("WebSocket send failed"); });

  throttle(socket, id);
  t.mock.timers.tick(50);
  t.mock.timers.tick(99);
  assert.equal(send.mock.callCount(), 1);
  assert.equal(client.subscriptionCount, 1);
  t.mock.timers.tick(1);
  assert.equal(send.mock.callCount(), 2);
  assert.deepEqual(subscriptionFrames(socket).at(-1), { type: "subscribe", id, stream: "chat" });
  t.mock.timers.tick(1000);
  assert.equal(send.mock.callCount(), 2);
});

test("failed throttled retry sends are bounded by the subscription retry budget", async (t) => {
  const { client, sockets } = controlledClient(t, { reconnect: { maxBackoffMs: 100 } });
  const id = await subscribeAndOpen(client, sockets);
  const [socket] = sockets;
  const send = t.mock.method(socket, "send", () => { throw new Error("WebSocket send failed"); });

  throttle(socket, id);
  for (let retry = 1; retry <= 8; retry += 1) {
    t.mock.timers.tick(50);
    assert.equal(send.mock.callCount(), retry);
    assert.equal(client.subscriptionCount, retry < 8 ? 1 : 0);
  }
  t.mock.timers.tick(1000);
  assert.equal(send.mock.callCount(), 8);
});

test("a subscription gets eight retries and every throttle reaches onError", async (t) => {
  const errors = [];
  const { client, sockets } = controlledClient(t, {
    reconnect: { maxBackoffMs: 400 },
    onError: (err) => errors.push(err),
  });
  const id = await subscribeAndOpen(client, sockets);
  const [socket] = sockets;

  for (const [retry, delay] of [50, 100, 200, 200, 200, 200, 200, 200].entries()) {
    throttle(socket, id);
    t.mock.timers.tick(delay - 1);
    assert.equal(subscriptionFrames(socket).length, retry + 1);
    t.mock.timers.tick(1);
    assert.deepEqual(subscriptionFrames(socket).at(-1), { type: "subscribe", id, stream: "chat" });
    assert.equal(subscriptionFrames(socket).length, retry + 2);
  }
  throttle(socket, id);
  t.mock.timers.tick(1000);
  assert.equal(subscriptionFrames(socket).length, 9);
  assert.equal(client.subscriptionCount, 0);
  assert.deepEqual(errors.map((err) => [err.code, err.subscriptionId]), Array(9).fill(["rate_limited", id]));
});

test("unsubscribe cancels a pending retry while other subscriptions still retry", async (t) => {
  const { client, sockets } = controlledClient(t);
  const canceled = await subscribeAndOpen(client, sockets);
  const active = await client.subscribe("active", () => {});
  const [socket] = sockets;
  throttle(socket, canceled);
  throttle(socket, active);

  await client.unsubscribe(canceled);
  t.mock.timers.tick(50);
  assert.deepEqual(subscriptionFrames(socket).map((frame) => frame.id), [canceled, active, active]);
});

test("a fatal subscription error cancels a pending throttled retry", async (t) => {
  const { client, sockets } = controlledClient(t);
  const id = await subscribeAndOpen(client, sockets);
  const [socket] = sockets;
  throttle(socket, id);
  socket.receive({
    type: "error",
    code: "unauthorized_subscribe",
    message: "no audience match",
    id,
  });

  assert.equal(client.subscriptionCount, 0);
  t.mock.timers.tick(50);
  assert.equal(subscriptionFrames(socket).length, 1);
});

test("reconnect cancels subscription retry timers and starts a fresh retry budget", async (t) => {
  const { client, sockets, random } = controlledClient(t);
  const id = await subscribeAndOpen(client, sockets);
  throttle(sockets[0], id);
  t.mock.timers.tick(50);
  assert.equal(subscriptionFrames(sockets[0]).length, 2);
  throttle(sockets[0], id);

  random.mock.mockImplementationOnce(() => 0);
  sockets[0].close();
  t.mock.timers.tick(0);
  sockets[1].open();
  t.mock.timers.tick(100);
  assert.equal(subscriptionFrames(sockets[1]).length, 1);

  throttle(sockets[1], id);
  t.mock.timers.tick(50);
  assert.equal(subscriptionFrames(sockets[1]).length, 2);

  throttle(sockets[1], id);
  await client.close();
  t.mock.timers.tick(100);
  assert.equal(subscriptionFrames(sockets[1]).length, 2);
  assert.equal(client.subscriptionCount, 0);
});
