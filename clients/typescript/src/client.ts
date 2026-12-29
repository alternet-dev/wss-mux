// WssMuxClient: a minimal, dependency-free browser WebSocket client for
// the wss-mux protocol (v0.5 wire). See docs/protocol.md in the wss-mux
// repo for the authoritative wire spec.
//
// Design notes:
// - No runtime dependencies. Uses globalThis.WebSocket by default; the
//   constructor accepts a custom WebSocket ctor for tests / non-browser use.
// - Reconnects automatically with jittered exponential backoff. Tokens are
//   fetched on the initial connect and refreshed on close code 4401.
// - Subscriptions are tracked locally and replayed on reconnect. The wire
//   protocol acks subscribe by absence. Fatal errors remove a subscription
//   and rate-limit errors trigger bounded retries.

import {
  CLOSE_BAD_FRAME,
  CLOSE_UNAUTHENTICATED,
  SUBPROTOCOL_JSON,
} from "./types.js";
import type {
  AuthFrame,
  EventFrame,
  PublishFrame,
  PublishId,
  ServerFrame,
  SubscribeFrame,
  SubscriptionId,
  UnsubscribeFrame,
} from "./types.js";
import {
  ClientUsageError,
  ConnectionClosedError,
  ProtocolError,
  WssMuxError,
} from "./errors.js";

export type SubscriptionCallback = (event: EventFrame) => void;
export type ErrorCallback = (error: ProtocolError) => void;
export type StateCallback = (state: ConnectionState) => void;

export type ConnectionState =
  | "idle"
  | "connecting"
  | "authenticating"
  | "ready"
  | "reconnecting"
  | "closing"
  | "closed";

export interface ReconnectOptions {
  /** Cap on reconnect attempts. Default: Infinity. */
  maxAttempts?: number;
  /** Initial backoff in ms. Default: 1000. */
  initialBackoffMs?: number;
  /** Maximum backoff in ms. Default: 30000. */
  maxBackoffMs?: number;
  /** Backoff multiplier per attempt. Default: 2. */
  backoffMultiplier?: number;
}

export interface ClientOptions {
  /** Full WebSocket URL: `wss://host[:port]/path`. */
  wssUrl: string;
  /**
   * Returns the current auth token. Invoked on initial connect and on
   * reconnect after close code 4401 (expired_token). Cached otherwise.
   */
  getToken: () => string | Promise<string>;
  /** WebSocket constructor; defaults to `globalThis.WebSocket`. */
  WebSocket?: typeof WebSocket;
  /** Reconnect behavior. Defaults below. */
  reconnect?: ReconnectOptions;
  /** Called when the server sends an `error` frame. */
  onError?: ErrorCallback;
  /** Called on connection state transitions. */
  onStateChange?: StateCallback;
  /**
   * How long a `publish()` call waits for a possible error frame before
   * resolving. The server acks publishes by absence — within a few RTTs
   * either an error arrives (reject) or the publish is accepted. Default
   * 250 ms, comfortably above typical wide-area RTT.
   */
  publishSettleMs?: number;
}

const DEFAULT_RECONNECT: Required<ReconnectOptions> = {
  maxAttempts: Number.POSITIVE_INFINITY,
  initialBackoffMs: 1000,
  maxBackoffMs: 30000,
  backoffMultiplier: 2,
};

const STABLE_CONNECTION_MS = 5000;
const MAX_SUBSCRIPTION_RETRIES = 8;

interface ActiveSubscription {
  stream: string;
  key?: string;
  callback: SubscriptionCallback;
  retryAttempt: number;
  retryTimer?: ReturnType<typeof setTimeout>;
}

/** Per-subscription fatal codes that remove the sub from the server side. */
const SUB_FATAL_CODES = new Set([
  "unknown_stream",
  "unauthorized_subscribe",
  "duplicate_subscription_id",
  "overflow",
]);

export class WssMuxClient {
  private readonly opts: ClientOptions;
  private readonly reconnectOpts: Required<ReconnectOptions>;
  private readonly WebSocketCtor: typeof WebSocket;

  private ws: WebSocket | null = null;
  private state: ConnectionState = "idle";

  private readonly subscriptions: Map<SubscriptionId, ActiveSubscription> =
    new Map();
  private readonly waitingSubscriptions = new Set<SubscriptionId>();
  private nextSubCounter = 1;

  /**
   * In-flight publishes awaiting either an error frame or the settle
   * timeout. Keyed by the client-chosen publish id; entries are removed
   * by whichever fires first.
   */
  private readonly pendingPublishes: Map<PublishId, Deferred<void>> = new Map();
  private nextPublishCounter = 1;

  private reconnectAttempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private socketOpenedAt: number | undefined;

  /** Resolves on the next "ready" and rejects when the client stops trying. */
  private readyDeferred: Deferred<void> | null = null;

  /** Cached token; reused on non-4401 reconnects, refreshed on 4401. */
  private cachedToken: string | null = null;

  constructor(opts: ClientOptions) {
    if (!opts.wssUrl) {
      throw new ClientUsageError("wssUrl is required");
    }
    if (typeof opts.getToken !== "function") {
      throw new ClientUsageError("getToken is required");
    }

    this.opts = opts;
    this.reconnectOpts = {
      ...DEFAULT_RECONNECT,
      ...(opts.reconnect ?? {}),
    };

    const ctor =
      opts.WebSocket ??
      (globalThis as unknown as { WebSocket?: typeof WebSocket }).WebSocket;
    if (!ctor) {
      throw new ClientUsageError(
        "No WebSocket constructor available; provide opts.WebSocket on non-browser hosts",
      );
    }
    this.WebSocketCtor = ctor;
  }

  /** Current connection state. */
  get connectionState(): ConnectionState {
    return this.state;
  }

  /** Number of currently-tracked subscriptions (local view). */
  get subscriptionCount(): number {
    return this.subscriptions.size;
  }

  subscribe(
    stream: string,
    callback: SubscriptionCallback,
  ): Promise<SubscriptionId>;
  subscribe(
    stream: string,
    key: string | undefined,
    callback: SubscriptionCallback,
  ): Promise<SubscriptionId>;
  async subscribe(
    stream: string,
    keyOrCallback: string | undefined | SubscriptionCallback,
    maybeCallback?: SubscriptionCallback,
  ): Promise<SubscriptionId> {
    if (this.state === "closing" || this.state === "closed") {
      throw new ClientUsageError("Client is closed");
    }

    let key: string | undefined;
    let callback: SubscriptionCallback;
    if (typeof keyOrCallback === "function") {
      key = undefined;
      callback = keyOrCallback;
    } else {
      key = keyOrCallback;
      if (typeof maybeCallback !== "function") {
        throw new ClientUsageError("callback is required");
      }
      callback = maybeCallback;
    }

    const id = this.nextId();
    this.subscriptions.set(id, { stream, key, callback, retryAttempt: 0 });

    if (this.state === "ready") {
      this.send(this.subscribeFrame(id, stream, key));
    } else {
      // Opening the socket sends subscriptions waiting for readiness.
      this.waitingSubscriptions.add(id);
      await this.ensureReady();
    }
    return id;
  }

  publish(stream: string, payload: unknown): Promise<void>;
  publish(
    stream: string,
    key: string | undefined,
    payload: unknown,
  ): Promise<void>;
  async publish(
    stream: string,
    keyOrPayload: string | undefined | unknown,
    maybePayload?: unknown,
  ): Promise<void> {
    if (this.state === "closing" || this.state === "closed") {
      throw new ClientUsageError("Client is closed");
    }

    let key: string | undefined;
    let payload: unknown;
    if (arguments.length <= 2) {
      key = undefined;
      payload = keyOrPayload;
    } else {
      key = keyOrPayload as string | undefined;
      payload = maybePayload;
    }

    await this.ensureReady();

    const id = this.nextPublishCid();
    const def = deferred<void>();
    this.pendingPublishes.set(id, def);

    const settleMs = this.opts.publishSettleMs ?? 250;
    const timer = setTimeout(() => {
      // Only resolve if no error has claimed this id in the meantime.
      if (this.pendingPublishes.delete(id)) {
        def.resolve();
      }
    }, settleMs);
    // Some Node WebSocket impls keep the event loop alive via setTimeout.
    // unref() is a no-op in browsers (where this object isn't returned).
    const t = timer as { unref?: () => void };
    t.unref?.();

    this.send(this.publishFrame(id, stream, key, payload));

    return def.promise.finally(() => clearTimeout(timer));
  }

  async unsubscribe(id: SubscriptionId): Promise<void> {
    if (!this.removeSubscription(id)) return;
    if (this.state === "ready") {
      this.send({ type: "unsubscribe", id });
    }
    // If not ready, the next reconnect's replay simply omits this id. The
    // server's previous connection has been torn down, so no stale sub.
  }

  /** Graceful close. After this call, no more subscribes accepted. */
  async close(): Promise<void> {
    if (this.isClosingOrClosed()) return;
    this.state = "closing";
    this.emitState();

    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    const ws = this.ws;
    this.ws = null;
    this.socketOpenedAt = undefined;
    this.clearSubscriptionRetries();
    if (ws) {
      try {
        ws.close(1000, "client close");
      } catch {
        // ignore
      }
    }
    this.subscriptions.clear();
    this.rejectPendingPublishes(
      new ConnectionClosedError(1000, "client close"),
    );

    this.rejectReady(new WssMuxError("client closed"));

    this.state = "closed";
    this.emitState();
  }

  // --- internals ---

  private nextId(): SubscriptionId {
    return `sub-${this.nextSubCounter++}`;
  }

  private nextPublishCid(): PublishId {
    return `pub-${this.nextPublishCounter++}`;
  }

  private subscribeFrame(
    id: SubscriptionId,
    stream: string,
    key: string | undefined,
  ): SubscribeFrame {
    const frame: SubscribeFrame = { type: "subscribe", id, stream };
    if (key !== undefined) frame.key = key;
    return frame;
  }

  private publishFrame(
    id: PublishId,
    stream: string,
    key: string | undefined,
    payload: unknown,
  ): PublishFrame {
    const frame: PublishFrame = { type: "publish", id, stream, payload };
    if (key !== undefined) frame.key = key;
    return frame;
  }

  private async ensureReady(): Promise<void> {
    if (this.state === "ready") return;
    const ready = this.getReadyDeferred();
    if (this.state === "idle") {
      void this.connect(true).catch((error) => this.rejectReady(error));
    }
    return ready.promise;
  }

  private getReadyDeferred(): Deferred<void> {
    if (!this.readyDeferred) {
      this.readyDeferred = deferred<void>();
      // Reconnect can run without callers. Mark the shared promise handled
      // while preserving its rejection for callers that do await it.
      void this.readyDeferred.promise.catch(() => {});
    }
    return this.readyDeferred;
  }

  private rejectReady(error: unknown): void {
    const ready = this.readyDeferred;
    this.readyDeferred = null;
    for (const id of this.waitingSubscriptions) {
      this.removeSubscription(id);
    }
    this.waitingSubscriptions.clear();
    ready?.reject(error);
  }

  private isClosingOrClosed(): boolean {
    return this.state === "closing" || this.state === "closed";
  }

  private async connect(refreshToken: boolean): Promise<void> {
    const reconnecting = this.state === "reconnecting";
    this.state = "connecting";
    this.emitState();
    if (this.isClosingOrClosed()) return;

    if (refreshToken || this.cachedToken === null) {
      let token: string;
      try {
        token = await this.opts.getToken();
      } catch (error) {
        if (this.isClosingOrClosed()) return;
        if (reconnecting) {
          this.scheduleReconnect(true);
        } else {
          this.rejectReady(error);
          this.state = "idle";
          this.emitState();
        }
        return;
      }
      if (this.isClosingOrClosed()) return;
      this.cachedToken = token;
    }

    let ws: WebSocket;
    try {
      ws = new this.WebSocketCtor(this.opts.wssUrl, [SUBPROTOCOL_JSON]);
    } catch {
      // Synchronous ctor failure — schedule reconnect.
      this.scheduleReconnect(false);
      return;
    }

    this.ws = ws;

    ws.addEventListener("open", () => this.onOpen(ws, reconnecting));
    ws.addEventListener("message", (e) => {
      if (this.ws === ws) this.onMessage(e as MessageEvent<string>);
    });
    ws.addEventListener("close", (e) => {
      if (this.ws === ws) this.onClose(e as CloseEvent);
    });
    ws.addEventListener("error", () => {
      // Error events precede a close event; close handler does the work.
    });
  }

  private onOpen(ws: WebSocket, reconnecting: boolean): void {
    if (this.ws !== ws || this.isClosingOrClosed()) {
      ws.close(1000, "client close");
      return;
    }
    this.socketOpenedAt = performance.now();
    this.state = "authenticating";
    this.emitState();
    if (this.ws !== ws) return;

    this.send({ type: "auth", token: this.cachedToken ?? "" });
    if (this.ws !== ws) return;

    // Reconnects also replay established subscriptions. Snapshot the map
    // before the callback, where new subscriptions send their own frames.
    const subscriptionIds = reconnecting
      ? [...this.subscriptions.keys()]
      : this.waitingSubscriptions;
    // Ack-by-absence: assume auth succeeded. A 4401 close arrives if not.
    this.state = "ready";
    this.emitState();
    if (this.ws !== ws) return;

    for (const id of subscriptionIds) {
      const sub = this.subscriptions.get(id);
      if (sub) this.send(this.subscribeFrame(id, sub.stream, sub.key));
    }
    if (this.ws !== ws) return;

    if (this.readyDeferred) {
      this.waitingSubscriptions.clear();
      this.readyDeferred.resolve();
      this.readyDeferred = null;
    }
  }

  private onMessage(event: MessageEvent<string>): void {
    let frame: ServerFrame;
    try {
      frame = JSON.parse(event.data) as ServerFrame;
    } catch {
      // Server is well-behaved; ignore malformed frames defensively.
      return;
    }

    if (frame.type === "event") {
      this.reconnectAttempt = 0;
      const sub = this.subscriptions.get(frame.id);
      if (sub) sub.callback(frame);
      return;
    }

    if (frame.type === "error") {
      const err = new ProtocolError(frame.code, frame.message, frame.id);
      if (frame.id) {
        // Pending publish? Match by id and reject the awaited promise.
        // We also fire onError below so the consumer sees a uniform
        // error channel regardless of whether they awaited the call.
        const pending = this.pendingPublishes.get(frame.id);
        if (pending) {
          this.pendingPublishes.delete(frame.id);
          pending.reject(err);
        } else if (SUB_FATAL_CODES.has(frame.code)) {
          this.removeSubscription(frame.id);
        } else if (frame.code === "rate_limited") {
          this.retrySubscription(frame.id);
        }
      }
      this.opts.onError?.(err);
    }
  }

  private onClose(event: CloseEvent): void {
    this.ws = null;
    // Check elapsed time here so a delayed timer cannot affect the budget.
    if (
      this.socketOpenedAt !== undefined &&
      performance.now() - this.socketOpenedAt >= STABLE_CONNECTION_MS
    ) {
      this.reconnectAttempt = 0;
    }
    this.socketOpenedAt = undefined;
    this.clearSubscriptionRetries();

    // Pending publishes lose their server-side fate when the WS drops;
    // the next connection won't see any error frame for them. Reject
    // them now regardless of whether we'll reconnect.
    this.rejectPendingPublishes(
      new ConnectionClosedError(event.code, event.reason),
    );

    if (this.isClosingOrClosed()) return;

    // 4400 is a protocol bug on our side; don't loop reconnects.
    if (event.code === CLOSE_BAD_FRAME) {
      this.state = "closed";
      this.rejectReady(new ConnectionClosedError(event.code, event.reason));
      this.emitState();
      return;
    }

    const refreshToken = event.code === CLOSE_UNAUTHENTICATED;
    this.scheduleReconnect(refreshToken);
  }

  private scheduleReconnect(refreshToken: boolean): void {
    if (this.reconnectAttempt >= this.reconnectOpts.maxAttempts) {
      this.state = "closed";
      this.rejectReady(new WssMuxError("reconnect attempts exhausted"));
      this.emitState();
      return;
    }

    this.state = "reconnecting";
    const delayMs = this.backoffDelay(this.reconnectAttempt);
    this.reconnectAttempt += 1;
    this.getReadyDeferred();
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.connect(refreshToken).catch((error) => this.rejectReady(error));
    }, delayMs);
    this.emitState();
  }

  private backoffDelay(attempt: number): number {
    const limit = Math.min(
      this.reconnectOpts.initialBackoffMs *
        Math.pow(this.reconnectOpts.backoffMultiplier, attempt),
      this.reconnectOpts.maxBackoffMs,
    );
    return Math.random() * limit;
  }

  private retrySubscription(id: SubscriptionId): void {
    const sub = this.subscriptions.get(id);
    if (!sub || sub.retryTimer !== undefined) return;
    if (sub.retryAttempt >= MAX_SUBSCRIPTION_RETRIES) {
      this.removeSubscription(id);
      return;
    }
    const delayMs = this.backoffDelay(sub.retryAttempt);
    sub.retryAttempt += 1;
    sub.retryTimer = setTimeout(() => {
      sub.retryTimer = undefined;
      const ws = this.ws;
      try {
        this.send(this.subscribeFrame(id, sub.stream, sub.key));
      } catch {
        // A disconnect cancels retries and replay handles the next socket.
        if (this.ws === ws) this.retrySubscription(id);
      }
    }, delayMs);
  }

  private removeSubscription(id: SubscriptionId): boolean {
    const sub = this.subscriptions.get(id);
    if (!sub) return false;
    clearTimeout(sub.retryTimer);
    return this.subscriptions.delete(id);
  }

  private clearSubscriptionRetries(): void {
    for (const sub of this.subscriptions.values()) {
      clearTimeout(sub.retryTimer);
      sub.retryTimer = undefined;
      sub.retryAttempt = 0;
    }
  }

  private send(
    frame: AuthFrame | SubscribeFrame | UnsubscribeFrame | PublishFrame,
  ): void {
    const ws = this.ws;
    if (!ws || ws.readyState !== ws.OPEN) return;
    ws.send(JSON.stringify(frame));
  }

  private rejectPendingPublishes(err: WssMuxError): void {
    if (this.pendingPublishes.size === 0) return;
    for (const def of this.pendingPublishes.values()) {
      def.reject(err);
    }
    this.pendingPublishes.clear();
  }

  private emitState(): void {
    this.opts.onStateChange?.(this.state);
  }
}

interface Deferred<T> {
  promise: Promise<T>;
  resolve: (v: T) => void;
  reject: (e: unknown) => void;
}

function deferred<T>(): Deferred<T> {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}
