//! Public client surface plus the drive task that owns the WebSocket.
//!
//! Design:
//! - `WssMuxClient` is a cheap handle. It holds a `mpsc::Sender<Command>`
//!   into a single drive task that owns the WebSocket. The drive task
//!   reads incoming frames and processes outgoing commands in a single
//!   `tokio::select!`.
//! - Subscriptions are tracked by the drive task. On reconnect they are
//!   replayed; on a fatal per-subscription error frame the corresponding
//!   `Subscription` receiver is closed.
//! - Token refresh: the user supplies a `get_token` callback. It is
//!   invoked on the initial connect and on close-code 4401; cached and
//!   reused on other reconnects.
//!
//! `ClientBuilder::build` opens the initial WebSocket and writes auth.
//! It then hands the socket to the drive task, which owns it and any
//! reconnected sockets for the rest of the client's lifetime.

use std::collections::{hash_map::RandomState, HashMap};
use std::future::Future;
use std::hash::BuildHasher;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures_util::sink::SinkExt;
use futures_util::stream::StreamExt;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::time::{self, Instant};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;

use crate::error::WssMuxError;
use crate::types::{
    ClientFrame, ErrorCode, PublishId, ServerFrame, SubscriptionId, CLOSE_BAD_FRAME,
    CLOSE_UNAUTHENTICATED, SUBPROTOCOL_JSON,
};
use crate::EventFrame;

use futures_util::stream::FuturesUnordered;
use serde_json::Value;
use tokio::sync::watch;

/// Lifecycle phase of a client's connection. Pushed by the SDK on
/// every transition; observe via [`WssMuxClient::state_changes`] or
/// sample with [`WssMuxClient::state`]. Variants and transition
/// vocabulary match the TypeScript SDK's `onStateChange`.
///
/// Typical happy path:
/// `Idle → Connecting → Authenticating → Ready`.
///
/// On a transient server-side close the drive task walks
/// `Ready → Reconnecting → Connecting → Authenticating → Ready`.
///
/// On `client.close()`: `… → Closing → Closed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnectionState {
    /// No connection attempt has started.
    Idle,
    /// TCP + WebSocket upgrade in progress.
    Connecting,
    /// WS open; the auth frame is being / has just been written.
    /// Auth is acked by absence — a 4401 close shortly after means
    /// the token was rejected and the drive will transition to
    /// `Reconnecting`. Reconnects also check for a Pong after auth.
    Authenticating,
    /// Connection is up and serving subscribe / publish.
    Ready,
    /// A close was observed; the drive is backing off before
    /// re-connecting.
    Reconnecting,
    /// `client.close()` is in progress; the WS is being drained.
    Closing,
    /// Terminal. No further state changes will be emitted.
    Closed,
}

/// Reconnect/backoff configuration. Defaults match the TypeScript SDK.
#[derive(Debug, Clone)]
pub struct ReconnectOptions {
    /// Cap on reconnect attempts. `None` = no cap.
    pub max_attempts: Option<u32>,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub backoff_multiplier: f64,
}

impl Default for ReconnectOptions {
    fn default() -> Self {
        Self {
            max_attempts: None,
            initial_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(30),
            backoff_multiplier: 2.0,
        }
    }
}

/// Builder for [`WssMuxClient`].
pub struct ClientBuilder {
    url: Option<String>,
    get_token: Option<BoxedTokenSource>,
    reconnect: ReconnectOptions,
    publish_settle: Duration,
    options: ClientOptions,
}

struct ClientOptions {
    subscription_capacity: usize,
    token_timeout: Duration,
    connect_timeout: Duration,
    ping_interval: Duration,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            subscription_capacity: 1024,
            token_timeout: Duration::from_secs(30),
            connect_timeout: Duration::from_secs(30),
            ping_interval: Duration::from_secs(30),
        }
    }
}

const MAX_SUBSCRIBE_RETRIES: u32 = 8;
const STABLE_CONNECTION: Duration = Duration::from_secs(5);

/// Default time `publish()` waits for a possible error frame before
/// resolving. Matches the TypeScript SDK's `publishSettleMs` default.
const DEFAULT_PUBLISH_SETTLE: Duration = Duration::from_millis(250);

/// Boxed async token source. The closure is invoked on initial connect
/// and on reconnect after close code 4401.
type BoxedTokenSource = Box<
    dyn FnMut() -> Pin<Box<dyn Future<Output = Result<String, WssMuxError>> + Send>>
        + Send
        + 'static,
>;

impl ClientBuilder {
    fn new() -> Self {
        Self {
            url: None,
            get_token: None,
            reconnect: ReconnectOptions::default(),
            publish_settle: DEFAULT_PUBLISH_SETTLE,
            options: ClientOptions::default(),
        }
    }

    /// Full WebSocket URL: `ws://host[:port]/path` or
    /// `wss://host[:port]/path`.
    pub fn url(mut self, url: impl Into<String>) -> Self {
        self.url = Some(url.into());
        self
    }

    /// Async callback that returns the current auth token.
    pub fn get_token<F, Fut>(mut self, mut f: F) -> Self
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: Future<Output = Result<String, WssMuxError>> + Send + 'static,
    {
        self.get_token = Some(Box::new(move || Box::pin(f())));
        self
    }

    /// Override reconnect behavior. Defaults are sensible for cloud
    /// deployments; tune for tighter retry budgets in tests.
    pub fn reconnect(mut self, opts: ReconnectOptions) -> Self {
        self.reconnect = opts;
        self
    }

    /// How long [`WssMuxClient::publish`] waits for a possible error
    /// frame before resolving. Ack-by-absence: within this window
    /// either an error arrives (reject) or the publish is accepted.
    /// Default 250 ms — comfortably above typical wide-area RTT.
    pub fn publish_settle(mut self, dur: Duration) -> Self {
        self.publish_settle = dur;
        self
    }

    /// Maximum queued events per subscription. Defaults to 1024.
    /// Must be between 1 and [`tokio::sync::Semaphore::MAX_PERMITS`].
    pub fn subscription_capacity(mut self, capacity: usize) -> Self {
        self.options.subscription_capacity = capacity;
        self
    }

    /// Time allowed for each token request. Defaults to 30 seconds.
    pub fn token_timeout(mut self, timeout: Duration) -> Self {
        self.options.token_timeout = timeout;
        self
    }

    /// Time allowed to establish a WebSocket connection, including writing
    /// auth and checking that a reconnect is usable. Defaults to 30 seconds.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.options.connect_timeout = timeout;
        self
    }

    /// Interval between WebSocket Pings. Defaults to 30 seconds.
    /// Must be positive. Two intervals of silence end the connection.
    pub fn ping_interval(mut self, interval: Duration) -> Self {
        self.options.ping_interval = interval;
        self
    }

    /// Connect and authenticate, returning a client handle.
    ///
    /// Returns once the WebSocket is open and the auth frame has been
    /// written. Auth is acked by absence — a 4401 close shortly after
    /// indicates the token was rejected; that surfaces on the next
    /// `subscribe()` call or via the subscription's `recv()`.
    pub async fn build(self) -> Result<WssMuxClient, WssMuxError> {
        let (client, mut drive) = self.into_drive()?;
        let conn = drive.connect().await?;
        drive.set_state(ConnectionState::Ready);
        tokio::spawn(drive.run(conn, client.inner.shutdown.clone()));
        Ok(client)
    }

    fn into_drive(self) -> Result<(WssMuxClient, Drive), WssMuxError> {
        let url = self
            .url
            .ok_or_else(|| WssMuxError::Usage("url is required".into()))?;
        let get_token = self
            .get_token
            .ok_or_else(|| WssMuxError::Usage("get_token is required".into()))?;

        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&self.options.subscription_capacity)
        {
            return Err(WssMuxError::Usage("invalid subscription capacity".into()));
        }
        let interval = self.options.ping_interval;
        if interval.is_zero()
            || Instant::now()
                .checked_add(interval.saturating_mul(2))
                .is_none()
        {
            return Err(WssMuxError::Usage("invalid ping interval".into()));
        }

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (state_tx, state_rx) = watch::channel(ConnectionState::Idle);
        let inner = Arc::new(ClientInner {
            cmd_tx,
            shutdown: Arc::new(Notify::new()),
            state_rx,
        });

        let drive = Drive {
            url,
            get_token,
            reconnect: self.reconnect,
            publish_settle: self.publish_settle,
            options: self.options,
            cmd_rx,
            client: Arc::downgrade(&inner),
            cached_token: None,
            subs: HashMap::new(),
            next_sub_counter: 1,
            pending_pubs: HashMap::new(),
            next_pub_counter: 1,
            state_tx,
        };
        Ok((WssMuxClient { inner }, drive))
    }
}

/// Handle to the wss-mux SDK. Cheap to clone — internally `Arc`-shared.
#[derive(Clone)]
pub struct WssMuxClient {
    inner: Arc<ClientInner>,
}

struct ClientInner {
    cmd_tx: mpsc::UnboundedSender<Command>,
    shutdown: Arc<Notify>,
    state_rx: watch::Receiver<ConnectionState>,
}

impl Drop for ClientInner {
    fn drop(&mut self) {
        self.shutdown.notify_one();
    }
}

impl WssMuxClient {
    /// Create a new builder.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    /// Current connection state. Cheap snapshot — no await, no clone.
    /// Pair with [`Self::state_changes`] when you want to drive UI off
    /// the transition stream.
    pub fn state(&self) -> ConnectionState {
        *self.inner.state_rx.borrow()
    }

    /// Returns a [`watch::Receiver`] that observes connection-state
    /// transitions. Each call returns a fresh receiver initialized at
    /// the current state, so awaiting `changed()` once yields the
    /// *next* transition, not the current one. Mirrors the TS SDK's
    /// `onStateChange` callback in idiomatic async Rust.
    ///
    /// ```no_run
    /// # async fn run(client: wss_mux_client::WssMuxClient) {
    /// let mut rx = client.state_changes();
    /// while rx.changed().await.is_ok() {
    ///     let s = *rx.borrow();
    ///     println!("state -> {s:?}");
    /// }
    /// # }
    /// ```
    pub fn state_changes(&self) -> watch::Receiver<ConnectionState> {
        let mut rx = self.inner.state_rx.clone();
        rx.borrow_and_update();
        rx
    }

    /// Subscribe to events on `stream`, optionally narrowed by `key`.
    ///
    /// Returns a [`Subscription`] whose `recv()` yields incoming events
    /// (or per-sub errors). Dropping the subscription unsubscribes on
    /// the server side.
    pub async fn subscribe(
        &self,
        stream: impl Into<String>,
        key: Option<&str>,
    ) -> Result<Subscription, WssMuxError> {
        let (resp_tx, resp_rx) = oneshot::channel();
        self.inner
            .cmd_tx
            .send(Command::Subscribe {
                stream: stream.into(),
                key: key.map(str::to_owned),
                resp: resp_tx,
            })
            .map_err(|_| WssMuxError::Closed)?;
        resp_rx.await.map_err(|_| WssMuxError::Closed)?
    }

    /// Emit an event on `stream`. Identical downstream semantics to
    /// HTTP `POST /events` — same per-subscription delivery, same peer
    /// fanout. The connection's principals must intersect the stream's
    /// `publish` audience on the server; otherwise the call rejects
    /// with [`WssMuxError::Protocol`] (`unauthorized_publish`).
    ///
    /// Ack-by-absence: the server does not send a success frame. The
    /// returned future resolves once the configured publish settle
    /// window elapses without an error frame matching the publish's
    /// id. If an error arrives in the window the future rejects with
    /// the matching `Protocol` error. If the connection drops while
    /// pending, it rejects with [`WssMuxError::ConnectionClosed`].
    pub async fn publish(
        &self,
        stream: impl Into<String>,
        key: Option<&str>,
        payload: Value,
    ) -> Result<(), WssMuxError> {
        let (resp_tx, resp_rx) = oneshot::channel();
        self.inner
            .cmd_tx
            .send(Command::Publish {
                stream: stream.into(),
                key: key.map(str::to_owned),
                payload,
                resp: resp_tx,
            })
            .map_err(|_| WssMuxError::Closed)?;
        resp_rx.await.map_err(|_| WssMuxError::Closed)?
    }

    /// Graceful close. After this call no more operations are accepted.
    /// Active subscriptions' receivers will return `None`.
    pub async fn close(self) -> Result<(), WssMuxError> {
        self.inner.shutdown.notify_one();
        let mut states = self.state_changes();
        let _ = time::timeout(
            Duration::from_millis(1500),
            states.wait_for(|state| *state == ConnectionState::Closed),
        )
        .await;
        Ok(())
    }
}

/// Owned event stream for a single subscription. On drop the SDK sends
/// an unsubscribe over the wire (best-effort — if the connection is
/// already gone, the drop is silent).
pub struct Subscription {
    id: SubscriptionId,
    rx: mpsc::Receiver<EventFrame>,
    terminal: Option<oneshot::Receiver<WssMuxError>>,
    client: Arc<ClientInner>,
}

impl Subscription {
    /// Subscription id assigned by the SDK.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Receive the next event or per-subscription error. Returns `None`
    /// when the subscription is terminated (server-side fatal error,
    /// client close, or unsubscribe).
    pub async fn recv(&mut self) -> Option<Result<EventFrame, WssMuxError>> {
        if let Some(event) = self.rx.recv().await {
            return Some(Ok(event));
        }
        let error = self.terminal.as_mut()?.await.ok();
        self.terminal = None;
        error.map(Err)
    }

    /// Explicitly unsubscribe. Idempotent; equivalent to dropping the
    /// subscription.
    pub async fn unsubscribe(mut self) -> Result<(), WssMuxError> {
        let id = std::mem::take(&mut self.id);
        if id.is_empty() {
            return Ok(());
        }
        // Send via the drop path so close-then-drop is a single behavior.
        self.send_unsub(&id);
        Ok(())
    }

    fn send_unsub(&mut self, id: &str) {
        self.rx.close();
        let _ = self
            .client
            .cmd_tx
            .send(Command::Unsubscribe { id: id.into() });
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if !self.id.is_empty() {
            let id = std::mem::take(&mut self.id);
            self.send_unsub(&id);
        }
    }
}

// --- internals ---

type SubscribeResponse = oneshot::Sender<Result<Subscription, WssMuxError>>;
type PublishResponse = oneshot::Sender<Result<(), WssMuxError>>;

enum Command {
    Subscribe {
        stream: String,
        key: Option<String>,
        resp: SubscribeResponse,
    },
    Unsubscribe {
        id: SubscriptionId,
    },
    Publish {
        stream: String,
        key: Option<String>,
        payload: Value,
        resp: PublishResponse,
    },
}

struct ActiveSub {
    stream: String,
    key: Option<String>,
    tx: mpsc::Sender<EventFrame>,
    // Keep the terminal error outside the event queue so a full queue can
    // drain in order before the receiver sees the error.
    terminal: oneshot::Sender<WssMuxError>,
    waiting: Option<WaitingSub>,
    retries: u32,
    retry_scheduled: bool,
}

struct WaitingSub {
    resp: SubscribeResponse,
    rx: mpsc::Receiver<EventFrame>,
    terminal: oneshot::Receiver<WssMuxError>,
}

impl ActiveSub {
    fn is_live(&self) -> bool {
        !self.tx.is_closed()
            && !self
                .waiting
                .as_ref()
                .is_some_and(|sub| sub.resp.is_closed())
    }

    async fn subscribe(
        &mut self,
        conn: &mut Connection,
        id: &str,
        client: &Weak<ClientInner>,
    ) -> Result<(), WssMuxError> {
        send_frame(
            conn,
            &ClientFrame::Subscribe {
                id: id.into(),
                stream: self.stream.clone(),
                key: self.key.clone(),
            },
        )
        .await?;

        if let Some(waiting) = self.waiting.take() {
            if let Some(client) = client.upgrade() {
                let _ = waiting.resp.send(Ok(Subscription {
                    id: id.into(),
                    rx: waiting.rx,
                    terminal: Some(waiting.terminal),
                    client,
                }));
            }
        }
        Ok(())
    }

    fn end(self, error: WssMuxError) {
        if let Some(waiting) = self.waiting {
            let _ = waiting.resp.send(Err(error));
        } else {
            let _ = self.terminal.send(error);
        }
    }
}

struct Drive {
    url: String,
    get_token: BoxedTokenSource,
    reconnect: ReconnectOptions,
    publish_settle: Duration,
    options: ClientOptions,
    cmd_rx: mpsc::UnboundedReceiver<Command>,
    client: Weak<ClientInner>,
    cached_token: Option<String>,
    subs: HashMap<SubscriptionId, ActiveSub>,
    next_sub_counter: u64,
    // Publishes stay here until their settle timer, a matching protocol
    // error, or the end of their connection.
    pending_pubs: HashMap<PublishId, PublishResponse>,
    next_pub_counter: u64,
    state_tx: watch::Sender<ConnectionState>,
}

type IdTimers = FuturesUnordered<Pin<Box<dyn Future<Output = String> + Send>>>;

impl Drive {
    fn set_state(&self, state: ConnectionState) {
        self.state_tx.send_if_modified(|current| {
            if *current == state {
                return false;
            }
            *current = state;
            true
        });
    }

    async fn run(mut self, initial: Connection, shutdown: Arc<Notify>) {
        let mut connection = Some(initial);
        // Closing takes precedence over queued work and can cancel any
        // async network operation, including reconnect and socket writes.
        let result = tokio::select! {
            biased;
            _ = shutdown.notified() => Ok(()),
            result = self.run_connections(&mut connection) => result,
        };

        self.cmd_rx.close();
        if result.is_ok() {
            self.set_state(ConnectionState::Closing);
            if let Some(mut conn) = connection.take() {
                let close = Message::Close(Some(CloseFrame {
                    code: CloseCode::Normal,
                    reason: "client close".into(),
                }));
                let _ = time::timeout(Duration::from_secs(1), conn.ws.send(close)).await;
            }
        }

        let error = result.as_ref().err().unwrap_or(&WssMuxError::Closed);
        self.fail_pending_publishes(error);
        for (_, sub) in self.subs.drain() {
            if result.is_err() {
                sub.end(error.clone());
            }
        }
        // Calls queued during an outage receive the terminal error even
        // though they never reached a socket.
        while let Ok(cmd) = self.cmd_rx.try_recv() {
            match cmd {
                Command::Subscribe { resp, .. } => {
                    let _ = resp.send(Err(error.clone()));
                }
                Command::Publish { resp, .. } => {
                    let _ = resp.send(Err(error.clone()));
                }
                Command::Unsubscribe { .. } => {}
            }
        }
        self.set_state(ConnectionState::Closed);
    }

    async fn run_connections(
        &mut self,
        connection: &mut Option<Connection>,
    ) -> Result<(), WssMuxError> {
        let mut attempt = 0u32;
        let mut replay = false;
        loop {
            let conn = connection.as_mut().expect("a live connection");
            let Err(mut error) = self.run_one_connection(conn, replay).await else {
                return Ok(());
            };
            if conn.received_event || conn.opened_at.elapsed() >= STABLE_CONNECTION {
                attempt = 0;
            }
            *connection = None;
            self.fail_pending_publishes(&error);

            loop {
                match error {
                    WssMuxError::ConnectionClosed {
                        code: CLOSE_BAD_FRAME,
                        ..
                    } => return Err(error),
                    WssMuxError::ConnectionClosed {
                        code: CLOSE_UNAUTHENTICATED,
                        ..
                    } => {
                        self.cached_token = None;
                    }
                    _ => {}
                }
                if self
                    .reconnect
                    .max_attempts
                    .is_some_and(|cap| attempt >= cap)
                {
                    return Err(WssMuxError::ReconnectExhausted);
                }

                self.set_state(ConnectionState::Reconnecting);
                self.subs.retain(|_, sub| sub.is_live());
                time::sleep(backoff(attempt, &self.reconnect)).await;
                attempt = attempt.saturating_add(1);

                match self.connect().await {
                    Ok(conn) => {
                        *connection = Some(conn);
                        replay = true;
                        break;
                    }
                    Err(failure) => error = failure,
                }
            }
        }
    }

    async fn run_one_connection(
        &mut self,
        conn: &mut Connection,
        replay: bool,
    ) -> Result<(), WssMuxError> {
        if replay {
            self.subs.retain(|_, sub| sub.is_live());
            for (id, sub) in &mut self.subs {
                if sub.is_live() {
                    sub.retries = 0;
                    sub.retry_scheduled = false;
                    sub.subscribe(conn, id, &self.client).await?;
                }
            }
            self.set_state(ConnectionState::Ready);
        }

        let mut settles = IdTimers::new();
        let mut retries = IdTimers::new();
        let interval = self.options.ping_interval;
        let mut pings = time::interval_at(Instant::now() + interval, interval);
        pings.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                cmd = self.cmd_rx.recv() => match cmd {
                    Some(Command::Subscribe { stream, key, resp }) if !resp.is_closed() => {
                        let id = format!("sub-{}", self.next_sub_counter);
                        self.next_sub_counter += 1;
                        let (tx, rx) = mpsc::channel(self.options.subscription_capacity);
                        let (terminal, error_rx) = oneshot::channel();
                        let sub = self.subs.entry(id.clone()).or_insert(ActiveSub {
                            stream,
                            key,
                            tx,
                            terminal,
                            waiting: Some(WaitingSub { resp, rx, terminal: error_rx }),
                            retries: 0,
                            retry_scheduled: false,
                        });
                        // Keep the entry and the caller if this write fails.
                        sub.subscribe(conn, &id, &self.client).await?;
                    }
                    Some(Command::Unsubscribe { id }) => {
                        if self.subs.remove(&id).is_some() {
                            send_frame(conn, &ClientFrame::Unsubscribe { id }).await?;
                        }
                    }
                    Some(Command::Publish { stream, key, payload, resp }) => {
                        let id = format!("pub-{}", self.next_pub_counter);
                        self.next_pub_counter += 1;
                        let frame = ClientFrame::Publish { id: id.clone(), stream, key, payload };
                        if let Err(error) = send_frame(conn, &frame).await {
                            let _ = resp.send(Err(error.clone()));
                            return Err(error);
                        }
                        self.pending_pubs.insert(id.clone(), resp);
                        schedule(&settles, id, self.publish_settle);
                    }
                    Some(_) => {}
                    None => return Ok(()),
                },
                Some(id) = settles.next(), if !settles.is_empty() => {
                    if let Some(resp) = self.pending_pubs.remove(&id) {
                        let _ = resp.send(Ok(()));
                    }
                }
                Some(id) = retries.next(), if !retries.is_empty() => {
                    if let Some(sub) = self.subs.get_mut(&id).filter(|sub| sub.is_live()) {
                        sub.retry_scheduled = false;
                        sub.subscribe(conn, &id, &self.client).await?;
                    }
                }
                _ = pings.tick() => conn.send(Message::Ping(Vec::new())).await?,
                _ = time::sleep_until(conn.silence_deadline()) => return Err(silent_connection()),
                message = conn.read() => {
                    match message? {
                        Message::Text(text) => {
                            // Ignore malformed text and binary frames on the JSON subprotocol.
                            if let Ok(frame) = serde_json::from_str(&text) {
                                if let Some(id) = self.dispatch(frame, conn, &retries) {
                                    send_frame(conn, &ClientFrame::Unsubscribe { id }).await?;
                                }
                            }
                        }
                        Message::Ping(_) => {
                            // Tungstenite queues the Pong on read and flushes it on the next read or write.
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    fn dispatch(
        &mut self,
        frame: ServerFrame,
        conn: &mut Connection,
        retries: &IdTimers,
    ) -> Option<SubscriptionId> {
        match frame {
            ServerFrame::Event {
                id,
                stream,
                key,
                payload,
            } => {
                conn.received_event = true;
                let sub = self.subs.get(&id)?;
                let event = EventFrame {
                    id: id.clone(),
                    stream,
                    key,
                    payload,
                };
                if let Err(error) = sub.tx.try_send(event) {
                    if let Some(sub) = self.subs.remove(&id) {
                        if matches!(error, mpsc::error::TrySendError::Full(_)) {
                            sub.end(WssMuxError::Protocol {
                                code: ErrorCode::Overflow,
                                message: "subscription event buffer is full".into(),
                                id: Some(id.clone()),
                            });
                        }
                    }
                    return Some(id);
                }
            }
            ServerFrame::Error {
                code,
                message,
                id: Some(id),
            } => {
                if let Some(resp) = self.pending_pubs.remove(&id) {
                    let _ = resp.send(Err(WssMuxError::Protocol {
                        code,
                        message,
                        id: Some(id),
                    }));
                    return None;
                }
                if code == ErrorCode::RateLimited {
                    let sub = self.subs.get_mut(&id).filter(|sub| sub.is_live())?;
                    if sub.retry_scheduled {
                        return None;
                    }
                    if sub.retries < MAX_SUBSCRIBE_RETRIES {
                        let delay = backoff(sub.retries, &self.reconnect);
                        sub.retries += 1;
                        sub.retry_scheduled = true;
                        schedule(retries, id, delay);
                        return None;
                    }
                }
                if matches!(
                    code,
                    ErrorCode::RateLimited
                        | ErrorCode::UnknownStream
                        | ErrorCode::UnauthorizedSubscribe
                        | ErrorCode::DuplicateSubscriptionId
                        | ErrorCode::Overflow
                ) {
                    if let Some(sub) = self.subs.remove(&id) {
                        sub.end(WssMuxError::Protocol {
                            code,
                            message,
                            id: Some(id),
                        });
                    }
                }
            }
            ServerFrame::Error { id: None, .. } => {}
        }
        None
    }

    async fn connect(&mut self) -> Result<Connection, WssMuxError> {
        self.set_state(ConnectionState::Connecting);
        if self.cached_token.is_none() {
            let token = time::timeout(self.options.token_timeout, (self.get_token)())
                .await
                .map_err(|_| WssMuxError::Transport("token request timed out".into()))??;
            self.cached_token = Some(token);
        }
        let token = self.cached_token.clone().expect("token available");

        let mut request = self
            .url
            .as_str()
            .into_client_request()
            .map_err(|e| WssMuxError::Transport(format!("invalid URL: {e}")))?;
        request.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            SUBPROTOCOL_JSON
                .parse()
                .expect("static header value parses"),
        );

        let state_tx = &self.state_tx;
        let silence_limit = self.options.ping_interval.saturating_mul(2);
        time::timeout(self.options.connect_timeout, async move {
            let (ws, _) = tokio_tungstenite::connect_async(request)
                .await
                .map_err(|e| WssMuxError::Transport(e.to_string()))?;
            let now = Instant::now();
            let mut conn = Connection {
                ws,
                opened_at: now,
                last_received: now,
                silence_limit,
                received_event: false,
            };
            state_tx.send_replace(ConnectionState::Authenticating);
            send_frame(&mut conn, &ClientFrame::Auth { token }).await?;
            conn.last_received = Instant::now();
            Ok(conn)
        })
        .await
        .map_err(|_| WssMuxError::Transport("WebSocket connect timed out".into()))?
    }

    fn fail_pending_publishes(&mut self, error: &WssMuxError) {
        for (_, resp) in self.pending_pubs.drain() {
            let _ = resp.send(Err(error.clone()));
        }
    }
}

struct Connection {
    ws: tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    opened_at: Instant,
    last_received: Instant,
    silence_limit: Duration,
    received_event: bool,
}

impl Connection {
    fn silence_deadline(&self) -> Instant {
        self.last_received + self.silence_limit
    }

    async fn read(&mut self) -> Result<Message, WssMuxError> {
        match self.ws.next().await {
            Some(Ok(Message::Close(frame))) => {
                let (code, reason) = frame
                    .map(|f| (u16::from(f.code), f.reason.into_owned()))
                    .unwrap_or((1006, String::new()));
                Err(WssMuxError::ConnectionClosed { code, reason })
            }
            Some(Ok(message)) => {
                self.last_received = Instant::now();
                Ok(message)
            }
            Some(Err(error)) => Err(abnormal_close(error.to_string())),
            None => Err(abnormal_close("stream end".into())),
        }
    }

    async fn send(&mut self, message: Message) -> Result<(), WssMuxError> {
        time::timeout_at(self.silence_deadline(), self.ws.send(message))
            .await
            .map_err(|_| silent_connection())?
            .map_err(|e| abnormal_close(e.to_string()))
    }
}

fn abnormal_close(reason: String) -> WssMuxError {
    WssMuxError::ConnectionClosed { code: 1006, reason }
}

fn silent_connection() -> WssMuxError {
    abnormal_close("WebSocket heartbeat timed out".into())
}

async fn send_frame(conn: &mut Connection, frame: &ClientFrame) -> Result<(), WssMuxError> {
    let json = serde_json::to_string(frame).map_err(|e| WssMuxError::Transport(e.to_string()))?;
    conn.send(Message::Text(json)).await
}

fn schedule(timers: &IdTimers, id: String, delay: Duration) {
    let sleep = time::sleep(delay);
    timers.push(Box::pin(async move {
        sleep.await;
        id
    }));
}

fn backoff(attempt: u32, opts: &ReconnectOptions) -> Duration {
    // RandomState supplies a fresh keyed hash for each draw.
    backoff_at(attempt, opts, RandomState::new().hash_one(0u8))
}

fn backoff_at(attempt: u32, opts: &ReconnectOptions, sample: u64) -> Duration {
    if opts.initial_backoff.is_zero() {
        return Duration::ZERO;
    }
    let scaled =
        opts.initial_backoff.as_secs_f64() * opts.backoff_multiplier.powf(f64::from(attempt));
    let limit = scaled.min(opts.max_backoff.as_secs_f64()).max(0.0);
    let fraction = sample as f64 / u64::MAX as f64;
    Duration::try_from_secs_f64(limit * fraction)
        .unwrap_or(opts.max_backoff)
        .min(opts.max_backoff)
}

// Clone helper: WssMuxError's inner String for Protocol/Closed reasons
// is just String, so a manual Clone impl over the variants is mechanical.
impl Clone for WssMuxError {
    fn clone(&self) -> Self {
        match self {
            Self::Protocol { code, message, id } => Self::Protocol {
                code: *code,
                message: message.clone(),
                id: id.clone(),
            },
            Self::ConnectionClosed { code, reason } => Self::ConnectionClosed {
                code: *code,
                reason: reason.clone(),
            },
            Self::ReconnectExhausted => Self::ReconnectExhausted,
            Self::Closed => Self::Closed,
            Self::Usage(s) => Self::Usage(s.clone()),
            Self::Transport(s) => Self::Transport(s.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_tungstenite::tungstenite::protocol::Role;
    use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

    #[tokio::test]
    async fn a_failed_publish_write_returns_connection_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stream, peer) = tokio::join!(TcpStream::connect(address), listener.accept());
        let mut stream = stream.unwrap();
        // Shut down only the client's write half. The peer remains open, so
        // there is no inbound EOF or close frame to fail the publish instead.
        stream.shutdown().await.unwrap();
        let _peer = peer.unwrap();
        let ws =
            WebSocketStream::from_raw_socket(MaybeTlsStream::Plain(stream), Role::Client, None)
                .await;
        let now = Instant::now();
        let conn = Connection {
            ws,
            opened_at: now,
            last_received: now,
            silence_limit: Duration::from_secs(60),
            received_event: false,
        };
        let (client, drive) = WssMuxClient::builder()
            .url(format!("ws://{address}"))
            .get_token(|| async { Ok("test-token".into()) })
            .reconnect(ReconnectOptions {
                max_attempts: Some(0),
                ..ReconnectOptions::default()
            })
            .into_drive()
            .unwrap();
        drive.set_state(ConnectionState::Ready);
        tokio::spawn(drive.run(conn, client.inner.shutdown.clone()));
        let result = time::timeout(
            Duration::from_secs(2),
            client.publish("chat", None, Value::Null),
        )
        .await
        .expect("publish completed");
        assert!(matches!(
            result,
            Err(WssMuxError::ConnectionClosed { code: 1006, .. })
        ));
    }

    #[test]
    fn backoff_jitter_covers_zero_through_the_computed_limit() {
        let opts = ReconnectOptions::default();
        assert_eq!(backoff_at(2, &opts, 0), Duration::ZERO);
        assert_eq!(backoff_at(2, &opts, u64::MAX / 2), Duration::from_secs(2));
        assert_eq!(backoff_at(2, &opts, u64::MAX), Duration::from_secs(4));
        assert_eq!(backoff_at(8, &opts, u64::MAX), opts.max_backoff);
        let immediate = ReconnectOptions {
            initial_backoff: Duration::ZERO,
            ..opts
        };
        assert_eq!(backoff_at(u32::MAX, &immediate, u64::MAX), Duration::ZERO);
    }
}
