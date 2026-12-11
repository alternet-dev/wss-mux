//! Public client surface plus the drive task that owns the WebSocket.
//!
//! Design:
//! - `WssMuxClient` is a cheap handle. It sends commands to a single
//!   drive task that owns the WebSocket. The drive task reads incoming
//!   frames and processes outgoing commands in a single `tokio::select!`.
//! - Subscriptions are tracked by the drive task. On reconnect they are
//!   replayed; on a fatal per-subscription error frame the corresponding
//!   `Subscription` receiver is closed.
//! - Token refresh: the user supplies a `get_token` callback. It is
//!   invoked on the initial connect and on close-code 4401; cached and
//!   reused on other reconnects.
//!
//! `ClientBuilder::build` starts the drive task and waits for it to open
//! the initial WebSocket and write auth.

use std::collections::{hash_map::RandomState, BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::{poll_fn, Future};
use std::hash::BuildHasher;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use std::time::Duration;

use futures_util::sink::{Sink, SinkExt};
use futures_util::stream::{Stream, StreamExt};
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::time::{self, Instant};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

use crate::error::WssMuxError;
use crate::types::{
    ClientFrame, ErrorCode, PublishId, ServerFrame, SubscriptionId, CLOSE_BAD_FRAME,
    CLOSE_UNAUTHENTICATED, SUBPROTOCOL_JSON,
};
use crate::EventFrame;

use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::runtime::Handle;
use tokio::sync::watch;

/// Lifecycle phase of a client's connection. Observe transitions via
/// [`WssMuxClient::state_changes`] or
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
    /// The WebSocket is open and the auth write is in progress.
    Authenticating,
    /// The auth frame has been written. On reconnect, the drive replays
    /// subscriptions before processing queued calls.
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
const MAX_READ_BURST: usize = 32;
const STABLE_CONNECTION: Duration = Duration::from_secs(5);
const PEER_CLOSE_WAIT: Duration = Duration::from_millis(250);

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
    /// frame before it can settle. Defaults to 250 milliseconds.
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

    /// Time allowed to open a WebSocket and write auth. Defaults to 30 seconds.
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

    /// Open a WebSocket, write the auth frame, and return a client handle.
    ///
    /// The server acknowledges auth by absence. When the drive reads a
    /// `4401` close, it clears the cached token and fetches a fresh one
    /// on the next attempt if the retry budget allows. Calls can complete
    /// normally after recovery. If the budget runs out, active subscriptions
    /// and calls waiting for a connection receive
    /// [`WssMuxError::ReconnectExhausted`].
    pub async fn build(self) -> Result<WssMuxClient, WssMuxError> {
        self.build_with_upgrade(upgrade_websocket).await
    }

    async fn build_with_upgrade<S, Fut>(
        self,
        upgrade: impl Fn(Request) -> Fut + Send + Sync + 'static,
    ) -> Result<WssMuxClient, WssMuxError>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
        Fut: Future<Output = Result<WebSocketStream<S>, WssMuxError>> + Send,
    {
        let (client, mut drive) = self.into_drive()?;
        let shutdown = client.inner.shutdown.clone();
        let (mut ready_tx, ready_rx) = oneshot::channel();
        tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = ready_tx.closed() => return,
                result = drive.connect(&upgrade) => result,
            };
            match result {
                Ok(conn) => {
                    drive.set_state(ConnectionState::Ready);
                    if ready_tx.send(Ok(())).is_ok() {
                        drive.run(conn, shutdown, upgrade).await;
                    }
                }
                Err(error) => {
                    let _ = ready_tx.send(Err(error));
                }
            }
        });
        ready_rx
            .await
            .map_err(|_| WssMuxError::Transport("drive task aborted before ready".into()))??;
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

        let (state_tx, state_rx) = watch::channel(ConnectionState::Idle);
        let inner = Arc::new(ClientInner {
            commands: Arc::new(CommandQueue::default()),
            shutdown: Arc::new(Notify::new()),
            subscription_dropped: Arc::new(Notify::new()),
            state_rx,
            runtime: Handle::current(),
        });

        let drive = Drive {
            url,
            get_token,
            reconnect: self.reconnect,
            #[cfg(test)]
            retry_backoff_sample: None,
            publish_settle: self.publish_settle,
            options: self.options,
            commands: inner.commands.clone(),
            client: Arc::downgrade(&inner),
            subscription_dropped: inner.subscription_dropped.clone(),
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
    commands: Arc<CommandQueue>,
    shutdown: Arc<Notify>,
    subscription_dropped: Arc<Notify>,
    state_rx: watch::Receiver<ConnectionState>,
    runtime: Handle,
}

impl Drop for ClientInner {
    fn drop(&mut self) {
        // A live connection sends the publishes still queued. Without
        // one, stop the drive instead of reconnecting for them.
        if !self.commands.close(WssMuxError::Closed) {
            self.shutdown.notify_one();
        }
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

    /// Returns a [`watch::Receiver`] with the current connection state
    /// marked as seen. Await `changed()` for a newer state, then read it
    /// with `borrow_and_update()`, which marks the state it returns as
    /// seen. Rapid transitions may coalesce, so the receiver can skip
    /// intermediate states.
    ///
    /// ```no_run
    /// # async fn run(client: wss_mux_client::WssMuxClient) {
    /// let mut rx = client.state_changes();
    /// while rx.changed().await.is_ok() {
    ///     let s = *rx.borrow_and_update();
    ///     println!("state -> {s:?}");
    /// }
    /// # }
    /// ```
    pub fn state_changes(&self) -> watch::Receiver<ConnectionState> {
        let mut states = self.inner.state_rx.clone();
        let current = *states.borrow_and_update();
        // Give this observer the drive's snapshot even if an older
        // observer is holding a borrow and has yet to see it.
        let (observed_tx, observed_rx) = watch::channel(current);
        self.inner
            .runtime
            .spawn(publish_states(states, observed_tx));
        observed_rx
    }

    /// Subscribe to events on `stream`, optionally narrowed by `key`.
    ///
    /// Returns a [`Subscription`] whose `recv()` yields incoming events
    /// (or per-sub errors). Dropping the subscription unsubscribes on
    /// the server side. During an outage, calls wait for a connection.
    /// Dropping a queued call removes it from the queue.
    pub async fn subscribe(
        &self,
        stream: impl Into<String>,
        key: Option<&str>,
    ) -> Result<Subscription, WssMuxError> {
        let (resp_tx, resp_rx) = oneshot::channel();
        self.inner
            .commands
            .call(
                Command::Subscribe {
                    stream: stream.into(),
                    key: key.map(str::to_owned),
                    resp: resp_tx,
                },
                resp_rx,
            )
            .await
    }

    /// Emit an event on `stream`. Identical downstream semantics to
    /// HTTP `POST /events` — same per-subscription delivery, same peer
    /// fanout. The connection's principals must intersect the stream's
    /// `publish` audience on the server; otherwise the call rejects
    /// with [`WssMuxError::Protocol`] (`unauthorized_publish`).
    ///
    /// The server acknowledges publishes by absence. The publish succeeds
    /// after the settle window elapses if no matching error has been processed.
    /// Readable replies have priority within a read burst, so a matching error
    /// processed after the deadline and before settlement still rejects the
    /// publish with the corresponding [`WssMuxError::Protocol`] error.
    /// Once the drive takes the publish from the queue to write it, a failed
    /// write or a disconnect before settlement rejects it with
    /// [`WssMuxError::ConnectionClosed`].
    ///
    /// While the client stays open, a queued publish waits for a connection
    /// during an outage even if its caller stops waiting. [`Self::close`]
    /// discards queued publishes. A write already in progress may still
    /// reach the server.
    pub async fn publish(
        &self,
        stream: impl Into<String>,
        key: Option<&str>,
        payload: Value,
    ) -> Result<(), WssMuxError> {
        let (resp_tx, resp_rx) = oneshot::channel();
        self.inner
            .commands
            .call(
                Command::Publish {
                    stream: stream.into(),
                    key: key.map(str::to_owned),
                    payload,
                    resp: resp_tx,
                },
                resp_rx,
            )
            .await
    }

    /// Graceful close. After this call no more operations are accepted.
    /// Active subscriptions' receivers will return `None`.
    /// Returns an error if the drive cannot confirm shutdown in time.
    pub async fn close(self) -> Result<(), WssMuxError> {
        self.inner.shutdown.notify_one();
        let mut states = self.inner.state_rx.clone();
        time::timeout(
            Duration::from_millis(1500),
            states.wait_for(|state| *state == ConnectionState::Closed),
        )
        .await
        .map_err(|_| WssMuxError::Transport("client shutdown timed out".into()))?
        .map_err(|_| WssMuxError::Transport("client drive ended before shutdown".into()))?;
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
    pub async fn unsubscribe(self) -> Result<(), WssMuxError> {
        drop(self);
        Ok(())
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.rx.close();
        self.client.subscription_dropped.notify_one();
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
    Publish {
        stream: String,
        key: Option<String>,
        payload: Value,
        resp: PublishResponse,
    },
}

#[derive(Default)]
struct CommandQueue {
    ready: Notify,
    state: Mutex<CommandQueueState>,
}

#[derive(Default)]
struct CommandQueueState {
    // Sequence IDs preserve admission order and allow cancellation by ID.
    pending: BTreeMap<u64, Command>,
    next_id: u64,
    connected: bool,
    terminal_error: Option<WssMuxError>,
}

impl CommandQueue {
    async fn call<T>(
        &self,
        command: Command,
        response: oneshot::Receiver<Result<T, WssMuxError>>,
    ) -> Result<T, WssMuxError> {
        let cancel_on_drop = matches!(command, Command::Subscribe { .. });
        let id = {
            let mut state = self.state.lock().unwrap();
            if state.terminal_error.is_some() {
                return Err(WssMuxError::Closed);
            }
            let id = state.next_id;
            state.next_id += 1;
            state.pending.insert(id, command);
            id
        };
        let _queued = cancel_on_drop.then(|| QueuedSubscribe { queue: self, id });
        self.ready.notify_one();
        response.await.map_err(|_| self.terminal_error())?
    }

    async fn recv(&self) -> Option<Command> {
        loop {
            {
                let mut state = self.state.lock().unwrap();
                if let Some((_, command)) = state.pending.pop_first() {
                    return Some(command);
                }
                if state.terminal_error.is_some() {
                    return None;
                }
            }
            // The drive is the only receiver. A notification sent before
            // it starts waiting is stored for its next poll.
            self.ready.notified().await;
        }
    }

    /// Refuse new calls. The drive can still receive queued commands.
    /// Returns whether a connection is live to send them.
    fn close(&self, error: WssMuxError) -> bool {
        let mut state = self.state.lock().unwrap();
        state.terminal_error.get_or_insert(error);
        self.ready.notify_one();
        state.connected
    }

    /// Refuse new calls and end queued ones with the terminal error.
    fn abort(&self, error: WssMuxError) {
        self.close(error);
        let pending = std::mem::take(&mut self.state.lock().unwrap().pending);
        drop(pending);
    }

    fn is_closed(&self) -> bool {
        self.state.lock().unwrap().terminal_error.is_some()
    }

    fn terminal_error(&self) -> WssMuxError {
        self.state
            .lock()
            .unwrap()
            .terminal_error
            .clone()
            .unwrap_or(WssMuxError::Closed)
    }
}

struct QueuedSubscribe<'a> {
    queue: &'a CommandQueue,
    id: u64,
}

impl Drop for QueuedSubscribe<'_> {
    fn drop(&mut self) {
        let pending = self.queue.state.lock().unwrap().pending.remove(&self.id);
        drop(pending);
    }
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
    retry_at: Option<Instant>,
    sent: bool,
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

    fn subscribe(&mut self, id: String) -> Result<Outgoing, WssMuxError> {
        self.sent = true;
        let frame = ClientFrame::Subscribe {
            id: id.clone(),
            stream: self.stream.clone(),
            key: self.key.clone(),
        };
        Outgoing::frame(&frame, WriteKind::Subscribe(id))
    }

    fn complete_subscribe(&mut self, id: &str, client: &Weak<ClientInner>) {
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
    }

    fn cancel_retry(&mut self, id: &str, retries: &mut RetryTimers) {
        if let Some(deadline) = self.retry_at.take() {
            retries.remove(&(deadline, id.into()));
        }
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
    #[cfg(test)]
    retry_backoff_sample: Option<u64>,
    publish_settle: Duration,
    options: ClientOptions,
    commands: Arc<CommandQueue>,
    client: Weak<ClientInner>,
    subscription_dropped: Arc<Notify>,
    cached_token: Option<String>,
    subs: HashMap<SubscriptionId, ActiveSub>,
    next_sub_counter: u64,
    // Publishes stay here until their settle timer, a matching protocol
    // error, or the end of their connection.
    pending_pubs: HashMap<PublishId, PublishResponse>,
    next_pub_counter: u64,
    state_tx: watch::Sender<ConnectionState>,
}

impl Drop for Drive {
    fn drop(&mut self) {
        self.commands.abort(WssMuxError::Closed);
    }
}

type PublishSettles = VecDeque<(Pin<Box<time::Sleep>>, PublishId)>;
type RetryTimers = BTreeSet<(Instant, SubscriptionId)>;

async fn publish_states(
    mut states: watch::Receiver<ConnectionState>,
    mut observed_states: watch::Sender<ConnectionState>,
) {
    loop {
        tokio::select! {
            biased;
            _ = observed_states.closed() => break,
            result = states.changed() => {
                if result.is_err() {
                    break;
                }
            }
        }
        let state = *states.borrow_and_update();
        // A caller can hold a public watch borrow across shutdown. Keep
        // watch writes off the async runtime and independent of the drive.
        let Ok(sender) = tokio::task::spawn_blocking(move || {
            observed_states.send_replace(state);
            observed_states
        })
        .await
        else {
            break;
        };
        observed_states = sender;
    }
}

impl Drive {
    fn set_state(&self, state: ConnectionState) {
        self.state_tx.send_if_modified(|current| {
            if *current == state {
                return false;
            }
            let mut commands = self.commands.state.lock().unwrap();
            *current = state;
            commands.connected = state == ConnectionState::Ready;
            true
        });
    }

    async fn run<S, Fut>(
        mut self,
        initial: Connection<S>,
        shutdown: Arc<Notify>,
        upgrade: impl Fn(Request) -> Fut,
    ) where
        S: AsyncRead + AsyncWrite + Unpin,
        Fut: Future<Output = Result<WebSocketStream<S>, WssMuxError>>,
    {
        let mut connection = Some(initial);
        // Explicit close, or dropping the last handle during an outage,
        // takes precedence over queued work and can cancel any async
        // network operation.
        let result = tokio::select! {
            biased;
            _ = shutdown.notified() => Ok(()),
            result = self.run_connections(&mut connection, &upgrade) => result,
        };

        let error = result.as_ref().err().unwrap_or(&WssMuxError::Closed);
        self.commands.abort(error.clone());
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

        self.fail_pending_publishes(error);
        for (_, sub) in self.subs.drain() {
            if result.is_err() {
                sub.end(error.clone());
            }
        }
        self.set_state(ConnectionState::Closed);
    }

    async fn run_connections<S, Fut>(
        &mut self,
        connection: &mut Option<Connection<S>>,
        upgrade: &impl Fn(Request) -> Fut,
    ) -> Result<(), WssMuxError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
        Fut: Future<Output = Result<WebSocketStream<S>, WssMuxError>>,
    {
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
                // If the last handle drops after this check, it stops the
                // drive through `shutdown`.
                if self.commands.is_closed() {
                    return Ok(());
                }
                self.subs.retain(|_, sub| sub.is_live());
                time::sleep(backoff(attempt, &self.reconnect)).await;
                attempt = attempt.saturating_add(1);

                match self.connect(upgrade).await {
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

    async fn run_one_connection<S: AsyncRead + AsyncWrite + Unpin>(
        &mut self,
        conn: &mut Connection<S>,
        replaying: bool,
    ) -> Result<(), WssMuxError> {
        self.set_state(ConnectionState::Ready);
        let mut replays = Vec::new();
        if replaying {
            self.subs.retain(|_, sub| sub.is_live());
            replays.reserve(self.subs.len());
            for (id, sub) in &mut self.subs {
                sub.retries = 0;
                sub.retry_at = None;
                sub.sent = false;
                replays.push(id.clone());
            }
        }

        let mut outgoing: Option<Outgoing> = None;
        let mut unsubscribes = Vec::new();
        let mut settles = PublishSettles::new();
        let mut retries = RetryTimers::new();
        let interval = self.options.ping_interval;
        let mut pings = time::interval_at(conn.last_received + interval, interval);
        pings.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        let mut read_burst = 0;
        loop {
            let can_write = outgoing.is_none();
            let pause_reads = read_burst == MAX_READ_BURST;
            let mut silence_deadline = conn.silence_deadline();
            if let Some(write) = &outgoing {
                // With no handle left to call `close()`, incoming frames
                // must not keep a blocked write alive.
                if self.commands.is_closed() {
                    silence_deadline = silence_deadline.min(write.started_at + conn.silence_limit);
                }
            }
            tokio::select! {
                // Prefer readable replies and close frames. After a burst,
                // give writes, timers, and queued commands a turn.
                biased;
                activity = conn.next_activity(&mut outgoing, &mut read_burst, &mut settles) => match activity {
                    SocketActivity::Read(Ok(Message::Text(text))) => {
                        // Ignore malformed text and binary frames on the JSON subprotocol.
                        if let Ok(frame) = serde_json::from_str(&text) {
                            if let Some(id) = self.dispatch(frame, &mut conn.received_event, &mut retries) {
                                unsubscribes.push(id);
                            }
                        }
                    }
                    SocketActivity::Read(Ok(_)) => {
                        // Tungstenite queues Pongs on read and flushes them on the next read or write.
                    }
                    SocketActivity::Read(Err(error)) => return Err(error),
                    SocketActivity::SettleThrough(cutoff) => {
                        if Instant::now() >= silence_deadline {
                            return Err(silent_connection());
                        }
                        while settles.front().is_some_and(|(timer, _)| timer.deadline() <= cutoff) {
                            let (_, id) = settles.pop_front().expect("ready publish settle timer");
                            if let Some(resp) = self.pending_pubs.remove(&id) {
                                let _ = resp.send(Ok(()));
                            }
                        }
                    }
                    SocketActivity::Written(Err(error)) => return Err(conn.peer_close_or(error).await),
                    SocketActivity::Written(Ok(())) => {
                        match outgoing.take().expect("write completed").kind {
                            WriteKind::Subscribe(id) => {
                                if let Some(sub) = self.subs.get_mut(&id) {
                                    sub.complete_subscribe(&id, &self.client);
                                }
                            }
                            WriteKind::Publish(id) => {
                                settles.push_back((Box::pin(time::sleep(self.publish_settle)), id));
                            }
                            WriteKind::Control => {}
                        }
                    }
                },
                _ = time::sleep_until(silence_deadline) => return Err(silent_connection()),
                _ = self.subscription_dropped.notified() => {
                    self.subs.retain(|id, sub| {
                        if sub.is_live() {
                            return true;
                        }
                        sub.cancel_retry(id, &mut retries);
                        if sub.sent {
                            unsubscribes.push(id.clone());
                        }
                        false
                    });
                }
                _ = pings.tick(), if can_write => {
                    outgoing = Some(Outgoing::control(Message::Ping(Vec::new())));
                }
                _ = std::future::ready(()), if can_write && !unsubscribes.is_empty() => {
                    let id = unsubscribes.pop().expect("pending unsubscribe");
                    outgoing = Some(Outgoing::frame(&ClientFrame::Unsubscribe { id }, WriteKind::Control)?);
                }
                _ = async { time::sleep_until(retries.first().expect("pending retry").0).await },
                    if can_write && !retries.is_empty() =>
                {
                    let (_, id) = retries.pop_first().expect("due retry");
                    if let Some(sub) = self.subs.get_mut(&id) {
                        sub.retry_at = None;
                        if sub.is_live() {
                            outgoing = Some(sub.subscribe(id)?);
                        }
                    }
                }
                _ = std::future::ready(()), if can_write && !replays.is_empty() => {
                    let id = replays.pop().expect("pending replay");
                    if let Some(sub) = self.subs.get_mut(&id).filter(|sub| sub.is_live()) {
                        outgoing = Some(sub.subscribe(id)?);
                    }
                }
                cmd = self.commands.recv(), if can_write && replays.is_empty() => match cmd {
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
                            retry_at: None,
                            sent: false,
                        });
                        // Keep the entry and the caller if this write fails.
                        outgoing = Some(sub.subscribe(id)?);
                    }
                    Some(Command::Publish { stream, key, payload, resp }) => {
                        let id = format!("pub-{}", self.next_pub_counter);
                        self.next_pub_counter += 1;
                        let frame = ClientFrame::Publish { id: id.clone(), stream, key, payload };
                        let write = Outgoing::frame(&frame, WriteKind::Publish(id.clone()));
                        self.pending_pubs.insert(id, resp);
                        outgoing = Some(write?);
                    }
                    Some(_) => {}
                    None => return Ok(()),
                },
                _ = std::future::ready(()), if pause_reads => {},
            }
            if pause_reads {
                read_burst = 0;
                tokio::task::yield_now().await;
            }
        }
    }

    fn dispatch(
        &mut self,
        frame: ServerFrame,
        received_event: &mut bool,
        retries: &mut RetryTimers,
    ) -> Option<SubscriptionId> {
        match frame {
            ServerFrame::Event {
                id,
                stream,
                key,
                payload,
            } => {
                *received_event = true;
                let sub = self.subs.get_mut(&id)?;
                // A response can arrive while the subscribe is still flushing.
                if sub.sent {
                    sub.complete_subscribe(&id, &self.client);
                }
                let event = EventFrame {
                    id: id.clone(),
                    stream,
                    key,
                    payload,
                };
                if let Err(error) = sub.tx.try_send(event) {
                    if let Some(mut sub) = self.subs.remove(&id) {
                        sub.cancel_retry(&id, retries);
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
                if let Some(sub) = self.subs.get_mut(&id).filter(|sub| sub.sent) {
                    sub.complete_subscribe(&id, &self.client);
                }
                if code == ErrorCode::RateLimited {
                    let sub = self.subs.get_mut(&id).filter(|sub| sub.is_live())?;
                    if sub.retry_at.is_some() {
                        return None;
                    }
                    if sub.retries < MAX_SUBSCRIBE_RETRIES {
                        let sample = random_backoff_sample();
                        #[cfg(test)]
                        let sample = self.retry_backoff_sample.unwrap_or(sample);
                        let delay = backoff_at(sub.retries, &self.reconnect, sample);
                        sub.retries += 1;
                        let deadline = time::sleep(delay).deadline();
                        sub.retry_at = Some(deadline);
                        retries.insert((deadline, id));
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
                    if let Some(mut sub) = self.subs.remove(&id) {
                        sub.cancel_retry(&id, retries);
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

    async fn connect<S, Fut>(
        &mut self,
        upgrade: impl FnOnce(Request) -> Fut,
    ) -> Result<Connection<S>, WssMuxError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
        Fut: Future<Output = Result<WebSocketStream<S>, WssMuxError>>,
    {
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
            let ws = upgrade(request).await?;
            let now = Instant::now();
            let mut conn = Connection {
                ws,
                opened_at: now,
                last_received: now,
                silence_limit,
                received_event: false,
            };
            state_tx.send_replace(ConnectionState::Authenticating);
            conn.write_auth(token).await?;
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

struct Outgoing {
    // Kept until the sink accepts the message. The write then stays in
    // flight until flushed, with reads interleaved while it is pending.
    message: Option<Message>,
    kind: WriteKind,
    started_at: Instant,
}

enum WriteKind {
    Subscribe(SubscriptionId),
    Publish(PublishId),
    Control,
}

impl Outgoing {
    fn frame(frame: &ClientFrame, kind: WriteKind) -> Result<Self, WssMuxError> {
        Ok(Self {
            message: Some(encode_frame(frame)?),
            kind,
            started_at: Instant::now(),
        })
    }

    fn control(message: Message) -> Self {
        Self {
            message: Some(message),
            kind: WriteKind::Control,
            started_at: Instant::now(),
        }
    }
}

enum SocketActivity {
    Read(Result<Message, WssMuxError>),
    SettleThrough(Instant),
    Written(Result<(), WssMuxError>),
}

type WebSocketTransport = tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>;

async fn upgrade_websocket(
    request: Request,
) -> Result<WebSocketStream<WebSocketTransport>, WssMuxError> {
    tokio_tungstenite::connect_async(request)
        .await
        .map(|(ws, _)| ws)
        .map_err(|error| WssMuxError::Transport(error.to_string()))
}

struct Connection<S = WebSocketTransport> {
    ws: WebSocketStream<S>,
    opened_at: Instant,
    last_received: Instant,
    silence_limit: Duration,
    received_event: bool,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Connection<S> {
    fn silence_deadline(&self) -> Instant {
        self.last_received + self.silence_limit
    }

    async fn next_activity(
        &mut self,
        outgoing: &mut Option<Outgoing>,
        read_burst: &mut usize,
        settles: &mut PublishSettles,
    ) -> SocketActivity {
        poll_fn(|cx| {
            let pause_reads = *read_burst == MAX_READ_BURST;
            if !pause_reads {
                if let Poll::Ready(message) = Pin::new(&mut self.ws).poll_next(cx) {
                    *read_burst += 1;
                    return Poll::Ready(SocketActivity::Read(self.received(message)));
                }
                *read_burst = 0;
            }
            // All publishes have the same settle window, so the earliest
            // deadline is at the front. Give replies priority within a read
            // burst, then check for due publishes before reading again.
            if let Some((timer, _)) = settles.front_mut() {
                if timer.deadline() <= Instant::now() || timer.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(SocketActivity::SettleThrough(Instant::now()));
                }
            }
            let Some(outgoing) = outgoing else {
                return Poll::Pending;
            };
            let mut ws = Pin::new(&mut self.ws);
            if outgoing.message.is_some() {
                match ws.as_mut().poll_ready(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => {
                        return Poll::Ready(SocketActivity::Written(Err(abnormal_close(
                            error.to_string(),
                        ))));
                    }
                    Poll::Ready(Ok(())) => {}
                }
                if let Err(error) = ws.as_mut().start_send(outgoing.message.take().unwrap()) {
                    return Poll::Ready(SocketActivity::Written(Err(abnormal_close(
                        error.to_string(),
                    ))));
                }
            }
            ws.poll_flush(cx).map(|result| {
                SocketActivity::Written(result.map_err(|e| abnormal_close(e.to_string())))
            })
        })
        .await
    }

    fn received(
        &mut self,
        message: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    ) -> Result<Message, WssMuxError> {
        match message {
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

    async fn peer_close_or(&mut self, write_error: WssMuxError) -> WssMuxError {
        // A peer can send a typed close as the local write fails. Allow
        // it to reach the reader before deciding whether to refresh auth.
        let deadline = self
            .silence_deadline()
            .min(Instant::now() + PEER_CLOSE_WAIT);
        let result = time::timeout_at(deadline, async {
            loop {
                let message = self.ws.next().await;
                if let Err(error) = self.received(message) {
                    return error;
                }
            }
        })
        .await;
        match result {
            Ok(error @ WssMuxError::ConnectionClosed { code, .. }) if code != 1006 => error,
            _ => write_error,
        }
    }

    async fn write_auth(&mut self, token: String) -> Result<(), WssMuxError> {
        // The connect timeout covers auth. Heartbeats start after this write.
        self.ws
            .send(encode_frame(&ClientFrame::Auth { token })?)
            .await
            .map_err(|e| abnormal_close(e.to_string()))?;
        self.last_received = Instant::now();
        Ok(())
    }
}

fn abnormal_close(reason: String) -> WssMuxError {
    WssMuxError::ConnectionClosed { code: 1006, reason }
}

fn silent_connection() -> WssMuxError {
    abnormal_close("WebSocket heartbeat timed out".into())
}

fn encode_frame(frame: &ClientFrame) -> Result<Message, WssMuxError> {
    serde_json::to_string(frame)
        .map(Message::Text)
        .map_err(|e| WssMuxError::Transport(e.to_string()))
}

fn backoff(attempt: u32, opts: &ReconnectOptions) -> Duration {
    backoff_at(attempt, opts, random_backoff_sample())
}

fn random_backoff_sample() -> u64 {
    // RandomState supplies a fresh keyed hash for each draw.
    RandomState::new().hash_one(0u8)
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
    use futures_util::FutureExt;
    use serde_json::json;
    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt, DuplexStream};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_tungstenite::tungstenite::protocol::Role;
    use tokio_tungstenite::MaybeTlsStream;

    async fn is_pending(mut future: Pin<&mut impl Future>) -> bool {
        std::future::poll_fn(|cx| std::task::Poll::Ready(future.as_mut().poll(cx).is_pending()))
            .await
    }

    async fn with_failed_writes(listener: &TcpListener) -> (Connection, TcpStream) {
        let address = listener.local_addr().unwrap();
        let (stream, peer) = tokio::join!(TcpStream::connect(address), listener.accept());
        let mut stream = stream.unwrap();
        // Shut down only the client's write half. The peer remains open, so
        // there is no inbound EOF or close frame to fail the publish instead.
        stream.shutdown().await.unwrap();
        let (peer, _) = peer.unwrap();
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
        (conn, peer)
    }

    fn test_drive(address: std::net::SocketAddr) -> (WssMuxClient, Drive) {
        let (client, drive) = WssMuxClient::builder()
            .url(format!("ws://{address}"))
            .get_token(|| async { Ok("test-token".into()) })
            .reconnect(ReconnectOptions {
                initial_backoff: Duration::ZERO,
                max_attempts: Some(1),
                ..ReconnectOptions::default()
            })
            .into_drive()
            .unwrap();
        (client, drive)
    }

    async fn backpressured_socket(
        ping_interval: Duration,
    ) -> (Connection<DuplexStream>, WebSocketStream<DuplexStream>) {
        duplex_socket(256, ping_interval).await
    }

    async fn duplex_socket(
        capacity: usize,
        ping_interval: Duration,
    ) -> (Connection<DuplexStream>, WebSocketStream<DuplexStream>) {
        let (local, peer) = duplex(capacity);
        let ws = WebSocketStream::from_raw_socket(local, Role::Client, None).await;
        let peer = WebSocketStream::from_raw_socket(peer, Role::Server, None).await;
        let now = Instant::now();
        (
            Connection {
                ws,
                opened_at: now,
                last_received: now,
                silence_limit: ping_interval * 2,
                received_event: false,
            },
            peer,
        )
    }

    async fn json_frame(ws: &mut WebSocketStream<DuplexStream>) -> Value {
        let text = ws.next().await.unwrap().unwrap().into_text().unwrap();
        serde_json::from_str(&text).unwrap()
    }

    async fn peer_close(ws: &mut WebSocketStream<DuplexStream>) {
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::from(1012),
            reason: "".into(),
        })))
        .await
        .unwrap();
    }

    const TEST_RETRY_DELAY: Duration = Duration::from_millis(200);

    fn retry_test_drive() -> (WssMuxClient, Drive) {
        let (client, mut drive) = test_drive("127.0.0.1:1".parse().unwrap());
        drive.reconnect.initial_backoff = TEST_RETRY_DELAY;
        drive.reconnect.max_backoff = TEST_RETRY_DELAY;
        drive.retry_backoff_sample = Some(u64::MAX);
        (client, drive)
    }

    async fn retry_test_frame(
        ws: &mut WebSocketStream<DuplexStream>,
        run: Pin<&mut impl Future>,
    ) -> Value {
        time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                frame = json_frame(ws) => frame,
                _ = run => panic!("connection ended before the expected frame"),
            }
        })
        .await
        .expect("expected a subscription request")
    }

    async fn retry_test_subscribe(
        client: &WssMuxClient,
        ws: &mut WebSocketStream<DuplexStream>,
        mut run: Pin<&mut impl Future>,
    ) -> Subscription {
        let mut subscribe = std::pin::pin!(client.subscribe("chat", Some("key")));
        assert!(is_pending(subscribe.as_mut()).await);
        let request = retry_test_frame(ws, run.as_mut()).await;
        assert!(is_pending(run).await);
        let sub = time::timeout(Duration::from_secs(2), subscribe)
            .await
            .expect("subscribe completed")
            .unwrap();
        assert_eq!(request["id"], sub.id());
        sub
    }

    async fn throttle_subscription(ws: &mut WebSocketStream<DuplexStream>, sub: &Subscription) {
        ws.send(Message::Text(
            json!({
                "type": "error", "code": "rate_limited", "id": sub.id(), "message": "try again",
            })
            .to_string(),
        ))
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn throttled_subscription_waits_for_backoff_on_each_retry() {
        let (client, mut drive) = retry_test_drive();
        let (mut conn, mut ws) = duplex_socket(4096, Duration::from_secs(30)).await;
        let mut run = std::pin::pin!(drive.run_one_connection(&mut conn, false));
        let sub = retry_test_subscribe(&client, &mut ws, run.as_mut()).await;
        for _ in 0..MAX_SUBSCRIBE_RETRIES {
            let sent_at = Instant::now();
            throttle_subscription(&mut ws, &sub).await;
            let request = retry_test_frame(&mut ws, run.as_mut()).await;
            assert_eq!(request["type"], "subscribe");
            assert_eq!(request["id"], sub.id());
            assert!(
                sent_at.elapsed() >= TEST_RETRY_DELAY,
                "retry skipped backoff"
            );
        }
    }

    #[tokio::test]
    async fn dropping_a_throttled_subscription_cancels_its_pending_retry() {
        let (client, mut drive) = retry_test_drive();
        let (mut conn, mut ws) = duplex_socket(4096, Duration::from_secs(30)).await;
        let mut run = std::pin::pin!(drive.run_one_connection(&mut conn, false));
        let sub = retry_test_subscribe(&client, &mut ws, run.as_mut()).await;
        throttle_subscription(&mut ws, &sub).await;
        assert!(is_pending(run.as_mut()).await);
        assert!(ws.next().now_or_never().is_none(), "retry still pending");

        let id = sub.id().to_owned();
        drop(sub);
        assert_eq!(
            retry_test_frame(&mut ws, run.as_mut()).await,
            json!({"type": "unsubscribe", "id": id})
        );
        let unexpected = time::timeout(TEST_RETRY_DELAY, async {
            tokio::select! {
                frame = ws.next() => frame,
                _ = run => panic!("connection ended after unsubscribe"),
            }
        })
        .await;
        assert!(unexpected.is_err(), "unexpected frame: {unexpected:?}");
    }

    #[tokio::test]
    async fn replay_cancels_the_previous_connections_pending_retry() {
        let (client, mut drive) = retry_test_drive();
        let mut sub = {
            let (mut conn, mut ws) = duplex_socket(4096, Duration::from_secs(30)).await;
            let mut run = std::pin::pin!(drive.run_one_connection(&mut conn, false));
            let sub = retry_test_subscribe(&client, &mut ws, run.as_mut()).await;
            throttle_subscription(&mut ws, &sub).await;
            assert!(is_pending(run.as_mut()).await);
            assert!(ws.next().now_or_never().is_none(), "retry still pending");
            peer_close(&mut ws).await;
            assert!(matches!(
                time::timeout(Duration::from_secs(2), run).await,
                Ok(Err(WssMuxError::ConnectionClosed { code: 1012, .. }))
            ));
            sub
        };

        let (mut conn, mut ws) = duplex_socket(4096, Duration::from_secs(30)).await;
        let mut run = std::pin::pin!(drive.run_one_connection(&mut conn, true));
        let replay = retry_test_frame(&mut ws, run.as_mut()).await;
        assert_eq!(replay["type"], "subscribe");
        assert_eq!(replay["id"], sub.id());
        ws.send(Message::Text(
            json!({
                "type": "event", "id": sub.id(), "stream": "chat", "key": "key", "payload": 42,
            })
            .to_string(),
        ))
        .await
        .unwrap();
        tokio::select! {
            _ = run.as_mut() => panic!("connection ended after replay"),
            _ = async {
                let event = time::timeout(Duration::from_secs(2), sub.recv())
                    .await
                    .expect("timed out waiting for an event after replay")
                    .unwrap()
                    .unwrap();
                assert_eq!(event.payload, 42);
                // Let the old retry deadline pass before throttling again.
                let unexpected = time::timeout(TEST_RETRY_DELAY * 2, ws.next()).await;
                assert!(unexpected.is_err(), "unexpected frame after replay: {unexpected:?}");
            } => {}
        }

        let sent_at = Instant::now();
        throttle_subscription(&mut ws, &sub).await;
        let retry = retry_test_frame(&mut ws, run.as_mut()).await;
        assert_eq!(retry, replay);
        assert!(
            sent_at.elapsed() >= TEST_RETRY_DELAY,
            "retry used the old timer"
        );
    }

    #[tokio::test]
    async fn a_fresh_state_receiver_starts_at_the_drive_state() {
        let (client, drive) = test_drive("127.0.0.1:1".parse().unwrap());
        drive.set_state(ConnectionState::Ready);
        let mut previous = client.state_changes();

        drive.set_state(ConnectionState::Reconnecting);
        let mut fresh = client.state_changes();
        assert_eq!(*fresh.borrow(), ConnectionState::Reconnecting);
        assert!(is_pending(std::pin::pin!(fresh.changed())).await);

        time::timeout(Duration::from_secs(2), previous.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*previous.borrow_and_update(), ConnectionState::Reconnecting);

        drive.set_state(ConnectionState::Closed);
        time::timeout(Duration::from_secs(2), fresh.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*fresh.borrow_and_update(), ConnectionState::Closed);
    }

    #[tokio::test]
    async fn replay_reads_frames_while_a_subscription_write_is_backpressured() {
        let interval = Duration::from_millis(100);
        let (client, mut drive) = test_drive("127.0.0.1:1".parse().unwrap());
        drive.options.ping_interval = interval;
        let (mut conn, mut ws) = backpressured_socket(interval).await;
        let stream = "a".repeat(1024);
        let mut sub = time::timeout(Duration::from_secs(2), async {
            let (_, sub) = tokio::join!(drive.run_one_connection(&mut conn, false), async {
                let (sub, request) =
                    tokio::join!(client.subscribe(&stream, None), json_frame(&mut ws));
                let sub = sub.unwrap();
                assert_eq!(request["id"], sub.id());
                peer_close(&mut ws).await;
                sub
            });
            sub
        })
        .await
        .expect("initial subscription completed");

        let (mut conn, mut ws) = backpressured_socket(interval).await;
        drive.set_state(ConnectionState::Authenticating);
        time::timeout(Duration::from_secs(2), async {
            let (reason, ()) = tokio::join!(drive.run_one_connection(&mut conn, true), async {
                // Keep the replay write blocked for more than the silence limit.
                for _ in 0..6 {
                    ws.send(Message::Pong(Vec::new())).await.unwrap();
                    time::sleep(interval / 2).await;
                }
                ws.send(Message::Text(
                    json!({
                        "type": "event", "id": sub.id(), "stream": "chat", "payload": 42,
                    })
                    .to_string(),
                ))
                .await
                .unwrap();
                assert_eq!(sub.recv().await.unwrap().unwrap().payload, 42);
                assert_eq!(client.state(), ConnectionState::Ready);
                assert_eq!(json_frame(&mut ws).await["id"], sub.id());
                assert!(matches!(
                    ws.next().await.unwrap().unwrap(),
                    Message::Ping(_)
                ));
                peer_close(&mut ws).await;
            });
            assert!(matches!(
                reason,
                Err(WssMuxError::ConnectionClosed { code: 1012, .. })
            ));
        })
        .await
        .expect("a live peer completed replay");
    }

    #[tokio::test]
    async fn readable_publish_rejection_wins_over_a_due_settle_timer() {
        let (client, mut drive) = test_drive("127.0.0.1:1".parse().unwrap());
        let settle = Duration::from_millis(50);
        drive.publish_settle = settle;
        let (mut conn, mut ws) = duplex_socket(4096, Duration::from_secs(30)).await;
        let mut run = std::pin::pin!(drive.run_one_connection(&mut conn, false));
        let mut rejected = std::pin::pin!(client.publish("chat", None, json!(42)));
        assert!(is_pending(rejected.as_mut()).await);
        assert!(is_pending(run.as_mut()).await);
        let request = time::timeout(Duration::from_secs(2), json_frame(&mut ws))
            .await
            .unwrap();

        let payload = Value::String("a".repeat(8192));
        let mut blocked = std::pin::pin!(client.publish("chat", None, payload));
        assert!(is_pending(blocked.as_mut()).await);
        assert!(is_pending(run.as_mut()).await);
        for _ in 1..MAX_READ_BURST {
            ws.feed(Message::Pong(Vec::new())).await.unwrap();
        }
        ws.send(Message::Text(
            json!({
                "type": "error", "code": "unauthorized_publish", "id": request["id"],
                "message": "publish refused",
            })
            .to_string(),
        ))
        .await
        .unwrap();
        // Leave both the rejection and the settle timer ready for the drive.
        time::sleep(settle).await;
        let result = time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                result = rejected => result,
                result = run => panic!("connection ended: {result:?}"),
            }
        })
        .await;
        assert!(matches!(
            result,
            Ok(Err(WssMuxError::Protocol {
                code: ErrorCode::UnauthorizedPublish,
                ..
            }))
        ));
    }

    // Serves a continuous event stream as soon as the publish is written.
    // Polling the transport's read side never returns Pending after that write.
    struct ContinuousEvents {
        frame: Vec<u8>,
        offset: usize,
        published: bool,
    }

    impl AsyncRead for ContinuousEvents {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if !self.published {
                return Poll::Pending;
            }
            let end = (self.offset + buffer.remaining()).min(self.frame.len());
            buffer.put_slice(&self.frame[self.offset..end]);
            self.offset = end % self.frame.len();
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for ContinuousEvents {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buffer: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.published = true;
            Poll::Ready(Ok(buffer.len()))
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn a_due_publish_settles_on_the_next_turn_after_a_read_burst() {
        let (mut conn, mut ws) = duplex_socket(4096, Duration::from_secs(30)).await;
        ws.send(Message::Pong(Vec::new())).await.unwrap();
        let deadline = Instant::now();
        let mut settles =
            PublishSettles::from([(Box::pin(time::sleep_until(deadline)), "pub-1".into())]);
        let mut read_burst = MAX_READ_BURST;

        let activity = conn
            .next_activity(&mut None, &mut read_burst, &mut settles)
            .now_or_never();

        assert!(matches!(
            activity,
            Some(SocketActivity::SettleThrough(cutoff)) if cutoff >= deadline
        ));
    }

    #[tokio::test]
    async fn a_publish_settles_during_continuously_readable_events() {
        use tokio_tungstenite::tungstenite::protocol::frame::{
            coding::Data, coding::OpCode, Frame,
        };

        let (client, mut drive) = test_drive("127.0.0.1:1".parse().unwrap());
        let settle = Duration::from_millis(10);
        drive.publish_settle = settle;
        let mut frame = Vec::new();
        Frame::message(
            br#"{"type":"event","id":"sub-1","stream":"chat","payload":42}"#.to_vec(),
            OpCode::Data(Data::Text),
            true,
        )
        .format(&mut frame)
        .unwrap();
        let stream = ContinuousEvents {
            frame,
            offset: 0,
            published: false,
        };
        let now = Instant::now();
        let mut conn = Connection {
            ws: WebSocketStream::from_raw_socket(stream, Role::Client, None).await,
            opened_at: now,
            last_received: now,
            silence_limit: Duration::from_secs(60),
            received_event: false,
        };
        let result = time::timeout(Duration::from_millis(500), async {
            tokio::select! {
                result = client.publish("chat", None, json!(42)) => result,
                result = drive.run_one_connection(&mut conn, false) => panic!("connection ended: {result:?}"),
            }
        })
        .await;
        assert!(conn.received_event);
        assert!(now.elapsed() >= settle);
        result
            .expect("publish settles while events keep arriving")
            .unwrap();
    }

    #[tokio::test]
    async fn the_queue_keeps_all_publishes_in_order_after_their_callers_stop_waiting() {
        let (client, drive) = test_drive("127.0.0.1:1".parse().unwrap());
        drive.set_state(ConnectionState::Ready);
        let queued = || drive.commands.state.lock().unwrap().pending.len();
        let mut publishes = Vec::new();
        for index in 0..2048 {
            let mut publish = Box::pin(client.publish("chat", None, json!(index)));
            assert!(is_pending(publish.as_mut()).await);
            publishes.push(publish);
            tokio::task::yield_now().await;
        }
        let mut subscribe = Box::pin(client.subscribe("chat", None));
        assert!(is_pending(subscribe.as_mut()).await);
        assert_eq!(queued(), 2049);

        drive.set_state(ConnectionState::Reconnecting);
        drop(subscribe);
        drop(publishes);
        assert_eq!(queued(), 2048);
        for expected in 0..2048 {
            assert!(matches!(
                drive.commands.recv().now_or_never(),
                Some(Some(Command::Publish { payload, .. })) if payload == expected
            ));
        }
    }

    #[tokio::test]
    async fn publishes_queued_behind_a_replay_wait_out_a_disconnect() {
        let interval = Duration::from_secs(30);
        let (client, mut drive) = test_drive("127.0.0.1:1".parse().unwrap());
        drive.publish_settle = Duration::ZERO;
        let (mut conn, mut ws) = duplex_socket(4096, interval).await;
        let stream = "a".repeat(1024);
        let (_, sub) = tokio::join!(drive.run_one_connection(&mut conn, false), async {
            let sub = client.subscribe(&stream, None).await.unwrap();
            peer_close(&mut ws).await;
            sub
        });

        // The replay write stays blocked, so both publishes remain queued.
        let (mut conn, mut ws) = backpressured_socket(interval).await;
        let mut waiting = std::pin::pin!(client.publish("chat", None, json!(1)));
        {
            let mut run = std::pin::pin!(drive.run_one_connection(&mut conn, true));
            assert!(is_pending(run.as_mut()).await);
            assert!(is_pending(waiting.as_mut()).await);
            let mut abandoned = Box::pin(client.publish("chat", None, json!(2)));
            assert!(is_pending(abandoned.as_mut()).await);
            drop(abandoned);
            peer_close(&mut ws).await;
            assert!(run.await.is_err());
        }
        assert!(is_pending(waiting.as_mut()).await);

        let (mut conn, mut ws) = duplex_socket(4096, interval).await;
        let (_, result) = time::timeout(Duration::from_secs(2), async {
            tokio::join!(drive.run_one_connection(&mut conn, true), async {
                assert_eq!(json_frame(&mut ws).await["id"], sub.id());
                assert_eq!(json_frame(&mut ws).await["payload"], 1);
                assert_eq!(json_frame(&mut ws).await["payload"], 2);
                let result = waiting.await;
                peer_close(&mut ws).await;
                result
            })
        })
        .await
        .expect("queued publishes were sent after recovery");
        result.unwrap();
    }

    #[tokio::test]
    async fn the_drive_ends_at_a_disconnect_after_the_last_handle_drops() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (conn, _peer) = with_failed_writes(&listener).await;
        let (client, mut drive) = test_drive(listener.local_addr().unwrap());
        drive.reconnect.max_attempts = None;
        drive.set_state(ConnectionState::Ready);
        // The first write fails while the second publish is still queued.
        for index in 1..=2 {
            let mut publish = Box::pin(client.publish("chat", None, json!(index)));
            assert!(is_pending(publish.as_mut()).await);
        }
        let shutdown = client.inner.shutdown.clone();
        drop(client);

        tokio::select! {
            _ = drive.run(conn, shutdown, upgrade_websocket) => {}
            _ = listener.accept() => panic!("reconnected without a client handle"),
            _ = time::sleep(Duration::from_secs(2)) => panic!("the drive did not end"),
        }
    }

    #[tokio::test]
    async fn a_peer_that_stops_reading_cannot_hold_the_drive_without_a_handle() {
        let interval = Duration::from_millis(50);
        let (client, mut drive) = test_drive("127.0.0.1:1".parse().unwrap());
        let (mut conn, mut ws) = backpressured_socket(interval).await;
        let mut run = std::pin::pin!(drive.run_one_connection(&mut conn, false));
        let mut publish = Box::pin(client.publish("chat", None, json!("a".repeat(1024))));
        assert!(is_pending(publish.as_mut()).await);
        assert!(is_pending(run.as_mut()).await);
        drop(publish);
        drop(client);

        let chatter = async {
            for _ in 0..80 {
                ws.send(Message::Pong(Vec::new())).await.unwrap();
                time::sleep(interval / 2).await;
            }
        };
        tokio::select! {
            result = run => assert!(result.is_err()),
            _ = chatter => panic!("incoming frames kept a blocked write alive"),
        }
    }

    #[tokio::test]
    async fn dropping_a_queued_publish_does_not_read_the_state_channel() {
        let (client, drive) = test_drive("127.0.0.1:1".parse().unwrap());
        drive.set_state(ConnectionState::Ready);
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let write = std::thread::spawn(move || {
            drive.state_tx.send_if_modified(|_| {
                locked_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                false
            });
        });
        locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let caller = std::thread::spawn(move || {
            let mut publish = Box::pin(client.publish("chat", None, json!(42)));
            assert!(publish.as_mut().now_or_never().is_none());
            drop(publish);
            done_tx.send(()).unwrap();
        });
        let completed = done_rx.recv_timeout(Duration::from_secs(2));
        release_tx.send(()).unwrap();
        write.join().unwrap();
        caller.join().unwrap();
        completed.expect("dropping the queued publish waited on the state channel");
    }

    #[tokio::test]
    async fn queued_calls_receive_reconnect_exhausted() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (conn, peer) = with_failed_writes(&listener).await;
        let (client, mut drive) = test_drive(listener.local_addr().unwrap());
        drive.reconnect.max_attempts = Some(0);
        let mut subscribe = std::pin::pin!(client.subscribe("chat", None));
        assert!(is_pending(subscribe.as_mut()).await);
        let mut publish = std::pin::pin!(client.publish("chat", None, json!(42)));
        assert!(is_pending(publish.as_mut()).await);

        // The drive can dequeue at most one command before the connection fails.
        drop(peer);
        let ((), sub, pub_result) = time::timeout(Duration::from_secs(2), async {
            tokio::join!(
                drive.run(conn, client.inner.shutdown.clone(), upgrade_websocket),
                subscribe,
                publish
            )
        })
        .await
        .expect("queued calls and shutdown completed");
        assert!(matches!(sub, Err(WssMuxError::ReconnectExhausted)));
        assert!(matches!(pub_result, Err(WssMuxError::ReconnectExhausted)));
        assert!(matches!(
            client.publish("chat", None, Value::Null).await,
            Err(WssMuxError::Closed)
        ));
    }

    #[tokio::test]
    async fn repeated_token_refusals_end_subscriptions_and_calls_waiting_for_replay() {
        let interval = Duration::from_secs(30);
        let (initial, mut ws) = duplex_socket(4096, interval).await;
        let (first_retry, first_peer) = backpressured_socket(interval).await;
        let (last_retry, last_peer) = duplex_socket(4096, interval).await;
        let (client, mut drive) = test_drive("127.0.0.1:1".parse().unwrap());
        drive.reconnect.max_attempts = Some(2);
        let upgrades = Mutex::new(vec![last_retry.ws, first_retry.ws]);
        let upgrade = |_| std::future::ready(Ok(upgrades.lock().unwrap().pop().unwrap()));

        time::timeout(Duration::from_secs(2), async {
            tokio::join!(
                drive.run(initial, client.inner.shutdown.clone(), upgrade),
                async {
                    let (active, _) = tokio::join!(
                        client.subscribe("a".repeat(2048), None),
                        json_frame(&mut ws)
                    );
                    let mut active = active.unwrap();
                    let payload = Value::String("a".repeat(16384));
                    let mut writing = std::pin::pin!(client.publish("writing", None, payload));
                    let mut subscribe = std::pin::pin!(client.subscribe("waiting", None));
                    let mut publish = std::pin::pin!(client.publish("waiting", None, json!(42)));
                    for (index, mut peer) in [ws, first_peer, last_peer].into_iter().enumerate() {
                        if index == 1 {
                            assert!(is_pending(writing.as_mut()).await);
                            assert!(is_pending(subscribe.as_mut()).await);
                            assert!(is_pending(publish.as_mut()).await);
                        }
                        if index > 0 {
                            assert_eq!(json_frame(&mut peer).await["type"], "auth");
                            let mut states = client.inner.state_rx.clone();
                            states
                                .wait_for(|state| *state == ConnectionState::Ready)
                                .await
                                .unwrap();
                        }
                        if index == 2 {
                            assert_eq!(json_frame(&mut peer).await["id"], active.id());
                            // Wait for the first publish to start writing while the
                            // rest of the calls remain queued behind it.
                            peer.get_mut().read_exact(&mut [0]).await.unwrap();
                        }
                        peer.send(Message::Close(Some(CloseFrame {
                            code: CloseCode::from(CLOSE_UNAUTHENTICATED),
                            reason: "".into(),
                        })))
                        .await
                        .unwrap();
                    }
                    assert!(matches!(
                        writing.await,
                        Err(WssMuxError::ConnectionClosed {
                            code: CLOSE_UNAUTHENTICATED,
                            ..
                        })
                    ));
                    assert!(matches!(
                        subscribe.await,
                        Err(WssMuxError::ReconnectExhausted)
                    ));
                    assert!(matches!(
                        publish.await,
                        Err(WssMuxError::ReconnectExhausted)
                    ));
                    assert!(matches!(
                        active.recv().await,
                        Some(Err(WssMuxError::ReconnectExhausted))
                    ));
                    assert!(active.recv().await.is_none());
                }
            );
        })
        .await
        .expect("reconnect budget was exhausted");
    }

    #[tokio::test]
    async fn explicit_close_interrupts_queued_commands() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (conn, _peer) = with_failed_writes(&listener).await;
        let (client, drive) = test_drive(listener.local_addr().unwrap());
        let mut publish = std::pin::pin!(client.publish("chat", None, json!(42)));
        assert!(is_pending(publish.as_mut()).await);
        let mut close = std::pin::pin!(client.clone().close());
        assert!(is_pending(close.as_mut()).await);
        drive
            .run(conn, client.inner.shutdown.clone(), upgrade_websocket)
            .await;
        close.await.unwrap();
        assert!(matches!(
            publish.now_or_never(),
            Some(Err(WssMuxError::Closed))
        ));
    }

    #[tokio::test]
    async fn dropping_the_last_handle_finishes_an_in_progress_publish_write() {
        let (client, mut drive) = test_drive("127.0.0.1:1".parse().unwrap());
        let (mut conn, mut ws) = backpressured_socket(Duration::from_secs(30)).await;
        let mut run = std::pin::pin!(drive.run_one_connection(&mut conn, false));
        let payload = json!("a".repeat(1024));
        let mut publish = Box::pin(client.publish("chat", None, payload.clone()));
        assert!(is_pending(publish.as_mut()).await);
        assert!(is_pending(run.as_mut()).await);
        drop(publish);
        drop(client);

        let (result, request) = time::timeout(Duration::from_secs(2), async {
            tokio::join!(run, json_frame(&mut ws))
        })
        .await
        .unwrap();
        result.unwrap();
        assert_eq!(request["type"], "publish");
        assert_eq!(request["payload"], payload);
    }

    #[tokio::test]
    async fn readable_frames_give_writes_a_turn_before_peer_close() {
        let (client, mut drive) = test_drive("127.0.0.1:1".parse().unwrap());
        drive.publish_settle = Duration::from_secs(60);
        let (mut conn, mut ws) = duplex_socket(4096, Duration::from_secs(30)).await;
        let mut run = std::pin::pin!(drive.run_one_connection(&mut conn, false));
        let mut publish = std::pin::pin!(client.publish("chat", None, json!(42)));
        assert!(is_pending(publish.as_mut()).await);
        assert!(is_pending(run.as_mut()).await);
        assert_eq!(json_frame(&mut ws).await["type"], "publish");

        let mut subscribe = std::pin::pin!(client.subscribe("chat", None));
        assert!(is_pending(subscribe.as_mut()).await);
        for _ in 0..512 {
            ws.feed(Message::Pong(Vec::new())).await.unwrap();
        }
        peer_close(&mut ws).await;

        let error = time::timeout(Duration::from_secs(2), run)
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(
            error,
            WssMuxError::ConnectionClosed { code: 1012, .. }
        ));
        assert!(is_pending(publish.as_mut()).await);
        assert!(matches!(subscribe.now_or_never(), Some(Ok(_))));
    }

    #[tokio::test]
    async fn build_times_out_when_auth_write_stalls() {
        let (local, peer) = duplex(256);
        let local = Mutex::new(Some(local));
        let builder = WssMuxClient::builder()
            .url("ws://localhost")
            .get_token(|| async { Ok("a".repeat(1024)) })
            .connect_timeout(Duration::from_millis(250));
        let build = builder.build_with_upgrade(move |request| {
            let stream = local.lock().unwrap().take().unwrap();
            async move {
                let (ws, _) = tokio_tungstenite::client_async(request, stream)
                    .await
                    .unwrap();
                Ok(ws)
            }
        });

        let (result, _peer) = time::timeout(Duration::from_secs(2), async {
            tokio::join!(build, async {
                let mut ws = tokio_tungstenite::accept_async(peer).await.unwrap();
                // Observe auth starting without draining the peer's buffer.
                let mut header = [0];
                ws.get_mut().read_exact(&mut header).await.unwrap();
                assert_eq!(header[0], 0x81, "expected the auth text frame");
                ws
            })
        })
        .await
        .expect("build returned within its connect budget");
        assert!(
            matches!(result, Err(WssMuxError::Transport(message)) if message == "WebSocket connect timed out")
        );
    }

    #[tokio::test]
    async fn a_failed_subscribe_write_keeps_the_original_caller_for_replay() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (conn, _peer) = with_failed_writes(&listener).await;
        let (client, drive) = test_drive(listener.local_addr().unwrap());
        tokio::spawn(drive.run(conn, client.inner.shutdown.clone(), upgrade_websocket));

        let (sub, request) = time::timeout(Duration::from_secs(2), async {
            tokio::join!(client.subscribe("chat", Some("key")), async {
                let (socket, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                let auth = ws.next().await.unwrap().unwrap().into_text().unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&auth).unwrap()["type"],
                    "auth"
                );
                let replay = ws.next().await.unwrap().unwrap().into_text().unwrap();
                serde_json::from_str::<Value>(&replay).unwrap()
            })
        })
        .await
        .expect("original caller and replay completed");

        assert_eq!(
            request,
            serde_json::json!({"type": "subscribe", "id": sub.unwrap().id(), "stream": "chat", "key": "key"})
        );
    }

    #[tokio::test]
    async fn replay_write_failure_prefers_the_peer_close_code() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (mut conn, _peer) = with_failed_writes(&listener).await;
        let (client, mut drive) = test_drive(listener.local_addr().unwrap());
        let mut pending = std::pin::pin!(client.subscribe("chat", None));
        assert!(is_pending(pending.as_mut()).await);
        assert!(drive.run_one_connection(&mut conn, false).await.is_err());

        let (mut conn, peer) = with_failed_writes(&listener).await;
        let mut ws = WebSocketStream::from_raw_socket(peer, Role::Server, None).await;
        let (result, ()) = tokio::join!(drive.run_one_connection(&mut conn, true), async {
            time::sleep(Duration::from_millis(20)).await;
            ws.send(Message::Close(Some(CloseFrame {
                code: CloseCode::from(CLOSE_UNAUTHENTICATED),
                reason: "refresh token".into(),
            })))
            .await
            .unwrap();
        });
        assert!(
            matches!(
                result,
                Err(WssMuxError::ConnectionClosed {
                    code: CLOSE_UNAUTHENTICATED,
                    ..
                })
            ),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn close_reports_a_shutdown_that_does_not_finish() {
        let (client, _drive) = test_drive("127.0.0.1:1".parse().unwrap());
        let result = time::timeout(Duration::from_secs(2), client.close())
            .await
            .expect("bounded close");
        assert!(
            matches!(result, Err(WssMuxError::Transport(_))),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn terminated_subscription_releases_its_retry_timer() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (mut conn, _peer) = with_failed_writes(&listener).await;
        let (client, mut drive) = test_drive(listener.local_addr().unwrap());
        let mut pending = std::pin::pin!(client.subscribe("chat", None));
        assert!(is_pending(pending.as_mut()).await);
        assert!(drive.run_one_connection(&mut conn, false).await.is_err());
        let mut retries = RetryTimers::new();
        let error = |code| ServerFrame::Error {
            code,
            message: String::new(),
            id: Some("sub-1".into()),
        };
        drive.dispatch(
            error(ErrorCode::RateLimited),
            &mut conn.received_event,
            &mut retries,
        );
        assert!(!retries.is_empty());
        drive.dispatch(
            error(ErrorCode::Overflow),
            &mut conn.received_event,
            &mut retries,
        );
        assert!(retries.is_empty());
    }

    #[test]
    fn local_overflow_display_has_no_server_attribution() {
        let error = WssMuxError::Protocol {
            code: ErrorCode::Overflow,
            message: "subscription event buffer is full".into(),
            id: Some("sub-1".into()),
        };
        assert_eq!(
            error.to_string(),
            "protocol error: Overflow subscription event buffer is full"
        );
    }

    #[test]
    fn server_only_protocol_errors_keep_server_attribution() {
        let error = WssMuxError::Protocol {
            code: ErrorCode::UnauthorizedPublish,
            message: "publish refused".into(),
            id: Some("pub-1".into()),
        };
        assert_eq!(
            error.to_string(),
            "server error: UnauthorizedPublish publish refused"
        );
    }

    #[tokio::test]
    async fn a_failed_publish_write_returns_connection_closed() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (conn, _peer) = with_failed_writes(&listener).await;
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
        tokio::spawn(drive.run(conn, client.inner.shutdown.clone(), upgrade_websocket));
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
