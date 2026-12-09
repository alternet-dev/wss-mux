use std::future::{pending, Future};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{protocol::CloseFrame, Message};
use tokio_tungstenite::WebSocketStream;
use wss_mux_client::{
    ClientBuilder, ConnectionState, ErrorCode, ReconnectOptions, Subscription, WssMuxClient,
    WssMuxError,
};

type Socket = WebSocketStream<TcpStream>;

async fn within<T>(future: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(2), future)
        .await
        .expect("operation timed out")
}

async fn is_pending(future: impl Future) -> bool {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx).is_pending())).await
}

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn reconnect(cap: Option<u32>) -> ReconnectOptions {
    ReconnectOptions {
        max_attempts: cap,
        initial_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_millis(40),
        backoff_multiplier: 2.0,
    }
}

fn builder(listener: &TcpListener) -> ClientBuilder {
    WssMuxClient::builder()
        .url(format!("ws://{}", listener.local_addr().unwrap()))
        .get_token(|| async { Ok("test-token".into()) })
        .reconnect(reconnect(None))
        .publish_settle(Duration::from_millis(10))
}

async fn accept(listener: &TcpListener) -> Socket {
    let (stream, _) = within(listener.accept()).await.unwrap();
    let mut ws = within(tokio_tungstenite::accept_async(stream))
        .await
        .unwrap();
    assert_eq!(frame(&mut ws).await["type"], "auth");
    ws
}

async fn connected(builder: ClientBuilder, listener: &TcpListener) -> (WssMuxClient, Socket) {
    let (client, ws) = tokio::join!(within(builder.build()), accept(listener));
    (client.expect("connect"), ws)
}

async fn frame(ws: &mut Socket) -> Value {
    loop {
        match within(ws.next()).await.unwrap().unwrap() {
            Message::Text(text) => return serde_json::from_str(&text).unwrap(),
            Message::Ping(_) => within(ws.flush()).await.unwrap(),
            other => panic!("expected a JSON frame, got {other:?}"),
        }
    }
}

async fn send(ws: &mut Socket, frame: Value) {
    within(ws.send(Message::Text(frame.to_string())))
        .await
        .unwrap();
}

async fn disconnect(ws: &mut Socket, code: u16) {
    within(ws.send(Message::Close(Some(CloseFrame {
        code: CloseCode::from(code),
        reason: "".into(),
    }))))
    .await
    .unwrap();
}

async fn subscribed(client: &WssMuxClient, ws: &mut Socket, stream: &str) -> Subscription {
    let (sub, request) = tokio::join!(within(client.subscribe(stream, Some("key"))), frame(ws));
    let sub = sub.unwrap();
    assert_eq!(
        request,
        json!({
            "type": "subscribe", "id": sub.id(), "stream": stream, "key": "key",
        })
    );
    sub
}

async fn event(ws: &mut Socket, sub: &Subscription, stream: &str, payload: u32) {
    send(
        ws,
        json!({
            "type": "event", "id": sub.id(), "stream": stream, "key": "key", "payload": payload,
        }),
    )
    .await;
}

async fn throttle(ws: &mut Socket, sub: &Subscription) {
    send(
        ws,
        json!({
            "type": "error", "code": "rate_limited", "id": sub.id(), "message": "try again",
        }),
    )
    .await;
}

async fn next_payload(sub: &mut Subscription) -> Value {
    within(sub.recv()).await.unwrap().unwrap().payload
}

async fn state(client: &WssMuxClient, desired: ConnectionState) {
    let mut changes = client.state_changes();
    within(changes.wait_for(|current| *current == desired))
        .await
        .unwrap();
}

#[tokio::test]
async fn throttled_subscription_retries_and_receives_events() {
    let listener = listener().await;
    let (client, mut ws) = connected(builder(&listener), &listener).await;
    let mut sub = subscribed(&client, &mut ws, "chat").await;
    throttle(&mut ws, &sub).await;
    assert_eq!(
        frame(&mut ws).await,
        json!({
            "type": "subscribe", "id": sub.id(), "stream": "chat", "key": "key",
        })
    );
    event(&mut ws, &sub, "chat", 42).await;
    assert_eq!(next_payload(&mut sub).await, 42);
}

#[tokio::test]
async fn permanently_throttled_subscription_ends_after_eight_retries() {
    let listener = listener().await;
    let (client, mut ws) = connected(builder(&listener), &listener).await;
    let mut sub = subscribed(&client, &mut ws, "chat").await;
    for _ in 0..8 {
        throttle(&mut ws, &sub).await;
        let retry = frame(&mut ws).await;
        assert_eq!(retry["type"], "subscribe");
        assert_eq!(retry["id"], sub.id());
    }
    throttle(&mut ws, &sub).await;
    let error = within(sub.recv()).await.unwrap().unwrap_err();
    assert!(matches!(error, WssMuxError::Protocol {
        code: ErrorCode::RateLimited, ref message, ref id,
    } if message == "try again" && id.as_deref() == Some(sub.id())));
    assert!(within(sub.recv()).await.is_none());
    assert!(timeout(Duration::from_millis(60), ws.next()).await.is_err());
}

#[tokio::test]
async fn refusing_tokens_exhausts_attempts_and_fails_waiting_calls() {
    let listener = listener().await;
    let refresh_started = Arc::new(Notify::new());
    let resume_refresh = Arc::new(Notify::new());
    let token_calls = Arc::new(AtomicUsize::new(0));
    let builder = builder(&listener).reconnect(reconnect(Some(2))).get_token({
        let (started, resume, calls) = (
            refresh_started.clone(),
            resume_refresh.clone(),
            token_calls.clone(),
        );
        move || {
            let (started, resume) = (started.clone(), resume.clone());
            let attempt = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt == 1 {
                    started.notify_one();
                    resume.notified().await;
                }
                Ok("refused-token".into())
            }
        }
    });
    let (client, mut ws) = connected(builder, &listener).await;
    let mut active = subscribed(&client, &mut ws, "existing").await;
    disconnect(&mut ws, 4401).await;
    within(refresh_started.notified()).await;
    let mut waiting_sub = Box::pin(client.subscribe("waiting", None));
    let mut waiting_pub = Box::pin(client.publish("waiting", None, json!(42)));
    assert!(is_pending(&mut waiting_sub).await);
    assert!(is_pending(&mut waiting_pub).await);
    resume_refresh.notify_one();

    for _ in 0..2 {
        let mut ws = accept(&listener).await;
        disconnect(&mut ws, 4401).await;
    }
    state(&client, ConnectionState::Closed).await;
    assert_eq!(token_calls.load(Ordering::SeqCst), 3);
    assert!(matches!(
        within(active.recv()).await,
        Some(Err(WssMuxError::ReconnectExhausted))
    ));
    assert!(within(active.recv()).await.is_none());
    assert!(matches!(
        within(waiting_sub).await,
        Err(WssMuxError::ReconnectExhausted)
    ));
    assert!(matches!(
        within(waiting_pub).await,
        Err(WssMuxError::ReconnectExhausted)
    ));
}

async fn check_budget_reset(by_event: bool) {
    let listener = listener().await;
    let (client, mut ws) =
        connected(builder(&listener).reconnect(reconnect(Some(1))), &listener).await;
    let mut sub = subscribed(&client, &mut ws, "chat").await;
    disconnect(&mut ws, 1012).await;
    let mut ws = accept(&listener).await;
    assert_eq!(frame(&mut ws).await["id"], sub.id());
    if by_event {
        event(&mut ws, &sub, "chat", 1).await;
        assert_eq!(next_payload(&mut sub).await, 1);
    } else {
        sleep(Duration::from_secs(5)).await;
    }
    disconnect(&mut ws, 1012).await;

    let mut ws = accept(&listener).await;
    assert_eq!(frame(&mut ws).await["id"], sub.id());
    disconnect(&mut ws, 1012).await;
    assert!(matches!(
        within(sub.recv()).await,
        Some(Err(WssMuxError::ReconnectExhausted))
    ));
}

#[tokio::test]
async fn event_resets_reconnect_budget() {
    check_budget_reset(true).await;
}

#[tokio::test]
async fn five_seconds_open_resets_reconnect_budget() {
    check_budget_reset(false).await;
}

#[tokio::test]
async fn overflow_drains_buffer_then_ends_only_the_slow_subscription() {
    let listener = listener().await;
    let (client, mut ws) = connected(builder(&listener).subscription_capacity(2), &listener).await;
    let mut slow = subscribed(&client, &mut ws, "slow").await;
    let mut fast = subscribed(&client, &mut ws, "fast").await;
    for n in 0..3 {
        event(&mut ws, &slow, "slow", n).await;
    }
    event(&mut ws, &fast, "fast", 42).await;
    assert_eq!(next_payload(&mut fast).await, 42);
    assert_eq!(
        frame(&mut ws).await,
        json!({"type": "unsubscribe", "id": slow.id()})
    );
    assert_eq!(next_payload(&mut slow).await, 0);
    assert_eq!(next_payload(&mut slow).await, 1);
    assert!(
        matches!(within(slow.recv()).await, Some(Err(WssMuxError::Protocol {
        code: ErrorCode::Overflow, ref id, ..
    })) if id.as_deref() == Some(slow.id()))
    );
    assert!(within(slow.recv()).await.is_none());
    event(&mut ws, &fast, "fast", 43).await;
    assert_eq!(next_payload(&mut fast).await, 43);
    assert_eq!(client.state(), ConnectionState::Ready);
}

#[tokio::test]
async fn build_times_out_when_token_request_stalls() {
    let listener = listener().await;
    let result = within(
        builder(&listener)
            .get_token(pending)
            .token_timeout(Duration::from_millis(30))
            .build(),
    )
    .await;
    assert!(matches!(result, Err(WssMuxError::Transport(message)) if message.contains("token")));
}

#[tokio::test]
async fn build_times_out_when_connect_stalls() {
    let listener = listener().await;
    let (result, _socket) = tokio::join!(
        within(
            builder(&listener)
                .connect_timeout(Duration::from_millis(30))
                .build()
        ),
        async { within(listener.accept()).await.unwrap() },
    );
    assert!(matches!(result, Err(WssMuxError::Transport(message)) if message.contains("connect")));
}

#[tokio::test]
async fn close_interrupts_reconnect_backoff() {
    let listener = listener().await;
    let builder = builder(&listener).reconnect(ReconnectOptions {
        initial_backoff: Duration::from_secs(3600),
        max_backoff: Duration::from_secs(3600),
        ..reconnect(None)
    });
    let (client, mut ws) = connected(builder, &listener).await;
    disconnect(&mut ws, 1012).await;
    state(&client, ConnectionState::Reconnecting).await;
    within(client.clone().close()).await.unwrap();
    assert_eq!(client.state(), ConnectionState::Closed);
}

#[tokio::test]
async fn close_cancels_a_stalled_token_refresh() {
    let listener = listener().await;
    let entered = Arc::new(Notify::new());
    let builder = builder(&listener).get_token({
        let entered = entered.clone();
        let mut first = true;
        move || {
            let entered = entered.clone();
            let initial = std::mem::take(&mut first);
            async move {
                if initial {
                    return Ok("test-token".into());
                }
                entered.notify_one();
                pending().await
            }
        }
    });
    let (client, mut ws) = connected(builder, &listener).await;
    disconnect(&mut ws, 4401).await;
    within(entered.notified()).await;
    within(client.clone().close()).await.unwrap();
    assert_eq!(client.state(), ConnectionState::Closed);
}

#[tokio::test]
async fn close_cancels_a_stalled_connect() {
    let listener = listener().await;
    let (client, mut ws) = connected(builder(&listener), &listener).await;
    disconnect(&mut ws, 1012).await;
    let _stalled = within(listener.accept()).await.unwrap();
    within(client.clone().close()).await.unwrap();
    assert_eq!(client.state(), ConnectionState::Closed);
}

#[tokio::test]
async fn a_silent_connection_reports_abnormal_close_and_reconnects() {
    let listener = listener().await;
    let interval = Duration::from_millis(80);
    let builder = builder(&listener)
        .ping_interval(interval)
        .publish_settle(Duration::from_secs(1));
    let started = tokio::time::Instant::now();
    let (client, mut silent) = connected(builder, &listener).await;
    let mut publish = Box::pin(client.publish("chat", None, json!(42)));
    assert!(is_pending(&mut publish).await);
    assert_eq!(frame(&mut silent).await["type"], "publish");
    // Leave the socket open without reading it or answering Pings.
    assert!(matches!(
        within(publish).await,
        Err(WssMuxError::ConnectionClosed { code: 1006, .. })
    ));
    assert!(started.elapsed() >= interval * 2);
    let mut ws = accept(&listener).await;
    tokio::select! {
        () = state(&client, ConnectionState::Ready) => {}
        message = within(ws.next()) => {
            assert!(matches!(message.unwrap().unwrap(), Message::Ping(_)));
            within(ws.flush()).await.unwrap();
            state(&client, ConnectionState::Ready).await;
        }
    }
}

#[tokio::test]
async fn an_idle_connection_that_answers_pings_stays_ready() {
    let listener = listener().await;
    let builder = builder(&listener).ping_interval(Duration::from_millis(40));
    let (client, mut ws) = connected(builder, &listener).await;
    let states = client.state_changes();
    for _ in 0..4 {
        assert!(matches!(
            within(ws.next()).await.unwrap().unwrap(),
            Message::Ping(_)
        ));
        // Reading a Ping queues tungstenite's automatic Pong.
        within(ws.flush()).await.unwrap();
    }
    assert_eq!(client.state(), ConnectionState::Ready);
    assert!(!states.has_changed().unwrap());
}

#[tokio::test]
async fn calls_wait_across_failed_reconnects_and_only_live_subscriptions_replay() {
    let listener = listener().await;
    let (client, mut ws) = connected(builder(&listener), &listener).await;
    let dropped = subscribed(&client, &mut ws, "dropped").await;
    let kept = subscribed(&client, &mut ws, "kept").await;
    disconnect(&mut ws, 1012).await;
    let stalled = within(listener.accept()).await.unwrap();
    drop(dropped);

    let mut sub = Box::pin(client.subscribe("new", None));
    let mut publish = Box::pin(client.publish("kept", None, json!(42)));
    assert!(is_pending(&mut sub).await);
    assert!(is_pending(&mut publish).await);
    drop(stalled);
    for _ in 0..2 {
        drop(within(listener.accept()).await.unwrap());
    }
    let mut ws = accept(&listener).await;
    let replay = frame(&mut ws).await;
    assert_eq!(replay["type"], "subscribe");
    assert_eq!(replay["id"], kept.id());
    let subscribe = frame(&mut ws).await;
    assert_eq!(subscribe["stream"], "new");
    let published = frame(&mut ws).await;
    assert_eq!(published["type"], "publish");
    assert_eq!(published["payload"], 42);
    assert_eq!(
        within(sub).await.unwrap().id(),
        subscribe["id"].as_str().unwrap()
    );
    within(publish).await.unwrap();
}

#[tokio::test]
async fn fresh_state_receiver_waits_for_the_next_transition() {
    let listener = listener().await;
    let (client, _ws) = connected(builder(&listener), &listener).await;
    let mut changes = client.state_changes();
    assert_eq!(*changes.borrow(), ConnectionState::Ready);
    assert!(is_pending(changes.changed()).await);
    within(client.close()).await.unwrap();
    within(changes.changed()).await.unwrap();
    assert_eq!(*changes.borrow(), ConnectionState::Closed);
}
