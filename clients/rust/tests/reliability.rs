use std::future::{pending, Future};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout, timeout_at, Instant};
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

fn retry_backoff() -> ReconnectOptions {
    ReconnectOptions {
        initial_backoff: Duration::from_millis(150),
        max_backoff: Duration::from_millis(150),
        ..reconnect(None)
    }
}

#[tokio::test]
async fn dropping_a_throttled_subscription_cancels_its_retry() {
    let listener = listener().await;
    let builder = builder(&listener).reconnect(retry_backoff());
    let (client, mut ws) = connected(builder, &listener).await;
    let sub = subscribed(&client, &mut ws, "chat").await;
    let mut barrier = subscribed(&client, &mut ws, "barrier").await;
    throttle(&mut ws, &sub).await;
    event(&mut ws, &barrier, "barrier", 1).await;
    assert_eq!(next_payload(&mut barrier).await, 1);
    let id = sub.id().to_owned();
    drop(sub);

    // A retry may already have been sent before the drop reaches the drive task.
    loop {
        let request = frame(&mut ws).await;
        assert_eq!(request["id"], id);
        if request["type"] == "unsubscribe" {
            break;
        }
        assert_eq!(request["type"], "subscribe");
    }
    assert!(timeout(retry_backoff().max_backoff, ws.next())
        .await
        .is_err());
}

#[tokio::test]
async fn replay_cancels_the_previous_connections_pending_retry() {
    let listener = listener().await;
    let builder = builder(&listener).reconnect(retry_backoff());
    let (client, mut ws) = connected(builder, &listener).await;
    let mut sub = subscribed(&client, &mut ws, "chat").await;
    // Deliver the throttle and close together, before the retry timer can fire.
    ws.feed(Message::Text(
        json!({
            "type": "error", "code": "rate_limited", "id": sub.id(), "message": "try again",
        })
        .to_string(),
    ))
    .await
    .unwrap();
    disconnect(&mut ws, 1012).await;

    let mut ws = accept(&listener).await;
    let replay = frame(&mut ws).await;
    assert_eq!(replay["type"], "subscribe");
    assert_eq!(replay["id"], sub.id());
    event(&mut ws, &sub, "chat", 42).await;
    assert_eq!(next_payload(&mut sub).await, 42);
    assert!(timeout(retry_backoff().max_backoff, ws.next())
        .await
        .is_err());
}

#[tokio::test]
async fn refusing_tokens_exhausts_attempts_and_ends_active_subscriptions() {
    let listener = listener().await;
    let token_calls = Arc::new(AtomicUsize::new(0));
    let builder = builder(&listener).reconnect(reconnect(Some(2))).get_token({
        let calls = token_calls.clone();
        move || {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Ok("refused-token".into()) }
        }
    });
    let (client, mut ws) = connected(builder, &listener).await;
    let mut active = subscribed(&client, &mut ws, "existing").await;
    disconnect(&mut ws, 4401).await;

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
}

#[tokio::test]
async fn exhausting_reconnects_fails_calls_still_waiting_for_a_socket() {
    let listener = listener().await;
    let builder = builder(&listener).reconnect(reconnect(Some(1)));
    let (client, mut ws) = connected(builder, &listener).await;
    disconnect(&mut ws, 4401).await;
    let (stalled, _) = within(listener.accept()).await.unwrap();
    let mut waiting_sub = Box::pin(client.subscribe("waiting", None));
    let mut waiting_pub = Box::pin(client.publish("waiting", None, json!(42)));
    assert!(is_pending(&mut waiting_sub).await);
    assert!(is_pending(&mut waiting_pub).await);
    drop(stalled);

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
async fn build_returns_a_transport_error_when_the_token_callback_panics() {
    let listener = listener().await;
    let result = within(
        builder(&listener)
            .get_token(|| async {
                panic!("test token source panic");
            })
            .build(),
    )
    .await;
    assert!(matches!(result, Err(WssMuxError::Transport(_))));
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
async fn close_finishes_while_an_observer_holds_a_state_borrow() {
    let listener = listener().await;
    let (client, _ws) = connected(builder(&listener), &listener).await;
    let mut changes = client.state_changes();
    let observer = changes.clone();
    let (borrowed_tx, borrowed_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let _state = observer.borrow();
        borrowed_tx.send(()).unwrap();
        let _ = release_rx.recv_timeout(Duration::from_millis(2250));
    });
    borrowed_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let start = std::time::Instant::now();
    let (first, second) = tokio::join!(client.clone().close(), client.close());
    let elapsed = start.elapsed();
    let released_on_request = release_tx.send(()).is_ok();
    holder.join().unwrap();

    assert!(elapsed < Duration::from_secs(2), "close took {elapsed:?}");
    assert!(
        released_on_request,
        "observer released before close finished"
    );
    first.unwrap();
    second.unwrap();
    within(changes.wait_for(|current| *current == ConnectionState::Closed))
        .await
        .unwrap();
}

#[tokio::test]
async fn dropping_the_last_handle_interrupts_reconnect_backoff() {
    let listener = listener().await;
    let builder = builder(&listener).reconnect(ReconnectOptions {
        initial_backoff: Duration::from_secs(3600),
        max_backoff: Duration::from_secs(3600),
        ..reconnect(None)
    });
    let (client, mut ws) = connected(builder, &listener).await;
    disconnect(&mut ws, 1012).await;
    state(&client, ConnectionState::Reconnecting).await;
    let mut states = client.state_changes();
    drop(client);
    within(states.wait_for(|state| *state == ConnectionState::Closed))
        .await
        .unwrap();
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
    let interval = Duration::from_millis(150);
    let tolerance = Duration::from_millis(50);
    let builder = builder(&listener)
        .ping_interval(interval)
        .publish_settle(Duration::from_secs(1));
    let (client, mut silent) = connected(builder, &listener).await;
    let mut sub = subscribed(&client, &mut silent, "chat").await;
    let mut publish = Box::pin(client.publish("chat", None, json!(42)));
    assert!(is_pending(&mut publish).await);
    assert_eq!(frame(&mut silent).await["type"], "publish");

    let sent_at = Instant::now();
    event(&mut silent, &sub, "chat", 1).await;
    assert_eq!(next_payload(&mut sub).await, 1);
    let received_by = Instant::now();
    let mut states = client.state_changes();
    // Leave the socket open without reading it or answering Pings.
    assert!(
        timeout_at(sent_at + interval * 2 - tolerance, states.changed())
            .await
            .is_err()
    );
    assert_eq!(client.state(), ConnectionState::Ready);

    let deadline = received_by + interval * 2 + tolerance;
    timeout_at(
        deadline,
        states.wait_for(|current| *current != ConnectionState::Ready),
    )
    .await
    .expect("client leaves Ready after two silent intervals")
    .unwrap();
    assert!(matches!(
        timeout_at(deadline, publish).await,
        Ok(Err(WssMuxError::ConnectionClosed { code: 1006, .. }))
    ));

    let mut ws = accept(&listener).await;
    assert_eq!(frame(&mut ws).await["id"], sub.id());
    event(&mut ws, &sub, "chat", 2).await;
    assert_eq!(next_payload(&mut sub).await, 2);
}

#[tokio::test]
async fn reconnect_replays_and_releases_calls_without_a_pong() {
    let listener = listener().await;
    let (client, mut ws) = connected(builder(&listener), &listener).await;
    let mut sub = subscribed(&client, &mut ws, "chat").await;
    disconnect(&mut ws, 1012).await;
    let (stream, _) = within(listener.accept()).await.unwrap();
    let mut publish = Box::pin(client.publish("chat", None, json!(42)));
    assert!(is_pending(&mut publish).await);

    let mut ws = within(tokio_tungstenite::accept_async(stream))
        .await
        .unwrap();
    for expected in ["auth", "subscribe", "publish"] {
        let Message::Text(text) = within(ws.next()).await.unwrap().unwrap() else {
            panic!("expected {expected} without a Pong");
        };
        let request: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(request["type"], expected);
    }
    event(&mut ws, &sub, "chat", 42).await;
    assert_eq!(next_payload(&mut sub).await, 42);
    within(publish).await.unwrap();
}

#[tokio::test]
async fn a_ready_client_sends_a_queued_publish_after_the_caller_stops_waiting() {
    let listener = listener().await;
    let (client, mut ws) = connected(builder(&listener), &listener).await;
    let mut publish = Box::pin(client.publish("chat", None, json!(42)));
    assert!(is_pending(&mut publish).await);
    drop(publish);

    let request = frame(&mut ws).await;
    assert_eq!(request["type"], "publish");
    assert_eq!(request["payload"], 42);
}

#[tokio::test]
async fn an_outage_keeps_queued_publishes_and_removes_dropped_subscribes() {
    let listener = listener().await;
    let (client, mut ws) = connected(builder(&listener), &listener).await;
    disconnect(&mut ws, 1012).await;
    let (stream, _) = within(listener.accept()).await.unwrap();

    let mut publish = Box::pin(client.publish("cancelled", None, json!(1)));
    let mut subscribe = Box::pin(client.subscribe("cancelled", None));
    assert!(is_pending(&mut publish).await);
    assert!(is_pending(&mut subscribe).await);
    drop(publish);
    drop(subscribe);

    let mut ws = within(tokio_tungstenite::accept_async(stream))
        .await
        .unwrap();
    assert_eq!(frame(&mut ws).await["type"], "auth");
    let request = frame(&mut ws).await;
    assert_eq!(request["type"], "publish");
    assert_eq!(request["payload"], 1);
    let _sub = subscribed(&client, &mut ws, "kept").await;
    let (result, request) = tokio::join!(client.publish("kept", None, json!(2)), frame(&mut ws));
    result.unwrap();
    assert_eq!(request["stream"], "kept");
    assert_eq!(request["payload"], 2);
}

#[tokio::test]
async fn dropping_the_last_handle_drains_a_queued_publish() {
    let listener = listener().await;
    let (client, mut ws) = connected(builder(&listener), &listener).await;
    let mut publish = Box::pin(client.publish("chat", None, json!(42)));
    assert!(is_pending(&mut publish).await);
    drop(publish);
    let mut states = client.state_changes();
    drop(client);

    let request = frame(&mut ws).await;
    assert_eq!(request["type"], "publish");
    assert_eq!(request["payload"], 42);
    assert!(matches!(
        within(ws.next()).await,
        Some(Ok(Message::Close(_)))
    ));
    within(states.wait_for(|state| *state == ConnectionState::Closed))
        .await
        .unwrap();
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
    within(changes.wait_for(|state| *state == ConnectionState::Closed))
        .await
        .unwrap();
}
