use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use clap::Parser;
use serde_json::{json, Value};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::{
    cli::Cli,
    client,
    report::{Finding, Report},
    server,
};

use super::{connections, latency, reconnect_storm, slow_consumer, throughput};

#[derive(Default)]
pub(super) struct Behavior {
    pub fail_pushes: bool,
    pub drop_every: u64,
    pub stall: Duration,
    pub ack_delay: Duration,
    pub delivery_delay: Duration,
    pub handshake_delay: Duration,
    pub setup_delay: Duration,
    pub close_after: Option<Duration>,
    pub background_subscriptions: u64,
    pub lingering_connections: u64,
    pub healthy_overflow: bool,
    pub accept_limit: Option<u64>,
    pub memory_overflow: bool,
    pub reader_overflow_step: Option<u64>,
    pub failed_metrics_call: u64,
}

pub(super) struct TestServer {
    pub target: server::Target,
    state: Arc<TestState>,
    task: JoinHandle<()>,
}

impl TestServer {
    pub async fn start(behavior: Behavior) -> Self {
        let state = Arc::new(TestState {
            behavior,
            active: AtomicU64::new(0),
            subscriptions: AtomicU64::new(0),
            posts: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            overflows: AtomicU64::new(0),
            unread_overflows: AtomicU64::new(0),
            before_ready: AtomicU64::new(0),
            metrics_calls: AtomicU64::new(0),
            stall_end: Mutex::new(None),
            posts_during_stall: AtomicU64::new(0),
            events: broadcast::channel(1024).0,
        });
        let app = Router::new()
            .route("/stream", get(stream))
            .route("/metrics", get(metrics))
            .route("/events", post(events))
            .with_state(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async { axum::serve(listener, app).await.unwrap() });
        let target = server::start(Some(base), 0, "", "").await.unwrap();
        Self {
            target,
            state,
            task,
        }
    }

    pub fn unread_overflows(&self) -> u64 {
        self.state.unread_overflows.load(Relaxed)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct TestState {
    behavior: Behavior,
    active: AtomicU64,
    subscriptions: AtomicU64,
    posts: AtomicU64,
    delivered: AtomicU64,
    overflows: AtomicU64,
    unread_overflows: AtomicU64,
    before_ready: AtomicU64,
    metrics_calls: AtomicU64,
    stall_end: Mutex<Option<Instant>>,
    posts_during_stall: AtomicU64,
    events: broadcast::Sender<Value>,
}

async fn metrics(State(state): State<Arc<TestState>>) -> (StatusCode, String) {
    let call = state.metrics_calls.fetch_add(1, Relaxed) + 1;
    if call == state.behavior.failed_metrics_call {
        return (StatusCode::SERVICE_UNAVAILABLE, String::new());
    }
    (StatusCode::OK, format!(
        "wss_mux_subscriptions_active {}\nwss_mux_connections_active {}\n\
         wss_mux_events_dispatched_total {}\nwss_mux_events_dropped_total{{reason=\"overflow\"}} {}\n",
        state.subscriptions.load(Relaxed) + state.behavior.background_subscriptions,
        state.active.load(Relaxed) + state.behavior.lingering_connections,
        state.delivered.load(Relaxed),
        state.overflows.load(Relaxed),
    ))
}

async fn events(State(state): State<Arc<TestState>>, Json(body): Json<Value>) -> StatusCode {
    if state.subscriptions.load(Relaxed) == 0 {
        state.before_ready.fetch_add(1, Relaxed);
    }
    let post = state.posts.fetch_add(1, Relaxed) + 1;
    if state.behavior.fail_pushes
        || state
            .behavior
            .accept_limit
            .is_some_and(|limit| post > limit)
    {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    if !state.behavior.stall.is_zero() {
        let end = *state
            .stall_end
            .lock()
            .unwrap()
            .get_or_insert_with(|| Instant::now() + state.behavior.stall);
        if Instant::now() < end {
            state.posts_during_stall.fetch_add(1, Relaxed);
        }
        tokio::time::sleep_until(end.into()).await;
    }
    if state.behavior.drop_every == 0 || post % state.behavior.drop_every != 0 {
        state
            .delivered
            .fetch_add(state.subscriptions.load(Relaxed), Relaxed);
        if state.behavior.delivery_delay.is_zero() {
            let _ = state.events.send(body);
        } else {
            let delay = state.behavior.delivery_delay;
            let events = state.events.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let _ = events.send(body);
            });
        }
    }
    if !state.behavior.ack_delay.is_zero() {
        tokio::time::sleep(state.behavior.ack_delay).await;
    }
    StatusCode::NO_CONTENT
}

struct Gauge<'a>(&'a AtomicU64);

impl<'a> Gauge<'a> {
    fn add(counter: &'a AtomicU64) -> Self {
        counter.fetch_add(1, Relaxed);
        Self(counter)
    }
}

impl Drop for Gauge<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

async fn stream(State(state): State<Arc<TestState>>, upgrade: WebSocketUpgrade) -> Response {
    if !state.behavior.handshake_delay.is_zero() {
        tokio::time::sleep(state.behavior.handshake_delay).await;
    }
    upgrade.protocols(["wss-mux"]).on_upgrade(move |mut socket| async move {
        let _active = Gauge::add(&state.active);
        let Some(Ok(Message::Text(_))) = socket.recv().await else { return };
        let Some(Ok(Message::Text(subscribe))) = socket.recv().await else { return };
        let subscribe: Value = serde_json::from_str(&subscribe).unwrap();
        let id = subscribe["id"].as_str().unwrap();
        tokio::time::sleep(state.behavior.setup_delay).await;
        let mut events = state.events.subscribe();
        let mut subscription = Some(Gauge::add(&state.subscriptions));
        let unread = id == "s1" && state.behavior.memory_overflow;
        let mut reader_overflow_reported = false;
        let close_at = state.behavior.close_after.map(|after| Instant::now() + after);
        loop {
            tokio::select! {
                message = socket.recv() => {
                    if matches!(message, None | Some(Err(_) | Ok(Message::Close(_)))) {
                        return;
                    }
                }
                () = async {
                    match close_at {
                        Some(at) => tokio::time::sleep_until(at.into()).await,
                        None => std::future::pending().await,
                    }
                } => {
                    let _ = socket.send(Message::Close(None)).await;
                    return;
                }
                Ok(body) = events.recv(), if subscription.is_some() => {
                    let reader_overflow = id == "s0"
                        && !reader_overflow_reported
                        && state.behavior.reader_overflow_step.is_some()
                        && body["payload"]["sizing_step"].as_u64() == state.behavior.reader_overflow_step;
                    let overflow = id == "slow" || (id == "healthy" && state.behavior.healthy_overflow)
                        || unread || reader_overflow;
                    if !unread {
                        let frame = json!({"type": "event", "id": id, "stream": body["stream"], "payload": body["payload"]});
                        if socket.send(Message::Text(frame.to_string())).await.is_err() {
                            return;
                        }
                    }
                    if overflow {
                        let frame = json!({"type": "error", "code": "overflow", "message": "queue full", "id": id});
                        state.overflows.fetch_add(1, Relaxed);
                        if unread {
                            state.unread_overflows.fetch_add(1, Relaxed);
                        }
                        if reader_overflow {
                            // Keep probe deliveries complete to isolate the overflow signal.
                            reader_overflow_reported = true;
                        } else {
                            subscription = None;
                        }
                        if socket.send(Message::Text(frame.to_string())).await.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    })
}

fn cli(scenario: &str) -> Cli {
    Cli::parse_from(["wss-mux-loadgen", "--duration", "1", scenario])
}

fn serialized(report: &Report) -> Value {
    serde_json::to_value(report).unwrap()
}

#[tokio::test]
async fn failed_latency_pushes_have_no_samples() {
    let server = TestServer::start(Behavior {
        fail_pushes: true,
        ..Behavior::default()
    })
    .await;
    let report = latency::run(&cli("latency"), &server.target, 1, 50)
        .await
        .unwrap();
    let json = serialized(&report);
    let output = report.to_string();
    assert!(output.contains("no samples"), "{report}");
    assert!(output.contains("ok=0  failed=20"), "{report}");
    assert_eq!(json["pushes_ok"], 0);
    assert_eq!(json["pushes_failed"], 20);
    assert_eq!(json["local"]["deliveries_received"], 0);
    assert!(json["local"].as_object().unwrap()["delivery_latency_ms"].is_null());
    assert_eq!(json["samples"], 0);
    assert!(json.get("delivery_latency_ms").is_some_and(Value::is_null));
}

#[tokio::test]
async fn latency_counts_a_push_with_a_slow_acknowledgment() {
    let server = TestServer::start(Behavior {
        ack_delay: Duration::from_millis(5_500),
        ..Behavior::default()
    })
    .await;
    let report = latency::run(&cli("latency"), &server.target, 1, 1_000)
        .await
        .unwrap();
    let json = serialized(&report);
    assert_eq!(json["pushes_ok"], 1, "{report}");
    assert_eq!(json["pushes_failed"], 0);
    assert_eq!(json["local"]["deliveries_expected"], 1);
    assert_eq!(json["local"]["deliveries_received"], 1);
    assert_eq!(json["samples"], 1);
    assert_eq!(
        json["delivery_latency_ms"],
        json["local"]["delivery_latency_ms"]
    );
}

#[tokio::test]
async fn latency_caps_outstanding_pushes_without_waiting_for_an_ack() {
    let server = TestServer::start(Behavior {
        ack_delay: Duration::from_millis(1_500),
        ..Behavior::default()
    })
    .await;
    let report = latency::run(&cli("latency"), &server.target, 1, 1)
        .await
        .unwrap();
    let json = serialized(&report);
    let posts = server.state.posts.load(Relaxed);
    assert!((2..=64).contains(&posts), "observed {posts} POSTs");
    assert_eq!(json["pushes_ok"], posts);
    assert_eq!(json["pushes_failed"], 0);
    assert_eq!(json["pushes_skipped"], 1_000 - posts);
    assert_eq!(json["local"]["deliveries_expected"], posts);
    assert!(report
        .to_string()
        .contains(&format!("skipped={}", 1_000 - posts)));
}

#[tokio::test]
async fn latency_includes_a_stall_across_scheduled_pushes() {
    let server = TestServer::start(Behavior {
        stall: Duration::from_millis(350),
        ..Behavior::default()
    })
    .await;
    let report = latency::run(&cli("latency"), &server.target, 1, 25)
        .await
        .unwrap();
    assert!(server.state.posts_during_stall.load(Relaxed) > 1);
    let json = serialized(&report);
    let latency = json.get("local").unwrap_or(&json);
    assert!(
        latency["delivery_latency_ms"]["p90"].as_f64().unwrap() > 100.0,
        "{report}"
    );
}

#[tokio::test]
async fn latency_excludes_deliveries_after_the_last_push_drain() {
    let server = TestServer::start(Behavior {
        delivery_delay: Duration::from_secs(3),
        ..Behavior::default()
    })
    .await;
    let mut cli = cli("latency");
    cli.duration = 4;
    let report = latency::run(&cli, &server.target, 1, 4_000).await.unwrap();
    let json = serialized(&report);
    assert_eq!(json["pushes_ok"], 1);
    assert_eq!(json["local"]["deliveries_expected"], 1);
    assert_eq!(json["local"]["deliveries_received"], 0);
    assert!(json["local"]["delivery_latency_ms"].is_null());
}

#[tokio::test]
async fn latency_reports_received_against_expected_after_drain() {
    let server = TestServer::start(Behavior {
        drop_every: 2,
        delivery_delay: Duration::from_millis(300),
        ..Behavior::default()
    })
    .await;
    let report = latency::run(&cli("latency"), &server.target, 2, 100)
        .await
        .unwrap();
    let json = serialized(&report);
    assert_eq!(json["pushes_ok"], 10);
    assert_eq!(json["local"]["deliveries_expected"], 20);
    assert_eq!(json["local"]["deliveries_received"], 10);
}

#[tokio::test]
async fn slow_setup_does_not_consume_the_throughput_window() {
    let server = TestServer::start(Behavior {
        setup_delay: Duration::from_millis(1_100),
        stall: Duration::from_millis(1_200),
        ..Behavior::default()
    })
    .await;
    let report = throughput::run(&cli("throughput"), &server.target, 1, 1)
        .await
        .unwrap();
    let json = serialized(&report);
    assert_eq!(json["pushes_ok"], 1);
    assert_eq!(json["events_delivered"], 1);
    let secs = json["measurement_secs"].as_f64().unwrap();
    assert!((1.15..2.1).contains(&secs), "{report}");
    assert!((json["push_rate_per_sec"].as_f64().unwrap() * secs - 1.0).abs() < 1e-6);
    let delivery_secs = json["delivery_measurement_secs"].as_f64().unwrap();
    assert!((1.15..2.1).contains(&delivery_secs), "{report}");
    assert!((json["delivery_rate_per_sec"].as_f64().unwrap() * delivery_secs - 1.0).abs() < 1e-6);
}

#[tokio::test]
async fn fleet_fan_out_window_includes_the_relay_drain() {
    let cli = cli("throughput");
    let target = server::start(None, 1, &cli.signing_key, &cli.push_token)
        .await
        .unwrap();
    let report = throughput::run(&cli, &target, 2, 1).await.unwrap();
    let json = serialized(&report);
    let pushes = json["pushes_ok"].as_f64().unwrap();
    let deliveries = json["events_delivered"].as_f64().unwrap();
    assert!(pushes > 0.0);
    assert!(deliveries > pushes, "{report}");
    let push_secs = pushes / json["push_rate_per_sec"].as_f64().unwrap();
    let delivery_secs = deliveries / json["delivery_rate_per_sec"].as_f64().unwrap();
    assert!(delivery_secs - push_secs >= 0.29, "{report}");
    assert!((delivery_secs - json["delivery_measurement_secs"].as_f64().unwrap()).abs() < 1e-6);
}

#[tokio::test]
async fn closed_connections_are_not_held() {
    let server = TestServer::start(Behavior {
        close_after: Some(Duration::from_millis(150)),
        ..Behavior::default()
    })
    .await;
    let report = connections::run(&cli("connections"), &server.target, 1)
        .await
        .unwrap();
    let json = serialized(&report);
    assert_eq!(json["connected"], 0);
    assert_eq!(json["early_closes"], 1);
    assert_eq!(json["subscriptions_ready"], true);
}

#[tokio::test]
async fn a_readable_close_takes_priority_over_finishing_the_hold() {
    let server = TestServer::start(Behavior {
        close_after: Some(Duration::ZERO),
        ..Behavior::default()
    })
    .await;
    for _ in 0..24 {
        let mut ws = client::connect(server.target.instance_ws(0)).await.unwrap();
        client::auth_and_subscribe(&mut ws, "unused", "s0", "loadgen", None)
            .await
            .unwrap();
        let tokio_tungstenite::MaybeTlsStream::Plain(tcp) = ws.get_ref() else {
            panic!("expected loopback TCP socket");
        };
        let mut byte = [0];
        let size = tokio::time::timeout(Duration::from_secs(1), tcp.peek(&mut byte))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((size, byte[0]), (1, 0x88)); // Final WebSocket close frame.

        let (finish, finished) = tokio::sync::watch::channel(());
        finish.send(()).unwrap();
        assert!(connections::hold_until_finished(ws, finished)
            .await
            .is_none());
    }
}

#[tokio::test]
async fn connections_holds_a_socket_after_a_slow_handshake() {
    let server = TestServer::start(Behavior {
        handshake_delay: Duration::from_millis(10_500),
        ..Behavior::default()
    })
    .await;
    let cli = cli("connections");
    let started = Instant::now();
    let report = connections::run(&cli, &server.target, 1).await.unwrap();
    assert!(
        started.elapsed()
            >= server.state.behavior.handshake_delay + Duration::from_secs(cli.duration)
    );
    let json = serialized(&report);
    assert_eq!(json["connected"], 1, "{report}");
    assert_eq!(json["early_closes"], 0);
    assert_eq!(json["subscriptions_ready"], true);
}

#[tokio::test]
async fn connections_report_a_failed_subscription_wait() {
    let server = TestServer::start(Behavior {
        failed_metrics_call: 2,
        ..Behavior::default()
    })
    .await;
    let report = connections::run(&cli("connections"), &server.target, 1)
        .await
        .unwrap();
    assert_eq!(serialized(&report)["subscriptions_ready"], false);
    assert!(report.to_string().contains("503"));
}

#[tokio::test]
async fn one_lingering_connection_fails_the_reconnect_check() {
    let server = TestServer::start(Behavior {
        lingering_connections: 1,
        ..Behavior::default()
    })
    .await;
    let report = reconnect_storm::run_against(&cli("reconnect-storm"), &server.target, 2, 0)
        .await
        .unwrap();
    let json = serialized(&report);
    let findings = json["findings"].as_array().unwrap();
    let leak = findings
        .iter()
        .find(|finding| finding["label"] == "no connection leak")
        .unwrap();
    assert_eq!(leak["observed"], "1");
    assert_eq!(leak["ok"], false);
    assert!(findings
        .iter()
        .any(|finding| finding["label"] == "time to connect and send subscribe"));
}

#[tokio::test]
async fn healthy_subscriber_overflow_fails_even_for_one_accepted_push() {
    let server = TestServer::start(Behavior {
        healthy_overflow: true,
        accept_limit: Some(1),
        ..Behavior::default()
    })
    .await;
    assert!(!healthy_subscriber_finding(&server).await.ok);
}

#[tokio::test]
async fn healthy_subscriber_missing_an_event_fails_the_check() {
    let server = TestServer::start(Behavior {
        drop_every: 2,
        ..Behavior::default()
    })
    .await;
    assert!(!healthy_subscriber_finding(&server).await.ok);
}

#[tokio::test]
async fn healthy_subscriber_requires_at_least_one_accepted_push() {
    let server = TestServer::start(Behavior {
        fail_pushes: true,
        ..Behavior::default()
    })
    .await;
    let healthy = healthy_subscriber_finding(&server).await;
    assert!(!healthy.ok, "{healthy:?}");
    assert_eq!(
        healthy.observed.as_deref(),
        Some("0/0 accepted pushes delivered")
    );
    assert!(
        healthy.expected.contains("at least one accepted push"),
        "{healthy:?}"
    );
}

#[tokio::test]
async fn healthy_subscriber_must_stay_open_through_the_drain() {
    let server = TestServer::start(Behavior {
        accept_limit: Some(1),
        close_after: Some(Duration::from_millis(1_500)),
        ..Behavior::default()
    })
    .await;
    let healthy = healthy_subscriber_finding(&server).await;
    assert!(!healthy.ok, "{healthy:?}");
    assert_eq!(
        healthy.observed.as_deref(),
        Some("1/1 accepted pushes delivered (connection closed)")
    );
    assert!(
        healthy.expected.contains("open through the drain"),
        "{healthy:?}"
    );
}

async fn healthy_subscriber_finding(server: &TestServer) -> Finding {
    let report = slow_consumer::run_against(&cli("slow-consumer"), &server.target)
        .await
        .unwrap();
    let Report::Oddity(report) = report else {
        panic!("expected an oddity report");
    };
    report
        .findings
        .into_iter()
        .find(|finding| finding.label == "healthy subscriber keeps delivering")
        .unwrap()
}

#[tokio::test]
async fn fleet_latency_separates_local_and_relayed_deliveries() {
    let cli = cli("latency");
    let target = server::start(None, 1, &cli.signing_key, &cli.push_token)
        .await
        .unwrap();
    let report = latency::run(&cli, &target, 3, 50).await.unwrap();
    let json = serialized(&report);
    let accepted = json["pushes_ok"]
        .as_u64()
        .expect("accepted pushes reported");
    assert!(accepted > 0);
    assert_eq!(json["local"]["deliveries_expected"], 2 * accepted);
    assert_eq!(json["relayed"]["deliveries_expected"], accepted);
    assert_eq!(json["local"]["deliveries_received"], 2 * accepted);
    assert_eq!(json["relayed"]["deliveries_received"], accepted);
    assert!(json["local"]["delivery_latency_ms"]["p99"].is_number());
    assert!(json["relayed"]["delivery_latency_ms"]["p99"].is_number());
    assert!(json.get("samples").is_none());
    assert!(json.get("delivery_latency_ms").is_none());
}

#[tokio::test]
async fn existing_subscriptions_do_not_make_new_subscribers_ready() {
    let server = TestServer::start(Behavior {
        setup_delay: Duration::from_millis(150),
        background_subscriptions: 5,
        ..Behavior::default()
    })
    .await;
    latency::run(&cli("latency"), &server.target, 1, 50)
        .await
        .unwrap();
    assert_eq!(server.state.before_ready.load(Relaxed), 0);
}
