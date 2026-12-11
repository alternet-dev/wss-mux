//! Reconnect-storm oddity: open, hold, and drop N connections in
//! repeated waves, re-establishing the whole set each time. Confirms
//! the server cleans up every dropped connection (no leak —
//! `connections_active` returns to zero) and keeps admitting fresh waves.
//!
//! `jitter_ms` spreads each wave's connects over a window, so the storm
//! is a realistic staggered reconnect rather than a single-instant
//! thundering herd; `--jitter-ms 0` recovers the herd.

use std::time::{Duration, Instant};

use anyhow::Result;
use tokio::time;

use crate::cli::Cli;
use crate::client::{self, Ws};
use crate::report::{Finding, OddityReport, Percentiles, Report};
use crate::scenarios::oddity_meta;
use crate::{metrics, server, token};

const STREAM: &str = "loadgen";

/// Hard ceiling on connections opened across the whole run, so the
/// storm cannot exhaust the OS ephemeral-port space on a long run —
/// each closed connection lingers in `TIME_WAIT`.
const MAX_CONNECTIONS: u64 = 5000;

pub async fn run(cli: &Cli, count: usize, jitter_ms: u64) -> Result<Report> {
    let target = server::start_profiled(
        server::ServerProfile::default(),
        &cli.signing_key,
        &cli.push_token,
    )
    .await?;
    run_against(cli, &target, count, jitter_ms).await
}

pub(super) async fn run_against(
    cli: &Cli,
    target: &server::Target,
    count: usize,
    jitter_ms: u64,
) -> Result<Report> {
    let http = reqwest::Client::new();
    let base = target.instance_base(0).to_string();
    let ws_base = target.instance_ws(0).to_string();
    let token = token::mint_token(&cli.signing_key, &["role:loadgen"])?;

    let deadline = Instant::now() + Duration::from_secs(cli.duration);
    let mut waves = 0u64;
    let mut attempts = 0u64;
    let mut connected = 0u64;
    let mut connect_and_subscribe_ms = Vec::new();

    while Instant::now() < deadline && attempts < MAX_CONNECTIONS {
        // A wave: open `count` connections, each staggered by up to
        // `jitter_ms` so the wave is not a single-instant herd.
        let mut tasks = Vec::with_capacity(count);
        for i in 0..count {
            let ws_base = ws_base.clone();
            let token = token.clone();
            tasks.push(tokio::spawn(async move {
                if jitter_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(stagger(i) % jitter_ms)).await;
                }
                let started = Instant::now();
                let mut ws = client::connect(&ws_base).await.ok()?;
                client::auth_and_subscribe(&mut ws, &token, "s0", STREAM, None)
                    .await
                    .ok()?;
                Some((ws, started.elapsed().as_secs_f64() * 1000.0))
            }));
        }
        let mut held: Vec<Ws> = Vec::with_capacity(count);
        for task in tasks {
            attempts += 1;
            if let Ok(Some((ws, ms))) = task.await {
                connected += 1;
                connect_and_subscribe_ms.push(ms);
                held.push(ws);
            }
        }
        // Hold the wave, then drop every connection at once and give the
        // server a moment to reap them before the next wave reconnects.
        tokio::time::sleep(Duration::from_millis(150)).await;
        drop(held);
        tokio::time::sleep(Duration::from_millis(150)).await;
        waves += 1;
    }

    let mut lingering = None;
    let cleanup = time::timeout(Duration::from_secs(5), async {
        loop {
            let active = metrics::scrape(&http, &base).await?.connections_active as i64;
            lingering = Some(active);
            if active == 0 {
                return Ok::<_, anyhow::Error>(());
            }
            time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    if let Ok(result) = cleanup {
        result?;
    }
    let success_pct = if attempts == 0 {
        0.0
    } else {
        100.0 * connected as f64 / attempts as f64
    };
    let connect_and_subscribe = Percentiles::from_millis(connect_and_subscribe_ms);

    let findings = vec![
        Finding::new(
            "connection success rate",
            "≥ 99%",
            format!("{success_pct:.1}% ({connected}/{attempts})"),
            success_pct >= 99.0,
        ),
        Finding {
            label: "time to connect and send subscribe".to_string(),
            expected: "p99 < 1000ms".to_string(),
            observed: connect_and_subscribe
                .as_ref()
                .map(|latency| format!("p50={:.0}ms p99={:.0}ms", latency.p50, latency.p99)),
            ok: connect_and_subscribe.is_some_and(|latency| latency.p99 < 1000.0),
        },
        Finding {
            label: "no connection leak".to_string(),
            expected: "0 active within 5s after the storm".to_string(),
            observed: lingering.map(|active| active.to_string()),
            ok: lingering == Some(0),
        },
        Finding::new("waves completed", "> 0", waves.to_string(), waves > 0),
    ];
    Ok(Report::Oddity(OddityReport::new(
        oddity_meta(cli, "reconnect-storm"),
        format!("{count} connections re-established in waves, each staggered over {jitter_ms}ms"),
        findings,
    )))
}

/// SplitMix64 finalizer — a deterministic hash that scatters a wave's
/// connections across the jitter window without a `rand` dependency.
fn stagger(i: usize) -> u64 {
    let mut z = (i as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}
