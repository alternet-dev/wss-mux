//! Connections: open and hold N connections, report the sustained
//! active counts the server itself reports. Topology-agnostic — this
//! scenario generates no event traffic, so it connects every client to
//! a single instance.

use std::time::Duration;

use anyhow::Result;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time;

use crate::cli::Cli;
use crate::client::{self, Recv, Ws};
use crate::metrics;
use crate::report::{ConnectionsReport, Report, RunMeta};
use crate::scenarios::{subscription_count, wait_for_subscriptions};
use crate::server::Target;
use crate::token;

pub async fn run(cli: &Cli, target: &Target, count: usize) -> Result<Report> {
    let http = reqwest::Client::new();
    let idx = target.subscriber_index();
    let base = target.instance_base(idx).to_string();
    let ws_base = target.instance_ws(idx).to_string();
    let token = token::mint_token(&cli.signing_key, &["role:loadgen"])?;

    let bases = [base.as_str()];
    let baseline = subscription_count(&http, &bases).await?;
    let mut opening = JoinSet::new();
    for _ in 0..count {
        let ws_base = ws_base.clone();
        let token = token.clone();
        let stream = cli.stream.clone();
        opening.spawn(async move {
            let mut ws = client::connect(&ws_base).await?;
            client::auth_and_subscribe(&mut ws, &token, "s0", &stream, None).await?;
            Ok::<_, anyhow::Error>(ws)
        });
    }

    let (finish, finished) = watch::channel(());
    let mut holders = JoinSet::new();
    let mut opened = 0;
    while let Some(result) = opening.join_next().await {
        let Ok(ws) = result? else {
            continue;
        };
        opened += 1;
        holders.spawn(hold_until_finished(ws, finished.clone()));
    }

    let subscription_wait_error = wait_for_subscriptions(&http, &bases, baseline, count)
        .await
        .err()
        .map(|error| format!("{error:#}"));
    time::sleep(Duration::from_secs(cli.duration)).await;
    let _ = finish.send(());

    // Keep surviving sockets open while taking the final server snapshot.
    let mut held = Vec::with_capacity(opened);
    while let Some(result) = holders.join_next().await {
        if let Some(ws) = result? {
            held.push(ws);
        }
    }
    let snap = metrics::scrape(&http, &base).await?;
    let rss_kib = if target.mode() == "in-process" {
        rss_kib()
    } else {
        None
    };

    Ok(Report::Connections(ConnectionsReport {
        meta: RunMeta {
            scenario: "connections".to_string(),
            mode: target.mode().to_string(),
            topology: cli.topology.as_str().to_string(),
            peers: target.peers(),
            duration_secs: cli.duration,
        },
        requested: count,
        connected: held.len(),
        early_closes: opened - held.len(),
        subscriptions_ready: subscription_wait_error.is_none(),
        subscription_wait_error,
        connections_active: snap.connections_active as i64,
        subscriptions_active: snap.subscriptions_active as i64,
        rss_kib,
    }))
}

pub(super) async fn hold_until_finished(
    mut ws: Ws,
    mut finished: watch::Receiver<()>,
) -> Option<Ws> {
    loop {
        tokio::select! {
            // Process a readable close before counting the socket as held.
            biased;
            next = client::next(&mut ws, Duration::from_millis(500)) => match next {
                Ok(Recv::Closed) | Err(_) => return None,
                Ok(_) => {}
            },
            _ = finished.changed() => return Some(ws),
        }
    }
}

/// Resident set size of this process, in KiB, via `ps`. Best-effort —
/// any failure yields `None`.
fn rss_kib() -> Option<u64> {
    let pid = std::process::id().to_string();
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout)
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
}
