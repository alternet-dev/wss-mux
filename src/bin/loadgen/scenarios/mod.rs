//! Load and stress scenarios, plus the helpers they share.

pub mod coalesce_saturate;
pub mod connections;
pub mod dead_peer;
pub mod latency;
pub mod payload_cap;
pub mod rate_limit;
pub mod reconnect_storm;
pub mod sizing_run;
pub mod slow_consumer;
pub mod throughput;

#[cfg(test)]
mod tests;

use std::time::Duration;

use anyhow::{bail, Result};
use tokio::sync::watch;
use tokio::time::{self, Instant};

use crate::cli::Cli;
use crate::metrics;
use crate::report::RunMeta;

pub const DELIVERY_DRAIN: Duration = Duration::from_secs(2);

/// Let readers drain for a bounded interval after the last producer finishes.
async fn delivery_drain(mut finished: watch::Receiver<Option<Instant>>) {
    let _ = finished.changed().await;
    let deadline = *finished.borrow();
    if let Some(deadline) = deadline {
        time::sleep_until(deadline).await;
    }
}

pub async fn subscription_count(http: &reqwest::Client, bases: &[&str]) -> Result<i64> {
    Ok(metrics::scrape_fleet(http, bases)
        .await?
        .subscriptions_active as i64)
}

/// `RunMeta` for an in-process traffic-oddity scenario — topology and
/// peer count do not apply, so they carry their inert defaults.
pub fn oddity_meta(cli: &Cli, scenario: &str) -> RunMeta {
    RunMeta {
        scenario: scenario.to_string(),
        mode: "in-process".to_string(),
        topology: cli.topology.as_str().to_string(),
        peers: 0,
        duration_secs: cli.duration,
    }
}

/// Poll the fleet's `/metrics` until `wss_mux_subscriptions_active`,
/// summed across `bases`, increases by `expected`, or fail after 10s. The
/// black-box readiness gate before a producer starts pushing — there is
/// no per-frame ack.
pub async fn wait_for_subscriptions(
    http: &reqwest::Client,
    bases: &[&str],
    baseline: i64,
    expected: usize,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut added = 0;
    if let Ok(result) = time::timeout_at(deadline, async {
        loop {
            added = subscription_count(http, bases).await? - baseline;
            if added >= expected as i64 {
                return Ok(());
            }
            time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    {
        return result;
    }
    bail!(
        "only {} of {expected} new subscriptions registered within 10s (baseline {baseline}) — check the \
         signing key and that the stream exists in the server's manifest", added.max(0)
    );
}

/// POST one event, sending a pre-serialized JSON body via `.body()` —
/// deliberately not `reqwest`'s `.json()`, so the harness builds against
/// the production `reqwest` feature set (which has no `json`).
pub async fn post_event(
    http: &reqwest::Client,
    base_url: &str,
    push_token: &str,
    body: &[u8],
) -> Result<reqwest::StatusCode> {
    let response = http
        .post(format!("{base_url}/events"))
        .header(
            reqwest::header::AUTHORIZATION,
            format!("Bearer {push_token}"),
        )
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body.to_vec())
        .send()
        .await?;
    Ok(response.status())
}
