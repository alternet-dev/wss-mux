//! Slow-consumer oddity: a subscriber stops reading on a small-queue
//! stream while events burst. Confirms it overflows on its own — a
//! keep-open `overflow` error and a non-zero `events_dropped{overflow}`
//! — while a healthy subscriber on the same stream keeps receiving.

use std::time::Duration;

use anyhow::Result;
use serde_json::json;
use tokio::{sync::watch, time::Instant};

use crate::cli::Cli;
use crate::client::{self, Recv};
use crate::report::{Finding, OddityReport, Report};
use crate::scenarios::{
    delivery_drain, oddity_meta, post_event, subscription_count, wait_for_subscriptions,
    DELIVERY_DRAIN,
};
use crate::{metrics, server, token};

const SLOW_STREAM: &str = "loadgen_slow";

pub async fn run(cli: &Cli) -> Result<Report> {
    let target = server::start_profiled(
        server::ServerProfile::default(),
        &cli.signing_key,
        &cli.push_token,
    )
    .await?;
    run_against(cli, &target).await
}

pub(super) async fn run_against(cli: &Cli, target: &server::Target) -> Result<Report> {
    let http = reqwest::Client::new();
    let base = target.instance_base(0).to_string();
    let ws_base = target.instance_ws(0).to_string();
    let token = token::mint_token(&cli.signing_key, &["role:loadgen"])?;
    let baseline = subscription_count(&http, &[base.as_str()]).await?;
    let body = serde_json::to_vec(&json!({
        "stream": SLOW_STREAM,
        "payload": {"loadgen": true},
    }))?;

    // A healthy subscriber that drains continuously.
    let mut healthy = client::connect(&ws_base).await?;
    client::auth_and_subscribe(&mut healthy, &token, "healthy", SLOW_STREAM, None).await?;
    // A slow subscriber that subscribes, then never reads.
    let mut slow = client::connect(&ws_base).await?;
    client::auth_and_subscribe(&mut slow, &token, "slow", SLOW_STREAM, None).await?;
    wait_for_subscriptions(&http, &[base.as_str()], baseline, 2).await?;

    let (finished, drain) = watch::channel(None);
    let drain = tokio::spawn(async move {
        let end = delivery_drain(drain);
        tokio::pin!(end);
        let mut delivered = 0;
        let mut failure = None;
        loop {
            tokio::select! {
                biased;
                _ = &mut end => break,
                next = client::next(&mut healthy, Duration::from_millis(250)) => match next {
                    Ok(Recv::Event(_)) => delivered += 1,
                    Ok(Recv::Error { code }) => {
                        failure.get_or_insert_with(|| format!("error frame ({code})"));
                    }
                    Ok(Recv::Closed) => {
                        failure.get_or_insert_with(|| "connection closed".to_string());
                        break;
                    }
                    Err(error) => {
                        failure.get_or_insert_with(|| format!("{error:#}"));
                        break;
                    }
                    Ok(Recv::Idle) => {}
                }
            }
        }
        (delivered, failure)
    });

    // Burst events at the small-queue stream — far more than depth 8.
    let deadline = Instant::now() + Duration::from_secs(cli.duration);
    let mut accepted = 0;
    while Instant::now() < deadline {
        if post_event(&http, &base, &cli.push_token, &body)
            .await
            .is_ok_and(|status| status.is_success())
        {
            accepted += 1;
        }
    }
    let _ = finished.send(Some(Instant::now() + DELIVERY_DRAIN));

    // The slow subscriber's socket holds a few buffered events, then a
    // keep-open `overflow` error. Drain it and look for that error.
    let mut slow_overflow = false;
    let mut slow_closed = false;
    loop {
        match client::next(&mut slow, Duration::from_millis(500)).await {
            Ok(Recv::Error { code }) if code == "overflow" => {
                slow_overflow = true;
                break;
            }
            Ok(Recv::Idle) => break,
            Ok(Recv::Closed) | Err(_) => {
                slow_closed = true;
                break;
            }
            Ok(_) => {}
        }
    }

    let (delivered, failure) = drain.await?;
    let snap = metrics::scrape(&http, &base).await?;
    let overflow_drops = snap.overflow_drops as u64;
    let mut healthy_observed = format!("{delivered}/{accepted} accepted pushes delivered");
    if let Some(failure) = &failure {
        healthy_observed.push_str(&format!(" ({failure})"));
    }

    let findings = vec![
        Finding::new(
            "slow subscriber overflow error",
            "received (code=overflow)",
            if slow_overflow {
                "received"
            } else {
                "not received"
            },
            slow_overflow,
        ),
        Finding::new(
            "slow connection stays open",
            "open (overflow is keep-open)",
            if slow_closed { "closed" } else { "open" },
            !slow_closed,
        ),
        Finding::new(
            "events_dropped{overflow}",
            "> 0",
            overflow_drops.to_string(),
            overflow_drops > 0,
        ),
        Finding::new(
            "healthy subscriber keeps delivering",
            "at least one accepted push, all delivered without error frames or read errors, and connection open through the drain",
            healthy_observed,
            accepted > 0 && delivered == accepted && failure.is_none(),
        ),
    ];
    Ok(Report::Oddity(OddityReport::new(
        oddity_meta(cli, "slow-consumer"),
        "a subscriber that stops reading on a queue_depth=8 stream while events burst",
        findings,
    )))
}
