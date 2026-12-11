//! Latency from each scheduled push to delivery. Fleet results separate
//! ingress-local delivery from delivery through a relay hop.

use std::collections::HashMap;
use std::time::Duration;

use anyhow::Result;
use serde_json::json;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::{self, Instant};
use wss_mux::envelope::ServerFrame;

use crate::cli::Cli;
use crate::client::{self, Recv};
use crate::metrics;
use crate::report::{DeliveryLatency, LatencyReport, RelayStats, Report, RunMeta};
use crate::scenarios::{
    delivery_drain, post_event, subscription_count, wait_for_subscriptions, DELIVERY_DRAIN,
};
use crate::server::Target;
use crate::token;

const MAX_IN_FLIGHT_PUSHES: usize = 64;

pub async fn run(
    cli: &Cli,
    target: &Target,
    subscribers: usize,
    interval_ms: u64,
) -> Result<Report> {
    let http = reqwest::Client::new();
    let instance_bases = target.instance_bases();
    let baseline = subscription_count(&http, &instance_bases).await?;
    let token = token::mint_token(&cli.signing_key, &["role:loadgen"])?;
    let subscribers = subscribers.max(1);
    let interval = Duration::from_millis(interval_ms.max(1));

    // Producer and receivers share a monotonic clock, even in external mode.
    let origin = Instant::now();
    let plan =
        cli.topology
            .subscriber_plan(subscribers, target.fleet_size(), target.subscriber_index());
    let mut audience = HashMap::<_, [u64; 2]>::new();
    let (finished, drain) = watch::channel(None);
    let mut readers = JoinSet::new();
    for (i, placement) in plan.iter().enumerate() {
        let mut ws = client::connect(target.instance_ws(placement.instance)).await?;
        client::auth_and_subscribe(
            &mut ws,
            &token,
            &format!("s{i}"),
            &cli.stream,
            placement.key.as_deref(),
        )
        .await?;
        let path = usize::from(placement.instance != Target::INGRESS_INDEX);
        audience.entry(placement.key.as_deref()).or_default()[path] += 1;
        let drain = drain.clone();
        readers.spawn(async move {
            let end = delivery_drain(drain);
            tokio::pin!(end);
            let mut samples = Vec::new();
            loop {
                tokio::select! {
                    biased;
                    _ = &mut end => break,
                    next = client::next(&mut ws, Duration::from_millis(250)) => match next {
                        Ok(Recv::Event(frame)) => {
                            if let Some(ms) = delivery_latency_ms(&frame, origin) {
                                samples.push(ms);
                            }
                        }
                        Ok(Recv::Closed) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
            }
            (path, samples)
        });
    }
    wait_for_subscriptions(&http, &instance_bases, baseline, subscribers).await?;
    let before = metrics::scrape_fleet(&http, &instance_bases).await?;

    let keys = cli.topology.producer_keys(subscribers);
    let mut audience_cycle = keys
        .iter()
        .map(|key| (key, audience[&key.as_deref()]))
        .cycle();
    let mut producers = JoinSet::new();
    let mut pushes_ok = 0;
    let mut pushes_failed = 0;
    let mut pushes_skipped = 0;
    let mut expected = [0, 0];
    let mut record_push = |(accepted, [local, relayed]): (bool, [u64; 2])| {
        if accepted {
            pushes_ok += 1;
            expected[0] += local;
            expected[1] += relayed;
        } else {
            pushes_failed += 1;
        }
    };

    // Keep each scheduled timestamp and skip ticks at capacity so waiting
    // for responses cannot stall the schedule or grow a request backlog.
    let mut scheduled = Instant::now();
    let deadline = scheduled + Duration::from_secs(cli.duration);
    while scheduled < deadline {
        time::sleep_until(scheduled).await;
        while let Some(result) = producers.try_join_next() {
            record_push(result?);
        }
        let (key, audience) = audience_cycle.next().expect("at least one producer key");
        let tick = scheduled;
        scheduled += interval.min(deadline - scheduled);
        if producers.len() >= MAX_IN_FLIGHT_PUSHES {
            pushes_skipped += 1;
            continue;
        }
        let stamp = tick.duration_since(origin).as_nanos() as u64;
        let mut body = json!({"stream": cli.stream, "payload": {"t_nanos": stamp}});
        if let Some(key) = key {
            body["key"] = json!(key);
        }
        let bytes = serde_json::to_vec(&body)?;
        let http = http.clone();
        let base = target.producer_base().to_string();
        let push_token = cli.push_token.clone();
        producers.spawn(async move {
            let accepted = post_event(&http, &base, &push_token, &bytes)
                .await
                .is_ok_and(|status| status.is_success());
            (accepted, audience)
        });
    }
    while let Some(result) = producers.join_next().await {
        record_push(result?);
    }
    let _ = finished.send(Some(Instant::now() + DELIVERY_DRAIN));

    let mut samples = [Vec::new(), Vec::new()];
    while let Some(result) = readers.join_next().await {
        let (path, received) = result?;
        samples[path].extend(received);
    }

    let relay = if target.peers() > 0 {
        let delta = metrics::scrape_fleet(&http, &instance_bases)
            .await?
            .delta(&before);
        Some(RelayStats::new(
            delta.relay_events_relayed as u64,
            delta.relay_sent as u64,
            delta.relay_events_unwanted as u64,
        ))
    } else {
        None
    };
    let [local_samples, relayed_samples] = samples;

    Ok(Report::Latency(LatencyReport {
        meta: RunMeta {
            scenario: "latency".to_string(),
            mode: target.mode().to_string(),
            topology: cli.topology.as_str().to_string(),
            peers: target.peers(),
            duration_secs: cli.duration,
        },
        subscribers,
        interval_ms: interval.as_millis() as u64,
        pushes_ok,
        pushes_failed,
        pushes_skipped,
        local: DeliveryLatency::new(expected[0], local_samples),
        relayed: (target.peers() > 0).then(|| DeliveryLatency::new(expected[1], relayed_samples)),
        relay,
    }))
}

fn delivery_latency_ms(frame: &ServerFrame, origin: Instant) -> Option<f64> {
    let ServerFrame::Event { payload, .. } = frame else {
        return None;
    };
    let stamp = payload.get("t_nanos")?.as_u64()?;
    let now = origin.elapsed().as_nanos() as u64;
    Some(now.saturating_sub(stamp) as f64 / 1_000_000.0)
}
