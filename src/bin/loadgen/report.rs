//! Result types: `Serialize` for `--json`, `Display` for the human
//! report. Every result carries a `RunMeta` header so a number is never
//! read without its mode, topology, and window.

use std::fmt;

use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};

/// Header stamped onto every result.
#[derive(Debug, Serialize)]
pub struct RunMeta {
    pub scenario: String,
    /// `in-process` or `external`.
    pub mode: String,
    /// The named traffic topology — `broadcast` / `concentrated` / `keyed`.
    pub topology: String,
    /// Peer instances beyond the ingress (`0` ⇒ single instance).
    pub peers: usize,
    pub duration_secs: u64,
}

/// p50/p90/p99/max over a set of millisecond samples.
#[derive(Debug, Serialize)]
pub struct Percentiles {
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
    pub max: f64,
}

impl Percentiles {
    /// Nearest-rank percentiles over `samples` (milliseconds).
    pub fn from_millis(mut samples: Vec<f64>) -> Option<Self> {
        if samples.is_empty() {
            return None;
        }
        samples.sort_by(f64::total_cmp);
        let at = |quantile: f64| -> f64 {
            let rank = (quantile * samples.len() as f64).ceil() as usize;
            samples[rank.saturating_sub(1).min(samples.len() - 1)]
        };
        Some(Self {
            p50: at(0.50),
            p90: at(0.90),
            p99: at(0.99),
            max: *samples.last().expect("samples is non-empty here"),
        })
    }
}

impl fmt::Display for Percentiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "p50={:.3}  p90={:.3}  p99={:.3}  max={:.3}",
            self.p50, self.p90, self.p99, self.max
        )
    }
}

/// Cross-instance relay outcome — present only for a fleet run
/// (`peers > 0`).
#[derive(Debug, Serialize)]
pub struct RelayStats {
    /// Events handed to the peer-relay path (fleet-summed delta).
    pub events_relayed: u64,
    /// Successful per-peer relay POSTs (fleet-summed delta).
    pub peer_sends: u64,
    /// Relayed events that matched no local subscription anywhere in the
    /// fleet (fleet-summed delta).
    pub events_unwanted: u64,
    /// `events_unwanted ÷ events_relayed` — the cross-instance-waste
    /// ratio that gates the deferred selective-relay work. `0.0` ⇒ every
    /// relayed event was wanted somewhere.
    pub waste_ratio: f64,
}

impl RelayStats {
    /// Build from fleet-summed counter deltas.
    pub fn new(events_relayed: u64, peer_sends: u64, events_unwanted: u64) -> Self {
        let waste_ratio = if events_relayed == 0 {
            0.0
        } else {
            events_unwanted as f64 / events_relayed as f64
        };
        Self {
            events_relayed,
            peer_sends,
            events_unwanted,
            waste_ratio,
        }
    }
}

impl fmt::Display for RelayStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "  relay:             relayed={}  peer-sends={}  unwanted={}",
            self.events_relayed, self.peer_sends, self.events_unwanted
        )?;
        write!(
            f,
            "  relay waste:       {:.2}  (unwanted ÷ relayed — selective-relay signal)",
            self.waste_ratio
        )
    }
}

/// One expected-vs-observed check within a traffic-oddity scenario.
#[derive(Debug, Serialize)]
pub struct Finding {
    pub label: String,
    pub expected: String,
    pub observed: Option<String>,
    pub ok: bool,
}

impl Finding {
    pub fn new(
        label: impl Into<String>,
        expected: impl Into<String>,
        observed: impl Into<String>,
        ok: bool,
    ) -> Self {
        Self {
            label: label.into(),
            expected: expected.into(),
            observed: Some(observed.into()),
            ok,
        }
    }
}

fn display_percentiles(percentiles: &Option<Percentiles>) -> String {
    percentiles
        .as_ref()
        .map_or_else(|| "no samples".to_string(), ToString::to_string)
}

/// A traffic-oddity scenario's result: the pathological condition it
/// drove, a set of expected-vs-observed findings, and the overall "did
/// wss-mux degrade the way the docs say it should" verdict.
#[derive(Debug, Serialize)]
pub struct OddityReport {
    pub meta: RunMeta,
    /// One line describing the pathological condition driven.
    pub drives: String,
    pub findings: Vec<Finding>,
    /// `true` iff every finding holds — never gates the process exit.
    pub degraded_as_designed: bool,
}

impl OddityReport {
    pub fn new(meta: RunMeta, drives: impl Into<String>, findings: Vec<Finding>) -> Self {
        let degraded_as_designed = findings.iter().all(|finding| finding.ok);
        Self {
            meta,
            drives: drives.into(),
            findings,
            degraded_as_designed,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ThroughputReport {
    pub meta: RunMeta,
    pub subscribers: usize,
    pub producers: usize,
    pub pushes_ok: u64,
    pub pushes_failed: u64,
    /// Elapsed time through the last producer's completion.
    pub measurement_secs: f64,
    pub push_rate_per_sec: f64,
    /// `wss_mux_events_dispatched_total` delta — per-subscription
    /// deliveries fleet-wide.
    pub events_delivered: u64,
    /// Elapsed time through the final delivery counter scrape.
    pub delivery_measurement_secs: f64,
    pub delivery_rate_per_sec: f64,
    /// `wss_mux_events_dropped_total{reason="overflow"}` delta — a
    /// subscriber that could not keep up with the dispatch rate.
    pub overflow_drops: u64,
    pub push_latency_ms: Option<Percentiles>,
    /// Cross-instance relay outcome — `Some` only for a fleet run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relay: Option<RelayStats>,
}

#[derive(Debug)]
pub struct LatencyReport {
    pub meta: RunMeta,
    pub subscribers: usize,
    pub interval_ms: u64,
    pub pushes_ok: u64,
    pub pushes_failed: u64,
    /// Scheduled ticks skipped at the in-flight push limit.
    pub pushes_skipped: u64,
    pub local: DeliveryLatency,
    pub relayed: Option<DeliveryLatency>,
    /// Cross-instance relay outcome — `Some` only for a fleet run.
    pub relay: Option<RelayStats>,
}

impl Serialize for LatencyReport {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut report = serializer.serialize_map(None)?;
        report.serialize_entry("meta", &self.meta)?;
        report.serialize_entry("subscribers", &self.subscribers)?;
        report.serialize_entry("interval_ms", &self.interval_ms)?;
        report.serialize_entry("pushes_ok", &self.pushes_ok)?;
        report.serialize_entry("pushes_failed", &self.pushes_failed)?;
        report.serialize_entry("pushes_skipped", &self.pushes_skipped)?;
        report.serialize_entry("local", &self.local)?;
        if let Some(relayed) = &self.relayed {
            report.serialize_entry("relayed", relayed)?;
        } else {
            // Preserve the top-level fields used by single-instance consumers.
            report.serialize_entry("samples", &self.local.deliveries_received)?;
            report.serialize_entry("delivery_latency_ms", &self.local.delivery_latency_ms)?;
        }
        if let Some(relay) = &self.relay {
            report.serialize_entry("relay", relay)?;
        }
        report.end()
    }
}

#[derive(Debug, Serialize)]
pub struct DeliveryLatency {
    pub deliveries_expected: u64,
    pub deliveries_received: usize,
    pub delivery_latency_ms: Option<Percentiles>,
}

impl DeliveryLatency {
    pub fn new(deliveries_expected: u64, samples: Vec<f64>) -> Self {
        Self {
            deliveries_expected,
            deliveries_received: samples.len(),
            delivery_latency_ms: Percentiles::from_millis(samples),
        }
    }
}

impl fmt::Display for DeliveryLatency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/{} deliveries, latency (ms): {}",
            self.deliveries_received,
            self.deliveries_expected,
            display_percentiles(&self.delivery_latency_ms),
        )
    }
}

#[derive(Debug, Serialize)]
pub struct ConnectionsReport {
    pub meta: RunMeta,
    pub requested: usize,
    pub connected: usize,
    pub early_closes: usize,
    pub subscriptions_ready: bool,
    pub subscription_wait_error: Option<String>,
    pub connections_active: i64,
    pub subscriptions_active: i64,
    /// Resident set size, KiB. `Some` only in in-process mode, where it
    /// covers harness + server in one process; `None` externally.
    pub rss_kib: Option<u64>,
}

/// One scenario's result. `untagged` so `--json` emits the bare report
/// object; the `meta.scenario` field identifies which scenario it is.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Report {
    Throughput(ThroughputReport),
    Latency(LatencyReport),
    Connections(ConnectionsReport),
    Oddity(OddityReport),
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Report::Throughput(r) => r.fmt(f),
            Report::Latency(r) => r.fmt(f),
            Report::Connections(r) => r.fmt(f),
            Report::Oddity(r) => r.fmt(f),
        }
    }
}

impl fmt::Display for ThroughputReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "throughput  (mode: {}, topology: {}, peers: {}, {}s, {} subscribers, {} producers)",
            self.meta.mode,
            self.meta.topology,
            self.meta.peers,
            self.meta.duration_secs,
            self.subscribers,
            self.producers
        )?;
        writeln!(
            f,
            "  pushes:            ok={}  failed={}  ({:.0}/s ingest ceiling over {:.3}s)",
            self.pushes_ok, self.pushes_failed, self.push_rate_per_sec, self.measurement_secs
        )?;
        writeln!(
            f,
            "  deliveries:        {}  ({:.0}/s fan-out over {:.3}s)",
            self.events_delivered, self.delivery_rate_per_sec, self.delivery_measurement_secs
        )?;
        writeln!(f, "  overflow drops:    {}", self.overflow_drops)?;
        write!(
            f,
            "  push latency (ms): {}",
            display_percentiles(&self.push_latency_ms)
        )?;
        if let Some(relay) = &self.relay {
            write!(f, "\n{relay}")?;
        }
        Ok(())
    }
}

impl fmt::Display for LatencyReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "latency  (mode: {}, topology: {}, peers: {}, {}s, {} subscribers, {}ms interval)",
            self.meta.mode,
            self.meta.topology,
            self.meta.peers,
            self.meta.duration_secs,
            self.subscribers,
            self.interval_ms
        )?;
        writeln!(
            f,
            "  pushes:  ok={}  failed={}  skipped={}",
            self.pushes_ok, self.pushes_failed, self.pushes_skipped
        )?;
        write!(f, "  local:   {}", self.local)?;
        if let Some(relayed) = &self.relayed {
            write!(f, "\n  relayed: {relayed}")?;
        }
        if let Some(relay) = &self.relay {
            write!(f, "\n{relay}")?;
        }
        Ok(())
    }
}

impl fmt::Display for ConnectionsReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "connections  (mode: {}, {}s)",
            self.meta.mode, self.meta.duration_secs
        )?;
        writeln!(
            f,
            "  connections:   requested={}  connected={}  early closes={}  active={}",
            self.requested, self.connected, self.early_closes, self.connections_active
        )?;
        writeln!(f, "  subscriptions: active={}", self.subscriptions_active)?;
        if let Some(error) = &self.subscription_wait_error {
            writeln!(f, "  subscription readiness failed: {error}")?;
        }
        match self.rss_kib {
            Some(kib) => write!(f, "  rss:           {kib} KiB (harness + server)"),
            None => write!(f, "  rss:           n/a (external mode)"),
        }
    }
}

impl fmt::Display for OddityReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "{}  (mode: {}, {}s)",
            self.meta.scenario, self.meta.mode, self.meta.duration_secs
        )?;
        writeln!(f, "  drives: {}", self.drives)?;
        for finding in &self.findings {
            writeln!(
                f,
                "  [{}] {:<32} expected {}  observed {}",
                if finding.ok { "ok" } else { "!!" },
                finding.label,
                finding.expected,
                finding.observed.as_deref().unwrap_or("no samples")
            )?;
        }
        write!(
            f,
            "  verdict: {}",
            if self.degraded_as_designed {
                "degraded as designed"
            } else {
                "UNEXPECTED — see the findings above"
            }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta() -> RunMeta {
        RunMeta {
            scenario: "t".to_string(),
            mode: "in-process".to_string(),
            topology: "broadcast".to_string(),
            peers: 0,
            duration_secs: 3,
        }
    }

    #[test]
    fn percentiles_of_empty_input_are_missing() {
        assert!(Percentiles::from_millis(Vec::new()).is_none());
    }

    #[test]
    fn percentiles_use_nearest_rank() {
        // 1..=100: nearest-rank q lands on sample ceil(q*n).
        let p = Percentiles::from_millis((1..=100).map(f64::from).collect()).unwrap();
        assert_eq!(p.p50, 50.0);
        assert_eq!(p.p90, 90.0);
        assert_eq!(p.p99, 99.0);
        assert_eq!(p.max, 100.0);
    }

    #[test]
    fn percentiles_of_a_single_sample() {
        let p = Percentiles::from_millis(vec![7.5]).unwrap();
        assert_eq!((p.p50, p.p90, p.p99, p.max), (7.5, 7.5, 7.5, 7.5));
    }

    #[test]
    fn relay_waste_ratio_is_unwanted_over_relayed() {
        let r = RelayStats::new(100, 300, 200);
        assert_eq!(r.waste_ratio, 2.0);
        // No relay traffic ⇒ ratio is zero, not a division by zero.
        assert_eq!(RelayStats::new(0, 0, 0).waste_ratio, 0.0);
    }

    #[test]
    fn oddity_verdict_holds_only_when_every_finding_holds() {
        let all_ok = OddityReport::new(
            meta(),
            "drives",
            vec![
                Finding::new("a", "x", "x", true),
                Finding::new("b", "y", "y", true),
            ],
        );
        assert!(all_ok.degraded_as_designed);

        let one_bad = OddityReport::new(
            meta(),
            "drives",
            vec![
                Finding::new("a", "x", "x", true),
                Finding::new("b", "y", "z", false),
            ],
        );
        assert!(!one_bad.degraded_as_designed);
    }
}
