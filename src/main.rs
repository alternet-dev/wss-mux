use std::path::Path;
use std::process::ExitCode;

use tokio::net::TcpListener;
use tokio::signal::unix::{signal, SignalKind};
use wss_mux::config::{Config, PeerConfig};
use wss_mux::manifest::Manifest;
use wss_mux::server::metrics::{ReloadResult, ReloadResultLabel};
use wss_mux::server::{serve, AppState};

fn main() -> ExitCode {
    // Subcommands run synchronously and exit; the async server runtime
    // only spins up when no subcommand matched. Putting this dispatch
    // ahead of `Config::from_env` means embedders running
    // `wss-mux validate-manifest …` don't need to satisfy the server's
    // env-var contract.
    let argv: Vec<String> = std::env::args().collect();
    if let Some(cmd) = argv.get(1).map(String::as_str) {
        match cmd {
            "validate-manifest" => {
                return run_validate_manifest(&argv[2..]);
            }
            "--help" | "-h" | "help" => {
                print_usage();
                return ExitCode::SUCCESS;
            }
            _ => {} // fall through to server mode
        }
    }
    server_main()
}

#[tokio::main]
async fn server_main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    match try_serve().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("Error: {e:#}");
            ExitCode::FAILURE
        }
    }
}

fn print_usage() {
    eprintln!("usage:");
    eprintln!("  wss-mux                              run the server (configure via env vars)");
    eprintln!(
        "  wss-mux validate-manifest <path>     parse + validate a streams manifest; exit 0 if ok"
    );
}

/// Parse + validate a manifest using upstream's own parser. Designed
/// for CI pre-flight by embedders who codegen the manifest and want a
/// drift-proof "does this still parse?" check.
fn run_validate_manifest(args: &[String]) -> ExitCode {
    let path = match args.first() {
        Some(p) => Path::new(p),
        None => {
            eprintln!("usage: wss-mux validate-manifest <path>");
            return ExitCode::from(2);
        }
    };
    match Manifest::load(path) {
        Ok(m) => {
            let names: Vec<&str> = m.streams.iter().map(|s| s.name.as_str()).collect();
            println!(
                "ok: {} streams loaded ({})",
                m.streams.len(),
                names.join(", ")
            );
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn try_serve() -> anyhow::Result<()> {
    let config = Config::from_env()?;
    let manifest = Manifest::load(&config.manifest_path)?;
    tracing::info!(streams = manifest.streams.len(), "manifest loaded");

    let state = AppState::try_new(config)?;
    state.set_manifest(manifest);

    let listener = TcpListener::bind(state.config().listen_addr).await?;
    spawn_sighup_reloader(state.clone());
    spawn_peer_refresher(state.clone(), listener.local_addr()?);
    spawn_oidc_jwks_refresher(state.clone());
    spawn_ws_publish_idle_sweeper(state.clone());
    wss_mux::server::relay::spawn_relay_flusher(state.clone());

    tracing::info!(addr = %listener.local_addr()?, "wss-mux listening");

    serve(listener, state).await?;
    Ok(())
}

/// Both workers use the configured cadence. Disabling relay silences both.
fn peer_refresh_interval(peer_cfg: &PeerConfig) -> Option<std::time::Duration> {
    peer_cfg.relay_enabled.then_some(peer_cfg.dns_refresh)
}

fn spawn_peer_refresher(state: AppState, listener: std::net::SocketAddr) {
    let peer_cfg = state.config().peers.clone();
    let Some(refresh_interval) = peer_refresh_interval(&peer_cfg) else {
        tracing::info!("peer relay disabled (WSS_MUX_PEER_RELAY=off)");
        return;
    };
    if peer_cfg.static_peers.is_empty() {
        // DNS discovery yields HTTP peers, which always receive broadcast.
        tokio::spawn(async move {
            loop {
                let peers = wss_mux::peers::discover(&peer_cfg, listener.port()).await;
                tracing::debug!(peers = peers.len(), "peer set refreshed");
                state.set_peers(peers);
                tokio::time::sleep(refresh_interval).await;
            }
        });
        return;
    }
    if state.config().peer_interest_auth_token.is_none() {
        state.set_peers(peer_cfg.static_peers);
        return;
    }
    let mut manifests = state.subscribe_manifest();
    tokio::spawn(async move {
        let mut previous_selective = None;
        loop {
            let selective = manifests
                .borrow_and_update()
                .as_ref()
                .is_some_and(|m| m.streams.iter().any(|stream| stream.selective_relay));
            if previous_selective != Some(selective) {
                let peers = if selective {
                    wss_mux::peers::discover(&peer_cfg, listener).await
                } else {
                    peer_cfg.static_peers.clone()
                };
                state.set_peers(peers);
                previous_selective = Some(selective);
            }
            wss_mux::server::relay::refresh_peer_interests(&state).await;
            tokio::select! {
                _ = tokio::time::sleep(refresh_interval), if selective => {}
                changed = manifests.changed() => if changed.is_err() { break; }
            }
        }
    });
}

/// Periodically drop idle per-source publish buckets so the keyed
/// limiter map can't grow unboundedly with one-off sources. Inert
/// (task not spawned) when the per-source WS publish limiter is
/// disabled. Sweep cadence is one tenth of the configured idle TTL —
/// frequent enough to keep evictions even under a steady churn, rare
/// enough that the sweep cost is amortized vs every publish.
fn spawn_ws_publish_idle_sweeper(state: AppState) {
    let Some(limiter) = state.ws_publish_limiter().cloned() else {
        return;
    };
    let ttl = state.config().ws_publish_idle_ttl;
    let cadence = (ttl / 10).max(std::time::Duration::from_secs(1));
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(cadence);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let evicted = limiter.sweep_idle(std::time::Instant::now());
            if evicted > 0 {
                tracing::debug!(
                    evicted,
                    active = limiter.active_sources(),
                    "ws-publish per-source sweep"
                );
            }
        }
    });
}

/// Keep the OIDC JWKS fresh. Not spawned unless `WSS_MUX_OIDC_ISSUER`
/// is set (OIDC disabled ⇒ inert, no outbound calls). Startup fetch,
/// then refresh every `WSS_MUX_OIDC_JWKS_REFRESH`. A failed fetch is
/// logged + metered and keeps the last-good cache — a transient IdP
/// blip must never 401 every client (same posture as the manifest
/// reloader and peer refresher; `ready` still gates a never-fetched
/// JWKS out of rotation).
fn spawn_oidc_jwks_refresher(state: AppState) {
    let Some(oidc) = state.config().oidc.clone() else {
        return;
    };
    tokio::spawn(async move {
        let http = reqwest::Client::new();
        loop {
            match wss_mux::oidc::fetch_jwks(&http, &oidc).await {
                Ok(set) => {
                    let keys = set.keys.len();
                    state.set_jwks(set);
                    state
                        .metrics()
                        .oidc_jwks_refresh
                        .get_or_create(&ReloadResultLabel {
                            result: ReloadResult::Ok,
                        })
                        .inc();
                    tracing::info!(keys, "oidc jwks refreshed");
                }
                Err(e) => {
                    state
                        .metrics()
                        .oidc_jwks_refresh
                        .get_or_create(&ReloadResultLabel {
                            result: ReloadResult::Error,
                        })
                        .inc();
                    tracing::error!(error = %e, "oidc jwks refresh failed; keeping last-good");
                }
            }
            tokio::time::sleep(oidc.jwks_refresh).await;
        }
    });
}

/// Reload the manifest from disk on every SIGHUP. A failed reload logs and
/// meters the error but keeps the previously loaded manifest serving — a
/// bad edit must never take the process down.
fn spawn_sighup_reloader(state: AppState) {
    tokio::spawn(async move {
        let mut sighup = match signal(SignalKind::hangup()) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "failed to install SIGHUP handler");
                return;
            }
        };
        let path = state.config().manifest_path.clone();
        while sighup.recv().await.is_some() {
            match state.reload_manifest(&path) {
                Ok(streams) => {
                    state
                        .metrics()
                        .manifest_reloads
                        .get_or_create(&ReloadResultLabel {
                            result: ReloadResult::Ok,
                        })
                        .inc();
                    tracing::info!(streams, "manifest reloaded via SIGHUP");
                }
                Err(e) => {
                    state
                        .metrics()
                        .manifest_reloads
                        .get_or_create(&ReloadResultLabel {
                            result: ReloadResult::Error,
                        })
                        .inc();
                    tracing::error!(error = %e, "manifest reload failed; keeping previous manifest");
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use wss_mux::config::PeerConfig;
    use wss_mux::peers::{PeerUrl, Scheme};

    #[test]
    fn static_peer_fleet_keeps_peer_refresher_active() {
        let interval = Duration::from_secs(7);
        let peer_cfg = PeerConfig {
            static_peers: vec![PeerUrl {
                scheme: Scheme::Http,
                host: "peer.example".into(),
                port: 8080,
            }],
            dns_refresh: interval,
            ..PeerConfig::default()
        };

        assert_eq!(peer_refresh_interval(&peer_cfg), Some(interval));
    }

    #[tokio::test(start_paused = true)]
    async fn static_membership_is_published_once_for_broadcast_streams() {
        let mut config = Config::new(
            "push".into(),
            wss_mux::config::HandshakeKeyConfig {
                hs256_secret: Some("key".into()),
                ed25519_public_pem: None,
            },
            "test.yaml".into(),
        );
        config.peers.static_peers.push(PeerUrl {
            scheme: Scheme::Https,
            host: "peer.invalid".into(),
            port: 8443,
        });
        config.peer_interest_auth_token = Some("interest".into());
        let interval = config.peers.dns_refresh;
        let state = AppState::new(config);
        state.set_manifest(
            Manifest::from_str(
                "version: 1\nstreams:\n  - stream: s\n    subscribe: [member]\n",
                Path::new("test.yaml"),
            )
            .unwrap(),
        );
        spawn_peer_refresher(state.clone(), state.config().listen_addr);
        tokio::task::yield_now().await;
        let initial = state.peers();
        assert_eq!(initial.len(), 1);
        tokio::time::advance(interval * 2).await;
        tokio::task::yield_now().await;
        assert!(std::sync::Arc::ptr_eq(&initial, &state.peers()));
        assert_eq!(
            state
                .metrics()
                .relay_interest_refresh
                .get_or_create(&ReloadResultLabel {
                    result: ReloadResult::Error
                })
                .get(),
            0
        );
    }

    #[test]
    fn disabled_relay_has_no_peer_refresher_interval() {
        let peer_cfg = PeerConfig {
            relay_enabled: false,
            ..PeerConfig::default()
        };

        assert_eq!(peer_refresh_interval(&peer_cfg), None);
    }
}

#[cfg(test)]
#[path = "../tests/server/peer_startup.rs"]
mod peer_startup;
