use std::path::Path;
use std::process::ExitCode;

use tokio::net::TcpListener;
use tokio::signal::unix::{signal, SignalKind};
use wss_mux::config::Config;
use wss_mux::manifest::Manifest;
use wss_mux::server::metrics::{ReloadResult, ReloadResultLabel};
use wss_mux::server::relay::spawn_peer_refresher_on;
use wss_mux::server::{serve, AppState};

fn main() -> ExitCode {
    // Handle CLI commands before creating the server runtime or reading
    // server configuration.
    let argv: Vec<String> = std::env::args().collect();
    if let Some(cmd) = argv.get(1).map(String::as_str) {
        match cmd {
            "validate-manifest" => {
                return run_validate_manifest(&argv[2..]);
            }
            "--version" => {
                println!("wss-mux {}", env!("CARGO_PKG_VERSION"));
                return ExitCode::SUCCESS;
            }
            "--help" | "-h" | "help" => {
                print_usage();
                return ExitCode::SUCCESS;
            }
            _ => {
                print_usage();
                return ExitCode::from(2);
            }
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

const VALIDATE_MANIFEST_USAGE: &str = "wss-mux validate-manifest <path> [<path> ...]";

fn print_usage() {
    eprintln!("usage:");
    eprintln!("  wss-mux                              run the server (configure via env vars)");
    eprintln!("  wss-mux --version                    print the version and exit");
    eprintln!("  {VALIDATE_MANIFEST_USAGE}   validate each streams manifest");
}

/// Parse + validate a manifest using upstream's own parser. Designed
/// for CI pre-flight by embedders who codegen the manifest and want a
/// drift-proof "does this still parse?" check.
fn run_validate_manifest(args: &[String]) -> ExitCode {
    if args.is_empty() {
        eprintln!("usage: {VALIDATE_MANIFEST_USAGE}");
        return ExitCode::from(2);
    }
    let mut status = ExitCode::SUCCESS;
    for arg in args {
        let path = Path::new(arg);
        match Manifest::load(path) {
            Ok(m) => {
                let names: Vec<&str> = m.streams.iter().map(|s| s.name.as_str()).collect();
                println!(
                    "ok: {} streams loaded ({})",
                    m.streams.len(),
                    names.join(", ")
                );
            }
            Err(e) => {
                eprintln!("error in {}: {e}", path.display());
                status = ExitCode::FAILURE;
            }
        }
    }
    status
}

async fn try_serve() -> anyhow::Result<()> {
    let config = Config::from_env()?;
    let manifest = Manifest::load_for_server(&config.manifest_path)?;
    tracing::info!(streams = manifest.streams.len(), "manifest loaded");

    let state = AppState::try_new(config)?;
    state.set_manifest(manifest);

    let listener = TcpListener::bind(state.config().listen_addr).await?;
    spawn_sighup_reloader(state.clone());
    let _refresher = spawn_peer_refresher_on(state.clone(), &listener)?;
    spawn_oidc_jwks_refresher(state.clone())?;
    spawn_ws_publish_idle_sweeper(state.clone());
    wss_mux::server::relay::spawn_relay_flusher(state.clone());

    tracing::info!(addr = %listener.local_addr()?, "wss-mux listening");

    serve(listener, state).await?;
    Ok(())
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
fn spawn_oidc_jwks_refresher(state: AppState) -> anyhow::Result<()> {
    let Some(oidc) = state.config().oidc.clone() else {
        return Ok(());
    };
    let http = wss_mux::oidc::jwks_client()?;
    tokio::spawn(async move {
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
    Ok(())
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
    use std::io;
    use std::time::Duration;

    use axum::body::{Body, Bytes};
    use axum::routing::get;
    use axum::Router;
    use futures_util::{stream, StreamExt};
    use tokio::sync::watch;
    use wss_mux::config::{HandshakeKeyConfig, OidcConfig};
    use wss_mux::peers::{PeerUrl, Scheme};
    use wss_mux::server::relay::spawn_peer_refresher;

    #[derive(Clone, Copy)]
    enum EndpointState {
        Initial,
        Faulty,
        Rotated,
    }

    #[derive(Clone, Copy)]
    enum FaultEndpoint {
        Discovery,
        Jwks,
    }

    async fn wait_for_refresh(condition: impl Fn() -> bool, timeout: Duration) {
        tokio::time::timeout(timeout, async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("expected JWKS refresh did not occur");
    }

    async fn assert_refresh_recovers(
        fault_endpoint: FaultEndpoint,
        faulty_body: fn() -> Body,
        failure_timeout: Duration,
    ) {
        const INITIAL: &str =
            r#"{"keys":[{"kty":"oct","kid":"initial","alg":"HS256","k":"c2VjcmV0"}]}"#;
        const ROTATED: &str =
            r#"{"keys":[{"kty":"oct","kid":"rotated","alg":"HS256","k":"cm90YXRlZA"}]}"#;
        let (endpoint, response) = watch::channel(EndpointState::Initial);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let jwks_url = format!("{issuer}/jwks");
        let jwks_response = response.clone();
        let mut app = Router::new().route(
            "/jwks",
            get(move || {
                let response = *jwks_response.borrow();
                async move {
                    match response {
                        EndpointState::Faulty if matches!(fault_endpoint, FaultEndpoint::Jwks) => {
                            faulty_body()
                        }
                        EndpointState::Rotated => Body::from(ROTATED),
                        _ => Body::from(INITIAL),
                    }
                }
            }),
        );
        if matches!(fault_endpoint, FaultEndpoint::Discovery) {
            let discovery = format!(r#"{{"jwks_uri":"{jwks_url}"}}"#);
            app = app.route(
                "/.well-known/openid-configuration",
                get(move || {
                    let discovery = discovery.clone();
                    let response = *response.borrow();
                    async move {
                        match response {
                            EndpointState::Faulty => faulty_body(),
                            _ => Body::from(discovery),
                        }
                    }
                }),
            );
        }
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let mut config = Config::new(
            "push".into(),
            HandshakeKeyConfig {
                hs256_secret: None,
                ed25519_public_pem: None,
            },
            "test.yaml".into(),
        );
        config.oidc = Some(OidcConfig {
            jwks_url: matches!(fault_endpoint, FaultEndpoint::Jwks).then_some(jwks_url),
            issuer,
            audience: "wss-mux".into(),
            discovery_url: None,
            groups_claim: "groups".into(),
            principal_prefix: String::new(),
            jwks_refresh: Duration::from_millis(25),
        });
        let state = AppState::try_new(config).unwrap();
        spawn_oidc_jwks_refresher(state.clone()).unwrap();

        let normal_timeout = Duration::from_secs(2);
        wait_for_refresh(|| state.jwks().find("initial").is_some(), normal_timeout).await;
        let errors = || {
            state
                .metrics()
                .oidc_jwks_refresh
                .get_or_create(&ReloadResultLabel {
                    result: ReloadResult::Error,
                })
                .get()
        };
        endpoint.send(EndpointState::Faulty).unwrap();
        wait_for_refresh(|| errors() > 0, failure_timeout).await;
        assert!(state.jwks().find("initial").is_some());

        endpoint.send(EndpointState::Rotated).unwrap();
        wait_for_refresh(|| state.jwks().find("rotated").is_some(), normal_timeout).await;
        assert!(state.jwks().find("initial").is_none());
    }

    fn stalled_body() -> Body {
        Body::from_stream(
            stream::iter([Ok::<_, io::Error>(Bytes::from_static(b"{"))]).chain(stream::pending()),
        )
    }

    #[tokio::test]
    async fn jwks_refresh_recovers_after_body_timeout() {
        assert_refresh_recovers(FaultEndpoint::Jwks, stalled_body, Duration::from_secs(15)).await;
    }

    #[tokio::test]
    async fn jwks_refresh_recovers_after_discovery_body_timeout() {
        assert_refresh_recovers(
            FaultEndpoint::Discovery,
            stalled_body,
            Duration::from_secs(15),
        )
        .await;
    }

    #[tokio::test]
    async fn jwks_refresh_recovers_after_oversize_streamed_body() {
        assert_refresh_recovers(
            FaultEndpoint::Jwks,
            || {
                Body::from_stream(stream::iter([
                    Ok::<_, io::Error>(Bytes::from_static(br#"{"keys":[]}"#)),
                    Ok(Bytes::from(vec![b' '; 1024 * 1024])),
                ]))
            },
            Duration::from_secs(2),
        )
        .await;
    }

    #[tokio::test]
    async fn jwks_refresh_recovers_after_no_usable_keys() {
        assert_refresh_recovers(
            FaultEndpoint::Jwks,
            || Body::from(r#"{"keys":[{"kty":"oct","kid":"bad","alg":"HS256","k":"!"}]}"#),
            Duration::from_secs(2),
        )
        .await;
    }

    #[tokio::test]
    async fn jwks_refresh_keeps_last_good_when_rsa_modulus_is_truncated() {
        assert_refresh_recovers(
            FaultEndpoint::Jwks,
            || {
                Body::from(
                    r#"{"keys":[{"kty":"RSA","kid":"truncated","alg":"RS256","n":"AQAB","e":"AQAB"}]}"#,
                )
            },
            Duration::from_secs(2),
        )
        .await;
    }

    #[tokio::test]
    async fn jwks_refresh_keeps_last_good_when_keys_are_restricted() {
        assert_refresh_recovers(
            FaultEndpoint::Jwks,
            || {
                Body::from(
                    r#"{"keys":[
                        {"kty":"RSA","kid":"encryption","n":"AQAB","e":"AQAB","use":"enc"},
                        {"kty":"oct","kid":"sign-only","k":"c2VjcmV0","key_ops":["sign"]}
                    ]}"#,
                )
            },
            Duration::from_secs(2),
        )
        .await;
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
        let _refresher = spawn_peer_refresher(state.clone(), state.config().listen_addr);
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
}

#[cfg(test)]
#[path = "../tests/server/peer_startup.rs"]
mod peer_startup;
