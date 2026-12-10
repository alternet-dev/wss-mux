//! The relay HTTP client (per-relay timeout + optional peer TLS).

use anyhow::Context;
use std::net::SocketAddr;

use crate::config::PeerConfig;

/// Build the relay HTTP client from peer config: per-relay timeout,
/// optional private-CA trust, optional client-cert mutual TLS. Plain
/// `http://` peers need none of the TLS knobs and are the default.
pub fn build_relay_client(cfg: &PeerConfig) -> anyhow::Result<reqwest::Client> {
    PeerClientSettings::load(cfg)?.build_relay_client()
}

/// TLS files are loaded once so every client for this server uses the
/// same trust and identity, including DNS pins created after startup.
pub(crate) struct PeerClientSettings {
    timeout: std::time::Duration,
    ca: Option<reqwest::Certificate>,
    identity: Option<reqwest::Identity>,
}

impl PeerClientSettings {
    pub(crate) fn load(cfg: &PeerConfig) -> anyhow::Result<Self> {
        let ca = cfg
            .ca_file
            .as_ref()
            .map(|path| {
                let pem = std::fs::read(path).with_context(|| {
                    format!("reading WSS_MUX_PEER_CA_FILE `{}`", path.display())
                })?;
                reqwest::Certificate::from_pem(&pem)
                    .with_context(|| format!("parsing WSS_MUX_PEER_CA_FILE `{}`", path.display()))
            })
            .transpose()?;

        let identity = match (&cfg.client_cert, &cfg.client_key) {
            (Some(cert_path), Some(key_path)) => {
                let mut pem = std::fs::read(cert_path).with_context(|| {
                    format!("reading WSS_MUX_PEER_CLIENT_CERT `{}`", cert_path.display())
                })?;
                pem.push(b'\n');
                pem.extend(std::fs::read(key_path).with_context(|| {
                    format!("reading WSS_MUX_PEER_CLIENT_KEY `{}`", key_path.display())
                })?);
                Some(
                    reqwest::Identity::from_pem(&pem)
                        .context("building mutual-TLS identity from client cert + key")?,
                )
            }
            (None, None) => None,
            _ => anyhow::bail!(
                "WSS_MUX_PEER_CLIENT_CERT and WSS_MUX_PEER_CLIENT_KEY must both be set for mutual TLS"
            ),
        };

        Ok(Self {
            timeout: cfg.relay_timeout,
            ca,
            identity,
        })
    }

    pub(crate) fn build_relay_client(&self) -> anyhow::Result<reqwest::Client> {
        self.builder().build().context("building relay HTTP client")
    }

    /// DNS overrides preserve the configured hostname for TLS verification.
    pub(crate) fn build_interest_client(
        &self,
        pin: Option<(&str, SocketAddr)>,
    ) -> anyhow::Result<reqwest::Client> {
        let mut builder = self
            .builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none());
        if let Some((host, addr)) = pin {
            builder = builder.resolve(host, addr);
        }
        builder
            .build()
            .context("building peer interest HTTPS client")
    }

    fn builder(&self) -> reqwest::ClientBuilder {
        let mut builder = reqwest::Client::builder().timeout(self.timeout);
        if let Some(ca) = &self.ca {
            builder = builder.add_root_certificate(ca.clone());
        }
        if let Some(identity) = &self.identity {
            builder = builder.identity(identity.clone());
        }
        builder
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_client_builds_with_defaults() {
        // Plain http:// peers: no TLS knobs, must build cleanly.
        build_relay_client(&PeerConfig::default()).expect("default client builds");
    }

    #[test]
    fn relay_client_errors_on_missing_ca_file() {
        let cfg = PeerConfig {
            ca_file: Some("/nonexistent/wss-mux-ca.pem".into()),
            ..PeerConfig::default()
        };
        assert!(build_relay_client(&cfg).is_err());
    }

    #[test]
    fn relay_client_errors_on_half_configured_mtls() {
        let cfg = PeerConfig {
            client_cert: Some("/some/cert.pem".into()),
            client_key: None,
            ..PeerConfig::default()
        };
        let err = build_relay_client(&cfg).expect_err("half mTLS must error");
        assert!(err.to_string().contains("must both be set"));
    }
}
