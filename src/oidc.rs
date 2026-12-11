//! OIDC JWKS fetch + discovery.
//!
//! Resolves the JWKS endpoint — the explicit `WSS_MUX_OIDC_JWKS_URL`
//! override, else OIDC discovery from
//! `<issuer>/.well-known/openid-configuration` — then fetches and
//! parses the [`JwkSet`]. Token validation against the set lives in
//! [`crate::auth`] (`OidcVerifier`). JSON is parsed with `serde_json`
//! over raw bytes so no `reqwest` `json` feature is needed.

use std::time::Duration;

use anyhow::{ensure, Context};
use jsonwebtoken::jwk::{AlgorithmParameters, Jwk, JwkSet, RSAKeyParameters};
use jsonwebtoken::DecodingKey;
use serde::Deserialize;
use serde_json::Value;

use crate::auth::jwk_alg;
use crate::config::OidcConfig;

const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Build the HTTP client for OIDC discovery and JWKS refresh.
/// It limits connection establishment to 5 seconds and the full request to 10 seconds.
pub fn jwks_client() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(REQUEST_TIMEOUT)
        .build()
}

/// Async HTTP GET for OIDC discovery and JWKS fetching. Tests can inject a fake
/// to exercise parsing without network access.
///
/// Custom transports manage request deadlines and any runtime requirements.
/// They can enforce the 1 MiB limit during reads to bound memory use.
pub trait HttpGet {
    fn get_bytes(
        &self,
        url: String,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<u8>>> + Send;
}

impl HttpGet for reqwest::Client {
    fn get_bytes(
        &self,
        url: String,
    ) -> impl std::future::Future<Output = anyhow::Result<Vec<u8>>> + Send {
        let client = self.clone();
        async move {
            tokio::time::timeout(REQUEST_TIMEOUT, async {
                let mut resp = client.get(&url).send().await?.error_for_status()?;
                ensure!(
                    resp.content_length().unwrap_or(0) <= MAX_RESPONSE_BYTES as u64,
                    "OIDC response exceeds 1 MiB"
                );
                let mut body = Vec::new();
                while let Some(chunk) = resp.chunk().await? {
                    ensure!(
                        chunk.len() <= MAX_RESPONSE_BYTES - body.len(),
                        "OIDC response exceeds 1 MiB"
                    );
                    body.extend_from_slice(&chunk);
                }
                Ok(body)
            })
            .await
            .context("OIDC request timed out")?
        }
    }
}

async fn get_bounded(http: &impl HttpGet, url: String) -> anyhow::Result<Vec<u8>> {
    let body = http.get_bytes(url).await?;
    ensure!(
        body.len() <= MAX_RESPONSE_BYTES,
        "OIDC response exceeds 1 MiB"
    );
    Ok(body)
}

#[derive(Deserialize)]
struct Discovery {
    jwks_uri: String,
}

#[derive(Deserialize)]
struct RawJwkSet {
    keys: Vec<Value>,
}

/// The JWKS endpoint: the explicit `WSS_MUX_OIDC_JWKS_URL` override if
/// set, else discovered from `<discovery_url|issuer>`'s well-known
/// document.
///
/// `discovery_url` decouples the *reach* of OIDC discovery from the
/// *iss* claim — the BACKCHANNEL_DYNAMIC pattern: tokens carry the
/// public issuer (which `set_issuer` pins in auth) while discovery
/// targets an in-cluster endpoint that hands back jwks_uri pointing
/// at the same in-cluster host.
///
/// Discovery accepts response bodies up to 1 MiB. With `reqwest::Client`,
/// the deadline is 10 seconds including body reads. Use [`jwks_client`]
/// for a 5-second connect timeout.
pub async fn resolve_jwks_url(http: &impl HttpGet, cfg: &OidcConfig) -> anyhow::Result<String> {
    if let Some(url) = &cfg.jwks_url {
        return Ok(url.clone());
    }
    let base = cfg.discovery_url.as_deref().unwrap_or(&cfg.issuer);
    let discovery_url = format!(
        "{}/.well-known/openid-configuration",
        base.trim_end_matches('/')
    );
    let body = get_bounded(http, discovery_url).await?;
    let disc: Discovery = serde_json::from_slice(&body)
        .map_err(|e| anyhow::anyhow!("OIDC discovery document parse failed: {e}"))?;
    Ok(disc.jwks_uri)
}

/// Resolve the JWKS endpoint and fetch + parse the key set.
///
/// Each response body is limited to 1 MiB. With `reqwest::Client`, each
/// request has a 10-second deadline including body reads. Use [`jwks_client`]
/// for a 5-second connect timeout.
pub async fn fetch_jwks(http: &impl HttpGet, cfg: &OidcConfig) -> anyhow::Result<JwkSet> {
    let url = resolve_jwks_url(http, cfg).await?;
    let body = get_bounded(http, url).await?;
    let set: RawJwkSet =
        serde_json::from_slice(&body).map_err(|e| anyhow::anyhow!("JWKS parse failed: {e}"))?;
    let had_keys = !set.keys.is_empty();
    let mut keys = Vec::new();
    for raw in set.keys {
        let kid = raw.get("kid").and_then(Value::as_str);
        match Jwk::deserialize(&raw) {
            Ok(key)
                if key.common.key_id.is_some()
                    && jwk_alg(&key).is_some()
                    && has_usable_key_material(&key) =>
            {
                keys.push(key);
            }
            _ => tracing::warn!(?kid, "skipping unusable OIDC signing key"),
        }
    }
    ensure!(!had_keys || !keys.is_empty(), "JWKS has no usable keys");
    Ok(JwkSet { keys })
}

fn has_usable_key_material(key: &Jwk) -> bool {
    if DecodingKey::from_jwk(key).is_err() {
        return false;
    }
    match &key.algorithm {
        AlgorithmParameters::RSA(params) => rsa_components_are_usable(params),
        _ => true,
    }
}

fn rsa_components_are_usable(params: &RSAKeyParameters) -> bool {
    // from_jwk checks the unpadded base64url encoding. Check the RSA public
    // component constraints that ring would otherwise check during verification.
    let modulus = params.n.as_bytes();
    let exponent = params.e.as_bytes();
    let modulus_bits_with_padding = modulus.len() * 6;
    if !(256..=1024).contains(&(modulus_bits_with_padding / 8))
        || !(2..=7).contains(&exponent.len())
    {
        return false;
    }

    let first_byte =
        |digits: &[u8]| (base64url_digit(digits[0]) << 2) | (base64url_digit(digits[1]) >> 4);
    let modulus_low_bits = base64url_digit(modulus[modulus.len() - 1]);
    let modulus_is_odd = (modulus_low_bits >> (modulus_bits_with_padding % 8)) & 1 == 1;
    let exponent_value = exponent.iter().fold(0u64, |value, &digit| {
        (value << 6) | u64::from(base64url_digit(digit))
    }) >> (exponent.len() * 6 % 8);

    first_byte(modulus) != 0
        && modulus_is_odd
        && first_byte(exponent) != 0
        && (3..(1u64 << 33)).contains(&exponent_value)
        && exponent_value & 1 == 1
}

fn base64url_digit(digit: u8) -> u8 {
    match digit {
        b'A'..=b'Z' => digit - b'A',
        b'a'..=b'z' => digit - b'a' + 26,
        b'0'..=b'9' => digit - b'0' + 52,
        b'-' => 62,
        b'_' => 63,
        _ => unreachable!("base64url was validated by DecodingKey::from_jwk"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::time::Duration;

    fn cfg(issuer: &str, jwks_url: Option<&str>) -> OidcConfig {
        cfg_with_discovery(issuer, None, jwks_url)
    }

    fn cfg_with_discovery(
        issuer: &str,
        discovery_url: Option<&str>,
        jwks_url: Option<&str>,
    ) -> OidcConfig {
        OidcConfig {
            issuer: issuer.into(),
            audience: "wss-mux".into(),
            discovery_url: discovery_url.map(str::to_string),
            jwks_url: jwks_url.map(str::to_string),
            groups_claim: "groups".into(),
            principal_prefix: String::new(),
            jwks_refresh: Duration::from_secs(300),
        }
    }

    // Canned responses keyed by URL.
    struct Fake(HashMap<String, Vec<u8>>);
    impl HttpGet for Fake {
        fn get_bytes(
            &self,
            url: String,
        ) -> impl std::future::Future<Output = anyhow::Result<Vec<u8>>> + Send {
            let r = self
                .0
                .get(&url)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("no canned response for {url}"));
            async move { r }
        }
    }

    const JWKS: &str = r#"{"keys":[{"kty":"oct","kid":"k1","alg":"HS256","k":"c2VjcmV0"}]}"#;

    #[tokio::test]
    async fn custom_transport_obeys_discovery_and_jwks_response_limit() {
        let issuer = "https://idp.example";
        let discovery = format!("{issuer}/.well-known/openid-configuration");
        let keys = format!("{issuer}/keys");
        let config = cfg(issuer, None);

        for size in [MAX_RESPONSE_BYTES, MAX_RESPONSE_BYTES + 1] {
            let mut discovery_body = format!(r#"{{"jwks_uri":"{keys}"}}"#).into_bytes();
            discovery_body.resize(size, b' ');
            let mut keys_body = JWKS.as_bytes().to_vec();
            keys_body.resize(size, b' ');
            let http = Fake(HashMap::from([
                (discovery.clone(), discovery_body),
                (keys.clone(), keys_body),
            ]));
            let endpoint = resolve_jwks_url(&http, &config).await;
            let set = fetch_jwks(&http, &cfg(issuer, Some(&keys))).await;

            if size == MAX_RESPONSE_BYTES {
                assert_eq!(endpoint.unwrap(), keys);
                assert!(set.unwrap().find("k1").is_some());
            } else {
                assert!(endpoint.unwrap_err().to_string().contains("exceeds 1 MiB"));
                assert!(set.unwrap_err().to_string().contains("exceeds 1 MiB"));
            }
        }
    }

    #[test]
    fn custom_transport_can_discover_and_fetch_without_tokio() {
        use futures_util::FutureExt;

        let issuer = "https://idp.example";
        let keys = format!("{issuer}/keys");
        let http = Fake(HashMap::from([
            (
                format!("{issuer}/.well-known/openid-configuration"),
                format!(r#"{{"jwks_uri":"{keys}"}}"#).into_bytes(),
            ),
            (keys, JWKS.as_bytes().to_vec()),
        ]));
        let config = cfg(issuer, None);
        let set = fetch_jwks(&http, &config).now_or_never().unwrap().unwrap();
        assert!(set.find("k1").is_some());
    }

    #[tokio::test]
    async fn mixed_jwks_keeps_only_usable_keys() {
        let body = br#"{"keys":[
            {"kty":"OKP","kid":"unsupported","crv":"X25519","x":"AA"},
            {"kty":"oct","kid":"bad-material","alg":"HS256","k":"!"},
            {"kty":"oct","kid":"wrong-algorithm","alg":"RS256","k":"c2VjcmV0"},
            {"kty":"oct","alg":"HS256","k":"c2VjcmV0"},
            {"kty":"oct","kid":"k1","alg":"HS256","k":"c2VjcmV0"}
        ]}"#;
        let url = "https://idp.example/keys";
        let http = Fake(HashMap::from([(url.to_string(), body.to_vec())]));
        let set = fetch_jwks(&http, &cfg("https://idp.example", Some(url)))
            .await
            .unwrap();
        assert_eq!(set.keys.len(), 1);
        assert!(set.find("k1").is_some());
    }

    #[tokio::test]
    async fn jwks_skips_rsa_keys_with_invalid_public_components() {
        use serde_json::json;

        const MODULUS: &str = concat!(
            "qBnm7klTnX9plSMabaUhwF5cRSEU8YVl_cBAHNeah6E2a2qrhIAhuscQQbVm70rv",
            "3PI15hMYoBhMna81Wcz56JEwiH9ejl1cMTQ9ldU9FpzvSZ2ijmsRVRhIsc7lyskJ",
            "klH7ijNkZjAklYfHHSyXI_wj5B9o_yh6MueF3iH7eO4sY_EYHcRhijAxku3YWqT",
            "Xt4psa82cKADWf6xLeHesul-7UqoEQ8ocUdDZduSoSNE6eRJWwRTmvYuiV8Df7N",
            "kHXbTGVT7kHgHlkgWm9Yeb_8Z5tjTnncgJzmZF6Dh3GBmc_KiVafUIes_wWK0tO",
            "GG8050lVL-prASqrHs8WMMoXQ",
        );
        let truncated = &MODULUS[..340];
        let even = format!("{}A", &MODULUS[..MODULUS.len() - 1]);
        let leading_zero = format!("AA{}", &MODULUS[2..]);
        let keys: Vec<_> = [
            ("valid", MODULUS, "AQAB"),
            ("truncated", truncated, "AQAB"),
            ("even-modulus", &even, "AQAB"),
            ("leading-zero", &leading_zero, "AQAB"),
            ("empty-exponent", MODULUS, ""),
            ("even-exponent", MODULUS, "BA"),
        ]
        .into_iter()
        .map(|(kid, n, e)| json!({"kty": "RSA", "kid": kid, "alg": "RS256", "n": n, "e": e}))
        .collect();
        let body = serde_json::to_vec(&json!({ "keys": keys })).unwrap();
        let url = "https://idp.example/keys";
        let http = Fake(HashMap::from([(url.to_string(), body)]));
        let set = fetch_jwks(&http, &cfg("https://idp.example", Some(url)))
            .await
            .unwrap();
        assert_eq!(set.keys.len(), 1);
        assert!(set.find("valid").is_some());
    }

    #[tokio::test]
    async fn jwks_accepts_es384_when_p384_key_omits_algorithm() {
        use crate::auth::OidcVerifier;
        use jsonwebtoken::{encode, get_current_timestamp, Algorithm, EncodingKey, Header};
        use serde_json::json;

        const PRIVATE_KEY: &[u8] = b"-----BEGIN PRIVATE KEY-----\n\
            MIG2AgEAMBAGByqGSM49AgEGBSuBBAAiBIGeMIGbAgEBBDCIT3CvLhZRyJ3rtAC5\n\
            qHlOJrSuZiiQPQoACbkS02lPfj336JLMXRcFpxofn2Jfb3GhZANiAATYcEjqUtW7\n\
            Lha6gBcOwiRFU+c2fjYph/jitwyC2nIrosffzpOLCNbO4trIyhYAnURk7nAEbRz2\n\
            7+xEjA8+F3jKNDgZt6VF0yLurR7E313nHhq0XzFdyGEBQJMdSwcAHdo=\n\
            -----END PRIVATE KEY-----\n";
        let body = br#"{"keys":[{
            "kty":"EC", "crv":"P-384", "kid":"p384",
            "x":"2HBI6lLVuy4WuoAXDsIkRVPnNn42KYf44rcMgtpyK6LH386TiwjWzuLayMoWAJ1E",
            "y":"ZO5wBG0c9u_sRIwPPhd4yjQ4GbelRdMi7q0exN9d5x4atF8xXchhAUCTHUsHAB3a"
        }]}"#;
        let url = "https://idp.example/keys";
        let config = cfg("https://idp.example", Some(url));
        let http = Fake(HashMap::from([(url.to_string(), body.to_vec())]));
        let set = fetch_jwks(&http, &config).await.unwrap();
        let mut header = Header::new(Algorithm::ES384);
        header.kid = Some("p384".into());
        let token = encode(
            &header,
            &json!({
                "iss": config.issuer,
                "aud": config.audience,
                "sub": "alice",
                "exp": get_current_timestamp() + 300,
            }),
            &EncodingKey::from_ec_pem(PRIVATE_KEY).unwrap(),
        )
        .unwrap();
        let claims = OidcVerifier::from_config(&config)
            .validate(&token, &set)
            .unwrap();
        assert_eq!(claims.sub, "alice");
    }

    #[tokio::test]
    async fn jwks_respects_issuer_key_use_and_operations() {
        let body = br#"{"keys":[
            {"kty":"oct","kid":"unrestricted","k":"c2VjcmV0"},
            {"kty":"oct","kid":"signature-use","k":"c2VjcmV0","use":"sig"},
            {"kty":"oct","kid":"verify-operation","k":"c2VjcmV0","key_ops":["verify"]},
            {"kty":"oct","kid":"both-allow","k":"c2VjcmV0","use":"sig","key_ops":["sign","verify"]},
            {"kty":"oct","kid":"encryption","k":"c2VjcmV0","use":"enc"},
            {"kty":"oct","kid":"unknown-use","k":"c2VjcmV0","use":"other"},
            {"kty":"oct","kid":"sign-only","k":"c2VjcmV0","key_ops":["sign"]},
            {"kty":"oct","kid":"no-operations","k":"c2VjcmV0","key_ops":[]},
            {"kty":"oct","kid":"no-verify","k":"c2VjcmV0","use":"sig","key_ops":["sign"]},
            {"kty":"oct","kid":"conflicting-use","k":"c2VjcmV0","use":"enc","key_ops":["verify"]}
        ]}"#;
        let url = "https://idp.example/keys";
        let http = Fake(HashMap::from([(url.to_string(), body.to_vec())]));
        let set = fetch_jwks(&http, &cfg("https://idp.example", Some(url)))
            .await
            .unwrap();
        let kids: Vec<_> = set
            .keys
            .iter()
            .map(|key| key.common.key_id.as_deref().unwrap())
            .collect();
        assert_eq!(
            kids,
            [
                "unrestricted",
                "signature-use",
                "verify-operation",
                "both-allow"
            ]
        );
    }

    #[tokio::test]
    async fn jwks_fetch_bounds_body_read_with_an_ordinary_client() {
        use axum::body::Body;
        use axum::{routing::get, Router};
        use futures_util::{stream, StreamExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/jwks", listener.local_addr().unwrap());
        let app = Router::new().route(
            "/jwks",
            get(|| async {
                Body::from_stream(
                    stream::iter([Ok::<_, std::io::Error>("{")]).chain(stream::pending()),
                )
            }),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let http = reqwest::Client::new();
        let config = cfg("https://idp.example", Some(&url));
        let error = tokio::time::timeout(Duration::from_secs(15), fetch_jwks(&http, &config))
            .await
            .expect("JWKS fetch should end within its own deadline")
            .unwrap_err();
        assert!(error.is::<tokio::time::error::Elapsed>(), "{error:#}");
    }

    #[tokio::test]
    async fn empty_jwks_can_clear_the_cache() {
        let url = "https://idp.example/keys";
        let http = Fake(HashMap::from([(
            url.to_string(),
            br#"{"keys":[]}"#.to_vec(),
        )]));
        let set = fetch_jwks(&http, &cfg("https://idp.example", Some(url)))
            .await
            .unwrap();
        assert!(set.keys.is_empty());
    }

    #[tokio::test]
    async fn explicit_jwks_url_skips_discovery() {
        let f = Fake(HashMap::from([(
            "https://idp.example/keys".to_string(),
            JWKS.as_bytes().to_vec(),
        )]));
        let c = cfg("https://idp.example", Some("https://idp.example/keys"));
        assert_eq!(
            resolve_jwks_url(&f, &c).await.unwrap(),
            "https://idp.example/keys"
        );
        let set = fetch_jwks(&f, &c).await.unwrap();
        assert_eq!(set.keys.len(), 1);
    }

    #[tokio::test]
    async fn discovery_resolves_jwks_uri_then_fetches() {
        let disc = r#"{"issuer":"https://idp.example","jwks_uri":"https://idp.example/jwks.json"}"#;
        let f = Fake(HashMap::from([
            (
                "https://idp.example/.well-known/openid-configuration".to_string(),
                disc.as_bytes().to_vec(),
            ),
            (
                "https://idp.example/jwks.json".to_string(),
                JWKS.as_bytes().to_vec(),
            ),
        ]));
        let c = cfg("https://idp.example/", None); // trailing slash trimmed
        assert_eq!(
            resolve_jwks_url(&f, &c).await.unwrap(),
            "https://idp.example/jwks.json"
        );
        assert_eq!(fetch_jwks(&f, &c).await.unwrap().keys.len(), 1);
    }

    #[tokio::test]
    async fn discovery_url_base_overrides_issuer() {
        // The Keycloak BACKCHANNEL_DYNAMIC pattern: tokens carry a
        // public issuer (`https://auth.example.com/realms/x`) while
        // discovery is reached via an in-cluster name
        // (`http://keycloak:8080/realms/x`). resolve_jwks_url must
        // fetch discovery from the in-cluster URL, not the public
        // one. The discovery document then dictates the JWKS URL.
        let disc = r#"{"issuer":"https://auth.example.com/realms/x","jwks_uri":"http://keycloak:8080/realms/x/protocol/openid-connect/certs"}"#;
        let f = Fake(HashMap::from([
            (
                "http://keycloak:8080/realms/x/.well-known/openid-configuration".to_string(),
                disc.as_bytes().to_vec(),
            ),
            (
                "http://keycloak:8080/realms/x/protocol/openid-connect/certs".to_string(),
                JWKS.as_bytes().to_vec(),
            ),
        ]));
        let c = cfg_with_discovery(
            "https://auth.example.com/realms/x",
            Some("http://keycloak:8080/realms/x"),
            None,
        );
        assert_eq!(
            resolve_jwks_url(&f, &c).await.unwrap(),
            "http://keycloak:8080/realms/x/protocol/openid-connect/certs"
        );
        assert_eq!(fetch_jwks(&f, &c).await.unwrap().keys.len(), 1);
    }

    #[tokio::test]
    async fn jwks_url_still_short_circuits_discovery_url() {
        // Explicit `jwks_url` overrides everything — discovery is
        // never reached, so the discovery_url field is irrelevant.
        let f = Fake(HashMap::from([(
            "https://idp.example/keys".to_string(),
            JWKS.as_bytes().to_vec(),
        )]));
        let c = cfg_with_discovery(
            "https://idp.example",
            Some("http://internal-but-unused"),
            Some("https://idp.example/keys"),
        );
        assert_eq!(
            resolve_jwks_url(&f, &c).await.unwrap(),
            "https://idp.example/keys"
        );
    }

    #[tokio::test]
    async fn fetch_failure_propagates() {
        let f = Fake(HashMap::new());
        let c = cfg("https://idp.example", Some("https://idp.example/keys"));
        assert!(fetch_jwks(&f, &c).await.is_err());
    }
}
