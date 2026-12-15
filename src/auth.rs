use axum::http::HeaderMap;
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, decode, decode_header,
    jwk::{AlgorithmParameters, JwkSet, KeyAlgorithm, PublicKeyUse},
};
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

#[derive(Clone, Debug, Deserialize)]
pub struct Identity {
    pub sub: String,
    pub tenant: String,
    pub scope: String,
}

impl Identity {
    pub fn has(&self, scope: &str) -> bool {
        self.scope
            .split_ascii_whitespace()
            .any(|value| value == scope)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("invalid credentials")]
    Invalid,
    #[error("tenant or scope denied")]
    Forbidden,
}

#[derive(Clone)]
pub struct Auth {
    validation: Validation,
    jwks: String,
    http: reqwest::Client,
    cache: Arc<Mutex<Cache>>,
}

#[derive(Default)]
struct Cache {
    keys: HashMap<String, DecodingKey>,
    refreshed: Option<Instant>,
    attempted: Option<Instant>,
}

impl Auth {
    pub fn new(issuer: &str, audience: &str, jwks: String, local: bool) -> anyhow::Result<Self> {
        let url = reqwest::Url::parse(&jwks)?;
        anyhow::ensure!(
            url.scheme() == "https" || (local && url.scheme() == "http"),
            "JWKS must be served over HTTPS"
        );
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[issuer]);
        validation.set_audience(&[audience]);
        validation.set_required_spec_claims(&["iss", "aud", "exp", "sub"]);
        validation.validate_nbf = true;
        validation.leeway = 0;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(2))
            .build()?;
        Ok(Self {
            validation,
            jwks,
            http,
            cache: Arc::default(),
        })
    }

    pub async fn authenticate(&self, headers: &HeaderMap) -> Result<Identity, AuthError> {
        let token = headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .filter(|value| value.len() <= 8192)
            .ok_or(AuthError::Invalid)?;
        let header = decode_header(token).map_err(|_| AuthError::Invalid)?;
        let kid = header
            .kid
            .filter(|kid| !kid.is_empty() && kid.len() <= 128)
            .ok_or(AuthError::Invalid)?;
        if header.alg != Algorithm::RS256 {
            return Err(AuthError::Invalid);
        }
        let key = self.key(&kid).await?;
        let claims = decode::<Identity>(token, &key, &self.validation)
            .map_err(|_| AuthError::Invalid)?
            .claims;
        if !valid_tenant(&claims.tenant) || claims.sub.is_empty() || claims.sub.len() > 128 {
            return Err(AuthError::Forbidden);
        }
        Ok(claims)
    }

    async fn key(&self, kid: &str) -> Result<DecodingKey, AuthError> {
        let mut cache = self.cache.lock().await;
        let fresh = cache
            .refreshed
            .is_some_and(|t| t.elapsed() < Duration::from_secs(60));
        if fresh && let Some(key) = cache.keys.get(kid) {
            return Ok(key.clone());
        }
        if cache
            .attempted
            .is_some_and(|t| t.elapsed() < Duration::from_millis(250))
        {
            return Err(AuthError::Invalid);
        }
        cache.attempted = Some(Instant::now());
        let updated = self.fetch().await.map_err(|_| AuthError::Invalid)?;
        cache.keys = updated;
        cache.refreshed = Some(Instant::now());
        cache.keys.get(kid).cloned().ok_or(AuthError::Invalid)
    }

    async fn fetch(&self) -> anyhow::Result<HashMap<String, DecodingKey>> {
        let mut response = self.http.get(&self.jwks).send().await?.error_for_status()?;
        let mut buffer = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            anyhow::ensure!(buffer.len() + chunk.len() <= 65_536, "JWKS too large");
            buffer.extend_from_slice(&chunk);
        }
        let jwks: JwkSet = serde_json::from_slice(&buffer)?;
        let mut keys = HashMap::new();
        for jwk in jwks.keys {
            let (Some(kid), AlgorithmParameters::RSA(rsa)) = (&jwk.common.key_id, &jwk.algorithm)
            else {
                continue;
            };
            if jwk
                .common
                .key_algorithm
                .as_ref()
                .is_some_and(|a| *a != KeyAlgorithm::RS256)
                || jwk
                    .common
                    .public_key_use
                    .as_ref()
                    .is_some_and(|u| *u != PublicKeyUse::Signature)
                || jwk
                    .common
                    .key_operations
                    .as_ref()
                    .is_some_and(|ops| !ops.contains(&jsonwebtoken::jwk::KeyOperations::Verify))
                || rsa.n.len() < 342
                || rsa.n.len() > 1366
            {
                continue;
            }
            let key = DecodingKey::from_jwk(&jwk)?;
            anyhow::ensure!(
                keys.insert(kid.clone(), key).is_none(),
                "duplicate JWKS key ID"
            );
        }
        anyhow::ensure!(!keys.is_empty(), "no usable signing key");
        Ok(keys)
    }
}

pub fn valid_tenant(tenant: &str) -> bool {
    !tenant.is_empty()
        && tenant.len() <= 48
        && tenant
            .bytes()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == b'_' || ch == b'-')
}
