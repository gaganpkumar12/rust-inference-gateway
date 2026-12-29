use super::Prompt;
use crate::{
    attempt::{Attempt, Evidence, Outcome, Usage},
    budget::dynamo::digest,
};
use anyhow::Context;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::io::AsyncWriteExt;
use uuid::Uuid;

pub fn count(prompt: &str) -> u32 {
    u32::try_from(prompt.len().div_ceil(4)).unwrap_or(u32::MAX)
}

#[derive(Clone)]
pub struct Client {
    base: String,
    token: String,
    http: reqwest::Client,
}

impl Client {
    pub fn new(base: String, token: String) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(2))
            .build()?;
        Ok(Self {
            base: base.trim_end_matches('/').into(),
            token,
            http,
        })
    }

    pub async fn invoke(&self, attempt: &Attempt, input: Prompt) -> anyhow::Result<Evidence> {
        Ok(self
            .http
            .post(format!("{}/invoke", self.base))
            .bearer_auth(&self.token)
            .json(&Invocation {
                tenant: attempt.tenant.clone(),
                attempt_id: attempt.id.clone(),
                input,
            })
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    pub async fn evidence(&self, attempt: &str) -> anyhow::Result<Option<Evidence>> {
        let response = self
            .http
            .get(format!("{}/evidence/{attempt}", self.base))
            .bearer_auth(&self.token)
            .timeout(Duration::from_secs(2))
            .send()
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Ok(Some(response.error_for_status()?.json().await?))
    }
}

#[derive(Clone)]
pub struct Stub {
    pub journal: PathBuf,
    pub token: String,
    pub scripted: bool,
    pub delay: Duration,
    pub tenant_a: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Invocation {
    tenant: String,
    attempt_id: String,
    input: Prompt,
}

pub fn routes(stub: Stub) -> Router {
    Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route("/invoke", post(invoke))
        .route("/evidence/{id}", get(evidence))
        .layer(DefaultBodyLimit::max(24 * 1024))
        .with_state(Arc::new(stub))
}

fn authorized(headers: &HeaderMap, token: &str) -> bool {
    headers
        .get("authorization")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .is_some_and(|s| bool::from(s.as_bytes().ct_eq(token.as_bytes())))
}

async fn invoke(
    State(stub): State<Arc<Stub>>,
    headers: HeaderMap,
    Json(call): Json<Invocation>,
) -> Response {
    if !authorized(&headers, &stub.token) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if Uuid::parse_str(&call.attempt_id).is_err() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if let Err(error) = receipt(&stub, &call.attempt_id).await {
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            let marker =
                stub.journal
                    .join(format!("{}.duplicate.{}", call.attempt_id, Uuid::new_v4()));
            if tokio::fs::write(marker, call.attempt_id.as_bytes())
                .await
                .is_err()
            {
                tracing::error!(attempt_id = %call.attempt_id, "duplicate invocation receipt could not be persisted");
            }
        }
        tracing::warn!(attempt_id = %call.attempt_id, %error, "stub invocation rejected");
        return StatusCode::CONFLICT.into_response();
    }
    tracing::debug!(attempt_id = %call.attempt_id, "stub physical invocation");
    let work = tokio::spawn(execute(stub, call));
    match work.await {
        Ok(Ok(evidence)) => Json(evidence).into_response(),
        _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn receipt(stub: &Stub, id: &str) -> std::io::Result<()> {
    let mut file = tokio::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(stub.journal.join(format!("{id}.sent")))
        .await?;
    file.write_all(id.as_bytes()).await?;
    file.sync_all().await?;
    Ok(())
}

// Only scripted sandbox calls can set an artificial delay. The load driver
// cycles prefixes by offered ordinal so rejected offers cannot shift the trace.
fn scripted_latency(mode: &str) -> Option<Duration> {
    let ms = mode.strip_prefix("delay-")?.parse::<u64>().ok()?;
    (1..=8000).contains(&ms).then(|| Duration::from_millis(ms))
}

async fn execute(stub: Arc<Stub>, call: Invocation) -> anyhow::Result<Evidence> {
    let mode = if stub.scripted {
        call.input
            .prompt
            .split_once(' ')
            .map(|(prefix, _)| prefix)
            .unwrap_or(&call.input.prompt)
    } else {
        ""
    };
    let scripted = scripted_latency(mode);
    let delay = match mode {
        "late" | "billed-timeout" | "ended-only" | "cost-only" => Duration::from_millis(2500),
        "noisy" if call.tenant == stub.tenant_a => Duration::from_millis(500),
        "throttle" if call.tenant == stub.tenant_a => Duration::from_millis(50),
        _ => scripted.unwrap_or(stub.delay),
    };
    let start = std::time::Instant::now();
    tokio::time::sleep(delay).await;
    if scripted.is_some() {
        let timing = serde_json::json!({
            "tenant": call.tenant,
            "requested_ms": delay.as_millis(),
            "elapsed_us": start.elapsed().as_micros(),
        });
        tokio::fs::write(
            stub.journal.join(format!("{}.latency", call.attempt_id)),
            serde_json::to_vec(&timing)?,
        )
        .await?;
    }
    if mode == "unresolved" {
        anyhow::bail!("no terminal evidence");
    }
    let result = format!("stub-{}", &digest(&[&call.input.prompt])[..12]);
    let output_tokens = call.input.max_tokens.min(12);
    let usage = Usage {
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        input_tokens: count(&call.input.prompt),
        output_tokens: if mode == "breach" {
            call.input.max_tokens.saturating_add(1)
        } else {
            output_tokens
        },
    };
    let outcome = match mode {
        "reject" | "throttle" => Some(Outcome::ProvenZero),
        "ended-only" => None,
        _ => Some(Outcome::Usage {
            usage,
            result: (!matches!(mode, "billed-timeout" | "cost-only")).then_some(result),
        }),
    };
    let evidence = Evidence {
        correlation: call.attempt_id.clone(),
        provider_id: Some(format!("stub-{}", call.attempt_id)),
        ended: mode != "cost-only",
        contract_violation: false,
        outcome,
    };
    let scratch = stub.journal.join(format!("{}.tmp", call.attempt_id));
    let mut file = tokio::fs::File::create(&scratch).await?;
    file.write_all(&serde_json::to_vec(&evidence)?).await?;
    file.sync_all().await?;
    tokio::fs::rename(
        scratch,
        stub.journal.join(format!("{}.json", call.attempt_id)),
    )
    .await?;
    Ok(evidence)
}

async fn evidence(
    State(stub): State<Arc<Stub>>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if !authorized(&headers, &stub.token) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if Uuid::parse_str(&id).is_err() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let path = stub.journal.join(format!("{id}.json"));
    match tokio::fs::read(path).await {
        Ok(bytes) => {
            match serde_json::from_slice::<Evidence>(&bytes).context("invalid stub evidence") {
                Ok(evidence) => Json(evidence).into_response(),
                Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            StatusCode::NOT_FOUND.into_response()
        }
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delay_is_bounded_and_other_fault_modes_are_unchanged() {
        assert_eq!(
            scripted_latency("delay-40"),
            Some(Duration::from_millis(40))
        );
        assert_eq!(scripted_latency("delay-8000"), Some(Duration::from_secs(8)));
        for mode in [
            "",
            "late",
            "noisy",
            "delay-0",
            "delay-8001",
            "delay--10",
            "delay-x",
        ] {
            assert_eq!(scripted_latency(mode), None);
        }
    }
}
