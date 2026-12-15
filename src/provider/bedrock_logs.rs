use super::bedrock::NOVA_MICRO;
use crate::attempt::{Attempt, Evidence, MAX_RESULT_BYTES, Outcome, Usage};
use anyhow::{Context, ensure};
use serde::Deserialize;
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::{sync::Mutex, time::Instant};

pub const STREAM: &str = "aws/bedrock/modelinvocations";
const MAX_PAGES: usize = 4;
const CLOCK_SKEW: u64 = 30;

#[derive(Clone)]
pub struct InvocationLogs {
    client: aws_sdk_cloudwatchlogs::Client,
    group: String,
    source: Source,
    next_read: Arc<Mutex<Instant>>,
}

#[derive(Clone)]
struct Source {
    account: String,
    region: String,
    role_prefix: String,
}

impl InvocationLogs {
    pub fn new(
        config: &aws_config::SdkConfig,
        group: String,
        role_arn: &str,
    ) -> anyhow::Result<Self> {
        let region = config.region().context("missing AWS Region")?.as_ref();
        ensure!(
            (1..=512).contains(&group.len())
                && group
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"./_#-".contains(&c)),
            "invalid Bedrock invocation log group"
        );
        Ok(Self {
            client: aws_sdk_cloudwatchlogs::Client::new(config),
            group,
            source: Source::new(region, role_arn)?,
            next_read: Arc::new(Mutex::new(Instant::now())),
        })
    }

    pub async fn evidence(&self, attempt: &Attempt) -> anyhow::Result<Option<Evidence>> {
        let Some(dispatch_at) = attempt.dispatch_at else {
            return Ok(None);
        };
        ensure!(
            uuid::Uuid::parse_str(&attempt.id).is_ok_and(|id| id.to_string() == attempt.id),
            "invalid attempt ID"
        );
        let filter = format!(
            r#"{{ $.requestMetadata.gateway_attempt = "{}" }}"#,
            attempt.id
        );
        let start = dispatch_at.saturating_sub(CLOCK_SKEW).saturating_mul(1_000);
        let mut next = None;
        let mut found = None;
        for _ in 0..MAX_PAGES {
            self.wait_for_read().await;
            let page = self
                .client
                .filter_log_events()
                .log_group_name(&self.group)
                .log_stream_names(STREAM)
                .filter_pattern(&filter)
                .start_time(i64::try_from(start)?)
                .limit(25)
                .set_next_token(next)
                .send()
                .await?;
            for event in page.events() {
                if event.log_stream_name() != Some(STREAM) {
                    continue;
                }
                let Some(message) = event.message() else {
                    continue;
                };
                let Some(evidence) = self.source.decode(
                    message,
                    &attempt.id,
                    dispatch_at,
                    crate::budget::store::now(),
                    attempt.provider_id.as_deref(),
                )?
                else {
                    continue;
                };
                ensure!(
                    found.as_ref().is_none_or(|old| old == &evidence),
                    "conflicting Bedrock terminal evidence"
                );
                found = Some(evidence);
            }
            next = page.next_token().map(str::to_owned);
            if next.is_none() {
                return Ok(found);
            }
        }
        anyhow::bail!("Bedrock evidence search exceeded the page limit")
    }

    async fn wait_for_read(&self) {
        let mut next = self.next_read.lock().await;
        tokio::time::sleep_until(*next).await;
        *next = Instant::now() + Duration::from_millis(350);
    }
}

impl Source {
    fn new(region: &str, role_arn: &str) -> anyhow::Result<Self> {
        let parts: Vec<_> = role_arn.splitn(6, ':').collect();
        let [
            "arn",
            partition @ ("aws" | "aws-us-gov" | "aws-cn"),
            "iam",
            "",
            account,
            resource,
        ] = parts.as_slice()
        else {
            anyhow::bail!("expected an IAM gateway role ARN")
        };
        let name = resource
            .strip_prefix("role/")
            .context("expected an IAM gateway role ARN")?;
        ensure!(
            account.len() == 12
                && account.bytes().all(|c| c.is_ascii_digit())
                && (1..=64).contains(&name.len())
                && name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_+=,.@-".contains(&c)),
            "expected a gateway role ARN without an IAM path"
        );
        Ok(Self {
            account: (*account).into(),
            region: region.into(),
            role_prefix: format!("arn:{partition}:sts::{account}:assumed-role/{name}/"),
        })
    }

    fn decode(
        &self,
        json: &str,
        attempt_id: &str,
        dispatch_at: u64,
        now: u64,
        known_provider_id: Option<&str>,
    ) -> anyhow::Result<Option<Evidence>> {
        let Ok(record) = serde_json::from_str::<Invocation>(json) else {
            return Ok(None);
        };
        if record.schema_type != "ModelInvocationLog"
            || record.schema_version != "1.0"
            || record.account_id != self.account
            || record.region != self.region
            || record.model_id != NOVA_MICRO
            || record.operation != "Converse"
            || record.request_metadata.gateway_attempt != attempt_id
            || record.error_code.is_some()
            || record.error_message.is_some()
            || !record
                .identity
                .arn
                .strip_prefix(&self.role_prefix)
                .is_some_and(|session| !session.is_empty() && !session.contains('/'))
            || !(1..=200).contains(&record.request_id.len())
            || !record
                .request_id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c))
        {
            return Ok(None);
        }
        let timestamp = OffsetDateTime::parse(&record.timestamp, &Rfc3339)
            .ok()
            .and_then(|stamp| u64::try_from(stamp.unix_timestamp()).ok());
        if timestamp.is_none_or(|stamp| {
            !(dispatch_at.saturating_sub(CLOCK_SKEW)..=now.saturating_add(CLOCK_SKEW))
                .contains(&stamp)
        }) {
            return Ok(None);
        }
        let usage = record.output.body.usage;
        if record.input.tokens != usage.input_tokens
            || record.output.tokens != usage.output_tokens
            || record.output.body.stop_reason.is_empty()
            || record.output.body.output.message.role != "assistant"
        {
            return Ok(None);
        }
        let blocks = record.output.body.output.message.content;
        if blocks.is_empty() {
            return Ok(None);
        }
        let text = blocks
            .iter()
            .map(|block| {
                let object = block.as_object()?;
                if object.len() != 1 {
                    return None;
                }
                object.get("text")?.as_str()
            })
            .collect::<Option<Vec<_>>>();
        let contract_violation = text.is_none();
        let result = text
            .map(|blocks| blocks.concat())
            .filter(|text| text.len() <= MAX_RESULT_BYTES);
        ensure!(
            known_provider_id.is_none_or(|known| known == record.request_id),
            "Bedrock provider request ID conflicts with ledger"
        );
        Ok(Some(Evidence {
            correlation: attempt_id.into(),
            provider_id: Some(record.request_id),
            ended: true,
            contract_violation,
            outcome: Some(Outcome::Usage {
                usage: Usage {
                    input_tokens: usage.input_tokens,
                    output_tokens: usage.output_tokens,
                    cache_read_tokens: usage.cache_read_input_tokens,
                    cache_write_tokens: usage.cache_write_input_tokens,
                },
                result,
            }),
        }))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Invocation {
    schema_type: String,
    schema_version: String,
    timestamp: String,
    account_id: String,
    region: String,
    request_id: String,
    operation: String,
    model_id: String,
    identity: Identity,
    request_metadata: Correlation,
    input: Input,
    output: Output,
    error_code: Option<Value>,
    error_message: Option<Value>,
}

#[derive(Deserialize)]
struct Identity {
    arn: String,
}

#[derive(Deserialize)]
struct Correlation {
    gateway_attempt: String,
}

#[derive(Deserialize)]
struct Input {
    #[serde(rename = "inputTokenCount")]
    tokens: u32,
}

#[derive(Deserialize)]
struct Output {
    #[serde(rename = "outputTokenCount")]
    tokens: u32,
    #[serde(rename = "outputBodyJson")]
    body: ConverseBody,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConverseBody {
    usage: TokenUsage,
    stop_reason: String,
    output: MessageOutput,
}

#[derive(Deserialize)]
struct MessageOutput {
    message: Message,
}

#[derive(Deserialize)]
struct Message {
    role: String,
    content: Vec<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TokenUsage {
    input_tokens: u32,
    output_tokens: u32,
    #[serde(default)]
    cache_read_input_tokens: u32,
    #[serde(default)]
    cache_write_input_tokens: u32,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        accounting::Period,
        attempt::{Cost, Phase},
        pricing::PriceCard,
    };
    use axum::{Json, Router, body::Bytes, http::HeaderMap, routing::post};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::net::TcpListener;

    const ROLE: &str = "arn:aws:iam::123456789012:role/test-gateway";
    const ATTEMPT: &str = "66edaaed-5129-42ee-b764-0920eaa789f6";

    fn fixture(at: u64) -> Value {
        json!({
            "schemaType": "ModelInvocationLog",
            "schemaVersion": "1.0",
            "timestamp": OffsetDateTime::from_unix_timestamp(at.try_into().unwrap()).unwrap().format(&Rfc3339).unwrap(),
            "accountId": "123456789012",
            "region": "us-east-1",
            "requestId": "aws-request-result-123",
            "operation": "Converse",
            "modelId": NOVA_MICRO,
            "identity": { "arn": "arn:aws:sts::123456789012:assumed-role/test-gateway/task123" },
            "requestMetadata": {"gateway_attempt": ATTEMPT},
            "input": {"inputTokenCount": 12, "inputBodyJson": {"should_not_be_used": true}},
            "output": {
                "outputTokenCount": 2,
                "outputBodyJson": {
                    "usage": {"inputTokens": 12, "outputTokens": 2, "totalTokens": 14},
                    "stopReason": "end_turn",
                    "output": {"message": {"role": "assistant", "content": [{"text": "Ready."}]}}
                }
            }
        })
    }

    #[test]
    fn only_complete_matching_invocations_can_settle() {
        let at = 1_800_000_000;
        let source = Source::new("us-east-1", ROLE).unwrap();
        let record = fixture(at);
        let decode = |record: &Value| {
            source
                .decode(&record.to_string(), ATTEMPT, at, at + 4, None)
                .unwrap()
        };

        let evidence = decode(&record).unwrap();
        assert!(evidence.ended);
        assert!(!evidence.contract_violation);
        assert_eq!(
            evidence.provider_id.as_deref(),
            Some("aws-request-result-123")
        );
        assert!(
            matches!(evidence.outcome, Some(Outcome::Usage { usage, result })
            if usage.input_tokens == 12 && usage.output_tokens == 2 && result.as_deref() == Some("Ready."))
        );

        for (path, substitute) in [
            ("/schemaVersion", json!("2.0")),
            ("/accountId", json!("999999999999")),
            ("/region", json!("us-west-2")),
            ("/modelId", json!("other-model")),
            ("/operation", json!("ConverseStream")),
            (
                "/identity/arn",
                json!("arn:aws:sts::123456789012:assumed-role/test-gateway-other/task123"),
            ),
            (
                "/requestMetadata/gateway_attempt",
                json!("different-attempt"),
            ),
            ("/timestamp", json!("2025-01-01T00:00:00Z")),
            ("/output/outputBodyJson/usage/inputTokens", json!(1)),
            ("/output/outputBodyJson/stopReason", json!("")),
            ("/output/outputBodyJson", Value::Null),
        ] {
            let mut wrong = record.clone();
            *wrong.pointer_mut(path).unwrap() = substitute;
            assert!(decode(&wrong).is_none(), "must reject {path}");
        }
        let mut error = record.clone();
        error["errorCode"] = json!("ModelTimeoutException");
        assert!(decode(&error).is_none());
        assert!(
            source
                .decode(&record.to_string(), ATTEMPT, at, at + 4, Some("other-id"))
                .is_err()
        );

        let mut cached = record;
        cached["output"]["outputBodyJson"]["usage"]["cacheReadInputTokens"] = json!(3);
        assert!(
            matches!(decode(&cached).unwrap().outcome, Some(Outcome::Usage { usage, .. })
            if usage.cache_read_tokens == 3)
        );
    }

    fn attempt(at: u64) -> Attempt {
        let card: PriceCard =
            serde_json::from_str(include_str!("../../fixtures/local-price.json")).unwrap();
        Attempt {
            id: ATTEMPT.into(),
            tenant: "a".into(),
            request: "request".into(),
            lane: 0,
            generation: 1,
            period: Period::at(at),
            quote: card.quote(at, 16, 8).unwrap(),
            phase: Phase::Ambiguous,
            cost: Cost::Held,
            slot_held: true,
            created: at,
            dispatch_at: Some(at),
            cost_observed_at: None,
            execution_ended_at: None,
            evidence_actor: None,
            due: Some(at),
            retry_after: at,
            sweeps: 0,
            provider: "bedrock".into(),
            provider_id: None,
            usage: None,
            retry_actor: None,
            adjustment: None,
            mismatch: false,
        }
    }

    #[tokio::test]
    async fn signed_lookup_follows_empty_pages_deduplicates_and_rejects_conflicts() {
        let at = crate::budget::store::now();
        let call_count = Arc::new(AtomicUsize::new(0));
        let calls = call_count.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let handler = move |headers: HeaderMap, body: Bytes| {
                let calls = calls.clone();
                async move {
                    let query: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(headers["content-type"], "application/x-amz-json-1.1");
                    assert!(
                        headers["authorization"]
                            .to_str()
                            .unwrap()
                            .contains("/logs/aws4_request")
                    );
                    assert_eq!(headers["x-amz-target"], "Logs_20140328.FilterLogEvents");
                    assert_eq!(query["logGroupName"], "/bedrock/sandbox/invocations");
                    assert_eq!(query["logStreamNames"], json!([STREAM]));
                    assert_eq!(
                        query["filterPattern"],
                        format!(r#"{{ $.requestMetadata.gateway_attempt = "{ATTEMPT}" }}"#)
                    );
                    assert_eq!(query["startTime"], (at - CLOCK_SKEW) * 1_000);

                    let event = |record: Value| json!({"logStreamName": STREAM, "message": record.to_string()});
                    let call = calls.fetch_add(1, Ordering::SeqCst);
                    Json(match call {
                        0 => {
                            assert!(query.get("nextToken").is_none());
                            json!({"events": [], "nextToken": "more"})
                        }
                        1 => {
                            assert_eq!(query["nextToken"], "more");
                            json!({"events": [event(fixture(at)), event(fixture(at))]})
                        }
                        2 => {
                            let mut conflicting = fixture(at);
                            conflicting["requestId"] = json!("other-bedrock-invocation");
                            json!({"events": [event(fixture(at)), event(conflicting)]})
                        }
                        _ => json!({"events": []}),
                    })
                }
            };
            axum::serve(listener, Router::new().route("/", post(handler)))
                .await
                .unwrap();
        });
        let config = aws_sdk_cloudwatchlogs::config::Builder::new()
            .behavior_version_latest()
            .region(aws_config::Region::new("us-east-1"))
            .endpoint_url(format!("http://{address}"))
            .credentials_provider(aws_sdk_cloudwatchlogs::config::Credentials::new(
                "test", "test", None, None, "mock",
            ))
            .build();
        let lookup = InvocationLogs {
            client: aws_sdk_cloudwatchlogs::Client::from_conf(config),
            group: "/bedrock/sandbox/invocations".into(),
            source: Source::new("us-east-1", ROLE).unwrap(),
            next_read: Arc::new(Mutex::new(Instant::now())),
        };
        let attempt = attempt(at);
        let evidence = lookup.evidence(&attempt).await.unwrap().unwrap();
        assert_eq!(
            evidence.provider_id.as_deref(),
            Some("aws-request-result-123")
        );
        assert!(
            lookup
                .evidence(&attempt)
                .await
                .unwrap_err()
                .to_string()
                .contains("conflicting")
        );
        assert!(lookup.evidence(&attempt).await.unwrap().is_none());
        assert_eq!(call_count.load(Ordering::SeqCst), 4);
        server.abort();
    }
}
