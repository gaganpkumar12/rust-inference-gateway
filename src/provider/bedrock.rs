use crate::attempt::{Attempt, Evidence, Outcome, Usage};
use aws_sdk_bedrockruntime::{
    config::retry::RetryConfig,
    operation::RequestId,
    types::{
        ContentBlock, ConversationRole, ConverseOutput, ConverseTokensRequest, CountTokensInput,
        InferenceConfiguration, Message,
    },
};

use super::{Prompt, bedrock_logs::InvocationLogs};

pub const NOVA_MICRO: &str = "amazon.nova-micro-v1:0";

#[derive(Clone)]
pub struct Client {
    client: aws_sdk_bedrockruntime::Client,
    logs: Option<InvocationLogs>,
    #[cfg(feature = "bedrock-drill")]
    drop_response: bool,
}

impl Client {
    pub fn new(config: &aws_config::SdkConfig, logs: Option<InvocationLogs>) -> Self {
        let config = aws_sdk_bedrockruntime::config::Builder::from(config)
            .retry_config(RetryConfig::standard().with_max_attempts(1))
            .build();
        Self {
            client: aws_sdk_bedrockruntime::Client::from_conf(config),
            logs,
            #[cfg(feature = "bedrock-drill")]
            drop_response: false,
        }
    }

    #[cfg(feature = "bedrock-drill")]
    pub fn drop_response_for_drill(mut self) -> Self {
        self.drop_response = true;
        self
    }

    pub async fn evidence(&self, attempt: &Attempt) -> anyhow::Result<Option<Evidence>> {
        match &self.logs {
            Some(logs) => logs.evidence(attempt).await,
            None => anyhow::bail!("Bedrock invocation evidence source is unavailable"),
        }
    }

    pub async fn count(&self, input: &Prompt) -> anyhow::Result<u32> {
        let output = self
            .client
            .count_tokens()
            .model_id(NOVA_MICRO)
            .input(CountTokensInput::Converse(
                ConverseTokensRequest::builder()
                    .messages(message(input.prompt.clone())?)
                    .build(),
            ))
            .send()
            .await?;
        Ok(output.input_tokens().try_into()?)
    }

    pub async fn invoke(&self, attempt: &Attempt, input: Prompt) -> anyhow::Result<Evidence> {
        let response = self
            .client
            .converse()
            .model_id(NOVA_MICRO)
            .messages(message(input.prompt)?)
            .inference_config(
                InferenceConfiguration::builder()
                    .max_tokens(input.max_tokens.try_into()?)
                    .build(),
            )
            .request_metadata("gateway_attempt", &attempt.id)
            .send()
            .await?;
        #[cfg(feature = "bedrock-drill")]
        if self.drop_response {
            let provider_id = response
                .request_id()
                .ok_or_else(|| anyhow::anyhow!("Bedrock response is missing its request ID"))?;
            tracing::info!(attempt_id = %attempt.id, provider_id, "sandbox dropped a completed Bedrock response");
            return std::future::pending().await;
        }
        let text = match response.output() {
            Some(ConverseOutput::Message(message)) => message
                .content()
                .iter()
                .map(|block| block.as_text().ok().map(String::as_str))
                .collect::<Option<Vec<_>>>()
                .map(|blocks| blocks.join("")),
            _ => None,
        };
        let unusual_content = response.output().is_some() && text.is_none();
        let outcome = response.usage().and_then(|usage| {
            Some(Outcome::Usage {
                usage: Usage {
                    input_tokens: usage.input_tokens().try_into().ok()?,
                    output_tokens: usage.output_tokens().try_into().ok()?,
                    cache_read_tokens: usage
                        .cache_read_input_tokens()
                        .unwrap_or(0)
                        .try_into()
                        .ok()?,
                    cache_write_tokens: usage
                        .cache_write_input_tokens()
                        .unwrap_or(0)
                        .try_into()
                        .ok()?,
                },
                result: text,
            })
        });
        Ok(Evidence {
            correlation: attempt.id.clone(),
            provider_id: response.request_id().map(str::to_owned),
            ended: true,
            contract_violation: unusual_content
                || (response.usage().is_some() && outcome.is_none()),
            outcome,
        })
    }
}

fn message(prompt: String) -> anyhow::Result<Message> {
    Ok(Message::builder()
        .role(ConversationRole::User)
        .content(ContentBlock::Text(prompt))
        .build()?)
}
