#[cfg(feature = "live-bedrock")]
pub mod bedrock;
#[cfg(feature = "live-bedrock")]
pub mod bedrock_logs;
pub mod stub;

use crate::attempt::{Attempt, Evidence};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Prompt {
    pub prompt: String,
    pub max_tokens: u32,
}

#[derive(Clone)]
pub enum Provider {
    Stub(stub::Client),
    #[cfg(feature = "live-bedrock")]
    Bedrock(bedrock::Client),
}

impl Provider {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Stub(_) => "stub",
            #[cfg(feature = "live-bedrock")]
            Self::Bedrock(_) => "bedrock",
        }
    }

    pub async fn count(&self, input: &Prompt) -> anyhow::Result<u32> {
        match self {
            Self::Stub(_) => Ok(stub::count(&input.prompt)),
            #[cfg(feature = "live-bedrock")]
            Self::Bedrock(client) => client.count(input).await,
        }
    }

    pub async fn invoke(&self, attempt: &Attempt, input: Prompt) -> anyhow::Result<Evidence> {
        match self {
            Self::Stub(client) => client.invoke(attempt, input).await,
            #[cfg(feature = "live-bedrock")]
            Self::Bedrock(client) => client.invoke(attempt, input).await,
        }
    }

    pub async fn evidence(&self, attempt: &Attempt) -> anyhow::Result<Option<Evidence>> {
        match self {
            Self::Stub(client) => client.evidence(&attempt.id).await,
            #[cfg(feature = "live-bedrock")]
            Self::Bedrock(client) => client.evidence(attempt).await,
        }
    }
}
