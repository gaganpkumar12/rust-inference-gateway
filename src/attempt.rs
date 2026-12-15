use crate::{accounting::Period, money::MoneyUnits, pricing::Quote};
use serde::{Deserialize, Serialize};

pub const MAX_RESULT_BYTES: usize = 24 * 1024;
pub const MAX_ATTEMPTS: usize = 3;
pub const RETRY_DELAY: u64 = 2;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Reserved,
    DispatchStarted,
    Ambiguous,
    Terminal,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "state")]
pub enum Cost {
    Held,
    Charged { amount: MoneyUnits },
    ProvenZero,
    AssumedMaximum { amount: MoneyUnits },
    Breach { observed: Option<MoneyUnits> },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub input_tokens: u32,
    pub output_tokens: u32,
    #[serde(default)]
    pub cache_read_tokens: u32,
    #[serde(default)]
    pub cache_write_tokens: u32,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Evidence {
    pub correlation: String,
    pub provider_id: Option<String>,
    pub ended: bool,
    #[serde(default)]
    pub contract_violation: bool,
    pub outcome: Option<Outcome>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", tag = "type", deny_unknown_fields)]
pub enum Outcome {
    Usage {
        usage: Usage,
        result: Option<String>,
    },
    ProvenZero,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Attempt {
    pub id: String,
    pub tenant: String,
    pub request: String,
    pub lane: u32,
    pub generation: u64,
    pub period: Period,
    pub quote: Quote,
    pub phase: Phase,
    pub cost: Cost,
    pub slot_held: bool,
    pub created: u64,
    #[serde(default)]
    pub dispatch_at: Option<u64>,
    #[serde(default)]
    pub cost_observed_at: Option<u64>,
    #[serde(default)]
    pub execution_ended_at: Option<u64>,
    #[serde(default)]
    pub evidence_actor: Option<String>,
    pub due: Option<u64>,
    pub retry_after: u64,
    pub sweeps: u32,
    pub provider: String,
    pub provider_id: Option<String>,
    pub usage: Option<Usage>,
    pub retry_actor: Option<String>,
    pub adjustment: Option<String>,
    pub mismatch: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Request {
    pub id: String,
    pub fingerprint: String,
    pub lane: u32,
    pub attempts: Vec<String>,
    pub canonical: Option<ResultRecord>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResultRecord {
    pub attempt_id: String,
    pub text: String,
    pub usage: Usage,
}

impl Attempt {
    pub fn retryable(&self, now: u64) -> bool {
        now >= self.retry_after
            && matches!(
                self.phase,
                Phase::Ambiguous | Phase::Cancelled | Phase::Terminal
            )
            && !matches!(self.cost, Cost::Breach { .. })
    }

    pub fn schedule_sweep(&mut self, now: u64) {
        self.sweeps = self.sweeps.saturating_add(1);
        self.due = Some(now.saturating_add((1u64 << self.sweeps.min(8)).min(300)));
    }
}
