use crate::money::{MoneyUnits, Price, QuoteError};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PriceCard {
    pub version: String,
    pub model: String,
    pub region: String,
    pub provenance: String,
    pub activates_at: u64,
    pub expires_at: u64,
    pub quote_ttl_seconds: u64,
    pub max_input_tokens: u32,
    pub max_output_tokens: u32,
    pub price: Price,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Quote {
    pub card: String,
    pub price: Price,
    pub input_bound: u32,
    pub output_cap: u32,
    pub maximum: MoneyUnits,
    pub expires_at: u64,
}

impl PriceCard {
    pub fn quote(&self, now: u64, input_bound: u32, output_cap: u32) -> Result<Quote, QuoteError> {
        if now < self.activates_at
            || now >= self.expires_at
            || self.quote_ttl_seconds == 0
            || input_bound == 0
            || input_bound > self.max_input_tokens
            || output_cap == 0
            || output_cap > self.max_output_tokens
        {
            return Err(QuoteError);
        }
        Ok(Quote {
            card: self.version.clone(),
            price: self.price,
            input_bound,
            output_cap,
            maximum: self.price.cost(input_bound, output_cap)?,
            expires_at: now
                .saturating_add(self.quote_ttl_seconds)
                .min(self.expires_at),
        })
    }
}
