use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct MoneyUnits(pub u64);

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct TokenRate {
    pub units: MoneyUnits,
    pub per_tokens: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Price {
    pub input: TokenRate,
    pub output: TokenRate,
    pub quantum: MoneyUnits,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid price or monetary overflow")]
pub struct QuoteError;

impl Price {
    pub fn cost(self, input: u32, output: u32) -> Result<MoneyUnits, QuoteError> {
        let input_divisor = u128::from(self.input.per_tokens);
        let output_divisor = u128::from(self.output.per_tokens);
        let quantum = u128::from(self.quantum.0);
        if input_divisor == 0 || output_divisor == 0 || quantum == 0 {
            return Err(QuoteError);
        }

        // Divide each term first so rounding does not require multiplying full prices together.
        let input_amount = u128::from(input) * u128::from(self.input.units.0);
        let output_amount = u128::from(output) * u128::from(self.output.units.0);
        let whole = input_amount / input_divisor + output_amount / output_divisor;
        let input_remainder = input_amount % input_divisor;
        let output_remainder = output_amount % output_divisor;
        let fractional_ceiling = match (input_remainder, output_remainder) {
            (0, 0) => 0,
            _ if input_remainder * output_divisor
                > (output_divisor - output_remainder) * input_divisor =>
            {
                2
            }
            _ => 1,
        };
        let quanta = (whole + fractional_ceiling).div_ceil(quantum);
        let units = quanta.checked_mul(quantum).ok_or(QuoteError)?;
        Ok(MoneyUnits(units.try_into().map_err(|_| QuoteError)?))
    }
}
