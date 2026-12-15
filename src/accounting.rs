use crate::money::MoneyUnits;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Period(pub u64);

impl Period {
    pub fn at(unix_seconds: u64) -> Self {
        Self(unix_seconds / 86_400)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Limits {
    pub budget: MoneyUnits,
    pub slots: u32,
}

impl Limits {
    pub fn new(budget: u64, slots: u32) -> Self {
        Self {
            budget: MoneyUnits(budget),
            slots,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct Balance {
    pub available: u64,
    pub held: u64,
    pub settled: u64,
    pub overage: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Account {
    pub generation: u64,
    pub current: Period,
    pub limits: Limits,
    pub active_slots: u32,
    pub periods: BTreeMap<Period, Balance>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum AccountingError {
    #[error("stale lane generation or billing period")]
    Stale,
    #[error("insufficient tenant budget")]
    Budget,
    #[error("no tenant slots available")]
    Slots,
    #[error("accounting invariant failed")]
    Invariant,
    #[error("closed period capacity reached")]
    ArchiveRequired,
}

impl Account {
    pub fn new(generation: u64, period: Period, limits: Limits) -> Self {
        Self {
            generation,
            current: period,
            limits,
            active_slots: 0,
            periods: BTreeMap::from([(
                period,
                Balance {
                    available: limits.budget.0,
                    ..Balance::default()
                },
            )]),
        }
    }

    pub fn reserve(
        &mut self,
        period: Period,
        generation: u64,
        hold: MoneyUnits,
    ) -> Result<(), AccountingError> {
        self.check_owner(period, generation)?;
        if self.active_slots >= self.limits.slots {
            return Err(AccountingError::Slots);
        }
        let mut balance = self.balance_for(period)?;
        balance.available = balance
            .available
            .checked_sub(hold.0)
            .ok_or(AccountingError::Budget)?;
        balance.held = balance
            .held
            .checked_add(hold.0)
            .ok_or(AccountingError::Invariant)?;
        self.periods.insert(period, balance);
        self.current = period;
        self.active_slots += 1;
        Ok(())
    }

    pub fn settle(
        &mut self,
        period: Period,
        held: MoneyUnits,
        charge: MoneyUnits,
    ) -> Result<(), AccountingError> {
        let balance = self
            .periods
            .get_mut(&period)
            .ok_or(AccountingError::Invariant)?;
        let covered = charge.0.min(held.0);
        let next = Balance {
            available: balance
                .available
                .checked_add(held.0 - covered)
                .ok_or(AccountingError::Invariant)?,
            held: balance
                .held
                .checked_sub(held.0)
                .ok_or(AccountingError::Invariant)?,
            settled: balance
                .settled
                .checked_add(covered)
                .ok_or(AccountingError::Invariant)?,
            overage: balance
                .overage
                .checked_add(charge.0 - covered)
                .ok_or(AccountingError::Invariant)?,
        };
        *balance = next;
        Ok(())
    }

    pub fn end_execution(&mut self) -> Result<(), AccountingError> {
        self.active_slots = self
            .active_slots
            .checked_sub(1)
            .ok_or(AccountingError::Invariant)?;
        Ok(())
    }

    pub fn change_generation(&mut self, expected: u64, next: u64) -> Result<(), AccountingError> {
        if expected != self.generation || expected.checked_add(1) != Some(next) {
            return Err(AccountingError::Stale);
        }
        self.generation = next;
        Ok(())
    }

    pub fn change_limits(
        &mut self,
        period: Period,
        generation: u64,
        limits: Limits,
    ) -> Result<(), AccountingError> {
        self.check_owner(period, generation)?;
        if self.active_slots > limits.slots {
            return Err(AccountingError::Slots);
        }
        let mut balance = self.balance_for(period)?;
        balance.available = limits
            .budget
            .0
            .checked_sub(balance.held)
            .and_then(|left| left.checked_sub(balance.settled))
            .ok_or(AccountingError::Budget)?;
        self.current = period;
        self.periods.insert(period, balance);
        self.limits = limits;
        Ok(())
    }

    pub fn snapshot(&self, period: Period) -> Option<(u64, u64, u64, u32)> {
        self.periods.get(&period).map(|b| {
            (
                b.available,
                b.held,
                b.settled,
                self.limits.slots - self.active_slots,
            )
        })
    }

    fn check_owner(&self, period: Period, generation: u64) -> Result<(), AccountingError> {
        if period < self.current || generation != self.generation {
            return Err(AccountingError::Stale);
        }
        Ok(())
    }

    fn balance_for(&self, period: Period) -> Result<Balance, AccountingError> {
        if let Some(balance) = self.periods.get(&period) {
            return Ok(*balance);
        }
        if self.periods.len() >= 128 {
            return Err(AccountingError::ArchiveRequired);
        }
        Ok(Balance {
            available: self.limits.budget.0,
            ..Balance::default()
        })
    }
}
