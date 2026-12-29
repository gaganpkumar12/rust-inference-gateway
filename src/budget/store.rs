use super::dynamo::{
    Dynamo, Row, WriteError, attempt_key, card_key, fence_key, lane_key, request_key, shard,
};
use crate::{
    accounting::{Account, AccountingError, Limits, Period},
    attempt::{
        Attempt, Cost, Evidence, MAX_ATTEMPTS, MAX_RESULT_BYTES, Outcome, Phase, RETRY_DELAY,
        Request, ResultRecord,
    },
    money::MoneyUnits,
    pricing::{PriceCard, Quote},
};
use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

// Keep model-wide fences spread across independently addressed DynamoDB items.
const MODEL_GATES: u16 = 48;

pub fn now() -> u64 {
    time::OffsetDateTime::now_utc()
        .unix_timestamp()
        .try_into()
        .expect("clock predates Unix epoch")
}

async fn backoff(step: u32) {
    let ceiling = 1u64 << step.min(6);
    tokio::time::sleep(Duration::from_millis(rand::random_range(1..=ceiling))).await;
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("request differs from the original")]
    Idempotency,
    #[error("resource missing")]
    Missing,
    #[error("retry is ineligible or stale")]
    RetryDenied,
    #[error("admission for this price card is closed")]
    Closed,
    #[error("provider quota window exhausted")]
    ProviderQuota,
    #[error("evidence does not match the attempt")]
    Evidence,
    #[error("accounting: {0}")]
    Accounting(#[from] AccountingError),
    #[error("store unavailable: {0}")]
    Unavailable(#[from] anyhow::Error),
    #[error("store mutation did not resolve")]
    Uncertain,
}

impl From<WriteError> for StoreError {
    fn from(error: WriteError) -> Self {
        match error {
            WriteError::Build(error) => Self::Unavailable(error),
            WriteError::Conflict | WriteError::Unknown => Self::Uncertain,
        }
    }
}

pub struct ReserveCommand<'a> {
    pub tenant: &'a str,
    pub request: &'a str,
    pub fingerprint: &'a str,
    pub lane: u32,
    pub generation: u64,
    pub quote: Quote,
    pub retry_of: Option<&'a str>,
    pub actor: &'a str,
}

pub enum Reservation {
    Funded(Box<Funding>),
    Existing(Request),
    Pending,
}

/// Only a successful reservation (or a strongly consistent reload of its nonce)
/// can create this handle. These are expected revisions, never a lease on the rows.
pub struct Funding {
    attempt: Row<Attempt>,
    request: Option<Row<Request>>,
    lane_revision: Option<u64>,
}

impl Funding {
    pub fn attempt(&self) -> &Attempt {
        &self.attempt.data
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Fence {
    pub attempt_id: String,
    pub version: String,
    pub triggered_at: u64,
}

#[derive(Debug, Serialize)]
struct PolicyEvent<'a> {
    actor: &'a str,
    action: &'a str,
    target: String,
    at: u64,
}

/// One-use snapshots of successful lane writes, scoped to a single store.
/// Never serve reads or authorize a send from these. Each proposed mutation
/// still carries the lane revision in the same DynamoDB transaction.
#[derive(Clone, Default)]
pub struct LaneHints(Arc<Mutex<HashMap<String, Row<Account>>>>);

impl LaneHints {
    fn take(&self, key: &str) -> Option<Row<Account>> {
        self.0.lock().expect("lane hints").remove(key)
    }

    fn remember(&self, key: String, previous: u64, data: Account) {
        // Dynamo::put already checked the increment before sending the write.
        let rev = previous + 1;
        let mut hints = self.0.lock().expect("lane hints");
        // Full caches can skip a hint. Out-of-order replies can't replace a newer row.
        if hints.len() < 1024 && hints.get(&key).is_none_or(|known| known.rev < rev) {
            hints.insert(key, Row { rev, data });
        }
    }
}

#[derive(Clone)]
pub struct Store {
    pub lane_hints: LaneHints,
    pub db: Dynamo,
    pub card: PriceCard,
    pub provider: String,
    pub dispatch_timeout_secs: u64,
    pub live_quota: Option<LiveQuota>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LiveQuota {
    pub requests_per_minute: u64,
    pub tokens_per_minute: u64,
    pub tokens_per_day: u64,
    pub output_token_weight: u64,
}

#[derive(Debug, Deserialize, Serialize)]
struct QuotaUsage {
    policy: LiveQuota,
    minute: u64,
    day: u64,
    minute_requests: u64,
    minute_tokens: u64,
    day_tokens: u64,
}

impl Store {
    pub async fn register_schema(&self) -> anyhow::Result<()> {
        let key = "SCHEMA#frontier-shards";
        let existing = if let Some(current) = self.db.get::<u16>(key).await? {
            current
        } else {
            let result = self
                .db
                .write(vec![self.db.put(
                    key,
                    None,
                    &self.db.frontier_shards,
                    None,
                )?])
                .await;
            // Keep the typed transport failure if there is still no row.
            // An acknowledged or competing write must pass the same comparison.
            match self.db.get::<u16>(key).await? {
                Some(current) => current,
                None => {
                    result.context("frontier schema registration failed")?;
                    anyhow::bail!("missing acknowledged frontier schema")
                }
            }
        };
        anyhow::ensure!(
            existing.data == self.db.frontier_shards,
            "frontier shard count differs from durable schema"
        );
        Ok(())
    }

    pub async fn register_card(&self) -> anyhow::Result<()> {
        let key = card_key(&self.card.model, &self.card.region, &self.card.version);
        let result = self
            .db
            .write(vec![self.db.put(&key, None, &self.card, None)?])
            .await;
        let Err(error) = result else {
            return Ok(());
        };
        let existing = self
            .db
            .get::<PriceCard>(&key)
            .await?
            .ok_or(error)
            .context("price registration uncertain")?
            .data;
        anyhow::ensure!(
            serde_json::to_vec(&existing)? == serde_json::to_vec(&self.card)?,
            "immutable price version conflicts with existing card"
        );
        Ok(())
    }

    pub async fn request(
        &self,
        tenant: &str,
        request: &str,
    ) -> Result<Option<Request>, StoreError> {
        Ok(self
            .db
            .get::<Request>(&request_key(tenant, request))
            .await?
            .map(|row| row.data))
    }

    pub async fn attempt(&self, tenant: &str, id: &str) -> Result<Option<Attempt>, StoreError> {
        Ok(self
            .db
            .get::<Attempt>(&attempt_key(tenant, id))
            .await?
            .map(|row| row.data))
    }

    fn check_window(&self, at: u64) -> Result<(), StoreError> {
        if at < self.card.activates_at || at >= self.card.expires_at {
            return Err(StoreError::Closed);
        }
        Ok(())
    }

    pub async fn enabled(&self, request: &str) -> Result<(), StoreError> {
        self.check_window(now())?;
        let (fence, retired) = self.admission_keys(request);
        let (blocked, retired) = tokio::try_join!(
            self.db.get::<Fence>(&fence),
            self.db.get::<String>(&retired)
        )?;
        if blocked.is_some() || retired.is_some() {
            return Err(StoreError::Closed);
        }
        Ok(())
    }

    fn gate(&self, index: u16) -> String {
        format!(
            "{}#{index:02}",
            fence_key(&self.card.model, &self.card.region)
        )
    }

    fn retired(&self, version: &str, index: u16) -> String {
        format!(
            "RETIRED#{}#{}#{version}#{index:02}",
            self.card.region, self.card.model
        )
    }

    fn admission_keys(&self, request: &str) -> (String, String) {
        let index = shard(request, MODEL_GATES);
        (self.gate(index), self.retired(&self.card.version, index))
    }

    pub async fn reopen(
        &self,
        triggering_attempt: &str,
        actor: &str,
        reference: &str,
    ) -> Result<(), StoreError> {
        let at = now();
        if at < self.card.activates_at || at >= self.card.expires_at {
            return Err(StoreError::Closed);
        }
        let head = self
            .db
            .get::<Fence>(&self.gate(0))
            .await?
            .ok_or(StoreError::Missing)?;
        if head.data.attempt_id != triggering_attempt || head.data.version == self.card.version {
            return Err(StoreError::RetryDenied);
        }
        let mut writes = Vec::with_capacity(usize::from(MODEL_GATES) * 2 + 1);
        for index in 0..MODEL_GATES {
            let key = self.gate(index);
            let gate = self
                .db
                .get::<Fence>(&key)
                .await?
                .ok_or(StoreError::Missing)?;
            if gate.data.attempt_id != head.data.attempt_id
                || gate.data.version != head.data.version
            {
                return Err(StoreError::Uncertain);
            }
            writes.push(self.db.delete(&key, gate.rev)?);
            writes.push(self.db.put(
                &self.retired(&head.data.version, index),
                None,
                &self.card.version,
                None,
            )?);
        }
        let audit = PolicyEvent {
            actor,
            action: "reopen_model",
            target: format!("{triggering_attempt}:{reference}"),
            at,
        };
        writes.push(self.db.put(
            &format!("MODEL#AUDIT#{}", Uuid::new_v4()),
            None,
            &audit,
            None,
        )?);
        self.db.write(writes).await?;
        Ok(())
    }

    pub async fn reserve(&self, cmd: ReserveCommand<'_>) -> Result<Reservation, StoreError> {
        let attempt_id = Uuid::new_v4().to_string();
        let attempt_pk = attempt_key(cmd.tenant, &attempt_id);
        let request_pk = request_key(cmd.tenant, cmd.request);
        let lane_pk = lane_key(cmd.tenant, cmd.lane);
        for step in 0..16 {
            let at = now();
            // HTTP already read this key. On a first attempt try an absent-key
            // conditional put. A concurrent winner forces a fresh read below.
            // Explicit retries always need the full previous request.
            let optimistic = step == 0 && cmd.retry_of.is_none();
            let hint = if optimistic {
                self.lane_hints.take(&lane_pk)
            } else {
                None
            };
            let hinted = hint.is_some();
            let (request, lane) = if hinted {
                (None, hint)
            } else if optimistic {
                (None, self.db.get::<Account>(&lane_pk).await?)
            } else {
                tokio::try_join!(
                    self.db.get::<Request>(&request_pk),
                    self.db.get::<Account>(&lane_pk)
                )?
            };
            let revision = request.as_ref().map(|row| row.rev);
            let mut request = if let Some(row) = request {
                let request = row.data;
                if request.fingerprint != cmd.fingerprint {
                    return Err(StoreError::Idempotency);
                }
                if cmd.retry_of.is_none() || request.canonical.is_some() {
                    return Ok(Reservation::Existing(request));
                }
                if request.attempts.len() >= MAX_ATTEMPTS
                    || request.lane != cmd.lane
                    || request.attempts.last().map(String::as_str) != cmd.retry_of
                {
                    return Err(StoreError::RetryDenied);
                }
                let previous = self
                    .attempt(cmd.tenant, cmd.retry_of.expect("retry checked"))
                    .await?
                    .ok_or(StoreError::RetryDenied)?;
                if !previous.retryable(at) {
                    return Err(StoreError::RetryDenied);
                }
                request
            } else {
                if cmd.retry_of.is_some() {
                    return Err(StoreError::Missing);
                }
                Request {
                    id: cmd.request.into(),
                    fingerprint: cmd.fingerprint.into(),
                    lane: cmd.lane,
                    attempts: vec![],
                    canonical: None,
                }
            };
            let Row {
                rev,
                data: mut lane,
            } = lane.ok_or(StoreError::Missing)?;
            let period = Period::at(at);
            if at >= cmd.quote.expires_at || cmd.quote.card != self.card.version {
                return Err(StoreError::Closed);
            }
            // Both fences are checked atomically in every write below.
            // Re-read on conflict (including an initially closed gate) to
            // distinguish a newly closed gate from a lane revision race.
            self.check_window(now())?;
            if step > 0 {
                self.enabled(cmd.request).await?;
            }
            if let Err(error) = lane.reserve(period, cmd.generation, cmd.quote.maximum) {
                // An old limit, hold or generation cannot justify a rejection.
                if hinted {
                    continue;
                }
                // A duplicate may have taken the last slot after preflight.
                // Replay its result rather than reporting a capacity failure.
                if optimistic && let Some(existing) = self.request(cmd.tenant, cmd.request).await? {
                    if existing.fingerprint != cmd.fingerprint {
                        return Err(StoreError::Idempotency);
                    }
                    return Ok(Reservation::Existing(existing));
                }
                return Err(error.into());
            }
            request.attempts.push(attempt_id.clone());
            let attempt = Attempt {
                id: attempt_id.clone(),
                tenant: cmd.tenant.into(),
                request: cmd.request.into(),
                lane: cmd.lane,
                generation: cmd.generation,
                period,
                quote: cmd.quote.clone(),
                phase: Phase::Reserved,
                cost: Cost::Held,
                slot_held: true,
                created: at,
                dispatch_at: None,
                cost_observed_at: None,
                execution_ended_at: None,
                evidence_actor: None,
                due: Some(cmd.quote.expires_at),
                retry_after: at + RETRY_DELAY + rand::random_range(0..=1),
                sweeps: 0,
                provider: self.provider.clone(),
                provider_id: None,
                usage: None,
                retry_actor: cmd.retry_of.map(|_| cmd.actor.into()),
                adjustment: None,
                mismatch: false,
            };
            let (gate, retired) = self.admission_keys(cmd.request);
            let writes = vec![
                self.db.put(&lane_pk, Some(rev), &lane, None)?,
                self.db.put(&request_pk, revision, &request, None)?,
                self.attempt_write(&attempt_pk, None, &attempt)?,
                self.db.check(&gate, None)?,
                self.db.check(&retired, None)?,
            ];
            match self.db.write(writes).await {
                Ok(()) => {
                    self.lane_hints.remember(lane_pk, rev, lane);
                    tracing::debug!(request_id = %attempt.request, attempt_id = %attempt.id, "funded");
                    return Ok(Reservation::Funded(Box::new(Funding {
                        lane_revision: Some(rev + 1),
                        attempt: Row {
                            rev: 1,
                            data: attempt,
                        },
                        // Dynamo::put installs revision one on an absent key.
                        // A retry must re-read the canonical result of its siblings.
                        request: revision.is_none().then_some(Row {
                            rev: 1,
                            data: request,
                        }),
                    })));
                }
                Err(WriteError::Conflict) => backoff(step).await,
                Err(WriteError::Unknown) => {
                    // The nonce identifies this worker's admission. Only a later confirmed dispatch CAS allows sending.
                    return match self.db.get::<Attempt>(&attempt_pk).await {
                        Ok(Some(committed)) => Ok(Reservation::Funded(Box::new(Funding {
                            lane_revision: None,
                            attempt: committed,
                            request: None,
                        }))),
                        _ => Ok(Reservation::Pending),
                    };
                }
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Uncertain)
    }

    pub async fn mark_dispatch(&self, funded: &mut Funding) -> Result<bool, StoreError> {
        // The conditional put below is the authority. Cancellation between
        // reserve and dispatch changes the revision and prevents the send.
        let Row {
            rev,
            data: mut attempt,
        } = funded.attempt.clone();
        let pk = attempt_key(&attempt.tenant, &attempt.id);
        let at = now();
        if attempt.phase != Phase::Reserved
            || at >= attempt.quote.expires_at
            || attempt.provider != self.provider
        {
            return Ok(false);
        }
        attempt.phase = Phase::DispatchStarted;
        attempt.dispatch_at = Some(at);
        attempt.due = Some(at + self.dispatch_timeout_secs + 2);
        let (gate, retired) = self.admission_keys(&attempt.request);
        for step in 0..8 {
            let mut writes = vec![
                self.attempt_write(&pk, Some(rev), &attempt)?,
                self.db.check(&gate, None)?,
                self.db.check(&retired, None)?,
            ];
            if let Some(quota) = self.live_quota {
                writes.push(self.quota_write(quota, &attempt).await?);
            }
            // A read after an uncertain acknowledgment never authorizes a send.
            match self.db.write(writes).await {
                Ok(()) => {
                    funded.attempt = Row {
                        rev: rev + 1,
                        data: attempt,
                    };
                    return Ok(true);
                }
                Err(WriteError::Conflict) if self.live_quota.is_some() => {
                    let current = self.db.get::<Attempt>(&pk).await?;
                    if current.is_none_or(|row| row.rev != rev) || now() >= attempt.quote.expires_at
                    {
                        return Ok(false);
                    }
                    self.enabled(&attempt.request).await?;
                    backoff(step).await;
                }
                Err(WriteError::Conflict) => return Ok(false),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(false)
    }

    async fn quota_write(
        &self,
        quota: LiveQuota,
        attempt: &Attempt,
    ) -> Result<aws_sdk_dynamodb::types::TransactWriteItem, StoreError> {
        let key = format!("QUOTA#{}#{}", self.card.region, self.card.model);
        let at = now();
        let (minute, day) = (at / 60, at / 86_400);
        let current = self.db.get::<QuotaUsage>(&key).await?;
        let (rev, mut usage) = match current {
            Some(row) => (Some(row.rev), row.data),
            None => (
                None,
                QuotaUsage {
                    policy: quota,
                    minute,
                    day,
                    minute_requests: 0,
                    minute_tokens: 0,
                    day_tokens: 0,
                },
            ),
        };
        // A replica that disagrees with the durable cell allocation cannot dispatch live traffic.
        if usage.policy != quota || usage.minute > minute || usage.day > day {
            return Err(StoreError::Closed);
        }
        if minute != usage.minute {
            usage.minute = minute;
            usage.minute_requests = 0;
            usage.minute_tokens = 0;
        }
        if day != usage.day {
            usage.day = day;
            usage.day_tokens = 0;
        }
        let tokens = u64::from(attempt.quote.output_cap)
            .checked_mul(quota.output_token_weight)
            .and_then(|output| output.checked_add(u64::from(attempt.quote.input_bound)))
            .ok_or(StoreError::ProviderQuota)?;
        usage.minute_requests = usage
            .minute_requests
            .checked_add(1)
            .filter(|used| *used <= quota.requests_per_minute)
            .ok_or(StoreError::ProviderQuota)?;
        usage.minute_tokens = usage
            .minute_tokens
            .checked_add(tokens)
            .filter(|used| *used <= quota.tokens_per_minute)
            .ok_or(StoreError::ProviderQuota)?;
        usage.day_tokens = usage
            .day_tokens
            .checked_add(tokens)
            .filter(|used| *used <= quota.tokens_per_day)
            .ok_or(StoreError::ProviderQuota)?;
        Ok(self.db.put(&key, rev, &usage, None)?)
    }

    pub async fn sweep_state(&self, tenant: &str, id: &str) -> Result<(), StoreError> {
        let pk = attempt_key(tenant, id);
        let Row {
            rev,
            data: mut attempt,
        } = self
            .db
            .get::<Attempt>(&pk)
            .await?
            .ok_or(StoreError::Missing)?;
        let at = now();
        if attempt.due.is_none_or(|due| due > at) {
            return Ok(());
        }
        if attempt.phase == Phase::Reserved {
            return self.cancel(tenant, id).await;
        }
        if attempt.phase == Phase::DispatchStarted {
            attempt.phase = Phase::Ambiguous;
        }
        attempt.schedule_sweep(at);
        self.db
            .write(vec![self.attempt_write(&pk, Some(rev), &attempt)?])
            .await?;
        Ok(())
    }

    pub async fn mark_ambiguous(&self, tenant: &str, id: &str) -> Result<(), StoreError> {
        let pk = attempt_key(tenant, id);
        let Row {
            rev,
            data: mut attempt,
        } = self
            .db
            .get::<Attempt>(&pk)
            .await?
            .ok_or(StoreError::Missing)?;
        if attempt.phase != Phase::DispatchStarted {
            return Ok(());
        }
        attempt.phase = Phase::Ambiguous;
        attempt.schedule_sweep(now());
        self.db
            .write(vec![self.attempt_write(&pk, Some(rev), &attempt)?])
            .await?;
        Ok(())
    }

    pub async fn cancel(&self, tenant: &str, id: &str) -> Result<(), StoreError> {
        let pk = attempt_key(tenant, id);
        for step in 0..12 {
            let Row {
                rev,
                data: mut attempt,
            } = self
                .db
                .get::<Attempt>(&pk)
                .await?
                .ok_or(StoreError::Missing)?;
            if attempt.phase == Phase::Cancelled {
                return Ok(());
            }
            if attempt.phase != Phase::Reserved {
                return Err(StoreError::RetryDenied);
            }
            let lane_pk = lane_key(tenant, attempt.lane);
            let mut lane = self
                .db
                .get::<Account>(&lane_pk)
                .await?
                .ok_or(StoreError::Missing)?;
            lane.data
                .settle(attempt.period, attempt.quote.maximum, MoneyUnits(0))?;
            lane.data.end_execution()?;
            attempt.phase = Phase::Cancelled;
            attempt.cost_observed_at = Some(now());
            attempt.execution_ended_at = attempt.cost_observed_at;
            attempt.cost = Cost::ProvenZero;
            attempt.slot_held = false;
            attempt.due = None;
            let writes = vec![
                self.attempt_write(&pk, Some(rev), &attempt)?,
                self.db.put(&lane_pk, Some(lane.rev), &lane.data, None)?,
            ];
            match self.db.write(writes).await {
                Ok(()) => return Ok(()),
                Err(WriteError::Conflict | WriteError::Unknown) => backoff(step).await,
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Uncertain)
    }

    pub async fn observe(
        &self,
        tenant: &str,
        id: &str,
        evidence: &Evidence,
    ) -> Result<(), StoreError> {
        self.observe_as(tenant, id, evidence, None).await
    }

    pub async fn observe_as(
        &self,
        tenant: &str,
        id: &str,
        evidence: &Evidence,
        actor: Option<&str>,
    ) -> Result<(), StoreError> {
        self.apply_evidence(tenant, id, evidence, actor, None)
            .await
            .map(|_| ())
    }

    /// Use our own acknowledged dispatch once. A failed write discards
    /// these snapshots, including on an unknown commit outcome.
    pub(crate) async fn settle_dispatch(
        &self,
        funding: &Funding,
        evidence: &Evidence,
    ) -> Result<Option<ResultRecord>, StoreError> {
        let a = funding.attempt();
        self.apply_evidence(&a.tenant, &a.id, evidence, None, Some(funding))
            .await
    }

    async fn apply_evidence(
        &self,
        tenant: &str,
        id: &str,
        evidence: &Evidence,
        actor: Option<&str>,
        funding: Option<&Funding>,
    ) -> Result<Option<ResultRecord>, StoreError> {
        if evidence.correlation != id
            || evidence
                .provider_id
                .as_ref()
                .is_some_and(|value| value.is_empty() || value.len() > 200 || !value.is_ascii())
            || (!evidence.ended && evidence.outcome.is_none())
        {
            return Err(StoreError::Evidence);
        }
        let attempt_pk = attempt_key(tenant, id);
        for step in 0..16 {
            let snapshot = funding.filter(|_| step == 0);
            let Row {
                rev,
                data: mut attempt,
            } = match snapshot {
                Some(handle) => handle.attempt.clone(),
                None => self
                    .db
                    .get::<Attempt>(&attempt_pk)
                    .await?
                    .ok_or(StoreError::Missing)?,
            };
            if matches!(attempt.phase, Phase::Reserved | Phase::Cancelled) {
                return Err(StoreError::Evidence);
            }
            if let (Some(existing), Some(incoming)) = (&attempt.provider_id, &evidence.provider_id)
                && existing != incoming
            {
                return Err(StoreError::Evidence);
            }
            let changed_provider = attempt.provider_id.is_none() && evidence.provider_id.is_some();
            if changed_provider {
                attempt.provider_id.clone_from(&evidence.provider_id);
            }
            let lane_pk = lane_key(tenant, attempt.lane);
            // Only reuse this attempt's own acknowledged reservation. A
            // competing writer, retry or ambiguous commit takes the read path.
            let hint = snapshot
                .and_then(|f| f.lane_revision)
                .and_then(|rev| self.lane_hints.take(&lane_pk).filter(|row| row.rev == rev));
            let mut lane = match hint {
                Some(row) => row,
                None => self
                    .db
                    .get::<Account>(&lane_pk)
                    .await?
                    .ok_or(StoreError::Missing)?,
            };
            let release_slot = evidence.ended && attempt.slot_held;
            if release_slot {
                lane.data.end_execution()?;
                attempt.slot_held = false;
                attempt.execution_ended_at = Some(now());
            }
            let mut settled = false;
            let mut new_usage = false;
            let had_mismatch = attempt.mismatch;
            attempt.mismatch |= evidence.contract_violation;
            let mut observed_charge = None;
            let mut result = None;
            if let Some(outcome) = &evidence.outcome {
                match outcome {
                    Outcome::Usage {
                        usage,
                        result: text,
                    } => {
                        if attempt.usage.as_ref().is_some_and(|old| old != usage)
                            || attempt.cost == Cost::ProvenZero
                        {
                            return Err(StoreError::Evidence);
                        }
                        new_usage = attempt.usage.is_none();
                        attempt.usage = Some(usage.clone());
                        let supported_billing = !evidence.contract_violation
                            && usage.cache_read_tokens == 0
                            && usage.cache_write_tokens == 0;
                        let charge = supported_billing
                            .then(|| {
                                attempt
                                    .quote
                                    .price
                                    .cost(usage.input_tokens, usage.output_tokens)
                                    .ok()
                            })
                            .flatten();
                        observed_charge = charge;
                        let mismatch = usage.input_tokens > attempt.quote.input_bound
                            || usage.output_tokens > attempt.quote.output_cap
                            || charge.is_none_or(|charge| charge > attempt.quote.maximum);
                        attempt.mismatch |= mismatch;
                        if attempt.cost == Cost::Held {
                            lane.data.settle(
                                attempt.period,
                                attempt.quote.maximum,
                                charge.unwrap_or(attempt.quote.maximum),
                            )?;
                            attempt.cost = if attempt.mismatch {
                                Cost::Breach { observed: charge }
                            } else {
                                Cost::Charged {
                                    amount: charge.expect("validated charge"),
                                }
                            };
                            settled = true;
                        }
                        if evidence.ended
                            && !attempt.mismatch
                            && let Some(text) =
                                text.as_ref().filter(|text| text.len() <= MAX_RESULT_BYTES)
                        {
                            result = Some(ResultRecord {
                                attempt_id: id.into(),
                                usage: usage.clone(),
                                text: text.clone(),
                            });
                        }
                    }
                    Outcome::ProvenZero => {
                        if attempt.usage.is_some() {
                            return Err(StoreError::Evidence);
                        }
                        if attempt.cost == Cost::Held {
                            lane.data.settle(
                                attempt.period,
                                attempt.quote.maximum,
                                MoneyUnits(0),
                            )?;
                            attempt.cost = Cost::ProvenZero;
                            settled = true;
                        }
                    }
                }
            }
            let mut writes = Vec::new();
            let mut committed_result = None;
            if let Some(result) = result {
                let request_pk = request_key(tenant, &attempt.request);
                let mut request = match snapshot.and_then(|handle| handle.request.as_ref()) {
                    Some(known) => known.clone(),
                    None => self
                        .db
                        .get::<Request>(&request_pk)
                        .await?
                        .ok_or(StoreError::Missing)?,
                };
                if request.data.canonical.is_none() {
                    request.data.canonical = Some(result.clone());
                    committed_result = Some(result);
                    writes.push(self.db.put(
                        &request_pk,
                        Some(request.rev),
                        &request.data,
                        None,
                    )?);
                }
            }
            if attempt.mismatch && (new_usage || !had_mismatch) {
                let key = format!(
                    "TENANT#{tenant}#BREACH#{id}#{}",
                    if new_usage { "usage" } else { "contract" }
                );
                let audit = serde_json::json!({
                    "attempt_id": id,
                    "period": attempt.period,
                    "held_maximum": attempt.quote.maximum,
                    "observed_charge": observed_charge,
                    "usage": attempt.usage,
                    "provider_id": attempt.provider_id,
                });
                writes.push(self.db.put(&key, None, &audit, None)?);
                if self.db.get::<Fence>(&self.gate(0)).await?.is_none() {
                    let fence = Fence {
                        attempt_id: id.into(),
                        version: attempt.quote.card.clone(),
                        triggered_at: now(),
                    };
                    for index in 0..MODEL_GATES {
                        writes.push(self.db.put(&self.gate(index), None, &fence, None)?);
                    }
                }
                tracing::error!(attempt_id = id, card = %attempt.quote.card, "usage exceeded reserved contract");
            }
            if writes.is_empty() && !settled && !release_slot && !changed_provider && !new_usage {
                return Ok(None);
            }
            if attempt.cost == Cost::Held || attempt.slot_held {
                attempt.phase = Phase::Ambiguous;
                attempt.schedule_sweep(now());
            } else {
                attempt.phase = Phase::Terminal;
                attempt.due = None;
            }
            if settled {
                attempt.cost_observed_at = Some(now());
            }
            if let Some(actor) = actor {
                attempt.evidence_actor = Some(actor.into());
            }
            if settled || release_slot {
                writes.push(self.db.put(&lane_pk, Some(lane.rev), &lane.data, None)?);
            }
            writes.push(self.attempt_write(&attempt_pk, Some(rev), &attempt)?);
            match self.db.write(writes).await {
                Ok(()) => {
                    if funding.is_some() && (settled || release_slot) {
                        self.lane_hints.remember(lane_pk, lane.rev, lane.data);
                    }
                    tracing::debug!(request_id = %attempt.request, attempt_id = id, settled, release_slot, "evidence recorded");
                    return Ok(committed_result);
                }
                Err(WriteError::Conflict | WriteError::Unknown) => backoff(step).await,
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Uncertain)
    }

    pub async fn assume_maximum(
        &self,
        tenant: &str,
        id: &str,
        actor: &str,
        reference: &str,
    ) -> Result<(), StoreError> {
        let pk = attempt_key(tenant, id);
        for step in 0..12 {
            let Row {
                rev,
                data: mut attempt,
            } = self
                .db
                .get::<Attempt>(&pk)
                .await?
                .ok_or(StoreError::Missing)?;
            let adjustment = format!("{actor}:{reference}");
            if attempt.adjustment.as_deref() == Some(&adjustment) {
                return Ok(());
            }
            if attempt.phase != Phase::Ambiguous || attempt.cost != Cost::Held {
                return Err(StoreError::RetryDenied);
            }
            let lane_pk = lane_key(tenant, attempt.lane);
            let mut lane = self
                .db
                .get::<Account>(&lane_pk)
                .await?
                .ok_or(StoreError::Missing)?;
            let amount = attempt.quote.maximum;
            lane.data.settle(attempt.period, amount, amount)?;
            attempt.cost = Cost::AssumedMaximum { amount };
            attempt.cost_observed_at = Some(now());
            attempt.adjustment = Some(adjustment);
            if !attempt.slot_held {
                attempt.phase = Phase::Terminal;
                attempt.due = None;
            }
            match self
                .db
                .write(vec![
                    self.attempt_write(&pk, Some(rev), &attempt)?,
                    self.db.put(&lane_pk, Some(lane.rev), &lane.data, None)?,
                ])
                .await
            {
                Ok(()) => return Ok(()),
                Err(WriteError::Conflict | WriteError::Unknown) => backoff(step).await,
                Err(error) => return Err(error.into()),
            }
        }
        Err(StoreError::Uncertain)
    }

    pub async fn policy(&self, command: PolicyCommand<'_>) -> Result<Account, StoreError> {
        let PolicyCommand {
            tenant,
            lane,
            generation,
            limits,
            advance,
            actor,
        } = command;
        let pk = lane_key(tenant, lane);
        let current = self.db.get::<Account>(&pk).await?;
        let rev = current.as_ref().map(|v| v.rev);
        let period = Period::at(now());
        let account = if let Some(row) = current {
            let mut account = row.data;
            if advance {
                let next = generation.checked_add(1).ok_or(AccountingError::Stale)?;
                account.change_generation(generation, next)?;
            } else {
                account.change_limits(period, generation, limits)?;
            }
            account
        } else {
            if advance || generation != 1 {
                return Err(AccountingError::Stale.into());
            }
            Account::new(generation, period, limits)
        };
        let event = PolicyEvent {
            actor,
            action: if advance {
                "advance_generation"
            } else {
                "set_limits"
            },
            target: pk.clone(),
            at: now(),
        };
        let event_pk = format!("TENANT#{tenant}#AUDIT#{}", Uuid::new_v4());
        self.db
            .write(vec![
                self.db.put(&pk, rev, &account, None)?,
                self.db.put(&event_pk, None, &event, None)?,
            ])
            .await?;
        Ok(account)
    }

    pub async fn archive(&self, tenant: &str, lane: u32, period: Period) -> Result<(), StoreError> {
        let pk = lane_key(tenant, lane);
        let mut row = self
            .db
            .get::<Account>(&pk)
            .await?
            .ok_or(StoreError::Missing)?;
        if period >= row.data.current {
            return Err(StoreError::RetryDenied);
        }
        let Some(balance) = row.data.periods.get(&period) else {
            return Ok(());
        };
        if balance.held != 0 {
            return Err(StoreError::RetryDenied);
        }
        let summary = self
            .db
            .put(&format!("{pk}#PERIOD#{}", period.0), None, balance, None)?;
        row.data.periods.remove(&period);
        self.db
            .write(vec![
                self.db.put(&pk, Some(row.rev), &row.data, None)?,
                summary,
            ])
            .await?;
        Ok(())
    }

    fn attempt_write(
        &self,
        pk: &str,
        rev: Option<u64>,
        attempt: &Attempt,
    ) -> anyhow::Result<aws_sdk_dynamodb::types::TransactWriteItem> {
        self.db.put(
            pk,
            rev,
            attempt,
            attempt
                .due
                .map(|due| (shard(&attempt.id, self.db.frontier_shards), due)),
        )
    }
}

pub struct PolicyCommand<'a> {
    pub tenant: &'a str,
    pub lane: u32,
    pub generation: u64,
    pub limits: Limits,
    pub advance: bool,
    pub actor: &'a str,
}
