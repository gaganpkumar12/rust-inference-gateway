use anyhow::Context;
use aws_sdk_dynamodb::{
    Client,
    error::ProvideErrorMetadata,
    types::{
        AttributeValue as Av, ConditionCheck, Delete, Put, ReturnConsumedCapacity,
        TransactWriteItem,
    },
};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use tracing::Instrument;
use uuid::Uuid;

pub const FRONTIER: &str = "frontier";
pub const DEFAULT_SHARDS: u16 = 16;
pub type Item = HashMap<String, Av>;

#[derive(Clone)]
pub struct Dynamo {
    pub client: Client,
    pub table: String,
    pub frontier_shards: u16,
}

#[derive(Clone, Debug)]
pub struct Row<T> {
    pub rev: u64,
    pub data: T,
}

#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    #[error("condition failed or transaction conflicted")]
    Conflict,
    #[error("transaction outcome uncertain")]
    Unknown,
    #[error("invalid item: {0}")]
    Build(#[from] anyhow::Error),
}

pub fn lane_key(tenant: &str, lane: u32) -> String {
    format!("TENANT#{tenant}#LANE#{lane}")
}

pub fn request_key(tenant: &str, id: &str) -> String {
    format!("TENANT#{tenant}#REQ#{id}")
}

pub fn attempt_key(tenant: &str, id: &str) -> String {
    format!("TENANT#{tenant}#ATTEMPT#{id}")
}

pub fn card_key(model: &str, region: &str, version: &str) -> String {
    format!("CARD#{region}#{model}#{version}")
}

pub fn fence_key(model: &str, region: &str) -> String {
    format!("FENCE#{region}#{model}")
}

pub fn digest(parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    hex::encode(hash.finalize())
}

pub fn shard(id: &str, total: u16) -> u16 {
    let digest = Sha256::digest(id);
    u16::from_be_bytes([digest[0], digest[1]]) % total
}

fn revision(rev: Option<u64>) -> (String, Option<HashMap<String, Av>>) {
    match rev {
        None => ("attribute_not_exists(pk)".into(), None),
        Some(rev) => (
            "rev = :old".into(),
            Some(HashMap::from([(":old".into(), Av::N(rev.to_string()))])),
        ),
    }
}

impl Dynamo {
    pub async fn get<T: DeserializeOwned>(&self, pk: &str) -> anyhow::Result<Option<Row<T>>> {
        let result = self
            .client
            .get_item()
            .table_name(&self.table)
            .key("pk", Av::S(pk.to_owned()))
            .consistent_read(true)
            // The capacity breakdown is consumed only by trace logging.
            .set_return_consumed_capacity(
                tracing::enabled!(tracing::Level::TRACE).then_some(ReturnConsumedCapacity::Total),
            )
            .send()
            .instrument(tracing::info_span!("dynamodb_get"))
            .await?;
        if let Some(capacity) = result.consumed_capacity().and_then(|c| c.capacity_units()) {
            tracing::trace!(operation = "get", read_units = capacity);
        }
        result
            .item()
            .map(|item| {
                let rev = item
                    .get("rev")
                    .and_then(|v| v.as_n().ok())
                    .context("missing revision")?
                    .parse()?;
                let json = item
                    .get("value")
                    .and_then(|v| v.as_s().ok())
                    .context("missing value")?;
                Ok(Row {
                    rev,
                    data: serde_json::from_str(json)?,
                })
            })
            .transpose()
    }

    pub fn put<T: Serialize>(
        &self,
        pk: &str,
        rev: Option<u64>,
        value: &T,
        due: Option<(u16, u64)>,
    ) -> anyhow::Result<TransactWriteItem> {
        let next = match rev {
            Some(rev) => rev.checked_add(1).context("revision overflow")?,
            None => 1,
        };
        let json = serde_json::to_string(value)?;
        anyhow::ensure!(json.len() < 350_000, "value exceeds safe item size");
        let mut item = Item::from([
            ("pk".into(), Av::S(pk.to_owned())),
            ("rev".into(), Av::N(next.to_string())),
            ("value".into(), Av::S(json)),
        ]);
        if let Some((shard, due)) = due {
            item.insert("frontier_pk".into(), Av::S(format!("DUE#{shard:04}")));
            item.insert("deadline".into(), Av::S(format!("{due:020}#{pk}")));
        }
        let (condition, values) = revision(rev);
        Ok(TransactWriteItem::builder()
            .put(
                Put::builder()
                    .table_name(&self.table)
                    .set_item(Some(item))
                    .condition_expression(condition)
                    .set_expression_attribute_values(values)
                    .build()?,
            )
            .build())
    }

    pub fn check(&self, pk: &str, rev: Option<u64>) -> anyhow::Result<TransactWriteItem> {
        let (condition, values) = revision(rev);
        Ok(TransactWriteItem::builder()
            .condition_check(
                ConditionCheck::builder()
                    .table_name(&self.table)
                    .key("pk", Av::S(pk.into()))
                    .condition_expression(condition)
                    .set_expression_attribute_values(values)
                    .build()?,
            )
            .build())
    }

    pub fn delete(&self, pk: &str, rev: u64) -> anyhow::Result<TransactWriteItem> {
        let (condition, values) = revision(Some(rev));
        Ok(TransactWriteItem::builder()
            .delete(
                Delete::builder()
                    .table_name(&self.table)
                    .key("pk", Av::S(pk.into()))
                    .condition_expression(condition)
                    .set_expression_attribute_values(values)
                    .build()?,
            )
            .build())
    }

    pub async fn write(&self, writes: Vec<TransactWriteItem>) -> Result<(), WriteError> {
        // The SDK reuses this exact token and these exact write parameters on transport retries.
        let token = Uuid::new_v4().to_string();
        match self
            .client
            .transact_write_items()
            .client_request_token(token)
            .set_transact_items(Some(writes))
            .set_return_consumed_capacity(
                tracing::enabled!(tracing::Level::TRACE).then_some(ReturnConsumedCapacity::Indexes),
            )
            .send()
            .instrument(tracing::info_span!("dynamodb_transaction"))
            .await
        {
            Ok(result) => {
                for capacity in result.consumed_capacity() {
                    tracing::trace!(operation = "transaction", write_units = capacity.write_capacity_units(),
                        read_units = capacity.read_capacity_units(), total_units = capacity.capacity_units(),
                        indexes = ?capacity.global_secondary_indexes());
                }
                Ok(())
            }
            Err(err) => {
                let service = err.as_service_error();
                let conflict = service.and_then(|e| e.code()) == Some("TransactionConflictException")
                    || service.and_then(|e| match e {
                        aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError::TransactionCanceledException(canceled) => Some(canceled),
                        _ => None,
                    })
                    .map(|e| {
                        let mut denied = false;
                        for reason in e.cancellation_reasons() {
                            match reason.code() {
                                Some("ConditionalCheckFailed" | "TransactionConflict") => denied = true,
                                Some("None") | None => {}
                                _ => return false,
                            }
                        }
                        denied
                    }).unwrap_or(false);
                if conflict {
                    tracing::debug!(operation = "transaction", "conditional conflict");
                    return Err(WriteError::Conflict);
                }
                tracing::warn!(
                    code = service.and_then(|e| e.code()).unwrap_or("transport"),
                    "DynamoDB transaction uncertain"
                );
                Err(WriteError::Unknown)
            }
        }
    }

    pub async fn due(&self, shard: u16, now: u64, limit: i32) -> anyhow::Result<Vec<String>> {
        let result = self
            .client
            .query()
            .table_name(&self.table)
            .index_name(FRONTIER)
            .key_condition_expression("frontier_pk = :shard AND deadline < :upper")
            .expression_attribute_values(":shard", Av::S(format!("DUE#{shard:04}")))
            .expression_attribute_values(":upper", Av::S(format!("{:020}#", now.saturating_add(1))))
            .projection_expression("pk")
            .limit(limit)
            .set_return_consumed_capacity(
                tracing::enabled!(tracing::Level::TRACE).then_some(ReturnConsumedCapacity::Indexes),
            )
            .send()
            .await?;
        if let Some(capacity) = result.consumed_capacity() {
            tracing::trace!(operation = "frontier", read_units = capacity.capacity_units(),
                indexes = ?capacity.global_secondary_indexes());
        }
        Ok(result
            .items()
            .iter()
            .filter_map(|i| i.get("pk")?.as_s().ok().cloned())
            .collect())
    }
}
