use crate::{
    attempt::Phase,
    budget::store::{Store, now},
    provider::Provider,
};
use std::time::Duration;
use tokio::task::JoinSet;

pub async fn sweep(store: Store, provider: Provider, offset: u16, stride: u16) {
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticker.tick().await;
        let mut shards = JoinSet::new();
        for shard in (offset..store.db.frontier_shards).step_by(usize::from(stride)) {
            if shards.len() >= 32 {
                check(shards.join_next().await);
            }
            let store = store.clone();
            let provider = provider.clone();
            shards.spawn(async move {
                let keys = store.db.due(shard, now(), 24).await?;
                for key in keys {
                    let Some((tenant, id)) = key
                        .strip_prefix("TENANT#")
                        .and_then(|key| key.split_once("#ATTEMPT#"))
                    else {
                        continue;
                    };
                    if sweep_attempt(&store, &provider, tenant, id).await.is_err() {
                        tracing::warn!(attempt_id = id, "reconciliation pending");
                    }
                }
                Ok::<_, anyhow::Error>(())
            });
        }
        while let Some(result) = shards.join_next().await {
            check(Some(result));
        }
    }
}

fn check(result: Option<Result<anyhow::Result<()>, tokio::task::JoinError>>) {
    if !matches!(result, Some(Ok(Ok(())))) {
        tracing::warn!("frontier query failed");
    }
}

async fn sweep_attempt(
    store: &Store,
    provider: &Provider,
    tenant: &str,
    id: &str,
) -> anyhow::Result<()> {
    let Some(attempt) = store.attempt(tenant, id).await? else {
        return Ok(());
    };
    let at = now();
    if attempt.due.is_none_or(|due| due > at) {
        return Ok(());
    }
    tracing::debug!(
        attempt_id = id,
        age_secs = at.saturating_sub(attempt.created),
        slot_held = attempt.slot_held,
        maximum_units = attempt.quote.maximum.0,
        "reconciliation frontier"
    );
    if attempt.phase != Phase::Reserved && attempt.provider == provider.name() {
        match provider.evidence(&attempt).await {
            Ok(Some(evidence)) => {
                let actor = (provider.name() == "bedrock").then_some("bedrock-cloudwatch");
                match store.observe_as(tenant, id, &evidence, actor).await {
                    Ok(()) if actor.is_some() => tracing::info!(
                        attempt_id = id,
                        provider_id = evidence.provider_id,
                        "applied trusted Bedrock evidence"
                    ),
                    Ok(()) => {}
                    Err(_) => {
                        tracing::warn!(attempt_id = id, "provider evidence could not be applied")
                    }
                }
            }
            Ok(None) => {}
            Err(_) => tracing::warn!(attempt_id = id, "provider evidence unavailable"),
        }
    }
    store.sweep_state(tenant, id).await?;
    Ok(())
}
