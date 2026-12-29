use anyhow::{Context, bail, ensure};
use aws_config::{BehaviorVersion, Region, timeout::TimeoutConfig};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, GlobalSecondaryIndex, KeySchemaElement, KeyType, Projection,
    ProjectionType, ScalarAttributeType,
};
use rust_inference_gateway::{
    auth::Auth,
    budget::{
        dynamo::{DEFAULT_SHARDS, Dynamo, FRONTIER},
        store::{LiveQuota, PolicyCommand, Store, now},
    },
    config::Routing,
    http::{App, routes},
    pricing::PriceCard,
    provider::{Provider, stub},
    reconcile,
    scheduler::Scheduler,
    telemetry::Telemetry,
};
use std::{
    env,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::net::TcpListener;

fn required(name: &str) -> anyhow::Result<String> {
    env::var(name).with_context(|| format!("{name} is required"))
}

fn configured(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.into())
}

fn flag(name: &str) -> bool {
    env::var(name).is_ok_and(|value| value == "1")
}

fn milliseconds(name: &str, default: u64, maximum: u64) -> anyhow::Result<Duration> {
    let value = configured(name, &default.to_string())
        .parse::<u64>()
        .with_context(|| format!("invalid {name}"))?;
    ensure!(
        (1..=maximum).contains(&value),
        "{name} outside allowed range"
    );
    Ok(Duration::from_millis(value))
}

fn json_file<T: serde::de::DeserializeOwned>(name: &str) -> anyhow::Result<T> {
    if let Ok(contents) = env::var(format!("{name}_JSON")) {
        return serde_json::from_str(&contents).with_context(|| format!("parsing {name}_JSON"));
    }
    let file = required(name)?;
    serde_json::from_slice(&std::fs::read(&file).with_context(|| format!("reading {file}"))?)
        .with_context(|| format!("parsing {file}"))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let role = env::args().nth(1).unwrap_or_else(|| "gateway".into());
    let _telemetry = Telemetry::init(&role)?;
    let local = flag("LOCAL_MODE");
    if role == "stub" {
        return serve_stub(local).await;
    }
    let card: PriceCard = json_file("PRICE_CARD")?;
    let region = configured("AWS_REGION", "us-east-1");
    ensure!(
        card.region == region
            && !card.version.is_empty()
            && card.version.len() <= 80
            && !card.provenance.is_empty()
            && card.activates_at < card.expires_at
            && (1..=300).contains(&card.quote_ttl_seconds)
            && card.max_input_tokens > 0
            && card.max_output_tokens > 0
            && card
                .price
                .cost(card.max_input_tokens, card.max_output_tokens)
                .is_ok(),
        "invalid price card"
    );
    let config = aws_config::defaults(BehaviorVersion::latest())
        .region(Region::new(region))
        .timeout_config(
            TimeoutConfig::builder()
                .operation_timeout(Duration::from_secs(6))
                .operation_attempt_timeout(Duration::from_secs(2))
                .build(),
        )
        .load()
        .await;
    let mut dynamo_config = aws_sdk_dynamodb::config::Builder::from(&config);
    if let Ok(endpoint) = env::var("DYNAMODB_ENDPOINT") {
        ensure!(local, "DYNAMODB_ENDPOINT requires LOCAL_MODE=1");
        dynamo_config = dynamo_config.endpoint_url(endpoint).credentials_provider(
            aws_sdk_dynamodb::config::Credentials::new("local", "local", None, None, "local"),
        );
    }
    let frontier_shards: u16 =
        configured("FRONTIER_SHARDS", &DEFAULT_SHARDS.to_string()).parse()?;
    ensure!(
        (1..=4096).contains(&frontier_shards),
        "invalid frontier shard count"
    );
    let db = Dynamo {
        client: aws_sdk_dynamodb::Client::from_conf(dynamo_config.build()),
        table: required("TABLE_NAME")?,
        frontier_shards,
    };
    let provider = match configured("PROVIDER", "stub").as_str() {
        "stub" => Provider::Stub(stub::Client::new(required("STUB_URL")?, service_token()?)?),
        "bedrock" => live_provider(&config, &card, local, &role)?,
        _ => bail!("unsupported provider"),
    };
    let provider_timeout = milliseconds("PROVIDER_TIMEOUT_MS", 1200, 8000)?;
    let live_quota = if provider.name() == "bedrock" {
        let quota: LiveQuota = json_file("LIVE_QUOTA")?;
        ensure!(
            quota.requests_per_minute > 0
                && quota.tokens_per_minute > 0
                && quota.tokens_per_day > 0
                && quota.output_token_weight > 0,
            "invalid live quota"
        );
        Some(quota)
    } else {
        None
    };
    let store = Store {
        lane_hints: Default::default(),
        db,
        card,
        provider: provider.name().into(),
        dispatch_timeout_secs: provider_timeout.as_secs().max(1),
        live_quota,
    };
    match role.as_str() {
        "init-local" => {
            ensure!(
                local && env::var("DYNAMODB_ENDPOINT").is_ok(),
                "init-local requires a DynamoDB Local endpoint"
            );
            let routing: Routing = json_file("ROUTING_FILE")?;
            routing.validate()?;
            // The local bootstrap is re-entrant. Existing lanes are skipped,
            // schema and card are compared, and no provider is invoked.
            for step in 0..3 {
                match bootstrap_local(&store, &routing).await {
                    Ok(()) => break,
                    Err(error) if step < 2 && bootstrap_transient(&error) => {
                        tracing::warn!(step, "local bootstrap uncertain, checking durable state");
                        tokio::time::sleep(Duration::from_millis(100 << step)).await;
                    }
                    Err(error) => return Err(error.context("initializing local ledger")),
                }
            }
        }
        "reconciler" => {
            store.register_schema().await?;
            let offset: u16 = configured("RECONCILE_OFFSET", "0").parse()?;
            let stride: u16 = configured("RECONCILE_STRIDE", "1").parse()?;
            ensure!(
                stride > offset && stride <= frontier_shards,
                "invalid reconciler shard assignment"
            );
            let worker = tokio::spawn(reconcile::sweep(store, provider, offset, stride));
            shutdown_signal().await;
            worker.abort();
        }
        "gateway" => {
            store.register_schema().await?;
            store.register_card().await?;
            let routing: Routing = json_file("ROUTING_FILE")?;
            routing.validate()?;
            let adaptive = match configured("ADAPTIVE_ADMISSION", "1").as_str() {
                "1" => true,
                "0" => false,
                _ => anyhow::bail!("ADAPTIVE_ADMISSION must be 0 or 1"),
            };
            let scheduler = if routing.elastic_borrowing && routing.tenants.len() > 2 {
                ensure!(
                    routing.reserved_workers == 0,
                    "weighted borrowing cannot use a reserved pool"
                );
                Scheduler::weighted_elastic(
                    routing.capacity(),
                    routing.shared_workers,
                    routing.shared_queue,
                    adaptive,
                )?
            } else if routing.elastic_borrowing {
                ensure!(
                    routing.shared_workers == 2 && routing.reserved_workers == 0,
                    "elastic borrowing requires exactly two shared workers and no reserved pool"
                );
                Scheduler::elastic(routing.capacity(), routing.shared_queue, adaptive)?
            } else {
                Scheduler::with_admission(
                    routing.capacity(),
                    routing.shared_workers,
                    routing.reserved_workers,
                    routing.shared_queue,
                    adaptive,
                )
            };
            tracing::debug!(target: "capacity", elastic=routing.elastic_borrowing, workers=routing.shared_workers, adaptive, limits=?routing.tenants.values().map(|t|t.max_active).collect::<Vec<_>>(), "worker policy");
            tracing::debug!(target: "tiers", elastic=routing.elastic_borrowing, workers=routing.shared_workers, adaptive,
                weights=?routing.tenants.values().map(|t| t.weight).collect::<Vec<_>>(),
                limits=?routing.tenants.values().map(|t| t.max_active).collect::<Vec<_>>(), "policy");
            let auth = Auth::new(
                &required("JWT_ISSUER")?,
                &required("JWT_AUDIENCE")?,
                required("JWKS_URL")?,
                local,
            )?;
            let accepting = Arc::new(AtomicBool::new(!flag("ADMISSIONS_DISABLED")));
            let metrics = match env::var("METRICS_LISTEN") {
                Ok(addr) => Some(
                    rust_inference_gateway::metrics::Metrics::serve(
                        addr.parse()?,
                        scheduler.clone(),
                    )
                    .await?,
                ),
                Err(env::VarError::NotPresent) => None,
                Err(e) => return Err(e.into()),
            };
            let app = App {
                metrics,
                auth,
                store,
                provider,
                routing: Arc::new(routing),
                scheduler: scheduler.clone(),
                provider_timeout,
                queue_timeout: milliseconds("QUEUE_TIMEOUT_MS", 150, 3000)?,
                accepting: accepting.clone(),
            };
            let listener = TcpListener::bind(configured("LISTEN", "127.0.0.1:8080")).await?;
            tracing::info!(listen = %listener.local_addr()?, ready_at = now(), "gateway listening");
            axum::serve(listener, routes(app))
                .with_graceful_shutdown(async move {
                    shutdown_signal().await;
                    accepting.store(false, Ordering::Relaxed);
                    tracing::info!("gateway draining");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                })
                .await?;
            if tokio::time::timeout(Duration::from_secs(35), scheduler.drain())
                .await
                .is_err()
            {
                tracing::warn!("drain deadline reached");
            }
        }
        _ => bail!("use gateway, reconciler, stub, or init-local"),
    }
    Ok(())
}

#[cfg(feature = "live-bedrock")]
fn live_provider(
    config: &aws_config::SdkConfig,
    card: &PriceCard,
    local: bool,
    role: &str,
) -> anyhow::Result<Provider> {
    use rust_inference_gateway::provider::{bedrock, bedrock_logs::InvocationLogs};
    let local_drill = flag("BEDROCK_DRILL_LOCAL");
    if local_drill {
        #[cfg(not(feature = "bedrock-drill"))]
        bail!("local Bedrock recovery requires a build with --features bedrock-drill");
        #[cfg(feature = "bedrock-drill")]
        {
            ensure!(local, "local Bedrock recovery requires LOCAL_MODE=1");
            loopback_endpoint("DYNAMODB_ENDPOINT")?;
            let listener: std::net::SocketAddr = configured("LISTEN", "127.0.0.1:8080").parse()?;
            ensure!(
                listener.ip().is_loopback(),
                "local Bedrock recovery requires a loopback listener"
            );
        }
    } else {
        ensure!(
            !local && flag("ENABLE_LIVE_BEDROCK"),
            "live Bedrock requires ENABLE_LIVE_BEDROCK=1 outside LOCAL_MODE"
        );
    }
    ensure!(
        card.model == bedrock::NOVA_MICRO
            && card.max_output_tokens <= 1024
            && card.max_input_tokens <= 8192
            && card.provenance.starts_with("https://")
            && card.price.input.units.0 > 0
            && card.price.output.units.0 > 0
            && card.expires_at.saturating_sub(card.activates_at) <= 31 * 86_400,
        "live Nova Micro requires a verified dated price card and bounded text caps"
    );
    #[cfg(feature = "bedrock-drill")]
    let mock_runtime = local_drill
        .then(|| local_aws_config(config, "BEDROCK_DRILL_RUNTIME_URL"))
        .transpose()?;
    #[cfg(feature = "bedrock-drill")]
    let config_for_runtime = mock_runtime.as_ref().unwrap_or(config);
    #[cfg(not(feature = "bedrock-drill"))]
    let config_for_runtime = config;

    let logs = if role == "reconciler" {
        #[cfg(feature = "bedrock-drill")]
        let mock_logs = local_drill
            .then(|| local_aws_config(config, "BEDROCK_DRILL_LOGS_URL"))
            .transpose()?;
        #[cfg(feature = "bedrock-drill")]
        let config = mock_logs.as_ref().unwrap_or(config);
        Some(InvocationLogs::new(
            config,
            required("BEDROCK_INVOCATION_LOG_GROUP")?,
            &required("BEDROCK_GATEWAY_ROLE_ARN")?,
        )?)
    } else {
        None
    };
    let client = bedrock::Client::new(config_for_runtime, logs);
    if flag("BEDROCK_DRILL_DROP_RESPONSE") {
        #[cfg(feature = "bedrock-drill")]
        {
            let address: std::net::SocketAddr = configured("LISTEN", "127.0.0.1:8080").parse()?;
            ensure!(
                role == "gateway"
                    && address.ip().is_loopback()
                    && (local_drill || flag("APPROVED_LIVE")),
                "Bedrock recovery injection requires an approved loopback sandbox gateway"
            );
            return Ok(Provider::Bedrock(client.drop_response_for_drill()));
        }
        #[cfg(not(feature = "bedrock-drill"))]
        bail!("Bedrock recovery injection requires a build with --features bedrock-drill");
    }
    Ok(Provider::Bedrock(client))
}

#[cfg(feature = "bedrock-drill")]
fn loopback_endpoint(name: &str) -> anyhow::Result<String> {
    let endpoint = required(name)?;
    let url = reqwest::Url::parse(&endpoint)?;
    ensure!(
        url.scheme() == "http"
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.host_str() == Some("127.0.0.1"),
        "{name} must be a loopback HTTP endpoint"
    );
    Ok(endpoint)
}

#[cfg(feature = "bedrock-drill")]
fn local_aws_config(
    config: &aws_config::SdkConfig,
    endpoint: &str,
) -> anyhow::Result<aws_config::SdkConfig> {
    use aws_sdk_dynamodb::config::{Credentials, SharedCredentialsProvider};

    Ok(config
        .to_builder()
        .credentials_provider(SharedCredentialsProvider::new(Credentials::new(
            "local", "local", None, None, "drill",
        )))
        .endpoint_url(loopback_endpoint(endpoint)?)
        .build())
}

#[cfg(not(feature = "live-bedrock"))]
fn live_provider(
    _: &aws_config::SdkConfig,
    _: &PriceCard,
    _: bool,
    _: &str,
) -> anyhow::Result<Provider> {
    bail!("the Bedrock adapter requires a build with --features live-bedrock")
}

fn service_token() -> anyhow::Result<String> {
    let token = required("STUB_TOKEN")?;
    ensure!(token.len() >= 24, "STUB_TOKEN must be at least 24 bytes");
    Ok(token)
}

async fn serve_stub(local: bool) -> anyhow::Result<()> {
    let journal = PathBuf::from(required("STUB_JOURNAL")?);
    tokio::fs::create_dir_all(&journal).await?;
    ensure!(
        !flag("STUB_SCRIPT") || local || flag("ENABLE_SANDBOX_FAULTS"),
        "scripted faults require an isolated stub sandbox"
    );
    let service = stub::Stub {
        journal,
        token: service_token()?,
        scripted: flag("STUB_SCRIPT"),
        delay: milliseconds("STUB_DELAY_MS", 15, 8000)?,
        tenant_a: configured("STUB_NOISY_TENANT", "a"),
    };
    let listener = TcpListener::bind(configured("LISTEN", "127.0.0.1:8081")).await?;
    axum::serve(listener, stub::routes(service))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut signal = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = signal.recv() => {},
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

fn bootstrap_transient(error: &anyhow::Error) -> bool {
    use aws_sdk_dynamodb::{
        error::SdkError,
        operation::{create_table::CreateTableError, get_item::GetItemError},
    };
    use rust_inference_gateway::budget::{dynamo::WriteError, store::StoreError};
    error.chain().any(|source| {
        matches!(
            source.downcast_ref::<WriteError>(),
            Some(WriteError::Unknown)
        ) || matches!(
            source.downcast_ref::<StoreError>(),
            Some(StoreError::Uncertain)
        ) || matches!(
            source.downcast_ref::<SdkError<CreateTableError>>(),
            Some(SdkError::TimeoutError(_))
        ) || matches!(
            source.downcast_ref::<SdkError<GetItemError>>(),
            Some(SdkError::TimeoutError(_))
        )
    })
}

async fn bootstrap_local(store: &Store, routing: &Routing) -> anyhow::Result<()> {
    init_local(&store.db).await?;
    store.register_schema().await?;
    store.register_card().await?;
    for (tenant, route) in &routing.tenants {
        for (lane, grant) in route.lanes.iter().enumerate() {
            let pk = rust_inference_gateway::budget::dynamo::lane_key(tenant, lane.try_into()?);
            if store
                .db
                .get::<rust_inference_gateway::accounting::Account>(&pk)
                .await?
                .is_none()
            {
                store
                    .policy(PolicyCommand {
                        tenant,
                        lane: lane.try_into()?,
                        generation: 1,
                        limits: grant.limits(),
                        advance: false,
                        actor: "local-bootstrap",
                    })
                    .await?;
            }
        }
    }

    Ok(())
}

async fn init_local(db: &Dynamo) -> anyhow::Result<()> {
    fn attribute(key: &str) -> anyhow::Result<AttributeDefinition> {
        Ok(AttributeDefinition::builder()
            .attribute_name(key)
            .attribute_type(ScalarAttributeType::S)
            .build()?)
    }
    fn key(name: &str, kind: KeyType) -> anyhow::Result<KeySchemaElement> {
        Ok(KeySchemaElement::builder()
            .attribute_name(name)
            .key_type(kind)
            .build()?)
    }
    let result = db
        .client
        .create_table()
        .table_name(&db.table)
        .billing_mode(BillingMode::PayPerRequest)
        .attribute_definitions(attribute("pk")?)
        .attribute_definitions(attribute("frontier_pk")?)
        .attribute_definitions(attribute("deadline")?)
        .key_schema(key("pk", KeyType::Hash)?)
        .global_secondary_indexes(
            GlobalSecondaryIndex::builder()
                .index_name(FRONTIER)
                .key_schema(key("frontier_pk", KeyType::Hash)?)
                .key_schema(key("deadline", KeyType::Range)?)
                .projection(
                    Projection::builder()
                        .projection_type(ProjectionType::KeysOnly)
                        .build(),
                )
                .build()?,
        )
        .send()
        .await;
    if let Err(error) = result
        && !error
            .as_service_error()
            .is_some_and(|e| e.is_resource_in_use_exception())
    {
        return Err(error.into());
    }
    Ok(())
}
