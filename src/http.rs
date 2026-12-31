use crate::{
    accounting::{AccountingError, Limits, Period},
    attempt::{Attempt, Cost, Evidence, Phase, Request as RequestRecord, ResultRecord, Usage},
    auth::{Auth, AuthError, Identity, valid_tenant},
    budget::{
        dynamo::digest,
        store::{PolicyCommand, Reservation, ReserveCommand, Store, StoreError, now},
    },
    config::Routing,
    provider::{Prompt, Provider},
    scheduler::{QueueError, Scheduler},
};
use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Path, Request, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use serde::{Deserialize, Serialize};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tower::ServiceBuilder;
use tower_http::timeout::TimeoutLayer;
use tracing::Instrument;
use uuid::Uuid;

const MAX_PROMPT: usize = 8192;

#[derive(Clone)]
pub struct App {
    pub metrics: Option<Arc<crate::metrics::Metrics>>,
    pub auth: Auth,
    pub store: Store,
    pub provider: Provider,
    pub routing: Arc<Routing>,
    pub scheduler: Scheduler,
    pub queue_timeout: Duration,
    pub provider_timeout: Duration,
    pub accepting: Arc<AtomicBool>,
}

pub fn routes(app: App) -> Router {
    Router::new()
        .route("/v1/inference", post(inference))
        .route("/v1/requests/{id}", get(status))
        .route("/v1/requests/{id}/retry", post(retry))
        .route(
            "/v1/admin/tenants/{tenant}/lanes/{lane}",
            put(policy).get(lane_status),
        )
        .route(
            "/v1/admin/tenants/{tenant}/lanes/{lane}/archive/{period}",
            post(archive),
        )
        .route(
            "/v1/admin/tenants/{tenant}/attempts/{id}/evidence",
            post(evidence),
        )
        .route(
            "/v1/admin/tenants/{tenant}/attempts/{id}/cancel",
            post(cancel),
        )
        .route(
            "/v1/admin/tenants/{tenant}/attempts/{id}/assume-maximum",
            post(assume_maximum),
        )
        .route("/v1/admin/model/reopen", post(reopen_model))
        .route_layer(middleware::from_fn_with_state(
            app.auth.clone(),
            authenticate,
        ))
        .layer(
            ServiceBuilder::new()
                .layer(TimeoutLayer::with_status_code(
                    StatusCode::REQUEST_TIMEOUT,
                    Duration::from_secs(30),
                ))
                .layer(DefaultBodyLimit::max(20 * 1024)),
        )
        .route("/healthz", get(|| async { StatusCode::OK }))
        .route(
            "/readyz",
            get(|State(app): State<App>| async move {
                if app.accepting.load(Ordering::Relaxed) {
                    StatusCode::OK
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                }
            }),
        )
        .with_state(app)
}

async fn authenticate(State(auth): State<Auth>, mut request: Request, next: Next) -> Response {
    match auth
        .authenticate(request.headers())
        .instrument(tracing::info_span!("authenticate"))
        .await
    {
        Ok(identity) => {
            request.extensions_mut().insert(identity);
            next.run(request).await
        }
        Err(AuthError::Invalid) => {
            Problem::new(StatusCode::UNAUTHORIZED, "credentials_invalid").into_response()
        }
        Err(AuthError::Forbidden) => Problem::forbidden().into_response(),
    }
}

#[derive(Debug)]
struct Problem {
    status: StatusCode,
    code: &'static str,
}

impl Problem {
    fn new(status: StatusCode, code: &'static str) -> Self {
        Self { status, code }
    }

    fn forbidden() -> Self {
        Self::new(StatusCode::FORBIDDEN, "tenant_or_scope_denied")
    }

    fn bad_request() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request")
    }

    fn missing() -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found")
    }

    fn json(error: JsonRejection) -> Self {
        Self::new(error.status(), "invalid_request_body")
    }
}

impl IntoResponse for Problem {
    fn into_response(self) -> Response {
        let mut response = (
            self.status,
            Json(serde_json::json!({"error":{"code":self.code}})),
        )
            .into_response();
        if self.status == StatusCode::TOO_MANY_REQUESTS {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        }
        if self.status == StatusCode::UNAUTHORIZED {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                header::HeaderValue::from_static("Bearer"),
            );
        }
        response
    }
}

impl From<StoreError> for Problem {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Missing => Self::missing(),
            StoreError::Idempotency => Self::new(StatusCode::CONFLICT, "idempotency_conflict"),
            StoreError::RetryDenied => Self::new(StatusCode::CONFLICT, "operation_ineligible"),
            StoreError::Closed => Self::new(StatusCode::SERVICE_UNAVAILABLE, "price_closed"),
            StoreError::ProviderQuota => Self::new(StatusCode::TOO_MANY_REQUESTS, "provider_quota"),
            StoreError::Evidence => Self::new(StatusCode::CONFLICT, "evidence_mismatch"),
            StoreError::Accounting(AccountingError::Budget) => {
                Self::new(StatusCode::TOO_MANY_REQUESTS, "budget_denied")
            }
            StoreError::Accounting(AccountingError::Slots) => {
                Self::new(StatusCode::TOO_MANY_REQUESTS, "concurrency_limited")
            }
            StoreError::Accounting(AccountingError::Stale) => {
                Self::new(StatusCode::CONFLICT, "generation_or_period_stale")
            }
            _ => {
                tracing::warn!("store unavailable");
                Self::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "admission_store_unavailable",
                )
            }
        }
    }
}

fn permit(app: &App, identity: &Identity, scope: &str) -> Result<(), Problem> {
    if identity.has(scope) && app.routing.tenants.contains_key(&identity.tenant) {
        return Ok(());
    }
    Err(Problem::forbidden())
}

fn admin(app: &App, identity: &Identity, tenant: &str) -> Result<(), Problem> {
    if !valid_tenant(tenant) || !app.routing.tenants.contains_key(tenant) {
        return Err(Problem::forbidden());
    }
    if (identity.tenant == tenant && identity.has("inference:admin"))
        || (identity.tenant == app.routing.operator_tenant && identity.has("inference:operator"))
    {
        return Ok(());
    }
    Err(Problem::forbidden())
}

async fn inference(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    headers: HeaderMap,
    body: Result<Json<Prompt>, JsonRejection>,
) -> Result<Response, Problem> {
    permit(&app, &identity, "inference:write")?;
    let key = headers.get_all("idempotency-key");
    let mut key = key.iter();
    let idempotency = key
        .next()
        .and_then(|value| value.to_str().ok())
        .filter(|value| {
            (1..=160).contains(&value.len()) && value.bytes().all(|c| c.is_ascii_graphic())
        })
        .ok_or_else(Problem::bad_request)?;
    if key.next().is_some() {
        return Err(Problem::bad_request());
    }
    let request = digest(&["v1", &identity.tenant, idempotency]);
    let Json(input) = body.map_err(Problem::json)?;
    submit(app, identity, request, input, None).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Retry {
    previous_attempt: String,
    prompt: String,
    max_tokens: u32,
}

async fn retry(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    Path(id): Path<String>,
    body: Result<Json<Retry>, JsonRejection>,
) -> Result<Response, Problem> {
    permit(&app, &identity, "inference:retry")?;
    let Json(body) = body.map_err(Problem::json)?;
    if !valid_request(&id) || !valid_attempt(&body.previous_attempt) {
        return Err(Problem::bad_request());
    }
    let input = Prompt {
        prompt: body.prompt,
        max_tokens: body.max_tokens,
    };
    submit(app, identity, id, input, Some(body.previous_attempt)).await
}

async fn submit(
    app: App,
    identity: Identity,
    id: String,
    input: Prompt,
    retry_of: Option<String>,
) -> Result<Response, Problem> {
    if input.prompt.len() > MAX_PROMPT || input.prompt.trim().is_empty() || input.max_tokens == 0 {
        return Err(Problem::bad_request());
    }
    let tenant = identity.tenant.clone();
    let scheduler = app.scheduler.clone();
    let max_wait = app.queue_timeout;
    let queued = Instant::now();
    let span = tracing::info_span!("inference", request_id = %id, provider = app.provider.name());
    let metrics = app.metrics.clone();
    let weight = app.routing.tenants[&tenant].weight;
    let response = match scheduler
        .run_inference(&tenant, max_wait, move |finished| {
            async move {
                let wait = queued.elapsed();
                let result = execute(&app, identity, id, input, retry_of, finished).await;
                tracing::debug!(
                    queue_ms = wait.as_secs_f64() * 1000.0,
                    elapsed_ms = queued.elapsed().as_secs_f64() * 1000.0,
                    http_status = result
                        .as_ref()
                        .map(|r| r.status())
                        .unwrap_or_else(|e| e.status)
                        .as_u16(),
                    "inference complete"
                );
                result
            }
            .instrument(span)
        })
        .await
    {
        Ok(response) => response,
        Err(QueueError::TenantRate) => {
            Err(Problem::new(StatusCode::TOO_MANY_REQUESTS, "tenant_rate"))
        }
        Err(QueueError::TenantFull) => Err(Problem::new(
            StatusCode::TOO_MANY_REQUESTS,
            "tenant_queue_full",
        )),
        Err(QueueError::GlobalFull) => Err(Problem::new(
            StatusCode::TOO_MANY_REQUESTS,
            "global_saturated",
        )),
        Err(QueueError::PredictedTimeout) => Err(Problem::new(
            StatusCode::TOO_MANY_REQUESTS,
            "admission_rejected",
        )),
        Err(QueueError::Expired) => {
            Err(Problem::new(StatusCode::TOO_MANY_REQUESTS, "queue_timeout"))
        }
        Err(QueueError::Closed) => Err(Problem::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "scheduler_unavailable",
        )),
    };
    if let Some(metrics) = metrics {
        let outcome = match &response {
            Ok(r) if r.status() == StatusCode::OK => "ok",
            Ok(r) if r.status() == StatusCode::ACCEPTED => "pending",
            Err(e) if e.code == "queue_timeout" => "queue_timeout",
            Err(e) if e.status == StatusCode::TOO_MANY_REQUESTS => "rejected",
            _ => "error",
        };
        metrics.response(weight, outcome);
    }
    response
}

async fn execute(
    app: &App,
    identity: Identity,
    id: String,
    input: Prompt,
    retry_of: Option<String>,
    finished: tokio::sync::oneshot::Sender<()>,
) -> Result<Response, Problem> {
    let tenant = &identity.tenant;
    let card = &app.store.card;
    let fingerprint = digest(&[
        "text-v1",
        app.provider.name(),
        &card.model,
        &card.region,
        &input.prompt,
        &input.max_tokens.to_string(),
    ]);
    if let Some(request) = app.store.request(tenant, &id).await? {
        if request.fingerprint != fingerprint {
            return Err(StoreError::Idempotency.into());
        }
        if retry_of.is_none() || request.canonical.is_some() {
            return logical_result(app, tenant, request).await;
        }
    } else if retry_of.is_some() {
        return Err(Problem::missing());
    }
    if !app.accepting.load(Ordering::Relaxed) {
        return Err(Problem::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "admissions_paused",
        ));
    }
    if input.max_tokens > card.max_output_tokens {
        return Err(Problem::bad_request());
    }
    // The stub counts locally. The reserve transaction already checks both
    // model fences atomically. Keep preflight before a remote count or retry.
    if !matches!(app.provider, Provider::Stub(_)) || retry_of.is_some() {
        app.store.enabled(&id).await?;
    }
    let input_bound = tokio::time::timeout(
        Duration::from_secs(3),
        app.provider
            .count(&input)
            .instrument(tracing::info_span!("count_input")),
    )
    .await
    .ok()
    .and_then(Result::ok)
    .ok_or_else(|| Problem::new(StatusCode::SERVICE_UNAVAILABLE, "input_bound_unavailable"))?;
    if input_bound > card.max_input_tokens {
        return Err(Problem::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "input_token_limit",
        ));
    }
    let quote = card
        .quote(now(), input_bound, input.max_tokens)
        .map_err(|_| Problem::from(StoreError::Closed))?;
    let (lane, grant) = app
        .routing
        .route(tenant, &id)
        .ok_or_else(Problem::forbidden)?;
    let start = Instant::now();
    let reservation = tokio::time::timeout(
        Duration::from_secs(4),
        app.store
            .reserve(ReserveCommand {
                tenant,
                request: &id,
                fingerprint: &fingerprint,
                lane,
                generation: grant.generation,
                quote,
                retry_of: retry_of.as_deref(),
                actor: &identity.sub,
            })
            .instrument(tracing::info_span!("reserve")),
    )
    .await;
    let reservation = match reservation {
        Ok(value) => value?,
        Err(_) => Reservation::Pending,
    };
    tracing::debug!(
        admission_ms = start.elapsed().as_secs_f64() * 1000.0,
        "admission read and write"
    );
    let mut funding = match reservation {
        Reservation::Existing(record) => return logical_result(app, tenant, record).await,
        Reservation::Pending => {
            return Ok(reply(
                StatusCode::ACCEPTED,
                &id,
                "admission_uncertain",
                None,
            ));
        }
        Reservation::Funded(attempt) => attempt,
    };
    let attempt_id = funding.attempt().id.clone();
    if !app.accepting.load(Ordering::Relaxed) {
        let _ = app.store.cancel(tenant, &attempt_id).await;
        return Ok(reply(StatusCode::ACCEPTED, &id, "pending", None));
    }
    let dispatch_start = Instant::now();
    let dispatch = app
        .store
        .mark_dispatch(&mut funding)
        .instrument(tracing::info_span!("mark_dispatch", attempt_id = %attempt_id))
        .await;
    tracing::debug!(
        dispatch_ms = dispatch_start.elapsed().as_secs_f64() * 1000.0,
        "dispatch write"
    );
    let attempt = funding.attempt();
    if matches!(dispatch, Err(StoreError::ProviderQuota)) {
        app.store.cancel(tenant, &attempt.id).await?;
        return Err(StoreError::ProviderQuota.into());
    }
    if !matches!(dispatch, Ok(true)) {
        // If dispatch never committed, release the reservation now. A late
        // dispatch CAS and cancellation cannot both win. A committed or
        // ambiguous dispatch is deliberately ineligible for cancellation.
        if let Err(error) = app.store.cancel(tenant, &attempt.id).await {
            tracing::warn!(attempt_id = %attempt.id, %error, "dispatch unresolved, retaining hold");
        }
    } else {
        let started = Instant::now();
        let observation = tokio::time::timeout(
            app.provider_timeout,
            app.provider
                .invoke(attempt, input)
                .instrument(tracing::info_span!("provider_invoke", attempt_id = %attempt.id)),
        )
        .await;
        if let Some(metrics) = &app.metrics {
            metrics.invocation(
                app.routing.tenants[tenant].weight,
                started.elapsed().as_secs_f64(),
            );
        }
        let observed = matches!(&observation, Ok(Ok(_)));
        tracing::debug!(attempt_id = %attempt.id, provider_ms = started.elapsed().as_secs_f64() * 1000.0, observed, "provider outcome");
        match observation {
            Ok(Ok(evidence)) => {
                // End the local execution slot only on correlated, terminal
                // evidence. Durable holds and the client still await settlement.
                if evidence.ended
                    && evidence.correlation == attempt.id
                    && !evidence.contract_violation
                {
                    let _ = finished.send(());
                }
                let settle_start = Instant::now();
                let settlement = app
                    .store
                    .settle_dispatch(&funding, &evidence)
                    .instrument(tracing::info_span!("settle", attempt_id = %attempt.id))
                    .await;
                tracing::debug!(
                    settle_ms = settle_start.elapsed().as_secs_f64() * 1000.0,
                    "settlement write"
                );
                if let Ok(Some(result)) = settlement {
                    // The canonical result was part of the acknowledged transaction.
                    return Ok(reply(StatusCode::OK, &id, "completed", Some(result)));
                }
                if settlement.is_err() {
                    tracing::warn!(attempt_id = %attempt.id, "settlement pending");
                    // A known response remains in this worker for a few bounded durable retries.
                    for delay in [25, 100, 400] {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        if app
                            .store
                            .observe(tenant, &attempt.id, &evidence)
                            .instrument(tracing::info_span!("settle", attempt_id = %attempt.id))
                            .await
                            .is_ok()
                        {
                            break;
                        }
                    }
                }
            }
            _ => {
                let _ = app.store.mark_ambiguous(tenant, &attempt.id).await;
            }
        }
    }
    if let Ok(Some(request)) = app.store.request(tenant, &id).await
        && let Ok(response) = logical_result(app, tenant, request).await
    {
        return Ok(response);
    }
    Ok(reply(StatusCode::ACCEPTED, &id, "pending", None))
}

fn valid_request(id: &str) -> bool {
    id.len() == 64
        && id
            .bytes()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
}

fn valid_attempt(id: &str) -> bool {
    Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id)
}

async fn logical_result(
    app: &App,
    tenant: &str,
    record: RequestRecord,
) -> Result<Response, Problem> {
    if let Some(result) = record.canonical {
        return Ok(reply(StatusCode::OK, &record.id, "completed", Some(result)));
    }
    let latest = match record.attempts.last() {
        Some(id) => app.store.attempt(tenant, id).await?,
        None => None,
    };
    let (status, label) = match latest {
        Some(attempt) if attempt.mismatch => (StatusCode::BAD_GATEWAY, "usage_bound_breach"),
        Some(attempt) if !attempt.slot_held && attempt.cost == Cost::ProvenZero => {
            (StatusCode::BAD_GATEWAY, "zero_charge")
        }
        Some(attempt)
            if attempt.phase == Phase::Terminal && matches!(attempt.cost, Cost::Charged { .. }) =>
        {
            (StatusCode::BAD_GATEWAY, "charged_without_result")
        }
        _ => (StatusCode::ACCEPTED, "pending"),
    };
    if status == StatusCode::BAD_GATEWAY
        && let Some(current) = app.store.request(tenant, &record.id).await?
    {
        // Settlement can commit between the original request read and the attempt read.
        if let Some(result) = current.canonical {
            return Ok(reply(StatusCode::OK, &record.id, "completed", Some(result)));
        }
        if current.attempts != record.attempts {
            return Ok(reply(StatusCode::ACCEPTED, &record.id, "pending", None));
        }
    }
    Ok(reply(status, &record.id, label, None))
}

fn reply(status: StatusCode, id: &str, state: &str, result: Option<ResultRecord>) -> Response {
    let location = format!("/v1/requests/{id}");
    let body =
        serde_json::json!({"request_id":id,"status_url":location,"state":state,"result":result});
    (
        status,
        [
            (header::LOCATION, location),
            (header::CACHE_CONTROL, "no-store".into()),
        ],
        Json(body),
    )
        .into_response()
}

#[derive(Serialize)]
struct AttemptStatus {
    attempt_id: String,
    phase: Phase,
    cost: Cost,
    slot_held: bool,
    usage: Option<Usage>,
    quote_units: u64,
    period: Period,
    provider: String,
    cost_observed_at: Option<u64>,
    execution_ended_at: Option<u64>,
    mismatch: bool,
}

impl From<Attempt> for AttemptStatus {
    fn from(attempt: Attempt) -> Self {
        Self {
            attempt_id: attempt.id,
            phase: attempt.phase,
            cost: attempt.cost,
            slot_held: attempt.slot_held,
            usage: attempt.usage,
            quote_units: attempt.quote.maximum.0,
            period: attempt.period,
            provider: attempt.provider,
            cost_observed_at: attempt.cost_observed_at,
            execution_ended_at: attempt.execution_ended_at,
            mismatch: attempt.mismatch,
        }
    }
}

async fn status(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    Path(id): Path<String>,
) -> Result<Response, Problem> {
    permit(&app, &identity, "inference:read")?;
    if !valid_request(&id) {
        return Err(Problem::missing());
    }
    let record = app
        .store
        .request(&identity.tenant, &id)
        .await?
        .ok_or_else(Problem::missing)?;
    let mut attempts = Vec::new();
    for attempt in record.attempts {
        attempts.push(AttemptStatus::from(
            app.store
                .attempt(&identity.tenant, &attempt)
                .await?
                .ok_or_else(Problem::missing)?,
        ));
    }
    let body = serde_json::json!({"request_id":id, "canonical_attempt_id":record.canonical.map(|result| result.attempt_id), "attempts":attempts});
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(body)).into_response())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    generation: u64,
    budget_units: u64,
    slots: u32,
    #[serde(default)]
    advance_generation: bool,
}

async fn policy(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    Path((tenant, lane)): Path<(String, u32)>,
    body: Result<Json<Policy>, JsonRejection>,
) -> Result<impl IntoResponse, Problem> {
    admin(&app, &identity, &tenant)?;
    let Json(body) = body.map_err(Problem::json)?;
    let grant = app.routing.tenants[&tenant]
        .lanes
        .get(lane as usize)
        .ok_or_else(Problem::missing)?;
    if body.budget_units > grant.budget_units || body.slots > grant.slots {
        return Err(Problem::new(StatusCode::CONFLICT, "grant_ceiling_exceeded"));
    }
    let account = app
        .store
        .policy(PolicyCommand {
            tenant: &tenant,
            lane,
            generation: body.generation,
            limits: Limits::new(body.budget_units, body.slots),
            advance: body.advance_generation,
            actor: &identity.sub,
        })
        .instrument(tracing::info_span!("reserve"))
        .await?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(account)))
}

async fn lane_status(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    Path((tenant, lane)): Path<(String, u32)>,
) -> Result<impl IntoResponse, Problem> {
    admin(&app, &identity, &tenant)?;
    let pk = crate::budget::dynamo::lane_key(&tenant, lane);
    let row = app
        .store
        .db
        .get::<crate::accounting::Account>(&pk)
        .await
        .map_err(StoreError::from)?
        .ok_or_else(Problem::missing)?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(row.data)))
}

async fn archive(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    Path((tenant, lane, period)): Path<(String, u32, u64)>,
) -> Result<StatusCode, Problem> {
    admin(&app, &identity, &tenant)?;
    app.store.archive(&tenant, lane, Period(period)).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn evidence(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    Path((tenant, id)): Path<(String, String)>,
    body: Result<Json<Evidence>, JsonRejection>,
) -> Result<StatusCode, Problem> {
    admin(&app, &identity, &tenant)?;
    if !identity.has("inference:evidence") || !valid_attempt(&id) {
        return Err(Problem::forbidden());
    }
    let attempt = app
        .store
        .attempt(&tenant, &id)
        .await?
        .ok_or_else(Problem::missing)?;
    if attempt.provider != "stub" {
        return Err(Problem::new(
            StatusCode::FORBIDDEN,
            "trusted_provider_evidence_required",
        ));
    }
    let Json(evidence) = body.map_err(Problem::json)?;
    app.store
        .observe_as(&tenant, &id, &evidence, Some(&identity.sub))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn cancel(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    Path((tenant, id)): Path<(String, String)>,
) -> Result<StatusCode, Problem> {
    admin(&app, &identity, &tenant)?;
    if !valid_attempt(&id) {
        return Err(Problem::bad_request());
    }
    app.store.cancel(&tenant, &id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Adjustment {
    audit_reference: String,
}

async fn assume_maximum(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    Path((tenant, id)): Path<(String, String)>,
    body: Result<Json<Adjustment>, JsonRejection>,
) -> Result<StatusCode, Problem> {
    admin(&app, &identity, &tenant)?;
    let Json(body) = body.map_err(Problem::json)?;
    if !valid_attempt(&id)
        || !(1..=160).contains(&body.audit_reference.len())
        || !body.audit_reference.bytes().all(|c| c.is_ascii_graphic())
    {
        return Err(Problem::bad_request());
    }
    app.store
        .assume_maximum(&tenant, &id, &identity.sub, &body.audit_reference)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReopenModel {
    triggering_attempt: String,
    audit_reference: String,
}

async fn reopen_model(
    State(app): State<App>,
    Extension(identity): Extension<Identity>,
    body: Result<Json<ReopenModel>, JsonRejection>,
) -> Result<StatusCode, Problem> {
    if identity.tenant != app.routing.operator_tenant
        || !identity.has("inference:operator")
        || !identity.has("inference:evidence")
    {
        return Err(Problem::forbidden());
    }
    let Json(body) = body.map_err(Problem::json)?;
    if !valid_attempt(&body.triggering_attempt)
        || !(1..=160).contains(&body.audit_reference.len())
        || !body.audit_reference.bytes().all(|ch| ch.is_ascii_graphic())
    {
        return Err(Problem::bad_request());
    }
    app.store
        .reopen(
            &body.triggering_attempt,
            &identity.sub,
            &body.audit_reference,
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
