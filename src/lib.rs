pub mod api;
pub mod db;
pub mod domain;
pub mod metrics;
pub mod middleware;
pub mod providers;
pub mod rate_limit;
pub mod workers;

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderValue, StatusCode, header::CONTENT_TYPE},
    middleware::from_fn_with_state,
    response::IntoResponse,
    routing::{delete, get, post, put},
};
use metrics::MetricsRegistry;
use middleware::AuthConfig;
use providers::AcquirerRouter;
use rate_limit::RateLimiter;
use serde_json::{Value, json};
use sqlx::PgPool;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub bank_client: AcquirerRouter,
    pub bank_webhook_secret: Option<String>,
    pub rate_limiter: RateLimiter,
    pub auth_config: AuthConfig,
    pub platform_fee_bps: i64,
    pub metrics: MetricsRegistry,
}

pub fn build_router(state: AppState) -> Router {
    let v1_routes = Router::new()
        .route(
            "/v1/payments",
            get(api::list_payments).post(api::create_payment),
        )
        .route("/v1/payments/{id}", get(api::get_payment))
        .route("/v1/payments/{id}/capture", post(api::capture_payment))
        .route("/v1/payments/{id}/refund", post(api::refund_payment))
        .route("/v1/payments/{id}/void", post(api::void_payment))
        .route("/v1/payments/{id}/captures", get(api::get_payment_captures))
        .route("/v1/payments/{id}/refunds", get(api::get_payment_refunds))
        .route("/v1/payments/{id}/ledger", get(api::get_payment_ledger))
        .route("/v1/payments/{id}/outbox", get(api::get_payment_outbox))
        .route("/v1/outbox", get(api::list_outbox_events))
        .route("/v1/outbox/{id}/replay", post(api::replay_outbox_event))
        .route("/v1/accounts/{id}/balance", get(api::get_account_balance))
        .route(
            "/v1/merchants/{merchant_id}/balances",
            get(api::get_merchant_balances),
        )
        .route(
            "/v1/merchants/{merchant_id}/payouts",
            get(api::list_merchant_payouts).post(api::create_merchant_payout),
        )
        .route(
            "/v1/merchants/{merchant_id}/webhook",
            put(api::upsert_merchant_webhook),
        )
        .route(
            "/v1/api-keys",
            get(api::list_api_keys).post(api::create_api_key),
        )
        .route("/v1/api-keys/{id}", delete(api::revoke_api_key))
        .route("/v1/audit-logs", get(api::list_audit_logs))
        .route_layer(from_fn_with_state(
            state.clone(),
            middleware::rate_limit_requests,
        ))
        .route_layer(from_fn_with_state(
            state.clone(),
            middleware::require_api_key,
        ));

    Router::new()
        .route("/health", get(health_check))
        .route("/ready", get(readiness_check))
        .route("/metrics", get(prometheus_metrics))
        .route("/v1/webhooks/bank", post(api::handle_bank_webhook))
        .merge(v1_routes)
        .layer(from_fn_with_state(
            state.clone(),
            middleware::request_tracing,
        ))
        .with_state(state)
}

async fn health_check() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "PaymentGateway" }))
}

async fn prometheus_metrics(State(state): State<AppState>) -> impl IntoResponse {
    let mut resp = state.metrics.render_prometheus().into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    resp
}

async fn readiness_check(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let pg_ok = sqlx::query_scalar!("SELECT 1 AS \"ok!\"")
        .fetch_one(&state.pool)
        .await
        .is_ok();
    let redis_ok = state.rate_limiter.ping().await.is_ok();

    let ready = pg_ok && redis_ok;
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    (
        status,
        Json(json!({
            "status": if ready { "ready" } else { "not_ready" },
            "postgres": if pg_ok { "ok" } else { "error" },
            "redis": if redis_ok { "ok" } else { "error" },
        })),
    )
}
