mod api;
mod db;
mod domain;
mod providers;
mod workers;
use axum::{
    Json, Router,
    routing::{get, post, put},
};
use providers::MockBankClient;
use serde_json::{Value, json};
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::env;
use tokio::sync::watch;

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub bank_client: MockBankClient,
    pub platform_fee_bps: i64,
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt::init();

    let db_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let mock_bank_url =
        env::var("MOCK_BANK_URL").unwrap_or_else(|_| "http://localhost:4000".to_string());
    let platform_fee_bps = env::var("PLATFORM_FEE_BPS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .map(|bps| bps.clamp(0, 5_000))
        .unwrap_or(200);

    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&db_url)
        .await
        .expect("Failed to connect to PostgreSQL");

    tracing::info!("Connected to PostgreSQL");

    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .expect("Failed to run database migrations");

    let bank_client = MockBankClient::new(mock_bank_url);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let reconciliation_handle = tokio::spawn(workers::reconciliation::run(
        pool.clone(),
        bank_client.clone(),
        workers::reconciliation::ReconciliationConfig::from_env(),
        shutdown_rx.clone(),
    ));

    let outbox_handle = tokio::spawn(workers::outbox::run(
        pool.clone(),
        workers::outbox::OutboxConfig::from_env(),
        shutdown_rx,
    ));

    let state = AppState {
        pool,
        bank_client,
        platform_fee_bps,
    };

    let app = Router::new()
        .route("/health", get(health_check))
        .route("/v1/payments", post(api::create_payment))
        .route("/v1/payments/{id}", get(api::get_payment))
        .route("/v1/payments/{id}/capture", post(api::capture_payment))
        .route("/v1/payments/{id}/refund", post(api::refund_payment))
        .route("/v1/payments/{id}/ledger", get(api::get_payment_ledger))
        .route("/v1/payments/{id}/outbox", get(api::get_payment_outbox))
        .route("/v1/accounts/{id}/balance", get(api::get_account_balance))
        .route(
            "/v1/merchants/{merchant_id}/balances",
            get(api::get_merchant_balances),
        )
        .route(
            "/v1/merchants/{merchant_id}/webhook",
            put(api::upsert_merchant_webhook),
        )
        .with_state(state);

    let port = env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let addr = format!("0.0.0.0:{}", port);
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();

    tracing::info!("PaymentGateway listening on http://{}", addr);

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            tokio::signal::ctrl_c()
                .await
                .expect("Failed to install Ctrl+C handler");
            tracing::info!("Shutting down gracefully...");
        })
        .await
        .unwrap();

    let _ = shutdown_tx.send(true);
    if let Err(e) = reconciliation_handle.await {
        tracing::error!("Reconciliation worker failed on shutdown: {e:?}");
    }
    if let Err(e) = outbox_handle.await {
        tracing::error!("Outbox worker failed on shutdown: {e:?}");
    }
}

async fn health_check() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "PaymentGateway" }))
}
