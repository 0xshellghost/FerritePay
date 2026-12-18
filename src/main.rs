mod api;
mod db;
mod domain;
mod providers;
mod workers;
use axum::{
    Json, Router,
    routing::{get, post},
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
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt::init();

    let db_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let mock_bank_url =
        env::var("MOCK_BANK_URL").unwrap_or_else(|_| "http://localhost:4000".to_string());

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
        shutdown_rx,
    ));

    let state = AppState { pool, bank_client };

    let app = Router::new()
        .route("/health", get(health_check))
        .route("/v1/payments", post(api::create_payment))
        .route("/v1/payments/{id}", get(api::get_payment))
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
}

async fn health_check() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "PaymentGateway" }))
}
