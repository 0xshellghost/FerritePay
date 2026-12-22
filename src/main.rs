use paymentgateway::{
    AppState, build_router, db,
    metrics::MetricsRegistry,
    middleware::AuthConfig,
    providers::AcquirerRouter,
    rate_limit::{RateLimitConfig, RateLimiter},
    workers,
};
use sqlx::postgres::PgPoolOptions;
use std::env;
use tokio::sync::watch;

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt::init();

    let db_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379".to_string());
    let mock_bank_url =
        env::var("MOCK_BANK_URL").unwrap_or_else(|_| "http://localhost:4000".to_string());
    let secondary_bank_url = env::var("SECONDARY_BANK_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let bank_webhook_secret = env::var("BANK_WEBHOOK_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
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

    let rate_limiter = RateLimiter::from_url(Some(&redis_url), RateLimitConfig::from_env())
        .expect("Invalid REDIS_URL");
    let auth_config = AuthConfig::from_env().with_db_auth(true);
    if !auth_config.is_enabled() && !db::auth::has_active_keys(&pool).await.unwrap_or(false) {
        tracing::warn!(
            "No API_KEYS configured and no active DB keys found; running in open dev auth mode"
        );
    }

    let bank_client = AcquirerRouter::from_urls(mock_bank_url, secondary_bank_url);
    tracing::info!(
        "Acquirer router configured with providers: {:?}",
        bank_client.provider_names()
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let reconciliation_handle = tokio::spawn(workers::reconciliation::run(
        pool.clone(),
        bank_client.clone(),
        workers::reconciliation::ReconciliationConfig::from_env(platform_fee_bps),
        shutdown_rx.clone(),
    ));

    let outbox_handle = tokio::spawn(workers::outbox::run(
        pool.clone(),
        workers::outbox::OutboxConfig::from_env(),
        shutdown_rx.clone(),
    ));

    let retention_handle = tokio::spawn(workers::retention::run(
        pool.clone(),
        workers::retention::RetentionConfig::from_env(),
        shutdown_rx,
    ));

    let state = AppState {
        pool,
        bank_client,
        bank_webhook_secret,
        rate_limiter,
        auth_config,
        platform_fee_bps,
        metrics: MetricsRegistry::new(),
    };

    let app = build_router(state);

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
    if let Err(e) = retention_handle.await {
        tracing::error!("Retention worker failed on shutdown: {e:?}");
    }
}
