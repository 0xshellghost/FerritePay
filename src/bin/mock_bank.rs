use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum BankStatus {
    Authorized,
    Declined,
}

#[derive(Debug, Deserialize)]
struct AuthorizeRequest {
    payment_id: Uuid,
    amount: i64,
    currency: String,
}

#[derive(Debug, Clone, Serialize)]
struct BankResponse {
    payment_id: Uuid,
    bank_tx_id: String,
    status: BankStatus,
    failure_reason: Option<String>,
}

type BankStore = Arc<RwLock<HashMap<Uuid, BankResponse>>>;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let store: BankStore = Arc::new(RwLock::new(HashMap::new()));

    let app = Router::new()
        .route("/authorize", post(authorize))
        .route("/status/{payment_id}", get(get_status))
        .with_state(store);

    let addr = "0.0.0.0:4000";
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    tracing::info!("Mock Bank listening on http://{}", addr);

    axum::serve(listener, app).await.unwrap();
}

async fn authorize(
    State(store): State<BankStore>,
    Json(req): Json<AuthorizeRequest>,
) -> (StatusCode, Json<BankResponse>) {
    // 1. Bank-side idempotency: if we already processed this payment_id, return it
    if let Some(existing) = store.read().unwrap().get(&req.payment_id).cloned() {
        return (StatusCode::OK, Json(existing));
    }

    tracing::info!(
        "Mock Bank received authorize: payment_id={}, amount={} {}",
        req.payment_id,
        req.amount,
        req.currency
    );

    // 2. Deterministic chaos triggers for testing your gateway
    let (status, failure_reason, delay) = match req.amount {
        // Trigger a decline
        66600 => (
            BankStatus::Declined,
            Some("Insufficient funds".into()),
            None,
        ),
        // Trigger a timeout (sleeps 6s, longer than gateway's 5s timeout),
        // while storing Authorized immediately so reconciliation can recover it later.
        99900 => (BankStatus::Authorized, None, Some(Duration::from_secs(6))),
        // Default: fast approval
        _ => (BankStatus::Authorized, None, None),
    };

    let response = BankResponse {
        payment_id: req.payment_id,
        bank_tx_id: format!("bnk_{}", Uuid::new_v4().simple()),
        status,
        failure_reason,
    };

    store
        .write()
        .unwrap()
        .insert(req.payment_id, response.clone());

    if let Some(duration) = delay {
        tokio::time::sleep(duration).await;
    }

    (StatusCode::OK, Json(response))
}

async fn get_status(
    State(store): State<BankStore>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<BankResponse>, StatusCode> {
    store
        .read()
        .unwrap()
        .get(&payment_id)
        .cloned()
        .map(Json)
        .ok_or(StatusCode::NOT_FOUND)
}
