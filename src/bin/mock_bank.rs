use axum::{
    Json, Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum BankStatus {
    Authorized,
    Captured,
    Refunded,
    Declined,
}

#[derive(Debug, Deserialize)]
struct AuthorizeRequest {
    payment_id: Uuid,
    amount: i64,
    currency: String,
}

#[derive(Debug, Deserialize)]
struct PaymentActionRequest {
    payment_id: Uuid,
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
        .route("/capture", post(capture))
        .route("/refund", post(refund))
        .route("/status/{payment_id}", get(get_status))
        .route("/webhooks/receive", post(receive_webhook))
        .route("/webhooks/fail", post(fail_webhook))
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

async fn capture(
    State(store): State<BankStore>,
    Json(req): Json<PaymentActionRequest>,
) -> Result<Json<BankResponse>, StatusCode> {
    transition_payment(
        &store,
        req.payment_id,
        BankStatus::Authorized,
        BankStatus::Captured,
    )
}

async fn refund(
    State(store): State<BankStore>,
    Json(req): Json<PaymentActionRequest>,
) -> Result<Json<BankResponse>, StatusCode> {
    transition_payment(
        &store,
        req.payment_id,
        BankStatus::Captured,
        BankStatus::Refunded,
    )
}

fn transition_payment(
    store: &BankStore,
    payment_id: Uuid,
    expected_from: BankStatus,
    target_status: BankStatus,
) -> Result<Json<BankResponse>, StatusCode> {
    let mut guard = store.write().unwrap();
    let entry = guard.get_mut(&payment_id).ok_or(StatusCode::NOT_FOUND)?;

    if entry.status == target_status {
        return Ok(Json(entry.clone()));
    }
    if entry.status != expected_from {
        return Err(StatusCode::CONFLICT);
    }

    entry.status = target_status;
    tracing::info!(
        "Mock Bank transitioned payment_id={} -> {:?}",
        payment_id,
        entry.status
    );
    Ok(Json(entry.clone()))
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

async fn receive_webhook(headers: HeaderMap, body: String) -> StatusCode {
    let event = headers
        .get("X-Webhook-Event")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("-");
    let sig = headers
        .get("X-Webhook-Signature")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("-");
    tracing::info!("Webhook received: event={event} signature={sig} body={body}");
    StatusCode::OK
}

async fn fail_webhook(headers: HeaderMap) -> StatusCode {
    let event = headers
        .get("X-Webhook-Event")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("-");
    tracing::warn!("Simulated webhook receiver failure (500) for event={event}");
    StatusCode::INTERNAL_SERVER_ERROR
}
