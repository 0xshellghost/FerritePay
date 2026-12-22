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
    Voided,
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
    #[serde(default)]
    amount: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
struct BankResponse {
    payment_id: Uuid,
    bank_tx_id: String,
    status: BankStatus,
    failure_reason: Option<String>,
    captured_amount: i64,
    refunded_amount: i64,
}

#[derive(Debug, Clone)]
struct BankRecord {
    response: BankResponse,
    authorized_amount: i64,
    captured_amount: i64,
    refunded_amount: i64,
}

type BankStore = Arc<RwLock<HashMap<Uuid, BankRecord>>>;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let store: BankStore = Arc::new(RwLock::new(HashMap::new()));

    let app = Router::new()
        .route("/authorize", post(authorize))
        .route("/capture", post(capture))
        .route("/refund", post(refund))
        .route("/void", post(void_payment))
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
    if let Some(existing) = store.read().unwrap().get(&req.payment_id).cloned() {
        return (StatusCode::OK, Json(existing.response));
    }

    tracing::info!(
        "Mock Bank received authorize: payment_id={}, amount={} {}",
        req.payment_id,
        req.amount,
        req.currency
    );

    let (status, failure_reason, delay) = match req.amount {
        66600 => (
            BankStatus::Declined,
            Some("Insufficient funds".into()),
            None,
        ),
        99900 => (BankStatus::Authorized, None, Some(Duration::from_secs(6))),
        _ => (BankStatus::Authorized, None, None),
    };

    let response = BankResponse {
        payment_id: req.payment_id,
        bank_tx_id: format!("bnk_{}", Uuid::new_v4().simple()),
        status,
        failure_reason,
        captured_amount: 0,
        refunded_amount: 0,
    };

    store.write().unwrap().insert(
        req.payment_id,
        BankRecord {
            response: response.clone(),
            authorized_amount: req.amount,
            captured_amount: 0,
            refunded_amount: 0,
        },
    );

    if let Some(duration) = delay {
        tokio::time::sleep(duration).await;
    }

    (StatusCode::OK, Json(response))
}

async fn capture(
    State(store): State<BankStore>,
    Json(req): Json<PaymentActionRequest>,
) -> Result<Json<BankResponse>, StatusCode> {
    let mut guard = store.write().unwrap();
    let rec = guard
        .get_mut(&req.payment_id)
        .ok_or(StatusCode::NOT_FOUND)?;

    let remaining = rec.authorized_amount - rec.captured_amount;
    if remaining == 0 && rec.response.status == BankStatus::Captured && req.amount.is_none() {
        return Ok(Json(rec.response.clone()));
    }

    if !matches!(
        rec.response.status,
        BankStatus::Authorized | BankStatus::Captured
    ) || remaining <= 0
    {
        return Err(StatusCode::CONFLICT);
    }

    let cap_amount = req.amount.unwrap_or(remaining);
    if cap_amount <= 0 || cap_amount > remaining {
        return Err(StatusCode::UNPROCESSABLE_ENTITY);
    }

    rec.captured_amount += cap_amount;
    rec.response.captured_amount = rec.captured_amount;
    rec.response.status = BankStatus::Captured;
    tracing::info!(
        "Mock Bank captured payment_id={} amount={} (total_captured={}/{})",
        req.payment_id,
        cap_amount,
        rec.captured_amount,
        rec.authorized_amount
    );
    Ok(Json(rec.response.clone()))
}

async fn refund(
    State(store): State<BankStore>,
    Json(req): Json<PaymentActionRequest>,
) -> Result<Json<BankResponse>, StatusCode> {
    let mut guard = store.write().unwrap();
    let rec = guard
        .get_mut(&req.payment_id)
        .ok_or(StatusCode::NOT_FOUND)?;

    let remaining = rec.captured_amount - rec.refunded_amount;
    if remaining == 0 && rec.response.status == BankStatus::Refunded && req.amount.is_none() {
        return Ok(Json(rec.response.clone()));
    }

    if !matches!(
        rec.response.status,
        BankStatus::Captured | BankStatus::Refunded
    ) || remaining <= 0
    {
        return Err(StatusCode::CONFLICT);
    }

    let ref_amount = req.amount.unwrap_or(remaining);
    if ref_amount <= 0 || ref_amount > remaining {
        return Err(StatusCode::UNPROCESSABLE_ENTITY);
    }

    rec.refunded_amount += ref_amount;
    rec.response.refunded_amount = rec.refunded_amount;
    if rec.refunded_amount == rec.captured_amount {
        rec.response.status = BankStatus::Refunded;
    }
    tracing::info!(
        "Mock Bank refunded payment_id={} amount={} (total_refunded={}/{})",
        req.payment_id,
        ref_amount,
        rec.refunded_amount,
        rec.captured_amount
    );
    Ok(Json(rec.response.clone()))
}

async fn void_payment(
    State(store): State<BankStore>,
    Json(req): Json<PaymentActionRequest>,
) -> Result<Json<BankResponse>, StatusCode> {
    let mut guard = store.write().unwrap();
    let rec = guard
        .get_mut(&req.payment_id)
        .ok_or(StatusCode::NOT_FOUND)?;

    if rec.response.status == BankStatus::Voided {
        return Ok(Json(rec.response.clone()));
    }
    if rec.response.status != BankStatus::Authorized || rec.captured_amount > 0 {
        return Err(StatusCode::CONFLICT);
    }

    rec.response.status = BankStatus::Voided;
    tracing::info!("Mock Bank voided payment_id={}", req.payment_id);
    Ok(Json(rec.response.clone()))
}

async fn get_status(
    State(store): State<BankStore>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<BankResponse>, StatusCode> {
    store
        .read()
        .unwrap()
        .get(&payment_id)
        .map(|rec| Json(rec.response.clone()))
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
