use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    AppState,
    db::{self, idempotency::ClaimResult},
    domain::{
        AccountBalance, AmountActionRequest, ApiKeySummary, AppError, AuditLogRecord,
        CaptureRecord, CreateApiKeyRequest, CreateApiKeyResponse, CreatePaymentRequest,
        CreatePayoutRequest, LedgerEntry, MerchantWebhookInfo, OutboxEvent, OutboxStatus, Payment,
        PaymentStatus, PaymentsPage, Payout, RefundRecord, UpsertWebhookRequest,
    },
    middleware::{AuthPrincipal, actor_key_id, ensure_admin_access, ensure_merchant_access},
    providers::{BankOutcome, BankResponse, BankStatusLookup},
    workers,
};

fn normalize_currency(raw: &str) -> Result<String, AppError> {
    let currency = raw.trim().to_ascii_uppercase();
    if currency.len() != 3 || !currency.bytes().all(|b| b.is_ascii_alphabetic()) {
        return Err(AppError::Validation(
            "currency must be a 3-letter ISO code".into(),
        ));
    }
    Ok(currency)
}

fn validate_and_normalize_request(
    mut payload: CreatePaymentRequest,
) -> Result<CreatePaymentRequest, AppError> {
    payload.currency = normalize_currency(&payload.currency)?;

    if payload.amount <= 0 {
        return Err(AppError::Validation("amount must be greater than 0".into()));
    }

    Ok(payload)
}

fn validate_payout_request(
    mut payload: CreatePayoutRequest,
) -> Result<CreatePayoutRequest, AppError> {
    payload.currency = normalize_currency(&payload.currency)?;
    payload.destination = payload.destination.trim().to_string();

    if payload.amount <= 0 {
        return Err(AppError::Validation("amount must be greater than 0".into()));
    }
    if payload.destination.is_empty() || payload.destination.len() > 256 {
        return Err(AppError::Validation(
            "destination must be between 1 and 256 characters".into(),
        ));
    }

    Ok(payload)
}

fn hash_bytes(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn hash_request(payload: &CreatePaymentRequest) -> Result<String, AppError> {
    let req_bytes = serde_json::to_vec(payload)?;
    Ok(hash_bytes(&req_bytes))
}

fn extract_optional_idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

fn parse_optional_amount(body: &Bytes) -> Result<Option<i64>, AppError> {
    if body.is_empty() {
        return Ok(None);
    }
    let req: AmountActionRequest = serde_json::from_slice(body)
        .map_err(|e| AppError::Validation(format!("Invalid JSON body: {e}")))?;
    if matches!(req.amount, Some(amt) if amt <= 0) {
        return Err(AppError::Validation("amount must be greater than 0".into()));
    }
    Ok(req.amount)
}

pub async fn create_payment(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    headers: HeaderMap,
    Json(payload): Json<CreatePaymentRequest>,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let idempotency_key = extract_optional_idempotency_key(&headers)
        .ok_or_else(|| AppError::MissingHeader("Idempotency-Key".into()))?;

    let payload = validate_and_normalize_request(payload)?;
    ensure_merchant_access(principal.as_deref(), payload.merchant_id)?;
    let request_hash = hash_request(&payload)?;

    let mut tx = state.pool.begin().await?;

    if let ClaimResult::Existing(existing) = db::idempotency::claim_key(
        &mut tx,
        payload.merchant_id,
        &idempotency_key,
        &request_hash,
    )
    .await?
    {
        return replay_idempotency_record(
            tx,
            payload.merchant_id,
            &idempotency_key,
            &request_hash,
            existing,
            StatusCode::CREATED,
        )
        .await;
    }

    let pending_payment = db::payments::insert_pending(
        &mut *tx,
        payload.merchant_id,
        payload.amount,
        &payload.currency,
    )
    .await?;

    tx.commit().await?;

    // Call the bank outside any database transaction to avoid holding locks over network I/O.
    let outcome = state
        .bank_client
        .authorize(
            pending_payment.id,
            pending_payment.amount,
            &pending_payment.currency,
        )
        .await;

    let mut tx = state.pool.begin().await?;

    let (http_status, final_payment): (StatusCode, Payment) = match outcome {
        BankOutcome::Authorized { bank_tx_id } => {
            state.metrics.inc_payment_authorized();
            (
                StatusCode::CREATED,
                settle_or_fetch(
                    &mut tx,
                    pending_payment,
                    PaymentStatus::Authorized,
                    Some(&bank_tx_id),
                    None,
                    "payment.authorized",
                )
                .await?,
            )
        }
        BankOutcome::Declined { bank_tx_id, reason } => (
            StatusCode::CREATED,
            settle_or_fetch(
                &mut tx,
                pending_payment,
                PaymentStatus::Failed,
                Some(&bank_tx_id),
                Some(&reason),
                "payment.failed",
            )
            .await?,
        ),
        BankOutcome::Rejected(err_msg) => (
            StatusCode::CREATED,
            settle_or_fetch(
                &mut tx,
                pending_payment,
                PaymentStatus::Failed,
                None,
                Some(&err_msg),
                "payment.failed",
            )
            .await?,
        ),
        BankOutcome::TimeoutOrUnavailable(err_msg)
        | BankOutcome::Captured {
            bank_tx_id: err_msg,
        }
        | BankOutcome::Refunded {
            bank_tx_id: err_msg,
        }
        | BankOutcome::Voided {
            bank_tx_id: err_msg,
        } => {
            state.metrics.inc_payment_pending();
            tracing::warn!(
                "Bank timeout/unexpected response for payment {}: {}. Leaving in PENDING for reconciliation.",
                pending_payment.id,
                err_msg
            );
            (StatusCode::ACCEPTED, pending_payment)
        }
    };

    let response_json = serde_json::to_value(&final_payment)?;
    db::idempotency::save_response(
        &mut *tx,
        payload.merchant_id,
        &idempotency_key,
        http_status.as_u16() as i16,
        &response_json,
    )
    .await?;

    tx.commit().await?;

    Ok((http_status, Json(response_json)))
}

async fn replay_idempotency_record(
    mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
    merchant_id: Uuid,
    idempotency_key: &str,
    request_hash: &str,
    existing: db::idempotency::ExistingIdempotencyRecord,
    settled_status: StatusCode,
) -> Result<(StatusCode, Json<Value>), AppError> {
    if existing.request_hash != request_hash {
        return Err(AppError::Unprocessable(
            "Idempotency-Key already used with a different request payload".into(),
        ));
    }

    match (existing.response_status, existing.response_body) {
        (Some(code), Some(json_body)) => {
            let status = StatusCode::from_u16(code as u16).unwrap_or(StatusCode::OK);
            if status == StatusCode::ACCEPTED
                && let Some(payment_id) = json_body
                    .get("id")
                    .and_then(|v| v.as_str())
                    .and_then(|s| Uuid::parse_str(s).ok())
                && let Some(latest) = db::payments::fetch_by_id(&mut *tx, payment_id).await?
                && !matches!(
                    latest.status,
                    PaymentStatus::Pending | PaymentStatus::Capturing | PaymentStatus::Refunding
                )
            {
                let updated_json = serde_json::to_value(&latest)?;
                db::idempotency::save_response(
                    &mut *tx,
                    merchant_id,
                    idempotency_key,
                    settled_status.as_u16() as i16,
                    &updated_json,
                )
                .await?;
                tx.commit().await?;
                return Ok((settled_status, Json(updated_json)));
            }
            Ok((status, Json(json_body)))
        }
        _ => Err(AppError::Conflict(
            "A request with this Idempotency-Key is currently in flight".into(),
        )),
    }
}

async fn settle_or_fetch(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    pending_payment: Payment,
    status: PaymentStatus,
    external_bank_id: Option<&str>,
    failure_reason: Option<&str>,
    event_type: &str,
) -> Result<Payment, AppError> {
    let payment_id = pending_payment.id;
    match db::payments::settle_pending_in_tx(
        tx,
        payment_id,
        status,
        external_bank_id,
        failure_reason,
        event_type,
    )
    .await?
    {
        Some(p) => Ok(p),
        None => Ok(db::payments::fetch_by_id(&mut **tx, payment_id)
            .await?
            .unwrap_or(pending_payment)),
    }
}

fn map_bank_action_error(action: &str, outcome: BankOutcome) -> AppError {
    match outcome {
        BankOutcome::Declined { reason, .. } => {
            AppError::Unprocessable(format!("{action} declined by bank: {reason}"))
        }
        BankOutcome::Rejected(msg) => AppError::Conflict(format!("Bank rejected {action}: {msg}")),
        BankOutcome::TimeoutOrUnavailable(msg) => {
            AppError::BadGateway(format!("Bank unavailable during {action}: {msg}"))
        }
        other => AppError::BadGateway(format!(
            "Unexpected bank outcome during {action}: {other:?}"
        )),
    }
}

pub async fn get_payment(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<Payment>, AppError> {
    let payment = db::payments::fetch_by_id(&state.pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    ensure_merchant_access(principal.as_deref(), payment.merchant_id)?;
    Ok(Json(payment))
}

async fn claim_action_idempotency(
    pool: &sqlx::PgPool,
    merchant_id: Uuid,
    scoped_key: &str,
    request_hash: &str,
) -> Result<Option<(StatusCode, Json<Value>)>, AppError> {
    let mut tx = pool.begin().await?;
    let claimed =
        db::idempotency::claim_key(&mut tx, merchant_id, scoped_key, request_hash).await?;
    match claimed {
        ClaimResult::Claimed => {
            tx.commit().await?;
            Ok(None)
        }
        ClaimResult::Existing(existing) => {
            let replayed = replay_idempotency_record(
                tx,
                merchant_id,
                scoped_key,
                request_hash,
                existing,
                StatusCode::OK,
            )
            .await?;
            Ok(Some(replayed))
        }
    }
}

async fn save_action_idempotency(
    pool: &sqlx::PgPool,
    merchant_id: Uuid,
    scoped_key: Option<&str>,
    status: StatusCode,
    payment: &Payment,
) -> Result<Json<Value>, AppError> {
    let json = serde_json::to_value(payment)?;
    if let Some(key) = scoped_key {
        db::idempotency::save_response(pool, merchant_id, key, status.as_u16() as i16, &json)
            .await?;
    }
    Ok(Json(json))
}

async fn save_action_client_error(
    pool: &sqlx::PgPool,
    merchant_id: Uuid,
    scoped_key: Option<&str>,
    err: &AppError,
) {
    let status = err.http_status();
    if !status.is_client_error() {
        return;
    }
    let Some(key) = scoped_key else {
        return;
    };
    let msg = serde_json::json!({ "error": err.to_string() });
    if let Err(save_err) =
        db::idempotency::save_response(pool, merchant_id, key, status.as_u16() as i16, &msg).await
    {
        tracing::warn!(
            "Failed to cache idempotent error response for key {}: {:?}",
            key,
            save_err
        );
    }
}

pub async fn capture_payment(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    headers: HeaderMap,
    Path(payment_id): Path<Uuid>,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let requested_amount = parse_optional_amount(&body)?;
    let existing = db::payments::fetch_by_id(&state.pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;
    ensure_merchant_access(principal.as_deref(), existing.merchant_id)?;

    let scoped_key =
        extract_optional_idempotency_key(&headers).map(|k| format!("capture:{payment_id}:{k}"));
    let request_hash = hash_bytes(&serde_json::to_vec(&AmountActionRequest {
        amount: requested_amount,
    })?);

    if let Some(key) = &scoped_key
        && let Some(replayed) =
            claim_action_idempotency(&state.pool, existing.merchant_id, key, &request_hash).await?
    {
        return Ok(replayed);
    }

    let (capturing_payment, capture_rec) =
        match db::payments::begin_capture(&state.pool, payment_id, requested_amount).await {
            Ok(pair) => pair,
            Err(err) => {
                save_action_client_error(
                    &state.pool,
                    existing.merchant_id,
                    scoped_key.as_deref(),
                    &err,
                )
                .await;
                return Err(err);
            }
        };

    match state
        .bank_client
        .capture(payment_id, Some(capture_rec.amount))
        .await
    {
        BankOutcome::Captured { bank_tx_id } => {
            let captured = db::payments::complete_capture(
                &state.pool,
                payment_id,
                capture_rec.id,
                Some(&bank_tx_id),
                state.platform_fee_bps,
            )
            .await?;
            state.metrics.inc_payment_captured();
            let json = save_action_idempotency(
                &state.pool,
                existing.merchant_id,
                scoped_key.as_deref(),
                StatusCode::OK,
                &captured,
            )
            .await?;
            Ok((StatusCode::OK, json))
        }
        BankOutcome::TimeoutOrUnavailable(err_msg) => {
            tracing::warn!(
                "Bank timeout during capture for payment {}: {}. Leaving in CAPTURING for reconciliation.",
                payment_id,
                err_msg
            );
            let json = save_action_idempotency(
                &state.pool,
                existing.merchant_id,
                scoped_key.as_deref(),
                StatusCode::ACCEPTED,
                &capturing_payment,
            )
            .await?;
            Ok((StatusCode::ACCEPTED, json))
        }
        other => {
            let app_err = map_bank_action_error("capture", other);
            db::payments::fail_capture(
                &state.pool,
                payment_id,
                capture_rec.id,
                &app_err.to_string(),
            )
            .await?;
            Err(app_err)
        }
    }
}

pub async fn refund_payment(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    headers: HeaderMap,
    Path(payment_id): Path<Uuid>,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let requested_amount = parse_optional_amount(&body)?;
    let existing = db::payments::fetch_by_id(&state.pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;
    ensure_merchant_access(principal.as_deref(), existing.merchant_id)?;

    let scoped_key =
        extract_optional_idempotency_key(&headers).map(|k| format!("refund:{payment_id}:{k}"));
    let request_hash = hash_bytes(&serde_json::to_vec(&AmountActionRequest {
        amount: requested_amount,
    })?);

    if let Some(key) = &scoped_key
        && let Some(replayed) =
            claim_action_idempotency(&state.pool, existing.merchant_id, key, &request_hash).await?
    {
        return Ok(replayed);
    }

    let (refunding_payment, refund_rec) =
        match db::payments::begin_refund(&state.pool, payment_id, requested_amount).await {
            Ok(pair) => pair,
            Err(err) => {
                save_action_client_error(
                    &state.pool,
                    existing.merchant_id,
                    scoped_key.as_deref(),
                    &err,
                )
                .await;
                return Err(err);
            }
        };

    match state
        .bank_client
        .refund(payment_id, Some(refund_rec.amount))
        .await
    {
        BankOutcome::Refunded { bank_tx_id } | BankOutcome::Captured { bank_tx_id } => {
            let refunded = db::payments::complete_refund(
                &state.pool,
                payment_id,
                refund_rec.id,
                Some(&bank_tx_id),
            )
            .await?;
            state.metrics.inc_payment_refunded();
            let json = save_action_idempotency(
                &state.pool,
                existing.merchant_id,
                scoped_key.as_deref(),
                StatusCode::OK,
                &refunded,
            )
            .await?;
            Ok((StatusCode::OK, json))
        }
        BankOutcome::TimeoutOrUnavailable(err_msg) => {
            tracing::warn!(
                "Bank timeout during refund for payment {}: {}. Leaving in REFUNDING for reconciliation.",
                payment_id,
                err_msg
            );
            let json = save_action_idempotency(
                &state.pool,
                existing.merchant_id,
                scoped_key.as_deref(),
                StatusCode::ACCEPTED,
                &refunding_payment,
            )
            .await?;
            Ok((StatusCode::ACCEPTED, json))
        }
        other => {
            let app_err = map_bank_action_error("refund", other);
            db::payments::fail_refund(&state.pool, payment_id, refund_rec.id, &app_err.to_string())
                .await?;
            Err(app_err)
        }
    }
}

pub async fn void_payment(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<Payment>, AppError> {
    let existing = db::payments::fetch_by_id(&state.pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    ensure_merchant_access(principal.as_deref(), existing.merchant_id)?;

    if existing.status != PaymentStatus::Authorized || existing.captured_amount > 0 {
        return Err(AppError::Conflict(format!(
            "Cannot void payment {payment_id} in status {:?} (captured_amount={})",
            existing.status, existing.captured_amount
        )));
    }

    match state.bank_client.void(payment_id).await {
        BankOutcome::Voided { .. } => {}
        other => return Err(map_bank_action_error("void", other)),
    }

    let voided = db::payments::void_authorized_payment(&state.pool, payment_id).await?;
    state.metrics.inc_payment_voided();
    Ok(Json(voided))
}

pub async fn get_payment_captures(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<Vec<CaptureRecord>>, AppError> {
    let payment = db::payments::fetch_by_id(&state.pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    ensure_merchant_access(principal.as_deref(), payment.merchant_id)?;
    let captures = db::payments::fetch_captures_by_payment(&state.pool, payment_id).await?;
    Ok(Json(captures))
}

pub async fn get_payment_refunds(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<Vec<RefundRecord>>, AppError> {
    let payment = db::payments::fetch_by_id(&state.pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    ensure_merchant_access(principal.as_deref(), payment.merchant_id)?;
    let refunds = db::payments::fetch_refunds_by_payment(&state.pool, payment_id).await?;
    Ok(Json(refunds))
}

pub async fn get_payment_ledger(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<Vec<LedgerEntry>>, AppError> {
    let payment = db::payments::fetch_by_id(&state.pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    ensure_merchant_access(principal.as_deref(), payment.merchant_id)?;

    let entries = db::ledger::fetch_entries_by_payment(&state.pool, payment_id).await?;
    Ok(Json(entries))
}

pub async fn get_account_balance(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(account_id): Path<Uuid>,
) -> Result<Json<AccountBalance>, AppError> {
    let balance = db::ledger::fetch_account_balance(&state.pool, account_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Account {account_id} not found")))?;

    if let Some(Extension(p)) = principal
        && let Some(allowed) = p.merchant_id
        && !balance.name.starts_with(&format!("merchant_{allowed}_"))
    {
        return Err(AppError::Forbidden(
            "API key does not have access to this account".into(),
        ));
    }

    Ok(Json(balance))
}

pub async fn get_merchant_balances(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(merchant_id): Path<Uuid>,
) -> Result<Json<Vec<AccountBalance>>, AppError> {
    ensure_merchant_access(principal.as_deref(), merchant_id)?;
    let balances = db::ledger::fetch_merchant_balances(&state.pool, merchant_id).await?;
    Ok(Json(balances))
}

pub async fn create_merchant_payout(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    headers: HeaderMap,
    Path(merchant_id): Path<Uuid>,
    Json(payload): Json<CreatePayoutRequest>,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let idempotency_key = extract_optional_idempotency_key(&headers)
        .ok_or_else(|| AppError::MissingHeader("Idempotency-Key".into()))?;
    let payload = validate_payout_request(payload)?;
    ensure_merchant_access(principal.as_deref(), merchant_id)?;

    let scoped_key = format!("payout:{idempotency_key}");
    let request_hash = hash_bytes(&serde_json::to_vec(&payload)?);

    let mut tx = state.pool.begin().await?;
    if let ClaimResult::Existing(existing) =
        db::idempotency::claim_key(&mut tx, merchant_id, &scoped_key, &request_hash).await?
    {
        return replay_idempotency_record(
            tx,
            merchant_id,
            &scoped_key,
            &request_hash,
            existing,
            StatusCode::CREATED,
        )
        .await;
    }

    let payout = db::ledger::create_payout(
        &mut tx,
        merchant_id,
        payload.amount,
        &payload.currency,
        &payload.destination,
    )
    .await?;

    let response_json = serde_json::to_value(&payout)?;
    db::idempotency::save_response(
        &mut *tx,
        merchant_id,
        &scoped_key,
        StatusCode::CREATED.as_u16() as i16,
        &response_json,
    )
    .await?;

    tx.commit().await?;
    state.metrics.inc_payout_created();
    Ok((StatusCode::CREATED, Json(response_json)))
}

pub async fn list_merchant_payouts(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(merchant_id): Path<Uuid>,
) -> Result<Json<Vec<Payout>>, AppError> {
    ensure_merchant_access(principal.as_deref(), merchant_id)?;
    let payouts = db::ledger::fetch_merchant_payouts(&state.pool, merchant_id).await?;
    Ok(Json(payouts))
}

fn validate_webhook_request(req: UpsertWebhookRequest) -> Result<UpsertWebhookRequest, AppError> {
    let url = req.webhook_url.trim().to_string();
    let secret = req.secret.trim().to_string();

    if !(url.starts_with("http://") || url.starts_with("https://")) || url.len() <= 8 {
        return Err(AppError::Validation(
            "webhook_url must be a valid http:// or https:// URL".into(),
        ));
    }
    if secret.is_empty() {
        return Err(AppError::Validation("secret must not be empty".into()));
    }

    Ok(UpsertWebhookRequest {
        webhook_url: url,
        secret,
    })
}

pub async fn upsert_merchant_webhook(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(merchant_id): Path<Uuid>,
    Json(payload): Json<UpsertWebhookRequest>,
) -> Result<Json<MerchantWebhookInfo>, AppError> {
    ensure_merchant_access(principal.as_deref(), merchant_id)?;
    let req = validate_webhook_request(payload)?;
    let info = db::outbox::upsert_merchant_webhook(
        &state.pool,
        merchant_id,
        &req.webhook_url,
        &req.secret,
    )
    .await?;
    Ok(Json(info))
}

#[derive(serde::Deserialize)]
struct BankWebhookPayload {
    payment_id: Uuid,
    #[serde(flatten)]
    bank: BankResponse,
}

pub async fn handle_bank_webhook(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Payment>, AppError> {
    let secret = state.bank_webhook_secret.as_deref().ok_or_else(|| {
        AppError::Unauthorized("Inbound bank webhook secret is not configured".into())
    })?;

    let sig_header = headers
        .get("X-Bank-Signature")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| AppError::Unauthorized("Missing X-Bank-Signature header".into()))?;

    let now_secs = chrono::Utc::now().timestamp();
    if !workers::outbox::verify_webhook_signature(secret, sig_header, &body, now_secs, 300) {
        return Err(AppError::Unauthorized("Invalid X-Bank-Signature".into()));
    }
    state.metrics.inc_bank_webhook_verified();

    let payload: BankWebhookPayload = serde_json::from_slice(&body)
        .map_err(|e| AppError::Validation(format!("Invalid bank webhook JSON: {e}")))?;

    let payment = db::payments::fetch_by_id(&state.pool, payload.payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {} not found", payload.payment_id)))?;

    let cfg = workers::reconciliation::ReconciliationConfig {
        not_found_fail_after: std::time::Duration::ZERO,
        platform_fee_bps: state.platform_fee_bps,
        ..workers::reconciliation::ReconciliationConfig::default()
    };
    let lookup = BankStatusLookup::from(payload.bank);
    let changed =
        workers::reconciliation::apply_bank_status_lookup(&state.pool, &payment, lookup, &cfg)
            .await?;

    if changed && let Some(updated) = db::payments::fetch_by_id(&state.pool, payment.id).await? {
        return Ok(Json(updated));
    }

    Ok(Json(payment))
}

pub async fn get_payment_outbox(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<Vec<OutboxEvent>>, AppError> {
    let payment = db::payments::fetch_by_id(&state.pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    ensure_merchant_access(principal.as_deref(), payment.merchant_id)?;

    let events = db::outbox::fetch_events_by_payment(&state.pool, payment_id).await?;
    Ok(Json(events))
}

#[derive(Debug, Deserialize)]
pub struct LimitQuery {
    pub limit: Option<i64>,
}

async fn record_audit(
    pool: &sqlx::PgPool,
    principal: Option<&AuthPrincipal>,
    action: &str,
    resource_id: Option<Uuid>,
    metadata: Value,
) {
    if let Err(err) = db::auth::insert_audit_log(
        pool,
        &actor_key_id(principal),
        action,
        resource_id,
        metadata,
    )
    .await
    {
        tracing::warn!(
            "Failed to record audit log '{}' for resource {:?}: {:?}",
            action,
            resource_id,
            err
        );
    }
}

pub async fn create_api_key(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Json(req): Json<CreateApiKeyRequest>,
) -> Result<(StatusCode, Json<CreateApiKeyResponse>), AppError> {
    let name = req.name.trim().to_string();
    if name.is_empty() || name.len() > 128 {
        return Err(AppError::Validation(
            "name must be between 1 and 128 characters".into(),
        ));
    }

    match req.merchant_id {
        Some(target) => ensure_merchant_access(principal.as_deref(), target)?,
        None => ensure_admin_access(principal.as_deref())?,
    }

    let created = db::auth::create_api_key(&state.pool, &name, req.merchant_id).await?;
    record_audit(
        &state.pool,
        principal.as_deref(),
        "api_key.created",
        Some(created.key.id),
        json!({ "name": created.key.name, "merchant_id": created.key.merchant_id }),
    )
    .await;

    Ok((StatusCode::CREATED, Json(created)))
}

pub async fn list_api_keys(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
) -> Result<Json<Vec<ApiKeySummary>>, AppError> {
    let filter_merchant = principal.as_ref().and_then(|p| p.merchant_id);
    let keys = db::auth::list_api_keys(&state.pool, filter_merchant).await?;
    Ok(Json(keys))
}

pub async fn revoke_api_key(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(key_id): Path<Uuid>,
) -> Result<Json<ApiKeySummary>, AppError> {
    let caller_merchant = principal.as_ref().and_then(|p| p.merchant_id);
    let (summary, key_hash) =
        db::auth::revoke_api_key(&state.pool, key_id, caller_merchant).await?;
    state.rate_limiter.evict_cached_auth_key(&key_hash).await;
    record_audit(
        &state.pool,
        principal.as_deref(),
        "api_key.revoked",
        Some(summary.id),
        json!({ "merchant_id": summary.merchant_id }),
    )
    .await;

    Ok(Json(summary))
}

pub async fn list_audit_logs(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Query(query): Query<LimitQuery>,
) -> Result<Json<Vec<AuditLogRecord>>, AppError> {
    ensure_admin_access(principal.as_deref())?;
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let logs = db::auth::fetch_audit_logs(&state.pool, limit).await?;
    Ok(Json(logs))
}

#[derive(Debug, Deserialize)]
pub struct ListPaymentsQuery {
    pub merchant_id: Option<Uuid>,
    pub status: Option<PaymentStatus>,
    pub cursor: Option<String>,
    pub limit: Option<i64>,
}

pub async fn list_payments(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Query(query): Query<ListPaymentsQuery>,
) -> Result<Json<PaymentsPage>, AppError> {
    let merchant_filter = match (
        principal.as_ref().and_then(|p| p.merchant_id),
        query.merchant_id,
    ) {
        (Some(allowed), Some(requested)) if allowed != requested => {
            return Err(AppError::Forbidden(
                "API key does not have access to this merchant".into(),
            ));
        }
        (Some(allowed), _) => Some(allowed),
        (None, requested) => requested,
    };

    let cursor = match query.cursor.as_deref() {
        Some(raw) if !raw.trim().is_empty() => Some(db::payments::decode_payment_cursor(raw)?),
        _ => None,
    };
    let limit = query.limit.unwrap_or(25).clamp(1, 100);
    let (items, next_cursor) = db::payments::list_payments_cursor(
        &state.pool,
        merchant_filter,
        query.status,
        cursor,
        limit,
    )
    .await?;

    Ok(Json(PaymentsPage { items, next_cursor }))
}

#[derive(Debug, Deserialize)]
pub struct ListOutboxQuery {
    pub status: Option<OutboxStatus>,
    pub limit: Option<i64>,
}

pub async fn list_outbox_events(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Query(query): Query<ListOutboxQuery>,
) -> Result<Json<Vec<OutboxEvent>>, AppError> {
    ensure_admin_access(principal.as_deref())?;
    let limit = query.limit.unwrap_or(50).clamp(1, 100);
    let events = db::outbox::list_events(&state.pool, query.status, limit).await?;
    Ok(Json(events))
}

pub async fn replay_outbox_event(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(event_id): Path<Uuid>,
) -> Result<Json<OutboxEvent>, AppError> {
    ensure_admin_access(principal.as_deref())?;
    let replayed = db::outbox::replay_dead_letter_event(&state.pool, event_id).await?;
    record_audit(
        &state.pool,
        principal.as_deref(),
        "outbox.replayed",
        Some(replayed.id),
        json!({ "payment_id": replayed.payment_id, "event_type": replayed.event_type }),
    )
    .await;
    Ok(Json(replayed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;

    fn sample_req(amount: i64, currency: &str) -> CreatePaymentRequest {
        CreatePaymentRequest {
            merchant_id: Uuid::nil(),
            amount,
            currency: currency.into(),
        }
    }

    #[test]
    fn validates_and_normalizes_currency() {
        let req = validate_and_normalize_request(sample_req(1000, " inr ")).unwrap();
        assert_eq!(req.currency, "INR");

        assert!(matches!(
            validate_and_normalize_request(sample_req(0, "USD")),
            Err(AppError::Validation(_))
        ));
        assert!(matches!(
            validate_and_normalize_request(sample_req(100, "US1")),
            Err(AppError::Validation(_))
        ));
        assert!(matches!(
            validate_and_normalize_request(sample_req(100, "€")),
            Err(AppError::Validation(_))
        ));
    }

    #[test]
    fn parses_empty_or_json_optional_amount() {
        assert_eq!(parse_optional_amount(&Bytes::new()).unwrap(), None);
        assert_eq!(
            parse_optional_amount(&Bytes::from_static(br#"{"amount": 2500}"#)).unwrap(),
            Some(2500)
        );
        assert!(matches!(
            parse_optional_amount(&Bytes::from_static(b"{not-json")),
            Err(AppError::Validation(_))
        ));
    }

    #[test]
    fn hashes_identically_after_normalization() {
        let a = validate_and_normalize_request(sample_req(500, "usd")).unwrap();
        let b = validate_and_normalize_request(sample_req(500, " USD ")).unwrap();
        assert_eq!(hash_request(&a).unwrap(), hash_request(&b).unwrap());
    }

    #[test]
    fn app_error_maps_http_statuses_and_retry_after() {
        assert_eq!(
            AppError::NotFound("Payment missing".into())
                .into_response()
                .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            AppError::Unauthorized("bad key".into())
                .into_response()
                .status(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            AppError::Forbidden("wrong merchant".into())
                .into_response()
                .status(),
            StatusCode::FORBIDDEN
        );

        let limited = AppError::RateLimited {
            message: "slow down".into(),
            retry_after_secs: 42,
        }
        .into_response();
        assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(limited.headers().get("retry-after").unwrap(), "42");

        assert_eq!(
            AppError::Validation("bad amount".into()).http_status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            AppError::Conflict("already captured".into()).http_status(),
            StatusCode::CONFLICT
        );
        let ser_err = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
        let internal = AppError::Serialization(ser_err).http_status();
        assert_eq!(internal, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!internal.is_client_error());
    }

    #[test]
    fn validates_webhook_registration_payload() {
        let ok = validate_webhook_request(UpsertWebhookRequest {
            webhook_url: " http://localhost:4000/webhooks/receive ".into(),
            secret: " whsec_test ".into(),
        })
        .unwrap();
        assert_eq!(ok.webhook_url, "http://localhost:4000/webhooks/receive");
        assert_eq!(ok.secret, "whsec_test");

        assert!(matches!(
            validate_webhook_request(UpsertWebhookRequest {
                webhook_url: "ftp://example.com".into(),
                secret: "whsec_test".into(),
            }),
            Err(AppError::Validation(_))
        ));
        assert!(matches!(
            validate_webhook_request(UpsertWebhookRequest {
                webhook_url: "https://example.com/hook".into(),
                secret: "   ".into(),
            }),
            Err(AppError::Validation(_))
        ));
    }

    #[test]
    fn validates_and_normalizes_payout_request() {
        let valid = validate_payout_request(CreatePayoutRequest {
            amount: 5_000,
            currency: " usd ".into(),
            destination: " acct_12345 ".into(),
        })
        .unwrap();
        assert_eq!(valid.currency, "USD");
        assert_eq!(valid.destination, "acct_12345");

        assert!(matches!(
            validate_payout_request(CreatePayoutRequest {
                amount: 0,
                currency: "USD".into(),
                destination: "acct_12345".into(),
            }),
            Err(AppError::Validation(_))
        ));
        assert!(matches!(
            validate_payout_request(CreatePayoutRequest {
                amount: 500,
                currency: "USD".into(),
                destination: "   ".into(),
            }),
            Err(AppError::Validation(_))
        ));
    }
}
