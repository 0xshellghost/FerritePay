use axum::{
    Extension, Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    AppState,
    db::{self, idempotency::ClaimResult},
    domain::{
        AccountBalance, AppError, CreatePaymentRequest, LedgerEntry, MerchantWebhookInfo,
        OutboxEvent, Payment, PaymentStatus, UpsertWebhookRequest,
    },
    middleware::{AuthPrincipal, ensure_merchant_access},
    providers::BankOutcome,
};

fn validate_and_normalize_request(
    mut payload: CreatePaymentRequest,
) -> Result<CreatePaymentRequest, AppError> {
    payload.currency = payload.currency.trim().to_ascii_uppercase();

    if payload.amount <= 0 {
        return Err(AppError::Validation("amount must be greater than 0".into()));
    }
    if payload.currency.len() != 3 || !payload.currency.bytes().all(|b| b.is_ascii_alphabetic()) {
        return Err(AppError::Validation(
            "currency must be a 3-letter ISO code".into(),
        ));
    }

    Ok(payload)
}

fn hash_request(payload: &CreatePaymentRequest) -> Result<String, AppError> {
    let req_bytes = serde_json::to_vec(payload)?;
    Ok(hex::encode(Sha256::digest(&req_bytes)))
}

pub async fn create_payment(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    headers: HeaderMap,
    Json(payload): Json<CreatePaymentRequest>,
) -> Result<(StatusCode, Json<Value>), AppError> {
    let idempotency_key = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::MissingHeader("Idempotency-Key".into()))?
        .to_string();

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
        if existing.request_hash != request_hash {
            return Err(AppError::Unprocessable(
                "Idempotency-Key already used with a different request payload".into(),
            ));
        }

        return match (existing.response_status, existing.response_body) {
            (Some(code), Some(json_body)) => {
                let status = StatusCode::from_u16(code as u16).unwrap_or(StatusCode::OK);
                if status == StatusCode::ACCEPTED
                    && let Some(payment_id) = json_body
                        .get("id")
                        .and_then(|v| v.as_str())
                        .and_then(|s| Uuid::parse_str(s).ok())
                    && let Some(latest) = db::payments::fetch_by_id(&mut *tx, payment_id).await?
                    && latest.status != PaymentStatus::Pending
                {
                    let updated_json = serde_json::to_value(&latest)?;
                    db::idempotency::save_response(
                        &mut *tx,
                        payload.merchant_id,
                        &idempotency_key,
                        StatusCode::CREATED.as_u16() as i16,
                        &updated_json,
                    )
                    .await?;
                    tx.commit().await?;
                    return Ok((StatusCode::CREATED, Json(updated_json)));
                }
                Ok((status, Json(json_body)))
            }
            _ => Err(AppError::Conflict(
                "A request with this Idempotency-Key is currently in flight".into(),
            )),
        };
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
        BankOutcome::Authorized { bank_tx_id } => (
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
        ),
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
        } => {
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

async fn ensure_payment_status(
    pool: &sqlx::PgPool,
    payment_id: Uuid,
    expected: PaymentStatus,
    action: &str,
    principal: Option<&AuthPrincipal>,
) -> Result<(), AppError> {
    let existing = db::payments::fetch_by_id(pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    ensure_merchant_access(principal, existing.merchant_id)?;

    if existing.status != expected {
        return Err(AppError::Conflict(format!(
            "Cannot {action} payment {payment_id} in status {:?}",
            existing.status
        )));
    }
    Ok(())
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

pub async fn capture_payment(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<Payment>, AppError> {
    ensure_payment_status(
        &state.pool,
        payment_id,
        PaymentStatus::Authorized,
        "capture",
        principal.as_deref(),
    )
    .await?;

    match state.bank_client.capture(payment_id).await {
        BankOutcome::Captured { .. } => {}
        other => return Err(map_bank_action_error("capture", other)),
    }

    let captured =
        db::payments::capture_authorized_payment(&state.pool, payment_id, state.platform_fee_bps)
            .await?;

    Ok(Json(captured))
}

pub async fn refund_payment(
    State(state): State<AppState>,
    principal: Option<Extension<AuthPrincipal>>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<Payment>, AppError> {
    ensure_payment_status(
        &state.pool,
        payment_id,
        PaymentStatus::Captured,
        "refund",
        principal.as_deref(),
    )
    .await?;

    match state.bank_client.refund(payment_id).await {
        BankOutcome::Refunded { .. } => {}
        other => return Err(map_bank_action_error("refund", other)),
    }

    let refunded = db::payments::refund_captured_payment(&state.pool, payment_id).await?;
    Ok(Json(refunded))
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
}
