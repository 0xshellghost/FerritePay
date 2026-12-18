use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::Row;
use uuid::Uuid;

use crate::{
    AppState,
    domain::{AppError, CreatePaymentRequest, Payment, PaymentStatus},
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
    let request_hash = hash_request(&payload)?;

    let mut tx = state.pool.begin().await?;

    // Claim the idempotency key atomically; if an existing entry has expired, reset and reclaim it.
    let claimed = sqlx::query(
        r#"
        INSERT INTO idempotency_keys (idempotency_key, merchant_id, request_hash)
        VALUES ($1, $2, $3)
        ON CONFLICT (merchant_id, idempotency_key) DO UPDATE
        SET request_hash = EXCLUDED.request_hash,
            response_status = NULL,
            response_body = NULL,
            created_at = NOW(),
            expires_at = NOW() + INTERVAL '24 hours'
        WHERE idempotency_keys.expires_at <= NOW()
        "#,
    )
    .bind(&idempotency_key)
    .bind(payload.merchant_id)
    .bind(&request_hash)
    .execute(&mut *tx)
    .await?;

    if claimed.rows_affected() == 0 {
        let existing = sqlx::query(
            r#"
            SELECT request_hash, response_status, response_body
            FROM idempotency_keys
            WHERE merchant_id = $1 AND idempotency_key = $2
            "#,
        )
        .bind(payload.merchant_id)
        .bind(&idempotency_key)
        .fetch_one(&mut *tx)
        .await?;

        let saved_hash: String = existing.get("request_hash");
        if saved_hash != request_hash {
            return Err(AppError::Unprocessable(
                "Idempotency-Key already used with a different request payload".into(),
            ));
        }

        let status_code: Option<i16> = existing.get("response_status");
        let body: Option<Value> = existing.get("response_body");

        return match (status_code, body) {
            (Some(code), Some(json_body)) => {
                let status = StatusCode::from_u16(code as u16).unwrap_or(StatusCode::OK);
                if status == StatusCode::ACCEPTED
                    && let Some(payment_id) = json_body
                        .get("id")
                        .and_then(|v| v.as_str())
                        .and_then(|s| Uuid::parse_str(s).ok())
                    && let Some(latest) = fetch_payment_by_id(&mut *tx, payment_id).await?
                    && latest.status != PaymentStatus::Pending
                {
                    let updated_json = serde_json::to_value(&latest)?;
                    sqlx::query(
                        r#"
                        UPDATE idempotency_keys
                        SET response_status = $1, response_body = $2
                        WHERE merchant_id = $3 AND idempotency_key = $4
                        "#,
                    )
                    .bind(StatusCode::CREATED.as_u16() as i16)
                    .bind(&updated_json)
                    .bind(payload.merchant_id)
                    .bind(&idempotency_key)
                    .execute(&mut *tx)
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

    let pending_payment: Payment = sqlx::query_as(
        r#"
        INSERT INTO payments (merchant_id, amount, currency, status)
        VALUES ($1, $2, $3, 'PENDING')
        RETURNING id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
        "#,
    )
    .bind(payload.merchant_id)
    .bind(payload.amount)
    .bind(&payload.currency)
    .fetch_one(&mut *tx)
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
            let p: Payment = sqlx::query_as(
                r#"
                UPDATE payments
                SET status = 'AUTHORIZED', external_bank_id = $1, updated_at = NOW()
                WHERE id = $2
                RETURNING id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
                "#,
            )
            .bind(bank_tx_id)
            .bind(pending_payment.id)
            .fetch_one(&mut *tx)
            .await?;
            (StatusCode::CREATED, p)
        }
        BankOutcome::Declined { bank_tx_id, reason } => {
            let p: Payment = sqlx::query_as(
                r#"
                UPDATE payments
                SET status = 'FAILED', external_bank_id = $1, failure_reason = $2, updated_at = NOW()
                WHERE id = $3
                RETURNING id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
                "#,
            )
            .bind(bank_tx_id)
            .bind(reason)
            .bind(pending_payment.id)
            .fetch_one(&mut *tx)
            .await?;
            (StatusCode::CREATED, p)
        }
        BankOutcome::TimeoutOrUnavailable(err_msg) => {
            tracing::warn!(
                "Bank timeout/error for payment {}: {}. Leaving in PENDING for reconciliation.",
                pending_payment.id,
                err_msg
            );
            (StatusCode::ACCEPTED, pending_payment)
        }
    };
    let response_json = serde_json::to_value(&final_payment)?;

    sqlx::query(
        r#"
        UPDATE idempotency_keys
        SET response_status = $1, response_body = $2
        WHERE merchant_id = $3 AND idempotency_key = $4
        "#,
    )
    .bind(http_status.as_u16() as i16)
    .bind(&response_json)
    .bind(payload.merchant_id)
    .bind(&idempotency_key)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok((http_status, Json(response_json)))
}

pub async fn get_payment(
    State(state): State<AppState>,
    Path(payment_id): Path<Uuid>,
) -> Result<Json<Payment>, AppError> {
    let payment = fetch_payment_by_id(&state.pool, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    Ok(Json(payment))
}

async fn fetch_payment_by_id<'e, E>(
    executor: E,
    payment_id: Uuid,
) -> Result<Option<Payment>, sqlx::Error>
where
    E: sqlx::PgExecutor<'e>,
{
    sqlx::query_as(
        r#"
        SELECT id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
        FROM payments
        WHERE id = $1
        "#,
    )
    .bind(payment_id)
    .fetch_optional(executor)
    .await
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
    fn app_error_maps_not_found_status() {
        let resp = AppError::NotFound("Payment missing".into()).into_response();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
}
