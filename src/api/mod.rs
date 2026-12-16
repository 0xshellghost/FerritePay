use axum::{
    Json,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};

use crate::domain::{AppError, CreatePaymentRequest, Payment};

pub async fn create_payment(
    State(pool): State<PgPool>,
    headers: HeaderMap,
    Json(payload): Json<CreatePaymentRequest>,
) -> Result<(StatusCode, Json<Value>), AppError> {
    //Extract Idempotency-Key header
    let idempotency_key = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| AppError::MissingHeader("Idempotency-Key".into()))?
        .to_string();

    //Basic input validation
    let mut payload = payload;
    payload.currency = payload.currency.trim().to_ascii_uppercase();
    if payload.amount <= 0 {
        return Err(AppError::Validation("amount must be greater than 0".into()));
    }
    if payload.currency.len() != 3 {
        return Err(AppError::Validation(
            "currency must be a 3-letter ISO code".into(),
        ));
    }

    //Hash the request body to detect key reuse with different payloads
    let req_bytes = serde_json::to_vec(&payload).unwrap();
    let request_hash = hex::encode(Sha256::digest(&req_bytes));

    let mut tx = pool.begin().await?;

    //Try to claim the idempotency key atomically
    let inserted = sqlx::query(
        r#"
        INSERT INTO idempotency_keys (idempotency_key, merchant_id, request_hash)
        VALUES ($1, $2, $3)
        ON CONFLICT (merchant_id, idempotency_key) DO NOTHING
        "#,
    )
    .bind(&idempotency_key)
    .bind(payload.merchant_id)
    .bind(&request_hash)
    .execute(&mut *tx)
    .await?;

    //If the key already exists, check hash and return cached response
    if inserted.rows_affected() == 0 {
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
                Ok((status, Json(json_body)))
            }
            _ => Err(AppError::Conflict(
                "A request with this Idempotency-Key is currently in flight".into(),
            )),
        };
    }

    // 6. Create the payment in PENDING state
    let payment: Payment = sqlx::query_as(
        r#"
        INSERT INTO payments (merchant_id, amount, currency, status)
        VALUES ($1, $2, $3, 'PENDING')
        RETURNING id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
        "#,
    )
    .bind(payload.merchant_id)
    .bind(payload.amount)
    .bind(payload.currency.to_uppercase())
    .fetch_one(&mut *tx)
    .await?;

    let response_json = serde_json::to_value(&payment).unwrap();

    // 7. Save the response to the idempotency record
    sqlx::query(
        r#"
        UPDATE idempotency_keys
        SET response_status = $1, response_body = $2
        WHERE merchant_id = $3 AND idempotency_key = $4
        "#,
    )
    .bind(StatusCode::CREATED.as_u16() as i16)
    .bind(&response_json)
    .bind(payload.merchant_id)
    .bind(&idempotency_key)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    Ok((StatusCode::CREATED, Json(response_json)))
}
