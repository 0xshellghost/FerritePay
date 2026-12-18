use serde_json::Value;
use sqlx::{PgExecutor, Postgres, Row, Transaction};
use uuid::Uuid;

pub struct ExistingIdempotencyRecord {
    pub request_hash: String,
    pub response_status: Option<i16>,
    pub response_body: Option<Value>,
}

pub enum ClaimResult {
    Claimed,
    Existing(ExistingIdempotencyRecord),
}

pub async fn claim_key(
    tx: &mut Transaction<'_, Postgres>,
    merchant_id: Uuid,
    idempotency_key: &str,
    request_hash: &str,
) -> Result<ClaimResult, sqlx::Error> {
    let inserted = sqlx::query(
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
    .bind(idempotency_key)
    .bind(merchant_id)
    .bind(request_hash)
    .execute(&mut **tx)
    .await?;

    if inserted.rows_affected() > 0 {
        return Ok(ClaimResult::Claimed);
    }

    let row = sqlx::query(
        r#"
        SELECT request_hash, response_status, response_body
        FROM idempotency_keys
        WHERE merchant_id = $1 AND idempotency_key = $2
        "#,
    )
    .bind(merchant_id)
    .bind(idempotency_key)
    .fetch_one(&mut **tx)
    .await?;

    Ok(ClaimResult::Existing(ExistingIdempotencyRecord {
        request_hash: row.get("request_hash"),
        response_status: row.get("response_status"),
        response_body: row.get("response_body"),
    }))
}

pub async fn save_response<'e, E>(
    executor: E,
    merchant_id: Uuid,
    idempotency_key: &str,
    response_status: i16,
    response_body: &Value,
) -> Result<(), sqlx::Error>
where
    E: PgExecutor<'e>,
{
    sqlx::query(
        r#"
        UPDATE idempotency_keys
        SET response_status = $1, response_body = $2
        WHERE merchant_id = $3 AND idempotency_key = $4
        "#,
    )
    .bind(response_status)
    .bind(response_body)
    .bind(merchant_id)
    .bind(idempotency_key)
    .execute(executor)
    .await?;

    Ok(())
}
