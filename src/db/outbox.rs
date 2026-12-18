use serde_json::Value;
use sqlx::{PgExecutor, PgPool};
use uuid::Uuid;

use crate::domain::{MerchantWebhookInfo, OutboxEvent};

pub async fn insert_event<'e, E>(
    executor: E,
    payment_id: Uuid,
    event_type: &str,
    payload: &Value,
) -> Result<(), sqlx::Error>
where
    E: PgExecutor<'e>,
{
    sqlx::query(
        r#"
        INSERT INTO outbox_events (payment_id, event_type, payload)
        VALUES ($1, $2, $3)
        "#,
    )
    .bind(payment_id)
    .bind(event_type)
    .bind(payload)
    .execute(executor)
    .await?;

    Ok(())
}

pub async fn upsert_merchant_webhook(
    pool: &PgPool,
    merchant_id: Uuid,
    webhook_url: &str,
    secret: &str,
) -> Result<MerchantWebhookInfo, sqlx::Error> {
    sqlx::query_as(
        r#"
        INSERT INTO merchant_webhooks (merchant_id, webhook_url, secret)
        VALUES ($1, $2, $3)
        ON CONFLICT (merchant_id) DO UPDATE
        SET webhook_url = EXCLUDED.webhook_url,
            secret = EXCLUDED.secret,
            updated_at = NOW()
        RETURNING merchant_id, webhook_url, created_at, updated_at
        "#,
    )
    .bind(merchant_id)
    .bind(webhook_url)
    .bind(secret)
    .fetch_one(pool)
    .await
}

pub async fn fetch_events_by_payment(
    pool: &PgPool,
    payment_id: Uuid,
) -> Result<Vec<OutboxEvent>, sqlx::Error> {
    sqlx::query_as(
        r#"
        SELECT id, payment_id, event_type, payload, status, retry_count,
               next_retry_at, processing_started_at, last_error, delivered_at, created_at
        FROM outbox_events
        WHERE payment_id = $1
        ORDER BY created_at ASC, id ASC
        "#,
    )
    .bind(payment_id)
    .fetch_all(pool)
    .await
}
