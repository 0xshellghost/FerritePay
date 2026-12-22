use chrono::{DateTime, Utc};
use serde_json::Value;
use sqlx::{PgExecutor, PgPool};
use uuid::Uuid;

use crate::domain::{AppError, MerchantWebhookInfo, OutboxEvent, OutboxStatus};

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct MerchantWebhookConfig {
    pub webhook_url: String,
    pub secret: String,
}

pub async fn insert_event<'e, E>(
    executor: E,
    payment_id: Uuid,
    event_type: &str,
    payload: &Value,
) -> Result<(), sqlx::Error>
where
    E: PgExecutor<'e>,
{
    sqlx::query!(
        r#"
        INSERT INTO outbox_events (payment_id, event_type, payload)
        VALUES ($1, $2, $3)
        "#,
        payment_id,
        event_type,
        payload
    )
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
    sqlx::query_as!(
        MerchantWebhookInfo,
        r#"
        INSERT INTO merchant_webhooks (merchant_id, webhook_url, secret)
        VALUES ($1, $2, $3)
        ON CONFLICT (merchant_id) DO UPDATE
        SET webhook_url = EXCLUDED.webhook_url,
            secret = EXCLUDED.secret,
            updated_at = NOW()
        RETURNING merchant_id, webhook_url, created_at, updated_at
        "#,
        merchant_id,
        webhook_url,
        secret
    )
    .fetch_one(pool)
    .await
}

pub async fn fetch_events_by_payment(
    pool: &PgPool,
    payment_id: Uuid,
) -> Result<Vec<OutboxEvent>, sqlx::Error> {
    sqlx::query_as!(
        OutboxEvent,
        r#"
        SELECT id, payment_id, event_type, payload,
               status AS "status: OutboxStatus",
               retry_count, next_retry_at, processing_started_at, last_error, delivered_at, created_at
        FROM outbox_events
        WHERE payment_id = $1
        ORDER BY created_at ASC, id ASC
        "#,
        payment_id
    )
    .fetch_all(pool)
    .await
}

pub async fn requeue_stale_processing(
    pool: &PgPool,
    stale_before: DateTime<Utc>,
) -> Result<u64, sqlx::Error> {
    let result = sqlx::query!(
        r#"
        UPDATE outbox_events
        SET status = 'PENDING',
            processing_started_at = NULL,
            last_error = COALESCE(last_error, 'Worker interrupted while processing')
        WHERE status = 'PROCESSING'
          AND processing_started_at <= $1
        "#,
        stale_before
    )
    .execute(pool)
    .await?;

    Ok(result.rows_affected())
}

pub async fn claim_pending_batch(
    pool: &PgPool,
    limit: i64,
) -> Result<Vec<OutboxEvent>, sqlx::Error> {
    // FOR UPDATE SKIP LOCKED allows multiple gateway instances to process outbox rows safely.
    sqlx::query_as!(
        OutboxEvent,
        r#"
        WITH next_batch AS (
            SELECT id
            FROM outbox_events
            WHERE status = 'PENDING'
              AND next_retry_at <= NOW()
            ORDER BY next_retry_at ASC, created_at ASC
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE outbox_events o
        SET status = 'PROCESSING',
            processing_started_at = NOW()
        FROM next_batch
        WHERE o.id = next_batch.id
        RETURNING o.id, o.payment_id, o.event_type, o.payload,
                  o.status AS "status: OutboxStatus",
                  o.retry_count, o.next_retry_at, o.processing_started_at,
                  o.last_error, o.delivered_at, o.created_at
        "#,
        limit
    )
    .fetch_all(pool)
    .await
}

pub async fn fetch_webhook_for_payment(
    pool: &PgPool,
    payment_id: Uuid,
) -> Result<Option<MerchantWebhookConfig>, sqlx::Error> {
    sqlx::query_as!(
        MerchantWebhookConfig,
        r#"
        SELECT mw.webhook_url, mw.secret
        FROM payments p
        JOIN merchant_webhooks mw ON mw.merchant_id = p.merchant_id
        WHERE p.id = $1
        "#,
        payment_id
    )
    .fetch_optional(pool)
    .await
}

pub async fn mark_delivered(pool: &PgPool, event_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query!(
        r#"
        UPDATE outbox_events
        SET status = 'DELIVERED',
            delivered_at = NOW(),
            processing_started_at = NULL,
            last_error = NULL
        WHERE id = $1 AND status = 'PROCESSING'
        "#,
        event_id
    )
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn mark_retry(
    pool: &PgPool,
    event_id: Uuid,
    retry_count: i32,
    next_retry_at: DateTime<Utc>,
    last_error: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        r#"
        UPDATE outbox_events
        SET status = 'PENDING',
            retry_count = $1,
            next_retry_at = $2,
            processing_started_at = NULL,
            last_error = $3
        WHERE id = $4 AND status = 'PROCESSING'
        "#,
        retry_count,
        next_retry_at,
        last_error,
        event_id
    )
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn mark_dead_letter(
    pool: &PgPool,
    event_id: Uuid,
    retry_count: i32,
    last_error: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        r#"
        UPDATE outbox_events
        SET status = 'DEAD_LETTER',
            retry_count = $1,
            processing_started_at = NULL,
            last_error = $2
        WHERE id = $3 AND status = 'PROCESSING'
        "#,
        retry_count,
        last_error,
        event_id
    )
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn list_events(
    pool: &PgPool,
    status: Option<OutboxStatus>,
    limit: i64,
) -> Result<Vec<OutboxEvent>, sqlx::Error> {
    sqlx::query_as!(
        OutboxEvent,
        r#"
        SELECT id, payment_id, event_type, payload,
               status AS "status: OutboxStatus",
               retry_count, next_retry_at, processing_started_at, last_error, delivered_at, created_at
        FROM outbox_events
        WHERE ($1::outbox_status IS NULL OR status = $1)
        ORDER BY created_at DESC, id DESC
        LIMIT $2
        "#,
        status as Option<OutboxStatus>,
        limit.clamp(1, 100)
    )
    .fetch_all(pool)
    .await
}

pub async fn replay_dead_letter_event(
    pool: &PgPool,
    event_id: Uuid,
) -> Result<OutboxEvent, AppError> {
    if let Some(updated) = sqlx::query_as!(
        OutboxEvent,
        r#"
        UPDATE outbox_events
        SET status = 'PENDING',
            retry_count = 0,
            next_retry_at = NOW(),
            processing_started_at = NULL,
            last_error = NULL
        WHERE id = $1 AND status = 'DEAD_LETTER'
        RETURNING id, payment_id, event_type, payload,
                  status AS "status: OutboxStatus",
                  retry_count, next_retry_at, processing_started_at, last_error, delivered_at, created_at
        "#,
        event_id
    )
    .fetch_optional(pool)
    .await?
    {
        return Ok(updated);
    }

    let existing = sqlx::query_scalar!(
        r#"SELECT status AS "status: OutboxStatus" FROM outbox_events WHERE id = $1"#,
        event_id
    )
    .fetch_optional(pool)
    .await?;

    match existing {
        None => Err(AppError::NotFound(format!(
            "Outbox event {event_id} not found"
        ))),
        Some(status) => Err(AppError::Conflict(format!(
            "Only DEAD_LETTER outbox events can be replayed (current status: {status:?})"
        ))),
    }
}
