use chrono::{DateTime, Utc};
use sqlx::{PgExecutor, PgPool};
use uuid::Uuid;

use crate::{
    db::{ledger, outbox},
    domain::{AppError, Payment, PaymentStatus},
};

pub async fn insert_pending<'e, E>(
    executor: E,
    merchant_id: Uuid,
    amount: i64,
    currency: &str,
) -> Result<Payment, sqlx::Error>
where
    E: PgExecutor<'e>,
{
    sqlx::query_as(
        r#"
        INSERT INTO payments (merchant_id, amount, currency, status)
        VALUES ($1, $2, $3, 'PENDING')
        RETURNING id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
        "#,
    )
    .bind(merchant_id)
    .bind(amount)
    .bind(currency)
    .fetch_one(executor)
    .await
}

pub async fn fetch_by_id<'e, E>(
    executor: E,
    payment_id: Uuid,
) -> Result<Option<Payment>, sqlx::Error>
where
    E: PgExecutor<'e>,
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

pub async fn fetch_stuck_pending(
    pool: &PgPool,
    cutoff: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<Payment>, sqlx::Error> {
    // Uses partial index idx_payments_stuck_pending (created_at WHERE status = 'PENDING').
    sqlx::query_as(
        r#"
        SELECT id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
        FROM payments
        WHERE status = 'PENDING'
          AND created_at <= $1
        ORDER BY created_at ASC
        LIMIT $2
        "#,
    )
    .bind(cutoff)
    .bind(limit)
    .fetch_all(pool)
    .await
}

pub async fn settle_pending_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    payment_id: Uuid,
    status: PaymentStatus,
    external_bank_id: Option<&str>,
    failure_reason: Option<&str>,
    event_type: &str,
) -> Result<Option<Payment>, AppError> {
    // Guard on status = 'PENDING' so concurrent workers/requests cannot settle the same payment twice.
    let updated: Option<Payment> = sqlx::query_as(
        r#"
        UPDATE payments
        SET status = $1,
            external_bank_id = $2,
            failure_reason = $3,
            updated_at = NOW()
        WHERE id = $4 AND status = 'PENDING'
        RETURNING id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
        "#,
    )
    .bind(&status)
    .bind(external_bank_id)
    .bind(failure_reason)
    .bind(payment_id)
    .fetch_optional(&mut **tx)
    .await?;

    let Some(updated_payment) = updated else {
        return Ok(None);
    };

    let payload = serde_json::to_value(&updated_payment)?;
    outbox::insert_event(&mut **tx, updated_payment.id, event_type, &payload).await?;
    Ok(Some(updated_payment))
}

pub async fn settle_pending_with_outbox(
    pool: &PgPool,
    payment_id: Uuid,
    status: PaymentStatus,
    external_bank_id: Option<&str>,
    failure_reason: Option<&str>,
    event_type: &str,
) -> Result<Option<Payment>, AppError> {
    let mut tx = pool.begin().await?;
    let settled = settle_pending_in_tx(
        &mut tx,
        payment_id,
        status,
        external_bank_id,
        failure_reason,
        event_type,
    )
    .await?;

    if settled.is_some() {
        tx.commit().await?;
    }
    Ok(settled)
}

pub async fn capture_authorized_payment(
    pool: &PgPool,
    payment_id: Uuid,
    fee_bps: i64,
) -> Result<Payment, AppError> {
    let mut tx = pool.begin().await?;

    let updated: Option<Payment> = sqlx::query_as(
        r#"
        UPDATE payments
        SET status = 'CAPTURED', updated_at = NOW()
        WHERE id = $1 AND status = 'AUTHORIZED'
        RETURNING id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
        "#,
    )
    .bind(payment_id)
    .fetch_optional(&mut *tx)
    .await?;

    let payment = match updated {
        Some(p) => p,
        None => {
            return Err(transition_error(&mut *tx, payment_id, "capture").await?);
        }
    };

    ledger::post_capture_entries(&mut tx, &payment, fee_bps).await?;
    let payload = serde_json::to_value(&payment)?;
    outbox::insert_event(&mut *tx, payment.id, "payment.captured", &payload).await?;

    tx.commit().await?;
    Ok(payment)
}

pub async fn refund_captured_payment(pool: &PgPool, payment_id: Uuid) -> Result<Payment, AppError> {
    let mut tx = pool.begin().await?;

    let updated: Option<Payment> = sqlx::query_as(
        r#"
        UPDATE payments
        SET status = 'REFUNDED', updated_at = NOW()
        WHERE id = $1 AND status = 'CAPTURED'
        RETURNING id, merchant_id, amount, currency, status, external_bank_id, failure_reason, created_at, updated_at
        "#,
    )
    .bind(payment_id)
    .fetch_optional(&mut *tx)
    .await?;

    let payment = match updated {
        Some(p) => p,
        None => {
            return Err(transition_error(&mut *tx, payment_id, "refund").await?);
        }
    };

    ledger::post_refund_entries(&mut tx, &payment).await?;
    let payload = serde_json::to_value(&payment)?;
    outbox::insert_event(&mut *tx, payment.id, "payment.refunded", &payload).await?;

    tx.commit().await?;
    Ok(payment)
}

async fn transition_error<'e, E>(
    executor: E,
    payment_id: Uuid,
    action: &str,
) -> Result<AppError, sqlx::Error>
where
    E: PgExecutor<'e>,
{
    match fetch_by_id(executor, payment_id).await? {
        None => Ok(AppError::NotFound(format!(
            "Payment {payment_id} not found"
        ))),
        Some(existing) => Ok(AppError::Conflict(format!(
            "Cannot {action} payment {payment_id} in status {:?}",
            existing.status
        ))),
    }
}
