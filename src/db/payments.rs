use chrono::{DateTime, Utc};
use sqlx::{PgExecutor, PgPool};
use uuid::Uuid;

use crate::{
    db::{ledger, outbox},
    domain::{AppError, CaptureRecord, Payment, PaymentStatus, RefundRecord},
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
    sqlx::query_as!(
        Payment,
        r#"
        INSERT INTO payments (merchant_id, amount, currency, status)
        VALUES ($1, $2, $3, 'PENDING')
        RETURNING id, merchant_id, amount, currency, captured_amount, refunded_amount,
                  status AS "status: PaymentStatus",
                  external_bank_id, failure_reason, expires_at, created_at, updated_at
        "#,
        merchant_id,
        amount,
        currency
    )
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
    sqlx::query_as!(
        Payment,
        r#"
        SELECT id, merchant_id, amount, currency, captured_amount, refunded_amount,
               status AS "status: PaymentStatus",
               external_bank_id, failure_reason, expires_at, created_at, updated_at
        FROM payments
        WHERE id = $1
        "#,
        payment_id
    )
    .fetch_optional(executor)
    .await
}

pub async fn fetch_in_progress(
    pool: &PgPool,
    cutoff: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<Payment>, sqlx::Error> {
    // Uses partial index idx_payments_in_progress (updated_at WHERE status IN ('PENDING', 'CAPTURING', 'REFUNDING')).
    sqlx::query_as!(
        Payment,
        r#"
        SELECT id, merchant_id, amount, currency, captured_amount, refunded_amount,
               status AS "status: PaymentStatus",
               external_bank_id, failure_reason, expires_at, created_at, updated_at
        FROM payments
        WHERE status IN ('PENDING', 'CAPTURING', 'REFUNDING')
          AND updated_at <= $1
        ORDER BY updated_at ASC
        LIMIT $2
        "#,
        cutoff,
        limit
    )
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
    let updated = sqlx::query_as!(
        Payment,
        r#"
        UPDATE payments
        SET status = $1,
            external_bank_id = $2,
            failure_reason = $3,
            updated_at = NOW()
        WHERE id = $4 AND status = 'PENDING'
        RETURNING id, merchant_id, amount, currency, captured_amount, refunded_amount,
                  status AS "status: PaymentStatus",
                  external_bank_id, failure_reason, expires_at, created_at, updated_at
        "#,
        status as PaymentStatus,
        external_bank_id,
        failure_reason,
        payment_id
    )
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

pub async fn begin_capture(
    pool: &PgPool,
    payment_id: Uuid,
    requested_amount: Option<i64>,
) -> Result<(Payment, CaptureRecord), AppError> {
    let mut tx = pool.begin().await?;

    let payment = sqlx::query_as!(
        Payment,
        r#"
        SELECT id, merchant_id, amount, currency, captured_amount, refunded_amount,
               status AS "status: PaymentStatus",
               external_bank_id, failure_reason, expires_at, created_at, updated_at
        FROM payments
        WHERE id = $1
        FOR UPDATE
        "#,
        payment_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    let remaining = payment.amount - payment.captured_amount;
    if !matches!(
        payment.status,
        PaymentStatus::Authorized | PaymentStatus::Captured
    ) || remaining <= 0
    {
        return Err(AppError::Conflict(format!(
            "Cannot capture payment {payment_id} in status {:?} (remaining={remaining})",
            payment.status
        )));
    }

    let capture_amount = requested_amount.unwrap_or(remaining);
    if capture_amount <= 0 || capture_amount > remaining {
        return Err(AppError::Validation(format!(
            "capture amount must be between 1 and {remaining}"
        )));
    }

    let updated_payment = sqlx::query_as!(
        Payment,
        r#"
        UPDATE payments
        SET status = 'CAPTURING', updated_at = NOW()
        WHERE id = $1
        RETURNING id, merchant_id, amount, currency, captured_amount, refunded_amount,
                  status AS "status: PaymentStatus",
                  external_bank_id, failure_reason, expires_at, created_at, updated_at
        "#,
        payment_id
    )
    .fetch_one(&mut *tx)
    .await?;

    let capture = sqlx::query_as!(
        CaptureRecord,
        r#"
        INSERT INTO captures (payment_id, amount, status)
        VALUES ($1, $2, 'PENDING')
        RETURNING id, payment_id, amount, external_bank_id, status, failure_reason, created_at, updated_at
        "#,
        payment_id,
        capture_amount
    )
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok((updated_payment, capture))
}

pub async fn complete_capture(
    pool: &PgPool,
    payment_id: Uuid,
    capture_id: Uuid,
    external_bank_id: Option<&str>,
    fee_bps: i64,
) -> Result<Payment, AppError> {
    let mut tx = pool.begin().await?;

    let capture = sqlx::query_as!(
        CaptureRecord,
        r#"
        UPDATE captures
        SET status = 'SUCCEEDED',
            external_bank_id = COALESCE($1, external_bank_id),
            updated_at = NOW()
        WHERE id = $2 AND payment_id = $3 AND status = 'PENDING'
        RETURNING id, payment_id, amount, external_bank_id, status, failure_reason, created_at, updated_at
        "#,
        external_bank_id,
        capture_id,
        payment_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    let Some(capture) = capture else {
        return Err(AppError::Conflict(format!(
            "Capture {capture_id} is no longer pending"
        )));
    };

    let updated = sqlx::query_as!(
        Payment,
        r#"
        UPDATE payments
        SET captured_amount = captured_amount + $1,
            status = 'CAPTURED',
            updated_at = NOW()
        WHERE id = $2 AND status = 'CAPTURING'
        RETURNING id, merchant_id, amount, currency, captured_amount, refunded_amount,
                  status AS "status: PaymentStatus",
                  external_bank_id, failure_reason, expires_at, created_at, updated_at
        "#,
        capture.amount,
        payment_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    let Some(payment) = updated else {
        return Err(transition_error(&mut *tx, payment_id, "complete capture").await?);
    };

    ledger::post_capture_entries(&mut tx, &payment, capture.amount, fee_bps).await?;
    let payload = serde_json::to_value(&payment)?;
    outbox::insert_event(&mut *tx, payment.id, "payment.captured", &payload).await?;

    tx.commit().await?;
    Ok(payment)
}

pub async fn fail_capture(
    pool: &PgPool,
    payment_id: Uuid,
    capture_id: Uuid,
    reason: &str,
) -> Result<Payment, AppError> {
    let mut tx = pool.begin().await?;

    sqlx::query!(
        r#"
        UPDATE captures
        SET status = 'FAILED', failure_reason = $1, updated_at = NOW()
        WHERE id = $2 AND payment_id = $3 AND status = 'PENDING'
        "#,
        reason,
        capture_id,
        payment_id
    )
    .execute(&mut *tx)
    .await?;

    let restored = sqlx::query_as!(
        Payment,
        r#"
        UPDATE payments
        SET status = CASE WHEN captured_amount > 0 THEN 'CAPTURED'::payment_status ELSE 'AUTHORIZED'::payment_status END,
            updated_at = NOW()
        WHERE id = $1 AND status = 'CAPTURING'
        RETURNING id, merchant_id, amount, currency, captured_amount, refunded_amount,
                  status AS "status: PaymentStatus",
                  external_bank_id, failure_reason, expires_at, created_at, updated_at
        "#,
        payment_id
    )
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(restored)
}

pub async fn begin_refund(
    pool: &PgPool,
    payment_id: Uuid,
    requested_amount: Option<i64>,
) -> Result<(Payment, RefundRecord), AppError> {
    let mut tx = pool.begin().await?;

    let payment = sqlx::query_as!(
        Payment,
        r#"
        SELECT id, merchant_id, amount, currency, captured_amount, refunded_amount,
               status AS "status: PaymentStatus",
               external_bank_id, failure_reason, expires_at, created_at, updated_at
        FROM payments
        WHERE id = $1
        FOR UPDATE
        "#,
        payment_id
    )
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;

    let remaining = payment.captured_amount - payment.refunded_amount;
    if payment.status != PaymentStatus::Captured || remaining <= 0 {
        return Err(AppError::Conflict(format!(
            "Cannot refund payment {payment_id} in status {:?} (remaining={remaining})",
            payment.status
        )));
    }

    let refund_amount = requested_amount.unwrap_or(remaining);
    if refund_amount <= 0 || refund_amount > remaining {
        return Err(AppError::Validation(format!(
            "refund amount must be between 1 and {remaining}"
        )));
    }

    let updated_payment = sqlx::query_as!(
        Payment,
        r#"
        UPDATE payments
        SET status = 'REFUNDING', updated_at = NOW()
        WHERE id = $1
        RETURNING id, merchant_id, amount, currency, captured_amount, refunded_amount,
                  status AS "status: PaymentStatus",
                  external_bank_id, failure_reason, expires_at, created_at, updated_at
        "#,
        payment_id
    )
    .fetch_one(&mut *tx)
    .await?;

    let refund = sqlx::query_as!(
        RefundRecord,
        r#"
        INSERT INTO refunds (payment_id, amount, status)
        VALUES ($1, $2, 'PENDING')
        RETURNING id, payment_id, amount, external_bank_id, status, failure_reason, created_at, updated_at
        "#,
        payment_id,
        refund_amount
    )
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok((updated_payment, refund))
}

pub async fn complete_refund(
    pool: &PgPool,
    payment_id: Uuid,
    refund_id: Uuid,
    external_bank_id: Option<&str>,
) -> Result<Payment, AppError> {
    let mut tx = pool.begin().await?;

    let current = fetch_by_id(&mut *tx, payment_id)
        .await?
        .ok_or_else(|| AppError::NotFound(format!("Payment {payment_id} not found")))?;
    let remaining_captured_before = current.captured_amount - current.refunded_amount;

    let refund = sqlx::query_as!(
        RefundRecord,
        r#"
        UPDATE refunds
        SET status = 'SUCCEEDED',
            external_bank_id = COALESCE($1, external_bank_id),
            updated_at = NOW()
        WHERE id = $2 AND payment_id = $3 AND status = 'PENDING'
        RETURNING id, payment_id, amount, external_bank_id, status, failure_reason, created_at, updated_at
        "#,
        external_bank_id,
        refund_id,
        payment_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    let Some(refund) = refund else {
        return Err(AppError::Conflict(format!(
            "Refund {refund_id} is no longer pending"
        )));
    };

    let updated = sqlx::query_as!(
        Payment,
        r#"
        UPDATE payments
        SET refunded_amount = refunded_amount + $1,
            status = CASE
                WHEN refunded_amount + $1 >= captured_amount THEN 'REFUNDED'::payment_status
                ELSE 'CAPTURED'::payment_status
            END,
            updated_at = NOW()
        WHERE id = $2 AND status = 'REFUNDING'
        RETURNING id, merchant_id, amount, currency, captured_amount, refunded_amount,
                  status AS "status: PaymentStatus",
                  external_bank_id, failure_reason, expires_at, created_at, updated_at
        "#,
        refund.amount,
        payment_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    let Some(payment) = updated else {
        return Err(transition_error(&mut *tx, payment_id, "complete refund").await?);
    };

    ledger::post_partial_refund_entries(
        &mut tx,
        &payment,
        refund.amount,
        remaining_captured_before,
    )
    .await?;

    let payload = serde_json::to_value(&payment)?;
    outbox::insert_event(&mut *tx, payment.id, "payment.refunded", &payload).await?;

    tx.commit().await?;
    Ok(payment)
}

pub async fn fail_refund(
    pool: &PgPool,
    payment_id: Uuid,
    refund_id: Uuid,
    reason: &str,
) -> Result<Payment, AppError> {
    let mut tx = pool.begin().await?;

    sqlx::query!(
        r#"
        UPDATE refunds
        SET status = 'FAILED', failure_reason = $1, updated_at = NOW()
        WHERE id = $2 AND payment_id = $3 AND status = 'PENDING'
        "#,
        reason,
        refund_id,
        payment_id
    )
    .execute(&mut *tx)
    .await?;

    let restored = sqlx::query_as!(
        Payment,
        r#"
        UPDATE payments
        SET status = 'CAPTURED', updated_at = NOW()
        WHERE id = $1 AND status = 'REFUNDING'
        RETURNING id, merchant_id, amount, currency, captured_amount, refunded_amount,
                  status AS "status: PaymentStatus",
                  external_bank_id, failure_reason, expires_at, created_at, updated_at
        "#,
        payment_id
    )
    .fetch_one(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(restored)
}

pub async fn void_authorized_payment(pool: &PgPool, payment_id: Uuid) -> Result<Payment, AppError> {
    let mut tx = pool.begin().await?;

    let updated = sqlx::query_as!(
        Payment,
        r#"
        UPDATE payments
        SET status = 'VOIDED', updated_at = NOW()
        WHERE id = $1 AND status = 'AUTHORIZED' AND captured_amount = 0
        RETURNING id, merchant_id, amount, currency, captured_amount, refunded_amount,
                  status AS "status: PaymentStatus",
                  external_bank_id, failure_reason, expires_at, created_at, updated_at
        "#,
        payment_id
    )
    .fetch_optional(&mut *tx)
    .await?;

    let payment = match updated {
        Some(p) => p,
        None => return Err(transition_error(&mut *tx, payment_id, "void").await?),
    };

    let payload = serde_json::to_value(&payment)?;
    outbox::insert_event(&mut *tx, payment.id, "payment.voided", &payload).await?;

    tx.commit().await?;
    Ok(payment)
}

pub async fn expire_stale_authorizations(pool: &PgPool, limit: i64) -> Result<usize, AppError> {
    let mut tx = pool.begin().await?;

    let expired = sqlx::query_as!(
        Payment,
        r#"
        WITH stale AS (
            SELECT id
            FROM payments
            WHERE status = 'AUTHORIZED'
              AND captured_amount = 0
              AND expires_at <= NOW()
            ORDER BY expires_at ASC
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE payments p
        SET status = 'VOIDED',
            failure_reason = COALESCE(p.failure_reason, 'Authorization expired'),
            updated_at = NOW()
        FROM stale
        WHERE p.id = stale.id
        RETURNING p.id, p.merchant_id, p.amount, p.currency, p.captured_amount, p.refunded_amount,
                  p.status AS "status: PaymentStatus",
                  p.external_bank_id, p.failure_reason, p.expires_at, p.created_at, p.updated_at
        "#,
        limit
    )
    .fetch_all(&mut *tx)
    .await?;

    for payment in &expired {
        let payload = serde_json::to_value(payment)?;
        outbox::insert_event(&mut *tx, payment.id, "payment.expired", &payload).await?;
    }

    tx.commit().await?;
    Ok(expired.len())
}

pub async fn fetch_pending_capture(
    pool: &PgPool,
    payment_id: Uuid,
) -> Result<Option<CaptureRecord>, sqlx::Error> {
    sqlx::query_as!(
        CaptureRecord,
        r#"
        SELECT id, payment_id, amount, external_bank_id, status, failure_reason, created_at, updated_at
        FROM captures
        WHERE payment_id = $1 AND status = 'PENDING'
        ORDER BY created_at DESC
        LIMIT 1
        "#,
        payment_id
    )
    .fetch_optional(pool)
    .await
}

pub async fn fetch_pending_refund(
    pool: &PgPool,
    payment_id: Uuid,
) -> Result<Option<RefundRecord>, sqlx::Error> {
    sqlx::query_as!(
        RefundRecord,
        r#"
        SELECT id, payment_id, amount, external_bank_id, status, failure_reason, created_at, updated_at
        FROM refunds
        WHERE payment_id = $1 AND status = 'PENDING'
        ORDER BY created_at DESC
        LIMIT 1
        "#,
        payment_id
    )
    .fetch_optional(pool)
    .await
}

pub async fn fetch_captures_by_payment(
    pool: &PgPool,
    payment_id: Uuid,
) -> Result<Vec<CaptureRecord>, sqlx::Error> {
    sqlx::query_as!(
        CaptureRecord,
        r#"
        SELECT id, payment_id, amount, external_bank_id, status, failure_reason, created_at, updated_at
        FROM captures
        WHERE payment_id = $1
        ORDER BY created_at ASC, id ASC
        "#,
        payment_id
    )
    .fetch_all(pool)
    .await
}

pub async fn fetch_refunds_by_payment(
    pool: &PgPool,
    payment_id: Uuid,
) -> Result<Vec<RefundRecord>, sqlx::Error> {
    sqlx::query_as!(
        RefundRecord,
        r#"
        SELECT id, payment_id, amount, external_bank_id, status, failure_reason, created_at, updated_at
        FROM refunds
        WHERE payment_id = $1
        ORDER BY created_at ASC, id ASC
        "#,
        payment_id
    )
    .fetch_all(pool)
    .await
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

pub fn encode_payment_cursor(created_at: DateTime<Utc>, id: Uuid) -> String {
    format!("{}:{}", created_at.timestamp_micros(), id)
}

pub fn decode_payment_cursor(raw: &str) -> Result<(DateTime<Utc>, Uuid), AppError> {
    let (ts_str, id_str) = raw
        .trim()
        .split_once(':')
        .ok_or_else(|| AppError::Validation("Malformed pagination cursor".into()))?;
    let micros: i64 = ts_str
        .parse()
        .map_err(|_| AppError::Validation("Malformed cursor timestamp".into()))?;
    let ts = DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| AppError::Validation("Out-of-range cursor timestamp".into()))?;
    let id =
        Uuid::parse_str(id_str).map_err(|_| AppError::Validation("Malformed cursor ID".into()))?;
    Ok((ts, id))
}

pub async fn list_payments_cursor(
    pool: &PgPool,
    merchant_id: Option<Uuid>,
    status: Option<PaymentStatus>,
    cursor: Option<(DateTime<Utc>, Uuid)>,
    limit: i64,
) -> Result<(Vec<Payment>, Option<String>), sqlx::Error> {
    let clamped_limit = limit.clamp(1, 100);
    let fetch_limit = clamped_limit + 1;
    let (cursor_ts, cursor_id) = match cursor {
        Some((ts, id)) => (Some(ts), Some(id)),
        None => (None, None),
    };

    let mut rows = sqlx::query_as!(
        Payment,
        r#"
        SELECT id, merchant_id, amount, currency, captured_amount, refunded_amount,
               status AS "status: PaymentStatus",
               external_bank_id, failure_reason, expires_at, created_at, updated_at
        FROM payments
        WHERE ($1::UUID IS NULL OR merchant_id = $1)
          AND ($2::payment_status IS NULL OR status = $2)
          AND (
              $3::TIMESTAMPTZ IS NULL
              OR (created_at, id) < ($3, $4)
          )
        ORDER BY created_at DESC, id DESC
        LIMIT $5
        "#,
        merchant_id,
        status as Option<PaymentStatus>,
        cursor_ts,
        cursor_id,
        fetch_limit
    )
    .fetch_all(pool)
    .await?;

    let next_cursor = if rows.len() > clamped_limit as usize {
        rows.truncate(clamped_limit as usize);
        rows.last()
            .map(|last| encode_payment_cursor(last.created_at, last.id))
    } else {
        None
    };

    Ok((rows, next_cursor))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_cursor_and_rejects_malformed_inputs() {
        let now = DateTime::from_timestamp_micros(1_700_000_123_456).unwrap();
        let id = Uuid::new_v4();
        let encoded = encode_payment_cursor(now, id);
        let (decoded_ts, decoded_id) = decode_payment_cursor(&encoded).unwrap();
        assert_eq!(decoded_ts, now);
        assert_eq!(decoded_id, id);

        assert!(matches!(
            decode_payment_cursor("not-a-cursor"),
            Err(AppError::Validation(_))
        ));
        assert!(matches!(
            decode_payment_cursor("abc:not-a-uuid"),
            Err(AppError::Validation(_))
        ));
    }
}
