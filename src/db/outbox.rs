use serde_json::Value;
use sqlx::PgExecutor;
use uuid::Uuid;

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
