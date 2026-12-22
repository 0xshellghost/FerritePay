use sqlx::PgPool;
use std::time::Duration;
use tokio::sync::watch;

use super::read_env_u64;

#[derive(Debug, Clone)]
pub struct RetentionConfig {
    pub poll_interval: Duration,
    pub outbox_delivered_retention: Duration,
    pub batch_size: i64,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(3600),
            outbox_delivered_retention: Duration::from_secs(7 * 24 * 3600),
            batch_size: 500,
        }
    }
}

impl RetentionConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Some(secs) = read_env_u64("RETENTION_POLL_INTERVAL_SECS") {
            cfg.poll_interval = Duration::from_secs(secs.max(10));
        }
        if let Some(hours) = read_env_u64("OUTBOX_RETENTION_HOURS") {
            cfg.outbox_delivered_retention = Duration::from_secs(hours.max(1) * 3600);
        }
        if let Some(batch) = read_env_u64("RETENTION_BATCH_SIZE") {
            cfg.batch_size = batch.clamp(1, 10_000) as i64;
        }
        cfg
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetentionReport {
    pub idempotency_keys_deleted: u64,
    pub outbox_events_deleted: u64,
}

/// Prunes one bounded batch of expired idempotency keys and aged DELIVERED
/// outbox events. DEAD_LETTER and PENDING outbox rows are always preserved.
pub async fn prune_once(
    pool: &PgPool,
    cfg: &RetentionConfig,
) -> Result<RetentionReport, sqlx::Error> {
    let idem_res = sqlx::query!(
        r#"
        DELETE FROM idempotency_keys
        WHERE ctid IN (
            SELECT ctid
            FROM idempotency_keys
            WHERE expires_at < NOW()
            ORDER BY expires_at ASC
            LIMIT $1
        )
        "#,
        cfg.batch_size
    )
    .execute(pool)
    .await?;

    let outbox_retention_secs = cfg.outbox_delivered_retention.as_secs() as f64;
    let outbox_res = sqlx::query!(
        r#"
        DELETE FROM outbox_events
        WHERE id IN (
            SELECT id
            FROM outbox_events
            WHERE status = 'DELIVERED'
              AND delivered_at IS NOT NULL
              AND delivered_at < NOW() - ($1::DOUBLE PRECISION * INTERVAL '1 second')
            ORDER BY delivered_at ASC
            LIMIT $2
        )
        "#,
        outbox_retention_secs,
        cfg.batch_size
    )
    .execute(pool)
    .await?;

    Ok(RetentionReport {
        idempotency_keys_deleted: idem_res.rows_affected(),
        outbox_events_deleted: outbox_res.rows_affected(),
    })
}

pub async fn run(pool: PgPool, cfg: RetentionConfig, mut shutdown_rx: watch::Receiver<bool>) {
    tracing::info!(
        "Retention worker started (poll={:?}, outbox_retention={:?}, batch={})",
        cfg.poll_interval,
        cfg.outbox_delivered_retention,
        cfg.batch_size
    );

    loop {
        if *shutdown_rx.borrow() {
            break;
        }

        match prune_once(&pool, &cfg).await {
            Ok(report)
                if report.idempotency_keys_deleted > 0 || report.outbox_events_deleted > 0 =>
            {
                tracing::info!(
                    "Retention pruned {} expired idempotency key(s) and {} delivered outbox event(s)",
                    report.idempotency_keys_deleted,
                    report.outbox_events_deleted
                );
            }
            Ok(_) => {}
            Err(e) => tracing::error!("Retention worker pass failed: {:?}", e),
        }

        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(cfg.poll_interval) => {}
        }
    }

    tracing::info!("Retention worker stopped.");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_config_has_safe_defaults() {
        let cfg = RetentionConfig::default();
        assert_eq!(cfg.poll_interval, Duration::from_secs(3600));
        assert_eq!(
            cfg.outbox_delivered_retention,
            Duration::from_secs(7 * 24 * 3600)
        );
        assert_eq!(cfg.batch_size, 500);
    }
}
