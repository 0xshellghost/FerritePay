use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sqlx::PgPool;
use std::{env, time::Duration};
use tokio::sync::watch;

use crate::{
    db,
    domain::{AppError, PaymentStatus},
    providers::{BankStatusLookup, MockBankClient},
};

#[derive(Debug, Clone)]
pub struct ReconciliationConfig {
    pub poll_interval: Duration,
    pub stale_after: Duration,
    pub not_found_fail_after: Duration,
    pub batch_size: i64,
}

impl Default for ReconciliationConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(5),
            stale_after: Duration::from_secs(10),
            not_found_fail_after: Duration::from_secs(60),
            batch_size: 50,
        }
    }
}

impl ReconciliationConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Some(secs) = read_env_u64("RECONCILIATION_INTERVAL_SECS") {
            cfg.poll_interval = Duration::from_secs(secs.max(1));
        }
        if let Some(secs) = read_env_u64("RECONCILIATION_STALE_SECS") {
            cfg.stale_after = Duration::from_secs(secs.max(1));
        }
        if let Some(secs) = read_env_u64("RECONCILIATION_NOT_FOUND_FAIL_SECS") {
            cfg.not_found_fail_after = Duration::from_secs(secs.max(1));
        }
        cfg
    }
}

fn read_env_u64(key: &str) -> Option<u64> {
    env::var(key).ok()?.trim().parse::<u64>().ok()
}

#[derive(Debug, PartialEq, Eq)]
struct SettlementDecision {
    status: PaymentStatus,
    external_bank_id: Option<String>,
    failure_reason: Option<String>,
    event_type: &'static str,
}

fn decide_settlement(
    lookup: BankStatusLookup,
    payment_age: ChronoDuration,
    not_found_fail_after: Duration,
) -> Option<SettlementDecision> {
    match lookup {
        BankStatusLookup::Authorized { bank_tx_id } => Some(SettlementDecision {
            status: PaymentStatus::Authorized,
            external_bank_id: Some(bank_tx_id),
            failure_reason: None,
            event_type: "payment.authorized",
        }),
        BankStatusLookup::Declined { bank_tx_id, reason } => Some(SettlementDecision {
            status: PaymentStatus::Failed,
            external_bank_id: Some(bank_tx_id),
            failure_reason: Some(reason),
            event_type: "payment.failed",
        }),
        BankStatusLookup::NotFound => {
            let cutoff = ChronoDuration::from_std(not_found_fail_after)
                .unwrap_or_else(|_| ChronoDuration::seconds(60));
            if payment_age >= cutoff {
                Some(SettlementDecision {
                    status: PaymentStatus::Failed,
                    external_bank_id: None,
                    failure_reason: Some(
                        "Transaction not found at bank during reconciliation".into(),
                    ),
                    event_type: "payment.failed",
                })
            } else {
                None
            }
        }
        BankStatusLookup::TransientError(err) => {
            tracing::warn!("Bank status lookup failed during reconciliation: {err}");
            None
        }
    }
}

pub async fn run(
    pool: PgPool,
    bank_client: MockBankClient,
    config: ReconciliationConfig,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    tracing::info!(
        "Reconciliation worker started (interval={}s, stale_after={}s)",
        config.poll_interval.as_secs(),
        config.stale_after.as_secs()
    );

    loop {
        if *shutdown_rx.borrow() {
            tracing::info!("Reconciliation worker shutting down");
            break;
        }

        match reconcile_once(&pool, &bank_client, &config).await {
            Ok(settled) if settled > 0 => {
                tracing::info!("Reconciliation cycle settled {settled} payment(s)");
            }
            Ok(_) => {}
            Err(e) => {
                tracing::error!("Reconciliation cycle failed: {e:?}");
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(config.poll_interval) => {}
            _ = shutdown_rx.changed() => {
                tracing::info!("Reconciliation worker received shutdown signal");
                break;
            }
        }
    }
}

pub async fn reconcile_once(
    pool: &PgPool,
    bank_client: &MockBankClient,
    config: &ReconciliationConfig,
) -> Result<usize, AppError> {
    let stale_duration = ChronoDuration::from_std(config.stale_after)
        .unwrap_or_else(|_| ChronoDuration::seconds(10));
    let cutoff: DateTime<Utc> = Utc::now() - stale_duration;

    let stuck_payments = db::payments::fetch_stuck_pending(pool, cutoff, config.batch_size).await?;

    let mut settled = 0usize;

    for payment in stuck_payments {
        let lookup = bank_client.get_status(payment.id).await;
        let age = Utc::now() - payment.created_at;

        let Some(decision) = decide_settlement(lookup, age, config.not_found_fail_after) else {
            continue;
        };

        if let Some(updated) = db::payments::settle_pending_with_outbox(
            pool,
            payment.id,
            decision.status,
            decision.external_bank_id.as_deref(),
            decision.failure_reason.as_deref(),
            decision.event_type,
        )
        .await?
        {
            tracing::info!("Reconciled payment {} -> {:?}", updated.id, updated.status);
            settled += 1;
        }
    }

    Ok(settled)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settles_authorized_and_declined_from_bank() {
        let auth = decide_settlement(
            BankStatusLookup::Authorized {
                bank_tx_id: "bnk_1".into(),
            },
            ChronoDuration::seconds(15),
            Duration::from_secs(60),
        );
        assert_eq!(
            auth,
            Some(SettlementDecision {
                status: PaymentStatus::Authorized,
                external_bank_id: Some("bnk_1".into()),
                failure_reason: None,
                event_type: "payment.authorized",
            })
        );

        let decl = decide_settlement(
            BankStatusLookup::Declined {
                bank_tx_id: "bnk_2".into(),
                reason: "Insufficient funds".into(),
            },
            ChronoDuration::seconds(15),
            Duration::from_secs(60),
        );
        assert_eq!(
            decl,
            Some(SettlementDecision {
                status: PaymentStatus::Failed,
                external_bank_id: Some("bnk_2".into()),
                failure_reason: Some("Insufficient funds".into()),
                event_type: "payment.failed",
            })
        );
    }

    #[test]
    fn waits_before_failing_not_found_payments() {
        let too_early = decide_settlement(
            BankStatusLookup::NotFound,
            ChronoDuration::seconds(20),
            Duration::from_secs(60),
        );
        assert_eq!(too_early, None);

        let expired = decide_settlement(
            BankStatusLookup::NotFound,
            ChronoDuration::seconds(65),
            Duration::from_secs(60),
        );
        assert_eq!(
            expired,
            Some(SettlementDecision {
                status: PaymentStatus::Failed,
                external_bank_id: None,
                failure_reason: Some("Transaction not found at bank during reconciliation".into()),
                event_type: "payment.failed",
            })
        );
    }

    #[test]
    fn leaves_pending_on_transient_error() {
        let res = decide_settlement(
            BankStatusLookup::TransientError("timeout".into()),
            ChronoDuration::seconds(120),
            Duration::from_secs(60),
        );
        assert_eq!(res, None);
    }
}
