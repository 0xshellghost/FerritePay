use chrono::{DateTime, Duration as ChronoDuration, Utc};
use sqlx::PgPool;
use std::time::Duration;
use tokio::sync::watch;

use super::read_env_u64;
use crate::{
    db,
    domain::{AppError, Payment, PaymentStatus},
    providers::{AcquirerRouter, BankStatusLookup},
};

#[derive(Debug, Clone)]
pub struct ReconciliationConfig {
    pub poll_interval: Duration,
    pub stale_after: Duration,
    pub not_found_fail_after: Duration,
    pub batch_size: i64,
    pub platform_fee_bps: i64,
}

impl Default for ReconciliationConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(5),
            stale_after: Duration::from_secs(10),
            not_found_fail_after: Duration::from_secs(60),
            batch_size: 50,
            platform_fee_bps: 200,
        }
    }
}

impl ReconciliationConfig {
    pub fn from_env(platform_fee_bps: i64) -> Self {
        let mut cfg = Self {
            platform_fee_bps,
            ..Self::default()
        };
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

#[derive(Debug, PartialEq, Eq)]
struct SettlementDecision {
    status: PaymentStatus,
    external_bank_id: Option<String>,
    failure_reason: Option<String>,
    event_type: &'static str,
}

fn decide_pending_settlement(
    lookup: BankStatusLookup,
    payment_age: ChronoDuration,
    not_found_fail_after: Duration,
) -> Option<SettlementDecision> {
    match lookup {
        BankStatusLookup::Authorized { bank_tx_id }
        | BankStatusLookup::Captured { bank_tx_id, .. } => Some(SettlementDecision {
            status: PaymentStatus::Authorized,
            external_bank_id: Some(bank_tx_id),
            failure_reason: None,
            event_type: "payment.authorized",
        }),
        BankStatusLookup::Refunded { bank_tx_id, .. } => Some(SettlementDecision {
            status: PaymentStatus::Authorized,
            external_bank_id: Some(bank_tx_id),
            failure_reason: None,
            event_type: "payment.authorized",
        }),
        BankStatusLookup::Voided { bank_tx_id } => Some(SettlementDecision {
            status: PaymentStatus::Voided,
            external_bank_id: Some(bank_tx_id),
            failure_reason: None,
            event_type: "payment.voided",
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
    bank_client: AcquirerRouter,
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

pub async fn apply_bank_status_lookup(
    pool: &PgPool,
    payment: &Payment,
    lookup: BankStatusLookup,
    config: &ReconciliationConfig,
) -> Result<bool, AppError> {
    match payment.status {
        PaymentStatus::Pending => reconcile_pending(pool, payment, lookup, config).await,
        PaymentStatus::Capturing => reconcile_capturing(pool, payment, lookup, config).await,
        PaymentStatus::Refunding => reconcile_refunding(pool, payment, lookup).await,
        _ => Ok(false),
    }
}

pub async fn reconcile_once(
    pool: &PgPool,
    bank_client: &AcquirerRouter,
    config: &ReconciliationConfig,
) -> Result<usize, AppError> {
    let stale_duration = ChronoDuration::from_std(config.stale_after)
        .unwrap_or_else(|_| ChronoDuration::seconds(10));
    let cutoff: DateTime<Utc> = Utc::now() - stale_duration;

    let mut settled = db::payments::expire_stale_authorizations(pool, config.batch_size).await?;
    let in_progress = db::payments::fetch_in_progress(pool, cutoff, config.batch_size).await?;

    for payment in in_progress {
        let lookup = bank_client.get_status(payment.id).await;
        if apply_bank_status_lookup(pool, &payment, lookup, config).await? {
            settled += 1;
        }
    }

    Ok(settled)
}

async fn reconcile_pending(
    pool: &PgPool,
    payment: &Payment,
    lookup: BankStatusLookup,
    config: &ReconciliationConfig,
) -> Result<bool, AppError> {
    let age = Utc::now() - payment.created_at;
    let Some(decision) = decide_pending_settlement(lookup, age, config.not_found_fail_after) else {
        return Ok(false);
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
        return Ok(true);
    }

    Ok(false)
}

async fn reconcile_capturing(
    pool: &PgPool,
    payment: &Payment,
    lookup: BankStatusLookup,
    config: &ReconciliationConfig,
) -> Result<bool, AppError> {
    let Some(pending_cap) = db::payments::fetch_pending_capture(pool, payment.id).await? else {
        return Ok(false);
    };

    match lookup {
        BankStatusLookup::Captured {
            bank_tx_id,
            captured_amount,
            ..
        } => {
            let expected_total = payment.captured_amount + pending_cap.amount;
            let bank_applied = captured_amount.is_none_or(|amt| amt >= expected_total);
            if bank_applied {
                db::payments::complete_capture(
                    pool,
                    payment.id,
                    pending_cap.id,
                    Some(&bank_tx_id),
                    config.platform_fee_bps,
                )
                .await?;
            } else {
                db::payments::fail_capture(
                    pool,
                    payment.id,
                    pending_cap.id,
                    "Partial capture not applied at bank",
                )
                .await?;
            }
            Ok(true)
        }
        BankStatusLookup::Authorized { .. }
        | BankStatusLookup::Declined { .. }
        | BankStatusLookup::NotFound => {
            db::payments::fail_capture(
                pool,
                payment.id,
                pending_cap.id,
                "Capture not settled at bank",
            )
            .await?;
            Ok(true)
        }
        BankStatusLookup::TransientError(err) => {
            tracing::warn!(
                "Transient bank error reconciling CAPTURING {}: {err}",
                payment.id
            );
            Ok(false)
        }
        BankStatusLookup::Refunded { .. } | BankStatusLookup::Voided { .. } => Ok(false),
    }
}

async fn reconcile_refunding(
    pool: &PgPool,
    payment: &Payment,
    lookup: BankStatusLookup,
) -> Result<bool, AppError> {
    let Some(pending_ref) = db::payments::fetch_pending_refund(pool, payment.id).await? else {
        return Ok(false);
    };

    match lookup {
        BankStatusLookup::Refunded { bank_tx_id, .. } => {
            db::payments::complete_refund(pool, payment.id, pending_ref.id, Some(&bank_tx_id))
                .await?;
            Ok(true)
        }
        BankStatusLookup::Captured {
            bank_tx_id,
            refunded_amount,
            ..
        } => {
            let expected_total = payment.refunded_amount + pending_ref.amount;
            if refunded_amount.is_some_and(|amt| amt >= expected_total) {
                db::payments::complete_refund(pool, payment.id, pending_ref.id, Some(&bank_tx_id))
                    .await?;
            } else {
                db::payments::fail_refund(
                    pool,
                    payment.id,
                    pending_ref.id,
                    "Refund not applied at bank",
                )
                .await?;
            }
            Ok(true)
        }
        BankStatusLookup::NotFound | BankStatusLookup::Declined { .. } => {
            db::payments::fail_refund(
                pool,
                payment.id,
                pending_ref.id,
                "Refund not settled at bank",
            )
            .await?;
            Ok(true)
        }
        BankStatusLookup::TransientError(err) => {
            tracing::warn!(
                "Transient bank error reconciling REFUNDING {}: {err}",
                payment.id
            );
            Ok(false)
        }
        BankStatusLookup::Authorized { .. } | BankStatusLookup::Voided { .. } => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settles_authorized_and_declined_from_bank() {
        let auth = decide_pending_settlement(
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

        let decl = decide_pending_settlement(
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
        let too_early = decide_pending_settlement(
            BankStatusLookup::NotFound,
            ChronoDuration::seconds(20),
            Duration::from_secs(60),
        );
        assert_eq!(too_early, None);

        let expired = decide_pending_settlement(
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
        let res = decide_pending_settlement(
            BankStatusLookup::TransientError("timeout".into()),
            ChronoDuration::seconds(120),
            Duration::from_secs(60),
        );
        assert_eq!(res, None);
    }
}
