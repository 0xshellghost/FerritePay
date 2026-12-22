use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::domain::{AccountBalance, AppError, EntryDirection, LedgerEntry, Payment};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerLeg {
    pub account_id: Uuid,
    pub direction: EntryDirection,
    pub amount: i64,
}

pub fn clearing_account_name(currency: &str) -> String {
    format!("clearing_bank_{currency}")
}

pub fn merchant_account_name(merchant_id: Uuid, currency: &str) -> String {
    format!("merchant_{merchant_id}_{currency}")
}

pub fn fee_account_name(currency: &str) -> String {
    format!("platform_fees_{currency}")
}

pub fn compute_capture_split(gross_amount: i64, fee_bps: i64) -> Result<(i64, i64), AppError> {
    if gross_amount <= 0 {
        return Err(AppError::Validation(
            "Capture amount must be greater than 0".into(),
        ));
    }
    if !(0..=5_000).contains(&fee_bps) {
        return Err(AppError::Validation(
            "platform_fee_bps must be between 0 and 5000".into(),
        ));
    }

    let fee = gross_amount
        .checked_mul(fee_bps)
        .ok_or_else(|| AppError::Validation("Fee calculation overflow".into()))?
        / 10_000;
    let merchant_net = gross_amount - fee;
    Ok((merchant_net, fee))
}

pub fn compute_partial_refund_split(
    remaining_captured: i64,
    remaining_fee: i64,
    refund_amount: i64,
) -> Result<(i64, i64), AppError> {
    if refund_amount <= 0 || remaining_captured <= 0 || refund_amount > remaining_captured {
        return Err(AppError::Validation(
            "Invalid partial refund amount relative to remaining captured balance".into(),
        ));
    }

    let clamped_fee = remaining_fee.clamp(0, remaining_captured);
    let fee_reversal = if refund_amount == remaining_captured {
        clamped_fee
    } else {
        clamped_fee
            .checked_mul(refund_amount)
            .ok_or_else(|| AppError::Validation("Refund fee calculation overflow".into()))?
            / remaining_captured
    };
    let merchant_reversal = refund_amount - fee_reversal;
    Ok((merchant_reversal, fee_reversal))
}

pub fn build_capture_legs(
    clearing_account_id: Uuid,
    merchant_account_id: Uuid,
    fee_account_id: Option<Uuid>,
    gross_amount: i64,
    fee_bps: i64,
) -> Result<Vec<LedgerLeg>, AppError> {
    let (merchant_net, fee) = compute_capture_split(gross_amount, fee_bps)?;

    let mut legs = vec![
        LedgerLeg {
            account_id: clearing_account_id,
            direction: EntryDirection::Debit,
            amount: gross_amount,
        },
        LedgerLeg {
            account_id: merchant_account_id,
            direction: EntryDirection::Credit,
            amount: merchant_net,
        },
    ];

    if fee > 0 {
        let fee_id = fee_account_id.ok_or_else(|| {
            AppError::Validation("Fee account ID is required when fee > 0".into())
        })?;
        legs.push(LedgerLeg {
            account_id: fee_id,
            direction: EntryDirection::Credit,
            amount: fee,
        });
    }

    validate_balanced(&legs)?;
    Ok(legs)
}

pub fn build_partial_refund_legs(
    clearing_account_id: Uuid,
    merchant_account_id: Uuid,
    fee_account_id: Option<Uuid>,
    remaining_captured: i64,
    remaining_fee: i64,
    refund_amount: i64,
) -> Result<Vec<LedgerLeg>, AppError> {
    let (merchant_reversal, fee_reversal) =
        compute_partial_refund_split(remaining_captured, remaining_fee, refund_amount)?;

    let mut legs = vec![LedgerLeg {
        account_id: clearing_account_id,
        direction: EntryDirection::Credit,
        amount: refund_amount,
    }];

    if merchant_reversal > 0 {
        legs.push(LedgerLeg {
            account_id: merchant_account_id,
            direction: EntryDirection::Debit,
            amount: merchant_reversal,
        });
    }

    if fee_reversal > 0 {
        let fee_id = fee_account_id.ok_or_else(|| {
            AppError::Validation("Fee account ID is required when fee reversal > 0".into())
        })?;
        legs.push(LedgerLeg {
            account_id: fee_id,
            direction: EntryDirection::Debit,
            amount: fee_reversal,
        });
    }

    validate_balanced(&legs)?;
    Ok(legs)
}

pub fn validate_balanced(legs: &[LedgerLeg]) -> Result<(), AppError> {
    if legs.len() < 2 {
        return Err(AppError::Validation(
            "Double-entry transaction requires at least 2 ledger entries".into(),
        ));
    }

    let mut total_debit: i64 = 0;
    let mut total_credit: i64 = 0;

    for leg in legs {
        if leg.amount <= 0 {
            return Err(AppError::Validation(
                "Ledger entry amount must be strictly positive".into(),
            ));
        }
        match leg.direction {
            EntryDirection::Debit => {
                total_debit = total_debit
                    .checked_add(leg.amount)
                    .ok_or_else(|| AppError::Validation("Debit sum overflow".into()))?;
            }
            EntryDirection::Credit => {
                total_credit = total_credit
                    .checked_add(leg.amount)
                    .ok_or_else(|| AppError::Validation("Credit sum overflow".into()))?;
            }
        }
    }

    if total_debit != total_credit {
        return Err(AppError::Conflict(format!(
            "Unbalanced ledger transaction: debits={total_debit} credits={total_credit}"
        )));
    }

    Ok(())
}

async fn ensure_account(
    tx: &mut Transaction<'_, Postgres>,
    name: &str,
    currency: &str,
) -> Result<Uuid, sqlx::Error> {
    if let Some(id) = sqlx::query_scalar::<_, Uuid>("SELECT id FROM accounts WHERE name = $1")
        .bind(name)
        .fetch_optional(&mut **tx)
        .await?
    {
        return Ok(id);
    }

    sqlx::query(
        "INSERT INTO accounts (name, currency) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING",
    )
    .bind(name)
    .bind(currency)
    .execute(&mut **tx)
    .await?;

    sqlx::query_scalar::<_, Uuid>("SELECT id FROM accounts WHERE name = $1")
        .bind(name)
        .fetch_one(&mut **tx)
        .await
}

async fn insert_legs(
    tx: &mut Transaction<'_, Postgres>,
    payment_id: Uuid,
    legs: &[LedgerLeg],
) -> Result<Uuid, AppError> {
    validate_balanced(legs)?;
    let transaction_id = Uuid::new_v4();

    for leg in legs {
        sqlx::query(
            r#"
            INSERT INTO ledger_entries (transaction_id, payment_id, account_id, direction, amount)
            VALUES ($1, $2, $3, $4, $5)
            "#,
        )
        .bind(transaction_id)
        .bind(payment_id)
        .bind(leg.account_id)
        .bind(leg.direction)
        .bind(leg.amount)
        .execute(&mut **tx)
        .await?;
    }

    Ok(transaction_id)
}

pub async fn post_capture_entries(
    tx: &mut Transaction<'_, Postgres>,
    payment: &Payment,
    capture_amount: i64,
    fee_bps: i64,
) -> Result<Uuid, AppError> {
    let currency = payment.currency.trim();
    let (_, fee) = compute_capture_split(capture_amount, fee_bps)?;

    let clearing_id = ensure_account(tx, &clearing_account_name(currency), currency).await?;
    let merchant_id = ensure_account(
        tx,
        &merchant_account_name(payment.merchant_id, currency),
        currency,
    )
    .await?;
    let fee_id = if fee > 0 {
        Some(ensure_account(tx, &fee_account_name(currency), currency).await?)
    } else {
        None
    };

    let legs = build_capture_legs(clearing_id, merchant_id, fee_id, capture_amount, fee_bps)?;
    insert_legs(tx, payment.id, &legs).await
}

pub async fn post_partial_refund_entries(
    tx: &mut Transaction<'_, Postgres>,
    payment: &Payment,
    refund_amount: i64,
    remaining_captured_before: i64,
) -> Result<Uuid, AppError> {
    let currency = payment.currency.trim();
    let clearing_id = ensure_account(tx, &clearing_account_name(currency), currency).await?;
    let merchant_id = ensure_account(
        tx,
        &merchant_account_name(payment.merchant_id, currency),
        currency,
    )
    .await?;

    let fee_name = fee_account_name(currency);
    let fee_account_id: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM accounts WHERE name = $1")
            .bind(&fee_name)
            .fetch_optional(&mut **tx)
            .await?;

    let remaining_fee: i64 = if let Some(fee_id) = fee_account_id {
        sqlx::query_scalar(
            r#"
            SELECT COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE -amount END), 0)::BIGINT
            FROM ledger_entries
            WHERE payment_id = $1 AND account_id = $2
            "#,
        )
        .bind(payment.id)
        .bind(fee_id)
        .fetch_one(&mut **tx)
        .await?
    } else {
        0
    };

    let legs = build_partial_refund_legs(
        clearing_id,
        merchant_id,
        fee_account_id,
        remaining_captured_before,
        remaining_fee,
        refund_amount,
    )?;
    insert_legs(tx, payment.id, &legs).await
}

pub async fn fetch_entries_by_payment(
    pool: &PgPool,
    payment_id: Uuid,
) -> Result<Vec<LedgerEntry>, sqlx::Error> {
    sqlx::query_as(
        r#"
        SELECT id, transaction_id, payment_id, account_id, direction, amount, created_at
        FROM ledger_entries
        WHERE payment_id = $1
        ORDER BY created_at ASC, id ASC
        "#,
    )
    .bind(payment_id)
    .fetch_all(pool)
    .await
}

pub async fn fetch_account_balance(
    pool: &PgPool,
    account_id: Uuid,
) -> Result<Option<AccountBalance>, sqlx::Error> {
    sqlx::query_as(
        r#"
        SELECT
            a.id AS account_id,
            a.name,
            TRIM(a.currency) AS currency,
            COALESCE(SUM(CASE WHEN l.direction = 'CREDIT' THEN l.amount ELSE 0 END), 0)::BIGINT AS total_credits,
            COALESCE(SUM(CASE WHEN l.direction = 'DEBIT' THEN l.amount ELSE 0 END), 0)::BIGINT AS total_debits,
            COALESCE(SUM(CASE WHEN l.direction = 'CREDIT' THEN l.amount ELSE -l.amount END), 0)::BIGINT AS balance
        FROM accounts a
        LEFT JOIN ledger_entries l ON l.account_id = a.id
        WHERE a.id = $1
        GROUP BY a.id, a.name, a.currency
        "#,
    )
    .bind(account_id)
    .fetch_optional(pool)
    .await
}

pub async fn fetch_merchant_balances(
    pool: &PgPool,
    merchant_id: Uuid,
) -> Result<Vec<AccountBalance>, sqlx::Error> {
    let prefix = format!("merchant_{merchant_id}_%");
    sqlx::query_as(
        r#"
        SELECT
            a.id AS account_id,
            a.name,
            TRIM(a.currency) AS currency,
            COALESCE(SUM(CASE WHEN l.direction = 'CREDIT' THEN l.amount ELSE 0 END), 0)::BIGINT AS total_credits,
            COALESCE(SUM(CASE WHEN l.direction = 'DEBIT' THEN l.amount ELSE 0 END), 0)::BIGINT AS total_debits,
            COALESCE(SUM(CASE WHEN l.direction = 'CREDIT' THEN l.amount ELSE -l.amount END), 0)::BIGINT AS balance
        FROM accounts a
        LEFT JOIN ledger_entries l ON l.account_id = a.id
        WHERE a.name LIKE $1
        GROUP BY a.id, a.name, a.currency
        ORDER BY a.name ASC
        "#,
    )
    .bind(prefix)
    .fetch_all(pool)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_balanced_capture_legs_with_fee() {
        let clearing = Uuid::new_v4();
        let merchant = Uuid::new_v4();
        let fee_acc = Uuid::new_v4();

        let legs = build_capture_legs(clearing, merchant, Some(fee_acc), 10_000, 200).unwrap();
        assert_eq!(legs.len(), 3);
        assert_eq!(legs[0].direction, EntryDirection::Debit);
        assert_eq!(legs[0].amount, 10_000);
        assert_eq!(legs[1].direction, EntryDirection::Credit);
        assert_eq!(legs[1].amount, 9_800);
        assert_eq!(legs[2].direction, EntryDirection::Credit);
        assert_eq!(legs[2].amount, 200);
    }

    #[test]
    fn omits_zero_fee_row_when_fee_rounds_to_zero() {
        let clearing = Uuid::new_v4();
        let merchant = Uuid::new_v4();

        let legs = build_capture_legs(clearing, merchant, None, 10, 200).unwrap();
        assert_eq!(legs.len(), 2);
        assert_eq!(legs[0].amount, 10);
        assert_eq!(legs[1].amount, 10);
    }

    #[test]
    fn partial_refunds_reverse_exact_fee_and_merchant_net_without_rounding_drift() {
        let clearing = Uuid::new_v4();
        let merchant = Uuid::new_v4();
        let fee_acc = Uuid::new_v4();

        let capture = build_capture_legs(clearing, merchant, Some(fee_acc), 10_000, 200).unwrap();
        let r1 = build_partial_refund_legs(clearing, merchant, Some(fee_acc), 10_000, 200, 3_333)
            .unwrap();
        let fee_debited_1: i64 = r1
            .iter()
            .filter(|l| l.account_id == fee_acc)
            .map(|l| l.amount)
            .sum();

        let r2 = build_partial_refund_legs(
            clearing,
            merchant,
            Some(fee_acc),
            10_000 - 3_333,
            200 - fee_debited_1,
            3_333,
        )
        .unwrap();
        let fee_debited_2: i64 = r2
            .iter()
            .filter(|l| l.account_id == fee_acc)
            .map(|l| l.amount)
            .sum();

        let r3 = build_partial_refund_legs(
            clearing,
            merchant,
            Some(fee_acc),
            10_000 - 6_666,
            200 - fee_debited_1 - fee_debited_2,
            3_334,
        )
        .unwrap();

        let net_for = |acct: Uuid| -> i64 {
            capture
                .iter()
                .chain(r1.iter())
                .chain(r2.iter())
                .chain(r3.iter())
                .filter(|l| l.account_id == acct)
                .map(|l| match l.direction {
                    EntryDirection::Credit => l.amount,
                    EntryDirection::Debit => -l.amount,
                })
                .sum()
        };

        assert_eq!(net_for(clearing), 0);
        assert_eq!(net_for(merchant), 0);
        assert_eq!(net_for(fee_acc), 0);
    }

    #[test]
    fn rejects_unbalanced_or_non_positive_entries() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();

        let unbalanced = vec![
            LedgerLeg {
                account_id: a,
                direction: EntryDirection::Debit,
                amount: 100,
            },
            LedgerLeg {
                account_id: b,
                direction: EntryDirection::Credit,
                amount: 99,
            },
        ];
        assert!(matches!(
            validate_balanced(&unbalanced),
            Err(AppError::Conflict(_))
        ));

        let zero_entry = vec![
            LedgerLeg {
                account_id: a,
                direction: EntryDirection::Debit,
                amount: 0,
            },
            LedgerLeg {
                account_id: b,
                direction: EntryDirection::Credit,
                amount: 0,
            },
        ];
        assert!(matches!(
            validate_balanced(&zero_entry),
            Err(AppError::Validation(_))
        ));
    }
}
