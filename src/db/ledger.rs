use sqlx::{PgPool, Postgres, Transaction};
use std::collections::BTreeMap;
use uuid::Uuid;

use crate::domain::{
    AccountBalance, AppError, EntryDirection, LedgerEntry, Payment, Payout, PayoutStatus,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerLeg {
    pub account_id: Uuid,
    pub direction: EntryDirection,
    pub amount: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountDelta {
    pub account_id: Uuid,
    pub credit_delta: i64,
    pub debit_delta: i64,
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

pub fn bank_payout_account_name(currency: &str) -> String {
    format!("bank_payouts_{currency}")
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

pub fn build_payout_legs(
    merchant_account_id: Uuid,
    bank_payout_account_id: Uuid,
    amount: i64,
) -> Result<Vec<LedgerLeg>, AppError> {
    if amount <= 0 {
        return Err(AppError::Validation(
            "Payout amount must be greater than 0".into(),
        ));
    }

    let legs = vec![
        LedgerLeg {
            account_id: merchant_account_id,
            direction: EntryDirection::Debit,
            amount,
        },
        LedgerLeg {
            account_id: bank_payout_account_id,
            direction: EntryDirection::Credit,
            amount,
        },
    ];

    validate_balanced(&legs)?;
    Ok(legs)
}

pub fn aggregate_sorted_account_deltas(legs: &[LedgerLeg]) -> Result<Vec<AccountDelta>, AppError> {
    let mut per_account: BTreeMap<Uuid, (i64, i64)> = BTreeMap::new();

    for leg in legs {
        let entry = per_account.entry(leg.account_id).or_insert((0, 0));
        match leg.direction {
            EntryDirection::Credit => {
                entry.0 = entry
                    .0
                    .checked_add(leg.amount)
                    .ok_or_else(|| AppError::Validation("Account credit delta overflow".into()))?;
            }
            EntryDirection::Debit => {
                entry.1 = entry
                    .1
                    .checked_add(leg.amount)
                    .ok_or_else(|| AppError::Validation("Account debit delta overflow".into()))?;
            }
        }
    }

    Ok(per_account
        .into_iter()
        .map(|(account_id, (credit_delta, debit_delta))| AccountDelta {
            account_id,
            credit_delta,
            debit_delta,
        })
        .collect())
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
    if let Some(id) = sqlx::query_scalar!("SELECT id FROM accounts WHERE name = $1", name)
        .fetch_optional(&mut **tx)
        .await?
    {
        return Ok(id);
    }

    sqlx::query!(
        "INSERT INTO accounts (name, currency) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING",
        name,
        currency
    )
    .execute(&mut **tx)
    .await?;

    sqlx::query_scalar!("SELECT id FROM accounts WHERE name = $1", name)
        .fetch_one(&mut **tx)
        .await
}

#[derive(Clone, Copy)]
enum EntryAttribution {
    Payment(Uuid),
    Payout(Uuid),
}

async fn lock_accounts_sorted(
    tx: &mut Transaction<'_, Postgres>,
    deltas: &[AccountDelta],
) -> Result<Vec<(Uuid, i64)>, sqlx::Error> {
    let ids: Vec<Uuid> = deltas.iter().map(|d| d.account_id).collect();
    let rows = sqlx::query!(
        r#"
        SELECT id, balance
        FROM accounts
        WHERE id = ANY($1)
        ORDER BY id ASC
        FOR UPDATE
        "#,
        &ids
    )
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows.into_iter().map(|r| (r.id, r.balance)).collect())
}

async fn write_legs_locked(
    tx: &mut Transaction<'_, Postgres>,
    attribution: EntryAttribution,
    legs: &[LedgerLeg],
    deltas: &[AccountDelta],
) -> Result<Uuid, AppError> {
    let (payment_id, payout_id) = match attribution {
        EntryAttribution::Payment(id) => (Some(id), None),
        EntryAttribution::Payout(id) => (None, Some(id)),
    };

    let transaction_id = Uuid::new_v4();

    for leg in legs {
        sqlx::query!(
            r#"
            INSERT INTO ledger_entries (transaction_id, payment_id, payout_id, account_id, direction, amount)
            VALUES ($1, $2, $3, $4, $5, $6)
            "#,
            transaction_id,
            payment_id,
            payout_id,
            leg.account_id,
            leg.direction as EntryDirection,
            leg.amount
        )
        .execute(&mut **tx)
        .await?;
    }

    for delta in deltas {
        let net_delta = delta.credit_delta - delta.debit_delta;
        sqlx::query!(
            r#"
            UPDATE accounts
            SET
                total_credits = total_credits + $2,
                total_debits  = total_debits + $3,
                balance       = balance + $4
            WHERE id = $1
            "#,
            delta.account_id,
            delta.credit_delta,
            delta.debit_delta,
            net_delta
        )
        .execute(&mut **tx)
        .await?;
    }

    Ok(transaction_id)
}

async fn insert_legs(
    tx: &mut Transaction<'_, Postgres>,
    attribution: EntryAttribution,
    legs: &[LedgerLeg],
) -> Result<Uuid, AppError> {
    validate_balanced(legs)?;
    let deltas = aggregate_sorted_account_deltas(legs)?;
    lock_accounts_sorted(tx, &deltas).await?;
    write_legs_locked(tx, attribution, legs, &deltas).await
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
    insert_legs(tx, EntryAttribution::Payment(payment.id), &legs).await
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
        sqlx::query_scalar!("SELECT id FROM accounts WHERE name = $1", fee_name)
            .fetch_optional(&mut **tx)
            .await?;

    let remaining_fee: i64 = if let Some(fee_id) = fee_account_id {
        sqlx::query_scalar!(
            r#"
            SELECT COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE -amount END), 0)::BIGINT AS "remaining_fee!"
            FROM ledger_entries
            WHERE payment_id = $1 AND account_id = $2
            "#,
            payment.id,
            fee_id
        )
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
    insert_legs(tx, EntryAttribution::Payment(payment.id), &legs).await
}

pub async fn create_payout(
    tx: &mut Transaction<'_, Postgres>,
    merchant_id: Uuid,
    amount: i64,
    currency: &str,
    destination: &str,
) -> Result<Payout, AppError> {
    let merchant_acct_id =
        ensure_account(tx, &merchant_account_name(merchant_id, currency), currency).await?;
    let payout_acct_id = ensure_account(tx, &bank_payout_account_name(currency), currency).await?;

    let legs = build_payout_legs(merchant_acct_id, payout_acct_id, amount)?;
    let deltas = aggregate_sorted_account_deltas(&legs)?;
    let locked_balances = lock_accounts_sorted(tx, &deltas).await?;

    let available = locked_balances
        .iter()
        .find(|(id, _)| *id == merchant_acct_id)
        .map(|(_, bal)| *bal)
        .unwrap_or(0);
    if available < amount {
        return Err(AppError::Unprocessable(format!(
            "Insufficient merchant balance: available={available}, requested={amount}"
        )));
    }

    let payout = sqlx::query_as!(
        Payout,
        r#"
        INSERT INTO payouts (merchant_id, amount, currency, status, destination)
        VALUES ($1, $2, $3, 'PAID', $4)
        RETURNING id, merchant_id, amount,
                  TRIM(currency) AS "currency!",
                  status AS "status: PayoutStatus",
                  destination, created_at
        "#,
        merchant_id,
        amount,
        currency,
        destination
    )
    .fetch_one(&mut **tx)
    .await?;

    write_legs_locked(tx, EntryAttribution::Payout(payout.id), &legs, &deltas).await?;
    Ok(payout)
}

pub async fn fetch_merchant_payouts(
    pool: &PgPool,
    merchant_id: Uuid,
) -> Result<Vec<Payout>, sqlx::Error> {
    sqlx::query_as!(
        Payout,
        r#"
        SELECT id, merchant_id, amount,
               TRIM(currency) AS "currency!",
               status AS "status: PayoutStatus",
               destination, created_at
        FROM payouts
        WHERE merchant_id = $1
        ORDER BY created_at DESC, id DESC
        "#,
        merchant_id
    )
    .fetch_all(pool)
    .await
}

pub async fn fetch_entries_by_payment(
    pool: &PgPool,
    payment_id: Uuid,
) -> Result<Vec<LedgerEntry>, sqlx::Error> {
    sqlx::query_as!(
        LedgerEntry,
        r#"
        SELECT id, transaction_id, payment_id, payout_id, account_id,
               direction AS "direction: EntryDirection",
               amount, created_at
        FROM ledger_entries
        WHERE payment_id = $1
        ORDER BY created_at ASC, id ASC
        "#,
        payment_id
    )
    .fetch_all(pool)
    .await
}

pub async fn fetch_account_balance(
    pool: &PgPool,
    account_id: Uuid,
) -> Result<Option<AccountBalance>, sqlx::Error> {
    sqlx::query_as!(
        AccountBalance,
        r#"
        SELECT
            id AS account_id,
            name,
            TRIM(currency) AS "currency!",
            total_credits,
            total_debits,
            balance
        FROM accounts
        WHERE id = $1
        "#,
        account_id
    )
    .fetch_optional(pool)
    .await
}

pub async fn fetch_merchant_balances(
    pool: &PgPool,
    merchant_id: Uuid,
) -> Result<Vec<AccountBalance>, sqlx::Error> {
    let prefix = format!("merchant_{merchant_id}_%");
    sqlx::query_as!(
        AccountBalance,
        r#"
        SELECT
            id AS account_id,
            name,
            TRIM(currency) AS "currency!",
            total_credits,
            total_debits,
            balance
        FROM accounts
        WHERE name LIKE $1
        ORDER BY name ASC
        "#,
        prefix
    )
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

    #[test]
    fn builds_balanced_payout_legs() {
        let merchant = Uuid::new_v4();
        let bank_payout = Uuid::new_v4();
        let legs = build_payout_legs(merchant, bank_payout, 5_000).unwrap();

        assert_eq!(legs.len(), 2);
        assert_eq!(legs[0].account_id, merchant);
        assert_eq!(legs[0].direction, EntryDirection::Debit);
        assert_eq!(legs[0].amount, 5_000);
        assert_eq!(legs[1].account_id, bank_payout);
        assert_eq!(legs[1].direction, EntryDirection::Credit);
        assert_eq!(legs[1].amount, 5_000);
    }

    #[test]
    fn aggregates_account_deltas_in_deterministic_uuid_order() {
        let id_high = Uuid::parse_str("ffffffff-0000-0000-0000-000000000001").unwrap();
        let id_low = Uuid::parse_str("00000001-0000-0000-0000-000000000001").unwrap();

        let legs = vec![
            LedgerLeg {
                account_id: id_high,
                direction: EntryDirection::Debit,
                amount: 300,
            },
            LedgerLeg {
                account_id: id_low,
                direction: EntryDirection::Credit,
                amount: 200,
            },
            LedgerLeg {
                account_id: id_low,
                direction: EntryDirection::Credit,
                amount: 100,
            },
        ];

        let deltas = aggregate_sorted_account_deltas(&legs).unwrap();
        assert_eq!(deltas.len(), 2);
        assert_eq!(
            deltas[0],
            AccountDelta {
                account_id: id_low,
                credit_delta: 300,
                debit_delta: 0,
            }
        );
        assert_eq!(
            deltas[1],
            AccountDelta {
                account_id: id_high,
                credit_delta: 0,
                debit_delta: 300,
            }
        );
    }
}
