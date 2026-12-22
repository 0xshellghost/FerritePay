use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use uuid::Uuid;

use crate::domain::{ApiKeySummary, AppError, AuditLogRecord, CreateApiKeyResponse};

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct DbApiKeyRecord {
    pub id: Uuid,
    pub key_prefix: String,
    pub key_hash: String,
    pub merchant_id: Option<Uuid>,
    pub revoked_at: Option<chrono::DateTime<Utc>>,
}

use chrono::Utc;

pub fn hash_api_token(raw_token: &str) -> String {
    hex::encode(Sha256::digest(raw_token.as_bytes()))
}

pub fn generate_raw_api_token() -> String {
    format!(
        "sk_live_{}{}",
        Uuid::new_v4().simple(),
        Uuid::new_v4().simple()
    )
}

pub fn token_prefix(raw_token: &str) -> String {
    raw_token.chars().take(16).collect()
}

pub async fn create_api_key(
    pool: &PgPool,
    name: &str,
    merchant_id: Option<Uuid>,
) -> Result<CreateApiKeyResponse, sqlx::Error> {
    let raw_token = generate_raw_api_token();
    let key_prefix = token_prefix(&raw_token);
    let key_hash = hash_api_token(&raw_token);

    let key = sqlx::query_as!(
        ApiKeySummary,
        r#"
        INSERT INTO api_keys (name, key_prefix, key_hash, merchant_id)
        VALUES ($1, $2, $3, $4)
        RETURNING id, name, key_prefix, merchant_id, revoked_at, last_used_at, created_at
        "#,
        name,
        key_prefix,
        key_hash,
        merchant_id
    )
    .fetch_one(pool)
    .await?;

    Ok(CreateApiKeyResponse { key, raw_token })
}

pub async fn lookup_active_key_by_hash(
    pool: &PgPool,
    key_hash: &str,
) -> Result<Option<(String, Option<Uuid>)>, sqlx::Error> {
    let rec = sqlx::query_as!(
        DbApiKeyRecord,
        r#"
        UPDATE api_keys
        SET last_used_at = NOW()
        WHERE key_hash = $1 AND revoked_at IS NULL
        RETURNING id, key_prefix, key_hash, merchant_id, revoked_at
        "#,
        key_hash
    )
    .fetch_optional(pool)
    .await?;

    Ok(rec.map(|r| (r.key_prefix, r.merchant_id)))
}

pub async fn has_active_keys(pool: &PgPool) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM api_keys WHERE revoked_at IS NULL) AS "exists!""#
    )
    .fetch_one(pool)
    .await
}

pub async fn list_api_keys(
    pool: &PgPool,
    merchant_id: Option<Uuid>,
) -> Result<Vec<ApiKeySummary>, sqlx::Error> {
    match merchant_id {
        Some(mid) => {
            sqlx::query_as!(
                ApiKeySummary,
                r#"
                SELECT id, name, key_prefix, merchant_id, revoked_at, last_used_at, created_at
                FROM api_keys
                WHERE merchant_id = $1
                ORDER BY created_at DESC, id DESC
                "#,
                mid
            )
            .fetch_all(pool)
            .await
        }
        None => {
            sqlx::query_as!(
                ApiKeySummary,
                r#"
                SELECT id, name, key_prefix, merchant_id, revoked_at, last_used_at, created_at
                FROM api_keys
                ORDER BY created_at DESC, id DESC
                "#
            )
            .fetch_all(pool)
            .await
        }
    }
}

/// Revokes an API key if authorized and returns `(summary, key_hash)` so callers
/// can invalidate cached auth entries immediately.
pub async fn revoke_api_key(
    pool: &PgPool,
    key_id: Uuid,
    caller_merchant_id: Option<Uuid>,
) -> Result<(ApiKeySummary, String), AppError> {
    let existing = sqlx::query_as!(
        DbApiKeyRecord,
        r#"
        SELECT id, key_prefix, key_hash, merchant_id, revoked_at
        FROM api_keys
        WHERE id = $1
        "#,
        key_id
    )
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| AppError::NotFound(format!("API key {key_id} not found")))?;

    if let Some(allowed) = caller_merchant_id
        && existing.merchant_id != Some(allowed)
    {
        return Err(AppError::Forbidden(
            "API key cannot revoke a key belonging to another scope".into(),
        ));
    }

    let summary = sqlx::query_as!(
        ApiKeySummary,
        r#"
        UPDATE api_keys
        SET revoked_at = COALESCE(revoked_at, NOW())
        WHERE id = $1
        RETURNING id, name, key_prefix, merchant_id, revoked_at, last_used_at, created_at
        "#,
        key_id
    )
    .fetch_one(pool)
    .await?;

    Ok((summary, existing.key_hash))
}

pub async fn insert_audit_log(
    pool: &PgPool,
    actor_key_id: &str,
    action: &str,
    resource_id: Option<Uuid>,
    metadata: Value,
) -> Result<(), sqlx::Error> {
    sqlx::query!(
        r#"
        INSERT INTO audit_logs (actor_key_id, action, resource_id, metadata)
        VALUES ($1, $2, $3, $4)
        "#,
        actor_key_id,
        action,
        resource_id,
        metadata
    )
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn fetch_audit_logs(
    pool: &PgPool,
    limit: i64,
) -> Result<Vec<AuditLogRecord>, sqlx::Error> {
    sqlx::query_as!(
        AuditLogRecord,
        r#"
        SELECT id, actor_key_id, action, resource_id, metadata, created_at
        FROM audit_logs
        ORDER BY created_at DESC, id DESC
        LIMIT $1
        "#,
        limit
    )
    .fetch_all(pool)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_tokens_deterministically_and_generates_unique_prefixes() {
        let t1 = generate_raw_api_token();
        let t2 = generate_raw_api_token();
        assert_ne!(t1, t2);
        assert!(t1.starts_with("sk_live_"));
        assert_eq!(token_prefix(&t1).len(), 16);
        assert_eq!(hash_api_token(&t1), hash_api_token(&t1));
        assert_ne!(hash_api_token(&t1), hash_api_token(&t2));
        assert_eq!(hash_api_token(&t1).len(), 64);
    }
}
