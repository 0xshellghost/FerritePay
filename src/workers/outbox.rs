use chrono::{Duration as ChronoDuration, Utc};
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::{env, time::Duration};
use tokio::sync::watch;

use super::read_env_u64;
use crate::{
    db::{self, outbox::MerchantWebhookConfig},
    domain::{AppError, OutboxEvent},
};

#[derive(Debug, Clone)]
pub struct OutboxConfig {
    pub poll_interval: Duration,
    pub processing_timeout: Duration,
    pub request_timeout: Duration,
    pub batch_size: i64,
    pub max_retries: i32,
    pub base_backoff_secs: u64,
    pub max_backoff_secs: u64,
    pub default_webhook_url: Option<String>,
    pub default_secret: String,
}

impl Default for OutboxConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(2),
            processing_timeout: Duration::from_secs(60),
            request_timeout: Duration::from_secs(5),
            batch_size: 25,
            max_retries: 5,
            base_backoff_secs: 2,
            max_backoff_secs: 300,
            default_webhook_url: None,
            default_secret: "whsec_dev_secret".into(),
        }
    }
}

impl OutboxConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Some(secs) = read_env_u64("OUTBOX_POLL_INTERVAL_SECS") {
            cfg.poll_interval = Duration::from_secs(secs.max(1));
        }
        if let Some(secs) = read_env_u64("OUTBOX_PROCESSING_TIMEOUT_SECS") {
            cfg.processing_timeout = Duration::from_secs(secs.max(1));
        }
        if let Some(retries) = read_env_u64("OUTBOX_MAX_RETRIES") {
            cfg.max_retries = retries.clamp(1, 20) as i32;
        }
        if let Some(secs) = read_env_u64("OUTBOX_BASE_BACKOFF_SECS") {
            cfg.base_backoff_secs = secs.max(1);
        }
        if let Some(secs) = read_env_u64("OUTBOX_MAX_BACKOFF_SECS") {
            cfg.max_backoff_secs = secs.max(cfg.base_backoff_secs);
        }
        if let Ok(url) = env::var("DEFAULT_WEBHOOK_URL") {
            let trimmed = url.trim().to_string();
            if !trimmed.is_empty() {
                cfg.default_webhook_url = Some(trimmed);
            }
        }
        if let Ok(secret) = env::var("WEBHOOK_SECRET") {
            let trimmed = secret.trim().to_string();
            if !trimmed.is_empty() {
                cfg.default_secret = trimmed;
            }
        }
        cfg
    }
}

#[derive(Serialize)]
struct WebhookEnvelope<'a> {
    id: uuid::Uuid,
    event_type: &'a str,
    payment_id: uuid::Uuid,
    created_at: chrono::DateTime<Utc>,
    data: &'a serde_json::Value,
}

/// Computes RFC 2104 HMAC-SHA256 hex digest using sha2 directly.
pub fn hmac_sha256_hex(secret: &[u8], message: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut key_block = [0u8; BLOCK_SIZE];
    if secret.len() > BLOCK_SIZE {
        let hashed = Sha256::digest(secret);
        key_block[..hashed.len()].copy_from_slice(&hashed);
    } else {
        key_block[..secret.len()].copy_from_slice(secret);
    }

    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for i in 0..BLOCK_SIZE {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(message);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    hex::encode(outer.finalize())
}

pub fn sign_webhook_body(secret: &str, timestamp: i64, body: &[u8]) -> String {
    let prefix = format!("{timestamp}.");
    let mut signed = Vec::with_capacity(prefix.len() + body.len());
    signed.extend_from_slice(prefix.as_bytes());
    signed.extend_from_slice(body);
    format!("sha256={}", hmac_sha256_hex(secret.as_bytes(), &signed))
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub fn verify_webhook_signature(
    secret: &str,
    signature_header: &str,
    body: &[u8],
    now_secs: i64,
    max_skew_secs: i64,
) -> bool {
    let header = signature_header.trim();
    if header.is_empty() || secret.is_empty() {
        return false;
    }

    if let Some(hex_sig) = header.strip_prefix("sha256=") {
        let expected = hmac_sha256_hex(secret.as_bytes(), body);
        return constant_time_eq(
            expected.as_bytes(),
            hex_sig.trim().to_ascii_lowercase().as_bytes(),
        );
    }

    let mut timestamp: Option<i64> = None;
    let mut v1_sig: Option<&str> = None;
    for part in header.split(',') {
        let part = part.trim();
        if let Some(t) = part.strip_prefix("t=") {
            timestamp = t.trim().parse::<i64>().ok();
        } else if let Some(v) = part.strip_prefix("v1=") {
            v1_sig = Some(v.trim());
        }
    }

    let (Some(ts), Some(sig)) = (timestamp, v1_sig) else {
        return false;
    };
    if (now_secs - ts).abs() > max_skew_secs {
        return false;
    }

    let prefix = format!("{ts}.");
    let mut signed = Vec::with_capacity(prefix.len() + body.len());
    signed.extend_from_slice(prefix.as_bytes());
    signed.extend_from_slice(body);
    let expected = hmac_sha256_hex(secret.as_bytes(), &signed);
    constant_time_eq(expected.as_bytes(), sig.to_ascii_lowercase().as_bytes())
}

pub fn compute_retry_delay_secs(retry_count: i32, base_secs: u64, max_secs: u64) -> u64 {
    let shift = retry_count.clamp(0, 30) as u32;
    let factor = 1u64 << shift;
    base_secs.saturating_mul(factor).min(max_secs).max(1)
}

pub async fn run(pool: PgPool, config: OutboxConfig, mut shutdown_rx: watch::Receiver<bool>) {
    let client = reqwest::Client::builder()
        .timeout(config.request_timeout)
        .build()
        .expect("Failed to build webhook HTTP client");

    tracing::info!(
        "Outbox webhook worker started (interval={}s, max_retries={})",
        config.poll_interval.as_secs(),
        config.max_retries
    );

    loop {
        if *shutdown_rx.borrow() {
            tracing::info!("Outbox worker shutting down");
            break;
        }

        match process_once(&pool, &client, &config).await {
            Ok(delivered) if delivered > 0 => {
                tracing::info!("Outbox cycle delivered {delivered} webhook(s)");
            }
            Ok(_) => {}
            Err(e) => {
                tracing::error!("Outbox cycle failed: {e:?}");
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(config.poll_interval) => {}
            _ = shutdown_rx.changed() => {
                tracing::info!("Outbox worker received shutdown signal");
                break;
            }
        }
    }
}

pub async fn process_once(
    pool: &PgPool,
    client: &reqwest::Client,
    config: &OutboxConfig,
) -> Result<usize, AppError> {
    let stale_duration = ChronoDuration::from_std(config.processing_timeout)
        .unwrap_or_else(|_| ChronoDuration::seconds(60));
    let stale_before = Utc::now() - stale_duration;

    let recovered = db::outbox::requeue_stale_processing(pool, stale_before).await?;
    if recovered > 0 {
        tracing::warn!("Re-queued {recovered} stale PROCESSING outbox event(s)");
    }

    let events = db::outbox::claim_pending_batch(pool, config.batch_size).await?;
    let mut delivered = 0usize;

    for event in events {
        if dispatch_single_event(pool, client, config, &event).await? {
            delivered += 1;
        }
    }

    Ok(delivered)
}

async fn resolve_target(
    pool: &PgPool,
    payment_id: uuid::Uuid,
    config: &OutboxConfig,
) -> Result<Option<MerchantWebhookConfig>, sqlx::Error> {
    if let Some(cfg) = db::outbox::fetch_webhook_for_payment(pool, payment_id).await? {
        return Ok(Some(cfg));
    }
    Ok(config
        .default_webhook_url
        .as_ref()
        .map(|url| MerchantWebhookConfig {
            webhook_url: url.clone(),
            secret: config.default_secret.clone(),
        }))
}

async fn dispatch_single_event(
    pool: &PgPool,
    client: &reqwest::Client,
    config: &OutboxConfig,
    event: &OutboxEvent,
) -> Result<bool, AppError> {
    let delivery_result = match resolve_target(pool, event.payment_id, config).await? {
        Some(target) => deliver_webhook(client, &target, event).await,
        None => Err("No webhook URL configured for merchant".into()),
    };

    match delivery_result {
        Ok(()) => {
            db::outbox::mark_delivered(pool, event.id).await?;
            tracing::info!(
                "Delivered webhook event {} ({}) for payment {}",
                event.id,
                event.event_type,
                event.payment_id
            );
            Ok(true)
        }
        Err(err_msg) => {
            let next_retry_count = event.retry_count + 1;
            if next_retry_count >= config.max_retries {
                db::outbox::mark_dead_letter(pool, event.id, next_retry_count, &err_msg).await?;
                tracing::error!(
                    "Moved outbox event {} ({}) to DEAD_LETTER after {} attempts: {}",
                    event.id,
                    event.event_type,
                    next_retry_count,
                    err_msg
                );
            } else {
                let delay_secs = compute_retry_delay_secs(
                    event.retry_count,
                    config.base_backoff_secs,
                    config.max_backoff_secs,
                );
                let next_retry_at = Utc::now() + ChronoDuration::seconds(delay_secs as i64);
                db::outbox::mark_retry(pool, event.id, next_retry_count, next_retry_at, &err_msg)
                    .await?;
                tracing::warn!(
                    "Webhook delivery failed for event {} (attempt {}/{}), retrying in {}s: {}",
                    event.id,
                    next_retry_count,
                    config.max_retries,
                    delay_secs,
                    err_msg
                );
            }
            Ok(false)
        }
    }
}

pub async fn deliver_webhook(
    client: &reqwest::Client,
    target: &MerchantWebhookConfig,
    event: &OutboxEvent,
) -> Result<(), String> {
    let envelope = WebhookEnvelope {
        id: event.id,
        event_type: &event.event_type,
        payment_id: event.payment_id,
        created_at: event.created_at,
        data: &event.payload,
    };

    let body = serde_json::to_vec(&envelope).map_err(|e| format!("Serialization error: {e}"))?;
    let timestamp = Utc::now().timestamp();
    let signature = sign_webhook_body(&target.secret, timestamp, &body);

    let resp = client
        .post(&target.webhook_url)
        .header("Content-Type", "application/json")
        .header("X-Webhook-Id", event.id.to_string())
        .header("X-Webhook-Event", &event.event_type)
        .header("X-Webhook-Timestamp", timestamp.to_string())
        .header("X-Webhook-Signature", signature)
        .body(body)
        .send()
        .await
        .map_err(|e| format!("Request failed: {e}"))?;

    if resp.status().is_success() {
        Ok(())
    } else {
        Err(format!("Receiver returned HTTP {}", resp.status()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::OutboxStatus;
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn computes_rfc4231_hmac_sha256_vectors() {
        // Test Case 1: key = 0x0b * 20, data = "Hi There"
        let key1 = [0x0bu8; 20];
        assert_eq!(
            hmac_sha256_hex(&key1, b"Hi There"),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );

        // Test Case 2: key = "Jefe", data = "what do ya want for nothing?"
        assert_eq!(
            hmac_sha256_hex(b"Jefe", b"what do ya want for nothing?"),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );

        // Key > block size (64 bytes) is hashed first per RFC 2104
        let long_key = vec![0xaa; 131];
        assert_eq!(
            hmac_sha256_hex(
                &long_key,
                b"Test Using Larger Than Block-Size Key - Hash Key First"
            ),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }

    #[test]
    fn formats_timestamped_signature_and_exponential_backoff() {
        let sig = sign_webhook_body("whsec_123", 1_700_000_000, br#"{"ok":true}"#);
        let expected_hex = hmac_sha256_hex(b"whsec_123", br#"1700000000.{"ok":true}"#);
        assert_eq!(sig, format!("sha256={expected_hex}"));

        assert_eq!(compute_retry_delay_secs(0, 2, 300), 2);
        assert_eq!(compute_retry_delay_secs(1, 2, 300), 4);
        assert_eq!(compute_retry_delay_secs(2, 2, 300), 8);
        assert_eq!(compute_retry_delay_secs(10, 2, 300), 300);
    }

    #[tokio::test]
    async fn delivers_signed_webhook_and_handles_receiver_failures() {
        use axum::{
            Router,
            body::Bytes,
            http::{HeaderMap, StatusCode},
            routing::post,
        };
        use std::sync::{Arc, Mutex};

        let captured_sig: Arc<Mutex<Option<(String, String, String)>>> = Arc::new(Mutex::new(None));
        let captured_clone = Arc::clone(&captured_sig);

        let app = Router::new()
            .route(
                "/ok",
                post(move |headers: HeaderMap, body: Bytes| {
                    let store = Arc::clone(&captured_clone);
                    async move {
                        let ts = headers
                            .get("X-Webhook-Timestamp")
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .to_string();
                        let sig = headers
                            .get("X-Webhook-Signature")
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .to_string();
                        let event = headers
                            .get("X-Webhook-Event")
                            .unwrap()
                            .to_str()
                            .unwrap()
                            .to_string();
                        *store.lock().unwrap() = Some((ts, sig, format!("{event}:{}", body.len())));
                        StatusCode::OK
                    }
                }),
            )
            .route(
                "/fail",
                post(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = reqwest::Client::new();
        let event = OutboxEvent {
            id: Uuid::new_v4(),
            payment_id: Uuid::new_v4(),
            event_type: "payment.captured".into(),
            payload: json!({ "amount": 5000 }),
            status: OutboxStatus::Processing,
            retry_count: 0,
            next_retry_at: Utc::now(),
            processing_started_at: Some(Utc::now()),
            last_error: None,
            delivered_at: None,
            created_at: Utc::now(),
        };

        let ok_target = MerchantWebhookConfig {
            webhook_url: format!("http://{addr}/ok"),
            secret: "whsec_secret".into(),
        };
        deliver_webhook(&client, &ok_target, &event).await.unwrap();

        let (ts, sig, meta) = captured_sig.lock().unwrap().clone().unwrap();
        assert!(sig.starts_with("sha256="));
        assert!(!ts.is_empty());
        assert!(meta.starts_with("payment.captured:"));

        let fail_target = MerchantWebhookConfig {
            webhook_url: format!("http://{addr}/fail"),
            secret: "whsec_secret".into(),
        };
        let err = deliver_webhook(&client, &fail_target, &event)
            .await
            .unwrap_err();
        assert!(err.contains("500"));

        handle.abort();
    }

    #[test]
    fn verifies_timestamped_and_raw_webhook_signatures() {
        let body = br#"{"payment_id":"123","status":"CAPTURED"}"#;
        let secret = "whsec_bank_test";
        let now = 1_700_000_000i64;

        let raw_sig = format!("sha256={}", hmac_sha256_hex(secret.as_bytes(), body));
        assert!(verify_webhook_signature(secret, &raw_sig, body, now, 300));
        assert!(!verify_webhook_signature(
            secret,
            &raw_sig,
            br#"{"tampered":true}"#,
            now,
            300
        ));

        let ts_hex = sign_webhook_body(secret, now - 10, body)
            .trim_start_matches("sha256=")
            .to_string();
        let ts_header = format!("t={},v1={}", now - 10, ts_hex);
        assert!(verify_webhook_signature(secret, &ts_header, body, now, 300));

        // Expired timestamp (> 300s skew) must be rejected
        assert!(!verify_webhook_signature(
            secret,
            &ts_header,
            body,
            now + 600,
            300
        ));
    }
}
