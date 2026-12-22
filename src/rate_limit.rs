use redis::{AsyncConnectionConfig, Client, Script, aio::MultiplexedConnection};
use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Mutex;

const SLIDING_WINDOW_LUA: &str = r#"
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local max_requests = tonumber(ARGV[3])
local member = ARGV[4]

redis.call("ZREMRANGEBYSCORE", key, "-inf", now_ms - window_ms)
local count = redis.call("ZCARD", key)

if count >= max_requests then
    local oldest = redis.call("ZRANGE", key, 0, 0, "WITHSCORES")
    local retry_ms = window_ms
    if #oldest >= 2 then
        retry_ms = math.max(1000, tonumber(oldest[2]) + window_ms - now_ms)
    end
    local reset_sec = math.ceil((now_ms + retry_ms) / 1000)
    return {0, 0, math.ceil(retry_ms / 1000), reset_sec}
end

redis.call("ZADD", key, now_ms, member)
redis.call("PEXPIRE", key, window_ms)
local remaining = max_requests - (count + 1)
local reset_sec = math.ceil((now_ms + window_ms) / 1000)
return {1, remaining, 0, reset_sec}
"#;

#[derive(Debug, Clone)]
pub struct RateLimitConfig {
    pub max_requests: u64,
    pub window_secs: u64,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            max_requests: 60,
            window_secs: 60,
        }
    }
}

impl RateLimitConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Some(max) = env::var("RATE_LIMIT_MAX_REQUESTS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
        {
            cfg.max_requests = max.max(1);
        }
        if let Some(win) = env::var("RATE_LIMIT_WINDOW_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
        {
            cfg.window_secs = win.max(1);
        }
        cfg
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum RateLimitDecision {
    Allowed {
        remaining: u64,
        limit: u64,
        reset_epoch_secs: u64,
    },
    Exceeded {
        retry_after_secs: u64,
        reset_epoch_secs: u64,
    },
}

#[derive(Clone)]
pub struct RateLimiter {
    client: Option<Client>,
    conn: Arc<Mutex<Option<MultiplexedConnection>>>,
    seq: Arc<AtomicU64>,
    config: RateLimitConfig,
}

fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn parse_sliding_window_reply(
    allowed: i64,
    remaining: i64,
    retry_after: i64,
    reset_epoch: i64,
    config: &RateLimitConfig,
) -> RateLimitDecision {
    let reset_epoch_secs = reset_epoch.max(0) as u64;
    if allowed == 1 {
        RateLimitDecision::Allowed {
            remaining: remaining.max(0) as u64,
            limit: config.max_requests,
            reset_epoch_secs,
        }
    } else {
        RateLimitDecision::Exceeded {
            retry_after_secs: if retry_after > 0 {
                retry_after as u64
            } else {
                config.window_secs
            },
            reset_epoch_secs,
        }
    }
}

impl RateLimiter {
    pub fn from_url(
        redis_url: Option<&str>,
        config: RateLimitConfig,
    ) -> Result<Self, redis::RedisError> {
        let client = match redis_url {
            Some(url) if !url.trim().is_empty() => Some(Client::open(url.trim())?),
            _ => None,
        };

        Ok(Self {
            client,
            conn: Arc::new(Mutex::new(None)),
            seq: Arc::new(AtomicU64::new(0)),
            config,
        })
    }

    pub fn disabled() -> Self {
        Self {
            client: None,
            conn: Arc::new(Mutex::new(None)),
            seq: Arc::new(AtomicU64::new(0)),
            config: RateLimitConfig::default(),
        }
    }

    fn fail_open_decision(&self) -> RateLimitDecision {
        let now_secs = current_epoch_ms() / 1000;
        RateLimitDecision::Allowed {
            remaining: self.config.max_requests,
            limit: self.config.max_requests,
            reset_epoch_secs: now_secs + self.config.window_secs,
        }
    }

    async fn connection(&self) -> Result<MultiplexedConnection, String> {
        let Some(client) = &self.client else {
            return Err("Redis client not configured".into());
        };

        let mut guard = self.conn.lock().await;
        if let Some(conn) = guard.as_ref() {
            return Ok(conn.clone());
        }

        let cfg = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(1)))
            .set_response_timeout(Some(Duration::from_secs(1)));

        let conn = client
            .get_multiplexed_async_connection_with_config(&cfg)
            .await
            .map_err(|e| format!("Redis connect error: {e}"))?;

        *guard = Some(conn.clone());
        Ok(conn)
    }

    async fn clear_connection(&self) {
        let mut guard = self.conn.lock().await;
        *guard = None;
    }

    pub async fn ping(&self) -> Result<(), String> {
        let mut conn = self.connection().await?;
        match redis::cmd("PING").query_async::<String>(&mut conn).await {
            Ok(_) => Ok(()),
            Err(e) => {
                self.clear_connection().await;
                Err(format!("Redis PING failed: {e}"))
            }
        }
    }

    /// Evaluates a Redis sorted-set sliding-window rate limit for `subject`.
    /// Fails open if Redis is unavailable so transient cache outages do not block payments.
    pub async fn check_limit(&self, subject: &str) -> RateLimitDecision {
        if self.client.is_none() {
            return self.fail_open_decision();
        }

        let Ok(mut conn) = self.connection().await else {
            tracing::warn!("Redis unavailable for rate limiting '{subject}'; failing open");
            return self.fail_open_decision();
        };

        let now_ms = current_epoch_ms();
        let window_ms = self.config.window_secs.saturating_mul(1000);
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let member = format!("{now_ms}:{seq}");

        let key = format!("ratelimit:sw:{subject}");
        let script = Script::new(SLIDING_WINDOW_LUA);

        match script
            .key(&key)
            .arg(now_ms)
            .arg(window_ms)
            .arg(self.config.max_requests)
            .arg(member)
            .invoke_async::<(i64, i64, i64, i64)>(&mut conn)
            .await
        {
            Ok((allowed, remaining, retry_after, reset_epoch)) => parse_sliding_window_reply(
                allowed,
                remaining,
                retry_after,
                reset_epoch,
                &self.config,
            ),
            Err(e) => {
                tracing::warn!("Redis rate limit evaluation failed for '{subject}': {e}");
                self.clear_connection().await;
                self.fail_open_decision()
            }
        }
    }

    pub async fn get_cached_auth_key(
        &self,
        key_hash: &str,
    ) -> Option<(String, Option<uuid::Uuid>)> {
        let mut conn = self.connection().await.ok()?;
        let cache_key = format!("auth:key:{key_hash}");
        match redis::cmd("GET")
            .arg(&cache_key)
            .query_async::<Option<String>>(&mut conn)
            .await
        {
            Ok(Some(raw)) => {
                let (prefix, scope) = raw.split_once('|')?;
                let merchant_id = if scope == "*" {
                    None
                } else {
                    Some(uuid::Uuid::parse_str(scope).ok()?)
                };
                Some((prefix.to_string(), merchant_id))
            }
            Ok(None) => None,
            Err(_) => {
                self.clear_connection().await;
                None
            }
        }
    }

    pub async fn cache_auth_key(
        &self,
        key_hash: &str,
        key_prefix: &str,
        merchant_id: Option<uuid::Uuid>,
    ) {
        let Ok(mut conn) = self.connection().await else {
            return;
        };
        let cache_key = format!("auth:key:{key_hash}");
        let scope = merchant_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "*".to_string());
        let val = format!("{key_prefix}|{scope}");
        if redis::cmd("SETEX")
            .arg(&cache_key)
            .arg(30u64)
            .arg(&val)
            .query_async::<()>(&mut conn)
            .await
            .is_err()
        {
            self.clear_connection().await;
        }
    }

    pub async fn evict_cached_auth_key(&self, key_hash: &str) {
        let Ok(mut conn) = self.connection().await else {
            return;
        };
        let cache_key = format!("auth:key:{key_hash}");
        if redis::cmd("DEL")
            .arg(&cache_key)
            .query_async::<u64>(&mut conn)
            .await
            .is_err()
        {
            self.clear_connection().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn disabled_limiter_fails_open() {
        let limiter = RateLimiter::disabled();
        match limiter.check_limit("merchant:123").await {
            RateLimitDecision::Allowed {
                remaining,
                limit,
                reset_epoch_secs,
            } => {
                assert_eq!(remaining, 60);
                assert_eq!(limit, 60);
                assert!(reset_epoch_secs > 0);
            }
            other => panic!("expected Allowed, got {other:?}"),
        }
        assert!(limiter.ping().await.is_err());
    }

    #[test]
    fn parses_sliding_window_allowed_and_exceeded_replies() {
        let cfg = RateLimitConfig {
            max_requests: 10,
            window_secs: 30,
        };

        assert_eq!(
            parse_sliding_window_reply(1, 7, 0, 1_700_000_030, &cfg),
            RateLimitDecision::Allowed {
                remaining: 7,
                limit: 10,
                reset_epoch_secs: 1_700_000_030,
            }
        );

        assert_eq!(
            parse_sliding_window_reply(0, 0, 12, 1_700_000_012, &cfg),
            RateLimitDecision::Exceeded {
                retry_after_secs: 12,
                reset_epoch_secs: 1_700_000_012,
            }
        );
    }
}
