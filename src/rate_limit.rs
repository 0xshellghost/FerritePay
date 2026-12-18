use redis::{AsyncConnectionConfig, Client, Script, aio::MultiplexedConnection};
use std::{env, sync::Arc, time::Duration};
use tokio::sync::Mutex;

const FIXED_WINDOW_LUA: &str = r#"
local current = redis.call("INCR", KEYS[1])
if current == 1 then
    redis.call("EXPIRE", KEYS[1], tonumber(ARGV[1]))
end
local ttl = redis.call("TTL", KEYS[1])
return {current, ttl}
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
    Allowed { remaining: u64, limit: u64 },
    Exceeded { retry_after_secs: u64 },
}

#[derive(Clone)]
pub struct RateLimiter {
    client: Option<Client>,
    conn: Arc<Mutex<Option<MultiplexedConnection>>>,
    config: RateLimitConfig,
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
            config,
        })
    }

    pub fn disabled() -> Self {
        Self {
            client: None,
            conn: Arc::new(Mutex::new(None)),
            config: RateLimitConfig::default(),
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

    /// Evaluates a Redis fixed-window limit for `subject`.
    /// Fails open if Redis is unavailable so transient cache outages do not block payments.
    pub async fn check_limit(&self, subject: &str) -> RateLimitDecision {
        if self.client.is_none() {
            return RateLimitDecision::Allowed {
                remaining: self.config.max_requests,
                limit: self.config.max_requests,
            };
        }

        let Ok(mut conn) = self.connection().await else {
            tracing::warn!("Redis unavailable for rate limiting '{subject}'; failing open");
            return RateLimitDecision::Allowed {
                remaining: self.config.max_requests,
                limit: self.config.max_requests,
            };
        };

        let key = format!("ratelimit:{subject}");
        let script = Script::new(FIXED_WINDOW_LUA);

        match script
            .key(&key)
            .arg(self.config.window_secs)
            .invoke_async::<(i64, i64)>(&mut conn)
            .await
        {
            Ok((count, ttl)) => {
                let count = count.max(0) as u64;
                if count > self.config.max_requests {
                    let retry_after_secs = if ttl > 0 {
                        ttl as u64
                    } else {
                        self.config.window_secs
                    };
                    RateLimitDecision::Exceeded { retry_after_secs }
                } else {
                    RateLimitDecision::Allowed {
                        remaining: self.config.max_requests - count,
                        limit: self.config.max_requests,
                    }
                }
            }
            Err(e) => {
                tracing::warn!("Redis rate limit evaluation failed for '{subject}': {e}");
                self.clear_connection().await;
                RateLimitDecision::Allowed {
                    remaining: self.config.max_requests,
                    limit: self.config.max_requests,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn disabled_limiter_fails_open() {
        let limiter = RateLimiter::disabled();
        assert_eq!(
            limiter.check_limit("merchant:123").await,
            RateLimitDecision::Allowed {
                remaining: 60,
                limit: 60
            }
        );
        assert!(limiter.ping().await.is_err());
    }
}
