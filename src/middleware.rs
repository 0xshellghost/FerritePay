use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderValue},
    middleware::Next,
    response::Response,
};
use std::{collections::HashMap, env, sync::Arc, time::Instant};
use uuid::Uuid;

use crate::{AppState, db, domain::AppError, rate_limit::RateLimitDecision};

#[derive(Debug, Clone)]
pub struct AuthPrincipal {
    pub key_id: String,
    pub merchant_id: Option<Uuid>,
}

#[derive(Debug, Clone, Default)]
pub struct AuthConfig {
    /// Maps API key token -> optional restricted merchant UUID (`None` = unrestricted key).
    keys: Arc<HashMap<String, Option<Uuid>>>,
    db_auth_enabled: bool,
}

impl AuthConfig {
    pub fn from_env() -> Self {
        match env::var("API_KEYS") {
            Ok(raw) => Self::parse(&raw),
            Err(_) => Self::default(),
        }
    }

    pub fn with_db_auth(mut self, enabled: bool) -> Self {
        self.db_auth_enabled = enabled;
        self
    }

    /// Parses comma-separated `token` or `token:merchant_uuid` entries.
    pub fn parse(raw: &str) -> Self {
        let mut keys = HashMap::new();
        for entry in raw.split(',') {
            let trimmed = entry.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some((token, merchant)) = trimmed.split_once(':') {
                let token = token.trim();
                if token.is_empty() {
                    continue;
                }
                match Uuid::parse_str(merchant.trim()) {
                    Ok(merchant_id) => {
                        keys.insert(token.to_string(), Some(merchant_id));
                    }
                    Err(_) => {
                        tracing::warn!("Ignoring API_KEYS entry with invalid merchant UUID");
                    }
                }
            } else {
                keys.insert(trimmed.to_string(), None);
            }
        }
        Self {
            keys: Arc::new(keys),
            db_auth_enabled: false,
        }
    }

    pub fn is_enabled(&self) -> bool {
        !self.keys.is_empty()
    }

    pub fn db_auth_enabled(&self) -> bool {
        self.db_auth_enabled
    }

    pub fn verify(&self, token: &str) -> Option<AuthPrincipal> {
        self.keys.get(token).map(|merchant_id| AuthPrincipal {
            key_id: token.chars().take(8).collect(),
            merchant_id: *merchant_id,
        })
    }
}

fn extract_api_token(headers: &HeaderMap) -> Option<&str> {
    if let Some(auth) = headers.get("Authorization").and_then(|v| v.to_str().ok()) {
        let trimmed = auth.trim();
        if let Some(token) = trimmed.strip_prefix("Bearer ") {
            let token = token.trim();
            if !token.is_empty() {
                return Some(token);
            }
        }
    }

    headers
        .get("X-Api-Key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

pub async fn require_api_key(
    State(state): State<AppState>,
    mut req: Request,
    next: Next,
) -> Result<Response, AppError> {
    let token_opt = extract_api_token(req.headers());
    let static_enabled = state.auth_config.is_enabled();
    let db_enabled = state.auth_config.db_auth_enabled();

    if !static_enabled && !db_enabled {
        return Ok(next.run(req).await);
    }

    if let Some(token) = token_opt {
        if let Some(principal) = state.auth_config.verify(token) {
            req.extensions_mut().insert(principal);
            return Ok(next.run(req).await);
        }

        if db_enabled {
            let key_hash = db::auth::hash_api_token(token);
            let db_match =
                if let Some(cached) = state.rate_limiter.get_cached_auth_key(&key_hash).await {
                    Some(cached)
                } else {
                    let found = db::auth::lookup_active_key_by_hash(&state.pool, &key_hash).await?;
                    if let Some((ref prefix, merchant_id)) = found {
                        state
                            .rate_limiter
                            .cache_auth_key(&key_hash, prefix, merchant_id)
                            .await;
                    }
                    found
                };

            if let Some((key_id, merchant_id)) = db_match {
                req.extensions_mut().insert(AuthPrincipal {
                    key_id,
                    merchant_id,
                });
                return Ok(next.run(req).await);
            }
        }

        return Err(AppError::Unauthorized("Invalid API key".into()));
    }

    if !static_enabled && db_enabled && !db::auth::has_active_keys(&state.pool).await? {
        return Ok(next.run(req).await);
    }

    Err(AppError::Unauthorized(
        "Missing Authorization Bearer token or X-Api-Key".into(),
    ))
}

pub async fn rate_limit_requests(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Result<Response, AppError> {
    let subject = if let Some(principal) = req.extensions().get::<AuthPrincipal>() {
        match principal.merchant_id {
            Some(id) => format!("merchant:{id}"),
            None => format!("key:{}", principal.key_id),
        }
    } else if let Some(forwarded) = req
        .headers()
        .get("X-Forwarded-For")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        format!("ip:{forwarded}")
    } else {
        "global".to_string()
    };

    match state.rate_limiter.check_limit(&subject).await {
        RateLimitDecision::Allowed {
            remaining,
            limit,
            reset_epoch_secs,
        } => {
            let mut resp = next.run(req).await;
            if let Ok(v) = HeaderValue::from_str(&limit.to_string()) {
                resp.headers_mut().insert("X-RateLimit-Limit", v);
            }
            if let Ok(v) = HeaderValue::from_str(&remaining.to_string()) {
                resp.headers_mut().insert("X-RateLimit-Remaining", v);
            }
            if let Ok(v) = HeaderValue::from_str(&reset_epoch_secs.to_string()) {
                resp.headers_mut().insert("X-RateLimit-Reset", v);
            }
            Ok(resp)
        }
        RateLimitDecision::Exceeded {
            retry_after_secs,
            reset_epoch_secs,
        } => {
            use axum::response::IntoResponse;
            state.metrics.inc_rate_limit_exceeded();
            let mut resp = AppError::RateLimited {
                message: "Too many requests; please retry later".into(),
                retry_after_secs,
            }
            .into_response();
            if let Ok(v) = HeaderValue::from_str(&reset_epoch_secs.to_string()) {
                resp.headers_mut().insert("X-RateLimit-Reset", v);
            }
            Ok(resp)
        }
    }
}

fn is_valid_hex_nonzero(s: &str, expected_len: usize) -> bool {
    s.len() == expected_len
        && s.bytes().all(|b| b.is_ascii_hexdigit())
        && s.bytes().any(|b| b != b'0')
}

/// Parses a W3C `traceparent` header (`00-<32hex>-<16hex>-<2hex>`) or generates
/// a fresh trace context, returning `(trace_id, span_id, response_traceparent)`.
pub fn parse_or_create_traceparent(raw: Option<&str>) -> (String, String, String) {
    let span_id = Uuid::new_v4().simple().to_string()[..16].to_string();

    if let Some(header) = raw.map(str::trim) {
        let parts: Vec<&str> = header.split('-').collect();
        if parts.len() == 4
            && parts[0] == "00"
            && is_valid_hex_nonzero(parts[1], 32)
            && is_valid_hex_nonzero(parts[2], 16)
            && parts[3].len() == 2
            && parts[3].bytes().all(|b| b.is_ascii_hexdigit())
        {
            let trace_id = parts[1].to_ascii_lowercase();
            let flags = parts[3].to_ascii_lowercase();
            let tp = format!("00-{trace_id}-{span_id}-{flags}");
            return (trace_id, span_id, tp);
        }
    }

    let trace_id = Uuid::new_v4().simple().to_string();
    let tp = format!("00-{trace_id}-{span_id}-01");
    (trace_id, span_id, tp)
}

pub async fn request_tracing(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let request_id = req
        .headers()
        .get("X-Request-Id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let (trace_id, span_id, traceparent) = parse_or_create_traceparent(
        req.headers()
            .get("traceparent")
            .and_then(|v| v.to_str().ok()),
    );

    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let start = Instant::now();

    let mut resp = next.run(req).await;
    let status = resp.status();
    let latency_ms = start.elapsed().as_millis();
    state
        .metrics
        .observe_http(status.as_u16(), latency_ms as u64);

    tracing::info!(
        request_id = %request_id,
        trace_id = %trace_id,
        span_id = %span_id,
        method = %method,
        path = %path,
        status = status.as_u16(),
        latency_ms = latency_ms,
        "HTTP request completed"
    );

    if let Ok(val) = HeaderValue::from_str(&request_id) {
        resp.headers_mut().insert("X-Request-Id", val);
    }
    if let Ok(val) = HeaderValue::from_str(&traceparent) {
        resp.headers_mut().insert("traceparent", val);
    }

    resp
}

pub fn ensure_merchant_access(
    principal: Option<&AuthPrincipal>,
    target_merchant_id: Uuid,
) -> Result<(), AppError> {
    if let Some(p) = principal
        && let Some(allowed) = p.merchant_id
        && allowed != target_merchant_id
    {
        return Err(AppError::Forbidden(
            "API key does not have access to this merchant".into(),
        ));
    }
    Ok(())
}

pub fn ensure_admin_access(principal: Option<&AuthPrincipal>) -> Result<(), AppError> {
    if let Some(p) = principal
        && p.merchant_id.is_some()
    {
        return Err(AppError::Forbidden(
            "Operation requires an unrestricted admin API key".into(),
        ));
    }
    Ok(())
}

pub fn actor_key_id(principal: Option<&AuthPrincipal>) -> String {
    principal
        .map(|p| p.key_id.clone())
        .unwrap_or_else(|| "dev_open".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_wildcard_and_scoped_api_keys() {
        let m1 = Uuid::new_v4();
        let m2 = Uuid::new_v4();
        let cfg = AuthConfig::parse(&format!("sk_admin, sk_m1:{m1}, bad:not-a-uuid"));

        assert!(cfg.is_enabled());

        let admin = cfg.verify("sk_admin").unwrap();
        assert_eq!(admin.merchant_id, None);
        assert!(ensure_merchant_access(Some(&admin), m2).is_ok());
        assert!(ensure_admin_access(Some(&admin)).is_ok());

        let scoped = cfg.verify("sk_m1").unwrap();
        assert_eq!(scoped.merchant_id, Some(m1));
        assert!(ensure_merchant_access(Some(&scoped), m1).is_ok());
        assert!(matches!(
            ensure_merchant_access(Some(&scoped), m2),
            Err(AppError::Forbidden(_))
        ));
        assert!(matches!(
            ensure_admin_access(Some(&scoped)),
            Err(AppError::Forbidden(_))
        ));

        assert!(cfg.verify("bad").is_none());
        assert!(!AuthConfig::parse("   ").is_enabled());
    }

    #[test]
    fn parses_and_generates_w3c_traceparent() {
        let valid = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let (trace_id, span_id, header) = parse_or_create_traceparent(Some(valid));
        assert_eq!(trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(span_id.len(), 16);
        assert_eq!(header, format!("00-{trace_id}-{span_id}-01"));

        let (gen_trace, gen_span, gen_header) = parse_or_create_traceparent(Some("invalid"));
        assert_eq!(gen_trace.len(), 32);
        assert_eq!(gen_span.len(), 16);
        assert!(gen_header.starts_with("00-"));
        assert!(gen_header.ends_with("-01"));
    }
}
