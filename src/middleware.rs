use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderValue},
    middleware::Next,
    response::Response,
};
use std::{collections::HashMap, env, sync::Arc, time::Instant};
use uuid::Uuid;

use crate::{AppState, domain::AppError, rate_limit::RateLimitDecision};

#[derive(Debug, Clone)]
pub struct AuthPrincipal {
    pub key_id: String,
    pub merchant_id: Option<Uuid>,
}

#[derive(Debug, Clone, Default)]
pub struct AuthConfig {
    /// Maps API key token -> optional restricted merchant UUID (`None` = unrestricted key).
    keys: Arc<HashMap<String, Option<Uuid>>>,
}

impl AuthConfig {
    pub fn from_env() -> Self {
        match env::var("API_KEYS") {
            Ok(raw) => Self::parse(&raw),
            Err(_) => Self::default(),
        }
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
        }
    }

    pub fn is_enabled(&self) -> bool {
        !self.keys.is_empty()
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
    if !state.auth_config.is_enabled() {
        return Ok(next.run(req).await);
    }

    let token = extract_api_token(req.headers()).ok_or_else(|| {
        AppError::Unauthorized("Missing Authorization Bearer token or X-Api-Key".into())
    })?;

    let principal = state
        .auth_config
        .verify(token)
        .ok_or_else(|| AppError::Unauthorized("Invalid API key".into()))?;

    req.extensions_mut().insert(principal);
    Ok(next.run(req).await)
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

pub async fn request_tracing(req: Request, next: Next) -> Response {
    let request_id = req
        .headers()
        .get("X-Request-Id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let start = Instant::now();

    let mut resp = next.run(req).await;
    let status = resp.status();
    let latency_ms = start.elapsed().as_millis();

    tracing::info!(
        request_id = %request_id,
        method = %method,
        path = %path,
        status = status.as_u16(),
        latency_ms = latency_ms,
        "HTTP request completed"
    );

    if let Ok(val) = HeaderValue::from_str(&request_id) {
        resp.headers_mut().insert("X-Request-Id", val);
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

        let scoped = cfg.verify("sk_m1").unwrap();
        assert_eq!(scoped.merchant_id, Some(m1));
        assert!(ensure_merchant_access(Some(&scoped), m1).is_ok());
        assert!(matches!(
            ensure_merchant_access(Some(&scoped), m2),
            Err(AppError::Forbidden(_))
        ));

        assert!(cfg.verify("bad").is_none());
        assert!(!AuthConfig::parse("   ").is_enabled());
    }
}
