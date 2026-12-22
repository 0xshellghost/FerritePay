mod circuit_breaker;

pub use circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait AcquirerProvider: Send + Sync {
    fn name(&self) -> &str;
    fn authorize<'a>(
        &'a self,
        payment_id: Uuid,
        amount: i64,
        currency: &'a str,
    ) -> BoxFuture<'a, BankOutcome>;
    fn capture(&self, payment_id: Uuid, amount: Option<i64>) -> BoxFuture<'_, BankOutcome>;
    fn refund(&self, payment_id: Uuid, amount: Option<i64>) -> BoxFuture<'_, BankOutcome>;
    fn void(&self, payment_id: Uuid) -> BoxFuture<'_, BankOutcome>;
    fn get_status(&self, payment_id: Uuid) -> BoxFuture<'_, BankStatusLookup>;
}

#[derive(Debug, Clone)]
pub struct MockBankClient {
    name: String,
    client: reqwest::Client,
    base_url: String,
    circuit_breaker: CircuitBreaker,
}

#[derive(Debug, Serialize)]
struct AuthorizeRequest {
    payment_id: Uuid,
    amount: i64,
    currency: String,
}

#[derive(Debug, Serialize)]
struct PaymentActionRequest {
    payment_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    amount: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BankStatus {
    Authorized,
    Captured,
    Refunded,
    Voided,
    Declined,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BankResponse {
    pub bank_tx_id: String,
    pub status: BankStatus,
    pub failure_reason: Option<String>,
    #[serde(default)]
    pub captured_amount: Option<i64>,
    #[serde(default)]
    pub refunded_amount: Option<i64>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum BankOutcome {
    Authorized { bank_tx_id: String },
    Captured { bank_tx_id: String },
    Refunded { bank_tx_id: String },
    Voided { bank_tx_id: String },
    Declined { bank_tx_id: String, reason: String },
    Rejected(String),
    TimeoutOrUnavailable(String),
}

#[derive(Debug, PartialEq, Eq)]
pub enum BankStatusLookup {
    Authorized {
        bank_tx_id: String,
    },
    Captured {
        bank_tx_id: String,
        captured_amount: Option<i64>,
        refunded_amount: Option<i64>,
    },
    Refunded {
        bank_tx_id: String,
        refunded_amount: Option<i64>,
    },
    Voided {
        bank_tx_id: String,
    },
    Declined {
        bank_tx_id: String,
        reason: String,
    },
    NotFound,
    TransientError(String),
}

impl From<BankResponse> for BankOutcome {
    fn from(data: BankResponse) -> Self {
        match data.status {
            BankStatus::Authorized => BankOutcome::Authorized {
                bank_tx_id: data.bank_tx_id,
            },
            BankStatus::Captured => BankOutcome::Captured {
                bank_tx_id: data.bank_tx_id,
            },
            BankStatus::Refunded => BankOutcome::Refunded {
                bank_tx_id: data.bank_tx_id,
            },
            BankStatus::Voided => BankOutcome::Voided {
                bank_tx_id: data.bank_tx_id,
            },
            BankStatus::Declined => BankOutcome::Declined {
                bank_tx_id: data.bank_tx_id,
                reason: data
                    .failure_reason
                    .unwrap_or_else(|| "Declined by bank".into()),
            },
        }
    }
}

impl From<BankResponse> for BankStatusLookup {
    fn from(data: BankResponse) -> Self {
        match data.status {
            BankStatus::Authorized => BankStatusLookup::Authorized {
                bank_tx_id: data.bank_tx_id,
            },
            BankStatus::Captured => BankStatusLookup::Captured {
                bank_tx_id: data.bank_tx_id,
                captured_amount: data.captured_amount,
                refunded_amount: data.refunded_amount,
            },
            BankStatus::Refunded => BankStatusLookup::Refunded {
                bank_tx_id: data.bank_tx_id,
                refunded_amount: data.refunded_amount,
            },
            BankStatus::Voided => BankStatusLookup::Voided {
                bank_tx_id: data.bank_tx_id,
            },
            BankStatus::Declined => BankStatusLookup::Declined {
                bank_tx_id: data.bank_tx_id,
                reason: data
                    .failure_reason
                    .unwrap_or_else(|| "Declined by bank".into()),
            },
        }
    }
}

impl MockBankClient {
    pub fn new(base_url: String) -> Self {
        Self::with_circuit_breaker(base_url, CircuitBreakerConfig::from_env())
    }

    pub fn named(name: impl Into<String>, base_url: String) -> Self {
        Self::named_with_circuit_breaker(name, base_url, CircuitBreakerConfig::from_env())
    }

    pub fn with_circuit_breaker(base_url: String, cb_config: CircuitBreakerConfig) -> Self {
        Self::named_with_circuit_breaker("primary", base_url, cb_config)
    }

    pub fn named_with_circuit_breaker(
        name: impl Into<String>,
        base_url: String,
        cb_config: CircuitBreakerConfig,
    ) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("Failed to build reqwest client");

        Self {
            name: name.into(),
            client,
            base_url,
            circuit_breaker: CircuitBreaker::new(cb_config),
        }
    }

    async fn decode_bank_response(resp: reqwest::Response) -> Result<BankOutcome, String> {
        resp.json::<BankResponse>()
            .await
            .map(BankOutcome::from)
            .map_err(|e| format!("Invalid bank response: {e}"))
    }

    async fn post_json<T: Serialize>(&self, path: &str, body: &T) -> BankOutcome {
        if let Err(reason) = self.circuit_breaker.allow_request() {
            return BankOutcome::TimeoutOrUnavailable(reason);
        }

        let url = format!("{}{}", self.base_url.trim_end_matches('/'), path);

        let outcome = match self.client.post(&url).json(body).send().await {
            Ok(resp) if resp.status().is_success() => {
                match Self::decode_bank_response(resp).await {
                    Ok(outcome) => outcome,
                    Err(msg) => BankOutcome::TimeoutOrUnavailable(msg),
                }
            }
            Ok(resp) => {
                let status = resp.status();
                let is_transient = status.is_server_error()
                    || status == reqwest::StatusCode::REQUEST_TIMEOUT
                    || status == reqwest::StatusCode::TOO_MANY_REQUESTS;
                let msg = format!("Bank returned HTTP {status}");
                if is_transient {
                    BankOutcome::TimeoutOrUnavailable(msg)
                } else {
                    BankOutcome::Rejected(msg)
                }
            }
            Err(e) => BankOutcome::TimeoutOrUnavailable(format!("Bank request failed: {e}")),
        };

        // Only connectivity/5xx/timeouts trip the circuit breaker; customer declines mean bank is healthy.
        if matches!(outcome, BankOutcome::TimeoutOrUnavailable(_)) {
            self.circuit_breaker.record_failure();
        } else {
            self.circuit_breaker.record_success();
        }

        outcome
    }

    pub async fn authorize(&self, payment_id: Uuid, amount: i64, currency: &str) -> BankOutcome {
        let body = AuthorizeRequest {
            payment_id,
            amount,
            currency: currency.to_string(),
        };
        self.post_json("/authorize", &body).await
    }

    pub async fn capture(&self, payment_id: Uuid, amount: Option<i64>) -> BankOutcome {
        self.post_json("/capture", &PaymentActionRequest { payment_id, amount })
            .await
    }

    pub async fn refund(&self, payment_id: Uuid, amount: Option<i64>) -> BankOutcome {
        self.post_json("/refund", &PaymentActionRequest { payment_id, amount })
            .await
    }

    pub async fn void(&self, payment_id: Uuid) -> BankOutcome {
        self.post_json(
            "/void",
            &PaymentActionRequest {
                payment_id,
                amount: None,
            },
        )
        .await
    }

    pub async fn get_status(&self, payment_id: Uuid) -> BankStatusLookup {
        if let Err(reason) = self.circuit_breaker.allow_request() {
            return BankStatusLookup::TransientError(reason);
        }

        let url = format!(
            "{}/status/{}",
            self.base_url.trim_end_matches('/'),
            payment_id
        );

        let lookup = match self.client.get(&url).send().await {
            Ok(resp) if resp.status() == reqwest::StatusCode::NOT_FOUND => {
                BankStatusLookup::NotFound
            }
            Ok(resp) if resp.status().is_success() => match resp.json::<BankResponse>().await {
                Ok(data) => BankStatusLookup::from(data),
                Err(e) => BankStatusLookup::TransientError(format!("Invalid bank response: {e}")),
            },
            Ok(resp) => {
                BankStatusLookup::TransientError(format!("Bank returned HTTP {}", resp.status()))
            }
            Err(e) => BankStatusLookup::TransientError(format!("Bank status request failed: {e}")),
        };

        if matches!(lookup, BankStatusLookup::TransientError(_)) {
            self.circuit_breaker.record_failure();
        } else {
            self.circuit_breaker.record_success();
        }

        lookup
    }
}

impl AcquirerProvider for MockBankClient {
    fn name(&self) -> &str {
        &self.name
    }

    fn authorize<'a>(
        &'a self,
        payment_id: Uuid,
        amount: i64,
        currency: &'a str,
    ) -> BoxFuture<'a, BankOutcome> {
        Box::pin(async move { MockBankClient::authorize(self, payment_id, amount, currency).await })
    }

    fn capture(&self, payment_id: Uuid, amount: Option<i64>) -> BoxFuture<'_, BankOutcome> {
        Box::pin(async move { MockBankClient::capture(self, payment_id, amount).await })
    }

    fn refund(&self, payment_id: Uuid, amount: Option<i64>) -> BoxFuture<'_, BankOutcome> {
        Box::pin(async move { MockBankClient::refund(self, payment_id, amount).await })
    }

    fn void(&self, payment_id: Uuid) -> BoxFuture<'_, BankOutcome> {
        Box::pin(async move { MockBankClient::void(self, payment_id).await })
    }

    fn get_status(&self, payment_id: Uuid) -> BoxFuture<'_, BankStatusLookup> {
        Box::pin(async move { MockBankClient::get_status(self, payment_id).await })
    }
}

/// Multi-acquirer failover router that fails over authorizations on upstream
/// outages / open circuits and preserves per-payment affinity for captures/refunds/voids.
#[derive(Clone)]
pub struct AcquirerRouter {
    providers: Vec<Arc<dyn AcquirerProvider>>,
    affinity: Arc<Mutex<HashMap<Uuid, usize>>>,
}

impl From<MockBankClient> for AcquirerRouter {
    fn from(client: MockBankClient) -> Self {
        Self::new(Arc::new(client))
    }
}

impl AcquirerRouter {
    pub fn new(primary: Arc<dyn AcquirerProvider>) -> Self {
        Self::with_providers(vec![primary])
    }

    pub fn with_providers(providers: Vec<Arc<dyn AcquirerProvider>>) -> Self {
        assert!(
            !providers.is_empty(),
            "AcquirerRouter requires at least one AcquirerProvider"
        );
        Self {
            providers,
            affinity: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn from_urls(primary_url: String, secondary_url: Option<String>) -> Self {
        let cb_cfg = CircuitBreakerConfig::from_env();
        let mut providers: Vec<Arc<dyn AcquirerProvider>> = vec![Arc::new(
            MockBankClient::named_with_circuit_breaker("primary", primary_url, cb_cfg.clone()),
        )];

        if let Some(sec) = secondary_url
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        {
            providers.push(Arc::new(MockBankClient::named_with_circuit_breaker(
                "secondary",
                sec,
                cb_cfg,
            )));
        }

        Self::with_providers(providers)
    }

    pub fn provider_names(&self) -> Vec<&str> {
        self.providers.iter().map(|p| p.name()).collect()
    }

    fn record_affinity(&self, payment_id: Uuid, idx: usize) {
        if let Ok(mut map) = self.affinity.lock() {
            if map.len() >= 10_000 {
                map.clear();
            }
            map.insert(payment_id, idx);
        }
    }

    fn affinity_index(&self, payment_id: Uuid) -> Option<usize> {
        self.affinity
            .lock()
            .ok()
            .and_then(|map| map.get(&payment_id).copied())
            .filter(|&idx| idx < self.providers.len())
    }

    async fn resolve_provider_index(&self, payment_id: Uuid) -> usize {
        if let Some(idx) = self.affinity_index(payment_id) {
            return idx;
        }
        if self.providers.len() <= 1 {
            return 0;
        }

        for (idx, provider) in self.providers.iter().enumerate() {
            let status = provider.get_status(payment_id).await;
            if !matches!(
                status,
                BankStatusLookup::NotFound | BankStatusLookup::TransientError(_)
            ) {
                self.record_affinity(payment_id, idx);
                return idx;
            }
        }
        0
    }

    pub async fn authorize(&self, payment_id: Uuid, amount: i64, currency: &str) -> BankOutcome {
        let mut last_outcome = None;

        for (idx, provider) in self.providers.iter().enumerate() {
            let outcome = provider.authorize(payment_id, amount, currency).await;
            match outcome {
                BankOutcome::TimeoutOrUnavailable(ref reason) if idx + 1 < self.providers.len() => {
                    tracing::warn!(
                        "Acquirer '{}' unavailable on authorize for {}: {}; failing over to '{}'",
                        provider.name(),
                        payment_id,
                        reason,
                        self.providers[idx + 1].name()
                    );
                    last_outcome = Some(outcome);
                }
                other => {
                    if !matches!(other, BankOutcome::TimeoutOrUnavailable(_)) {
                        self.record_affinity(payment_id, idx);
                    }
                    return other;
                }
            }
        }

        last_outcome.unwrap_or_else(|| {
            BankOutcome::TimeoutOrUnavailable("All configured acquirers unavailable".into())
        })
    }

    pub async fn capture(&self, payment_id: Uuid, amount: Option<i64>) -> BankOutcome {
        let idx = self.resolve_provider_index(payment_id).await;
        self.providers[idx].capture(payment_id, amount).await
    }

    pub async fn refund(&self, payment_id: Uuid, amount: Option<i64>) -> BankOutcome {
        let idx = self.resolve_provider_index(payment_id).await;
        self.providers[idx].refund(payment_id, amount).await
    }

    pub async fn void(&self, payment_id: Uuid) -> BankOutcome {
        let idx = self.resolve_provider_index(payment_id).await;
        self.providers[idx].void(payment_id).await
    }

    pub async fn get_status(&self, payment_id: Uuid) -> BankStatusLookup {
        if let Some(idx) = self.affinity_index(payment_id) {
            return self.providers[idx].get_status(payment_id).await;
        }

        let mut last_transient: Option<BankStatusLookup> = None;
        for (idx, provider) in self.providers.iter().enumerate() {
            match provider.get_status(payment_id).await {
                BankStatusLookup::NotFound => continue,
                transient @ BankStatusLookup::TransientError(_) => {
                    last_transient = Some(transient);
                }
                found => {
                    self.record_affinity(payment_id, idx);
                    return found;
                }
            }
        }

        last_transient.unwrap_or(BankStatusLookup::NotFound)
    }
}

impl AcquirerProvider for AcquirerRouter {
    fn name(&self) -> &str {
        "router"
    }

    fn authorize<'a>(
        &'a self,
        payment_id: Uuid,
        amount: i64,
        currency: &'a str,
    ) -> BoxFuture<'a, BankOutcome> {
        Box::pin(async move { AcquirerRouter::authorize(self, payment_id, amount, currency).await })
    }

    fn capture(&self, payment_id: Uuid, amount: Option<i64>) -> BoxFuture<'_, BankOutcome> {
        Box::pin(async move { AcquirerRouter::capture(self, payment_id, amount).await })
    }

    fn refund(&self, payment_id: Uuid, amount: Option<i64>) -> BoxFuture<'_, BankOutcome> {
        Box::pin(async move { AcquirerRouter::refund(self, payment_id, amount).await })
    }

    fn void(&self, payment_id: Uuid) -> BoxFuture<'_, BankOutcome> {
        Box::pin(async move { AcquirerRouter::void(self, payment_id).await })
    }

    fn get_status(&self, payment_id: Uuid) -> BoxFuture<'_, BankStatusLookup> {
        Box::pin(async move { AcquirerRouter::get_status(self, payment_id).await })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_authorized_capture_and_void_responses() {
        let auth = BankResponse {
            bank_tx_id: "bnk_123".into(),
            status: BankStatus::Authorized,
            failure_reason: None,
            captured_amount: None,
            refunded_amount: None,
        };
        assert_eq!(
            BankOutcome::from(auth),
            BankOutcome::Authorized {
                bank_tx_id: "bnk_123".into()
            }
        );

        let cap = BankResponse {
            bank_tx_id: "bnk_123".into(),
            status: BankStatus::Captured,
            failure_reason: None,
            captured_amount: Some(500),
            refunded_amount: None,
        };
        assert_eq!(
            BankOutcome::from(cap),
            BankOutcome::Captured {
                bank_tx_id: "bnk_123".into()
            }
        );

        let voided = BankResponse {
            bank_tx_id: "bnk_123".into(),
            status: BankStatus::Voided,
            failure_reason: None,
            captured_amount: None,
            refunded_amount: None,
        };
        assert_eq!(
            BankOutcome::from(voided),
            BankOutcome::Voided {
                bank_tx_id: "bnk_123".into()
            }
        );
    }

    #[test]
    fn maps_declined_bank_response_with_default_reason() {
        let resp = BankResponse {
            bank_tx_id: "bnk_456".into(),
            status: BankStatus::Declined,
            failure_reason: None,
            captured_amount: None,
            refunded_amount: None,
        };
        assert_eq!(
            BankOutcome::from(resp),
            BankOutcome::Declined {
                bank_tx_id: "bnk_456".into(),
                reason: "Declined by bank".into()
            }
        );
    }

    #[tokio::test]
    async fn client_queries_authorize_capture_refund_void_and_status_endpoints() {
        use axum::{
            Json, Router,
            extract::Path,
            http::StatusCode,
            routing::{get, post},
        };
        use serde_json::json;

        let known_id = Uuid::new_v4();
        let missing_id = Uuid::new_v4();

        let app = Router::new()
            .route(
                "/authorize",
                post(|Json(req): Json<serde_json::Value>| async move {
                    Json(json!({
                        "payment_id": req["payment_id"],
                        "bank_tx_id": "bnk_auth",
                        "status": "AUTHORIZED",
                        "failure_reason": null
                    }))
                }),
            )
            .route(
                "/capture",
                post(|Json(req): Json<serde_json::Value>| async move {
                    Json(json!({
                        "payment_id": req["payment_id"],
                        "bank_tx_id": "bnk_auth",
                        "status": "CAPTURED",
                        "failure_reason": null
                    }))
                }),
            )
            .route(
                "/refund",
                post(|Json(req): Json<serde_json::Value>| async move {
                    Json(json!({
                        "payment_id": req["payment_id"],
                        "bank_tx_id": "bnk_auth",
                        "status": "REFUNDED",
                        "failure_reason": null
                    }))
                }),
            )
            .route(
                "/void",
                post(|Json(req): Json<serde_json::Value>| async move {
                    Json(json!({
                        "payment_id": req["payment_id"],
                        "bank_tx_id": "bnk_auth",
                        "status": "VOIDED",
                        "failure_reason": null
                    }))
                }),
            )
            .route(
                "/status/{payment_id}",
                get(move |Path(id): Path<Uuid>| async move {
                    if id == known_id {
                        Ok(Json(json!({
                            "payment_id": id,
                            "bank_tx_id": "bnk_status",
                            "status": "DECLINED",
                            "failure_reason": "Card expired"
                        })))
                    } else {
                        Err(StatusCode::NOT_FOUND)
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = MockBankClient::new(format!("http://{addr}"));
        assert_eq!(
            client.authorize(known_id, 500, "USD").await,
            BankOutcome::Authorized {
                bank_tx_id: "bnk_auth".into()
            }
        );
        assert_eq!(
            client.capture(known_id, Some(250)).await,
            BankOutcome::Captured {
                bank_tx_id: "bnk_auth".into()
            }
        );
        assert_eq!(
            client.refund(known_id, Some(250)).await,
            BankOutcome::Refunded {
                bank_tx_id: "bnk_auth".into()
            }
        );
        assert_eq!(
            client.void(known_id).await,
            BankOutcome::Voided {
                bank_tx_id: "bnk_auth".into()
            }
        );
        assert_eq!(
            client.get_status(known_id).await,
            BankStatusLookup::Declined {
                bank_tx_id: "bnk_status".into(),
                reason: "Card expired".into()
            }
        );
        assert_eq!(
            client.get_status(missing_id).await,
            BankStatusLookup::NotFound
        );

        handle.abort();
    }

    #[tokio::test]
    async fn circuit_breaker_opens_on_5xx_and_recovers_after_cooldown() {
        use axum::{Json, Router, http::StatusCode, routing::post};
        use serde_json::json;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = Arc::clone(&hits);

        let app = Router::new().route(
            "/authorize",
            post(move || {
                let count = Arc::clone(&hits_clone);
                async move {
                    let n = count.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        Err(StatusCode::INTERNAL_SERVER_ERROR)
                    } else {
                        Ok(Json(json!({
                            "bank_tx_id": "bnk_recovered",
                            "status": "AUTHORIZED",
                            "failure_reason": null
                        })))
                    }
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = MockBankClient::with_circuit_breaker(
            format!("http://{addr}"),
            CircuitBreakerConfig {
                failure_threshold: 2,
                open_duration: Duration::from_millis(30),
            },
        );

        let id = Uuid::new_v4();
        assert!(matches!(
            client.authorize(id, 100, "USD").await,
            BankOutcome::TimeoutOrUnavailable(_)
        ));
        assert!(matches!(
            client.authorize(id, 100, "USD").await,
            BankOutcome::TimeoutOrUnavailable(_)
        ));
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        let fast_fail = client.authorize(id, 100, "USD").await;
        assert_eq!(
            fast_fail,
            BankOutcome::TimeoutOrUnavailable("Bank circuit breaker is open".into())
        );
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        tokio::time::sleep(Duration::from_millis(35)).await;
        assert_eq!(
            client.authorize(id, 100, "USD").await,
            BankOutcome::Authorized {
                bank_tx_id: "bnk_recovered".into()
            }
        );
        assert_eq!(hits.load(Ordering::SeqCst), 3);

        handle.abort();
    }

    #[tokio::test]
    async fn router_fails_over_on_outage_and_preserves_affinity() {
        use axum::{Json, Router, http::StatusCode, routing::post};
        use serde_json::json;

        let primary_app = Router::new().route(
            "/authorize",
            post(|| async { StatusCode::SERVICE_UNAVAILABLE }),
        );
        let secondary_app = Router::new()
            .route(
                "/authorize",
                post(|| async {
                    Json(json!({
                        "bank_tx_id": "bnk_sec_auth",
                        "status": "AUTHORIZED",
                        "failure_reason": null
                    }))
                }),
            )
            .route(
                "/capture",
                post(|| async {
                    Json(json!({
                        "bank_tx_id": "bnk_sec_cap",
                        "status": "CAPTURED",
                        "failure_reason": null
                    }))
                }),
            );

        let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a1 = l1.local_addr().unwrap();
        let h1 = tokio::spawn(async move { axum::serve(l1, primary_app).await.unwrap() });

        let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a2 = l2.local_addr().unwrap();
        let h2 = tokio::spawn(async move { axum::serve(l2, secondary_app).await.unwrap() });

        let router =
            AcquirerRouter::from_urls(format!("http://{a1}"), Some(format!("http://{a2}")));
        assert_eq!(router.provider_names(), vec!["primary", "secondary"]);

        let pid = Uuid::new_v4();
        assert_eq!(
            router.authorize(pid, 1500, "USD").await,
            BankOutcome::Authorized {
                bank_tx_id: "bnk_sec_auth".into()
            }
        );

        // Capture routes directly to secondary via recorded payment affinity
        assert_eq!(
            router.capture(pid, None).await,
            BankOutcome::Captured {
                bank_tx_id: "bnk_sec_cap".into()
            }
        );

        h1.abort();
        h2.abort();
    }

    #[tokio::test]
    async fn router_does_not_fail_over_on_card_decline() {
        use axum::{Json, Router, routing::post};
        use serde_json::json;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let sec_hits = Arc::new(AtomicUsize::new(0));
        let sec_clone = Arc::clone(&sec_hits);

        let primary_app = Router::new().route(
            "/authorize",
            post(|| async {
                Json(json!({
                    "bank_tx_id": "bnk_dec",
                    "status": "DECLINED",
                    "failure_reason": "Insufficient funds"
                }))
            }),
        );
        let secondary_app = Router::new().route(
            "/authorize",
            post(move || {
                let c = Arc::clone(&sec_clone);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "bank_tx_id": "bnk_sec",
                        "status": "AUTHORIZED",
                        "failure_reason": null
                    }))
                }
            }),
        );

        let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a1 = l1.local_addr().unwrap();
        let h1 = tokio::spawn(async move { axum::serve(l1, primary_app).await.unwrap() });

        let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a2 = l2.local_addr().unwrap();
        let h2 = tokio::spawn(async move { axum::serve(l2, secondary_app).await.unwrap() });

        let router =
            AcquirerRouter::from_urls(format!("http://{a1}"), Some(format!("http://{a2}")));
        let outcome = router.authorize(Uuid::new_v4(), 1000, "USD").await;

        assert!(matches!(outcome, BankOutcome::Declined { .. }));
        assert_eq!(sec_hits.load(Ordering::SeqCst), 0);

        h1.abort();
        h2.abort();
    }
}
