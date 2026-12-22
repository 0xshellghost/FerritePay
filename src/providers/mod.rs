mod circuit_breaker;

pub use circuit_breaker::{CircuitBreaker, CircuitBreakerConfig};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct MockBankClient {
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

#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum BankStatus {
    Authorized,
    Captured,
    Refunded,
    Voided,
    Declined,
}

#[derive(Debug, Deserialize)]
struct BankResponse {
    bank_tx_id: String,
    status: BankStatus,
    failure_reason: Option<String>,
    #[serde(default)]
    captured_amount: Option<i64>,
    #[serde(default)]
    refunded_amount: Option<i64>,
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

impl MockBankClient {
    pub fn new(base_url: String) -> Self {
        Self::with_circuit_breaker(base_url, CircuitBreakerConfig::from_env())
    }

    pub fn with_circuit_breaker(base_url: String, cb_config: CircuitBreakerConfig) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("Failed to build reqwest client");

        Self {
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
                Ok(data) => match data.status {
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
                },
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
}
