use axum::{
    Json, Router,
    body::Bytes,
    extract::Path,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use paymentgateway::{
    AppState, build_router,
    domain::{
        AccountBalance, CaptureRecord, LedgerEntry, OutboxEvent, OutboxStatus, Payment,
        PaymentStatus, PaymentsPage, Payout, PayoutStatus, RefundRecord,
    },
    metrics::MetricsRegistry,
    middleware::AuthConfig,
    providers::{AcquirerRouter, CircuitBreakerConfig, MockBankClient},
    rate_limit::RateLimiter,
    workers::{
        outbox::{self, OutboxConfig},
        reconciliation::{self, ReconciliationConfig},
    },
};
use serde_json::{Value, json};
use sqlx::postgres::PgPoolOptions;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use uuid::Uuid;

async fn spawn_app(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}

fn lazy_state_with_bank_secret(
    auth_config: AuthConfig,
    bank_url: String,
    bank_webhook_secret: Option<String>,
) -> AppState {
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(200))
        .connect_lazy("postgres://postgres:postgres@127.0.0.1:54321/paymentgateway")
        .unwrap();

    AppState {
        pool,
        bank_client: AcquirerRouter::from(MockBankClient::with_circuit_breaker(
            bank_url,
            CircuitBreakerConfig {
                failure_threshold: 5,
                open_duration: Duration::from_secs(10),
            },
        )),
        bank_webhook_secret,
        rate_limiter: RateLimiter::disabled(),
        auth_config,
        platform_fee_bps: 200,
        metrics: MetricsRegistry::new(),
    }
}

fn lazy_state(auth_config: AuthConfig, bank_url: String) -> AppState {
    lazy_state_with_bank_secret(auth_config, bank_url, None)
}

#[tokio::test]
async fn health_returns_ok_and_sets_request_id() {
    let (base_url, handle) = spawn_app(build_router(lazy_state(
        AuthConfig::default(),
        "http://127.0.0.1:4000".into(),
    )))
    .await;

    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{base_url}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let req_id = resp
        .headers()
        .get("x-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(Uuid::parse_str(&req_id).is_ok());

    let echoed = client
        .get(format!("{base_url}/health"))
        .header("X-Request-Id", "trace-custom-123")
        .send()
        .await
        .unwrap();
    assert_eq!(
        echoed.headers().get("x-request-id").unwrap(),
        "trace-custom-123"
    );

    handle.abort();
}

#[tokio::test]
async fn ready_returns_503_when_dependencies_are_down() {
    let (base_url, handle) = spawn_app(build_router(lazy_state(
        AuthConfig::default(),
        "http://127.0.0.1:4000".into(),
    )))
    .await;

    let resp = reqwest::Client::new()
        .get(format!("{base_url}/ready"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "not_ready");

    handle.abort();
}

#[tokio::test]
async fn auth_middleware_enforces_401_and_403_before_database() {
    let m1 = Uuid::new_v4();
    let m2 = Uuid::new_v4();
    let auth = AuthConfig::parse(&format!("sk_m1:{m1}"));
    let (base_url, handle) = spawn_app(build_router(lazy_state(
        auth,
        "http://127.0.0.1:4000".into(),
    )))
    .await;

    let client = reqwest::Client::new();

    // Missing token -> 401 with X-Request-Id preserved
    let missing = client
        .post(format!("{base_url}/v1/payments"))
        .json(&json!({ "merchant_id": m1, "amount": 1000, "currency": "USD" }))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    assert!(missing.headers().get("x-request-id").is_some());

    // Invalid token -> 401
    let bad = client
        .post(format!("{base_url}/v1/payments"))
        .header("Authorization", "Bearer wrong_key")
        .json(&json!({ "merchant_id": m1, "amount": 1000, "currency": "USD" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);

    // Valid token scoped to m1, but requesting m2 -> 403 Forbidden before touching DB
    let forbidden = client
        .post(format!("{base_url}/v1/payments"))
        .header("Authorization", "Bearer sk_m1")
        .header("Idempotency-Key", "key-1")
        .json(&json!({ "merchant_id": m2, "amount": 1000, "currency": "USD" }))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    // Valid token via X-Api-Key missing Idempotency-Key -> 400 Bad Request
    let missing_idem = client
        .post(format!("{base_url}/v1/payments"))
        .header("X-Api-Key", "sk_m1")
        .json(&json!({ "merchant_id": m1, "amount": 1000, "currency": "USD" }))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_idem.status(), StatusCode::BAD_REQUEST);

    handle.abort();
}

#[tokio::test]
async fn capture_and_refund_reject_invalid_json_or_non_positive_amount() {
    let (base_url, handle) = spawn_app(build_router(lazy_state(
        AuthConfig::default(),
        "http://127.0.0.1:4000".into(),
    )))
    .await;

    let client = reqwest::Client::new();
    let payment_id = Uuid::new_v4();

    for action in ["capture", "refund"] {
        let bad_json = client
            .post(format!("{base_url}/v1/payments/{payment_id}/{action}"))
            .body("{not-json")
            .send()
            .await
            .unwrap();
        assert_eq!(bad_json.status(), StatusCode::BAD_REQUEST);

        let zero_amt = client
            .post(format!("{base_url}/v1/payments/{payment_id}/{action}"))
            .json(&json!({ "amount": 0 }))
            .send()
            .await
            .unwrap();
        assert_eq!(zero_amt.status(), StatusCode::BAD_REQUEST);
    }

    handle.abort();
}

#[tokio::test]
async fn payout_requires_idempotency_key_and_valid_payload() {
    let m1 = Uuid::new_v4();
    let m2 = Uuid::new_v4();
    let auth = AuthConfig::parse(&format!("sk_m1:{m1}"));
    let (base_url, handle) = spawn_app(build_router(lazy_state(
        auth,
        "http://127.0.0.1:4000".into(),
    )))
    .await;

    let client = reqwest::Client::new();

    let missing_key = client
        .post(format!("{base_url}/v1/merchants/{m1}/payouts"))
        .header("Authorization", "Bearer sk_m1")
        .json(&json!({ "amount": 1000, "currency": "USD", "destination": "acct_123" }))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_key.status(), StatusCode::BAD_REQUEST);

    let bad_amount = client
        .post(format!("{base_url}/v1/merchants/{m1}/payouts"))
        .header("Authorization", "Bearer sk_m1")
        .header("Idempotency-Key", "pay-1")
        .json(&json!({ "amount": 0, "currency": "USD", "destination": "acct_123" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_amount.status(), StatusCode::BAD_REQUEST);

    let forbidden = client
        .post(format!("{base_url}/v1/merchants/{m2}/payouts"))
        .header("Authorization", "Bearer sk_m1")
        .header("Idempotency-Key", "pay-2")
        .json(&json!({ "amount": 1000, "currency": "USD", "destination": "acct_123" }))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

    handle.abort();
}

#[tokio::test]
async fn bank_webhook_rejects_missing_or_invalid_signature() {
    let (base_url, handle) = spawn_app(build_router(lazy_state_with_bank_secret(
        AuthConfig::default(),
        "http://127.0.0.1:4000".into(),
        Some("whsec_bank_secret".into()),
    )))
    .await;

    let client = reqwest::Client::new();
    let payload = json!({
        "payment_id": Uuid::new_v4(),
        "bank_tx_id": "bnk_123",
        "status": "CAPTURED",
        "failure_reason": null
    });

    let missing_sig = client
        .post(format!("{base_url}/v1/webhooks/bank"))
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(missing_sig.status(), StatusCode::UNAUTHORIZED);

    let bad_sig = client
        .post(format!("{base_url}/v1/webhooks/bank"))
        .header("X-Bank-Signature", "sha256=deadbeef")
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(bad_sig.status(), StatusCode::UNAUTHORIZED);

    // Valid signature passes HMAC verification and proceeds to DB validation/lookup (500 when DB down)
    let raw_body = serde_json::to_vec(&payload).unwrap();
    let valid_sig = format!(
        "sha256={}",
        outbox::hmac_sha256_hex(b"whsec_bank_secret", &raw_body)
    );
    let authed_bank_call = client
        .post(format!("{base_url}/v1/webhooks/bank"))
        .header("X-Bank-Signature", valid_sig)
        .header("Content-Type", "application/json")
        .body(raw_body)
        .send()
        .await
        .unwrap();
    assert_ne!(authed_bank_call.status(), StatusCode::UNAUTHORIZED);

    handle.abort();
}

#[tokio::test]
async fn api_key_and_audit_endpoints_enforce_rbac_and_validation() {
    let m1 = Uuid::new_v4();
    let m2 = Uuid::new_v4();
    let auth = AuthConfig::parse(&format!("sk_admin, sk_m1:{m1}"));
    let (base_url, handle) = spawn_app(build_router(lazy_state(
        auth,
        "http://127.0.0.1:4000".into(),
    )))
    .await;

    let client = reqwest::Client::new();

    // Scoped key cannot create an admin wildcard key -> 403 Forbidden
    let esc_wildcard = client
        .post(format!("{base_url}/v1/api-keys"))
        .header("Authorization", "Bearer sk_m1")
        .json(&json!({ "name": "escalate", "merchant_id": null }))
        .send()
        .await
        .unwrap();
    assert_eq!(esc_wildcard.status(), StatusCode::FORBIDDEN);

    // Scoped key cannot create another merchant's key -> 403 Forbidden
    let esc_other = client
        .post(format!("{base_url}/v1/api-keys"))
        .header("Authorization", "Bearer sk_m1")
        .json(&json!({ "name": "other", "merchant_id": m2 }))
        .send()
        .await
        .unwrap();
    assert_eq!(esc_other.status(), StatusCode::FORBIDDEN);

    // Scoped key cannot view audit logs -> 403 Forbidden
    let audit_denied = client
        .get(format!("{base_url}/v1/audit-logs"))
        .header("Authorization", "Bearer sk_m1")
        .send()
        .await
        .unwrap();
    assert_eq!(audit_denied.status(), StatusCode::FORBIDDEN);

    // Empty API key name rejected -> 400 Bad Request
    let empty_name = client
        .post(format!("{base_url}/v1/api-keys"))
        .header("Authorization", "Bearer sk_admin")
        .json(&json!({ "name": "   ", "merchant_id": m1 }))
        .send()
        .await
        .unwrap();
    assert_eq!(empty_name.status(), StatusCode::BAD_REQUEST);

    handle.abort();
}

#[tokio::test]
async fn payments_cursor_and_outbox_operator_rbac_and_validation() {
    let m1 = Uuid::new_v4();
    let m2 = Uuid::new_v4();
    let auth = AuthConfig::parse(&format!("sk_admin, sk_m1:{m1}"));
    let (base_url, handle) = spawn_app(build_router(lazy_state(
        auth,
        "http://127.0.0.1:4000".into(),
    )))
    .await;

    let client = reqwest::Client::new();

    // Scoped key cannot filter payments for another merchant -> 403 Forbidden
    let other_merchant = client
        .get(format!("{base_url}/v1/payments?merchant_id={m2}"))
        .header("Authorization", "Bearer sk_m1")
        .send()
        .await
        .unwrap();
    assert_eq!(other_merchant.status(), StatusCode::FORBIDDEN);

    // Malformed cursor -> 400 Bad Request before hitting DB
    let bad_cursor = client
        .get(format!("{base_url}/v1/payments?cursor=bad_cursor"))
        .header("Authorization", "Bearer sk_admin")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_cursor.status(), StatusCode::BAD_REQUEST);

    // Scoped key cannot inspect or replay dead-letter outbox -> 403 Forbidden
    let outbox_denied = client
        .get(format!("{base_url}/v1/outbox?status=DEAD_LETTER"))
        .header("Authorization", "Bearer sk_m1")
        .send()
        .await
        .unwrap();
    assert_eq!(outbox_denied.status(), StatusCode::FORBIDDEN);

    let replay_denied = client
        .post(format!("{base_url}/v1/outbox/{}/replay", Uuid::new_v4()))
        .header("Authorization", "Bearer sk_m1")
        .send()
        .await
        .unwrap();
    assert_eq!(replay_denied.status(), StatusCode::FORBIDDEN);

    handle.abort();
}

#[tokio::test]
async fn metrics_endpoint_exposes_prometheus_counters_and_histograms() {
    let (base_url, handle) = spawn_app(build_router(lazy_state(
        AuthConfig::default(),
        "http://127.0.0.1:4000".into(),
    )))
    .await;

    let client = reqwest::Client::new();
    let health = client
        .get(format!("{base_url}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), StatusCode::OK);

    let ready = client
        .get(format!("{base_url}/ready"))
        .send()
        .await
        .unwrap();
    assert_eq!(ready.status(), StatusCode::SERVICE_UNAVAILABLE);

    let metrics = client
        .get(format!("{base_url}/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(metrics.status(), StatusCode::OK);
    let content_type = metrics
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert!(content_type.contains("text/plain; version=0.0.4"));

    let body = metrics.text().await.unwrap();
    assert!(body.contains("paymentgateway_http_requests_total{status=\"2xx\"} 1"));
    assert!(body.contains("paymentgateway_http_requests_total{status=\"5xx\"} 1"));
    assert!(body.contains("paymentgateway_http_request_duration_ms_count 2"));

    handle.abort();
}

async fn setup_live_pool() -> sqlx::PgPool {
    dotenvy::dotenv().ok();
    let db_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/paymentgateway".into());
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&db_url)
        .await
        .expect("Postgres must be running for ignored e2e tests");
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();
    pool
}

#[tokio::test]
#[ignore = "requires running PostgreSQL (docker compose up -d)"]
async fn e2e_authorize_capture_ledger_and_refund_lifecycle() {
    let pool = setup_live_pool().await;

    let bank_app = Router::new()
        .route(
            "/authorize",
            post(|Json(req): Json<Value>| async move {
                Json(json!({
                    "payment_id": req["payment_id"],
                    "bank_tx_id": format!("bnk_{}", Uuid::new_v4().simple()),
                    "status": "AUTHORIZED",
                    "failure_reason": null
                }))
            }),
        )
        .route(
            "/capture",
            post(|Json(req): Json<Value>| async move {
                Json(json!({
                    "payment_id": req["payment_id"],
                    "bank_tx_id": "bnk_cap",
                    "status": "CAPTURED",
                    "failure_reason": null
                }))
            }),
        )
        .route(
            "/refund",
            post(|Json(req): Json<Value>| async move {
                Json(json!({
                    "payment_id": req["payment_id"],
                    "bank_tx_id": "bnk_ref",
                    "status": "REFUNDED",
                    "failure_reason": null
                }))
            }),
        )
        .route(
            "/void",
            post(|Json(req): Json<Value>| async move {
                Json(json!({
                    "payment_id": req["payment_id"],
                    "bank_tx_id": "bnk_void",
                    "status": "VOIDED",
                    "failure_reason": null
                }))
            }),
        );
    let (bank_url, bank_handle) = spawn_app(bank_app).await;

    let state = AppState {
        pool: pool.clone(),
        bank_client: AcquirerRouter::from(MockBankClient::new(bank_url)),
        bank_webhook_secret: None,
        rate_limiter: RateLimiter::disabled(),
        auth_config: AuthConfig::default(),
        platform_fee_bps: 200,
        metrics: MetricsRegistry::new(),
    };
    let (gw_url, gw_handle) = spawn_app(build_router(state)).await;

    let client = reqwest::Client::new();
    let merchant_id = Uuid::new_v4();
    let idem_key = format!("e2e-{}", Uuid::new_v4());

    // 1. Authorize
    let created = client
        .post(format!("{gw_url}/v1/payments"))
        .header("Idempotency-Key", &idem_key)
        .json(&json!({ "merchant_id": merchant_id, "amount": 10_000, "currency": "usd" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    let payment: Payment = created.json().await.unwrap();
    assert_eq!(payment.status, PaymentStatus::Authorized);
    assert_eq!(payment.currency, "USD");

    // 2. Idempotent replay
    let replay = client
        .post(format!("{gw_url}/v1/payments"))
        .header("Idempotency-Key", &idem_key)
        .json(&json!({ "merchant_id": merchant_id, "amount": 10_000, "currency": "USD" }))
        .send()
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::CREATED);
    let replayed: Payment = replay.json().await.unwrap();
    assert_eq!(replayed.id, payment.id);

    // 3. Payload mismatch -> 422
    let mismatch = client
        .post(format!("{gw_url}/v1/payments"))
        .header("Idempotency-Key", &idem_key)
        .json(&json!({ "merchant_id": merchant_id, "amount": 9_999, "currency": "USD" }))
        .send()
        .await
        .unwrap();
    assert_eq!(mismatch.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 4. Capture -> CAPTURED + double-entry ledger (10_000 debit = 9_800 + 200 credit)
    let captured_resp = client
        .post(format!("{gw_url}/v1/payments/{}/capture", payment.id))
        .send()
        .await
        .unwrap();
    assert_eq!(captured_resp.status(), StatusCode::OK);
    let captured: Payment = captured_resp.json().await.unwrap();
    assert_eq!(captured.status, PaymentStatus::Captured);

    let ledger: Vec<LedgerEntry> = client
        .get(format!("{gw_url}/v1/payments/{}/ledger", payment.id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ledger.len(), 3);

    let balances: Vec<AccountBalance> = client
        .get(format!("{gw_url}/v1/merchants/{merchant_id}/balances"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(balances.len(), 1);
    assert_eq!(balances[0].balance, 9_800);

    // 5. Refund -> REFUNDED + net balance returns to 0
    let refunded_resp = client
        .post(format!("{gw_url}/v1/payments/{}/refund", payment.id))
        .send()
        .await
        .unwrap();
    assert_eq!(refunded_resp.status(), StatusCode::OK);

    let after_refund: Vec<AccountBalance> = client
        .get(format!("{gw_url}/v1/merchants/{merchant_id}/balances"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_refund[0].balance, 0);

    // 6. Partial capture + two partial refunds clear remaining balance with zero fee drift
    let partial_pay: Payment = client
        .post(format!("{gw_url}/v1/payments"))
        .header("Idempotency-Key", format!("partial-{}", Uuid::new_v4()))
        .json(&json!({ "merchant_id": merchant_id, "amount": 10_000, "currency": "USD" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let cap1: Payment = client
        .post(format!("{gw_url}/v1/payments/{}/capture", partial_pay.id))
        .header("Idempotency-Key", "cap-1")
        .json(&json!({ "amount": 6_000 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(cap1.captured_amount, 6_000);
    assert_eq!(cap1.status, PaymentStatus::Captured);

    let captures: Vec<CaptureRecord> = client
        .get(format!("{gw_url}/v1/payments/{}/captures", partial_pay.id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(captures.len(), 1);

    let ref1: Payment = client
        .post(format!("{gw_url}/v1/payments/{}/refund", partial_pay.id))
        .header("Idempotency-Key", "ref-1")
        .json(&json!({ "amount": 2_000 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ref1.refunded_amount, 2_000);
    assert_eq!(ref1.status, PaymentStatus::Captured);

    let ref2: Payment = client
        .post(format!("{gw_url}/v1/payments/{}/refund", partial_pay.id))
        .header("Idempotency-Key", "ref-2")
        .json(&json!({ "amount": 4_000 }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ref2.refunded_amount, 6_000);
    assert_eq!(ref2.status, PaymentStatus::Refunded);

    let refunds: Vec<RefundRecord> = client
        .get(format!("{gw_url}/v1/payments/{}/refunds", partial_pay.id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(refunds.len(), 2);

    let after_partial_refund: Vec<AccountBalance> = client
        .get(format!("{gw_url}/v1/merchants/{merchant_id}/balances"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after_partial_refund[0].balance, 0);

    // 7. Void an authorized payment before capture
    let to_void: Payment = client
        .post(format!("{gw_url}/v1/payments"))
        .header("Idempotency-Key", format!("void-{}", Uuid::new_v4()))
        .json(&json!({ "merchant_id": merchant_id, "amount": 3_000, "currency": "USD" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let voided_resp = client
        .post(format!("{gw_url}/v1/payments/{}/void", to_void.id))
        .send()
        .await
        .unwrap();
    assert_eq!(voided_resp.status(), StatusCode::OK);
    let voided: Payment = voided_resp.json().await.unwrap();
    assert_eq!(voided.status, PaymentStatus::Voided);

    // 8. Capture proceeds into a merchant payout and prevent overdrafts
    let settled_for_payout: Payment = client
        .post(format!("{gw_url}/v1/payments"))
        .header("Idempotency-Key", format!("pay-out-{}", Uuid::new_v4()))
        .json(&json!({ "merchant_id": merchant_id, "amount": 4_000, "currency": "USD" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    let cap_for_payout = client
        .post(format!(
            "{gw_url}/v1/payments/{}/capture",
            settled_for_payout.id
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(cap_for_payout.status(), StatusCode::OK);

    let payout_resp = client
        .post(format!("{gw_url}/v1/merchants/{merchant_id}/payouts"))
        .header("Idempotency-Key", format!("wd-{}", Uuid::new_v4()))
        .json(&json!({ "amount": 3_920, "currency": "USD", "destination": "bank_acct_demo" }))
        .send()
        .await
        .unwrap();
    assert_eq!(payout_resp.status(), StatusCode::CREATED);
    let payout: Payout = payout_resp.json().await.unwrap();
    assert_eq!(payout.status, PayoutStatus::Paid);
    assert_eq!(payout.amount, 3_920);

    let listed_payouts: Vec<Payout> = client
        .get(format!("{gw_url}/v1/merchants/{merchant_id}/payouts"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed_payouts.len(), 1);

    let overdraft = client
        .post(format!("{gw_url}/v1/merchants/{merchant_id}/payouts"))
        .header("Idempotency-Key", format!("wd-over-{}", Uuid::new_v4()))
        .json(&json!({ "amount": 1, "currency": "USD", "destination": "bank_acct_demo" }))
        .send()
        .await
        .unwrap();
    assert_eq!(overdraft.status(), StatusCode::UNPROCESSABLE_ENTITY);

    gw_handle.abort();
    bank_handle.abort();
}

#[tokio::test]
#[ignore = "requires running PostgreSQL (docker compose up -d)"]
async fn e2e_reconciliation_and_outbox_delivery_and_dead_letter() {
    let pool = setup_live_pool().await;
    let received_hooks: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let hooks_clone = Arc::clone(&received_hooks);
    let fail_hits = Arc::new(AtomicUsize::new(0));
    let fail_clone = Arc::clone(&fail_hits);

    let mock_app = Router::new()
        .route(
            "/authorize",
            post(|| async { StatusCode::INTERNAL_SERVER_ERROR }),
        )
        .route(
            "/status/{payment_id}",
            get(|Path(id): Path<Uuid>| async move {
                Json(json!({
                    "payment_id": id,
                    "bank_tx_id": format!("bnk_rec_{}", id.simple()),
                    "status": "AUTHORIZED",
                    "failure_reason": null
                }))
            }),
        )
        .route(
            "/hook/ok",
            post(move |headers: HeaderMap, _body: Bytes| {
                let store = Arc::clone(&hooks_clone);
                async move {
                    let event = headers
                        .get("X-Webhook-Event")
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
                    store.lock().unwrap().push((event, sig));
                    StatusCode::OK
                }
            }),
        )
        .route(
            "/hook/fail",
            post(move || {
                let cnt = Arc::clone(&fail_clone);
                async move {
                    cnt.fetch_add(1, Ordering::SeqCst);
                    StatusCode::INTERNAL_SERVER_ERROR
                }
            }),
        );
    let (mock_url, mock_handle) = spawn_app(mock_app).await;

    let bank_client = AcquirerRouter::from(MockBankClient::new(mock_url.clone()));
    let state = AppState {
        pool: pool.clone(),
        bank_client: bank_client.clone(),
        bank_webhook_secret: Some("whsec_bank_test".into()),
        rate_limiter: RateLimiter::disabled(),
        auth_config: AuthConfig::default(),
        platform_fee_bps: 200,
        metrics: MetricsRegistry::new(),
    };
    let (gw_url, gw_handle) = spawn_app(build_router(state)).await;
    let client = reqwest::Client::new();

    // 1. Register working webhook and trigger 500 on /authorize -> 202 PENDING
    let merchant_ok = Uuid::new_v4();
    client
        .put(format!("{gw_url}/v1/merchants/{merchant_ok}/webhook"))
        .json(&json!({ "webhook_url": format!("{mock_url}/hook/ok"), "secret": "whsec_ok" }))
        .send()
        .await
        .unwrap();

    let idem_key = format!("recon-{}", Uuid::new_v4());
    let resp = client
        .post(format!("{gw_url}/v1/payments"))
        .header("Idempotency-Key", &idem_key)
        .json(&json!({ "merchant_id": merchant_ok, "amount": 5000, "currency": "USD" }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);
    let pending: Payment = resp.json().await.unwrap();
    assert_eq!(pending.status, PaymentStatus::Pending);

    // 2. Run reconciliation immediately (stale_after = 0s)
    let recon_cfg = ReconciliationConfig {
        poll_interval: Duration::from_secs(1),
        stale_after: Duration::ZERO,
        not_found_fail_after: Duration::from_secs(60),
        batch_size: 50,
        platform_fee_bps: 200,
    };
    let settled = reconciliation::reconcile_once(&pool, &bank_client, &recon_cfg)
        .await
        .unwrap();
    assert!(settled >= 1);

    // 3. Replaying POST /v1/payments refreshes cached 202 -> 201 AUTHORIZED
    let replayed = client
        .post(format!("{gw_url}/v1/payments"))
        .header("Idempotency-Key", &idem_key)
        .json(&json!({ "merchant_id": merchant_ok, "amount": 5000, "currency": "USD" }))
        .send()
        .await
        .unwrap();
    assert_eq!(replayed.status(), StatusCode::CREATED);
    let after_recon: Payment = replayed.json().await.unwrap();
    assert_eq!(after_recon.status, PaymentStatus::Authorized);

    // 4. Outbox delivers signed webhook
    let outbox_cfg = OutboxConfig {
        max_retries: 2,
        base_backoff_secs: 1,
        max_backoff_secs: 1,
        ..OutboxConfig::default()
    };
    outbox::process_once(&pool, &client, &outbox_cfg)
        .await
        .unwrap();

    let events: Vec<OutboxEvent> = client
        .get(format!("{gw_url}/v1/payments/{}/outbox", pending.id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].status, OutboxStatus::Delivered);
    assert!(
        received_hooks
            .lock()
            .unwrap()
            .iter()
            .any(|(ev, sig)| ev == "payment.authorized" && sig.starts_with("sha256="))
    );

    // 5. Failing webhook retries and enters DEAD_LETTER
    let merchant_fail = Uuid::new_v4();
    client
        .put(format!("{gw_url}/v1/merchants/{merchant_fail}/webhook"))
        .json(&json!({ "webhook_url": format!("{mock_url}/hook/fail"), "secret": "whsec_fail" }))
        .send()
        .await
        .unwrap();

    let fail_pay: Payment = client
        .post(format!("{gw_url}/v1/payments"))
        .header("Idempotency-Key", format!("dl-{}", Uuid::new_v4()))
        .json(&json!({ "merchant_id": merchant_fail, "amount": 2500, "currency": "USD" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    reconciliation::reconcile_once(&pool, &bank_client, &recon_cfg)
        .await
        .unwrap();
    outbox::process_once(&pool, &client, &outbox_cfg)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    outbox::process_once(&pool, &client, &outbox_cfg)
        .await
        .unwrap();

    let dead_events: Vec<OutboxEvent> = client
        .get(format!("{gw_url}/v1/payments/{}/outbox", fail_pay.id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dead_events.len(), 1);
    assert_eq!(dead_events[0].status, OutboxStatus::DeadLetter);
    assert_eq!(dead_events[0].retry_count, 2);
    assert!(
        dead_events[0]
            .last_error
            .as_deref()
            .unwrap()
            .contains("500")
    );
    assert!(fail_hits.load(Ordering::SeqCst) >= 2);

    // 6. Operator can inspect and replay dead-letter events and cursor-paginate payments
    let dl_list: Vec<OutboxEvent> = client
        .get(format!("{gw_url}/v1/outbox?status=DEAD_LETTER&limit=50"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(dl_list.iter().any(|e| e.id == dead_events[0].id));

    let replayed_ev: OutboxEvent = client
        .post(format!("{gw_url}/v1/outbox/{}/replay", dead_events[0].id))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(replayed_ev.status, OutboxStatus::Pending);
    assert_eq!(replayed_ev.retry_count, 0);

    let page1: PaymentsPage = client
        .get(format!("{gw_url}/v1/payments?limit=1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page1.items.len(), 1);
    let next_cursor = page1.next_cursor.expect("expected next_cursor for page 1");
    let page2: PaymentsPage = client
        .get(format!("{gw_url}/v1/payments?limit=1&cursor={next_cursor}"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page2.items.len(), 1);
    assert_ne!(page1.items[0].id, page2.items[0].id);

    gw_handle.abort();
    mock_handle.abort();
}
