use axum::{Json, Router, http::StatusCode, routing::post};
use paymentgateway::{
    AppState, build_router,
    domain::Payment,
    metrics::MetricsRegistry,
    middleware::AuthConfig,
    providers::{AcquirerRouter, BankOutcome, CircuitBreakerConfig, MockBankClient},
    rate_limit::RateLimiter,
};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinSet;
use uuid::Uuid;

async fn spawn_app(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn concurrent_router_failover_and_metrics_stay_consistent() {
    let primary_app = Router::new().route(
        "/authorize",
        post(|| async { StatusCode::SERVICE_UNAVAILABLE }),
    );
    let sec_auth_hits = Arc::new(AtomicUsize::new(0));
    let sec_cap_hits = Arc::new(AtomicUsize::new(0));
    let auth_clone = Arc::clone(&sec_auth_hits);
    let cap_clone = Arc::clone(&sec_cap_hits);

    let secondary_app = Router::new()
        .route(
            "/authorize",
            post(move || {
                let c = Arc::clone(&auth_clone);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "bank_tx_id": "bnk_sec_burst",
                        "status": "AUTHORIZED",
                        "failure_reason": null
                    }))
                }
            }),
        )
        .route(
            "/capture",
            post(move || {
                let c = Arc::clone(&cap_clone);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "bank_tx_id": "bnk_sec_cap",
                        "status": "CAPTURED",
                        "failure_reason": null
                    }))
                }
            }),
        );

    let (p_url, p_handle) = spawn_app(primary_app).await;
    let (s_url, s_handle) = spawn_app(secondary_app).await;

    let router = AcquirerRouter::with_providers(vec![
        Arc::new(MockBankClient::named_with_circuit_breaker(
            "primary",
            p_url.clone(),
            CircuitBreakerConfig {
                failure_threshold: 3,
                open_duration: Duration::from_secs(30),
            },
        )),
        Arc::new(MockBankClient::named_with_circuit_breaker(
            "secondary",
            s_url,
            CircuitBreakerConfig {
                failure_threshold: 10,
                open_duration: Duration::from_secs(30),
            },
        )),
    ]);

    // Concurrently hammer AcquirerRouter failover + affinity across 32 tasks
    let mut set = JoinSet::new();
    for _ in 0..32 {
        let r = router.clone();
        set.spawn(async move {
            let pid = Uuid::new_v4();
            let auth = r.authorize(pid, 1_500, "USD").await;
            assert!(matches!(auth, BankOutcome::Authorized { .. }));
            let cap = r.capture(pid, Some(1_000)).await;
            assert!(matches!(cap, BankOutcome::Captured { .. }));
        });
    }
    while let Some(res) = set.join_next().await {
        res.unwrap();
    }
    assert_eq!(sec_auth_hits.load(Ordering::SeqCst), 32);
    assert_eq!(sec_cap_hits.load(Ordering::SeqCst), 32);

    // Concurrently hit Axum router endpoints and verify metrics tally matches 100%
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(200))
        .connect_lazy("postgres://postgres:postgres@127.0.0.1:54321/paymentgateway")
        .unwrap();
    let metrics = MetricsRegistry::new();
    let state = AppState {
        pool,
        bank_client: router,
        bank_webhook_secret: None,
        rate_limiter: RateLimiter::disabled(),
        auth_config: AuthConfig::default(),
        platform_fee_bps: 200,
        metrics: metrics.clone(),
    };
    let (gw_url, gw_handle) = spawn_app(build_router(state)).await;

    let client = reqwest::Client::new();
    let mut http_set = JoinSet::new();
    for i in 0..48 {
        let c = client.clone();
        let u = gw_url.clone();
        http_set.spawn(async move {
            if i % 2 == 0 {
                let r = c.get(format!("{u}/health")).send().await.unwrap();
                assert_eq!(r.status(), StatusCode::OK);
            } else {
                let r = c
                    .post(format!("{u}/v1/payments/{}/capture", Uuid::new_v4()))
                    .json(&json!({ "amount": -5 }))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(r.status(), StatusCode::BAD_REQUEST);
            }
        });
    }
    while let Some(res) = http_set.join_next().await {
        res.unwrap();
    }

    assert_eq!(metrics.total_http_requests(), 48);

    gw_handle.abort();
    p_handle.abort();
    s_handle.abort();
}

#[tokio::test]
#[ignore = "requires running PostgreSQL (docker compose up -d)"]
async fn stress_concurrent_idempotency_captures_payouts_and_ledger_invariant() {
    dotenvy::dotenv().ok();
    let db_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/paymentgateway".into());
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect(&db_url)
        .await
        .expect("Postgres must be running for ignored stress tests");
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();

    let bank_app = Router::new()
        .route(
            "/authorize",
            post(|Json(_req): Json<serde_json::Value>| async move {
                Json(json!({
                    "bank_tx_id": format!("bnk_{}", Uuid::new_v4().simple()),
                    "status": "AUTHORIZED",
                    "failure_reason": null
                }))
            }),
        )
        .route(
            "/capture",
            post(|| async move {
                Json(json!({
                    "bank_tx_id": "bnk_cap",
                    "status": "CAPTURED",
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

    // 1. 16-way concurrent idempotency collision on the same key must create only 1 payment
    let merchant_id = Uuid::new_v4();
    let collision_key = format!("storm-{}", Uuid::new_v4());
    let mut idem_set = JoinSet::new();
    for _ in 0..16 {
        let c = client.clone();
        let u = gw_url.clone();
        let k = collision_key.clone();
        idem_set.spawn(async move {
            let resp = c
                .post(format!("{u}/v1/payments"))
                .header("Idempotency-Key", &k)
                .json(&json!({ "merchant_id": merchant_id, "amount": 5_000, "currency": "USD" }))
                .send()
                .await
                .unwrap();
            let status = resp.status();
            let body: serde_json::Value = resp.json().await.unwrap();
            (status, body)
        });
    }

    let mut settled_ids = Vec::new();
    while let Some(res) = idem_set.join_next().await {
        let (status, body) = res.unwrap();
        assert!(
            matches!(status, StatusCode::CREATED | StatusCode::CONFLICT),
            "unexpected status {status}: {body}"
        );
        if status == StatusCode::CREATED {
            settled_ids.push(body["id"].as_str().unwrap().to_string());
        }
    }
    assert!(!settled_ids.is_empty());
    assert!(settled_ids.windows(2).all(|w| w[0] == w[1]));

    // 2. 10 concurrent authorizations + captures + payouts on the same merchant account
    let mut pay_set = JoinSet::new();
    for idx in 0..10 {
        let c = client.clone();
        let u = gw_url.clone();
        pay_set.spawn(async move {
            let p: Payment = c
                .post(format!("{u}/v1/payments"))
                .header("Idempotency-Key", format!("conc-{merchant_id}-{idx}"))
                .json(&json!({ "merchant_id": merchant_id, "amount": 10_000, "currency": "USD" }))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let cap = c
                .post(format!("{u}/v1/payments/{}/capture", p.id))
                .send()
                .await
                .unwrap();
            assert_eq!(cap.status(), StatusCode::OK);
        });
    }
    while let Some(res) = pay_set.join_next().await {
        res.unwrap();
    }

    // 6 concurrent payouts competing for net balance (10 * 9_800 = 98_000; 6 * 30_000 = 180_000 > 98_000)
    // Expect zero deadlocks and strictly <= 3 successful payouts
    let mut payout_set = JoinSet::new();
    for idx in 0..6 {
        let c = client.clone();
        let u = gw_url.clone();
        payout_set.spawn(async move {
            c.post(format!("{u}/v1/merchants/{merchant_id}/payouts"))
                .header("Idempotency-Key", format!("wd-{merchant_id}-{idx}"))
                .json(&json!({ "amount": 30_000, "currency": "USD", "destination": "acct_stress" }))
                .send()
                .await
                .unwrap()
                .status()
        });
    }
    let mut paid_count = 0usize;
    while let Some(res) = payout_set.join_next().await {
        let status = res.unwrap();
        assert!(
            matches!(
                status,
                StatusCode::CREATED | StatusCode::UNPROCESSABLE_ENTITY
            ),
            "unexpected payout status {status}"
        );
        if status == StatusCode::CREATED {
            paid_count += 1;
        }
    }
    assert_eq!(paid_count, 3);

    // 3. Global double-entry & materialized balance invariant check across entire DB
    let imbalance: i64 = sqlx::query_scalar(
        "SELECT COALESCE(SUM(CASE WHEN direction = 'DEBIT' THEN amount ELSE -amount END), 0)::BIGINT FROM ledger_entries",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(imbalance, 0, "global ledger debits != credits");

    let mismatches: i64 = sqlx::query_scalar(
        r#"
        SELECT COUNT(*)
        FROM accounts a
        LEFT JOIN (
            SELECT account_id,
                   COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE -amount END), 0)::BIGINT AS computed
            FROM ledger_entries
            GROUP BY account_id
        ) l ON l.account_id = a.id
        WHERE a.balance <> COALESCE(l.computed, 0)
        "#,
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(mismatches, 0, "materialized account balance drift detected");

    gw_handle.abort();
    bank_handle.abort();
}
