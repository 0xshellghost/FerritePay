use axum::{Json, Router, routing::post};
use paymentgateway::{
    AppState, build_router,
    domain::Payment,
    metrics::MetricsRegistry,
    middleware::AuthConfig,
    providers::{AcquirerRouter, MockBankClient},
    rate_limit::RateLimiter,
};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::task::JoinSet;
use uuid::Uuid;

struct BenchStats {
    name: &'static str,
    total: usize,
    ok: usize,
    errors: usize,
    elapsed: Duration,
    latencies_us: Vec<u64>,
}

impl BenchStats {
    fn print(&mut self) {
        self.latencies_us.sort_unstable();
        let rps = self.total as f64 / self.elapsed.as_secs_f64().max(1e-9);
        let pct = |p: f64| -> f64 {
            if self.latencies_us.is_empty() {
                return 0.0;
            }
            let idx = ((self.latencies_us.len() as f64 * p).ceil() as usize)
                .saturating_sub(1)
                .min(self.latencies_us.len() - 1);
            self.latencies_us[idx] as f64 / 1000.0
        };
        let min_ms = self.latencies_us.first().copied().unwrap_or(0) as f64 / 1000.0;
        let max_ms = self.latencies_us.last().copied().unwrap_or(0) as f64 / 1000.0;

        println!(
            "| {:<24} | {:>5} | {:>5} | {:>5} | {:>9.1} | {:>7.2} | {:>7.2} | {:>7.2} | {:>7.2} | {:>7.2} |",
            self.name,
            self.total,
            self.ok,
            self.errors,
            rps,
            min_ms,
            pct(0.50),
            pct(0.95),
            pct(0.99),
            max_ms
        );
    }
}

async fn run_scenario<F, Fut>(
    name: &'static str,
    total_requests: usize,
    concurrency: usize,
    op: F,
) -> BenchStats
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = bool> + Send + 'static,
{
    let counter = Arc::new(AtomicUsize::new(0));
    let op = Arc::new(op);
    let mut set = JoinSet::new();
    let start = Instant::now();

    for _ in 0..concurrency.max(1) {
        let ctr = Arc::clone(&counter);
        let f = Arc::clone(&op);
        set.spawn(async move {
            let mut local_ok = 0usize;
            let mut local_err = 0usize;
            let mut lats = Vec::new();
            loop {
                let idx = ctr.fetch_add(1, Ordering::Relaxed);
                if idx >= total_requests {
                    break;
                }
                let t0 = Instant::now();
                let ok = f(idx).await;
                lats.push(t0.elapsed().as_micros() as u64);
                if ok {
                    local_ok += 1;
                } else {
                    local_err += 1;
                }
            }
            (local_ok, local_err, lats)
        });
    }

    let mut ok = 0usize;
    let mut errors = 0usize;
    let mut latencies_us = Vec::with_capacity(total_requests);
    while let Some(res) = set.join_next().await {
        let (o, e, l) = res.unwrap();
        ok += o;
        errors += e;
        latencies_us.extend(l);
    }

    BenchStats {
        name,
        total: total_requests,
        ok,
        errors,
        elapsed: start.elapsed(),
        latencies_us,
    }
}

async fn spawn_app(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    let concurrency: usize = env::var("BENCH_CONCURRENCY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20);
    let total: usize = env::var("BENCH_REQUESTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(400);

    let (base_url, handles): (String, Vec<tokio::task::JoinHandle<()>>) =
        if let Ok(external) = env::var("BENCH_URL") {
            (external.trim_end_matches('/').to_string(), Vec::new())
        } else {
            let db_url = env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
                "postgres://postgres:postgres@localhost:5432/paymentgateway_test".into()
            });
            let pool = PgPoolOptions::new()
                .max_connections(24)
                .connect(&db_url)
                .await
                .expect("PostgreSQL (paymentgateway_test) must be running for local load_bench");
            sqlx::migrate!("./migrations").run(&pool).await.unwrap();

            let bank_app = Router::new()
                .route(
                    "/authorize",
                    post(|| async {
                        Json(json!({
                            "bank_tx_id": format!("bnk_{}", Uuid::new_v4().simple()),
                            "status": "AUTHORIZED",
                            "failure_reason": null
                        }))
                    }),
                )
                .route(
                    "/capture",
                    post(|| async {
                        Json(json!({
                            "bank_tx_id": "bnk_cap",
                            "status": "CAPTURED",
                            "failure_reason": null
                        }))
                    }),
                );
            let (bank_url, bank_handle) = spawn_app(bank_app).await;

            let state = AppState {
                pool,
                bank_client: AcquirerRouter::from(MockBankClient::new(bank_url)),
                bank_webhook_secret: None,
                rate_limiter: RateLimiter::disabled(),
                auth_config: AuthConfig::default(),
                platform_fee_bps: 200,
                metrics: MetricsRegistry::new(),
            };
            let (gw_url, gw_handle) = spawn_app(build_router(state)).await;
            (gw_url, vec![gw_handle, bank_handle])
        };

    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(concurrency.max(32))
        .build()
        .unwrap();
    let merchant_id = Uuid::new_v4();
    let run_id = Uuid::new_v4().simple().to_string();

    println!(
        "Benchmarking {base_url} (concurrency={concurrency}, requests_per_scenario={total})\n"
    );
    println!(
        "| {:<24} | {:>5} | {:>5} | {:>5} | {:>9} | {:>7} | {:>7} | {:>7} | {:>7} | {:>7} |",
        "Scenario", "Total", "OK", "Err", "RPS", "min ms", "p50 ms", "p95 ms", "p99 ms", "max ms"
    );
    println!(
        "|--------------------------|-------|-------|-------|-----------|---------|---------|---------|---------|---------|"
    );

    let c1 = client.clone();
    let u1 = base_url.clone();
    let mut s_health = run_scenario("GET /health", total, concurrency, move |_| {
        let c = c1.clone();
        let u = u1.clone();
        async move {
            c.get(format!("{u}/health"))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
        }
    })
    .await;
    s_health.print();

    let c2 = client.clone();
    let u2 = base_url.clone();
    let rid2 = run_id.clone();
    let mut s_auth = run_scenario("POST /v1/payments", total, concurrency, move |i| {
        let c = c2.clone();
        let u = u2.clone();
        let key = format!("bench-auth-{rid2}-{i}");
        async move {
            c.post(format!("{u}/v1/payments"))
                .header("Idempotency-Key", key)
                .json(&json!({ "merchant_id": merchant_id, "amount": 5_000, "currency": "USD" }))
                .send()
                .await
                .is_ok_and(|r| r.status().as_u16() == 201)
        }
    })
    .await;
    s_auth.print();

    let c3 = client.clone();
    let u3 = base_url.clone();
    let rid3 = run_id;
    let mut s_cap = run_scenario("auth + capture + ledger", total, concurrency, move |i| {
        let c = c3.clone();
        let u = u3.clone();
        let key = format!("bench-cap-{rid3}-{i}");
        async move {
            let Ok(resp) = c
                .post(format!("{u}/v1/payments"))
                .header("Idempotency-Key", key)
                .json(&json!({ "merchant_id": merchant_id, "amount": 10_000, "currency": "USD" }))
                .send()
                .await
            else {
                return false;
            };
            if resp.status().as_u16() != 201 {
                return false;
            }
            let Ok(p) = resp.json::<Payment>().await else {
                return false;
            };
            c.post(format!("{u}/v1/payments/{}/capture", p.id))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
        }
    })
    .await;
    s_cap.print();

    for h in handles {
        h.abort();
    }
}
