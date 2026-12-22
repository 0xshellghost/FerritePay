use sqlx::{PgPool, postgres::PgPoolOptions};

fn derive_test_db_url() -> String {
    if let Ok(explicit) = std::env::var("TEST_DATABASE_URL") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }

    let base = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/paymentgateway".into());
    if let Some((prefix, _db)) = base.rsplit_once('/') {
        format!("{prefix}/paymentgateway_test")
    } else {
        "postgres://postgres:postgres@localhost:5432/paymentgateway_test".into()
    }
}

fn split_db_url(url: &str) -> (&str, &str) {
    let without_query = url.split('?').next().unwrap_or(url);
    let (prefix, db_name) = without_query
        .rsplit_once('/')
        .expect("TEST_DATABASE_URL must include a database name");
    assert!(
        !db_name.is_empty()
            && db_name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "Unsafe test database name: {db_name}"
    );
    (prefix, db_name)
}

pub async fn setup_test_pool(max_connections: u32) -> PgPool {
    dotenvy::dotenv().ok();
    let test_url = derive_test_db_url();
    let (prefix, db_name) = split_db_url(&test_url);
    let admin_url = format!("{prefix}/postgres");

    let admin_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&admin_url)
        .await
        .expect("Postgres must be running for ignored live-DB tests");

    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)")
            .bind(db_name)
            .fetch_one(&admin_pool)
            .await
            .unwrap();

    if !exists {
        let create_sql = format!("CREATE DATABASE \"{db_name}\"");
        if let Err(err) = sqlx::query(sqlx::AssertSqlSafe(create_sql))
            .execute(&admin_pool)
            .await
        {
            // Ignore race when another test binary creates the DB concurrently.
            let msg = err.to_string();
            if !msg.contains("already exists") && !msg.contains("duplicate key") {
                panic!("Failed to create test database {db_name}: {err}");
            }
        }
    }
    admin_pool.close().await;

    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .connect(&test_url)
        .await
        .expect("Failed to connect to isolated test database");
    sqlx::migrate!("./migrations").run(&pool).await.unwrap();

    if db_name.ends_with("_test") {
        sqlx::query(
            "TRUNCATE TABLE audit_logs, api_keys, outbox_events, merchant_webhooks, idempotency_keys, captures, refunds, ledger_entries, payouts, payments, accounts CASCADE",
        )
        .execute(&pool)
        .await
        .unwrap();
    }

    pool
}

pub async fn spawn_app(app: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}
