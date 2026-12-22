use ferritepay::{
    AppState, build_router, db,
    metrics::MetricsRegistry,
    middleware::AuthConfig,
    providers::AcquirerRouter,
    rate_limit::{RateLimitConfig, RateLimiter},
    workers,
};
use sqlx::postgres::PgPoolOptions;
use std::env;
use std::io::IsTerminal;
use tokio::sync::watch;

struct BannerInfo<'a> {
    port: &'a str,
    redis_ok: bool,
    auth_mode: &'a str,
    providers: &'a [String],
    platform_fee_bps: i64,
    bank_webhook_enabled: bool,
}

fn color_enabled() -> bool {
    std::io::stdout().is_terminal() && env::var_os("NO_COLOR").is_none()
}

fn paint(code: &str, text: &str, use_color: bool) -> String {
    if use_color {
        format!("\x1b[{code}m{text}\x1b[0m")
    } else {
        text.to_string()
    }
}

fn print_startup_banner(info: &BannerInfo<'_>) {
    let c = color_enabled();
    let rust = "38;5;208;1";
    let copper = "38;5;166";
    let border = "38;5;240";
    let dim = "38;5;246";
    let ok = "38;5;42;1";
    let warn = "38;5;214;1";
    let val = "38;5;252";
    let cyan = "38;5;81";

    let logo = [
        "  ███████╗███████╗██████╗ ██████╗ ██╗████████╗███████╗██████╗  █████╗ ██╗   ██╗",
        "  ██╔════╝██╔════╝██╔══██╗██╔══██╗██║╚══██╔══╝██╔════╝██╔══██╗██╔══██╗╚██╗ ██╔╝",
        "  █████╗  █████╗  ██████╔╝██████╔╝██║   ██║   █████╗  ██████╔╝███████║ ╚████╔╝ ",
        "  ██╔══╝  ██╔══╝  ██╔══██╗██╔══██╗██║   ██║   ██╔══╝  ██╔═══╝ ██╔══██║  ╚██╔╝  ",
        "  ██║     ███████╗██║  ██║██║  ██║██║   ██║   ███████╗██║     ██║  ██║   ██║   ",
        "  ╚═╝     ╚══════╝╚═╝  ╚═╝╚═╝  ╚═╝╚═╝   ╚═╝   ╚══════╝╚═╝     ╚═╝  ╚═╝   ╚═╝   ",
    ];

    println!();
    for (idx, line) in logo.iter().enumerate() {
        let tone = if idx < 3 { rust } else { copper };
        println!("{}", paint(tone, line, c));
    }

    let width = 76;
    let bar = "─".repeat(width);
    println!(
        "  {}{}{}",
        paint(border, "╭", c),
        paint(border, &bar, c),
        paint(border, "╮", c)
    );

    let row = |label: &str, value_plain: &str, value_styled: String| {
        let left_pad = format!("  {:<12}", label);
        let used = 14 + value_plain.chars().count();
        let right_pad = " ".repeat(width.saturating_sub(used));
        println!(
            "  {}{}{}{}{}",
            paint(border, "│", c),
            paint(dim, &left_pad, c),
            value_styled,
            right_pad,
            paint(border, "│", c)
        );
    };

    let version = format!(
        "v{}  ·  Rust / Axum / Tokio / PostgreSQL",
        env!("CARGO_PKG_VERSION")
    );
    row("Engine", &version, paint(val, &version, c));

    let listen = format!(
        "http://localhost:{}  (ready: /ready · metrics: /metrics)",
        info.port
    );
    row("Listen", &listen, paint(cyan, &listen, c));

    let pg_text = "● connected (migrations applied)";
    row("PostgreSQL", pg_text, paint(ok, pg_text, c));

    let (redis_text, redis_code) = if info.redis_ok {
        ("● connected (sliding-window rate limiter)", ok)
    } else {
        ("▲ unavailable (fail-open rate limiter)", warn)
    };
    row("Redis", redis_text, paint(redis_code, redis_text, c));

    let auth_code = if info.auth_mode.starts_with("open") {
        warn
    } else {
        ok
    };
    row("Auth", info.auth_mode, paint(auth_code, info.auth_mode, c));

    let providers = info.providers.join(", ");
    let acq_text = format!(
        "{providers}  ·  webhook hmac: {}",
        if info.bank_webhook_enabled {
            "on"
        } else {
            "off"
        }
    );
    row("Acquirers", &acq_text, paint(val, &acq_text, c));

    let fee_text = format!(
        "{} bps ({:.2}%)  ·  workers: reconciliation, outbox, retention",
        info.platform_fee_bps,
        info.platform_fee_bps as f64 / 100.0
    );
    row("Settlement", &fee_text, paint(val, &fee_text, c));

    println!(
        "  {}{}{}",
        paint(border, "╰", c),
        paint(border, &bar, c),
        paint(border, "╯", c)
    );
    println!(
        "  {}  {}\n",
        paint(dim, "Tip:", c),
        paint(
            val,
            "Run `cargo run --bin ferritepay-tui` for the live dashboard.",
            c
        )
    );
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt::init();

    let db_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://localhost:6379".to_string());
    let mock_bank_url =
        env::var("MOCK_BANK_URL").unwrap_or_else(|_| "http://localhost:4000".to_string());
    let secondary_bank_url = env::var("SECONDARY_BANK_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let bank_webhook_secret = env::var("BANK_WEBHOOK_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let platform_fee_bps = env::var("PLATFORM_FEE_BPS")
        .ok()
        .and_then(|v| v.trim().parse::<i64>().ok())
        .map(|bps| bps.clamp(0, 5_000))
        .unwrap_or(200);

    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&db_url)
        .await
        .expect("Failed to connect to PostgreSQL");

    tracing::info!("Connected to PostgreSQL");

    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .expect("Failed to run database migrations");

    let rate_limiter = RateLimiter::from_url(Some(&redis_url), RateLimitConfig::from_env())
        .expect("Invalid REDIS_URL");
    let redis_ok = rate_limiter.ping().await.is_ok();

    let auth_config = AuthConfig::from_env().with_db_auth(true);
    let has_db_keys = db::auth::has_active_keys(&pool).await.unwrap_or(false);
    let auth_mode = if auth_config.is_enabled() && has_db_keys {
        "static + DB-backed API keys"
    } else if auth_config.is_enabled() {
        "static API keys enabled"
    } else if has_db_keys {
        "DB-backed hashed API keys enabled"
    } else {
        tracing::warn!(
            "No API_KEYS configured and no active DB keys found; running in open dev auth mode"
        );
        "open dev mode (no API keys configured)"
    };

    let bank_client = AcquirerRouter::from_urls(mock_bank_url, secondary_bank_url);
    let provider_names: Vec<String> = bank_client
        .provider_names()
        .into_iter()
        .map(str::to_string)
        .collect();
    tracing::info!(
        "Acquirer router configured with providers: {:?}",
        provider_names
    );
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let reconciliation_handle = tokio::spawn(workers::reconciliation::run(
        pool.clone(),
        bank_client.clone(),
        workers::reconciliation::ReconciliationConfig::from_env(platform_fee_bps),
        shutdown_rx.clone(),
    ));

    let outbox_handle = tokio::spawn(workers::outbox::run(
        pool.clone(),
        workers::outbox::OutboxConfig::from_env(),
        shutdown_rx.clone(),
    ));

    let retention_handle = tokio::spawn(workers::retention::run(
        pool.clone(),
        workers::retention::RetentionConfig::from_env(),
        shutdown_rx,
    ));

    let bank_webhook_enabled = bank_webhook_secret.is_some();
    let state = AppState {
        pool,
        bank_client,
        bank_webhook_secret,
        rate_limiter,
        auth_config,
        platform_fee_bps,
        metrics: MetricsRegistry::new(),
    };

    let app = build_router(state);

    let port = env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let addr = format!("0.0.0.0:{}", port);
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();

    print_startup_banner(&BannerInfo {
        port: &port,
        redis_ok,
        auth_mode,
        providers: &provider_names,
        platform_fee_bps,
        bank_webhook_enabled,
    });
    tracing::info!("FerritePay listening on http://{}", addr);

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            tokio::signal::ctrl_c()
                .await
                .expect("Failed to install Ctrl+C handler");
            tracing::info!("Shutting down gracefully...");
        })
        .await
        .unwrap();

    let _ = shutdown_tx.send(true);
    if let Err(e) = reconciliation_handle.await {
        tracing::error!("Reconciliation worker failed on shutdown: {e:?}");
    }
    if let Err(e) = outbox_handle.await {
        tracing::error!("Outbox worker failed on shutdown: {e:?}");
    }
    if let Err(e) = retention_handle.await {
        tracing::error!("Retention worker failed on shutdown: {e:?}");
    }
}
