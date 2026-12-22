use chrono::Local;
use crossterm::{
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ferritepay::domain::{
    AuditLogRecord, OutboxEvent, OutboxStatus, Payment, PaymentStatus, PaymentsPage,
};
use ratatui::{
    Frame, Terminal,
    backend::CrosstermBackend,
    layout::{Alignment, Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{
        Bar, BarChart, BarGroup, Block, BorderType, Borders, Cell, Paragraph, Row, Sparkline,
        Table, TableState, Tabs, Wrap,
    },
};
use serde::Deserialize;
use std::{
    collections::VecDeque,
    env,
    io::{self, Stdout},
    time::{Duration, Instant},
};

const RUST_ORANGE: Color = Color::Rgb(234, 88, 12);
const COPPER: Color = Color::Rgb(251, 146, 60);
const STEEL_BORDER: Color = Color::Rgb(71, 85, 105);
const SLATE_SURFACE: Color = Color::Rgb(15, 23, 42);
const TEXT_MAIN: Color = Color::Rgb(241, 245, 249);
const TEXT_MUTED: Color = Color::Rgb(148, 163, 184);
const EMERALD: Color = Color::Rgb(16, 185, 129);
const AMBER: Color = Color::Rgb(245, 158, 11);
const CRIMSON: Color = Color::Rgb(239, 68, 68);
const SKY: Color = Color::Rgb(56, 189, 248);

const POLL_INTERVAL: Duration = Duration::from_secs(5);
const HISTORY_LEN: usize = 36;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tab {
    Overview,
    Payments,
    Outbox,
    Audit,
}

impl Tab {
    const ALL: [Tab; 4] = [Tab::Overview, Tab::Payments, Tab::Outbox, Tab::Audit];

    fn title(self) -> &'static str {
        match self {
            Tab::Overview => "1 Overview",
            Tab::Payments => "2 Payments",
            Tab::Outbox => "3 Outbox",
            Tab::Audit => "4 Audit Logs",
        }
    }

    fn index(self) -> usize {
        match self {
            Tab::Overview => 0,
            Tab::Payments => 1,
            Tab::Outbox => 2,
            Tab::Audit => 3,
        }
    }

    fn next(self) -> Self {
        Self::ALL[(self.index() + 1) % Self::ALL.len()]
    }

    fn prev(self) -> Self {
        Self::ALL[(self.index() + Self::ALL.len() - 1) % Self::ALL.len()]
    }
}

#[derive(Debug, Clone, Default)]
struct ReadyState {
    status: String,
    postgres: String,
    redis: String,
}

#[derive(Debug, Deserialize)]
struct ReadyPayload {
    status: String,
    postgres: String,
    redis: String,
}

#[derive(Debug, Clone, Default)]
struct MetricsSnapshot {
    http_2xx: u64,
    http_4xx: u64,
    http_5xx: u64,
    http_other: u64,
    rate_limited: u64,
    duration_sum_ms: u64,
    duration_count: u64,
    buckets: Vec<(f64, u64)>,
    authorized: u64,
    pending: u64,
    captured: u64,
    refunded: u64,
    voided: u64,
    payout: u64,
    bank_webhook: u64,
}

impl MetricsSnapshot {
    fn total_requests(&self) -> u64 {
        self.http_2xx + self.http_4xx + self.http_5xx + self.http_other
    }

    fn avg_latency_ms(&self) -> f64 {
        if self.duration_count == 0 {
            0.0
        } else {
            self.duration_sum_ms as f64 / self.duration_count as f64
        }
    }

    fn quantile_ms(&self, q: f64) -> Option<f64> {
        if self.buckets.is_empty() || self.duration_count == 0 {
            return None;
        }
        let target = (self.duration_count as f64 * q).ceil();
        let mut prev_bound = 0.0;
        let mut prev_count = 0.0;
        for &(bound, count) in &self.buckets {
            let count_f = count as f64;
            if count_f >= target {
                if !bound.is_finite() {
                    return Some(prev_bound);
                }
                let delta = count_f - prev_count;
                if delta <= 0.0 {
                    return Some(bound);
                }
                let fraction = (target - prev_count) / delta;
                return Some(prev_bound + fraction * (bound - prev_bound));
            }
            prev_bound = bound;
            prev_count = count_f;
        }
        Some(prev_bound)
    }

    fn total_actions(&self) -> u64 {
        self.authorized
            + self.pending
            + self.captured
            + self.refunded
            + self.voided
            + self.payout
            + self.bank_webhook
    }
}

#[derive(Debug, Clone)]
struct CliConfig {
    base_url: String,
    api_key: Option<String>,
}

struct App {
    config: CliConfig,
    client: reqwest::Client,
    tab: Tab,
    connected: bool,
    ready: ReadyState,
    ping_ms: Option<u64>,
    metrics: MetricsSnapshot,
    prev_total_requests: Option<u64>,
    prev_poll_at: Option<Instant>,
    rps_history: VecDeque<u64>,
    current_rps: u64,
    payments: Vec<Payment>,
    payments_error: Option<String>,
    payments_table: TableState,
    outbox: Vec<OutboxEvent>,
    outbox_error: Option<String>,
    outbox_table: TableState,
    audit_logs: Vec<AuditLogRecord>,
    audit_error: Option<String>,
    audit_table: TableState,
    last_refresh: String,
    status_notice: Option<(String, Color, Instant)>,
    should_quit: bool,
}

impl App {
    fn new(config: CliConfig) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .build()
            .expect("Failed to initialize HTTP client");

        let mut rps_history = VecDeque::with_capacity(HISTORY_LEN);
        rps_history.resize(HISTORY_LEN, 0);

        Self {
            config,
            client,
            tab: Tab::Overview,
            connected: false,
            ready: ReadyState {
                status: "connecting".into(),
                postgres: "?".into(),
                redis: "?".into(),
            },
            ping_ms: None,
            metrics: MetricsSnapshot::default(),
            prev_total_requests: None,
            prev_poll_at: None,
            rps_history,
            current_rps: 0,
            payments: Vec::new(),
            payments_error: None,
            payments_table: TableState::default(),
            outbox: Vec::new(),
            outbox_error: None,
            outbox_table: TableState::default(),
            audit_logs: Vec::new(),
            audit_error: None,
            audit_table: TableState::default(),
            last_refresh: "never".into(),
            status_notice: None,
            should_quit: false,
        }
    }

    fn set_notice(&mut self, msg: impl Into<String>, color: Color) {
        self.status_notice = Some((msg.into(), color, Instant::now()));
    }

    fn auth_header(&self) -> Option<String> {
        self.config.api_key.as_ref().map(|k| format!("Bearer {k}"))
    }

    async fn refresh(&mut self) {
        let base = self.config.base_url.trim_end_matches('/').to_string();
        let auth = self.auth_header();

        let ready_fut = async {
            let start = Instant::now();
            let resp = self.client.get(format!("{base}/ready")).send().await;
            let elapsed = start.elapsed().as_millis() as u64;
            match resp {
                Ok(r) => match r.json::<ReadyPayload>().await {
                    Ok(p) => Ok((p, elapsed)),
                    Err(e) => Err(format!("ready parse error: {e}")),
                },
                Err(e) => Err(format!("gateway unreachable: {e}")),
            }
        };

        let metrics_fut = async {
            let resp = self.client.get(format!("{base}/metrics")).send().await?;
            let text = resp.text().await?;
            Ok::<String, reqwest::Error>(text)
        };

        let payments_fut = fetch_authed::<PaymentsPage>(
            &self.client,
            format!("{base}/v1/payments?limit=25"),
            auth.as_deref(),
        );
        let outbox_fut = fetch_authed::<Vec<OutboxEvent>>(
            &self.client,
            format!("{base}/v1/outbox?limit=25"),
            auth.as_deref(),
        );
        let audit_fut = fetch_authed::<Vec<AuditLogRecord>>(
            &self.client,
            format!("{base}/v1/audit-logs?limit=25"),
            auth.as_deref(),
        );

        let (ready_res, metrics_res, payments_res, outbox_res, audit_res) =
            tokio::join!(ready_fut, metrics_fut, payments_fut, outbox_fut, audit_fut);

        match ready_res {
            Ok((p, elapsed)) => {
                self.connected = true;
                self.ping_ms = Some(elapsed);
                self.ready = ReadyState {
                    status: p.status,
                    postgres: p.postgres,
                    redis: p.redis,
                };
            }
            Err(err) => {
                self.connected = false;
                self.ping_ms = None;
                self.ready = ReadyState {
                    status: "offline".into(),
                    postgres: "down".into(),
                    redis: "down".into(),
                };
                self.set_notice(err, CRIMSON);
            }
        }

        if let Ok(text) = metrics_res {
            let snap = parse_prometheus(&text);
            let now = Instant::now();
            let total = snap.total_requests();
            let rps = match (self.prev_total_requests, self.prev_poll_at) {
                (Some(prev), Some(prev_at)) if total >= prev => {
                    let secs = now.duration_since(prev_at).as_secs_f64().max(0.25);
                    ((total - prev) as f64 / secs).round() as u64
                }
                _ => 0,
            };
            self.prev_total_requests = Some(total);
            self.prev_poll_at = Some(now);
            self.current_rps = rps;
            if self.rps_history.len() == HISTORY_LEN {
                self.rps_history.pop_front();
            }
            self.rps_history.push_back(rps);
            self.metrics = snap;
        }

        match payments_res {
            Ok(page) => {
                self.payments = page.items;
                self.payments_error = None;
                clamp_selection(&mut self.payments_table, self.payments.len());
            }
            Err(err) => {
                self.payments_error = Some(err);
            }
        }

        match outbox_res {
            Ok(items) => {
                self.outbox = items;
                self.outbox_error = None;
                clamp_selection(&mut self.outbox_table, self.outbox.len());
            }
            Err(err) => {
                self.outbox_error = Some(err);
            }
        }

        match audit_res {
            Ok(items) => {
                self.audit_logs = items;
                self.audit_error = None;
                clamp_selection(&mut self.audit_table, self.audit_logs.len());
            }
            Err(err) => {
                self.audit_error = Some(err);
            }
        }

        self.last_refresh = Local::now().format("%H:%M:%S").to_string();
    }

    async fn replay_selected_outbox(&mut self) {
        let Some(idx) = self.outbox_table.selected() else {
            self.set_notice("No outbox event selected", AMBER);
            return;
        };
        let Some(event) = self.outbox.get(idx) else {
            return;
        };
        if event.status != OutboxStatus::DeadLetter {
            self.set_notice("Only DEAD_LETTER events can be replayed", AMBER);
            return;
        }

        let base = self.config.base_url.trim_end_matches('/');
        let mut req = self
            .client
            .post(format!("{base}/v1/outbox/{}/replay", event.id));
        if let Some(auth) = self.auth_header() {
            req = req.header("Authorization", auth);
        }

        match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                self.set_notice(
                    format!("Replayed outbox event {}", short_id(&event.id.to_string())),
                    EMERALD,
                );
                self.refresh().await;
            }
            Ok(resp) => {
                self.set_notice(format!("Replay failed: HTTP {}", resp.status()), CRIMSON);
            }
            Err(err) => {
                self.set_notice(format!("Replay error: {err}"), CRIMSON);
            }
        }
    }

    fn move_selection(&mut self, delta: isize) {
        let (state, len) = match self.tab {
            Tab::Payments => (&mut self.payments_table, self.payments.len()),
            Tab::Outbox => (&mut self.outbox_table, self.outbox.len()),
            Tab::Audit => (&mut self.audit_table, self.audit_logs.len()),
            Tab::Overview => return,
        };
        if len == 0 {
            state.select(None);
            return;
        }
        let current = state.selected().unwrap_or(0) as isize;
        let next = (current + delta).clamp(0, len as isize - 1) as usize;
        state.select(Some(next));
    }
}

fn clamp_selection(state: &mut TableState, len: usize) {
    if len == 0 {
        state.select(None);
    } else if let Some(sel) = state.selected() {
        if sel >= len {
            state.select(Some(len - 1));
        }
    } else {
        state.select(Some(0));
    }
}

async fn fetch_authed<T: for<'de> Deserialize<'de>>(
    client: &reqwest::Client,
    url: String,
    auth: Option<&str>,
) -> Result<T, String> {
    let mut req = client.get(url);
    if let Some(header) = auth {
        req = req.header("Authorization", header);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| format!("request failed: {e}"))?;
    let status = resp.status();
    if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
        return Err(format!(
            "HTTP {status} — pass --api-key <token> or set FERRITEPAY_API_KEY"
        ));
    }
    if !status.is_success() {
        return Err(format!("HTTP {status}"));
    }
    resp.json::<T>()
        .await
        .map_err(|e| format!("invalid JSON response: {e}"))
}

fn parse_prometheus(text: &str) -> MetricsSnapshot {
    let mut snap = MetricsSnapshot::default();
    let mut parsed_buckets: Vec<(f64, u64)> = Vec::new();

    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        let (Some(metric), Some(value_str)) = (parts.next(), parts.next()) else {
            continue;
        };
        let Ok(value) = value_str.parse::<u64>() else {
            continue;
        };

        if let Some(status) = extract_label(metric, "ferritepay_http_requests_total", "status") {
            match status {
                "2xx" => snap.http_2xx = value,
                "4xx" => snap.http_4xx = value,
                "5xx" => snap.http_5xx = value,
                _ => snap.http_other = value,
            }
        } else if let Some(le) =
            extract_label(metric, "ferritepay_http_request_duration_ms_bucket", "le")
        {
            let bound = if le == "+Inf" {
                f64::INFINITY
            } else if let Ok(v) = le.parse::<f64>() {
                v
            } else {
                continue;
            };
            parsed_buckets.push((bound, value));
        } else if metric == "ferritepay_http_request_duration_ms_sum" {
            snap.duration_sum_ms = value;
        } else if metric == "ferritepay_http_request_duration_ms_count" {
            snap.duration_count = value;
        } else if metric == "ferritepay_rate_limit_exceeded_total" {
            snap.rate_limited = value;
        } else if let Some(action) =
            extract_label(metric, "ferritepay_payment_actions_total", "action")
        {
            match action {
                "authorized" => snap.authorized = value,
                "pending" => snap.pending = value,
                "captured" => snap.captured = value,
                "refunded" => snap.refunded = value,
                "voided" => snap.voided = value,
                "payout" => snap.payout = value,
                "bank_webhook" => snap.bank_webhook = value,
                _ => {}
            }
        }
    }

    parsed_buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
    snap.buckets = parsed_buckets;
    snap
}

fn extract_label<'a>(metric: &'a str, name: &str, key: &str) -> Option<&'a str> {
    let rest = metric.strip_prefix(name)?.strip_prefix('{')?;
    let body = rest.strip_suffix('}')?;
    let target = format!("{key}=\"");
    let start = body.find(&target)? + target.len();
    let end = body[start..].find('"')? + start;
    Some(&body[start..end])
}

fn parse_cli_args<I: IntoIterator<Item = String>>(args: I) -> CliConfig {
    let mut base_url =
        env::var("FERRITEPAY_URL").unwrap_or_else(|_| "http://localhost:3000".to_string());
    let mut api_key = env::var("FERRITEPAY_API_KEY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let mut iter = args.into_iter().skip(1);
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--url" | "-u" => {
                if let Some(val) = iter.next() {
                    base_url = val;
                }
            }
            "--api-key" | "-k" => {
                if let Some(val) = iter.next() {
                    let trimmed = val.trim();
                    api_key = if trimmed.is_empty() {
                        None
                    } else {
                        Some(trimmed.to_string())
                    };
                }
            }
            "--help" | "-h" => {
                println!(
                    "ferritepay-tui — Live terminal dashboard for FerritePay\n\n\
                     Usage: ferritepay-tui [--url <URL>] [--api-key <TOKEN>]\n\
                     Env:   FERRITEPAY_URL, FERRITEPAY_API_KEY"
                );
                std::process::exit(0);
            }
            _ => {}
        }
    }

    CliConfig { base_url, api_key }
}

fn short_id(id: &str) -> String {
    id.chars().take(8).collect()
}

fn format_money(amount: i64, currency: &str) -> String {
    let sign = if amount < 0 { "-" } else { "" };
    let abs = amount.unsigned_abs();
    let whole = abs / 100;
    let cents = abs % 100;
    let symbol = match currency {
        "USD" => "$",
        "EUR" => "€",
        "GBP" => "£",
        "INR" => "₹",
        _ => "",
    };
    if symbol.is_empty() {
        format!("{sign}{whole}.{cents:02} {currency}")
    } else {
        format!("{sign}{symbol}{whole}.{cents:02}")
    }
}

fn format_ms(val: Option<f64>) -> String {
    match val {
        Some(v) if v < 10.0 => format!("{v:.1}ms"),
        Some(v) => format!("{v:.0}ms"),
        None => "--".into(),
    }
}

fn payment_status_style(status: &PaymentStatus) -> (&'static str, Color) {
    match status {
        PaymentStatus::Created => ("CREATED", TEXT_MUTED),
        PaymentStatus::Authorized => ("AUTHORIZED", SKY),
        PaymentStatus::Pending => ("PENDING", AMBER),
        PaymentStatus::Capturing => ("CAPTURING", AMBER),
        PaymentStatus::Captured => ("CAPTURED", EMERALD),
        PaymentStatus::Refunding => ("REFUNDING", COPPER),
        PaymentStatus::Refunded => ("REFUNDED", COPPER),
        PaymentStatus::Voided => ("VOIDED", TEXT_MUTED),
        PaymentStatus::Failed => ("FAILED", CRIMSON),
    }
}

fn outbox_status_style(status: OutboxStatus) -> (&'static str, Color) {
    match status {
        OutboxStatus::Pending => ("PENDING", AMBER),
        OutboxStatus::Processing => ("PROCESSING", SKY),
        OutboxStatus::Delivered => ("DELIVERED", EMERALD),
        OutboxStatus::DeadLetter => ("DEAD_LETTER", CRIMSON),
    }
}

fn card_block<'a>(title: &'a str, accent: Color) -> Block<'a> {
    Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(STEEL_BORDER))
        .style(Style::default().bg(SLATE_SURFACE))
        .title(Span::styled(
            format!(" {title} "),
            Style::default().fg(accent).add_modifier(Modifier::BOLD),
        ))
}

fn draw(frame: &mut Frame, app: &mut App) {
    let area = frame.area();
    let root = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(2),
            Constraint::Min(10),
            Constraint::Length(2),
        ])
        .split(area);

    draw_header(frame, app, root[0]);
    draw_tabs(frame, app, root[1]);

    match app.tab {
        Tab::Overview => draw_overview(frame, app, root[2]),
        Tab::Payments => draw_payments_tab(frame, app, root[2]),
        Tab::Outbox => draw_outbox_tab(frame, app, root[2]),
        Tab::Audit => draw_audit_tab(frame, app, root[2]),
    }

    draw_footer(frame, app, root[3]);
}

fn draw_header(frame: &mut Frame, app: &App, area: Rect) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Rounded)
        .border_style(Style::default().fg(RUST_ORANGE))
        .style(Style::default().bg(SLATE_SURFACE));

    let inner = block.inner(area);
    frame.render_widget(block, area);

    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
        .split(inner);

    let left = Line::from(vec![
        Span::styled(
            " ◈ FERRITEPAY ",
            Style::default()
                .fg(Color::Black)
                .bg(RUST_ORANGE)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled("  Rust Payment Engine  ", Style::default().fg(TEXT_MUTED)),
        Span::styled(
            &app.config.base_url,
            Style::default().fg(SKY).add_modifier(Modifier::BOLD),
        ),
    ]);
    frame.render_widget(Paragraph::new(left), cols[0]);

    let (badge, badge_color) = if !app.connected {
        (" ● OFFLINE ", CRIMSON)
    } else if app.ready.status == "ready" {
        (" ● READY ", EMERALD)
    } else {
        (" ▲ DEGRADED ", AMBER)
    };
    let pg_color = if app.ready.postgres == "ok" {
        EMERALD
    } else {
        CRIMSON
    };
    let redis_color = if app.ready.redis == "ok" {
        EMERALD
    } else {
        AMBER
    };
    let ping = app
        .ping_ms
        .map(|ms| format!("{ms}ms"))
        .unwrap_or_else(|| "--".into());

    let right = Line::from(vec![
        Span::styled("PG:", Style::default().fg(TEXT_MUTED)),
        Span::styled(
            format!("{} ", app.ready.postgres),
            Style::default().fg(pg_color).add_modifier(Modifier::BOLD),
        ),
        Span::styled("Redis:", Style::default().fg(TEXT_MUTED)),
        Span::styled(
            format!("{} ", app.ready.redis),
            Style::default()
                .fg(redis_color)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(format!("· {ping} "), Style::default().fg(TEXT_MUTED)),
        Span::styled(
            badge,
            Style::default()
                .fg(Color::Black)
                .bg(badge_color)
                .add_modifier(Modifier::BOLD),
        ),
    ]);
    frame.render_widget(Paragraph::new(right).alignment(Alignment::Right), cols[1]);
}

fn draw_tabs(frame: &mut Frame, app: &App, area: Rect) {
    let titles: Vec<Line> = Tab::ALL
        .iter()
        .map(|t| {
            let style = if *t == app.tab {
                Style::default().fg(COPPER).add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(TEXT_MUTED)
            };
            Line::from(Span::styled(format!("  {}  ", t.title()), style))
        })
        .collect();

    let tabs = Tabs::new(titles)
        .select(app.tab.index())
        .divider(Span::styled("│", Style::default().fg(STEEL_BORDER)))
        .highlight_style(
            Style::default()
                .fg(TEXT_MAIN)
                .bg(Color::Rgb(51, 65, 85))
                .add_modifier(Modifier::BOLD),
        );
    frame.render_widget(tabs, area);
}

fn draw_overview(frame: &mut Frame, app: &App, area: Rect) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(5),
            Constraint::Min(10),
            Constraint::Length(9),
        ])
        .split(area);

    draw_kpi_row(frame, app, rows[0]);

    let mid = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(52), Constraint::Percentage(48)])
        .split(rows[1]);

    let left_split = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(6), Constraint::Min(6)])
        .split(mid[0]);

    let data: Vec<u64> = app.rps_history.iter().copied().collect();
    let spark = Sparkline::default()
        .block(card_block("Throughput (req/s)", COPPER))
        .data(&data)
        .style(Style::default().fg(RUST_ORANGE));
    frame.render_widget(spark, left_split[0]);

    let status_bars = vec![
        Bar::default()
            .value(app.metrics.http_2xx)
            .label(Line::from("2xx"))
            .style(Style::default().fg(EMERALD)),
        Bar::default()
            .value(app.metrics.http_4xx)
            .label(Line::from("4xx"))
            .style(Style::default().fg(AMBER)),
        Bar::default()
            .value(app.metrics.http_5xx)
            .label(Line::from("5xx"))
            .style(Style::default().fg(CRIMSON)),
        Bar::default()
            .value(app.metrics.rate_limited)
            .label(Line::from("429"))
            .style(Style::default().fg(SKY)),
    ];
    let chart = BarChart::default()
        .block(card_block("HTTP Status Breakdown", EMERALD))
        .data(BarGroup::default().bars(&status_bars))
        .bar_width(7)
        .bar_gap(3)
        .value_style(Style::default().fg(TEXT_MAIN).add_modifier(Modifier::BOLD))
        .label_style(Style::default().fg(TEXT_MUTED));
    frame.render_widget(chart, left_split[1]);

    draw_actions_panel(frame, app, mid[1]);
    draw_recent_payments_strip(frame, app, rows[2]);
}

fn draw_kpi_row(frame: &mut Frame, app: &App, area: Rect) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
            Constraint::Percentage(25),
        ])
        .split(area);

    let total = app.metrics.total_requests();
    let req_card = Paragraph::new(vec![
        Line::from(vec![
            Span::styled(
                format!(" {total}"),
                Style::default().fg(TEXT_MAIN).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("  ({} req/s)", app.current_rps),
                Style::default().fg(COPPER),
            ),
        ]),
        Line::from(Span::styled(
            format!(
                " 2xx:{}  4xx:{}  5xx:{}",
                app.metrics.http_2xx, app.metrics.http_4xx, app.metrics.http_5xx
            ),
            Style::default().fg(TEXT_MUTED),
        )),
    ])
    .block(card_block("HTTP Requests", RUST_ORANGE));
    frame.render_widget(req_card, cols[0]);

    let p50 = format_ms(app.metrics.quantile_ms(0.50));
    let p95 = format_ms(app.metrics.quantile_ms(0.95));
    let p99 = format_ms(app.metrics.quantile_ms(0.99));
    let lat_card = Paragraph::new(vec![
        Line::from(Span::styled(
            format!(" {:.1}ms avg", app.metrics.avg_latency_ms()),
            Style::default().fg(SKY).add_modifier(Modifier::BOLD),
        )),
        Line::from(Span::styled(
            format!(" p50:{p50} p95:{p95} p99:{p99}"),
            Style::default().fg(TEXT_MUTED),
        )),
    ])
    .block(card_block("Latency (est.)", SKY));
    frame.render_widget(lat_card, cols[1]);

    let act_card = Paragraph::new(vec![
        Line::from(Span::styled(
            format!(" {} events", app.metrics.total_actions()),
            Style::default().fg(EMERALD).add_modifier(Modifier::BOLD),
        )),
        Line::from(Span::styled(
            format!(
                " cap:{}  ref:{}  pay:{}",
                app.metrics.captured, app.metrics.refunded, app.metrics.payout
            ),
            Style::default().fg(TEXT_MUTED),
        )),
    ])
    .block(card_block("Settlements", EMERALD));
    frame.render_widget(act_card, cols[2]);

    let dlq_count = app
        .outbox
        .iter()
        .filter(|e| e.status == OutboxStatus::DeadLetter)
        .count();
    let dlq_color = if dlq_count > 0 { CRIMSON } else { EMERALD };
    let guard_card = Paragraph::new(vec![
        Line::from(vec![
            Span::styled(
                format!(" {} DLQ", dlq_count),
                Style::default().fg(dlq_color).add_modifier(Modifier::BOLD),
            ),
            Span::styled(
                format!("  ·  {} 429s", app.metrics.rate_limited),
                Style::default().fg(AMBER),
            ),
        ]),
        Line::from(Span::styled(
            format!(
                " payments:{}  outbox:{}",
                app.payments.len(),
                app.outbox.len()
            ),
            Style::default().fg(TEXT_MUTED),
        )),
    ])
    .block(card_block("Reliability", AMBER));
    frame.render_widget(guard_card, cols[3]);
}

fn draw_actions_panel(frame: &mut Frame, app: &App, area: Rect) {
    let m = &app.metrics;
    let max_val = [
        m.authorized,
        m.pending,
        m.captured,
        m.refunded,
        m.voided,
        m.payout,
        m.bank_webhook,
    ]
    .into_iter()
    .max()
    .unwrap_or(1)
    .max(1);

    let bar_width = area.width.saturating_sub(26).min(24) as usize;
    let entries = [
        ("Authorized", m.authorized, SKY),
        ("Pending", m.pending, AMBER),
        ("Captured", m.captured, EMERALD),
        ("Refunded", m.refunded, COPPER),
        ("Voided", m.voided, TEXT_MUTED),
        ("Payouts", m.payout, Color::Rgb(167, 139, 250)),
        ("Bank Hooks", m.bank_webhook, RUST_ORANGE),
    ];

    let rows: Vec<Row> = entries
        .iter()
        .map(|(label, val, color)| {
            let filled = ((*val as f64 / max_val as f64) * bar_width as f64).round() as usize;
            let bar = format!(
                "{}{}",
                "█".repeat(filled),
                "░".repeat(bar_width.saturating_sub(filled))
            );
            Row::new(vec![
                Cell::from(Span::styled(*label, Style::default().fg(TEXT_MAIN))),
                Cell::from(Span::styled(
                    format!("{val:>4}"),
                    Style::default().fg(*color).add_modifier(Modifier::BOLD),
                )),
                Cell::from(Span::styled(bar, Style::default().fg(*color))),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(12),
            Constraint::Length(5),
            Constraint::Min(10),
        ],
    )
    .block(card_block("Payment & Settlement Actions", COPPER))
    .column_spacing(1);
    frame.render_widget(table, area);
}

fn draw_recent_payments_strip(frame: &mut Frame, app: &App, area: Rect) {
    let block = card_block("Recent Payments", RUST_ORANGE);
    if let Some(err) = &app.payments_error {
        let p = Paragraph::new(Span::styled(format!(" {err}"), Style::default().fg(AMBER)))
            .block(block)
            .wrap(Wrap { trim: true });
        frame.render_widget(p, area);
        return;
    }
    if app.payments.is_empty() {
        let p = Paragraph::new(Span::styled(
            " No payments yet — send POST /v1/payments to watch transactions arrive live.",
            Style::default().fg(TEXT_MUTED),
        ))
        .block(block);
        frame.render_widget(p, area);
        return;
    }

    let header = Row::new(["ID", "AMOUNT", "CAPTURED", "REFUNDED", "STATUS", "UPDATED"])
        .style(Style::default().fg(TEXT_MUTED).add_modifier(Modifier::BOLD));

    let rows: Vec<Row> = app
        .payments
        .iter()
        .take(5)
        .map(|p| {
            let (st_label, st_color) = payment_status_style(&p.status);
            Row::new(vec![
                Cell::from(short_id(&p.id.to_string())),
                Cell::from(format_money(p.amount, &p.currency)),
                Cell::from(format_money(p.captured_amount, &p.currency)),
                Cell::from(format_money(p.refunded_amount, &p.currency)),
                Cell::from(Span::styled(
                    st_label,
                    Style::default().fg(st_color).add_modifier(Modifier::BOLD),
                )),
                Cell::from(p.updated_at.format("%H:%M:%S").to_string()),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(10),
            Constraint::Length(13),
            Constraint::Length(13),
            Constraint::Length(13),
            Constraint::Length(12),
            Constraint::Min(10),
        ],
    )
    .header(header)
    .block(block);
    frame.render_widget(table, area);
}

fn draw_payments_tab(frame: &mut Frame, app: &mut App, area: Rect) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(8), Constraint::Length(6)])
        .split(area);

    let block = card_block("Payments Ledger Stream", RUST_ORANGE);
    if let Some(err) = &app.payments_error {
        frame.render_widget(
            Paragraph::new(Span::styled(format!(" {err}"), Style::default().fg(AMBER)))
                .block(block)
                .wrap(Wrap { trim: true }),
            chunks[0],
        );
        return;
    }

    let header = Row::new([
        "ID", "MERCHANT", "AMOUNT", "CAPTURED", "REFUNDED", "STATUS", "UPDATED",
    ])
    .style(Style::default().fg(TEXT_MUTED).add_modifier(Modifier::BOLD));

    let rows: Vec<Row> = app
        .payments
        .iter()
        .map(|p| {
            let (st_label, st_color) = payment_status_style(&p.status);
            Row::new(vec![
                Cell::from(short_id(&p.id.to_string())),
                Cell::from(short_id(&p.merchant_id.to_string())),
                Cell::from(format_money(p.amount, &p.currency)),
                Cell::from(format_money(p.captured_amount, &p.currency)),
                Cell::from(format_money(p.refunded_amount, &p.currency)),
                Cell::from(Span::styled(
                    st_label,
                    Style::default().fg(st_color).add_modifier(Modifier::BOLD),
                )),
                Cell::from(p.updated_at.format("%Y-%m-%d %H:%M:%S").to_string()),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(10),
            Constraint::Length(10),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Min(20),
        ],
    )
    .header(header)
    .block(block)
    .row_highlight_style(
        Style::default()
            .bg(Color::Rgb(51, 65, 85))
            .add_modifier(Modifier::BOLD),
    )
    .highlight_symbol("▸ ");
    frame.render_stateful_widget(table, chunks[0], &mut app.payments_table);

    let detail = if let Some(p) = app
        .payments_table
        .selected()
        .and_then(|i| app.payments.get(i))
    {
        Paragraph::new(vec![
            Line::from(vec![
                Span::styled(" Payment ID: ", Style::default().fg(TEXT_MUTED)),
                Span::styled(p.id.to_string(), Style::default().fg(TEXT_MAIN)),
                Span::styled("   Bank Tx: ", Style::default().fg(TEXT_MUTED)),
                Span::styled(
                    p.external_bank_id.as_deref().unwrap_or("--"),
                    Style::default().fg(SKY),
                ),
            ]),
            Line::from(vec![
                Span::styled(" Merchant:   ", Style::default().fg(TEXT_MUTED)),
                Span::styled(p.merchant_id.to_string(), Style::default().fg(TEXT_MAIN)),
                Span::styled("   Currency: ", Style::default().fg(TEXT_MUTED)),
                Span::styled(&p.currency, Style::default().fg(COPPER)),
            ]),
            Line::from(vec![
                Span::styled(" Failure:    ", Style::default().fg(TEXT_MUTED)),
                Span::styled(
                    p.failure_reason.as_deref().unwrap_or("none"),
                    Style::default().fg(if p.failure_reason.is_some() {
                        CRIMSON
                    } else {
                        EMERALD
                    }),
                ),
            ]),
        ])
    } else {
        Paragraph::new(Span::styled(
            " Select a payment row to inspect full identifiers.",
            Style::default().fg(TEXT_MUTED),
        ))
    }
    .block(card_block("Payment Details", STEEL_BORDER));
    frame.render_widget(detail, chunks[1]);
}

fn draw_outbox_tab(frame: &mut Frame, app: &mut App, area: Rect) {
    let block = card_block(
        "Transactional Outbox Queue  (press R to replay DEAD_LETTER)",
        AMBER,
    );
    if let Some(err) = &app.outbox_error {
        frame.render_widget(
            Paragraph::new(Span::styled(format!(" {err}"), Style::default().fg(AMBER)))
                .block(block)
                .wrap(Wrap { trim: true }),
            area,
        );
        return;
    }

    let header = Row::new([
        "ID",
        "PAYMENT",
        "EVENT TYPE",
        "STATUS",
        "RETRY",
        "LAST ERROR",
    ])
    .style(Style::default().fg(TEXT_MUTED).add_modifier(Modifier::BOLD));

    let rows: Vec<Row> = app
        .outbox
        .iter()
        .map(|ev| {
            let (st_label, st_color) = outbox_status_style(ev.status);
            Row::new(vec![
                Cell::from(short_id(&ev.id.to_string())),
                Cell::from(short_id(&ev.payment_id.to_string())),
                Cell::from(ev.event_type.as_str()),
                Cell::from(Span::styled(
                    st_label,
                    Style::default().fg(st_color).add_modifier(Modifier::BOLD),
                )),
                Cell::from(ev.retry_count.to_string()),
                Cell::from(ev.last_error.as_deref().unwrap_or("--")),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(10),
            Constraint::Length(10),
            Constraint::Length(22),
            Constraint::Length(13),
            Constraint::Length(6),
            Constraint::Min(18),
        ],
    )
    .header(header)
    .block(block)
    .row_highlight_style(
        Style::default()
            .bg(Color::Rgb(51, 65, 85))
            .add_modifier(Modifier::BOLD),
    )
    .highlight_symbol("▸ ");
    frame.render_stateful_widget(table, area, &mut app.outbox_table);
}

fn draw_audit_tab(frame: &mut Frame, app: &mut App, area: Rect) {
    let block = card_block("Operator & API Key Audit Logs", SKY);
    if let Some(err) = &app.audit_error {
        frame.render_widget(
            Paragraph::new(Span::styled(format!(" {err}"), Style::default().fg(AMBER)))
                .block(block)
                .wrap(Wrap { trim: true }),
            area,
        );
        return;
    }

    let header = Row::new(["TIME", "ACTOR", "ACTION", "RESOURCE", "METADATA"])
        .style(Style::default().fg(TEXT_MUTED).add_modifier(Modifier::BOLD));

    let rows: Vec<Row> = app
        .audit_logs
        .iter()
        .map(|rec| {
            let resource = rec
                .resource_id
                .map(|id| short_id(&id.to_string()))
                .unwrap_or_else(|| "--".into());
            Row::new(vec![
                Cell::from(rec.created_at.format("%H:%M:%S").to_string()),
                Cell::from(short_id(&rec.actor_key_id)),
                Cell::from(Span::styled(
                    rec.action.as_str(),
                    Style::default().fg(COPPER).add_modifier(Modifier::BOLD),
                )),
                Cell::from(resource),
                Cell::from(rec.metadata.to_string()),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(10),
            Constraint::Length(12),
            Constraint::Length(18),
            Constraint::Length(10),
            Constraint::Min(20),
        ],
    )
    .header(header)
    .block(block)
    .row_highlight_style(
        Style::default()
            .bg(Color::Rgb(51, 65, 85))
            .add_modifier(Modifier::BOLD),
    )
    .highlight_symbol("▸ ");
    frame.render_stateful_widget(table, area, &mut app.audit_table);
}

fn draw_footer(frame: &mut Frame, app: &App, area: Rect) {
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(62), Constraint::Percentage(38)])
        .split(area);

    let keys = Line::from(vec![
        Span::styled(
            " [1-4/Tab] ",
            Style::default()
                .fg(RUST_ORANGE)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled("Views  ", Style::default().fg(TEXT_MUTED)),
        Span::styled(
            "[j/k] ",
            Style::default()
                .fg(RUST_ORANGE)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled("Select  ", Style::default().fg(TEXT_MUTED)),
        Span::styled(
            "[r] ",
            Style::default()
                .fg(RUST_ORANGE)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled("Refresh  ", Style::default().fg(TEXT_MUTED)),
        Span::styled(
            "[R] ",
            Style::default()
                .fg(RUST_ORANGE)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled("Replay DLQ  ", Style::default().fg(TEXT_MUTED)),
        Span::styled(
            "[q] ",
            Style::default()
                .fg(RUST_ORANGE)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled("Quit", Style::default().fg(TEXT_MUTED)),
    ]);
    frame.render_widget(Paragraph::new(keys), cols[0]);

    let status = match &app.status_notice {
        Some((msg, color, at)) if at.elapsed() < Duration::from_secs(6) => {
            Line::from(Span::styled(format!("{msg} "), Style::default().fg(*color)))
        }
        _ => Line::from(Span::styled(
            format!("updated {} · 5s poll ", app.last_refresh),
            Style::default().fg(TEXT_MUTED),
        )),
    };
    frame.render_widget(Paragraph::new(status).alignment(Alignment::Right), cols[1]);
}

fn init_terminal() -> io::Result<Terminal<CrosstermBackend<Stdout>>> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    Terminal::new(backend)
}

fn restore_terminal() {
    let _ = disable_raw_mode();
    let _ = execute!(io::stdout(), LeaveAlternateScreen);
}

#[tokio::main]
async fn main() -> io::Result<()> {
    dotenvy::dotenv().ok();
    let config = parse_cli_args(env::args());

    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        restore_terminal();
        default_hook(info);
    }));

    let mut terminal = init_terminal()?;
    let mut app = App::new(config);
    app.refresh().await;
    let mut last_tick = Instant::now();

    let result = loop {
        if let Err(err) = terminal.draw(|f| draw(f, &mut app)) {
            break Err(err);
        }

        if event::poll(Duration::from_millis(120))?
            && let Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
        {
            match key.code {
                KeyCode::Char('q') | KeyCode::Esc => app.should_quit = true,
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    app.should_quit = true;
                }
                KeyCode::Char('1') => app.tab = Tab::Overview,
                KeyCode::Char('2') => app.tab = Tab::Payments,
                KeyCode::Char('3') => app.tab = Tab::Outbox,
                KeyCode::Char('4') => app.tab = Tab::Audit,
                KeyCode::Tab | KeyCode::Right => app.tab = app.tab.next(),
                KeyCode::BackTab | KeyCode::Left => app.tab = app.tab.prev(),
                KeyCode::Down | KeyCode::Char('j') => app.move_selection(1),
                KeyCode::Up | KeyCode::Char('k') => app.move_selection(-1),
                KeyCode::Char('r') => {
                    app.refresh().await;
                    last_tick = Instant::now();
                    app.set_notice("Refreshed", EMERALD);
                }
                KeyCode::Char('R') if app.tab == Tab::Outbox => {
                    app.replay_selected_outbox().await;
                    last_tick = Instant::now();
                }
                _ => {}
            }
        }

        if app.should_quit {
            break Ok(());
        }

        if last_tick.elapsed() >= POLL_INTERVAL {
            app.refresh().await;
            last_tick = Instant::now();
        }
    };

    restore_terminal();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_prometheus_metrics_and_quantiles() {
        let sample = "\
# HELP ferritepay_http_requests_total Total HTTP requests.
ferritepay_http_requests_total{status=\"2xx\"} 80
ferritepay_http_requests_total{status=\"4xx\"} 15
ferritepay_http_requests_total{status=\"5xx\"} 5
ferritepay_http_request_duration_ms_bucket{le=\"5\"} 40
ferritepay_http_request_duration_ms_bucket{le=\"25\"} 85
ferritepay_http_request_duration_ms_bucket{le=\"100\"} 99
ferritepay_http_request_duration_ms_bucket{le=\"+Inf\"} 100
ferritepay_http_request_duration_ms_sum 2400
ferritepay_http_request_duration_ms_count 100
ferritepay_rate_limit_exceeded_total 3
ferritepay_payment_actions_total{action=\"captured\"} 12
ferritepay_payment_actions_total{action=\"refunded\"} 2
";
        let snap = parse_prometheus(sample);
        assert_eq!(snap.total_requests(), 100);
        assert_eq!(snap.rate_limited, 3);
        assert_eq!(snap.captured, 12);
        assert_eq!(snap.refunded, 2);
        assert_eq!(snap.avg_latency_ms(), 24.0);
        let p50 = snap.quantile_ms(0.50).unwrap();
        assert!(p50 > 5.0 && p50 <= 25.0);
        let p99 = snap.quantile_ms(0.99).unwrap();
        assert!((p99 - 100.0).abs() < 0.01);
    }

    #[test]
    fn formats_currency_amounts_cleanly() {
        assert_eq!(format_money(10_000, "USD"), "$100.00");
        assert_eq!(format_money(5880, "USD"), "$58.80");
        assert_eq!(format_money(120, "EUR"), "€1.20");
        assert_eq!(format_money(25050, "JPY"), "250.50 JPY");
    }

    #[test]
    fn parses_cli_flags() {
        let cfg = parse_cli_args([
            "ferritepay-tui".into(),
            "--url".into(),
            "http://127.0.0.1:4100".into(),
            "--api-key".into(),
            "sk_admin".into(),
        ]);
        assert_eq!(cfg.base_url, "http://127.0.0.1:4100");
        assert_eq!(cfg.api_key.as_deref(), Some("sk_admin"));
    }
}
