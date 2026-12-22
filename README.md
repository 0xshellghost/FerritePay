# PaymentGateway (`paygate`)

A fault-tolerant payment gateway written in **Rust** (**Axum**, **Tokio**, **SQLx / PostgreSQL**, **Redis**) featuring two-phase idempotent state transitions, partial captures/refunds/voids, materialized double-entry ledger bookkeeping with PostgreSQL deferred zero-sum constraints, multi-acquirer circuit-breaker failover, background reconciliation & retention workers, a transactional outbox with dead-letter replay, revocable hashed API keys, Redis sliding-window rate limiting, and Prometheus observability.

## Architecture

```mermaid
flowchart TD
    node_merchant(["Merchant App"])
    node_webhook(["Merchant Webhook"])
    node_redis[("Redis<br/>Rate-Limit Windows")]
    node_bank["Acquirer / Bank API<br/>(Mock Bank)"]

    subgraph group_gateway["Gateway API"]
        node_router["HTTP Router<br/>[lib.rs]"]
        node_middleware["Request Middleware<br/>[middleware.rs]"]
        node_ratelimiter["Rate Limiter<br/>[rate_limit.rs]"]
        node_api["Payment Handlers<br/>[api/mod.rs]"]
    end

    subgraph group_acquirer["Acquirer Integration"]
        node_bankclient["Acquirer Client<br/>[providers/mod.rs]"]
        node_breaker["Circuit Breaker<br/>[circuit_breaker.rs]"]
    end

    subgraph group_db["PostgreSQL (Transactional Core)"]
        node_idempotency["Idempotency Claims<br/>[idempotency.rs]"]
        node_paymentdb["Payment State<br/>[payments.rs]"]
        node_ledger["Double-Entry Ledger<br/>[ledger.rs]"]
        node_outboxdb["Outbox Store<br/>[outbox.rs]"]
    end

    subgraph group_workers["Background Workers"]
        node_reconciliation["Reconciliation Worker<br/>[reconciliation.rs]"]
        node_outboxworker["Webhook Worker<br/>[outbox.rs]"]
    end

    %% Request path
    node_merchant -->|"HTTPS"| node_router
    node_router -->|"runs middleware"| node_middleware
    node_middleware -->|"checks quota"| node_ratelimiter
    node_ratelimiter -->|"evaluates windows"| node_redis
    node_middleware -->|"authorized request"| node_api

    %% Core payment processing & atomic writes
    node_api -->|"claims key"| node_idempotency
    node_api -->|"fetches & settles"| node_paymentdb
    node_api -->|"reads balances"| node_ledger
    node_paymentdb -->|"posts entries (same tx)"| node_ledger
    node_paymentdb -->|"enqueues events (same tx)"| node_outboxdb

    %% Acquirer calls
    node_api -->|"authorizes / captures"| node_bankclient
    node_bankclient -->|"guards outbound calls"| node_breaker
    node_breaker -->|"HTTP call"| node_bank

    %% Async workers
    node_reconciliation -->|"polls & settles pending"| node_paymentdb
    node_reconciliation -->|"queries status"| node_bankclient
    node_outboxworker -->|"claims pending events"| node_outboxdb
    node_outboxworker -->|"delivers signed webhooks"| node_webhook

    %% Source links
    click node_router "[https://github.com/0xshellghost/paymentgateway/blob/main/src/lib.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/lib.rs)"
    click node_middleware "[https://github.com/0xshellghost/paymentgateway/blob/main/src/middleware.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/middleware.rs)"
    click node_ratelimiter "[https://github.com/0xshellghost/paymentgateway/blob/main/src/rate_limit.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/rate_limit.rs)"
    click node_api "[https://github.com/0xshellghost/paymentgateway/blob/main/src/api/mod.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/api/mod.rs)"
    click node_bankclient "[https://github.com/0xshellghost/paymentgateway/blob/main/src/providers/mod.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/providers/mod.rs)"
    click node_breaker "[https://github.com/0xshellghost/paymentgateway/blob/main/src/providers/circuit_breaker.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/providers/circuit_breaker.rs)"
    click node_bank "[https://github.com/0xshellghost/paymentgateway/blob/main/src/bin/mock_bank.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/bin/mock_bank.rs)"
    click node_idempotency "[https://github.com/0xshellghost/paymentgateway/blob/main/src/db/idempotency.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/db/idempotency.rs)"
    click node_paymentdb "[https://github.com/0xshellghost/paymentgateway/blob/main/src/db/payments.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/db/payments.rs)"
    click node_ledger "[https://github.com/0xshellghost/paymentgateway/blob/main/src/db/ledger.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/db/ledger.rs)"
    click node_outboxdb "[https://github.com/0xshellghost/paymentgateway/blob/main/src/db/outbox.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/db/outbox.rs)"
    click node_reconciliation "[https://github.com/0xshellghost/paymentgateway/blob/main/src/workers/reconciliation.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/workers/reconciliation.rs)"
    click node_outboxworker "[https://github.com/0xshellghost/paymentgateway/blob/main/src/workers/outbox.rs](https://github.com/0xshellghost/paymentgateway/blob/main/src/workers/outbox.rs)"

    %% Styling
    classDef external fill:#e0e7ff,stroke:#4f46e5,stroke-width:1.5px,color:#312e81
    classDef gateway fill:#dbeafe,stroke:#2563eb,stroke-width:1.5px,color:#172554
    classDef acquirer fill:#fef3c7,stroke:#d97706,stroke-width:1.5px,color:#78350f
    classDef db fill:#ffe4e6,stroke:#e11d48,stroke-width:1.5px,color:#881337
    classDef worker fill:#dcfce7,stroke:#16a34a,stroke-width:1.5px,color:#14532d
    classDef infra fill:#ccfbf1,stroke:#0f766e,stroke-width:1.5px,color:#134e4a

    class node_merchant,node_webhook external
    class node_router,node_middleware,node_ratelimiter,node_api gateway
    class node_bankclient,node_breaker acquirer
    class node_idempotency,node_paymentdb,node_ledger,node_outboxdb db
    class node_reconciliation,node_outboxworker worker
    class node_redis,node_bank infra
```

## Key Features Implemented

- **Two-Phase State Machine & Lifecycle (`src/api/mod.rs`, `src/db/payments.rs`)**:
  - `POST /v1/payments`: Two-phase idempotent authorization (`24h` key TTL, `422` payload mismatch, `409` in-flight guard) committing `PENDING` **before** calling upstream banks.
  - **Partial Captures, Multiple Partial Refunds & Voids**: Two-phase `CAPTURING`/`REFUNDING` guards + optional `Idempotency-Key` + `POST /v1/payments/{id}/void` (`VOIDED`) + exact final-refund fee-drift elimination (`captures`/`refunds` audit tables).
  - **Authorization Expiry**: `expires_at` (7-day default hold) automatically expired back to `VOIDED` by reconciliation.
- **Materialized Double-Entry Ledger & Payouts (`src/db/ledger.rs`, `migrations/0005_*.sql`)**:
  - Balances live on `accounts` (`total_credits`, `total_debits`, `balance`) updated via sorted `FOR UPDATE` locking (deadlock-free) for `O(1)` reads.
  - PostgreSQL `DEFERRABLE INITIALLY DEFERRED` constraint trigger + immutability trigger guarantee `SUM(DEBIT) == SUM(CREDIT)` and append-only ledger rows at commit time.
  - Configurable platform fee (`PLATFORM_FEE_BPS=200`) and overdraft-guarded merchant settlements via `POST /v1/merchants/{id}/payouts`.
- **Multi-Acquirer Failover & Inbound Bank Webhooks (`src/providers/mod.rs`)**:
  - `AcquirerProvider` async trait + `AcquirerRouter` supporting optional `SECONDARY_BANK_URL` failover on `authorize` outages with per-payment affinity.
  - Closed → Open → Half-Open circuit breakers per acquirer plus HMAC-verified `POST /v1/webhooks/bank` for push reconciliation.
- **Background Workers (`src/workers/`)**:
  - **Reconciliation**: Settles stuck `PENDING`, `CAPTURING`, and `REFUNDING` rows and expires stale authorizations.
  - **Transactional Outbox + Operator Replay**: `FOR UPDATE SKIP LOCKED` webhook delivery, HMAC signatures (`X-Webhook-Signature`), exponential backoff, `DEAD_LETTER` routing, and admin `POST /v1/outbox/{id}/replay`.
  - **Retention Cleanup**: Bounded-batch pruning of expired `idempotency_keys` and aged `DELIVERED` outbox rows (never deleting `DEAD_LETTER` events).
- **Security, Rate Limiting & Observability (`src/middleware.rs`, `src/rate_limit.rs`, `src/metrics.rs`)**:
  - Hybrid static (`API_KEYS`) + DB-backed SHA-256 hashed revocable API keys (`/v1/api-keys`) with Redis cache eviction and immutable `audit_logs`.
  - Atomic Redis `ZSET` sliding-window rate limiter (`X-RateLimit-Limit`, `Remaining`, `Reset`, `Retry-After`).
  - `GET /health`, `GET /ready`, and Prometheus exposition at `GET /metrics`.

## API Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Liveness check |
| `GET` | `/ready` | Readiness check (PostgreSQL `SELECT 1` + Redis `PING`) |
| `GET` | `/metrics` | Prometheus metrics (`text/plain; version=0.0.4`) |
| `POST` | `/v1/webhooks/bank` | Inbound HMAC-verified bank status callback (`X-Bank-Signature`) |
| `POST` | `/v1/payments` | Authorize payment (`Idempotency-Key` required) |
| `GET` | `/v1/payments` | Cursor-paginated payments list (`merchant_id`, `status`, `cursor`, `limit`) |
| `GET` | `/v1/payments/{id}` | Fetch payment status and details |
| `POST` | `/v1/payments/{id}/capture` | Full or partial capture (`{"amount": ...}` optional, `Idempotency-Key` optional) |
| `POST` | `/v1/payments/{id}/refund` | Full or multiple partial refunds (`{"amount": ...}` optional) |
| `POST` | `/v1/payments/{id}/void` | Release uncaptured authorization hold (`VOIDED`) |
| `GET` | `/v1/payments/{id}/captures` | List capture audit records for a payment |
| `GET` | `/v1/payments/{id}/refunds` | List refund audit records for a payment |
| `GET` | `/v1/payments/{id}/ledger` | Inspect `ledger_entries` for a payment |
| `GET` | `/v1/payments/{id}/outbox` | Inspect webhook `outbox_events` delivery status |
| `GET` | `/v1/outbox` | Admin operator listing of outbox events (filter by `status`) |
| `POST` | `/v1/outbox/{id}/replay` | Admin replay of a `DEAD_LETTER` outbox event |
| `GET` | `/v1/accounts/{id}/balance` | Fetch materialized `O(1)` balance for a ledger account |
| `GET` | `/v1/merchants/{merchant_id}/balances` | Fetch all materialized currency balances for a merchant |
| `POST` | `/v1/merchants/{merchant_id}/payouts` | Withdraw settled merchant balance (`Idempotency-Key` required) |
| `GET` | `/v1/merchants/{merchant_id}/payouts` | List merchant payouts |
| `PUT` | `/v1/merchants/{merchant_id}/webhook` | Register/update merchant webhook URL & signing secret |
| `POST` | `/v1/api-keys` | Create DB-backed SHA-256 hashed API key (raw token returned once) |
| `GET` | `/v1/api-keys` | List API key summaries |
| `DELETE` | `/v1/api-keys/{id}` | Revoke an API key and invalidate Redis auth cache |
| `GET` | `/v1/audit-logs` | Admin inspection of immutable API key & outbox audit events |

## Getting Started

### 1. Start PostgreSQL and Redis

```bash
docker compose up -d
```

### 2. Configure Environment

```bash
cp .env.example .env
```

Migrations in [`migrations/`](migrations) apply automatically when `paymentgateway` starts.

### 3. Run Mock Bank & Payment Gateway

Terminal 1 (Mock Bank on `:4000`, includes deterministic chaos triggers & webhook test sinks):

```bash
cargo run --bin mock_bank
```

Terminal 2 (Payment Gateway on `:3000`):

```bash
cargo run --bin paymentgateway
```

Verify Postgres and Redis connectivity:

```bash
curl -s http://localhost:3000/ready
# {"postgres":"ok","redis":"ok","status":"ready"}
```

Or run all four containers (`postgres`, `redis`, `mock_bank`, and release `gateway`) together via the multi-stage [`Dockerfile`](Dockerfile):

```bash
docker compose --profile full up -d --build
```

## Usage Walkthrough (`Authorize → Capture → Ledger → Refund`)

> **Note:** Amounts are in **minor units** (cents/paise), e.g., `10000` = `$100.00`.

```bash
MERCHANT_ID="11111111-1111-1111-1111-111111111111"
```

### 1. Register a Merchant Webhook *(Optional)*

```bash
curl -s -X PUT "http://localhost:3000/v1/merchants/$MERCHANT_ID/webhook" \
  -H "Content-Type: application/json" \
  -d '{
    "webhook_url": "http://localhost:4000/webhooks/receive",
    "secret": "whsec_demo"
  }' | jq
```

### 2. Authorize a Payment

`POST /v1/payments` requires an `Idempotency-Key` header:

```bash
PAY_JSON=$(curl -s -X POST http://localhost:3000/v1/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: order-1001" \
  -d "{
    \"merchant_id\": \"$MERCHANT_ID\",
    \"amount\": 10000,
    \"currency\": \"USD\"
  }")
echo "$PAY_JSON" | jq
PAY_ID=$(echo "$PAY_JSON" | jq -r '.id')
```

- Returns **`201 Created`** (`"status": "AUTHORIZED"`).
- Replaying the same request with `Idempotency-Key: order-1001` returns the cached `201` without charging twice.
- Reusing `Idempotency-Key: order-1001` with a different payload returns **`422 Unprocessable Entity`**.

### 3. Capture & Inspect Ledger / Balances / Outbox

```bash
# Capture authorized funds (posts 10000 DEBIT = 9800 merchant CREDIT + 200 platform fee CREDIT)
curl -s -X POST "http://localhost:3000/v1/payments/$PAY_ID/capture" | jq

# Inspect double-entry ledger rows (note account_id for platform_fees_USD)
curl -s "http://localhost:3000/v1/payments/$PAY_ID/ledger" | jq

# Inspect merchant balance (9800) and any specific ledger account balance
curl -s "http://localhost:3000/v1/merchants/$MERCHANT_ID/balances" | jq
curl -s "http://localhost:3000/v1/accounts/<ACCOUNT_ID>/balance" | jq

# Inspect outbox webhook delivery status (DELIVERED + timestamp)
curl -s "http://localhost:3000/v1/payments/$PAY_ID/outbox" | jq
```

*(In Terminal 1, `mock_bank` logs each received webhook along with `X-Webhook-Signature: sha256=...`.)*

### 4. Refund a Captured Payment

Reverses the capture entries under a new `transaction_id`, returning net account balances to `0`:

```bash
curl -s -X POST "http://localhost:3000/v1/payments/$PAY_ID/refund" | jq
curl -s "http://localhost:3000/v1/merchants/$MERCHANT_ID/balances" | jq
```

## Testing Chaos & Failure Scenarios

- **Simulated Bank Decline (`amount: 66600`):**

  ```bash
  curl -s -X POST http://localhost:3000/v1/payments \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: decline-test" \
    -d "{\"merchant_id\":\"$MERCHANT_ID\",\"amount\":66600,\"currency\":\"USD\"}" | jq
  # Returns "status": "FAILED" and "failure_reason": "Insufficient funds"
  ```

- **Simulated Timeout + Automatic Reconciliation (`amount: 99900`):**

  ```bash
  TIMEOUT_ID=$(curl -s -X POST http://localhost:3000/v1/payments \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: timeout-test" \
    -d "{\"merchant_id\":\"$MERCHANT_ID\",\"amount\":99900,\"currency\":\"USD\"}" | jq -r '.id')
  # Gateway times out at 5s -> 202 Accepted (PENDING); wait ~15s then poll:
  curl -s "http://localhost:3000/v1/payments/$TIMEOUT_ID" | jq
  # Reconciliation Worker settles it to AUTHORIZED
  ```

- **Simulated Webhook Retries & Dead-Letter:**
  Register `"webhook_url": "http://localhost:4000/webhooks/fail"` on `PUT /v1/merchants/$MERCHANT_ID/webhook`, trigger a payment, and inspect `retry_count`, `next_retry_at`, `last_error`, and eventual `DEAD_LETTER` via `GET /v1/payments/$PAY_ID/outbox`.

## Auth, Rate Limiting & Observability

- **Hybrid API Key Auth:** Set static keys via `API_KEYS` (e.g., `API_KEYS=sk_m1:11111111-1111-1111-1111-111111111111,sk_admin`) and/or issue revocable DB-backed hashed keys via `POST /v1/api-keys`. Pass `-H "Authorization: Bearer <token>"` or `-H "X-Api-Key: <token>"` (`401` on invalid/missing key, `403` on cross-merchant/non-admin scope); revocation via `DELETE /v1/api-keys/{id}` invalidates Redis lookup caches immediately.
- **Sliding-Window Rate Limiting:** Redis Lua `ZSET` sliding-window limiter configured via `RATE_LIMIT_MAX_REQUESTS` (default `60`) and `RATE_LIMIT_WINDOW_SECS` (default `60`); responses include `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `X-RateLimit-Reset`, returning `429` + `Retry-After` when exceeded.
- **Prometheus, Grafana & W3C Tracing:** Scrape `GET /metrics` for status-class request counters (`paymentgateway_http_requests_total`), millisecond latency histograms (`paymentgateway_http_request_duration_ms`), rate-limit rejections, and payment/payout action totals. Every request propagates or generates W3C `traceparent` headers and logs `trace_id`/`span_id` alongside `X-Request-Id`. Launch Prometheus (`:9090`, alert rules in [`observability/alerts.yml`](observability/alerts.yml)) and Grafana (`:3001`, pre-provisioned dashboard in [`observability/grafana/dashboards/paymentgateway.json`](observability/grafana/dashboards/paymentgateway.json)):

  ```bash
  docker-compose --profile observability up -d
  ```

## Load Benchmark Results

Measured locally with `SQLX_OFFLINE=true cargo run --release --offline --example load_bench` (`concurrency=20`, `400` requests/scenario, `paymentgateway_test` PostgreSQL 16 + in-process mock bank, rate limiter disabled):

| Scenario | Total | OK | Err | RPS | min ms | p50 ms | p95 ms | p99 ms | max ms |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `GET /health` | 400 | 400 | 0 | 35,729.3 | 0.16 | 0.36 | 1.00 | 4.84 | 5.72 |
| `POST /v1/payments` | 400 | 400 | 0 | 1,005.4 | 9.17 | 13.89 | 90.85 | 115.77 | 153.88 |
| `auth + capture + ledger` | 400 | 400 | 0 | 141.8 | 22.39 | 33.11 | 538.18 | 724.62 | 893.15 |

*(In `auth + capture + ledger`, all 20 concurrent workers captured against the same single `merchant`, `platform_fees_USD`, and `clearing_bank_USD` rows—demonstrating realistic hot-account `FOR UPDATE` contention that scales further with sharded internal fee/clearing accounts.)*

## Running Tests & CI

All database queries use compile-time checked `sqlx::query*!` macros backed by offline query metadata in [`.sqlx/`](.sqlx) (`SQLX_OFFLINE=true`). Live PostgreSQL tests run against an isolated `paymentgateway_test` database (auto-created and truncated between runs when the DB name ends in `_test`) so they never pollute the local dev database.

```bash
# Unit, middleware, router & concurrent burst chaos tests (no external services required)
SQLX_OFFLINE=true cargo test --all-targets

# Live PostgreSQL end-to-end & concurrency stress tests (requires docker-compose up -d)
SQLX_OFFLINE=true cargo test --test gateway_tests --test stress_tests -- --ignored --test-threads=1

# Reproducible release load benchmark (uses paymentgateway_test by default, or BENCH_URL=...)
SQLX_OFFLINE=true cargo run --release --example load_bench
```

GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) automatically spins up `postgres:16-alpine` and `redis:7-alpine` on pushes/PRs to `main` and runs `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets` (`SQLX_OFFLINE=true`), and the live PostgreSQL integration and stress tests against `paymentgateway_test`.
