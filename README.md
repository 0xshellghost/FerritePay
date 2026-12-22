# PaymentGateway (`paygate`)

A fault-tolerant payment gateway written in **Rust** (**Axum**, **Tokio**, **SQLx / PostgreSQL**, **Redis**) featuring two-phase idempotent state transitions, partial captures/refunds/voids, materialized double-entry ledger bookkeeping with PostgreSQL deferred zero-sum constraints, multi-acquirer circuit-breaker failover, background reconciliation & retention workers, a transactional outbox with dead-letter replay, revocable hashed API keys, Redis sliding-window rate limiting, and Prometheus observability.

## Architecture

```mermaid
flowchart LR
    Client["Merchant / Operator"] -->|"HTTP + Idempotency-Key + API Key"| Gateway["Axum API (Auth, RBAC, Metrics, Request-ID)"]
    Gateway <-->|"Lua ZSET Sliding Window + Key Cache"| Redis["Redis 7"]
    Gateway -->|"Materialized Ledger, Triggers, Payouts, Outbox"| Postgres["PostgreSQL 16"]
    Gateway -->|"AcquirerRouter (Failover + Circuit Breaker)"| Primary["Primary Acquirer (:4000)"]
    Gateway -.->|"Failover on Outage / Open Circuit"| Secondary["Secondary Acquirer"]
    Primary -.->|"HMAC POST /v1/webhooks/bank"| Gateway
    Recon["Reconciliation Worker (Tokio)"] -->|"Polls PENDING / CAPTURING / REFUNDING + Expiry"| Postgres
    Recon -->|"GET /status/{id}"| Primary
    Outbox["Outbox Worker (SKIP LOCKED)"] -->|"Claims PENDING Events"| Postgres
    Outbox -->|"HMAC-SHA256 Signed Webhook + Backoff"| Webhook["Merchant Webhook Endpoint"]
    Retention["Retention Worker"] -->|"Prunes Expired Keys & Aged Outbox"| Postgres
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

* Returns **`201 Created`** (`"status": "AUTHORIZED"`).
* Replaying the same request with `Idempotency-Key: order-1001` returns the cached `201` without charging twice.
* Reusing `Idempotency-Key: order-1001` with a different payload returns **`422 Unprocessable Entity`**.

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

* **Simulated Bank Decline (`amount: 66600`):**

  ```bash
  curl -s -X POST http://localhost:3000/v1/payments \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: decline-test" \
    -d "{\"merchant_id\":\"$MERCHANT_ID\",\"amount\":66600,\"currency\":\"USD\"}" | jq
  # Returns "status": "FAILED" and "failure_reason": "Insufficient funds"
  ```

* **Simulated Timeout + Automatic Reconciliation (`amount: 99900`):**

  ```bash
  TIMEOUT_ID=$(curl -s -X POST http://localhost:3000/v1/payments \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: timeout-test" \
    -d "{\"merchant_id\":\"$MERCHANT_ID\",\"amount\":99900,\"currency\":\"USD\"}" | jq -r '.id')
  # Gateway times out at 5s -> 202 Accepted (PENDING); wait ~15s then poll:
  curl -s "http://localhost:3000/v1/payments/$TIMEOUT_ID" | jq
  # Reconciliation Worker settles it to AUTHORIZED
  ```

* **Simulated Webhook Retries & Dead-Letter:**
  Register `"webhook_url": "http://localhost:4000/webhooks/fail"` on `PUT /v1/merchants/$MERCHANT_ID/webhook`, trigger a payment, and inspect `retry_count`, `next_retry_at`, `last_error`, and eventual `DEAD_LETTER` via `GET /v1/payments/$PAY_ID/outbox`.

## Auth, Rate Limiting & Observability

* **Hybrid API Key Auth:** Set static keys via `API_KEYS` (e.g., `API_KEYS=sk_m1:11111111-1111-1111-1111-111111111111,sk_admin`) and/or issue revocable DB-backed hashed keys via `POST /v1/api-keys`. Pass `-H "Authorization: Bearer <token>"` or `-H "X-Api-Key: <token>"` (`401` on invalid/missing key, `403` on cross-merchant/non-admin scope); revocation via `DELETE /v1/api-keys/{id}` invalidates Redis lookup caches immediately.
* **Sliding-Window Rate Limiting:** Redis Lua `ZSET` sliding-window limiter configured via `RATE_LIMIT_MAX_REQUESTS` (default `60`) and `RATE_LIMIT_WINDOW_SECS` (default `60`); responses include `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `X-RateLimit-Reset`, returning `429` + `Retry-After` when exceeded.
* **Prometheus Metrics:** Scrape `GET /metrics` for status-class request counters (`paymentgateway_http_requests_total`), millisecond latency histograms (`paymentgateway_http_request_duration_ms`), rate-limit rejections, and payment/payout action totals.

## Running Tests & CI

```bash
# Unit, middleware, router & concurrent burst chaos tests (no external services required)
cargo test --all-targets

# Live PostgreSQL end-to-end & concurrency stress tests (requires docker compose up -d)
cargo test --test gateway_tests --test stress_tests -- --ignored --test-threads=1
```

GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) automatically spins up `postgres:16-alpine` and `redis:7-alpine` on pushes/PRs to `main` and runs `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets`, and the live PostgreSQL integration and stress tests.
