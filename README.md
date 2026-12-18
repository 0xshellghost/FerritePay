# PaymentGateway (`paygate`)

A fault-tolerant payment gateway written in **Rust** (**Axum**, **Tokio**, **SQLx / PostgreSQL**, **Redis**) featuring two-phase idempotent authorization, double-entry ledger bookkeeping, a circuit-breaker acquirer client, background reconciliation, and a transactional outbox webhook worker.

## Architecture

```mermaid
flowchart LR
    Client["Merchant App"] -->|"HTTP + Idempotency-Key + API Key"| Gateway["Axum API + Middleware (Auth, Request-ID)"]
    Gateway <-->|"Lua Fixed-Window Rate Limit / PING"| Redis["Redis 7"]
    Gateway -->|"Two-Phase Idempotency & State Machine"| Postgres["PostgreSQL 16 (Payments, Ledger, Outbox)"]
    Gateway -->|"MockBankClient (Circuit Breaker)"| Bank["Mock Bank (:4000)"]
    Recon["Reconciliation Worker (Tokio)"] -->|"Polls PENDING (idx_payments_stuck_pending)"| Postgres
    Recon -->|"GET /status/{id}"| Bank
    Outbox["Outbox Worker (FOR UPDATE SKIP LOCKED)"] -->|"Claims PENDING Events"| Postgres
    Outbox -->|"HMAC-SHA256 Signed POST + Exponential Backoff"| Webhook["Merchant Webhook Endpoint"]
```

## Key Features Implemented

- **Two-Phase Idempotent Authorization (`POST /v1/payments`)**:
  - Claims `(merchant_id, Idempotency-Key)` with SHA-256 request payload validation (`422` on mismatch, `409` while in flight, `24h` expiration reclaim) and commits a `PENDING` payment **before** calling the bank so DB locks are never held over network I/O.
  - Refreshes cached `202 Accepted` replays automatically once the reconciliation worker settles the payment.
- **Double-Entry Bookkeeping (`src/db/ledger.rs`)**:
  - `POST /v1/payments/{id}/capture` writes balanced `DEBIT`/`CREDIT` postings (`clearing_bank_<CUR>`, `merchant_<id>_<CUR>`, `platform_fees_<CUR>` with a configurable **2% default platform fee** via `PLATFORM_FEE_BPS=200`) atomically alongside the `CAPTURED` status update and `payment.captured` outbox event.
  - `POST /v1/payments/{id}/refund` posts reversing ledger entries under a new `transaction_id`, returning net account balances to zero.
- **Acquirer Circuit Breaker (`src/providers/circuit_breaker.rs`)**:
  - `Closed` → `Open` → `HalfOpen` state machine around `MockBankClient`; trips only on network/timeout/`5xx` failures (customer declines keep the circuit healthy).
- **Background Workers (`src/workers/`)**:
  - **Reconciliation Worker**: Polls `idx_payments_stuck_pending`, queries `GET /status/{payment_id}`, settles stuck `PENDING` rows atomically (`WHERE status = 'PENDING'`), and queues outbox events.
  - **Transactional Outbox Worker**: Claims `outbox_events` with `FOR UPDATE SKIP LOCKED`, recovers stale `PROCESSING` rows, signs payloads with timestamped **HMAC-SHA256** (`X-Webhook-Signature`), retries with exponential backoff, and routes exhausted deliveries to `DEAD_LETTER`.
- **Middleware & Ops (`src/middleware.rs`, `src/rate_limit.rs`)**:
  - `X-Request-Id` generation/echo + structured request latency logs.
  - Optional API-key authentication (`API_KEYS`) with merchant-scoped authorization (`401`/`403`).
  - Fail-open Redis Lua fixed-window rate limiting (`429` + `Retry-After`).
  - `GET /health` (liveness) and `GET /ready` (Postgres + Redis readiness probe).

## API Endpoints

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Liveness check |
| `GET` | `/ready` | Readiness check (PostgreSQL `SELECT 1` + Redis `PING`) |
| `POST` | `/v1/payments` | Authorize payment (`Idempotency-Key` header required) |
| `GET` | `/v1/payments/{id}` | Fetch payment status and details |
| `POST` | `/v1/payments/{id}/capture` | Capture authorized payment & post double-entry ledger |
| `POST` | `/v1/payments/{id}/refund` | Refund captured payment & post reversing ledger entries |
| `GET` | `/v1/payments/{id}/ledger` | Inspect `ledger_entries` for a payment |
| `GET` | `/v1/payments/{id}/outbox` | Inspect webhook `outbox_events` delivery status |
| `GET` | `/v1/accounts/{id}/balance` | Fetch balance for a specific ledger account |
| `GET` | `/v1/merchants/{merchant_id}/balances` | Fetch all currency account balances for a merchant |
| `PUT` | `/v1/merchants/{merchant_id}/webhook` | Register/update merchant webhook URL & signing secret |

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

## Optional Auth & Rate Limiting

* **API Key Auth:** Set `API_KEYS` in `.env` (e.g., `API_KEYS=sk_m1:11111111-1111-1111-1111-111111111111,sk_admin`), restart `paymentgateway`, and pass `-H "Authorization: Bearer sk_m1"` or `-H "X-Api-Key: sk_m1"` on `/v1/*` requests (`401` on invalid/missing key, `403` on cross-merchant access). Leave `API_KEYS` empty for open local dev mode.
* **Rate Limiting:** Controlled via `RATE_LIMIT_MAX_REQUESTS` (default `60`) and `RATE_LIMIT_WINDOW_SECS` (default `60`); responses include `X-RateLimit-Limit` / `X-RateLimit-Remaining`, and exceeded requests return `429` with `Retry-After`.


## Running Tests & CI

```bash
# Unit & in-process router middleware tests (no external services required)
cargo test --all-targets

# Live PostgreSQL end-to-end tests (requires docker compose up -d)
cargo test --test gateway_tests -- --ignored --test-threads=1
```

GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) automatically spins up `postgres:16-alpine` and `redis:7-alpine` on pushes/PRs to `main` and runs `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets`, and the live PostgreSQL integration tests.
