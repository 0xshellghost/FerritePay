# PaymentGateway (`paygate`)

A payment gateway service in Rust built with **Axum**, **Tokio**, and **SQLx (PostgreSQL)**.

> **Status:** Early development / foundation scaffold. Local infrastructure, PostgreSQL schema, and the `/health` endpoint are set up; core payment handlers, ledger logic, bank provider integration, and background workers are planned.

## Tech Stack

- **Language & Runtime:** Rust (Edition 2024), Tokio
- **Web Framework:** Axum (`0.8`)
- **Database & Migrations:** PostgreSQL 16 via SQLx (`0.9`)
- **Infrastructure (Local Dev):** Docker Compose (`postgres:16-alpine`, `redis:7-alpine`)

## Project Structure

```text
.
├── Cargo.toml
├── Cargo.lock
├── docker-compose.yml
├── .env.example
├── migrations/
│   └── 0001_init_payment_schema.sql
└── src/
    ├── main.rs          # Server startup, DB pool initialization, GET /health
    ├── api/             # HTTP route handlers (WIP)
    ├── domain/          # Domain types, enums, and AppError (WIP)
    ├── db/              # Database / double-entry ledger queries (planned)
    ├── providers/       # External bank client integration (planned)
    └── workers/         # Outbox webhook & reconciliation workers (planned)
```

## Database Schema

Defined in [`migrations/0001_init_payment_schema.sql`](migrations/0001_init_payment_schema.sql):

- `accounts` — Double-entry bookkeeping accounts
- `payments` — Payment state machine (`CREATED`, `PENDING`, `AUTHORIZED`, `CAPTURED`, `FAILED`, `REFUNDED`)
- `ledger_entries` — Append-only `DEBIT` / `CREDIT` entries grouped by `transaction_id`
- `idempotency_keys` — Per-merchant idempotency tracking with request SHA-256 hash and cached responses
- `outbox_events` — Transactional outbox table for reliable webhook delivery

## Getting Started

### 1. Start PostgreSQL and Redis

```bash
docker compose up -d
```

### 2. Configure Environment Variables

```bash
cp .env.example .env
```

Default values in `.env.example` match `docker-compose.yml`.

### 3. Apply Database Migrations

Using `psql`:

```bash
psql postgres://postgres:postgres@localhost:5432/paymentgateway -f migrations/0001_init_payment_schema.sql
```

Or with [`sqlx-cli`](https://github.com/launchbadge/sqlx/tree/main/sqlx-cli):

```bash
sqlx migrate run
```

### 4. Run the Server

```bash
cargo run
```

Verify the health endpoint:

```bash
curl http://localhost:3000/health
# {"service":"paygate","status":"ok"}
```
