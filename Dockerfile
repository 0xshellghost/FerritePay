FROM rust:1-slim-bookworm AS builder

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY .sqlx ./.sqlx
COPY src ./src
COPY migrations ./migrations

ENV SQLX_OFFLINE=true
RUN cargo build --release --locked --bin paymentgateway --bin mock_bank

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 -m appuser

WORKDIR /app
COPY --from=builder /app/target/release/paymentgateway /usr/local/bin/paymentgateway
COPY --from=builder /app/target/release/mock_bank /usr/local/bin/mock_bank
COPY --from=builder /app/migrations ./migrations

USER appuser
EXPOSE 3000 4000

CMD ["paymentgateway"]
