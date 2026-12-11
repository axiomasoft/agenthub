# syntax=docker/dockerfile:1.7
# Многоступенчатая сборка единого Rust-бинарника agenthub-server (+ субкоманда ingest-worker)

FROM rust:1.99.1-bookworm AS builder
WORKDIR /src

# Кэширование зависимостей workspace
COPY Cargo.toml Cargo.lock ./
COPY crates/agenthub-core/Cargo.toml crates/agenthub-core/Cargo.toml
COPY crates/agenthub-db/Cargo.toml crates/agenthub-db/Cargo.toml
COPY crates/agenthub-sandbox/Cargo.toml crates/agenthub-sandbox/Cargo.toml
COPY crates/agenthub-runners/Cargo.toml crates/agenthub-runners/Cargo.toml
COPY crates/agenthub-auth/Cargo.toml crates/agenthub-auth/Cargo.toml
COPY crates/agenthub-ingest/Cargo.toml crates/agenthub-ingest/Cargo.toml
COPY crates/agenthub-server/Cargo.toml crates/agenthub-server/Cargo.toml

COPY crates crates
COPY migrations migrations
COPY config config
COPY assets assets

ARG CARGO_BUILD_JOBS=2
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}
RUN cargo build --release --locked --bin agenthub-server

FROM debian:bookworm-slim AS runtime
# Опционально установите nodejs (ARG ENABLE_NODE_CLI=1), если в /opt/cli-bundles используются Node-based CLI (например gemini-cli).
ARG ENABLE_NODE_CLI=0
# TODO(PR 1.4): move to runtime-document-analysis
RUN apt-get update && apt-get install -y --no-install-recommends \
      bubblewrap ca-certificates jq poppler-utils python3 tzdata \
    && if [ "$ENABLE_NODE_CLI" = "1" ]; then apt-get install -y --no-install-recommends nodejs; fi \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --uid 1000 --shell /usr/sbin/nologin agenthub \
    && mkdir -p /var/lib/agenthub /etc/agenthub /opt/cli-bundles \
    && chown -R agenthub:agenthub /var/lib/agenthub

COPY --from=builder /src/target/release/agenthub-server /usr/local/bin/agenthub-server
COPY config/agenthub.example.toml /etc/agenthub/agenthub.toml
COPY config/seed_presets /etc/agenthub/seed_presets
COPY config/schemas /etc/agenthub/schemas
COPY config/skills /etc/agenthub/skills

USER agenthub
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \
  CMD ["/usr/local/bin/agenthub-server", "healthcheck"]

ENTRYPOINT ["/usr/local/bin/agenthub-server"]
CMD ["serve", "--config", "/etc/agenthub/agenthub.toml"]
