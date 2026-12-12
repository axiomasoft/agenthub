# syntax=docker/dockerfile:1.7
# Multi-target Rust workspace build for agenthub

FROM rust:1.99.1-bookworm AS builder
ARG CARGO_BUILD_JOBS=2
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --locked --release --jobs "${CARGO_BUILD_JOBS}" -p agenthub-sandbox --bin agenthub-preflight \
    && mkdir -p /out && cp target/release/agenthub-preflight /out/

FROM builder AS builder-core
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    cargo build --locked --release --jobs "${CARGO_BUILD_JOBS}" \
      -p agenthub-server --bin agenthub-server --no-default-features \
    && cp target/release/agenthub-server /out/

FROM builder AS builder-document-analysis
ARG AGENTHUB_SERVER_FEATURES="pack-document-analysis"
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/src/target,sharing=locked \
    set -eux; \
    cargo build --locked --release --jobs "${CARGO_BUILD_JOBS}" \
      -p agenthub-server --bin agenthub-server \
      --no-default-features ${AGENTHUB_SERVER_FEATURES:+--features "${AGENTHUB_SERVER_FEATURES}"}; \
    cargo build --locked --release --jobs "${CARGO_BUILD_JOBS}" -p agenthub-doc-kit --bin agenthub-doc-kit; \
    cp target/release/agenthub-server target/release/agenthub-doc-kit /out/

FROM debian:bookworm-slim AS runtime-base
ARG ENABLE_NODE_CLI=0
RUN apt-get update && apt-get install -y --no-install-recommends \
      bubblewrap ca-certificates tzdata \
    && if [ "$ENABLE_NODE_CLI" = "1" ]; then apt-get install -y --no-install-recommends nodejs; fi \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --uid 1000 --shell /usr/sbin/nologin agenthub \
    && mkdir -p /var/lib/agenthub /etc/agenthub/skills /opt/cli-bundles \
    && chown -R agenthub:agenthub /var/lib/agenthub

COPY --from=builder /out/agenthub-preflight /usr/local/bin/agenthub-preflight
COPY config/agenthub.example.toml /etc/agenthub/agenthub.toml
COPY config/schemas /etc/agenthub/schemas
COPY config/seed_presets/code-architect.toml /etc/agenthub/seed_presets/code-architect.toml

USER agenthub
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \
  CMD ["/usr/local/bin/agenthub-server", "healthcheck"]

ENTRYPOINT ["/usr/local/bin/agenthub-server"]
CMD ["serve", "--config", "/etc/agenthub/agenthub.toml"]

FROM runtime-base AS runtime-core
COPY --from=builder-core /out/agenthub-server /usr/local/bin/agenthub-server

FROM runtime-base AS runtime-document-analysis
COPY --from=builder-document-analysis /out/agenthub-server /usr/local/bin/agenthub-server
USER root
RUN /usr/local/bin/agenthub-server build-info | grep -q '"pack-document-analysis"' \
    || { echo "agenthub-server built without pack-document-analysis feature" >&2; exit 1; }
RUN apt-get update && apt-get install -y --no-install-recommends \
      python3 jq poppler-utils \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/capability-packs/document-analysis/bin /etc/agenthub/packs/document-analysis
COPY --from=builder-document-analysis /out/agenthub-doc-kit /opt/capability-packs/document-analysis/bin/agenthub-doc-kit
COPY packs/document-analysis/skills   /etc/agenthub/packs/document-analysis/skills
COPY packs/document-analysis/pack.toml /etc/agenthub/packs/document-analysis/pack.toml
COPY config/seed_presets/structured-document-extractor.toml /etc/agenthub/seed_presets/structured-document-extractor.toml
RUN --mount=type=bind,source=packs/document-analysis/agenthub.toml,target=/tmp/pack.toml \
    cat /tmp/pack.toml >> /etc/agenthub/agenthub.toml \
    && chown -R root:root /opt/capability-packs /etc/agenthub/packs \
    && chmod -R a+rX,go-w /opt/capability-packs /etc/agenthub/packs
USER agenthub
