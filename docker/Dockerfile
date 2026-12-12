# Stage 1: builder
FROM rust:1.95-slim AS builder
WORKDIR /app
# aws-lc-sys (rustls crypto backend) builds with cmake
RUN apt-get update && apt-get install -y cmake && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY aetherctl/Cargo.toml aetherctl/Cargo.toml
COPY src ./src
COPY ui ./ui
COPY aetherctl/src ./aetherctl/src
RUN cargo build --release -p aether

# Stage 2: runtime
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates curl && rm -rf /var/lib/apt/lists/* \
    && groupadd --system aether \
    && useradd --system --gid aether --home-dir /data --no-create-home aether \
    && mkdir -p /data /app/ui \
    && chown -R aether:aether /data /app
COPY --from=builder /app/target/release/aether /usr/local/bin/aether
COPY --chown=aether:aether ui /app/ui
USER aether
EXPOSE 1883 9090 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 CMD curl -f http://localhost:${HTTP_PORT:-8080}/api/health || exit 1
ENTRYPOINT ["aether"]
