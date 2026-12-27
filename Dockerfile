# syntax=docker/dockerfile:1

FROM rust:1.85-slim-bookworm AS builder
WORKDIR /build

COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --locked

FROM node:22-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git \
    && rm -rf /var/lib/apt/lists/* \
    && npm install -g @earendil-works/pi-coding-agent \
    && npm cache clean --force

COPY --from=builder /build/target/release/pi-bridge /usr/local/bin/pi-bridge
RUN mkdir -p /workspace && chown node:node /workspace

USER node
WORKDIR /workspace

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8080/health || exit 1

# Binding to 0.0.0.0 requires passing MCP_API_KEY (or explicitly opting in with
# MCP_ALLOW_UNAUTHENTICATED=1) at container startup, plus MCP_ALLOWED_HOSTS if
# accessed via a non-loopback Host header.
ENTRYPOINT ["pi-bridge"]
CMD ["http", "--host", "0.0.0.0", "--port", "8080"]
