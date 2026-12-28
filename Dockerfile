# Stage 1: Build
FROM rust:1-slim-bookworm AS builder

WORKDIR /app

COPY Cargo.toml ./
COPY src ./src
COPY tests ./tests

RUN cargo test --locked 2>/dev/null || cargo test
RUN cargo build --release

# Stage 2: Minimal non-root runtime
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 appgroup \
    && useradd --uid 10001 --gid 10001 --shell /usr/sbin/nologin --no-create-home appuser

WORKDIR /app
COPY --from=builder /app/target/release/monitor-kubernetes /usr/local/bin/monitor-kubernetes

USER 10001:10001
ENV PORT=8080
EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/monitor-kubernetes"]
