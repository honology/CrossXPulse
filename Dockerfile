# Multi-stage build for pulse-collector. The runtime image ships only the
# static-ish release binary and a /data volume for per-tenant SQLite files.
#
# NOTE: this Dockerfile is CI-verified, not built locally (the dev machine has
# no Docker). aws-lc-sys / zstd-sys / libsqlite3-sys compile from source, so
# the builder stage needs a C toolchain; the runtime stage needs libgcc.

FROM rust:1-slim-bookworm AS builder
# git + ca-certificates: the relay client is a cargo git dependency fetched
# from the public CrossXAgent repo during the build.
RUN apt-get update && apt-get install -y --no-install-recommends \
        pkg-config cmake clang perl make git ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cargo build --release -p pulse-collector

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates libgcc-s1 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home /data pulse \
    && mkdir -p /data && chown pulse:pulse /data
COPY --from=builder /src/target/release/pulse-collector /usr/local/bin/pulse-collector
USER pulse
VOLUME ["/data"]
# OTLP gRPC, PulseQuery gRPC, HTTP surface (OTLP/HTTP + remote-write + Prometheus API).
# The admin listener is intentionally NOT exposed by default — bind it to
# loopback and reach it via `docker exec` or a private network only.
EXPOSE 4317 4600 4318
ENV PULSE_DATA_DIR=/data \
    PULSE_OTLP_BIND=0.0.0.0:4317 \
    PULSE_QUERY_BIND=0.0.0.0:4600 \
    PULSE_HTTP_BIND=0.0.0.0:4318
ENTRYPOINT ["pulse-collector"]
CMD ["serve"]
