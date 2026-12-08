# syntax=docker/dockerfile:1
# --- build stage -------------------------------------------------------------
# Debian-based (not Alpine/musl) for a straightforward glibc toolchain.
# rdkafka's dynamic-linking feature needs librdkafka >= 2.16; Debian bookworm
# ships 2.0.2, so librdkafka is vendored and statically linked by rdkafka-sys
# (cmake + python3 are build-only deps). The runtime stage therefore needs no
# librdkafka1 package.
# The toolchain floats on `rust:1-bookworm`: a transitive dependency
# (idna_adapter, via reqwest/url) requires Cargo's edition2024 feature, which
# cargo 1.82 and older do not support.
FROM rust:1-bookworm AS build
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake \
    pkg-config \
    libssl-dev \
    python3 \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY schemas ./schemas
RUN cargo build --release --locked --bins

# --- runtime stage -------------------------------------------------------------
FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    procps \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --no-create-home --uid 10001 eventbackbone

COPY --from=build /app/target/release/event-backbone /usr/local/bin/event-backbone
COPY --from=build /app/target/release/demo-consumer /usr/local/bin/demo-consumer
COPY --from=build /app/target/release/schema-evolution-demo /usr/local/bin/schema-evolution-demo

USER eventbackbone
ENTRYPOINT ["/usr/local/bin/event-backbone"]
