FROM rust:1.94.0-bookworm AS build
WORKDIR /build
ARG CARGO_FEATURES=""
RUN apt-get update && apt-get install -y --no-install-recommends cmake clang && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src/ src/
RUN cargo build --locked --release --bin rust-inference-gateway --features "$CARGO_FEATURES"

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && mkdir /journal && chown 10001:10001 /journal
COPY --from=build /build/target/release/rust-inference-gateway /usr/local/bin/gateway
COPY fixtures/local-price.json fixtures/local-routing.json /config/
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/gateway"]
CMD ["gateway"]
