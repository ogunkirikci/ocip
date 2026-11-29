FROM rust:1.95.0-bookworm AS build

WORKDIR /work
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates crates
COPY proto proto
RUN cargo +1.95.0 build --profile release --locked -p ocip-server -p ocip-envoy

FROM rust:1.95.0-bookworm
WORKDIR /pilot
COPY --from=build /work/target/release/ocip-server /work/target/release/ocip-envoy /usr/local/bin/
COPY examples/local/generate-certs.sh ./
COPY examples/envoy/origin.py examples/envoy/check.py ./
