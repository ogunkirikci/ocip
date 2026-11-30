FROM rust:1.95.0-bookworm AS build
WORKDIR /work
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates crates
COPY proto proto
RUN cargo +1.95.0 build --release --locked -p ocip-server -p ocip-icap

FROM debian:trixie-slim AS pilot
RUN apt-get update -qq \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
      c-icap libc-icap-mod-virus-scan clamav-daemon squid python3 python3-brotli openssl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --create-home pilot
WORKDIR /pilot
COPY --from=build /work/target/release/ocip-server /work/target/release/ocip-icap /usr/local/bin/
COPY examples/local/generate-certs.sh examples/local/
COPY examples/icap/squid-parity.py examples/icap/
COPY examples/clamav/parity.py examples/clamav/benchmark.py examples/clamav/
USER pilot
CMD ["python3", "examples/clamav/parity.py"]

FROM build AS envoy-build
RUN cargo +1.95.0 build --release --locked -p ocip-envoy

FROM envoyproxy/envoy:v1.40.2@sha256:8de97e654644827d62afdbf7e1d3dc9fee01a8690d410dd1c63a30dc6b6cecbb AS envoy-binary

FROM pilot AS envoy-benchmark
COPY --from=envoy-binary /usr/local/bin/envoy /usr/local/bin/envoy
COPY --from=envoy-build /work/target/release/ocip-envoy /usr/local/bin/
COPY examples/clamav/envoy-benchmark.yaml examples/clamav/
CMD ["python3", "examples/clamav/benchmark.py", "--envoy"]

FROM pilot
