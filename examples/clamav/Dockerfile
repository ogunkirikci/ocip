FROM rust:1.95.0-bookworm AS build
WORKDIR /work
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates crates
COPY proto proto
RUN cargo +1.95.0 build --release --locked -p ocip-server -p ocip-icap

FROM debian:trixie-slim
RUN apt-get update -qq \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends \
      c-icap libc-icap-mod-virus-scan clamav-daemon squid python3 openssl \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --create-home pilot
WORKDIR /pilot
COPY --from=build /work/target/release/ocip-server /work/target/release/ocip-icap /usr/local/bin/
COPY examples/local/generate-certs.sh examples/local/
COPY examples/icap/squid-parity.py examples/icap/
COPY examples/clamav/parity.py examples/clamav/
USER pilot
CMD ["python3", "examples/clamav/parity.py"]
