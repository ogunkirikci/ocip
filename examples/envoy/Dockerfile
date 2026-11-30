FROM rust:1.95.0-bookworm AS build

WORKDIR /work
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY crates crates
COPY proto proto
RUN cargo +1.95.0 build --profile release --locked -p ocip-server -p ocip-envoy

FROM rust:1.95.0-bookworm
RUN apt-get update -qq \
 && apt-get install -y -qq --no-install-recommends python3-brotli python3-websockets python3-h2 python3-venv \
 && python3 -m venv --system-site-packages /opt/ocip-quic \
 && /opt/ocip-quic/bin/pip install --no-cache-dir 'aioquic==1.3.0' \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /pilot
COPY --from=build /work/target/release/ocip-server /work/target/release/ocip-envoy /usr/local/bin/
COPY examples/local/generate-certs.sh ./
COPY examples/envoy/origin.py examples/envoy/check.py examples/envoy/websocket.py examples/envoy/websocket_h2.py ./
COPY examples/envoy/websocket_tunnel.py examples/envoy/websocket_h3.py ./
