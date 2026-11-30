# OCIP · Open Content Inspection Protocol

OCIP is a vendor-neutral protocol designed to replace ICAP on the connection
between gateways and content inspection services. An OCIP client submits content
using bidirectional gRPC over mutual TLS. The inspection service applies a policy
and returns a decision to allow, block, or replace the content.

This repository contains the experimental `v1alpha1` Protobuf contract, a Rust
reference server and SDK, a command-line client, an Envoy integration pilot,
and an ICAP compatibility bridge.

## How it works

```text
Client <--> Gateway <--> Origin
               |
               +-- OCIP (gRPC + mTLS) --> Inspection service
```

The gateway handles application traffic and any required TLS termination. It
opens a separate `Inspect` session for each request body, response body, or
complete WebSocket message it inspects. Each session identifies the direction,
content type, and policy. The gateway enforces the result.

| Decision | Gateway action |
| --- | --- |
| `ALLOW` | Forward the approved content. |
| `BLOCK` | Stop forwarding content from the inspection session. |
| `MODIFY` | Forward the replacement content returned by the service. |

The reference implementation offers buffered, streaming, and observe modes.

- **Buffered** holds up to 1 MiB of identity-encoded plain text, JSON, raw files, or multipart form uploads until a decision is available. Text and JSON string values can be masked. Multipart masking changes eligible form fields while preserving the uploaded file bytes.
- **Streaming** uses flow control to process plain text, raw files, or multipart forms. Raw file and multipart streams accept up to 16 MiB per body. The ICAP bridge and Envoy streaming adapter can hold the protected bytes in memory or on disk until the final verdict so a late file match can block delivery of the entire body.
- The ICAP bridge and Envoy enforcement adapters decode HTTP `gzip` and `br` bodies for inspection. They preserve the original encoded bytes on allow and re-encode modified bodies using the original coding.
- **Observe** reports the decision a policy would make on a plain-text sample so the gateway can continue forwarding traffic.

## Quick start

Run these commands from the repository root. The smoke test requires Rust with
Cargo, Bash, OpenSSL, and permission to bind a local loopback port. The repository
pins Rust 1.95.0 in [rust-toolchain.toml](rust-toolchain.toml).

```sh
bash examples/local/smoke.sh
```

The script builds the server and CLI, generates temporary certificates, and runs
inspections over gRPC with mTLS. It verifies all three plain-text decisions,
JSON masking, and byte-for-byte pass-through of a raw file.

If your environment restricts local sockets, run the in-memory transport tests.

```sh
cargo test --locked -p ocip-server --lib transport_tests::
```

The CLI accepts a media type through `--content-type`. Use `application/json` for a
JSON document or `application/octet-stream` for a raw file. For a multipart body,
include the boundary in the media type. Plain text is the default.

## ICAP vs. OCIP

| Capability | ICAP/1.0 | OCIP v1alpha1 and reference integrations |
| --- | --- | --- |
| Traffic interception and enforcement | Gateway | Gateway |
| Request and response inspection | `REQMOD` for requests, `RESPMOD` for responses | `REQUEST` and `RESPONSE` on separate inspection sessions |
| WebSocket messages after connection | Outside the scope of RFC 3507 | Envoy pilot inspects text and binary messages in both directions over HTTP/1.1 Upgrade and HTTP/2 or HTTP/3 Extended CONNECT |
| Gateway-to-service transport | ICAP messages with encapsulated HTTP sections over TCP. RFC 3507 permits TLS negotiation via `Upgrade`. | Protobuf messages over bidirectional gRPC with mutual TLS |
| Body preview | Client sends up to the service's advertised `Preview` size | `PreviewFile` supports up to 8 KiB for uncompressed raw files |
| Plain text, JSON and multipart fields | Inspection and modification depend on the service | Buffered allow, block and supported masking up to 1 MiB per body |
| Raw file uploads and downloads | Scanner and limits depend on the service | Allow or block up to 16 MiB per streamed body with the Envoy adapter. Optional ClamAV scanning. |
| Large multipart uploads | Depends on the gateway and service | Up to 16 MiB per streamed body on the Envoy upload route |
| HTTP gzip and Brotli | Decoding depends on the gateway and service | Envoy and the ICAP bridge decode single `gzip` or `br` encodings for inspection |

[ICAP/1.0 specification](https://www.rfc-editor.org/rfc/rfc3507.html) · [OCIP modes and limits](docs/protocol.md#mod-ve-içerik-desteği) · [Envoy WebSocket pilot](docs/envoy-pilot.md#websocket-mesaj-denetimi)

The HTTP/3 pilot advertises `h3` through Alt-Svc. The Chrome 157 test used
an explicit HTTP/3 WebSocket feature flag and a pilot certificate exception.
[Browser test setup](docs/envoy-pilot.md#websocket-mesaj-denetimi)

### Gateway integration paths

| Gateway | Inspection path | Validation |
| --- | --- | --- |
| Envoy | `Envoy → OCIP adapter → OCIP service` | HTTP body and WebSocket message inspection. [Envoy pilot](docs/envoy-pilot.md) |
| Custom gateway | `Gateway → OCIP service` via the Rust SDK or generated Protobuf client | Native protocol contract and reference client. [Protocol specification](docs/protocol.md) |
| ICAP-only gateway | `Gateway → ocip-icap → OCIP service` | 52 matching Squid 7.8 cases across both HTTP directions, including 12 large multipart cases. [ICAP parity tests](docs/icap-bridge.md#davranış-eşdeğerliği) |

## ClamAV benchmark

The benchmark compares **Squid + c-icap** and **Envoy + OCIP** as complete
inspection paths. Both used the same ClamAV 1.4.6 daemon, signatures and
uncached scan policy. The test used 256 KiB raw files, half uploads and half
downloads, on ARM64 Docker with 4 vCPU and 2 GiB of memory. Each worker count
was measured in eight pairs with one 12-second run per path and alternating order.
[Benchmark methodology and reproduction command](docs/clamav.md#256-kib-yükleme-ve-indirme-doğrulaması)

Each cell shows **Squid + c-icap → Envoy + OCIP**.

| Concurrent workers | Upload (MiB/s) | Download (MiB/s) | Combined (MiB/s) | CPU seconds per GiB |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 101.58 → 98.08 | 91.48 → 98.10 | 193.05 → 196.18 | 10.87 → 9.86 |
| 8 | 134.11 → 147.41 | 113.80 → 153.32 | 247.91 → 300.73 | 13.56 → 12.04 |
| 16 | 111.87 → 123.68 | 102.53 → 138.49 | 214.40 → 262.18 | 14.60 → 13.42 |

**Throughput.** At two workers, OCIP uploads were 3.4% slower and downloads
were 7.2% faster. Combined throughput was 21.3% higher at eight workers and
22.3% higher at sixteen.

![Throughput change from Squid + c-icap to Envoy + OCIP, by worker count and transfer direction](docs/assets/icap-ocip-throughput.png)

**CPU efficiency.** Envoy + OCIP used 8–11% fewer CPU seconds per successful GiB
across these worker counts. CPU includes the gateway, adaptation services and
ClamAV.

![CPU seconds per successful GiB for Squid + c-icap and Envoy + OCIP at 2, 8 and 16 workers](docs/assets/icap-ocip-cpu.png)

## Development

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

To validate the Protobuf schema, run `buf build` and `buf lint` with Buf 1.75.0,
the version pinned in [CI](.github/workflows/ci.yml).

| Resource | Description |
| --- | --- |
| [Protobuf schema](proto/ocip/v1alpha1/inspection.proto) | The language-neutral OCIP service and message definitions. |
| [Protocol specification](docs/protocol.md) | Session lifecycle, mode negotiation, decision handling, and errors. |
| [Conformance vectors](tests/conformance/README.md) | Versioned inputs and expected outcomes for buffered implementations. |
| [Documentation index](docs/README.md) | Architecture decisions, threat model, validation plans, and development tasks. |
