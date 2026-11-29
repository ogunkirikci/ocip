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
opens a separate `Inspect` session for each request or response body it wants to
inspect. Each session identifies the direction, content type, and policy. The
gateway enforces the result.

| Decision | Gateway action |
| --- | --- |
| `ALLOW` | Forward the approved content. |
| `BLOCK` | Stop forwarding content from the inspection session. |
| `MODIFY` | Forward the replacement content returned by the service. |

The reference implementation offers buffered, streaming, and observe modes.

- **Buffered** holds up to 1 MiB of identity-encoded plain text, JSON, raw files, or multipart form uploads until a decision is available. Text and JSON string values can be masked. Multipart masking changes eligible form fields while preserving the uploaded file bytes.
- **Streaming** uses flow control to process plain text or multipart uploads. The multipart profile accepts up to 16 MiB. The ICAP bridge and Envoy upload adapter stage multipart output on disk until the final verdict so an upload can be blocked after a late file match without forwarding a body prefix.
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

## ICAP migration status

OCIP's `REQUEST` and `RESPONSE` directions cover the inspection points served by
ICAP's `REQMOD` and `RESPMOD`. The [Envoy pilot](docs/envoy-pilot.md) exercises
buffered inspection of request and response bodies through Envoy's external
processing filter. The buffered adapter supports plain text, JSON, raw files, and multipart form uploads. A dedicated Envoy route streams multipart requests up to 16 MiB.

Gateways can adopt OCIP through a native client or the Envoy adapter. Gateways
that only speak ICAP can use the standalone `ocip-icap` bridge. With Squid 7.8,
both directions matched a reference ICAP service for plain text, JSON, raw files, and multipart
form uploads across the supported decisions and error cases. See the supported profile, setup
commands, and reproducible results in the [ICAP bridge guide](docs/icap-bridge.md).

The reference server can also use a real ClamAV scanner via a local socket.
The Docker comparison runs c-icap and OCIP against the same daemon and
signature database. See the [ClamAV pilot](docs/clamav.md).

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
