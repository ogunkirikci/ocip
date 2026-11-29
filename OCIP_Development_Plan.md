# OCIP — Open Content Inspection Protocol

> **Status:** Proposed open-source protocol, not an existing standard.  
> **Version:** Draft v0.1  
> **Date:** 2026-11-18  
> **Primary implementation:** Go; gRPC bidirectional streaming over HTTP/2; Protocol Buffers

## 1. Executive summary

OCIP is a proposed, vendor-neutral, streaming-first content inspection protocol designed to modernize the integration model commonly served by ICAP. It standardizes how clients submit content, how inspection services issue policy decisions, and how safe transformed content is returned. OCIP itself is **not** a traffic-capture proxy, TLS interception mechanism, or DLP engine.

The first deliverable is a Go reference server, Go client SDK, normative protocol specification, conformance tests, and an Envoy `ext_proc` adapter. An ICAP compatibility adapter follows. The protocol must remain usable independently of DataLock or StreamDLP.

## 2. Goals and non-goals

### Goals
- Inspect HTTP requests/responses, SSE, gRPC messages, WebSocket messages, and file content via adapters.
- Support buffered inspection, safe streaming transformation, and observe-only operation.
- Return explicit allow, block, modify, hold, quarantine and error outcomes with defined semantics.
- Define bounded buffering, flow control, ordering, deadlines, cancellation, and failure policies.
- Use authenticated transport, versioned protobuf contracts, and pluggable inspection engines.
- Provide interoperability across implementations and integration environments.

### Non-goals
- Capturing endpoint traffic or decrypting TLS in the OCIP core.
- Replacing HTTP/2, HTTP/3, gRPC, or Envoy.
- Building a full commercial DLP platform in the initial repository.
- Guaranteeing zero-copy or universal zero-buffer processing.
- Claiming OCIP is an established standard before independent adoption.

## 3. Reference architecture

```mermaid
flowchart TB
    A[HTTP / HTTPS / SSE / gRPC / WebSocket / Files] --> B[Source adapters]
    B --> C[OCIP Client SDK]
    C <-->|mTLS + gRPC bidirectional stream| D[OCIP Transport Endpoint]
    D --> E[Session Manager]
    E --> F[Stream Processor / Buffer / Backpressure]
    F --> G[Inspection Runtime]
    G --> H[DLP / PII detectors]
    G --> I[Malware / AV adapters]
    G --> J[Policy Engine]
    G --> K[Transformation Engine]
    K --> L[Output and Decision Dispatcher]
    J --> L
    L --> D
```

**Responsibility boundary:** Source adapters supply already-accessible application content and metadata. For encrypted traffic, TLS termination/decryption and message reconstruction must happen outside OCIP. The protocol transports normalized inspection data and decisions.

### Components

| Component | Responsibility |
|---|---|
| Client SDK | Session lifecycle, streaming, deadline handling, output application |
| Transport | gRPC bidirectional streaming, mTLS, identity and version negotiation |
| Session Manager | Session state, cancellation, quotas, isolation |
| Stream Processor | Ordered chunks, buffering, safe release, flow control |
| Inspection Runtime | Pluggable detector execution and result aggregation |
| Policy Engine | Decisions, fail-open/fail-closed behavior, policy versions |
| Transformation Engine | Redaction/replacement with output integrity constraints |
| Decision Dispatcher | Output chunks, final verdict, errors, audit metadata |
| Adapters | Envoy ext_proc, ICAP, HTTP SDK, endpoint agents |

## 4. Processing modes

1. **BUFFERED:** Entire configured inspection unit is retained until a final decision. Suitable for complete JSON bodies and small files. Enforce size limits and disk-spill policy.
2. **STREAMING:** Emit only approved output bytes after sufficient lookbehind and detector confidence. Maintain bounded pending bytes; switch to buffered mode or fail according to policy when safety cannot be guaranteed.
3. **OBSERVE:** Inspect asynchronously or inline without modifying content. No preventive block guarantee; label all findings accordingly.

A final `ALLOW` verdict must never imply previously emitted bytes can be recalled. A `BLOCK` after partial release is a *partial-block* outcome and must be reported distinctly. Strict prevention requires holding bytes until safe release.

## 5. Protocol design

### 5.1 Transport and wire format
- Initial transport: gRPC bidirectional streaming over HTTP/2, protobuf messages.
- mTLS required for production deployments; certificate identity mapped to tenant/client policy.
- Protocol semantics separated from transport implementation to allow future transports.
- Explicit versioning (`ocip.v1alpha1`), capability negotiation and backward-compatibility rules.
- Max message/chunk size, concurrent session quota, idle timeout, deadline and compression controls.

### 5.2 Message types

| Message | Purpose |
|---|---|
| `SessionStart` | Source, direction, MIME, content encoding, policy reference, processing mode |
| `SessionAccepted` | Negotiated limits, capabilities and effective policy |
| `ContentChunk` | Sequence number, offset, bytes, optional integrity metadata |
| `ContentEnd` | End of input and optional digest |
| `InspectionDecision` | HOLD, ALLOW, BLOCK, MODIFY, QUARANTINE, ERROR |
| `OutputChunk` | Approved or transformed bytes with output sequence |
| `OutputAck` | Application-level confirmation/credit for emitted output |
| `SessionAbort` | Client/server cancellation reason |
| `InspectionError` | Error class, retryability and effective failure action |
| `SessionComplete` | Terminal verdict, counters and audit reference |

`OutputAck` is distinct from transport delivery acknowledgement; it does **not** prove the destination consumed the bytes. Define precisely what client acknowledgement means.

### 5.3 Initial protobuf sketch (illustrative, not normative)

```protobuf
syntax = "proto3";
package ocip.v1alpha1;

service ContentInspection {
  rpc Inspect(stream ClientMessage) returns (stream ServerMessage);
}

enum Mode {
  MODE_UNSPECIFIED = 0;
  BUFFERED = 1;
  STREAMING = 2;
  OBSERVE = 3;
}

enum Action {
  ACTION_UNSPECIFIED = 0;
  HOLD = 1;
  ALLOW = 2;
  BLOCK = 3;
  MODIFY = 4;
  QUARANTINE = 5;
  ERROR = 6;
}

message SessionStart {
  string session_id = 1;
  Mode mode = 2;
  string source_type = 3;
  string content_type = 4;
  string policy_id = 5;
}
message ContentChunk {
  uint64 sequence = 1;
  uint64 offset = 2;
  bytes data = 3;
}
message ContentEnd { string sha256_hex = 1; }
message OutputChunk { uint64 sequence = 1; bytes data = 2; }
message InspectionDecision { Action action = 1; string reason_code = 2; }
message SessionComplete { Action final_action = 1; string audit_id = 2; }
message ClientMessage {
  oneof payload {
    SessionStart start = 1;
    ContentChunk chunk = 2;
    ContentEnd end = 3;
  }
}
message ServerMessage {
  oneof payload {
    InspectionDecision decision = 1;
    OutputChunk output = 2;
    SessionComplete complete = 3;
  }
}
```

Before implementation, add session acceptance, cancellation, error and acknowledgement messages; define ordering and terminal-state invariants. This sketch intentionally omits those details.

## 6. Session state machine

```mermaid
stateDiagram-v2
    [*] --> OPENING
    OPENING --> ACTIVE: SessionAccepted
    OPENING --> FAILED: Reject / timeout
    ACTIVE --> INPUT_ENDED: ContentEnd
    ACTIVE --> ABORTED: SessionAbort
    ACTIVE --> FAILED: Error
    INPUT_ENDED --> COMPLETED: Final decision and output drain
    INPUT_ENDED --> FAILED: Error
    COMPLETED --> [*]
    ABORTED --> [*]
    FAILED --> [*]
```

**Invariants:** One terminal outcome per session; monotonic sequence numbers; bounded outstanding bytes; no output after terminal completion; no unauthorized cross-tenant policy selection; no replay of already released bytes after reconnect.

## 7. Security and correctness requirements

### Mandatory
- Mutual TLS, certificate rotation, tenant isolation and least-privilege authorization.
- Configurable fail-open/fail-closed per source and policy; default to explicit configuration.
- No sensitive payloads in logs, metrics labels, traces or error messages.
- Hard limits on payload, pending output, concurrent sessions and detector execution time.
- Content-type and content-encoding handling; explicit unsupported-content behavior.
- Protection against decompression bombs, malformed framing and resource exhaustion.
- Fuzzing of protobuf handlers, stream state transitions and parsers.

### Streaming correctness
- Cross-chunk PII detection with lookbehind and encoding-aware boundaries.
- UTF-8, JSON and SSE output integrity; transformations must preserve format or reject safely.
- Detect and report partial-release blocking.
- Distinguish *transport delivered*, *client acknowledged* and *destination forwarded*.
- Define exact semantics of retries, reconnects, idempotency and session expiration.

## 8. Integration adapters

### Envoy `ext_proc` (first adapter)
Map Envoy request/response headers and bodies to OCIP sessions; translate decisions into Envoy mutations or immediate responses. Respect ext_proc processing modes, buffering and mutation restrictions. Do not assume all Envoy processing modes permit arbitrary streaming rewrite.

### ICAP compatibility (second adapter)
Implement REQMOD and RESPMOD translation, preserving preview and encapsulated HTTP semantics where possible. Document unsupported OCIP features and degraded behavior explicitly.

### Endpoint agents (later)
Windows WFP, Linux eBPF and macOS integrations remain separate projects. Agents must reconstruct usable plaintext application messages before submitting them; OCIP does not solve TLS key access or reassembly.

## 9. Open-source repository structure

```text
ocip/
├── api/proto/ocip/v1alpha1/
├── sdk/go/
├── cmd/ocip-server/
├── internal/session/
├── internal/transport/
├── internal/streaming/
├── internal/policy/
├── internal/transformation/
├── plugins/pii/
├── plugins/regex/
├── adapters/envoy-extproc/
├── adapters/icap/
├── examples/
├── tests/conformance/
├── tests/fuzz/
├── benchmarks/
├── docs/
│   ├── protocol.md
│   ├── architecture.md
│   ├── security-model.md
│   ├── compatibility.md
│   └── adr/
├── buf.yaml
├── go.mod
└── README.md
```

Keep public protobuf contracts and SDK interfaces independent from private DataLock implementation details. A detector interface can support StreamDLP, ClamAV, YARA or custom engines without requiring them as core dependencies.

## 10. Phased development plan

### Phase 0 — Specification and threat model (Week 1)
- [ ] Write problem statement, scope and comparison with ICAP/ext_proc.
- [ ] Define client/server trust boundaries and threat model.
- [ ] Specify message types, ordering, states and error taxonomy.
- [ ] Decide safe-release semantics and failure policy defaults.
- [ ] Create ADR-001 transport, ADR-002 modes, ADR-003 failure semantics.

**Exit criteria:** Reviewable protocol draft and testable invariants.

### Phase 1 — Core MVP (Weeks 2–3)
- [ ] Implement protobuf and generated Go stubs.
- [ ] Implement gRPC server and Go client SDK.
- [ ] Add session manager and bounded input buffer.
- [ ] Add regex/PII detector interface and reference detector.
- [ ] Implement BUFFERED allow/block/mask with full-output validation.
- [ ] Add mTLS, deadline handling and structured non-sensitive logging.
- [ ] Add integration tests and example client.

**Exit criteria:** End-to-end buffered inspection and redaction, deterministic failure behavior, reproducible test suite.

### Phase 2 — Safe streaming (Weeks 4–5)
- [ ] Implement chunk sequencing, flow control and backpressure.
- [ ] Implement safe-release/lookbehind strategy.
- [ ] Add STREAMING and OBSERVE modes.
- [ ] Add cancellation, partial-block reporting and output acknowledgement semantics.
- [ ] Add cross-chunk PII, UTF-8 and malformed-input tests.
- [ ] Measure latency, throughput and peak memory under load.

**Exit criteria:** No unapproved bytes released in configured strict streaming test scenarios; memory bounded under declared limits.

### Phase 3 — Envoy adapter and interoperability (Week 6)
- [ ] Implement Envoy ext_proc adapter.
- [ ] Test HTTP request and response inspection, block and rewrite.
- [ ] Document unsupported Envoy processing modes and fallbacks.
- [ ] Publish Docker Compose example with Envoy + OCIP server.
- [ ] Create black-box conformance tests and compatibility matrix.

**Exit criteria:** Demonstrable HTTP inspection through Envoy without modifying OCIP core.

### Phase 4 — ICAP and advanced content (Weeks 7–8)
- [ ] Implement ICAP REQMOD/RESPMOD adapter.
- [ ] Add SSE-aware parsing and redaction.
- [ ] Add gRPC message and WebSocket adapter design/prototypes.
- [ ] Add binary scanning integration hooks.
- [ ] Publish performance and security findings.

**Exit criteria:** Documented adapter interoperability and supported-feature matrix.

### Phase 5 — Production hardening (ongoing)
- [ ] Chaos tests for timeouts, disconnections, detector crashes and overload.
- [ ] Continuous fuzzing and property-based state-machine tests.
- [ ] OpenTelemetry metrics and tracing without payload leakage.
- [ ] Multi-tenant quotas and certificate rotation.
- [ ] Stable API/versioning policy, release process and security disclosure policy.

## 11. Initial GitHub backlog

| ID | Issue | Priority | Phase |
|---|---|---|---|
| OCIP-001 | Protocol specification v1alpha1 | P0 | 0 |
| OCIP-002 | Threat model and security invariants | P0 | 0 |
| OCIP-003 | Protobuf API + Buf validation | P0 | 1 |
| OCIP-004 | gRPC server skeleton | P0 | 1 |
| OCIP-005 | Go client SDK | P0 | 1 |
| OCIP-006 | Session state machine | P0 | 1 |
| OCIP-007 | Buffered inspection engine interface | P0 | 1 |
| OCIP-008 | Reference regex/PII detector | P0 | 1 |
| OCIP-009 | Allow/block/mask pipeline | P0 | 1 |
| OCIP-010 | mTLS and resource limits | P0 | 1 |
| OCIP-011 | Safe streaming + lookbehind | P0 | 2 |
| OCIP-012 | Flow control and cancellation | P0 | 2 |
| OCIP-013 | Cross-chunk correctness suite | P0 | 2 |
| OCIP-014 | Envoy ext_proc adapter | P1 | 3 |
| OCIP-015 | Conformance suite | P1 | 3 |
| OCIP-016 | ICAP compatibility adapter | P1 | 4 |
| OCIP-017 | SSE-aware transformer | P1 | 4 |
| OCIP-018 | Benchmark harness | P1 | 2–5 |
| OCIP-019 | Fuzzing + chaos suite | P1 | 5 |
| OCIP-020 | Versioning, releases, contributor guide | P1 | 5 |

## 12. Architecture Decision Records (proposed)

- **ADR-001 — gRPC/HTTP2 first:** Broad tooling and bidirectional streaming; future transports possible but not part of MVP.
- **ADR-002 — Protocol/engine separation:** OCIP transports inspection sessions and decisions; detector implementations are plugins.
- **ADR-003 — Buffered-first MVP:** Start with strong prevention semantics before incremental streaming output.
- **ADR-004 — Explicit failure modes:** Never silently treat inspection failures as clean content; define policy-controlled behavior.
- **ADR-005 — Adapters at the edge:** HTTP, SSE, ICAP, Envoy and endpoint-specific semantics stay outside the core protocol.
- **ADR-006 — No premature release:** Streaming output requires proven safe-release boundaries or a documented downgrade/failure path.

## 13. Test strategy and acceptance criteria

| Area | Tests | Acceptance |
|---|---|---|
| Protocol | State-machine/property tests | No invalid transition or duplicate terminal verdict |
| PII | Split patterns across chunks | No configured sensitive pattern escapes in strict mode |
| Encoding | UTF-8, JSON, SSE | Output valid or safely rejected |
| Resource control | Large bodies, slow client/server | Configured memory and concurrency limits respected |
| Security | Invalid cert, tenant mismatch | Rejected with no content processing |
| Failure | Timeout, disconnect, detector crash | Deterministic policy outcome and audit event |
| Envoy | REQ/RESP block and rewrite | End-to-end documented behavior |
| Performance | Small/large payload, concurrent streams | Baseline reported; SLOs set after measurement |

Avoid asserting arbitrary throughput or latency numbers before benchmarks. Measure p50/p95/p99 latency, bytes/sec, CPU, allocations, RSS, stream concurrency and transformation correctness.

## 14. Key risks and mitigations

| Risk | Mitigation |
|---|---|
| Sensitive bytes released before later block | Safe-release windows; buffered fallback; partial-block reporting |
| Unbounded stream memory | Credits, quotas, max pending bytes, backpressure |
| Payload corruption | Encoding-aware transforms and validation |
| Ambiguous retry semantics | Unique session IDs, terminal state, explicit no-replay rules |
| Envoy ext_proc behavior mismatch | Adapter-specific capability matrix and integration tests |
| Scope creep into full DLP product | Keep detector interface minimal and protocol-first |
| Protocol adoption risk | Publish clear spec, SDK, adapters, conformance tests and examples |

## 15. Definition of Done for public alpha

- [ ] Public spec and protobuf schema published under an open-source license.
- [ ] Go server and SDK build and pass CI.
- [ ] BUFFERED and STREAMING modes demonstrate documented safety guarantees.
- [ ] mTLS, deadlines, quotas and failure policies covered by tests.
- [ ] Envoy adapter demonstrates request/response inspection.
- [ ] Examples, benchmarks, threat model and limitations published.
- [ ] Conformance tests executable by third-party implementations.

## 16. Recommended next action

Start with **Phase 0** and the buffered MVP. Do not begin with an Envoy fork or endpoint TLS interception. First stabilize the normative session contract, safety invariants and minimal Go implementation. Once buffered inspection is correct, build streaming semantics and adapters independently.

### Reference projects
- Envoy: https://github.com/envoyproxy/envoy
- gRPC Go: https://github.com/grpc/grpc-go
- Buf: https://github.com/bufbuild/buf
- Zeek: https://github.com/zeek/zeek
- Hyperscan: https://github.com/intel/hyperscan
