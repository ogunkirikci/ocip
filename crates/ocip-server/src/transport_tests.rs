use std::future::ready;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::process::Command;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_util::rt::TokioIo;
use ocip_proto::v1alpha1::{
    Action, ContentChunk, ContentEnd, Direction, ErrorReason, InspectRequest, InspectResponse,
    OutputAck, ProcessingMode, SessionAccepted, SessionStart, StreamingOptions,
    content_inspection_service_client::ContentInspectionServiceClient, inspect_request,
    inspect_response,
};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::server::{Connected, TcpConnectInfo};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Request, Streaming};
use tower::service_fn;

use crate::{InspectionService, parse_grpc_timeout, session_timeout};

struct MemoryConnection(DuplexStream);

impl Connected for MemoryConnection {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        // Request::peer_certs expects this connection metadata type in Tonic.
        TcpConnectInfo {
            local_addr: None,
            remote_addr: None,
        }
    }
}

impl AsyncRead for MemoryConnection {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(context, buffer)
    }
}

impl AsyncWrite for MemoryConnection {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(context, bytes)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(context)
    }
}

struct MemoryHarness {
    client: ContentInspectionServiceClient<Channel>,
    acceptor: mpsc::Sender<io::Result<MemoryConnection>>,
    close: oneshot::Sender<()>,
    server: JoinHandle<Result<(), tonic::transport::Error>>,
}

async fn start() -> MemoryHarness {
    let certificates = tempfile::tempdir().unwrap();
    let generator =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/local/generate-certs.sh");
    assert!(
        Command::new("bash")
            .arg(generator)
            .arg(certificates.path())
            .status()
            .unwrap()
            .success()
    );
    let pem = |name: &str| std::fs::read(certificates.path().join(name)).unwrap();
    let ca = pem("ca.pem");
    let server_identity = Identity::from_pem(pem("server.pem"), pem("server.key"));
    let client_identity = Identity::from_pem(pem("client-a.pem"), pem("client-a.key"));

    let (client_io, server_io) = tokio::io::duplex(16_384);
    let (acceptor, accepted) = mpsc::channel(1);
    assert!(acceptor.send(Ok(MemoryConnection(server_io))).await.is_ok());
    let (close, closed) = oneshot::channel();
    let client_ca = Certificate::from_pem(ca.clone());
    let server = tokio::spawn(async move {
        InspectionService::local_demo()
            .unwrap()
            .serve_incoming(
                ReceiverStream::new(accepted),
                server_identity,
                client_ca,
                async move {
                    let _ = closed.await;
                },
            )
            .await
    });

    let mut client_io = Some(client_io);
    let connector = service_fn(move |_| {
        ready(client_io.take().map(TokioIo::new).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotConnected, "test connection already used")
        }))
    });
    let channel = Endpoint::from_static("https://localhost")
        .tls_config(
            ClientTlsConfig::new()
                .domain_name("localhost")
                .ca_certificate(Certificate::from_pem(ca))
                .identity(client_identity),
        )
        .unwrap()
        .connect_timeout(Duration::from_secs(2))
        .connect_with_connector(connector)
        .await
        .unwrap();
    MemoryHarness {
        client: ContentInspectionServiceClient::new(channel),
        acceptor,
        close,
        server,
    }
}

impl MemoryHarness {
    async fn open(
        &mut self,
        timeout: Duration,
    ) -> (
        mpsc::Sender<InspectRequest>,
        Streaming<InspectResponse>,
        SessionAccepted,
    ) {
        let (sender, mut output) = self
            .begin(timeout, "test-mask", ProcessingMode::Buffered, None)
            .await;
        let accepted = output.message().await.unwrap().unwrap().payload;
        let Some(inspect_response::Payload::Accepted(accepted)) = accepted else {
            panic!("session was not accepted");
        };
        (sender, output, accepted)
    }

    async fn begin(
        &mut self,
        timeout: Duration,
        policy: &str,
        mode: ProcessingMode,
        streaming: Option<StreamingOptions>,
    ) -> (mpsc::Sender<InspectRequest>, Streaming<InspectResponse>) {
        let (sender, inbound) = mpsc::channel(2);
        sender
            .send(request(inspect_request::Payload::Start(SessionStart {
                session_id: uuid::Uuid::new_v4().as_bytes().to_vec(),
                mode: mode as i32,
                direction: Direction::Request as i32,
                content_type: "text/plain".into(),
                content_encoding: "identity".into(),
                policy_ref: policy.into(),
                streaming,
            })))
            .await
            .unwrap();
        let mut rpc = Request::new(ReceiverStream::new(inbound));
        rpc.set_timeout(timeout);
        let output = self.client.inspect(rpc).await.unwrap().into_inner();
        (sender, output)
    }

    async fn stop(self) {
        drop(self.client);
        self.close.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), self.server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        drop(self.acceptor);
    }
}

#[tokio::test]
async fn buffered_modify_over_in_memory_mtls() {
    let mut harness = start().await;
    let (sender, mut output, accepted) = harness.open(Duration::from_secs(3)).await;
    assert_eq!(accepted.policy_version, "demo-v1");
    assert_eq!(accepted.limits.unwrap().session_timeout_ms, 2_000);

    for (sequence, data) in [[b'a', 0xc3], [0xa9, b'b']].into_iter().enumerate() {
        sender
            .send(request(inspect_request::Payload::Chunk(ContentChunk {
                sequence: sequence as u64,
                offset: (sequence * 2) as u64,
                data: data.to_vec(),
            })))
            .await
            .unwrap();
    }
    sender
        .send(request(inspect_request::Payload::End(ContentEnd {})))
        .await
        .unwrap();
    drop(sender);

    let chunk = output.message().await.unwrap().unwrap().payload;
    let Some(inspect_response::Payload::Output(chunk)) = chunk else {
        panic!("masked output was not delivered");
    };
    assert_eq!(chunk.sequence, 0);
    assert_eq!(chunk.data.as_slice(), b"aXb");
    let terminal = output.message().await.unwrap().unwrap().payload;
    let Some(inspect_response::Payload::Complete(terminal)) = terminal else {
        panic!("terminal result was not delivered");
    };
    assert_eq!(terminal.action, Action::Modify as i32);
    assert_eq!(terminal.output_bytes, Some(3));
    assert!(output.message().await.unwrap().is_none());
    drop(output);
    harness.stop().await;
}

#[tokio::test]
async fn caller_deadline_ends_an_already_accepted_mtls_stream() {
    let mut harness = start().await;
    let (sender, mut output, accepted) = harness.open(Duration::from_millis(200)).await;
    assert_eq!(accepted.limits.unwrap().session_timeout_ms, 200);

    let status = output.message().await.unwrap_err();
    assert_eq!(status.code(), Code::DeadlineExceeded);
    assert_eq!(
        status
            .metadata()
            .get("ocip-error-reason")
            .unwrap()
            .to_str()
            .unwrap(),
        "SESSION_DEADLINE"
    );
    drop((sender, output));
    harness.stop().await;
}

#[test]
fn parses_timeout_units_and_rejects_malformed_values() {
    for (value, expected) in [
        ("1H", Duration::from_secs(3_600)),
        ("2M", Duration::from_secs(120)),
        ("3S", Duration::from_secs(3)),
        ("000004m", Duration::from_millis(4)),
        ("5u", Duration::from_micros(5)),
        ("6n", Duration::from_nanos(6)),
        ("99999999H", Duration::from_secs(359_999_996_400)),
        ("0n", Duration::ZERO),
    ] {
        assert_eq!(
            parse_grpc_timeout(value.as_bytes()),
            Some(expected),
            "{value}"
        );
    }
    for value in [
        "",
        "m",
        "1",
        "+1m",
        "-1m",
        "1m ",
        "1s",
        "123456789n",
        "1m,2m",
    ] {
        assert_eq!(parse_grpc_timeout(value.as_bytes()), None, "{value}");
    }
}

#[test]
fn caps_long_timeouts_and_rejects_duplicate_headers() {
    let mut headers = MetadataMap::new();
    assert_eq!(
        session_timeout(&headers, crate::SESSION_TIMEOUT_MS).unwrap(),
        Duration::from_secs(2)
    );
    headers.insert("grpc-timeout", MetadataValue::from_static("99999999H"));
    assert_eq!(
        session_timeout(&headers, crate::SESSION_TIMEOUT_MS).unwrap(),
        Duration::from_secs(2)
    );
    headers.append("grpc-timeout", MetadataValue::from_static("200m"));
    assert_eq!(
        session_timeout(&headers, crate::SESSION_TIMEOUT_MS)
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
}

fn request(payload: inspect_request::Payload) -> InspectRequest {
    InspectRequest {
        payload: Some(payload),
    }
}

fn streaming_offer(allow_buffered_fallback: bool) -> Option<StreamingOptions> {
    Some(StreamingOptions {
        initial_output_credit_bytes: 4,
        allow_buffered_fallback,
    })
}

async fn next_payload(stream: &mut Streaming<InspectResponse>) -> inspect_response::Payload {
    stream.message().await.unwrap().unwrap().payload.unwrap()
}

async fn send_payload(sender: &mpsc::Sender<InspectRequest>, payload: inspect_request::Payload) {
    sender.send(request(payload)).await.unwrap();
}

async fn send_chunk(
    sender: &mpsc::Sender<InspectRequest>,
    sequence: u64,
    offset: u64,
    data: &[u8],
) {
    send_payload(
        sender,
        inspect_request::Payload::Chunk(ContentChunk {
            sequence,
            offset,
            data: data.to_vec(),
        }),
    )
    .await;
}

async fn expect_output(stream: &mut Streaming<InspectResponse>, sequence: u64, bytes: &[u8]) {
    let inspect_response::Payload::Output(chunk) = next_payload(stream).await else {
        panic!("expected output");
    };
    assert_eq!(chunk.sequence, sequence);
    assert_eq!(chunk.data, bytes);
}

async fn expect_input_credit(stream: &mut Streaming<InspectResponse>, bytes: u64, chunks: u64) {
    let inspect_response::Payload::InputCredit(credit) = next_payload(stream).await else {
        panic!("expected input credit");
    };
    assert_eq!(
        (credit.consumed_bytes, credit.consumed_chunks),
        (bytes, chunks)
    );
}

#[tokio::test]
async fn streaming_masks_before_content_end_and_resumes_with_ack_after_end() {
    let mut harness = start().await;
    let (send, mut output) = harness
        .begin(
            Duration::from_secs(3),
            "test-mask",
            ProcessingMode::Streaming,
            streaming_offer(false),
        )
        .await;
    let inspect_response::Payload::Accepted(accepted) = next_payload(&mut output).await else {
        panic!("expected streaming acceptance");
    };
    assert_eq!(accepted.mode, ProcessingMode::Streaming as i32);
    let limits = accepted.streaming.unwrap();
    assert_eq!(limits.initial_output_credit_bytes, 4);
    assert_eq!(limits.initial_input_credit_bytes, 1_024);
    assert_eq!(limits.initial_input_credit_chunks, 1);
    assert_eq!(limits.max_lookahead_bytes, 3);

    send_chunk(&send, 0, 0, b"abc\xc3").await;
    expect_output(&mut output, 0, b"abc").await;
    expect_input_credit(&mut output, 4, 1).await;
    send_chunk(&send, 1, 4, b"\xa9qrst").await;
    expect_output(&mut output, 1, b"X").await;
    send_payload(&send, inspect_request::Payload::End(ContentEnd {})).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(15), output.message())
            .await
            .is_err()
    );
    send_payload(
        &send,
        inspect_request::Payload::OutputAck(OutputAck { output_bytes: 4 }),
    )
    .await;
    expect_output(&mut output, 2, b"qrst").await;

    let inspect_response::Payload::Complete(terminal) = next_payload(&mut output).await else {
        panic!("expected terminal without the last ACK");
    };
    assert_eq!(terminal.action, Action::Modify as i32);
    assert_eq!(terminal.output_bytes, Some(8));
    assert!(output.message().await.unwrap().is_none());
    drop((send, output));
    harness.stop().await;
}

#[tokio::test]
async fn streaming_never_splits_an_output_scalar_to_use_remaining_credit() {
    let mut harness = start().await;
    let (send, mut output) = harness
        .begin(
            Duration::from_secs(3),
            "test-allow",
            ProcessingMode::Streaming,
            streaming_offer(false),
        )
        .await;
    assert!(matches!(
        next_payload(&mut output).await,
        inspect_response::Payload::Accepted(_)
    ));
    send_chunk(&send, 0, 0, "a🦀".as_bytes()).await;
    expect_output(&mut output, 0, b"a").await;
    send_payload(
        &send,
        inspect_request::Payload::OutputAck(OutputAck { output_bytes: 1 }),
    )
    .await;
    expect_output(&mut output, 1, "🦀".as_bytes()).await;
    expect_input_credit(&mut output, 5, 1).await;
    send_payload(&send, inspect_request::Payload::End(ContentEnd {})).await;
    let inspect_response::Payload::Complete(terminal) = next_payload(&mut output).await else {
        panic!("expected terminal");
    };
    assert_eq!(terminal.action, Action::Allow as i32);
    assert_eq!(terminal.output_bytes, Some(5));
    assert!(output.message().await.unwrap().is_none());
    drop((send, output));
    harness.stop().await;
}

#[tokio::test]
async fn atomic_block_policy_falls_back_only_when_requested() {
    let mut harness = start().await;
    let (send, mut output) = harness
        .begin(
            Duration::from_secs(3),
            "test-block",
            ProcessingMode::Streaming,
            streaming_offer(false),
        )
        .await;
    let status = output.message().await.unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(status.message(), "UNSUPPORTED_PROFILE");
    drop((send, output));

    let (send, mut output) = harness
        .begin(
            Duration::from_secs(3),
            "test-block",
            ProcessingMode::Streaming,
            streaming_offer(true),
        )
        .await;
    let inspect_response::Payload::Accepted(accepted) = next_payload(&mut output).await else {
        panic!("expected buffered acceptance");
    };
    assert_eq!(accepted.mode, ProcessingMode::Buffered as i32);
    assert!(accepted.streaming.is_none());
    let inspect_response::Payload::Complete(terminal) = next_payload(&mut output).await else {
        panic!("expected block without output");
    };
    assert_eq!(terminal.action, Action::Block as i32);
    assert!(terminal.output_bytes.is_none());
    assert!(output.message().await.unwrap().is_none());
    drop((send, output));
    harness.stop().await;
}

#[tokio::test]
async fn streaming_rejects_mid_chunk_ack_and_premature_half_close() {
    let mut harness = start().await;
    for invalid in [Some(2), None] {
        let (send, mut output) = harness
            .begin(
                Duration::from_secs(3),
                "test-allow",
                ProcessingMode::Streaming,
                streaming_offer(false),
            )
            .await;
        assert!(matches!(
            next_payload(&mut output).await,
            inspect_response::Payload::Accepted(_)
        ));
        send_chunk(&send, 0, 0, b"abcde").await;
        expect_output(&mut output, 0, b"abcd").await;
        if let Some(output_bytes) = invalid {
            send_payload(
                &send,
                inspect_request::Payload::OutputAck(OutputAck { output_bytes }),
            )
            .await;
        }
        drop(send);
        let error = output.message().await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(error.message(), "PROTOCOL_VIOLATION");
    }
    harness.stop().await;
}

#[tokio::test]
async fn streaming_enforces_the_input_window_and_reads_abort_while_output_is_stalled() {
    let mut harness = start().await;
    for abort in [false, true] {
        let (send, mut output) = harness
            .begin(
                Duration::from_secs(3),
                "test-allow",
                ProcessingMode::Streaming,
                streaming_offer(false),
            )
            .await;
        assert!(matches!(
            next_payload(&mut output).await,
            inspect_response::Payload::Accepted(_)
        ));
        send_chunk(&send, 0, 0, b"abcde").await;
        expect_output(&mut output, 0, b"abcd").await;
        if abort {
            send_payload(&send, inspect_request::Payload::Abort(Default::default())).await;
        } else {
            send_chunk(&send, 1, 5, b"f").await;
        }
        let error = output.message().await.unwrap_err();
        assert_eq!(
            error.code(),
            if abort {
                Code::Cancelled
            } else {
                Code::InvalidArgument
            }
        );
    }
    harness.stop().await;
}

#[tokio::test]
async fn streaming_invalid_final_utf8_returns_error_after_the_committed_prefix() {
    let mut harness = start().await;
    let (send, mut output) = harness
        .begin(
            Duration::from_secs(3),
            "test-mask",
            ProcessingMode::Streaming,
            streaming_offer(false),
        )
        .await;
    assert!(matches!(
        next_payload(&mut output).await,
        inspect_response::Payload::Accepted(_)
    ));
    send_chunk(&send, 0, 0, b"safe\xc3").await;
    expect_output(&mut output, 0, b"safe").await;
    expect_input_credit(&mut output, 5, 1).await;
    send_payload(&send, inspect_request::Payload::End(ContentEnd {})).await;
    let inspect_response::Payload::Complete(terminal) = next_payload(&mut output).await else {
        panic!("expected a terminal content error");
    };
    assert_eq!(terminal.action, Action::Error as i32);
    assert_eq!(terminal.error_reason, ErrorReason::InvalidContent as i32);
    assert!(output.message().await.unwrap().is_none());
    drop((send, output));
    harness.stop().await;
}

#[tokio::test]
async fn streaming_block_reports_the_handed_off_prefix_without_waiting_for_credit() {
    let mut harness = start().await;
    for prefix_was_sent in [false, true] {
        let (send, mut output) = harness
            .begin(
                Duration::from_secs(3),
                "test-stream-block",
                ProcessingMode::Streaming,
                streaming_offer(false),
            )
            .await;
        assert!(matches!(
            next_payload(&mut output).await,
            inspect_response::Payload::Accepted(_)
        ));
        let sent_output_bytes = if prefix_was_sent {
            send_chunk(&send, 0, 0, b"safe\xc3").await;
            expect_output(&mut output, 0, b"safe").await;
            expect_input_credit(&mut output, 5, 1).await;
            // All output credit is still in use. The next chunk completes the match.
            send_chunk(&send, 1, 5, b"\xa9hidden").await;
            4
        } else {
            send_chunk(&send, 0, 0, "discardé".as_bytes()).await;
            0
        };
        let inspect_response::Payload::Complete(terminal) = next_payload(&mut output).await else {
            panic!("expected block without more output or ACK");
        };
        assert_eq!(terminal.action, Action::Block as i32);
        assert!(terminal.output_bytes.is_none());
        let evidence = terminal.streaming_block.unwrap();
        assert_eq!(evidence.sent_output_bytes, sent_output_bytes);
        assert_eq!(evidence.partial_output_possible, prefix_was_sent);
        assert!(output.message().await.unwrap().is_none());
        drop((send, output));
    }
    harness.stop().await;
}

#[tokio::test]
async fn observe_reports_hypothetical_decisions_without_emitting_content() {
    let mut harness = start().await;
    for (policy, body, observed, error) in [
        (
            "test-allow",
            b"plain".as_slice(),
            Some(Action::Allow),
            ErrorReason::Unspecified,
        ),
        (
            "test-block",
            b"held".as_slice(),
            Some(Action::Block),
            ErrorReason::Unspecified,
        ),
        (
            "test-mask",
            "aéb".as_bytes(),
            Some(Action::Modify),
            ErrorReason::Unspecified,
        ),
        (
            "test-mask",
            b"\xc3".as_slice(),
            None,
            ErrorReason::InvalidContent,
        ),
    ] {
        let (send, mut responses) = harness
            .begin(
                Duration::from_secs(3),
                policy,
                ProcessingMode::Observe,
                None,
            )
            .await;
        let inspect_response::Payload::Accepted(accepted) = next_payload(&mut responses).await
        else {
            panic!("expected an observation acceptance");
        };
        assert_eq!(accepted.mode, ProcessingMode::Observe as i32);
        assert_eq!(accepted.limits.unwrap().max_output_bytes, 0);
        assert!(accepted.streaming.is_none());
        send_chunk(&send, 0, 0, body).await;
        send_payload(&send, inspect_request::Payload::End(ContentEnd {})).await;
        drop(send);
        let inspect_response::Payload::Complete(terminal) = next_payload(&mut responses).await
        else {
            panic!("observation must finish without an output chunk");
        };
        let action = if observed.is_some() {
            Action::Allow
        } else {
            Action::Error
        };
        assert_eq!(terminal.action, action as i32);
        assert_eq!(
            terminal.observed_action,
            observed.map(|action| action as i32)
        );
        assert_eq!(terminal.error_reason, error as i32);
        assert!(terminal.output_bytes.is_none());
        assert!(responses.message().await.unwrap().is_none());
    }
    harness.stop().await;
}

#[tokio::test]
async fn observe_quota_exhaustion_does_not_consume_buffered_session_slots() {
    let mut harness = start().await;
    let timeout = Duration::from_secs(3);
    let (observe_send, mut observe) = harness
        .begin(timeout, "test-allow", ProcessingMode::Observe, None)
        .await;
    assert!(matches!(
        next_payload(&mut observe).await,
        inspect_response::Payload::Accepted(_)
    ));

    let (excess_send, mut excess) = harness
        .begin(timeout, "test-allow", ProcessingMode::Observe, None)
        .await;
    let error = excess.message().await.unwrap_err();
    assert_eq!(error.code(), Code::ResourceExhausted);
    assert_eq!(error.message(), "TENANT_QUOTA");
    drop((excess_send, excess));

    // The same certificate can still reserve both normal session slots.
    let (first_send, first, _) = harness.open(timeout).await;
    let (second_send, second, _) = harness.open(timeout).await;
    drop((
        observe_send,
        observe,
        first_send,
        first,
        second_send,
        second,
    ));
    harness.stop().await;
}
