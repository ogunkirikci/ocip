use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use ocip_proto::v1alpha1::{
    SessionLimits, StreamingLimits,
    content_inspection_service_client::ContentInspectionServiceClient,
    content_inspection_service_server::{ContentInspectionService, ContentInspectionServiceServer},
};
use tokio_stream::Stream;
use tonic::{Response, Status};

use super::*;

#[derive(Clone, Copy)]
enum Peer {
    Complete,
    BadOutput,
    OverCredit,
    BadCredit,
    BadTerminal,
    FailedTrailers,
    ExtraAfterTerminal,
    Block(StreamingBlock),
}

#[tonic::async_trait]
impl ContentInspectionService for Peer {
    type InspectStream = Pin<Box<dyn Stream<Item = Result<InspectResponse, Status>> + Send>>;

    async fn preview_file(
        &self,
        _: Request<ocip_proto::v1alpha1::PreviewFileRequest>,
    ) -> Result<Response<ocip_proto::v1alpha1::PreviewFileResponse>, Status> {
        Err(Status::unimplemented("streaming fixture"))
    }

    async fn inspect_retained_file(
        &self,
        _: Request<ocip_proto::v1alpha1::InspectRetainedFileRequest>,
    ) -> Result<Response<ocip_proto::v1alpha1::InspectRetainedFileResponse>, Status> {
        Err(Status::unimplemented("streaming fixture"))
    }

    async fn inspect(
        &self,
        request: Request<Streaming<InspectRequest>>,
    ) -> Result<Response<Self::InspectStream>, Status> {
        let mut inbound = request.into_inner();
        let peer = *self;
        let outbound = async_stream::try_stream! {
            let RequestPayload::Start(offer) = next(&mut inbound).await else {
                panic!("expected a streaming offer");
            };
            assert_eq!(offer.mode, ProcessingMode::Streaming as i32);
            assert_eq!(offer.policy_ref, "test-mask");
            assert_eq!(offer.streaming.unwrap().initial_output_credit_bytes, 4);
            yield response(ResponsePayload::Accepted(SessionAccepted {
                mode: ProcessingMode::Streaming as i32,
                policy_version: "fixture".into(),
                limits: Some(SessionLimits {
                    max_chunk_bytes: 16,
                    max_input_bytes: 16,
                    max_output_bytes: 16,
                    idle_timeout_ms: 250,
                    session_timeout_ms: 1000,
                }),
                streaming: Some(StreamingLimits {
                    max_lookahead_bytes: 3,
                    initial_output_credit_bytes: 4,
                    initial_input_credit_bytes: 4,
                    initial_input_credit_chunks: 1,
                    original_on_allow: false,
                }),
            }));
            let RequestPayload::Chunk(chunk) = next(&mut inbound).await else {
                panic!("expected the first input chunk");
            };
            assert_eq!((chunk.sequence, chunk.offset), (0, 0));
            assert_eq!(chunk.data, "aéb".as_bytes());
            match peer {
                Peer::BadOutput => {
                    yield response(ResponsePayload::Output(OutputChunk {
                        sequence: 0,
                        data: vec![0xc3],
                    }));
                    return;
                }
                Peer::OverCredit => {
                    yield response(ResponsePayload::Output(OutputChunk {
                        sequence: 0,
                        data: b"12345".to_vec(),
                    }));
                    return;
                }
                Peer::BadCredit => {
                    yield response(ResponsePayload::InputCredit(InputCredit {
                        consumed_bytes: 4,
                        consumed_chunks: 2,
                    }));
                    return;
                }
                Peer::Block(block) => {
                    yield response(ResponsePayload::Output(OutputChunk {
                        sequence: 0,
                        data: b"safe".to_vec(),
                    }));
                    yield response(ResponsePayload::Complete(SessionComplete {
                        action: Action::Block as i32,
                        error_reason: ErrorReason::Unspecified as i32,
                        output_bytes: None,
                        audit_id: vec![3; 16],
                        streaming_block: Some(block),
                        observed_action: None,
                    }));
                    return;
                }
                _ => {}
            }
            yield response(ResponsePayload::Output(OutputChunk { sequence: 0, data: b"aX".to_vec() }));
            let RequestPayload::OutputAck(ack) = next(&mut inbound).await else {
                panic!("client must accept the first output before it can send more input");
            };
            assert_eq!(ack.output_bytes, 2);
            yield response(ResponsePayload::InputCredit(InputCredit { consumed_bytes: 4, consumed_chunks: 1 }));
            assert!(matches!(next(&mut inbound).await, RequestPayload::End(_)));
            yield response(ResponsePayload::Output(OutputChunk { sequence: 1, data: b"b".to_vec() }));
            let output_bytes = if matches!(peer, Peer::BadTerminal) { 4 } else { 3 };
            yield response(ResponsePayload::Complete(SessionComplete {
                action: Action::Modify as i32,
                error_reason: ErrorReason::Unspecified as i32,
                output_bytes: Some(output_bytes),
                audit_id: vec![1; 16],
                streaming_block: None,
                observed_action: None,
            }));
            if matches!(peer, Peer::FailedTrailers) {
                Err(Status::aborted("transport failed after terminal"))?;
            }
            if matches!(peer, Peer::ExtraAfterTerminal) {
                yield response(ResponsePayload::Output(OutputChunk { sequence: 2, data: b"!".to_vec() }));
            }
        };
        Ok(Response::new(Box::pin(outbound)))
    }
}

fn response(payload: ResponsePayload) -> InspectResponse {
    InspectResponse {
        payload: Some(payload),
    }
}

#[tokio::test]
async fn reports_streaming_block_with_the_verified_released_prefix() {
    let evidence = StreamingBlock {
        sent_output_bytes: 4,
        partial_output_possible: true,
    };
    let mut output = Vec::new();
    let outcome = run(Peer::Block(evidence), &mut output).await.unwrap();
    assert_eq!(outcome.decision, StreamingDecision::Block);
    assert_eq!(outcome.block, Some(evidence));
    assert_eq!(outcome.output_bytes, 4);
    assert_eq!(output, b"safe");
}

#[tokio::test]
async fn rejects_inconsistent_streaming_block_evidence() {
    for evidence in [
        StreamingBlock {
            sent_output_bytes: 3,
            partial_output_possible: true,
        },
        StreamingBlock {
            sent_output_bytes: 4,
            partial_output_possible: false,
        },
    ] {
        let mut output = Vec::new();
        let error = run(Peer::Block(evidence), &mut output).await.unwrap_err();
        assert!(matches!(
            error.kind,
            StreamingFailureKind::Session(ClientError::Protocol)
        ));
        assert_eq!(error.released_output_bytes, 4);
    }
}

async fn next(inbound: &mut Streaming<InspectRequest>) -> RequestPayload {
    inbound.message().await.unwrap().unwrap().payload.unwrap()
}

async fn run(peer: Peer, output: impl AsyncWrite) -> Result<StreamingOutcome, StreamingFailure> {
    let options = StreamingOptions {
        output_window_bytes: 4,
        allow_buffered_fallback: false,
    };
    let (sender, request) = prepare(
        "test-mask",
        Direction::Request,
        options,
        "text/plain",
        DEADLINE,
        false,
    )
    .unwrap();
    let mut client = ContentInspectionServiceClient::new(ContentInspectionServiceServer::new(peer));
    let responses = client.inspect(request).await.unwrap().into_inner();
    let mut progress = Progress::default();
    let result = tokio::time::timeout(
        Duration::from_millis(500),
        transfer(
            sender,
            responses,
            "aéb".as_bytes(),
            output,
            options,
            StreamProfile::Text,
            &mut progress,
        ),
    )
    .await;
    progress.finish(result).map(|(mode, outcome)| {
        assert_eq!(mode, ProcessingMode::Streaming);
        outcome
    })
}

#[tokio::test]
async fn streams_output_and_checks_terminal_after_content_end() {
    let mut output = Vec::new();
    let result = run(Peer::Complete, &mut output).await.unwrap();
    assert_eq!(
        result,
        StreamingOutcome {
            decision: StreamingDecision::Modify,
            output_bytes: 3,
            audit_id: [1; 16],
            block: None,
        }
    );
    assert_eq!(output, b"aXb");
}

#[tokio::test]
async fn rejects_invalid_output_and_credit_before_writing() {
    for peer in [Peer::BadOutput, Peer::OverCredit, Peer::BadCredit] {
        let mut output = Vec::new();
        let error = run(peer, &mut output).await.unwrap_err();
        assert!(matches!(
            error.kind,
            StreamingFailureKind::Session(ClientError::Protocol)
        ));
        assert_eq!(error.released_output_bytes, 0);
        assert!(output.is_empty());
    }
}

#[tokio::test]
async fn preserves_released_count_when_terminal_or_trailers_fail() {
    for (peer, expected) in [
        (Peer::BadTerminal, ClientError::Protocol),
        (
            Peer::FailedTrailers,
            ClientError::Indeterminate {
                code: Code::Aborted,
            },
        ),
        (Peer::ExtraAfterTerminal, ClientError::Protocol),
    ] {
        let mut output = Vec::new();
        let error = run(peer, &mut output).await.unwrap_err();
        match error.kind {
            StreamingFailureKind::Session(error) => assert_eq!(error, expected),
            error => panic!("unexpected {error:?}"),
        }
        assert_eq!(error.released_output_bytes, 3);
        assert_eq!(output, b"aXb");
    }
}

struct PartialWriter {
    first: bool,
    stall: bool,
}

impl AsyncWrite for PartialWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.first {
            self.first = false;
            return Poll::Ready(Ok(bytes.len().min(1)));
        }
        if self.stall {
            Poll::Pending
        } else {
            Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()))
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn counts_partial_writes_even_when_the_writer_errors_or_stalls() {
    for stall in [false, true] {
        let error = run(Peer::Complete, PartialWriter { first: true, stall })
            .await
            .unwrap_err();
        if stall {
            assert!(matches!(
                error.kind,
                StreamingFailureKind::Session(ClientError::Timeout)
            ));
        } else {
            let StreamingFailureKind::Output(error) = error.kind else {
                panic!("expected an output failure");
            };
            assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        }
        assert_eq!(error.released_output_bytes, 1);
    }
}

#[derive(Clone, Copy)]
struct BufferedPeer {
    decision: StreamingDecision,
    expects_fallback: bool,
    fail_trailers: bool,
}

#[tonic::async_trait]
impl ContentInspectionService for BufferedPeer {
    type InspectStream = Pin<Box<dyn Stream<Item = Result<InspectResponse, Status>> + Send>>;

    async fn preview_file(
        &self,
        _: Request<ocip_proto::v1alpha1::PreviewFileRequest>,
    ) -> Result<Response<ocip_proto::v1alpha1::PreviewFileResponse>, Status> {
        Err(Status::unimplemented("streaming fixture"))
    }

    async fn inspect_retained_file(
        &self,
        _: Request<ocip_proto::v1alpha1::InspectRetainedFileRequest>,
    ) -> Result<Response<ocip_proto::v1alpha1::InspectRetainedFileResponse>, Status> {
        Err(Status::unimplemented("streaming fixture"))
    }

    async fn inspect(
        &self,
        request: Request<Streaming<InspectRequest>>,
    ) -> Result<Response<Self::InspectStream>, Status> {
        let mut inbound = request.into_inner();
        let peer = *self;
        let outbound = async_stream::try_stream! {
            let RequestPayload::Start(offer) = next(&mut inbound).await else {
                panic!("expected an opening request");
            };
            assert_eq!(offer.mode, ProcessingMode::Streaming as i32);
            assert_eq!(offer.streaming.unwrap().allow_buffered_fallback, peer.expects_fallback);
            yield response(ResponsePayload::Accepted(SessionAccepted {
                mode: ProcessingMode::Buffered as i32,
                policy_version: "buffered".into(),
                limits: Some(SessionLimits {
                    max_chunk_bytes: 2,
                    max_input_bytes: 4,
                    max_output_bytes: 4,
                    idle_timeout_ms: 250,
                    session_timeout_ms: 1000,
                }),
                streaming: None,
            }));
            let (action, size) = if peer.decision == StreamingDecision::Block {
                // No input is needed for an atomic block.
                (Action::Block, None)
            } else {
                for (sequence, data) in "aéb".as_bytes().chunks(2).enumerate() {
                    let RequestPayload::Chunk(chunk) = next(&mut inbound).await else {
                        panic!("expected a buffered input chunk");
                    };
                    assert_eq!((chunk.sequence, chunk.offset), (sequence as u64, sequence as u64 * 2));
                    assert_eq!(chunk.data, data);
                }
                assert!(matches!(next(&mut inbound).await, RequestPayload::End(_)));
                assert!(inbound.message().await.unwrap().is_none());
                if peer.decision == StreamingDecision::Modify {
                    // Buffered output can split a UTF-8 scalar across wire chunks.
                    for (sequence, data) in "é!".as_bytes().iter().enumerate() {
                        yield response(ResponsePayload::Output(OutputChunk {
                            sequence: sequence as u64,
                            data: vec![*data],
                        }));
                    }
                    (Action::Modify, Some(3))
                } else {
                    (Action::Allow, None)
                }
            };
            yield response(ResponsePayload::Complete(SessionComplete {
                action: action as i32,
                error_reason: ErrorReason::Unspecified as i32,
                output_bytes: size,
                audit_id: vec![2; 16],
                streaming_block: None,
                observed_action: None,
            }));
            if peer.fail_trailers {
                Err(Status::aborted("failed after terminal"))?;
            }
        };
        Ok(Response::new(Box::pin(outbound)))
    }
}

async fn run_buffered_offer(
    peer: BufferedPeer,
    input: impl AsyncRead,
    output: impl AsyncWrite,
) -> Result<(ProcessingMode, StreamingOutcome), StreamingFailure> {
    let options = StreamingOptions {
        output_window_bytes: 4,
        allow_buffered_fallback: peer.expects_fallback,
    };
    let (sender, request) = prepare(
        "policy",
        Direction::Request,
        options,
        "text/plain",
        DEADLINE,
        false,
    )
    .unwrap();
    let mut client = ContentInspectionServiceClient::new(ContentInspectionServiceServer::new(peer));
    let responses = client.inspect(request).await.unwrap().into_inner();
    let mut progress = Progress::default();
    let result = tokio::time::timeout(
        Duration::from_millis(500),
        transfer(
            sender,
            responses,
            input,
            output,
            options,
            StreamProfile::Text,
            &mut progress,
        ),
    )
    .await;
    progress.finish(result)
}

#[tokio::test]
async fn opted_in_buffered_fallback_returns_original_or_modified_output() {
    for (decision, bytes) in [
        (StreamingDecision::Allow, "aéb".as_bytes()),
        (StreamingDecision::Modify, "é!".as_bytes()),
    ] {
        let mut output = Vec::new();
        let (mode, outcome) = run_buffered_offer(
            BufferedPeer {
                decision,
                expects_fallback: true,
                fail_trailers: false,
            },
            "aéb".as_bytes(),
            &mut output,
        )
        .await
        .unwrap();
        assert_eq!(mode, ProcessingMode::Buffered);
        assert_eq!(outcome.decision, decision);
        assert_eq!(outcome.audit_id, [2; 16]);
        assert_eq!(outcome.output_bytes, bytes.len() as u64);
        assert_eq!(output, bytes);
    }
}

struct Unreadable;

impl AsyncRead for Unreadable {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        panic!("an already available early block must take precedence over reading input");
    }
}

#[tokio::test]
async fn opted_in_atomic_block_completes_without_reading_input() {
    let mut output = Vec::new();
    let (mode, outcome) = run_buffered_offer(
        BufferedPeer {
            decision: StreamingDecision::Block,
            expects_fallback: true,
            fail_trailers: false,
        },
        Unreadable,
        &mut output,
    )
    .await
    .unwrap();
    assert_eq!(mode, ProcessingMode::Buffered);
    assert_eq!(outcome.decision, StreamingDecision::Block);
    assert_eq!(outcome.output_bytes, 0);
    assert!(output.is_empty());
}

#[tokio::test]
async fn refuses_an_unrequested_buffered_fallback_without_reading_input() {
    let mut output = Vec::new();
    let error = run_buffered_offer(
        BufferedPeer {
            decision: StreamingDecision::Block,
            expects_fallback: false,
            fail_trailers: false,
        },
        Unreadable,
        &mut output,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error.kind,
        StreamingFailureKind::Session(ClientError::Protocol)
    ));
    assert_eq!(error.released_output_bytes, 0);
    assert!(output.is_empty());
}

#[tokio::test]
async fn buffered_fallback_keeps_output_private_until_successful_trailers() {
    let mut output = Vec::new();
    let error = run_buffered_offer(
        BufferedPeer {
            decision: StreamingDecision::Modify,
            expects_fallback: true,
            fail_trailers: true,
        },
        "aéb".as_bytes(),
        &mut output,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        error.kind,
        StreamingFailureKind::Session(ClientError::Indeterminate {
            code: Code::Aborted
        }),
    ));
    assert_eq!(error.released_output_bytes, 0);
    assert!(output.is_empty());
}
