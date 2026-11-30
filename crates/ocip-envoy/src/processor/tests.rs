use std::{collections::VecDeque, sync::Mutex, time::Duration};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use super::*;
use crate::envoy::{
    config::core::v3::HeaderMap,
    service::ext_proc::v3::{
        ProtocolConfiguration, external_processor_client::ExternalProcessorClient,
    },
};

struct ExpectedCall {
    direction: Direction,
    policy: &'static str,
    body: &'static [u8],
    result: Result<Outcome, ClientError>,
}

#[derive(Clone)]
struct ScriptedInspector(Arc<Mutex<VecDeque<ExpectedCall>>>);

#[tonic::async_trait]
impl Inspector for ScriptedInspector {
    async fn inspect(
        &mut self,
        body: &[u8],
        _: &str,
        policy: &str,
        direction: Direction,
    ) -> Result<Outcome, ClientError> {
        let call = self
            .0
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected OCIP call");
        assert_eq!(
            (direction, policy, body),
            (call.direction, call.policy, call.body)
        );
        call.result
    }
}

struct Stream {
    send: mpsc::Sender<ProcessingRequest>,
    receive: Streaming<ProcessingResponse>,
    inspector: ScriptedInspector,
}

impl Stream {
    async fn open(calls: Vec<ExpectedCall>) -> Self {
        let inspector = ScriptedInspector(Arc::new(Mutex::new(calls.into())));
        let (send, receive) = mpsc::channel(1);
        let processor = BufferedProcessor {
            inspector: inspector.clone(),
            request_policy: "request-policy".into(),
            response_policy: "response-policy".into(),
        };
        let mut client = ExternalProcessorClient::new(ExternalProcessorServer::new(processor));
        let receive = tokio::time::timeout(
            Duration::from_secs(2),
            client.process(ReceiverStream::new(receive)),
        )
        .await
        .unwrap()
        .unwrap()
        .into_inner();
        Self {
            send,
            receive,
            inspector,
        }
    }

    async fn exchange(&mut self, event: EnvoyRequest) -> EnvoyResponse {
        self.exchange_message(ProcessingRequest {
            request: Some(event),
            ..Default::default()
        })
        .await
    }

    async fn exchange_message(&mut self, message: ProcessingRequest) -> EnvoyResponse {
        self.send.send(message).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), self.receive.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .response
            .unwrap()
    }

    async fn finish(mut self) {
        drop(self.send);
        assert!(self.receive.message().await.unwrap().is_none());
        assert!(
            self.inspector.0.lock().unwrap().is_empty(),
            "some inspections were not called"
        );
    }
}

fn header(name: &str, value: &str) -> HeaderValue {
    HeaderValue {
        key: name.into(),
        raw_value: value.as_bytes().to_vec(),
        ..Default::default()
    }
}

fn message_headers(end_of_stream: bool, headers: Vec<HeaderValue>) -> HttpHeaders {
    HttpHeaders {
        headers: Some(HeaderMap { headers }),
        end_of_stream,
        ..Default::default()
    }
}

fn payload_headers(length: usize) -> HttpHeaders {
    message_headers(
        false,
        vec![
            header("content-type", "text/plain; charset=UTF-8"),
            header("content-length", &length.to_string()),
        ],
    )
}

fn payload(bytes: &[u8]) -> HttpBody {
    HttpBody {
        body: prost::bytes::Bytes::copy_from_slice(bytes),
        end_of_stream: true,
        ..Default::default()
    }
}

fn expected(
    direction: Direction,
    body: &'static [u8],
    result: Result<Outcome, ClientError>,
) -> ExpectedCall {
    let policy = match direction {
        Direction::Request => "request-policy",
        Direction::Response => "response-policy",
        _ => unreachable!(),
    };
    ExpectedCall {
        direction,
        policy,
        body,
        result,
    }
}

fn assert_local(response: EnvoyResponse, code: StatusCode, details: &str) {
    let EnvoyResponse::ImmediateResponse(local) = response else {
        panic!("expected a local response");
    };
    assert_eq!(local.status.unwrap().code, code as i32);
    assert_eq!(local.details, details);
    assert!(local.body.is_empty());
    assert!(local.headers.is_none());
}

#[tokio::test]
async fn allows_each_direction_using_independent_policies() {
    let mut stream = Stream::open(vec![
        expected(Direction::Request, b"input", Ok(Outcome::Allow)),
        expected(Direction::Response, b"output", Ok(Outcome::Allow)),
    ])
    .await;
    let first = ProcessingRequest {
        request: Some(EnvoyRequest::RequestHeaders(payload_headers(5))),
        protocol_config: Some(ProtocolConfiguration {
            request_body_mode: BodySendMode::Buffered as i32,
            response_body_mode: BodySendMode::Buffered as i32,
            send_body_without_waiting_for_header_response: false,
        }),
        ..Default::default()
    };
    assert!(matches!(
        stream.exchange_message(first).await,
        EnvoyResponse::RequestHeaders(_)
    ));
    let EnvoyResponse::RequestBody(request) = stream
        .exchange(EnvoyRequest::RequestBody(payload(b"input")))
        .await
    else {
        panic!("expected a request body response");
    };
    assert_eq!(request.response.unwrap(), CommonResponse::default());
    assert!(matches!(
        stream
            .exchange(EnvoyRequest::ResponseHeaders(payload_headers(6)))
            .await,
        EnvoyResponse::ResponseHeaders(_)
    ));
    let EnvoyResponse::ResponseBody(response) = stream
        .exchange(EnvoyRequest::ResponseBody(payload(b"output")))
        .await
    else {
        panic!("expected a response body response");
    };
    assert_eq!(response.response.unwrap(), CommonResponse::default());
    stream.finish().await;
}

#[tokio::test]
async fn rewrites_bodies_lengths_and_validators_in_both_directions() {
    let mut stream = Stream::open(vec![
        expected(
            Direction::Request,
            "aéb".as_bytes(),
            Ok(Outcome::Modify(b"aXb".to_vec())),
        ),
        expected(Direction::Response, b"old", Ok(Outcome::Modify(Vec::new()))),
    ])
    .await;
    stream
        .exchange(EnvoyRequest::RequestHeaders(payload_headers(4)))
        .await;
    let EnvoyResponse::RequestBody(request) = stream
        .exchange(EnvoyRequest::RequestBody(payload("aéb".as_bytes())))
        .await
    else {
        panic!("expected a request body mutation");
    };
    stream
        .exchange(EnvoyRequest::ResponseHeaders(payload_headers(3)))
        .await;
    let EnvoyResponse::ResponseBody(response) = stream
        .exchange(EnvoyRequest::ResponseBody(payload(b"old")))
        .await
    else {
        panic!("expected a response body mutation");
    };
    for (callback, bytes, length, remove_etag) in [
        (request, b"aXb".as_slice(), b"3", false),
        (response, b"".as_slice(), b"0", true),
    ] {
        let common = callback.response.unwrap();
        let mutation = common.body_mutation.unwrap();
        assert_eq!(
            mutation.mutation,
            Some(body_mutation::Mutation::Body(bytes.into()))
        );
        let headers = common.header_mutation.unwrap();
        assert_eq!(headers.set_headers.len(), 1);
        let replaced = &headers.set_headers[0];
        assert_eq!(
            replaced.header.as_ref().unwrap(),
            &header("content-length", std::str::from_utf8(length).unwrap())
        );
        assert_eq!(
            replaced.append_action,
            HeaderAppendAction::OverwriteIfExistsOrAdd as i32
        );
        let mut expected_removals = vec!["content-md5", "digest", "content-digest", "repr-digest"];
        if remove_etag {
            expected_removals.push("etag");
        }
        assert_eq!(headers.remove_headers, expected_removals);
    }
    stream.finish().await;
}

#[tokio::test]
async fn blocks_request_and_response_without_emitting_protected_bytes() {
    let mut request = Stream::open(vec![expected(
        Direction::Request,
        b"held",
        Ok(Outcome::Block),
    )])
    .await;
    request
        .exchange(EnvoyRequest::RequestHeaders(payload_headers(4)))
        .await;
    assert_local(
        request
            .exchange(EnvoyRequest::RequestBody(payload(b"held")))
            .await,
        StatusCode::Forbidden,
        "ocip_policy_block",
    );
    request.finish().await;

    let mut response = Stream::open(vec![
        expected(Direction::Request, b"", Ok(Outcome::Allow)),
        expected(Direction::Response, b"held", Ok(Outcome::Block)),
    ])
    .await;
    assert!(matches!(
        response
            .exchange(EnvoyRequest::RequestHeaders(HttpHeaders {
                end_of_stream: true,
                ..Default::default()
            }))
            .await,
        EnvoyResponse::RequestHeaders(_)
    ));
    response
        .exchange(EnvoyRequest::ResponseHeaders(payload_headers(4)))
        .await;
    assert_local(
        response
            .exchange(EnvoyRequest::ResponseBody(payload(b"held")))
            .await,
        StatusCode::Forbidden,
        "ocip_policy_block",
    );
    response.finish().await;
}

#[tokio::test]
async fn inspects_empty_directions_on_header_callbacks() {
    let mut stream = Stream::open(vec![
        expected(Direction::Request, b"", Ok(Outcome::Allow)),
        expected(Direction::Response, b"", Ok(Outcome::Allow)),
    ])
    .await;
    assert!(matches!(
        stream
            .exchange(EnvoyRequest::RequestHeaders(message_headers(true, vec![])))
            .await,
        EnvoyResponse::RequestHeaders(_)
    ));
    assert!(matches!(
        stream
            .exchange(EnvoyRequest::ResponseHeaders(message_headers(
                true,
                vec![header("content-length", "0")]
            )))
            .await,
        EnvoyResponse::ResponseHeaders(_)
    ));
    stream.finish().await;
}

#[tokio::test]
async fn does_not_inject_a_body_into_a_header_only_message() {
    let mut stream = Stream::open(vec![expected(
        Direction::Request,
        b"",
        Ok(Outcome::Modify(b"x".to_vec())),
    )])
    .await;
    assert_local(
        stream
            .exchange(EnvoyRequest::RequestHeaders(message_headers(true, vec![])))
            .await,
        StatusCode::BadGateway,
        "ocip_invalid_result",
    );
    stream.finish().await;
}

#[tokio::test]
async fn rejects_ambiguous_or_unsupported_headers_before_inspection() {
    for (headers, code, detail) in [
        (
            vec![header("content-type", "text/plain")],
            StatusCode::BadRequest,
            "ocip_invalid_framing",
        ),
        (
            vec![header("Content-Length", "1")],
            StatusCode::UnsupportedMediaType,
            "ocip_unsupported_profile",
        ),
        (
            vec![
                header("content-length", "1"),
                header("Content-Length", "1"),
                header("content-type", "text/plain"),
            ],
            StatusCode::BadRequest,
            "ocip_invalid_framing",
        ),
        (
            vec![
                header("content-length", "1, 1"),
                header("content-type", "text/plain"),
            ],
            StatusCode::BadRequest,
            "ocip_invalid_framing",
        ),
        (
            vec![
                header("content-length", "1"),
                header("content-type", "text/plain"),
                header("trailer", "digest"),
            ],
            StatusCode::BadRequest,
            "ocip_invalid_framing",
        ),
        (
            vec![
                header("content-length", "1"),
                header("content-type", "text/plain"),
                header("transfer-encoding", "chunked"),
            ],
            StatusCode::BadRequest,
            "ocip_invalid_framing",
        ),
        (
            vec![
                header("content-length", "1"),
                header("content-type", "text/plain; charset=latin1"),
            ],
            StatusCode::UnsupportedMediaType,
            "ocip_unsupported_profile",
        ),
        (
            vec![
                header("content-length", "1"),
                header("content-type", "text/plain"),
                header("content-encoding", "zstd"),
            ],
            StatusCode::UnsupportedMediaType,
            "ocip_unsupported_profile",
        ),
        (
            vec![
                header("content-length", &(MAX_BUFFERED_BODY_BYTES + 1).to_string()),
                header("content-type", "text/plain"),
            ],
            StatusCode::PayloadTooLarge,
            "ocip_body_limit",
        ),
    ] {
        let mut stream = Stream::open(vec![]).await;
        assert_local(
            stream
                .exchange(EnvoyRequest::RequestHeaders(message_headers(
                    false, headers,
                )))
                .await,
            code,
            detail,
        );
        stream.finish().await;
    }
}

#[tokio::test]
async fn rejects_buffering_mismatch_incomplete_body_and_out_of_order_events() {
    let mut stream = Stream::open(vec![]).await;
    let mut body = payload(b"x");
    body.end_of_stream = false;
    assert_local(
        stream
            .exchange(EnvoyRequest::RequestBody(body.clone()))
            .await,
        StatusCode::BadRequest,
        "ocip_invalid_framing",
    );
    stream.finish().await;

    for (body, length, code, details) in [
        (body, 1, StatusCode::BadRequest, "ocip_invalid_framing"),
        (
            payload(b"x"),
            2,
            StatusCode::BadRequest,
            "ocip_invalid_framing",
        ),
        (
            payload(&vec![b'x'; MAX_BUFFERED_BODY_BYTES + 1]),
            1,
            StatusCode::PayloadTooLarge,
            "ocip_body_limit",
        ),
        (
            payload(&[0xff]),
            1,
            StatusCode::BadRequest,
            "ocip_invalid_utf8",
        ),
    ] {
        let mut stream = Stream::open(vec![]).await;
        stream
            .exchange(EnvoyRequest::RequestHeaders(payload_headers(length)))
            .await;
        assert_local(
            stream.exchange(EnvoyRequest::RequestBody(body)).await,
            code,
            details,
        );
        stream.finish().await;
    }

    let mut stream = Stream::open(vec![]).await;
    stream
        .exchange(EnvoyRequest::RequestHeaders(payload_headers(1)))
        .await;
    drop(stream.send);
    assert_eq!(
        stream.receive.message().await.unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[tokio::test]
async fn rejects_non_buffered_protocol_config_and_observe_mode() {
    for message in [
        ProcessingRequest {
            observability_mode: true,
            ..Default::default()
        },
        ProcessingRequest {
            protocol_config: Some(ProtocolConfiguration {
                request_body_mode: BodySendMode::Streamed as i32,
                response_body_mode: BodySendMode::Buffered as i32,
                send_body_without_waiting_for_header_response: false,
            }),
            ..Default::default()
        },
    ] {
        let mut stream = Stream::open(vec![]).await;
        let first = ProcessingRequest {
            request: Some(EnvoyRequest::RequestHeaders(payload_headers(1))),
            ..message
        };
        assert_local(
            stream.exchange_message(first).await,
            StatusCode::UnsupportedMediaType,
            "ocip_unsupported_profile",
        );
        stream.finish().await;
    }
}

#[tokio::test]
async fn fails_closed_with_distinct_timeout_unavailable_and_invalid_result_replies() {
    for (error, code, details) in [
        (
            ClientError::Timeout,
            StatusCode::GatewayTimeout,
            "ocip_timeout",
        ),
        (
            ClientError::Rpc {
                code: Code::Unavailable,
                reason: None,
            },
            StatusCode::ServiceUnavailable,
            "ocip_unavailable",
        ),
        (
            ClientError::Indeterminate {
                code: Code::Unknown,
            },
            StatusCode::BadGateway,
            "ocip_invalid_result",
        ),
        (
            ClientError::SizeLimit,
            StatusCode::PayloadTooLarge,
            "ocip_body_limit",
        ),
    ] {
        let mut stream = Stream::open(vec![expected(Direction::Request, b"x", Err(error))]).await;
        stream
            .exchange(EnvoyRequest::RequestHeaders(payload_headers(1)))
            .await;
        assert_local(
            stream
                .exchange(EnvoyRequest::RequestBody(payload(b"x")))
                .await,
            code,
            details,
        );
        stream.finish().await;
    }
}

#[derive(Clone)]
struct PendingInspector {
    started: mpsc::Sender<()>,
    cancelled: mpsc::Sender<()>,
}

#[tonic::async_trait]
impl Inspector for PendingInspector {
    async fn inspect(
        &mut self,
        _: &[u8],
        _: &str,
        _: &str,
        _: Direction,
    ) -> Result<Outcome, ClientError> {
        self.started.send(()).await.unwrap();
        self.cancelled.closed().await;
        std::future::pending().await
    }
}

#[tokio::test]
async fn dropping_the_envoy_rpc_drops_an_active_inspection() {
    tokio::time::timeout(Duration::from_secs(2), async {
        let (started, mut active) = mpsc::channel(1);
        let (cancelled, mut inspect_lifetime) = mpsc::channel(1);
        let (send, receive) = mpsc::channel(1);
        let processor = BufferedProcessor {
            inspector: PendingInspector { started, cancelled },
            request_policy: "request-policy".into(),
            response_policy: "response-policy".into(),
        };
        let mut client = ExternalProcessorClient::new(ExternalProcessorServer::new(processor));
        let mut responses = client
            .process(ReceiverStream::new(receive))
            .await
            .unwrap()
            .into_inner();
        drop(client);

        send.send(ProcessingRequest {
            request: Some(EnvoyRequest::RequestHeaders(message_headers(true, vec![]))),
            ..Default::default()
        })
        .await
        .unwrap();
        {
            let response = responses.message();
            tokio::pin!(response);
            tokio::select! {
                result = &mut response => panic!("inspection ended early: {result:?}"),
                signal = active.recv() => assert_eq!(signal, Some(())),
            }
        }
        drop(responses);
        assert_eq!(inspect_lifetime.recv().await, None);
    })
    .await
    .expect("dropping the stream should release the active inspection");
}
