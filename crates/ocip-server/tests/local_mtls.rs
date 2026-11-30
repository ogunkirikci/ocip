use std::fs;
use std::path::Path;
use std::pin::Pin;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use http_body_util::BodyExt;
use ocip_client::{
    Client, ClientError, Direction, ObservationDecision, Outcome, StreamingDecision,
    StreamingFailureKind, StreamingOptions,
};
use ocip_proto::v1alpha1::{
    Action, ContentChunk, ContentEnd, ErrorReason, InspectRequest, InspectResponse, OutputChunk,
    ProcessingMode, SessionAbort, SessionAccepted, SessionComplete, SessionLimits, SessionStart,
    content_inspection_service_client::ContentInspectionServiceClient,
    content_inspection_service_server::{ContentInspectionService, ContentInspectionServiceServer},
    inspect_request, inspect_response,
};
use ocip_server::InspectionService;
use serde::Deserialize;
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_stream::{
    Stream,
    wrappers::{ReceiverStream, TcpListenerStream},
};
use tonic::transport::{
    Certificate, Channel, ClientTlsConfig, Endpoint, Identity, Server, ServerTlsConfig,
};
use tonic::{Code, Request, Response, Status, Streaming};
use tower::ServiceBuilder;
use uuid::Uuid;

struct Harness {
    certs: TempDir,
    endpoint: String,
    shutdown: oneshot::Sender<()>,
    server: JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Harness {
    async fn start(fixture_peer: Option<FixturePeer>) -> Self {
        let certs = tempfile::tempdir().unwrap();
        let script =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/local/generate-certs.sh");
        assert!(
            Command::new("bash")
                .arg(script)
                .arg(certs.path())
                .status()
                .unwrap()
                .success()
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}", listener.local_addr().unwrap());
        let identity = Identity::from_pem(
            pem(certs.path(), "server.pem"),
            pem(certs.path(), "server.key"),
        );
        let ca = Certificate::from_pem(pem(certs.path(), "ca.pem"));
        let (shutdown, stopped) = oneshot::channel();
        let halt = async move {
            let _ = stopped.await;
        };
        let server = tokio::spawn(async move {
            if let Some(peer) = fixture_peer {
                let omit_grpc_status = peer.omit_grpc_status;
                Server::builder()
                    .tls_config(ServerTlsConfig::new().identity(identity).client_ca_root(ca))?
                    .layer(ServiceBuilder::new().map_response(
                        move |response: http::Response<tonic::body::Body>| {
                            response.map(|body| {
                                tonic::body::Body::new(body.map_frame(move |mut frame| {
                                    if omit_grpc_status && let Some(trailers) = frame.trailers_mut()
                                    {
                                        trailers.remove("grpc-status");
                                    }
                                    frame
                                }))
                            })
                        },
                    ))
                    .add_service(ContentInspectionServiceServer::new(peer))
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), halt)
                    .await
            } else {
                InspectionService::local_demo()
                    .unwrap()
                    .serve(listener, identity, ca, halt)
                    .await
            }
        });
        Self {
            certs,
            endpoint,
            shutdown,
            server,
        }
    }

    async fn sdk(&self, identity: &str) -> Client {
        Client::connect(
            self.endpoint.clone(),
            "localhost".into(),
            pem(self.certs.path(), "ca.pem"),
            pem(self.certs.path(), &format!("{identity}.pem")),
            pem(self.certs.path(), &format!("{identity}.key")),
        )
        .await
        .unwrap()
    }

    async fn raw(
        &self,
        identity: Option<&str>,
    ) -> Result<ContentInspectionServiceClient<Channel>, tonic::transport::Error> {
        self.raw_at(&self.endpoint, identity, None).await
    }

    async fn raw_at(
        &self,
        address: &str,
        identity: Option<&str>,
        stream_window: Option<u32>,
    ) -> Result<ContentInspectionServiceClient<Channel>, tonic::transport::Error> {
        let mut tls = ClientTlsConfig::new()
            .domain_name("localhost")
            .ca_certificate(Certificate::from_pem(pem(self.certs.path(), "ca.pem")));
        if let Some(name) = identity {
            tls = tls.identity(Identity::from_pem(
                pem(self.certs.path(), &format!("{name}.pem")),
                pem(self.certs.path(), &format!("{name}.key")),
            ));
        }
        let channel = Endpoint::from_shared(address.to_owned())?
            .tls_config(tls)?
            .connect_timeout(Duration::from_secs(2))
            .initial_stream_window_size(stream_window)
            .connect()
            .await?;
        Ok(ContentInspectionServiceClient::new(channel))
    }

    async fn stop(self) {
        self.shutdown.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), self.server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

fn pem(path: &Path, name: &str) -> Vec<u8> {
    fs::read(path.join(name)).unwrap()
}

fn request(payload: inspect_request::Payload) -> InspectRequest {
    InspectRequest {
        payload: Some(payload),
    }
}

fn start(policy: &str) -> InspectRequest {
    request(inspect_request::Payload::Start(SessionStart {
        session_id: Uuid::new_v4().as_bytes().to_vec(),
        direction: Direction::Request as i32,
        mode: ProcessingMode::Buffered as i32,
        content_type: "text/plain".into(),
        content_encoding: "identity".into(),
        policy_ref: policy.into(),
        streaming: None,
    }))
}

async fn session(
    client: &mut ContentInspectionServiceClient<Channel>,
    policy: &str,
) -> (mpsc::Sender<InspectRequest>, Streaming<InspectResponse>) {
    let (sender, receiver) = mpsc::channel(1);
    sender.send(start(policy)).await.unwrap();
    let mut request = Request::new(ReceiverStream::new(receiver));
    request.set_timeout(Duration::from_secs(3));
    let responses = client.inspect(request).await.unwrap().into_inner();
    (sender, responses)
}

#[tokio::test]
async fn native_preview_blocks_early_and_rescans_the_entire_file_when_required() {
    use ocip_core::inspection::MAX_FILE_PREVIEW_BYTES;
    use std::io::Cursor;

    let harness = Harness::start(None).await;
    let mut client = harness.sdk("client-a").await;
    let mut early = vec![b'x'; MAX_FILE_PREVIEW_BYTES + 1];
    early[..2].copy_from_slice("é".as_bytes());
    let unread_tail = tokio::io::duplex(1);
    let early_verdict = client.inspect_file_with_preview(
        Cursor::new(early).chain(unread_tail.0),
        "application/octet-stream",
        "test-block-on-match",
        Direction::Request,
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), early_verdict)
            .await
            .unwrap()
            .unwrap(),
        StreamingDecision::Block
    );
    drop(unread_tail.1);

    let scan = |body| {
        let mut client = client.clone();
        async move {
            client
                .inspect_file_with_preview(
                    body,
                    "application/octet-stream",
                    "test-block-on-match",
                    Direction::Request,
                )
                .await
                .unwrap()
        }
    };

    let mut boundary = vec![b'x'; MAX_FILE_PREVIEW_BYTES - 1];
    boundary.extend_from_slice("é".as_bytes());
    assert_eq!(scan(Cursor::new(boundary)).await, StreamingDecision::Block);
    assert_eq!(
        scan(Cursor::new(vec![b'x'; MAX_FILE_PREVIEW_BYTES])).await,
        StreamingDecision::Allow
    );
    assert_eq!(
        scan(Cursor::new(vec![b'x'; MAX_FILE_PREVIEW_BYTES + 1])).await,
        StreamingDecision::Allow
    );
    drop(client);
    harness.stop().await;
}

#[tokio::test]
async fn reference_server_and_sdk_allow_block_and_mask_over_mtls() {
    let harness = Harness::start(None).await;
    let mut client = harness.sdk("client-a").await;
    let body = "aéb".as_bytes();
    assert!(matches!(
        client.inspect(body, "test-allow", Direction::Request).await,
        Ok(Outcome::Allow)
    ));
    assert!(matches!(
        client.inspect(body, "test-block", Direction::Request).await,
        Ok(Outcome::Block)
    ));
    assert!(matches!(
        client.inspect(body, "test-mask", Direction::Request).await,
        Ok(Outcome::Modify(output)) if output.as_slice() == b"aXb"
    ));
    assert!(matches!(
        client.inspect(b"", "test-allow", Direction::Response).await,
        Ok(Outcome::Allow)
    ));
    assert!(matches!(
        client
            .inspect(&[0xc3], "test-mask", Direction::Request)
            .await,
        Err(ClientError::Inspection(ErrorReason::InvalidContent))
    ));
    drop(client);
    harness.stop().await;
}

#[tokio::test]
async fn reference_server_and_sdk_stream_utf8_and_preserve_partial_output_over_mtls() {
    let harness = Harness::start(None).await;
    let mut client = harness.sdk("client-a").await;
    let mut output = Vec::new();
    let body = "aéb🦀tail";
    let result = client
        .inspect_streaming(
            body.as_bytes(),
            &mut output,
            "test-mask",
            Direction::Request,
            4,
        )
        .await
        .unwrap();
    assert_eq!(output, "aXb🦀tail".as_bytes());
    assert_eq!(result.decision, StreamingDecision::Modify);
    assert_eq!(result.output_bytes, output.len() as u64);

    output.clear();
    let result = client
        .inspect_streaming(&[][..], &mut output, "test-allow", Direction::Response, 4)
        .await
        .unwrap();
    assert_eq!(result.decision, StreamingDecision::Allow);
    assert_eq!(result.output_bytes, 0);
    assert!(output.is_empty());

    let failure = client
        .inspect_streaming(
            b"safe\xc3".as_slice(),
            &mut output,
            "test-mask",
            Direction::Request,
            4,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        failure.kind,
        StreamingFailureKind::Session(ClientError::Inspection(ErrorReason::InvalidContent))
    ));
    assert_eq!(failure.released_output_bytes, 4);
    assert_eq!(output, b"safe");

    output.clear();
    let (mode, result) = client
        .inspect_streaming_with_options(
            tokio::io::empty(),
            &mut output,
            "test-block",
            Direction::Request,
            StreamingOptions {
                output_window_bytes: 4,
                allow_buffered_fallback: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(mode, ProcessingMode::Buffered);
    assert_eq!(result.decision, StreamingDecision::Block);
    assert!(output.is_empty());

    let input = b"safe\xc3".as_slice().chain(b"\xa9hidden".as_slice());
    let result = client
        .inspect_streaming(
            input,
            &mut output,
            "test-stream-block",
            Direction::Request,
            4,
        )
        .await
        .unwrap();
    assert_eq!(result.decision, StreamingDecision::Block);
    assert_eq!(result.output_bytes, 4);
    let evidence = result.block.unwrap();
    assert_eq!(evidence.sent_output_bytes, 4);
    assert!(evidence.partial_output_possible);
    assert_eq!(output, b"safe");
    drop(client);
    harness.stop().await;
}

#[tokio::test]
async fn reference_server_and_sdk_observe_hypothetical_block_without_changing_enforcement() {
    let harness = Harness::start(None).await;
    let mut client = harness.sdk("client-a").await;
    let observation = client
        .observe(b"held", "test-block", Direction::Response)
        .await
        .unwrap();
    assert_eq!(observation.decision, ObservationDecision::Block);
    assert!(matches!(
        client
            .inspect(b"held", "test-block", Direction::Response)
            .await,
        Ok(Outcome::Block)
    ));
    drop(client);
    harness.stop().await;
}

#[tokio::test]
async fn rejects_unauthenticated_peers_and_cross_tenant_policy() {
    let harness = Harness::start(None).await;
    for invalid in [None, Some("client-untrusted")] {
        if let Ok(mut client) = harness.raw(invalid).await {
            let request = Request::new(tokio_stream::iter([start("test-allow")]));
            match client.inspect(request).await {
                Ok(response) => assert!(response.into_inner().message().await.is_err()),
                Err(status) => assert_ne!(status.code(), Code::Ok),
            }
        }
    }

    let mut unknown = harness.sdk("client-unknown").await;
    assert!(matches!(
        unknown
            .inspect(b"test", "test-allow", Direction::Request)
            .await,
        Err(ClientError::Rpc {
            code: Code::Unauthenticated,
            ..
        })
    ));
    let mut other_tenant = harness.sdk("client-b").await;
    assert!(matches!(
        other_tenant
            .inspect(b"test", "test-mask", Direction::Request)
            .await,
        Err(ClientError::Rpc {
            code: Code::PermissionDenied,
            ..
        })
    ));
    drop((unknown, other_tenant));
    harness.stop().await;
}

#[tokio::test]
async fn rejects_bad_sequence_and_releases_slots_after_abort() {
    let harness = Harness::start(None).await;
    let mut client = harness.raw(Some("client-a")).await.unwrap();
    let (sender, mut responses) = session(&mut client, "test-allow").await;
    assert_accepted(&mut responses).await;
    sender
        .send(request(inspect_request::Payload::Chunk(ContentChunk {
            sequence: 1,
            offset: 0,
            data: vec![b'z'].into(),
        })))
        .await
        .unwrap();
    let error = responses.message().await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(
        error
            .metadata()
            .get("ocip-error-reason")
            .unwrap()
            .to_str()
            .unwrap(),
        "PROTOCOL_VIOLATION"
    );
    drop((sender, responses));

    for _ in 0..3 {
        let (sender, mut responses) = session(&mut client, "test-allow").await;
        assert_accepted(&mut responses).await;
        sender
            .send(request(inspect_request::Payload::Abort(SessionAbort {})))
            .await
            .unwrap();
        assert_eq!(
            responses.message().await.unwrap_err().code(),
            Code::Cancelled
        );
    }
    drop(client);
    harness.stop().await;
}

#[tokio::test]
async fn idle_deadline_ends_open_session_and_allows_another() {
    let harness = Harness::start(None).await;
    let mut client = harness.raw(Some("client-a")).await.unwrap();
    let (sender, mut responses) = session(&mut client, "test-allow").await;
    assert_accepted(&mut responses).await;
    let status = responses.message().await.unwrap_err();
    assert_eq!(status.code(), Code::DeadlineExceeded);
    assert_eq!(
        status
            .metadata()
            .get("ocip-error-reason")
            .unwrap()
            .to_str()
            .unwrap(),
        "SESSION_IDLE_TIMEOUT"
    );
    drop((sender, responses));

    let (sender, mut responses) = session(&mut client, "test-allow").await;
    assert_accepted(&mut responses).await;
    sender
        .send(request(inspect_request::Payload::End(ContentEnd {})))
        .await
        .unwrap();
    drop(sender);
    assert!(matches!(
        responses.message().await.unwrap().unwrap().payload,
        Some(inspect_response::Payload::Complete(complete)) if complete.action == Action::Allow as i32
    ));
    assert!(responses.message().await.unwrap().is_none());
    drop((responses, client));
    harness.stop().await;
}

async fn assert_accepted(responses: &mut Streaming<InspectResponse>) {
    assert!(matches!(
        responses.message().await.unwrap().unwrap().payload,
        Some(inspect_response::Payload::Accepted(_))
    ));
}

#[tokio::test]
async fn refuses_connections_above_the_tcp_limit_and_reopens_a_slot() {
    let harness = Harness::start(None).await;
    let mut connections = Vec::new();
    for _ in 0..8 {
        let mut client = harness.raw(Some("client-a")).await.unwrap();
        let (_sender, mut responses) = session(&mut client, "test-block").await;
        assert_accepted(&mut responses).await;
        assert!(matches!(
            responses.message().await.unwrap().unwrap().payload,
            Some(inspect_response::Payload::Complete(terminal))
                if terminal.action == Action::Block as i32
        ));
        assert!(responses.message().await.unwrap().is_none());
        connections.push(client);
    }
    assert!(harness.raw(Some("client-a")).await.is_err());

    drop(connections.pop());
    let mut client = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(client) = harness.raw(Some("client-a")).await {
                break client;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let (sender, mut responses) = session(&mut client, "test-block").await;
    assert_accepted(&mut responses).await;
    drop((sender, responses, client, connections));
    harness.stop().await;
}

#[tokio::test]
async fn reports_the_global_quota_to_a_tenant_with_free_slots() {
    let harness = Harness::start(None).await;
    let mut a = harness.raw(Some("client-a")).await.unwrap();
    let mut b = harness.raw(Some("client-b")).await.unwrap();
    let mut c = harness.raw(Some("client-c")).await.unwrap();
    let mut open_sessions = Vec::new();
    for client in [&mut a, &mut b] {
        for _ in 0..2 {
            let (sender, mut responses) = session(client, "test-allow").await;
            assert_accepted(&mut responses).await;
            open_sessions.push((sender, responses));
        }
    }

    let (sender, mut responses) = session(&mut c, "test-allow").await;
    let status = responses.message().await.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(
        status
            .metadata()
            .get("ocip-error-reason")
            .unwrap()
            .to_str()
            .unwrap(),
        "SERVER_OVERLOADED"
    );
    drop((sender, responses, open_sessions, a, b, c));
    harness.stop().await;
}

#[tokio::test]
async fn recovers_tenant_slots_after_tcp_connection_drops() {
    let harness = Harness::start(None).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_address = format!("https://{}", listener.local_addr().unwrap());
    let server_address = harness.endpoint.trim_start_matches("https://").to_owned();
    let relay = tokio::spawn(async move {
        let (mut downstream, _) = listener.accept().await.unwrap();
        let mut upstream = TcpStream::connect(server_address).await.unwrap();
        tokio::io::copy_bidirectional(&mut downstream, &mut upstream).await
    });
    let mut via_proxy = harness
        .raw_at(&proxy_address, Some("client-a"), None)
        .await
        .unwrap();
    let mut direct = harness.raw(Some("client-a")).await.unwrap();

    let (first_sender, mut first) = session(&mut via_proxy, "test-allow").await;
    assert_accepted(&mut first).await;
    let (second_sender, mut second) = session(&mut via_proxy, "test-allow").await;
    assert_accepted(&mut second).await;
    let (_sender, mut refused) = session(&mut direct, "test-allow").await;
    let status = refused.message().await.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(
        status
            .metadata()
            .get("ocip-error-reason")
            .unwrap()
            .to_str()
            .unwrap(),
        "TENANT_QUOTA"
    );

    assert!(!relay.is_finished());
    relay.abort();
    assert!(relay.await.unwrap_err().is_cancelled());
    for responses in [&mut first, &mut second] {
        let status = tokio::time::timeout(Duration::from_secs(1), responses.message())
            .await
            .unwrap()
            .unwrap_err();
        assert_ne!(status.code(), Code::DeadlineExceeded);
    }
    drop((first_sender, first, second_sender, second, via_proxy));

    let mut client = harness.sdk("client-a").await;
    tokio::time::timeout(Duration::from_millis(500), async {
        loop {
            match client
                .inspect(b"next", "test-allow", Direction::Request)
                .await
            {
                Ok(Outcome::Allow) => break,
                Err(ClientError::Rpc {
                    code: Code::ResourceExhausted,
                    ..
                }) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                _ => panic!("post-disconnect inspection did not return ALLOW"),
            }
        }
    })
    .await
    .unwrap();
    drop((client, direct, refused));
    harness.stop().await;
}

#[tokio::test]
async fn slow_reader_preserves_buffered_result_and_does_not_stall_other_tenants() {
    let harness = Harness::start(None).await;
    let mut slow = harness
        .raw_at(&harness.endpoint, Some("client-a"), Some(64))
        .await
        .unwrap();
    let mut other = harness.sdk("client-b").await;
    let (sender, mut responses) = session(&mut slow, "test-mask").await;
    assert_accepted(&mut responses).await;

    let mut input = vec![b'a'; 8_190];
    input.extend_from_slice("é".as_bytes());
    for (sequence, part) in input.chunks(1_024).enumerate() {
        let chunk = ContentChunk {
            sequence: sequence as u64,
            offset: (sequence * 1_024) as u64,
            data: part.to_vec().into(),
        };
        sender
            .send(request(inspect_request::Payload::Chunk(chunk)))
            .await
            .unwrap();
    }
    sender
        .send(request(inspect_request::Payload::End(ContentEnd {})))
        .await
        .unwrap();
    drop(sender);

    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(matches!(
        other
            .inspect(b"parallel", "test-allow", Direction::Request)
            .await,
        Ok(Outcome::Allow)
    ));
    let mut chunks = 0;
    let mut body = Vec::new();
    loop {
        let message = responses.message().await.unwrap().unwrap();
        match message.payload.unwrap() {
            inspect_response::Payload::Output(chunk) => {
                assert_eq!(chunk.sequence, chunks);
                assert!(chunk.data.len() <= 1_024);
                body.extend_from_slice(&chunk.data);
                assert!(body.len() <= 8_192);
                chunks += 1;
            }
            inspect_response::Payload::Complete(terminal) => {
                assert_eq!(terminal.action, Action::Modify as i32);
                assert_eq!(terminal.output_bytes, Some(8_191));
                break;
            }
            _ => panic!("unexpected message after session acceptance"),
        }
    }
    assert!(responses.message().await.unwrap().is_none());
    input.truncate(8_190);
    input.push(b'X');
    assert_eq!(body, input);
    drop((responses, slow, other));
    harness.stop().await;
}

#[derive(Deserialize)]
struct BufferedVectors {
    cases: Vec<BufferedVector>,
}

#[derive(Deserialize)]
struct BufferedVector {
    id: String,
    targets: Vec<String>,
    events: Vec<VectorEvent>,
    expected: VectorOutcome,
}

#[derive(Deserialize)]
struct VectorOutcome {
    sdk_outcome: String,
    body_hex: Option<String>,
}

#[derive(Deserialize)]
struct VectorEvent {
    #[serde(rename = "type")]
    kind: String,
    policy: Option<String>,
    sequence: Option<u64>,
    offset: Option<u64>,
    data_hex: Option<String>,
    action: Option<String>,
    output_bytes: Option<u64>,
    code: Option<String>,
    reason: Option<String>,
}

fn decode_hex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|start| u8::from_str_radix(&hex[start..start + 2], 16).unwrap())
        .collect()
}

#[tokio::test]
async fn replays_buffered_server_vectors_over_grpc() {
    let vectors = buffered_vectors();
    let harness = Harness::start(None).await;
    let mut client = harness.raw(Some("client-a")).await.unwrap();
    let mut ran = 0;
    for vector in vectors.cases {
        if !vector.targets.iter().any(|target| target == "server") {
            continue;
        }
        let mut events = vector.events.into_iter();
        let start = events.next().unwrap();
        assert_eq!(start.kind, "SessionStart", "{}", vector.id);
        let (sender, mut responses) = session(&mut client, &start.policy.unwrap()).await;
        let mut sender = Some(sender);
        for event in events {
            match event.kind.as_str() {
                "SessionAccepted" => assert_accepted(&mut responses).await,
                "ContentChunk" => {
                    let data = decode_hex(&event.data_hex.unwrap());
                    sender
                        .as_ref()
                        .unwrap()
                        .send(request(inspect_request::Payload::Chunk(ContentChunk {
                            sequence: event.sequence.unwrap(),
                            offset: event.offset.unwrap(),
                            data: data.into(),
                        })))
                        .await
                        .unwrap();
                }
                "ContentEnd" => sender
                    .as_ref()
                    .unwrap()
                    .send(request(inspect_request::Payload::End(ContentEnd {})))
                    .await
                    .unwrap(),
                "HalfClose" => drop(sender.take()),
                "OutputChunk" => {
                    let output = responses.message().await.unwrap().unwrap().payload;
                    let Some(inspect_response::Payload::Output(output)) = output else {
                        panic!("{}: output chunk missing", vector.id);
                    };
                    assert_eq!(output.sequence, event.sequence.unwrap(), "{}", vector.id);
                    assert_eq!(
                        output.data,
                        decode_hex(&event.data_hex.unwrap()),
                        "{}",
                        vector.id
                    );
                }
                "SessionComplete" => {
                    let terminal = responses.message().await.unwrap().unwrap().payload;
                    let Some(inspect_response::Payload::Complete(terminal)) = terminal else {
                        panic!("{}: terminal message missing", vector.id);
                    };
                    let action =
                        Action::from_str_name(&format!("ACTION_{}", event.action.unwrap()))
                            .expect("known vector action");
                    assert_eq!(terminal.action, action as i32, "{}", vector.id);
                    assert_eq!(terminal.output_bytes, event.output_bytes, "{}", vector.id);
                }
                "GrpcStatus" => {
                    let actual = responses.message().await;
                    match event.code.as_deref() {
                        Some("OK") => assert!(actual.unwrap().is_none(), "{}", vector.id),
                        Some("INVALID_ARGUMENT") => {
                            let status = actual.unwrap_err();
                            assert_eq!(status.code(), Code::InvalidArgument, "{}", vector.id);
                            let reason = status
                                .metadata()
                                .get("ocip-error-reason")
                                .and_then(|reason| reason.to_str().ok());
                            assert_eq!(reason, event.reason.as_deref(), "{}", vector.id);
                        }
                        _ => panic!("{}: unexpected status in server vector", vector.id),
                    }
                }
                _ => panic!("{}: unknown event {}", vector.id, event.kind),
            }
        }
        ran += 1;
    }
    assert_eq!(ran, 6);
    drop(client);
    harness.stop().await;
}

fn buffered_vectors() -> BufferedVectors {
    let fixture = include_str!("../../../tests/conformance/v1alpha1/buffered.json");
    serde_json::from_str(fixture).unwrap()
}

fn vector_input(vector: &BufferedVector) -> Vec<u8> {
    vector
        .events
        .iter()
        .filter(|event| event.kind == "ContentChunk")
        .flat_map(|event| decode_hex(event.data_hex.as_deref().unwrap()))
        .collect()
}

#[derive(Clone)]
struct FixturePeer {
    vectors: Arc<BufferedVectors>,
    omit_grpc_status: bool,
}

#[tonic::async_trait]
impl ContentInspectionService for FixturePeer {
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
        let vectors = Arc::clone(&self.vectors);
        let mut incoming = request.into_inner();
        let responses = async_stream::try_stream! {
            let started = incoming.message().await?.and_then(|request| request.payload);
            let Some(inspect_request::Payload::Start(started)) = started else {
                Err::<(), _>(Status::invalid_argument("missing test start"))?;
                return;
            };
            let vector = vectors.cases.iter()
                .find(|vector| vector.id == started.policy_ref)
                .ok_or_else(|| Status::not_found("unknown test vector"))?;

            for event in &vector.events {
                match event.kind.as_str() {
                    "SessionStart" | "ContentChunk" => {}
                    "ContentEnd" => check_fixture_input(&mut incoming, &vector_input(vector)).await?,
                    "HalfClose" => {
                        if incoming.message().await?.is_some() {
                            Err::<(), _>(Status::invalid_argument("expected test half close"))?;
                        }
                    }
                    "SessionAccepted" => {
                        yield fixture_response(inspect_response::Payload::Accepted(SessionAccepted {
                            mode: ProcessingMode::Buffered as i32,
                            limits: Some(SessionLimits {
                                max_chunk_bytes: 1_024,
                                max_input_bytes: 8_192,
                                max_output_bytes: 8_192,
                                idle_timeout_ms: 250,
                                session_timeout_ms: 2_000,
                            }),
                            policy_version: "test-peer".into(),
                            streaming: None,
                        }));
                    }
                    "OutputChunk" => {
                        yield fixture_response(inspect_response::Payload::Output(OutputChunk {
                            sequence: event.sequence.unwrap(),
                            data: decode_hex(event.data_hex.as_deref().unwrap()),
                        }));
                    }
                    "SessionComplete" => {
                        let name = format!("ACTION_{}", event.action.as_deref().unwrap());
                        yield fixture_response(inspect_response::Payload::Complete(SessionComplete {
                            action: Action::from_str_name(&name).unwrap() as i32,
                            error_reason: ErrorReason::Unspecified as i32,
                            output_bytes: event.output_bytes,
                            audit_id: Uuid::new_v4().as_bytes().to_vec(),
                            streaming_block: None,
                            observed_action: None,
                        }));
                    }
                    "GrpcStatus" => {
                        match event.code.as_deref() {
                            Some("OK" | "MISSING") => return,
                            Some("UNAVAILABLE") => {
                                // Let already yielded response messages reach the client first.
                                tokio::time::sleep(Duration::from_millis(20)).await;
                                Err::<(), _>(Status::unavailable("test transport closure"))?;
                            }
                            _ => Err::<(), _>(Status::internal("unknown test status"))?,
                        }
                    }
                    _ => Err::<(), _>(Status::internal("unknown test event"))?,
                }
            }
        };
        Ok(Response::new(Box::pin(responses)))
    }
}

fn fixture_response(payload: inspect_response::Payload) -> InspectResponse {
    InspectResponse {
        payload: Some(payload),
    }
}

#[allow(clippy::result_large_err)] // The test peer reports malformed requests as gRPC statuses.
async fn check_fixture_input(
    incoming: &mut Streaming<InspectRequest>,
    expected: &[u8],
) -> Result<(), Status> {
    let mut body = Vec::new();
    let mut sequence = 0;
    while let Some(message) = incoming.message().await? {
        match message.payload {
            Some(inspect_request::Payload::Chunk(chunk))
                if chunk.sequence == sequence && chunk.offset == body.len() as u64 =>
            {
                sequence += 1;
                body.extend_from_slice(&chunk.data);
            }
            Some(inspect_request::Payload::End(_)) if body.as_slice() == expected => return Ok(()),
            _ => return Err(Status::invalid_argument("fixture body mismatch")),
        }
    }
    Err(Status::invalid_argument("fixture ended before content end"))
}

#[tokio::test]
async fn replays_buffered_client_vectors_over_grpc() {
    let vectors = Arc::new(buffered_vectors());
    let harness = Harness::start(Some(FixturePeer {
        vectors: Arc::clone(&vectors),
        omit_grpc_status: false,
    }))
    .await;
    let mut client = harness.sdk("client-a").await;
    let mut ran = 0;
    for vector in &vectors.cases {
        if !vector.targets.iter().any(|target| target == "client")
            || vector.id == "missing-grpc-status-after-modify"
        {
            continue;
        }
        let original = vector_input(vector);
        let actual = client
            .inspect(&original, &vector.id, Direction::Request)
            .await;
        let forwarded = match (vector.expected.sdk_outcome.as_str(), actual) {
            ("ALLOW", Ok(Outcome::Allow)) => Some(original),
            ("BLOCK", Ok(Outcome::Block)) => None,
            ("MODIFY", Ok(Outcome::Modify(body))) => Some(body),
            ("PROTOCOL_ERROR", Err(ClientError::Protocol)) => None,
            (
                "INDETERMINATE",
                Err(ClientError::Indeterminate {
                    code: Code::Unavailable,
                }),
            ) => None,
            _ => panic!("{}: unexpected SDK outcome", vector.id),
        };
        assert_eq!(
            forwarded,
            vector.expected.body_hex.as_deref().map(decode_hex),
            "{}",
            vector.id
        );
        ran += 1;
    }
    assert_eq!(ran, 7);
    drop(client);
    harness.stop().await;
}

#[tokio::test]
async fn sdk_requires_explicit_grpc_status_after_modify() {
    let vectors = Arc::new(buffered_vectors());
    let vector = vectors
        .cases
        .iter()
        .find(|vector| vector.id == "missing-grpc-status-after-modify")
        .unwrap();
    assert_eq!(vector.expected.sdk_outcome, "INDETERMINATE");
    assert_eq!(vector.expected.body_hex, None);

    let harness = Harness::start(Some(FixturePeer {
        vectors: Arc::clone(&vectors),
        omit_grpc_status: true,
    }))
    .await;
    let mut client = harness.sdk("client-a").await;
    assert!(matches!(
        client
            .inspect(&vector_input(vector), &vector.id, Direction::Request)
            .await,
        Err(ClientError::Indeterminate {
            code: Code::Unknown
        })
    ));
    drop(client);
    harness.stop().await;
}
