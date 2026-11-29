//! Reference OCIP inspection service.

#![allow(clippy::result_large_err)] // Tonic handlers return Status directly.

use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{future::Future, io};
use std::{path::PathBuf, pin::Pin};

use ocip_core::authorization::{
    AuthorizationError, AuthorizationRegistry, AuthorizedPolicy, Direction, PolicyGrant,
    PrincipalConfig, RegistryError,
};
use ocip_core::inspection::{
    ContentProfile, Inspection, InspectionError, LiteralDetector, MAX_BUFFERED_BODY_BYTES,
    MAX_MULTIPART_STREAM_BYTES, Policy, inspect_profile,
};
use ocip_core::resources::{
    Admission, AdmissionError, AdmissionLimits, ByteLimits, DeadlineError, SessionClock, WorkerStop,
};
use ocip_core::session::{BufferedSession, Decision, Event, Side};
use ocip_proto::v1alpha1::{
    Action, Direction as WireDirection, ErrorReason, InspectRequest, InspectResponse, OutputChunk,
    ProcessingMode, SessionAccepted, SessionComplete, SessionLimits, SessionStart,
    content_inspection_service_server::{ContentInspectionService, ContentInspectionServiceServer},
    inspect_request, inspect_response,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::time::timeout_at;
use tokio_stream::{Stream, StreamExt};
use tonic::metadata::MetadataValue;
use tonic::transport::server::{Connected, TcpConnectInfo};
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
use tonic::{Code, Request, Response, Status, Streaming};
use uuid::Uuid;
use x509_parser::{extensions::GeneralName, parse_x509_certificate};

mod clamd;
mod connection;
mod streaming;
#[cfg(test)]
mod transport_tests;

const LIMITS: ByteLimits = ByteLimits {
    metadata_bytes: 512,
    chunk_bytes: 1_024,
    input_bytes: 8_192,
    output_bytes: 8_192,
};
const BUFFERED_LIMITS: ByteLimits = ByteLimits {
    input_bytes: MAX_BUFFERED_BODY_BYTES as u64,
    output_bytes: MAX_BUFFERED_BODY_BYTES as u64,
    ..LIMITS
};
const MULTIPART_LIMITS: ByteLimits = ByteLimits {
    input_bytes: MAX_MULTIPART_STREAM_BYTES as u64,
    output_bytes: MAX_MULTIPART_STREAM_BYTES as u64,
    ..LIMITS
};
const MULTIPART_TIMEOUT_MS: u64 = 30_000;
const MULTIPART_IDLE_MS: u64 = 2_000;
const IDLE_TIMEOUT_MS: u64 = 250;
const SESSION_TIMEOUT_MS: u64 = 2_000;
const WORKER_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_MESSAGE_BYTES: usize = 2_048;
const MAX_CONNECTIONS: usize = 8;
const DEMO_PATTERN: &str = "é";
const CLAMAV_POLICY: &str = "clamav";
const CLAMAV_POLICY_VERSION: &str = "clamav-v1";
const MATCH_BLOCK_POLICY: &str = "test-block-on-match";
const STREAM_BLOCK_POLICY: &str = "test-stream-block";

struct Rules {
    registry: AuthorizationRegistry,
    clamd_socket: Option<PathBuf>,
    admission: Admission,
    observation_admission: Admission,
}

#[derive(Clone)]
pub struct InspectionService {
    rules: Arc<Rules>,
}

impl InspectionService {
    /// Local conformance profile using synthetic identities and rules.
    pub fn local_demo() -> Result<Self, RegistryError> {
        Self::with_scan_policy(None)
    }

    /// Enables the `clamav` policy for the reference server's demo tenant.
    pub fn with_clamd_socket(socket: PathBuf) -> Result<Self, RegistryError> {
        Self::with_scan_policy(Some(socket))
    }

    fn with_scan_policy(clamd_socket: Option<PathBuf>) -> Result<Self, RegistryError> {
        let names = [
            "test-allow",
            "test-block",
            "test-mask",
            MATCH_BLOCK_POLICY,
            STREAM_BLOCK_POLICY,
        ];
        let scan_enabled = clamd_socket.is_some();
        let grants = [Direction::Request, Direction::Response]
            .into_iter()
            .flat_map(|direction| {
                names
                    .into_iter()
                    .map(move |policy| PolicyGrant {
                        policy_ref: policy.into(),
                        policy_version: "demo-v1".into(),
                        direction,
                    })
                    .chain(scan_enabled.then(|| PolicyGrant {
                        policy_ref: CLAMAV_POLICY.into(),
                        policy_version: CLAMAV_POLICY_VERSION.into(),
                        direction,
                    }))
            })
            .collect();
        let registry = AuthorizationRegistry::new([
            PrincipalConfig {
                uri_san: "spiffe://ocip.test/tenant/a".into(),
                principal_ref: "demo-a".into(),
                tenant_ref: "a".into(),
                grants,
            },
            demo_allow_principal("b"),
            demo_allow_principal("c"),
        ])?;
        Ok(Self {
            rules: Arc::new(Rules {
                registry,
                clamd_socket,
                admission: Admission::new(AdmissionLimits {
                    global_sessions: 4,
                    sessions_per_tenant: 2,
                    workers: 2,
                    worker_timeout: WORKER_TIMEOUT,
                }),
                observation_admission: Admission::new(AdmissionLimits {
                    global_sessions: 2,
                    sessions_per_tenant: 1,
                    workers: 1,
                    worker_timeout: WORKER_TIMEOUT,
                }),
            }),
        })
    }

    pub async fn serve(
        self,
        listener: TcpListener,
        server_identity: Identity,
        client_ca: Certificate,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), tonic::transport::Error> {
        self.serve_incoming(
            connection::limited(listener, MAX_CONNECTIONS),
            server_identity,
            client_ca,
            shutdown,
        )
        .await
    }

    async fn serve_incoming<T>(
        self,
        incoming: impl Stream<Item = io::Result<T>>,
        server_identity: Identity,
        client_ca: Certificate,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<(), tonic::transport::Error>
    where
        T: AsyncRead
            + AsyncWrite
            + Connected<ConnectInfo = TcpConnectInfo>
            + Unpin
            + Send
            + 'static,
    {
        let tls = ServerTlsConfig::new()
            .identity(server_identity)
            .client_ca_root(client_ca)
            .timeout(Duration::from_millis(500));
        let admission = self.rules.admission.clone();
        let observation_admission = self.rules.observation_admission.clone();
        let service = ContentInspectionServiceServer::new(self)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES);
        Server::builder()
            .tls_config(tls)?
            .max_concurrent_streams(Some(4))
            .http2_max_header_list_size(8_192)
            .add_service(service)
            .serve_with_incoming_shutdown(incoming, async move {
                shutdown.await;
                admission.close();
                observation_admission.close();
            })
            .await
    }
}

fn demo_allow_principal(tenant: &str) -> PrincipalConfig {
    PrincipalConfig {
        uri_san: format!("spiffe://ocip.test/tenant/{tenant}"),
        principal_ref: format!("demo-{tenant}"),
        tenant_ref: tenant.into(),
        grants: vec![PolicyGrant {
            policy_ref: "test-allow".into(),
            policy_version: "demo-v1".into(),
            direction: Direction::Request,
        }],
    }
}

#[tonic::async_trait]
impl ContentInspectionService for InspectionService {
    type InspectStream = Pin<Box<dyn Stream<Item = Result<InspectResponse, Status>> + Send>>;

    async fn inspect(
        &self,
        request: Request<Streaming<InspectRequest>>,
    ) -> Result<Response<Self::InspectStream>, Status> {
        let started = Instant::now();
        let chain = request
            .peer_certs()
            .ok_or_else(|| Status::unauthenticated("missing peer certificate"))?;
        let leaf = chain
            .first()
            .ok_or_else(|| Status::unauthenticated("missing peer certificate"))?;
        let uris = uri_sans(leaf.as_ref())?;
        self.rules
            .registry
            .authenticate_verified_peer(&uris)
            .map_err(auth_status)?;
        let identity = uris[0].to_owned();
        let rules = Arc::clone(&self.rules);
        let timeout = session_timeout(request.metadata(), MULTIPART_TIMEOUT_MS)?;
        let initial_timeout = timeout.min(Duration::from_millis(SESSION_TIMEOUT_MS));
        let mut inbound = request.into_inner();

        let responses = async_stream::try_stream! {
            let mut clock = SessionClock::new(
                started,
                initial_timeout,
                Duration::from_millis(IDLE_TIMEOUT_MS),
                None,
            ).ok_or_else(|| Status::internal("invalid session clock"))?;
            let request = read_message(&mut inbound, &clock).await?.ok_or_else(protocol_error)?;
            let Some(inspect_request::Payload::Start(start)) = request.payload else {
                Err::<(), _>(protocol_error())?;
                return;
            };
            let (direction, mode, profile) = validate_start(&start)?;
            let multipart = mode == ProcessingMode::Streaming && matches!(profile, ContentProfile::Multipart(_));
            let (limits, timeout, idle_ms) = if multipart {
                (MULTIPART_LIMITS, timeout, MULTIPART_IDLE_MS)
            } else if mode == ProcessingMode::Buffered {
                (BUFFERED_LIMITS, initial_timeout, IDLE_TIMEOUT_MS)
            } else {
                (LIMITS, initial_timeout, IDLE_TIMEOUT_MS)
            };
            if multipart {
                clock = SessionClock::new(started, timeout, Duration::from_millis(idle_ms), None)
                    .ok_or_else(|| Status::internal("invalid session clock"))?;
            }
            let mut session = BufferedSession::with_limits(Side::Server, limits);
            apply(&mut session, Event::Start)?;
            let principal = rules.registry.authenticate_verified_peer(&[identity.as_str()]).map_err(auth_status)?;
            let access = principal.authorize(&start.policy_ref, direction).map_err(auth_status)?;
            let scan_socket = if access.policy_ref() == CLAMAV_POLICY {
                if mode != ProcessingMode::Buffered && !multipart {
                    Err(status(Code::FailedPrecondition, "UNSUPPORTED_PROFILE"))?;
                }
                Some(rules.clamd_socket.as_deref().ok_or_else(|| Status::internal("scanner policy unavailable"))?)
            } else {
                None
            };
            let policy = select_policy(access)?;
            if profile == ContentProfile::File && matches!(policy, Policy::Mask { .. }) {
                Err(status(Code::FailedPrecondition, "UNSUPPORTED_PROFILE"))?;
            }
            let observing = mode == ProcessingMode::Observe;
            let streaming = if observing {
                if start.streaming.is_some() {
                    Err(protocol_error())?;
                }
                None
            } else {
                streaming::negotiate(mode, start.streaming, policy, access.policy_ref() == STREAM_BLOCK_POLICY, &profile, limits)?
            };
            let admission = if observing { &rules.observation_admission } else { &rules.admission };
            let permit = admission.try_open(access.tenant_ref()).map_err(admission_status)?;
            apply(&mut session, Event::Accepted)?;
            clock.progress(Instant::now()).map_err(deadline_status)?;
            yield response(inspect_response::Payload::Accepted(SessionAccepted {
                mode: if observing { ProcessingMode::Observe }
                    else if streaming.is_some() { ProcessingMode::Streaming }
                    else { ProcessingMode::Buffered } as i32,
                limits: Some(SessionLimits {
                    max_chunk_bytes: limits.chunk_bytes as u32,
                    max_input_bytes: limits.input_bytes,
                    max_output_bytes: if observing { 0 } else { limits.output_bytes },
                    idle_timeout_ms: idle_ms,
                    session_timeout_ms: timeout.as_nanos().div_ceil(1_000_000) as u64,
                }),
                policy_version: access.policy_version().into(),
                streaming: streaming.as_ref().map(|profile| profile.limits),
            }));

            let mut scanner = if let Some(socket) = scan_socket {
                clock.enter_processing(Instant::now()).map_err(deadline_status)?;
                match clamd::Scan::open(socket, (started + timeout).into()).await {
                    Ok(scan) => {
                        clock.progress(Instant::now()).map_err(deadline_status)?;
                        Some(scan)
                    }
                    Err(reason) => {
                        apply(&mut session, Event::Complete(Decision::Error))?;
                        yield complete(Action::Error, reason, None);
                        return;
                    }
                }
            } else {
                None
            };

            if let Some(profile) = streaming {
                let mut output = std::pin::pin!(streaming::run(profile, inbound, clock, permit, scanner));
                while let Some(message) = output.next().await {
                    yield message?;
                }
                return;
            }

            if !observing && matches!(profile, ContentProfile::PlainText | ContentProfile::File)
                && matches!(policy, Policy::Block) {
                clock.check(Instant::now()).map_err(deadline_status)?;
                apply(&mut session, Event::Complete(Decision::Block))?;
                yield complete(Action::Block, ErrorReason::Unspecified, None);
                return;
            }

            let mut body = Vec::new();
            loop {
                let request = read_message(&mut inbound, &clock).await?.ok_or_else(protocol_error)?;
                match request.payload {
                    Some(inspect_request::Payload::Chunk(chunk)) => {
                        apply(&mut session, Event::ContentChunk {
                            sequence: chunk.sequence,
                            offset: chunk.offset,
                            len: chunk.data.len() as u64,
                        })?;
                        if let Some(scan) = &mut scanner {
                            clock.enter_processing(Instant::now()).map_err(deadline_status)?;
                            if let Err(reason) = scan.push(&chunk.data).await {
                                apply(&mut session, Event::Complete(Decision::Error))?;
                                yield complete(Action::Error, reason, None);
                                return;
                            }
                        }
                        body.extend_from_slice(&chunk.data);
                    }
                    Some(inspect_request::Payload::End(_)) => {
                        apply(&mut session, Event::ContentEnd)?;
                        clock.progress(Instant::now()).map_err(deadline_status)?;
                        break;
                    }
                    Some(inspect_request::Payload::Abort(_)) => {
                        apply(&mut session, Event::Abort)?;
                        Err::<(), _>(cancelled())?;
                    }
                    _ => Err(protocol_error())?,
                }
                clock.progress(Instant::now()).map_err(deadline_status)?;
            }

            let worker_start = Instant::now();
            clock.enter_processing(worker_start).map_err(deadline_status)?;
            let worker = match permit.try_start_worker(worker_start) {
                Ok(worker) => worker,
                Err(AdmissionError::WorkersBusy) => {
                    apply(&mut session, Event::Complete(Decision::Error))?;
                    yield complete(Action::Error, ErrorReason::EngineUnavailable, None);
                    return;
                }
                Err(error) => Err(admission_status(error))?,
            };

            let job = tokio::task::spawn_blocking(move || {
                let detector = LiteralDetector::new(DEMO_PATTERN).expect("nonempty demo pattern");
                inspect_profile(&profile, &body, policy, &detector, limits, || worker.check(Instant::now()))
            });
            let mut half_closed = false;
            let result = await_inspection(
                &mut inbound, &mut session, &mut half_closed, &clock, worker_start, job,
            ).await?;

            clock.progress(Instant::now()).map_err(deadline_status)?;
            let result = if observing {
                match result {
                    Ok(inspection) => {
                        let observed = match inspection {
                            Inspection::Allow => Action::Allow,
                            Inspection::Block => Action::Block,
                            Inspection::Modify(_) => Action::Modify,
                        };
                        apply(&mut session, Event::Complete(Decision::Allow))?;
                        let mut outcome = terminal(Action::Allow, ErrorReason::Unspecified, None);
                        outcome.observed_action = Some(observed as i32);
                        yield response(inspect_response::Payload::Complete(outcome));
                        return;
                    }
                    Err(error) => Err(error),
                }
            } else {
                result
            };
            let result = if let (Ok(Inspection::Allow), Some(scan)) = (&result, scanner) {
                clock.enter_processing(Instant::now()).map_err(deadline_status)?;
                match scan.finish().await {
                    Ok(false) => result,
                    Ok(true) => Ok(Inspection::Block),
                    Err(reason) => {
                        apply(&mut session, Event::Complete(Decision::Error))?;
                        yield complete(Action::Error, reason, None);
                        return;
                    }
                }
            } else {
                result
            };
            clock.check(Instant::now()).map_err(deadline_status)?;
            match result {
                Ok(Inspection::Allow) => {
                    apply(&mut session, Event::Complete(Decision::Allow))?;
                    yield complete(Action::Allow, ErrorReason::Unspecified, None);
                }
                Ok(Inspection::Block) => {
                    apply(&mut session, Event::Complete(Decision::Block))?;
                    yield complete(Action::Block, ErrorReason::Unspecified, None);
                }
                Ok(Inspection::Modify(body)) => {
                    let total = body.len() as u64;
                    for (sequence, chunk) in body.chunks(limits.chunk_bytes as usize).enumerate() {
                        check_output_control(&mut inbound, &mut session, &mut half_closed).await?;
                        clock.progress(Instant::now()).map_err(deadline_status)?;
                        apply(&mut session, Event::OutputChunk {
                            sequence: sequence as u64,
                            len: chunk.len() as u64,
                        })?;
                        yield response(inspect_response::Payload::Output(OutputChunk {
                            sequence: sequence as u64,
                            data: chunk.to_vec(),
                        }));
                    }
                    check_output_control(&mut inbound, &mut session, &mut half_closed).await?;
                    clock.check(Instant::now()).map_err(deadline_status)?;
                    apply(&mut session, Event::Complete(Decision::Modify { output_bytes: total }))?;
                    yield complete(Action::Modify, ErrorReason::Unspecified, Some(total));
                }
                Err(InspectionError::SizeLimit) => Err(size_limit())?,
                Err(InspectionError::Worker(WorkerStop::Cancelled)) => Err(cancelled())?,
                Err(error) => {
                    let reason = match error {
                        InspectionError::InvalidContent => ErrorReason::InvalidContent,
                        InspectionError::Worker(WorkerStop::Timeout) => ErrorReason::EngineTimeout,
                        _ => ErrorReason::InternalProcessing,
                    };
                    apply(&mut session, Event::Complete(Decision::Error))?;
                    yield complete(Action::Error, reason, None);
                }
            }
        };

        Ok(Response::new(Box::pin(responses)))
    }
}

fn uri_sans(leaf: &[u8]) -> Result<Vec<&str>, Status> {
    let invalid = || Status::unauthenticated("invalid certificate identity");
    let (remaining, cert) = parse_x509_certificate(leaf).map_err(|_| invalid())?;
    if !remaining.is_empty() {
        return Err(invalid());
    }
    let names = cert
        .subject_alternative_name()
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    let mut uris = Vec::new();
    for name in &names.value.general_names {
        match name {
            GeneralName::URI(uri) => uris.push(*uri),
            GeneralName::Invalid(_, _) => return Err(invalid()),
            _ => {}
        }
    }
    Ok(uris)
}

fn validate_start(
    start: &SessionStart,
) -> Result<(Direction, ProcessingMode, ContentProfile), Status> {
    if !LIMITS.allows_metadata([
        start.session_id.len() as u64,
        start.content_type.len() as u64,
        start.content_encoding.len() as u64,
        start.policy_ref.len() as u64,
    ]) {
        return Err(size_limit());
    }
    if start.session_id.len() != 16 || start.policy_ref.is_empty() {
        return Err(protocol_error());
    }
    let direction = match WireDirection::try_from(start.direction) {
        Ok(WireDirection::Request) => Direction::Request,
        Ok(WireDirection::Response) => Direction::Response,
        _ => return Err(protocol_error()),
    };
    let mode = ProcessingMode::try_from(start.mode).map_err(|_| protocol_error())?;
    if mode == ProcessingMode::Unspecified {
        return Err(protocol_error());
    }
    let profile = ContentProfile::from_media_type(&start.content_type)
        .filter(|profile| {
            mode == ProcessingMode::Buffered
                || *profile == ContentProfile::PlainText
                || (mode == ProcessingMode::Streaming
                    && matches!(profile, ContentProfile::Multipart(_)))
        })
        .filter(|_| start.content_encoding.eq_ignore_ascii_case("identity"))
        .ok_or_else(|| status(Code::FailedPrecondition, "UNSUPPORTED_PROFILE"))?;
    Ok((direction, mode, profile))
}

fn select_policy(access: AuthorizedPolicy<'_>) -> Result<Policy<'static>, Status> {
    match (access.policy_ref(), access.policy_version()) {
        ("test-allow", "demo-v1") | (CLAMAV_POLICY, CLAMAV_POLICY_VERSION) => Ok(Policy::Allow),
        ("test-block", "demo-v1") => Ok(Policy::Block),
        ("test-mask", "demo-v1") => Ok(Policy::Mask { replacement: "X" }),
        (MATCH_BLOCK_POLICY | STREAM_BLOCK_POLICY, "demo-v1") => Ok(Policy::BlockOnMatch),
        _ => Err(Status::internal("policy unavailable")),
    }
}

async fn read_message(
    messages: &mut Streaming<InspectRequest>,
    clock: &SessionClock,
) -> Result<Option<InspectRequest>, Status> {
    clock.check(Instant::now()).map_err(deadline_status)?;
    let (deadline, reason) = clock.next_deadline();
    let message = timeout_at(deadline.into(), messages.message())
        .await
        .map_err(|_| deadline_status(reason))??;
    clock.check(Instant::now()).map_err(deadline_status)?;
    Ok(message)
}

fn session_timeout(
    metadata: &tonic::metadata::MetadataMap,
    cap_ms: u64,
) -> Result<Duration, Status> {
    let server_limit = Duration::from_millis(cap_ms);
    let values = metadata.get_all("grpc-timeout");
    let mut headers = values.iter();
    let Some(header) = headers.next() else {
        return Ok(server_limit);
    };
    let timeout = parse_grpc_timeout(header.as_encoded_bytes()).ok_or_else(protocol_error)?;
    if headers.next().is_some() {
        return Err(protocol_error());
    }
    Ok(timeout.min(server_limit))
}

fn parse_grpc_timeout(header: &[u8]) -> Option<Duration> {
    let (&unit, digits) = header.split_last()?;
    if !(1..=8).contains(&digits.len()) || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value = digits
        .iter()
        .fold(0_u64, |value, &digit| value * 10 + u64::from(digit - b'0'));
    Some(match unit {
        b'H' => Duration::from_secs(value * 3_600),
        b'M' => Duration::from_secs(value * 60),
        b'S' => Duration::from_secs(value),
        b'm' => Duration::from_millis(value),
        b'u' => Duration::from_micros(value),
        b'n' => Duration::from_nanos(value),
        _ => return None,
    })
}

async fn check_output_control(
    inbound: &mut Streaming<InspectRequest>,
    session: &mut BufferedSession,
    half_closed: &mut bool,
) -> Result<(), Status> {
    if *half_closed {
        return Ok(());
    }
    tokio::select! {
        biased;
        request = inbound.message() => match request?.map(|request| request.payload) {
            None => {
                apply(session, Event::HalfClose)?;
                *half_closed = true;
                Ok(())
            }
            Some(Some(inspect_request::Payload::Abort(_))) => {
                apply(session, Event::Abort)?;
                Err(cancelled())
            }
            _ => Err(protocol_error()),
        },
        () = std::future::ready(()) => Ok(()),
    }
}

async fn await_inspection(
    inbound: &mut Streaming<InspectRequest>,
    session: &mut BufferedSession,
    half_closed: &mut bool,
    clock: &SessionClock,
    worker_start: Instant,
    mut job: tokio::task::JoinHandle<Result<Inspection<Vec<u8>>, InspectionError>>,
) -> Result<Result<Inspection<Vec<u8>>, InspectionError>, Status> {
    let (deadline, reason) = clock.next_deadline();
    loop {
        tokio::select! {
            biased;
            request = inbound.message(), if !*half_closed => {
                match request?.map(|request| request.payload) {
                    None => {
                        apply(session, Event::HalfClose)?;
                        *half_closed = true;
                    }
                    Some(Some(inspect_request::Payload::Abort(_))) => {
                        apply(session, Event::Abort)?;
                        return Err(cancelled());
                    }
                    _ => return Err(protocol_error()),
                }
            }
            _ = tokio::time::sleep_until(deadline.into()) => {
                return Err(deadline_status(reason));
            }
            _ = tokio::time::sleep_until((worker_start + WORKER_TIMEOUT).into()) => {
                return Ok(Err(InspectionError::Worker(WorkerStop::Timeout)));
            }
            result = &mut job => {
                return Ok(result.unwrap_or(Err(InspectionError::OutputAllocation)));
            }
        }
    }
}

fn apply(session: &mut BufferedSession, event: Event) -> Result<(), Status> {
    session.apply(event).map_err(|error| match error {
        ocip_core::session::SessionError::SizeLimit => size_limit(),
        _ => protocol_error(),
    })?;
    Ok(())
}

fn response(payload: inspect_response::Payload) -> InspectResponse {
    InspectResponse {
        payload: Some(payload),
    }
}

fn complete(action: Action, reason: ErrorReason, output_bytes: Option<u64>) -> InspectResponse {
    response(inspect_response::Payload::Complete(terminal(
        action,
        reason,
        output_bytes,
    )))
}

fn terminal(action: Action, reason: ErrorReason, output_bytes: Option<u64>) -> SessionComplete {
    SessionComplete {
        action: action as i32,
        error_reason: reason as i32,
        output_bytes,
        audit_id: Uuid::new_v4().as_bytes().to_vec(),
        streaming_block: None,
        observed_action: None,
    }
}

fn status(code: Code, reason: &'static str) -> Status {
    let mut status = Status::new(code, reason);
    status
        .metadata_mut()
        .insert("ocip-error-reason", MetadataValue::from_static(reason));
    status
}

fn protocol_error() -> Status {
    status(Code::InvalidArgument, "PROTOCOL_VIOLATION")
}

fn size_limit() -> Status {
    status(Code::ResourceExhausted, "SIZE_LIMIT")
}

fn cancelled() -> Status {
    status(Code::Cancelled, "SESSION_CANCELLED")
}

fn auth_status(error: AuthorizationError) -> Status {
    match error {
        AuthorizationError::Unauthenticated => {
            Status::unauthenticated("unrecognized client identity")
        }
        AuthorizationError::PermissionDenied => Status::permission_denied("policy denied"),
    }
}

fn admission_status(error: AdmissionError) -> Status {
    match error {
        AdmissionError::TenantQuota => status(Code::ResourceExhausted, "TENANT_QUOTA"),
        AdmissionError::GlobalQuota => status(Code::ResourceExhausted, "SERVER_OVERLOADED"),
        AdmissionError::Closed => Status::unavailable("server draining"),
        AdmissionError::WorkersBusy => Status::internal("worker admission failed"),
    }
}

fn deadline_status(error: DeadlineError) -> Status {
    let reason = match error {
        DeadlineError::Idle => "SESSION_IDLE_TIMEOUT",
        DeadlineError::Total => "SESSION_DEADLINE",
    };
    status(Code::DeadlineExceeded, reason)
}
