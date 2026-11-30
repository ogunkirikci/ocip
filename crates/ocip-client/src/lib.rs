//! OCIP client over mutually authenticated gRPC.

mod buffered;
mod encoding;
mod observe;
mod streaming;

use std::{error::Error, time::Duration};

pub use ocip_core::inspection::{
    ContentProfile, MAX_BINARY_CHUNK_BYTES, MAX_BINARY_STREAM_BYTES, MAX_BUFFERED_BODY_BYTES,
    MAX_MULTIPART_STREAM_BYTES, MAX_RETAINED_FILE_REQUEST_BYTES,
};
use ocip_core::resources::ByteLimits;
use ocip_proto::v1alpha1::{
    InspectRequest, SessionStart,
    content_inspection_service_client::ContentInspectionServiceClient, inspect_request,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Request, Status};
use uuid::Uuid;

pub use encoding::{ContentEncoding, EncodingError};
pub use observe::{Observation, ObservationDecision, ObservationStats, Observer};
pub use ocip_proto::v1alpha1::{Direction, ErrorReason, ProcessingMode, StreamingBlock};
pub use streaming::{
    StreamingDecision, StreamingFailure, StreamingFailureKind, StreamingOptions, StreamingOutcome,
};

/// Body limit for streaming and observation, including streaming fallback.
pub const MAX_BODY_BYTES: usize = 8_192;
const MAX_CHUNK_BYTES: usize = 1_024;
const MAX_MESSAGE_BYTES: usize = ocip_core::inspection::MAX_RETAINED_FILE_CHUNK_BYTES + 1024;
const DEADLINE: Duration = Duration::from_secs(3);

pub enum Outcome {
    Allow,
    Block,
    Modify(Vec<u8>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RpcReason {
    ProtocolViolation,
    UnsupportedProfile,
    SizeLimit,
    TenantQuota,
    ServerOverloaded,
    SessionDeadline,
    SessionIdleTimeout,
    SessionCancelled,
    InternalProcessing,
}

#[derive(Debug, Eq, PartialEq)]
pub enum ClientError {
    Connect,
    Timeout,
    Protocol,
    SizeLimit,
    Indeterminate {
        code: Code,
    },
    Rpc {
        code: Code,
        reason: Option<RpcReason>,
    },
    Inspection(ErrorReason),
}

#[derive(Clone)]
pub struct Client {
    grpc: ContentInspectionServiceClient<Channel>,
}

impl Client {
    pub async fn connect(
        endpoint: String,
        server_name: String,
        ca: Vec<u8>,
        cert: Vec<u8>,
        key: Vec<u8>,
    ) -> Result<Self, ClientError> {
        if !endpoint.starts_with("https://") || server_name.is_empty() {
            return Err(ClientError::Connect);
        }
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca))
            .identity(Identity::from_pem(cert, key))
            .domain_name(server_name);
        let endpoint = Endpoint::from_shared(endpoint)
            .and_then(|endpoint| endpoint.tls_config(tls))
            .map_err(|_| ClientError::Connect)?;
        let channel = endpoint
            .connect_timeout(DEADLINE)
            .max_frame_size(64 * 1024)
            .initial_stream_window_size(512 * 1024)
            .initial_connection_window_size(4 * 1024 * 1024)
            .connect()
            .await
            .map_err(|_| ClientError::Connect)?;
        Ok(Self {
            grpc: ContentInspectionServiceClient::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES),
        })
    }

    /// Dropping the returned future drops the input sender and the RPC response stream.
    pub async fn inspect(
        &mut self,
        body: &[u8],
        policy_ref: &str,
        direction: Direction,
    ) -> Result<Outcome, ClientError> {
        self.inspect_content(body, "text/plain", policy_ref, direction)
            .await
    }

    /// Inspects an identity-encoded buffered body using its declared media type.
    pub async fn inspect_content(
        &mut self,
        body: &[u8],
        content_type: &str,
        policy_ref: &str,
        direction: Direction,
    ) -> Result<Outcome, ClientError> {
        self.inspect_report(
            body,
            content_type,
            policy_ref,
            direction,
            ProcessingMode::Buffered,
        )
        .await
        .map(|report| report.outcome)
    }

    async fn inspect_report(
        &mut self,
        body: &[u8],
        content_type: &str,
        policy_ref: &str,
        direction: Direction,
        mode: ProcessingMode,
    ) -> Result<buffered::BufferedResult, ClientError> {
        let deadline = tokio::time::Instant::now() + DEADLINE;
        let body_limit = match mode {
            ProcessingMode::Buffered => MAX_BUFFERED_BODY_BYTES,
            _ => MAX_BODY_BYTES,
        };
        let limits = ByteLimits {
            metadata_bytes: 512,
            chunk_bytes: MAX_CHUNK_BYTES as u64,
            input_bytes: body_limit as u64,
            output_bytes: body_limit as u64,
        };
        let content_encoding = "identity";
        if body.len() > body_limit
            || !limits.allows_metadata([
                16,
                policy_ref.len() as u64,
                content_type.len() as u64,
                content_encoding.len() as u64,
            ])
        {
            return Err(ClientError::SizeLimit);
        }
        if policy_ref.is_empty() || direction == Direction::Unspecified {
            return Err(ClientError::Protocol);
        }

        let content = ContentProfile::from_media_type(content_type).ok_or(ClientError::Protocol)?;

        let (sender, receiver) = mpsc::channel(1);
        sender
            .try_send(message(inspect_request::Payload::Start(SessionStart {
                session_id: Uuid::new_v4().as_bytes().to_vec(),
                mode: mode as i32,
                direction: direction as i32,
                content_type: content_type.into(),
                content_encoding: content_encoding.into(),
                policy_ref: policy_ref.into(),
                streaming: None,
            })))
            .map_err(|_| ClientError::Protocol)?;
        let mut request = Request::new(ReceiverStream::new(receiver));
        request.set_timeout(DEADLINE);
        let mut terminal_received = false;
        let result = tokio::time::timeout_at(deadline, async {
            let responses = self
                .grpc
                .inspect(request)
                .await
                .map_err(rpc_error)?
                .into_inner();
            buffered::transfer(
                sender,
                responses,
                None,
                (body, Some(body)),
                buffered::TransferProfile {
                    content,
                    mode,
                    body_limit,
                },
                &mut terminal_received,
            )
            .await
        })
        .await;

        match result {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(StreamingFailureKind::Session(error))) => Err(error),
            Ok(Err(_)) => Err(ClientError::Protocol), // A byte slice cannot fail to read.
            Err(_) if terminal_received => Err(ClientError::Indeterminate {
                code: Code::DeadlineExceeded,
            }),
            Err(_) => Err(ClientError::Timeout),
        }
    }
}

fn message(payload: inspect_request::Payload) -> InspectRequest {
    InspectRequest {
        payload: Some(payload),
    }
}

fn rpc_error(status: Status) -> ClientError {
    // Tonic maps its local transport deadline to CANCELLED and keeps the source.
    if std::iter::successors(status.source(), |&error| error.source())
        .any(|error| error.is::<tonic::TimeoutExpired>())
    {
        return ClientError::Timeout;
    }
    let reason = status
        .metadata()
        .get("ocip-error-reason")
        .and_then(|reason| reason.to_str().ok());
    let reason = match (status.code(), reason) {
        (Code::InvalidArgument, Some("PROTOCOL_VIOLATION")) => Some(RpcReason::ProtocolViolation),
        (Code::FailedPrecondition, Some("UNSUPPORTED_PROFILE")) => {
            Some(RpcReason::UnsupportedProfile)
        }
        (Code::ResourceExhausted, Some("SIZE_LIMIT")) => Some(RpcReason::SizeLimit),
        (Code::ResourceExhausted, Some("TENANT_QUOTA")) => Some(RpcReason::TenantQuota),
        (Code::ResourceExhausted, Some("SERVER_OVERLOADED")) => Some(RpcReason::ServerOverloaded),
        (Code::DeadlineExceeded, Some("SESSION_DEADLINE")) => Some(RpcReason::SessionDeadline),
        (Code::DeadlineExceeded, Some("SESSION_IDLE_TIMEOUT")) => {
            Some(RpcReason::SessionIdleTimeout)
        }
        (Code::Cancelled, Some("SESSION_CANCELLED")) => Some(RpcReason::SessionCancelled),
        (Code::Internal, Some("INTERNAL_PROCESSING")) => Some(RpcReason::InternalProcessing),
        _ => None,
    };
    let code = status.code();
    match (code, reason) {
        (Code::DeadlineExceeded, None) => ClientError::Timeout,
        (Code::Unauthenticated | Code::PermissionDenied, _) | (_, Some(_)) => {
            ClientError::Rpc { code, reason }
        }
        _ => ClientError::Indeterminate { code },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::metadata::MetadataValue;

    #[test]
    fn classifies_a_typed_transport_timeout_without_relabeling_peer_cancellation() {
        let timeout = Status::from_error(Box::new(tonic::TimeoutExpired(())));
        assert_eq!(rpc_error(timeout), ClientError::Timeout);
        assert_eq!(
            rpc_error(Status::cancelled("Timeout expired")),
            ClientError::Indeterminate {
                code: Code::Cancelled
            },
        );
    }

    #[test]
    fn unclassified_status_preserves_the_transport_code() {
        for code in [Code::Unavailable, Code::Unknown, Code::Internal] {
            assert_eq!(
                rpc_error(Status::new(code, "details from peer")),
                ClientError::Indeterminate { code }
            );
        }
        assert_eq!(
            rpc_error(Status::deadline_exceeded("deadline")),
            ClientError::Timeout
        );
    }

    #[test]
    fn auth_errors_remain_distinct_without_application_metadata() {
        for code in [Code::Unauthenticated, Code::PermissionDenied] {
            assert_eq!(
                rpc_error(Status::new(code, "access denied")),
                ClientError::Rpc { code, reason: None }
            );
        }
    }

    #[test]
    fn accepts_only_reason_codes_that_match_the_grpc_status() {
        let mut overloaded = Status::resource_exhausted("resource exhausted");
        let reason = MetadataValue::from_static("SERVER_OVERLOADED");
        overloaded
            .metadata_mut()
            .insert("ocip-error-reason", reason.clone());
        assert_eq!(
            rpc_error(overloaded),
            ClientError::Rpc {
                code: Code::ResourceExhausted,
                reason: Some(RpcReason::ServerOverloaded),
            }
        );

        let mut unavailable = Status::unavailable("unavailable");
        unavailable
            .metadata_mut()
            .insert("ocip-error-reason", reason);
        assert_eq!(
            rpc_error(unavailable),
            ClientError::Indeterminate {
                code: Code::Unavailable,
            }
        );
    }
}
