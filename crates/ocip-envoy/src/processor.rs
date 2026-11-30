use std::{pin::Pin, sync::Arc};

use ocip_client::{
    Client, ClientError, ContentEncoding, ContentProfile, Direction, EncodingError, ErrorReason,
    MAX_BUFFERED_BODY_BYTES, Outcome, RpcReason,
};
use ocip_core::inspection::is_plain_utf8_media_type;
use tokio_stream::Stream;
use tonic::{Code, Request, Response, Status, Streaming};

use crate::envoy::{
    config::core::v3::{HeaderValue, HeaderValueOption, header_value_option::HeaderAppendAction},
    extensions::filters::http::ext_proc::v3::processing_mode::BodySendMode,
    service::ext_proc::v3::{
        BodyMutation, BodyResponse, CommonResponse, HeaderMutation, HeadersResponse, HttpBody,
        HttpHeaders, ImmediateResponse, ProcessingRequest, ProcessingResponse, body_mutation,
        external_processor_server::{ExternalProcessor, ExternalProcessorServer},
        processing_request::Request as EnvoyRequest,
        processing_response::Response as EnvoyResponse,
    },
    r#type::v3::{HttpStatus, StatusCode},
};

// Includes room for forwarded headers and the envelope around the buffered body.
pub(super) const MAX_MESSAGE_BYTES: usize = 128 * 1024;
const MAX_BUFFERED_MESSAGE_BYTES: usize = MAX_BUFFERED_BODY_BYTES + MAX_MESSAGE_BYTES;

#[derive(Clone)]
pub struct BufferedProcessor<I = Client> {
    inspector: I,
    request_policy: Arc<str>,
    response_policy: Arc<str>,
}

impl BufferedProcessor {
    pub fn new(client: Client, request_policy: &str, response_policy: &str) -> Self {
        Self {
            inspector: client,
            request_policy: request_policy.into(),
            response_policy: response_policy.into(),
        }
    }

    pub fn into_service(self) -> ExternalProcessorServer<Self> {
        ExternalProcessorServer::new(self)
            .max_decoding_message_size(MAX_BUFFERED_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_BUFFERED_MESSAGE_BYTES)
    }
}

#[tonic::async_trait]
trait Inspector: Clone + Send + Sync + 'static {
    async fn inspect(
        &mut self,
        body: &[u8],
        content_type: &str,
        policy: &str,
        direction: Direction,
    ) -> Result<Outcome, ClientError>;
}

#[tonic::async_trait]
impl Inspector for Client {
    async fn inspect(
        &mut self,
        body: &[u8],
        content_type: &str,
        policy: &str,
        direction: Direction,
    ) -> Result<Outcome, ClientError> {
        Client::inspect_content(self, body, content_type, policy, direction).await
    }
}

#[tonic::async_trait]
impl<I: Inspector> ExternalProcessor for BufferedProcessor<I> {
    type ProcessStream = Pin<Box<dyn Stream<Item = Result<ProcessingResponse, Status>> + Send>>;

    async fn process(
        &self,
        request: Request<Streaming<ProcessingRequest>>,
    ) -> Result<Response<Self::ProcessStream>, Status> {
        let mut incoming = request.into_inner();
        let mut processor = self.clone();
        let outgoing = async_stream::try_stream! {
            let mut state = State::RequestHeaders;
            while let Some(message) = incoming.message().await? {
                // Keeping inspection in the response stream makes dropping the stream
                // cancel the OCIP RPC without leaving a background job.
                let result = match state.accept(message) {
                    Ok(Event::Headers(direction)) => Ok(headers_response(direction)),
                    Ok(Event::Inspect { direction, body, metadata }) => processor.inspect(direction, body, &metadata).await,
                    Err(error) => Err(error),
                };
                let stop = result.is_err();
                let response = result.unwrap_or_else(Rejection::into_response);
                yield ProcessingResponse {
                    response: Some(response),
                    ..Default::default()
                };
                if stop {
                    return;
                }
            }
            if !matches!(state, State::ResponseHeaders | State::Complete) {
                Err(Status::invalid_argument("incomplete buffered HTTP message"))?;
            }
        };
        Ok(Response::new(Box::pin(outgoing)))
    }
}

impl<I> BufferedProcessor<I> {
    async fn inspect(
        &mut self,
        direction: HttpDirection,
        body: Option<Vec<u8>>,
        metadata: &BodyMetadata,
    ) -> Result<EnvoyResponse, Rejection>
    where
        I: Inspector,
    {
        let mut bytes = body.as_deref().unwrap_or_default();
        let mut decoded = Vec::new();
        if body.is_some() && metadata.encoding != ContentEncoding::Identity {
            metadata
                .encoding
                .decode(bytes, &mut decoded, MAX_BUFFERED_BODY_BYTES)
                .await
                .map_err(encoding_error)?;
            bytes = &decoded;
        }
        if is_plain_utf8_media_type(&metadata.content_type) && std::str::from_utf8(bytes).is_err() {
            return Err(INVALID_CONTENT);
        }
        let (policy, ocip_direction) = match direction {
            HttpDirection::Request => (&self.request_policy, Direction::Request),
            HttpDirection::Response => (&self.response_policy, Direction::Response),
        };
        let outcome = self
            .inspector
            .inspect(bytes, &metadata.content_type, policy, ocip_direction)
            .await
            .map_err(inspection_error)?;
        match (body, outcome) {
            (None, Outcome::Allow) => Ok(headers_response(direction)),
            (Some(_), Outcome::Allow) => Ok(body_response(direction, CommonResponse::default())),
            (_, Outcome::Block) => Err(Rejection(StatusCode::Forbidden, "ocip_policy_block")),
            (None, Outcome::Modify(bytes)) if bytes.is_empty() => Ok(headers_response(direction)),
            (Some(_), Outcome::Modify(bytes)) if bytes.len() <= MAX_BUFFERED_BODY_BYTES => {
                let bytes = if metadata.encoding == ContentEncoding::Identity {
                    bytes
                } else {
                    let mut encoded = Vec::new();
                    metadata
                        .encoding
                        .encode(bytes.as_slice(), &mut encoded, MAX_BUFFERED_BODY_BYTES)
                        .await
                        .map_err(encoding_error)?;
                    encoded
                };
                Ok(body_response(direction, body_replacement(direction, bytes)))
            }
            (_, Outcome::Modify(_)) => Err(BAD_RESULT),
        }
    }
}

pub(super) fn encoding_error(error: EncodingError) -> Rejection {
    match error {
        EncodingError::Invalid => Rejection(StatusCode::BadRequest, "ocip_invalid_encoding"),
        EncodingError::SizeLimit => TOO_LARGE,
        EncodingError::Io(_) => BAD_RESULT,
    }
}

#[derive(PartialEq, Eq)]
struct BodyMetadata {
    content_type: String,
    encoding: ContentEncoding,
}

#[derive(PartialEq, Eq)]
enum State {
    RequestHeaders,
    RequestBody(usize, BodyMetadata),
    ResponseHeaders,
    ResponseBody(usize, BodyMetadata),
    Complete,
}

#[derive(Clone, Copy)]
enum HttpDirection {
    Request,
    Response,
}

enum Event {
    Headers(HttpDirection),
    Inspect {
        direction: HttpDirection,
        body: Option<Vec<u8>>,
        metadata: BodyMetadata,
    },
}

impl State {
    fn accept(&mut self, message: ProcessingRequest) -> Result<Event, Rejection> {
        if message.observability_mode
            || message.flow_control_init.is_some()
            || message.client_window_update.is_some()
            || message.protocol_config.is_some_and(|config| {
                *self != Self::RequestHeaders
                    || config.request_body_mode != BodySendMode::Buffered as i32
                    || config.response_body_mode != BodySendMode::Buffered as i32
                    || config.send_body_without_waiting_for_header_response
            })
        {
            return Err(BAD_PROFILE);
        }

        let (direction, event) = match (std::mem::replace(self, Self::Complete), message.request) {
            (Self::RequestHeaders, Some(EnvoyRequest::RequestHeaders(headers))) => {
                (HttpDirection::Request, read_headers(headers)?)
            }
            (Self::ResponseHeaders, Some(EnvoyRequest::ResponseHeaders(headers))) => {
                (HttpDirection::Response, read_headers(headers)?)
            }
            (Self::RequestBody(length, metadata), Some(EnvoyRequest::RequestBody(body))) => (
                HttpDirection::Request,
                MessagePart::End(Some(read_body(body, length)?), metadata),
            ),
            (Self::ResponseBody(length, metadata), Some(EnvoyRequest::ResponseBody(body))) => (
                HttpDirection::Response,
                MessagePart::End(Some(read_body(body, length)?), metadata),
            ),
            _ => return Err(BAD_FRAMING),
        };

        match event {
            MessagePart::BodyExpected(length, metadata) => {
                *self = match direction {
                    HttpDirection::Request => Self::RequestBody(length, metadata),
                    HttpDirection::Response => Self::ResponseBody(length, metadata),
                };
                Ok(Event::Headers(direction))
            }
            MessagePart::End(body, metadata) => {
                *self = match direction {
                    HttpDirection::Request => Self::ResponseHeaders,
                    HttpDirection::Response => Self::Complete,
                };
                Ok(Event::Inspect {
                    direction,
                    body,
                    metadata,
                })
            }
        }
    }
}

enum MessagePart {
    BodyExpected(usize, BodyMetadata),
    End(Option<Vec<u8>>, BodyMetadata),
}

fn read_headers(headers: HttpHeaders) -> Result<MessagePart, Rejection> {
    let mut length = None;
    let mut content_type = None;
    let mut content_encoding = None;
    if let Some(ref map) = headers.headers {
        for header in &map.headers {
            if header.key.eq_ignore_ascii_case("content-length") {
                set_once(&mut length, header)?;
            } else if header.key.eq_ignore_ascii_case("content-type") {
                set_once(&mut content_type, header)?;
            } else if header.key.eq_ignore_ascii_case("content-encoding") {
                set_once(&mut content_encoding, header)?;
            } else if header.key.eq_ignore_ascii_case("transfer-encoding")
                || header.key.eq_ignore_ascii_case("trailer")
            {
                return Err(BAD_FRAMING);
            }
        }
    }
    let content_type = content_type
        .or_else(|| headers.end_of_stream.then_some("text/plain"))
        .filter(|value| ContentProfile::from_media_type(value).is_some())
        .ok_or(BAD_PROFILE)?;
    let encoding = ContentEncoding::from_header(content_encoding).ok_or(BAD_PROFILE)?;
    let metadata = BodyMetadata {
        content_type: content_type.into(),
        encoding,
    };
    let length = length
        .map(|value| read_length(value, MAX_BUFFERED_BODY_BYTES))
        .transpose()?;
    match (headers.end_of_stream, length) {
        (true, None | Some(0)) => Ok(MessagePart::End(None, metadata)),
        (false, Some(length)) if length > 0 => Ok(MessagePart::BodyExpected(length, metadata)),
        _ => Err(BAD_FRAMING),
    }
}

pub(super) fn set_once<'a>(
    target: &mut Option<&'a str>,
    header: &'a HeaderValue,
) -> Result<(), Rejection> {
    if target.is_some() || (!header.raw_value.is_empty() && !header.value.is_empty()) {
        return Err(BAD_FRAMING);
    }
    let value = if header.raw_value.is_empty() {
        header.value.as_bytes()
    } else {
        &header.raw_value
    };
    if value
        .iter()
        .any(|byte| !matches!(byte, b'\t' | b' '..=b'~'))
    {
        return Err(BAD_FRAMING);
    }
    let value = std::str::from_utf8(value).map_err(|_| BAD_FRAMING)?;
    *target = Some(value.trim_matches([' ', '\t']));
    Ok(())
}

pub(super) fn read_length(value: &str, limit: usize) -> Result<usize, Rejection> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(BAD_FRAMING);
    }
    value
        .parse::<usize>()
        .ok()
        .filter(|length| *length <= limit)
        .ok_or(TOO_LARGE)
}

fn read_body(body: HttpBody, length: usize) -> Result<Vec<u8>, Rejection> {
    if body.body.len() > MAX_BUFFERED_BODY_BYTES {
        return Err(TOO_LARGE);
    }
    if !body.end_of_stream
        || body.end_of_stream_without_message
        || body.grpc_message_compressed
        || body.drain_complete
        || body.body.len() != length
    {
        return Err(BAD_FRAMING);
    }
    Ok(body.body.into())
}

fn headers_response(direction: HttpDirection) -> EnvoyResponse {
    let response = HeadersResponse {
        response: Some(CommonResponse::default()),
    };
    match direction {
        HttpDirection::Request => EnvoyResponse::RequestHeaders(response),
        HttpDirection::Response => EnvoyResponse::ResponseHeaders(response),
    }
}

fn body_response(direction: HttpDirection, common: CommonResponse) -> EnvoyResponse {
    let response = BodyResponse {
        response: Some(common),
    };
    match direction {
        HttpDirection::Request => EnvoyResponse::RequestBody(response),
        HttpDirection::Response => EnvoyResponse::ResponseBody(response),
    }
}

fn body_replacement(direction: HttpDirection, bytes: Vec<u8>) -> CommonResponse {
    let mut remove_headers = ["content-md5", "digest", "content-digest", "repr-digest"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    if matches!(direction, HttpDirection::Response) {
        remove_headers.push("etag".into());
    }
    CommonResponse {
        header_mutation: Some(HeaderMutation {
            set_headers: vec![HeaderValueOption {
                header: Some(HeaderValue {
                    key: "content-length".into(),
                    raw_value: bytes.len().to_string().into_bytes(),
                    ..Default::default()
                }),
                append_action: HeaderAppendAction::OverwriteIfExistsOrAdd as i32,
                ..Default::default()
            }],
            remove_headers,
        }),
        body_mutation: Some(BodyMutation {
            mutation: Some(body_mutation::Mutation::Body(bytes)),
        }),
        ..Default::default()
    }
}

pub(super) struct Rejection(StatusCode, &'static str);

const BAD_FRAMING: Rejection = Rejection(StatusCode::BadRequest, "ocip_invalid_framing");
const BAD_PROFILE: Rejection =
    Rejection(StatusCode::UnsupportedMediaType, "ocip_unsupported_profile");
const INVALID_CONTENT: Rejection = Rejection(StatusCode::BadRequest, "ocip_invalid_utf8");
const TOO_LARGE: Rejection = Rejection(StatusCode::PayloadTooLarge, "ocip_body_limit");
const BAD_RESULT: Rejection = Rejection(StatusCode::BadGateway, "ocip_invalid_result");

impl Rejection {
    pub(super) fn code(self) -> StatusCode {
        self.0
    }

    fn into_response(self) -> EnvoyResponse {
        EnvoyResponse::ImmediateResponse(ImmediateResponse {
            status: Some(HttpStatus {
                code: self.0 as i32,
            }),
            details: self.1.into(),
            ..Default::default()
        })
    }
}

fn inspection_error(error: ClientError) -> Rejection {
    match error {
        ClientError::SizeLimit
        | ClientError::Rpc {
            reason: Some(RpcReason::SizeLimit),
            ..
        } => TOO_LARGE,
        ClientError::Inspection(ErrorReason::InvalidContent) => INVALID_CONTENT,
        ClientError::Timeout
        | ClientError::Inspection(ErrorReason::EngineTimeout)
        | ClientError::Rpc {
            code: Code::DeadlineExceeded,
            ..
        }
        | ClientError::Indeterminate {
            code: Code::DeadlineExceeded,
        } => Rejection(StatusCode::GatewayTimeout, "ocip_timeout"),
        ClientError::Connect
        | ClientError::Inspection(ErrorReason::EngineUnavailable)
        | ClientError::Rpc {
            code: Code::Unavailable,
            ..
        }
        | ClientError::Rpc {
            reason: Some(RpcReason::TenantQuota | RpcReason::ServerOverloaded),
            ..
        } => Rejection(StatusCode::ServiceUnavailable, "ocip_unavailable"),
        _ => BAD_RESULT,
    }
}

#[cfg(test)]
mod tests;
