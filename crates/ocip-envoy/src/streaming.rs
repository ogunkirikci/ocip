use std::{
    env, io,
    pin::Pin,
    sync::{Arc, OnceLock},
    time::Instant,
};

use ocip_client::{
    Client, ClientError, ContentEncoding, ContentProfile, Direction, ErrorReason,
    MAX_BINARY_CHUNK_BYTES, MAX_BINARY_STREAM_BYTES, MAX_RETAINED_FILE_REQUEST_BYTES, RpcReason,
    StreamingDecision, StreamingFailure, StreamingFailureKind,
};
use prost::bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio_stream::Stream;
use tokio_util::io::StreamReader;
use tonic::{Request, Response, Status, Streaming};

use crate::{
    envoy::{
        service::ext_proc::v3::{
            BodyMutation, BodyResponse, CommonResponse, HeaderMutation, HeadersResponse, HttpBody,
            HttpHeaders, ImmediateResponse, ProcessingRequest, ProcessingResponse,
            StreamedBodyResponse, body_mutation,
            external_processor_server::{ExternalProcessor, ExternalProcessorServer},
            processing_request::Request as Input,
            processing_response::Response as Output,
        },
        r#type::v3::{HttpStatus, StatusCode},
    },
    processor::{encoding_error, read_length, set_once},
};

// Envoy can coalesce socket reads before sending a full-duplex callback.
const MAX_EXT_PROC_INPUT_BYTES: usize = 2 * 1024 * 1024;
const REPLAY_CHUNK_BYTES: usize = 256 * 1024;
const MAX_MEMORY_FILE_BYTES: usize = 2 * 1024 * 1024;
static RETAINED_MEMORY: Semaphore = Semaphore::const_new(32 * 1024 * 1024);
static PROFILE: OnceLock<bool> = OnceLock::new();

/// Processor for a dedicated FULL_DUPLEX_STREAMED route with one inspected
/// message per RPC.
pub struct StreamingProcessor {
    client: Client,
    request_policy: Arc<str>,
    response_policy: Option<Arc<str>>,
    file_preview: bool,
}

impl StreamingProcessor {
    /// Processes multipart request bodies.
    pub fn new(client: Client, policy: &str) -> Self {
        Self {
            client,
            request_policy: policy.into(),
            response_policy: None,
            file_preview: false,
        }
    }

    /// Processes a raw file on either a request or a response route.
    pub fn file(client: Client, request_policy: &str, response_policy: &str) -> Self {
        Self {
            client,
            request_policy: request_policy.into(),
            response_policy: Some(response_policy.into()),
            file_preview: false,
        }
    }

    /// Processes identity-coded raw files with native OCIP preview.
    pub fn with_file_preview(mut self) -> Self {
        self.file_preview = true;
        self
    }

    pub fn into_service(self) -> ExternalProcessorServer<Self> {
        ExternalProcessorServer::new(self)
            .max_decoding_message_size(MAX_EXT_PROC_INPUT_BYTES)
            .max_encoding_message_size(REPLAY_CHUNK_BYTES + 1024)
    }
}

#[tonic::async_trait]
impl ExternalProcessor for StreamingProcessor {
    type ProcessStream = Pin<Box<dyn Stream<Item = Result<ProcessingResponse, Status>> + Send>>;

    async fn process(
        &self,
        request: Request<Streaming<ProcessingRequest>>,
    ) -> Result<Response<Self::ProcessStream>, Status> {
        let mut incoming = request.into_inner();
        let mut client = self.client.clone();
        let request_policy = self.request_policy.clone();
        let response_policy = self.response_policy.clone();
        let file_preview = self.file_preview;
        let outgoing = async_stream::try_stream! {
            let Some(first) = incoming.message().await? else { return; };
            let (headers, direction, policy) = match first.request.filter(|_| !first.observability_mode) {
                Some(Input::RequestHeaders(headers)) => (headers, Direction::Request, request_policy),
                Some(Input::ResponseHeaders(headers)) if let Some(policy) = response_policy.as_ref() => {
                    (headers, Direction::Response, policy.clone())
                }
                _ => {
                    yield reject(StatusCode::BadRequest);
                    return;
                }
            };
            let multipart = response_policy.is_none();
            let metadata = match stream_headers(&headers, multipart) {
                Ok(metadata) => metadata,
                Err(status) => {
                    eprintln!("streaming headers rejected: {status:?}");
                    yield reject(status);
                    return;
                }
            };
            if multipart {
                yield headers_response(direction, Some(HeaderMutation {
                        remove_headers: ["content-md5", "content-digest", "repr-digest", "digest"]
                            .map(String::from).to_vec(),
                        ..Default::default()
                }));
            }

            let profile = (*PROFILE.get_or_init(|| env::var_os("OCIP_PROFILE").is_some())).then(Instant::now);
            let result = inspect(&mut client, &mut incoming, &metadata, &policy, direction, file_preview).await;
            let inspected = profile.map(|start| start.elapsed());
            match result {
                Ok(Some(staged)) => {
                    // File headers stay pending so Envoy can still send a local
                    // error response if inspection rejects a download.
                    if !multipart {
                        yield headers_response(direction, None);
                    }
                    let mut total = 0;
                    let storage = match staged {
                        StagedBody::Memory { bytes, _permit } => {
                            total = bytes.len();
                            let mut bytes = Bytes::from(bytes);
                            while bytes.len() > REPLAY_CHUNK_BYTES {
                                yield streamed_body(direction, bytes.split_to(REPLAY_CHUNK_BYTES), false);
                            }
                            yield streamed_body(direction, bytes, true);
                            "memory"
                        }
                        StagedBody::File(mut staged) => {
                            let mut buffer = vec![0; MAX_BINARY_CHUNK_BYTES];
                            loop {
                                let count = staged.get_mut().read(&mut buffer).await.map_err(|_| Status::internal("staging read failed"))?;
                                if count == 0 { break; }
                                total += count;
                                yield streamed_body(direction, Bytes::copy_from_slice(&buffer[..count]), false);
                            }
                            yield streamed_body(direction, Bytes::new(), true);
                            "disk"
                        }
                    };
                    if let (Some(start), Some(inspected)) = (profile, inspected) {
                        eprintln!("OCIP_PROFILE envoy scan_us={} replay_us={} bytes={} storage={storage}",
                            inspected.as_micros(), (start.elapsed() - inspected).as_micros(), total);
                    }
                }
                Ok(None) => yield reject(StatusCode::Forbidden),
                Err(code) => yield reject(code),
            }
        };
        Ok(Response::new(Box::pin(outgoing)))
    }
}

struct StreamMetadata {
    content_type: String,
    length: Option<usize>,
    encoding: ContentEncoding,
    raw_file: bool,
}

enum StagedBody {
    Memory {
        bytes: Vec<u8>,
        _permit: SemaphorePermit<'static>,
    },
    File(BufWriter<tokio::fs::File>),
}

impl StagedBody {
    fn original(length: Option<usize>) -> Result<Self, StatusCode> {
        let capacity = length.unwrap_or(MAX_MEMORY_FILE_BYTES);
        if capacity <= MAX_MEMORY_FILE_BYTES
            && let Ok(permit) = RETAINED_MEMORY.try_acquire_many(capacity as u32)
        {
            return Ok(Self::Memory {
                bytes: Vec::with_capacity(capacity),
                _permit: permit,
            });
        }
        Ok(Self::File(buffered_file()?))
    }

    async fn retain(&mut self, chunk: &[u8]) -> Result<(), StatusCode> {
        if let Self::Memory { bytes, .. } = self {
            if chunk.len() <= bytes.capacity() - bytes.len() {
                bytes.extend_from_slice(chunk);
                return Ok(());
            }
            let mut file = buffered_file()?;
            file.write_all(bytes)
                .await
                .map_err(|_| StatusCode::BadGateway)?;
            *self = Self::File(file);
        }
        if let Self::File(file) = self {
            file.write_all(chunk)
                .await
                .map_err(|_| StatusCode::BadGateway)?;
        }
        Ok(())
    }

    async fn prepare_replay(&mut self) -> Result<(), StatusCode> {
        if let Self::File(file) = self {
            file.flush().await.map_err(|_| StatusCode::BadGateway)?;
            rewind(file.get_mut()).await?;
        }
        Ok(())
    }
}

fn buffered_file() -> Result<BufWriter<tokio::fs::File>, StatusCode> {
    Ok(BufWriter::with_capacity(
        4 * MAX_BINARY_CHUNK_BYTES,
        staging_file()?,
    ))
}

fn stream_headers(message: &HttpHeaders, multipart: bool) -> Result<StreamMetadata, StatusCode> {
    if message.end_of_stream {
        return Err(StatusCode::BadRequest);
    }
    let mut content_type = None;
    let mut content_encoding = None;
    let mut length = None;
    if let Some(headers) = &message.headers {
        for header in &headers.headers {
            if header.key.eq_ignore_ascii_case("trailer") {
                return Err(StatusCode::BadRequest);
            }
            let value = if header.key.eq_ignore_ascii_case("content-type") {
                &mut content_type
            } else if header.key.eq_ignore_ascii_case("content-encoding") {
                &mut content_encoding
            } else if header.key.eq_ignore_ascii_case("content-length") {
                &mut length
            } else {
                continue;
            };
            set_once(value, header).map_err(|_| StatusCode::BadRequest)?;
        }
    }
    let content_type = content_type
        .filter(|value| match ContentProfile::from_media_type(value) {
            Some(ContentProfile::Multipart(_)) => multipart,
            Some(ContentProfile::File) => !multipart,
            _ => false,
        })
        .ok_or(StatusCode::UnsupportedMediaType)?;
    let encoding =
        ContentEncoding::from_header(content_encoding).ok_or(StatusCode::UnsupportedMediaType)?;
    let length = length
        .map(|value| read_length(value, MAX_BINARY_STREAM_BYTES))
        .transpose()
        .map_err(|error| error.code())?;
    Ok(StreamMetadata {
        content_type: content_type.into(),
        length,
        encoding,
        raw_file: !multipart,
    })
}

fn buffered_file_length(metadata: &StreamMetadata) -> Option<usize> {
    metadata.length.filter(|length| {
        metadata.raw_file
            && metadata.encoding == ContentEncoding::Identity
            && *length <= MAX_RETAINED_FILE_REQUEST_BYTES
    })
}

async fn inspect(
    client: &mut Client,
    incoming: &mut Streaming<ProcessingRequest>,
    metadata: &StreamMetadata,
    policy: &str,
    direction: Direction,
    file_preview: bool,
) -> Result<Option<StagedBody>, StatusCode> {
    if metadata.raw_file && metadata.encoding == ContentEncoding::Identity {
        if !file_preview
            && let Some(length) = buffered_file_length(metadata)
            && let Ok(permit) = RETAINED_MEMORY.try_acquire_many(length as u32)
        {
            let mut bytes = Vec::with_capacity(length);
            let mut received = 0;
            loop {
                let body = next_body(incoming, direction, Some(length), &mut received).await?;
                bytes.extend_from_slice(&body.body);
                if body.end_of_stream {
                    break;
                }
            }
            let bytes = Bytes::from(bytes);
            return match client
                .inspect_retained_file(bytes.clone(), &metadata.content_type, policy, direction)
                .await
                .map_err(service_error)?
            {
                StreamingDecision::Allow => Ok(Some(StagedBody::Memory {
                    bytes: bytes.into(),
                    _permit: permit,
                })),
                StreamingDecision::Block => Ok(None),
                StreamingDecision::Modify => Err(StatusCode::BadGateway),
            };
        }
        let mut original = StagedBody::original(metadata.length)?;
        let mut input_error = None;
        let retained = &mut original;
        let failure = &mut input_error;
        let input = async_stream::stream! {
            let mut length = 0;
            loop {
                let result = async {
                    let body = next_body(incoming, direction, metadata.length, &mut length).await?;
                    retained.retain(&body.body).await?;
                    Ok::<_, StatusCode>(body)
                }.await;
                let body = match result {
                    Ok(body) => body,
                    Err(status) => {
                        *failure = Some(status);
                        yield Err(io::Error::other("cannot read or stage the Envoy body"));
                        break;
                    }
                };
                if !body.body.is_empty() {
                    yield Ok(body.body);
                }
                if body.end_of_stream {
                    break;
                }
            }
        };
        let reader = StreamReader::new(Box::pin(input));
        let decision = if file_preview {
            client
                .inspect_file_with_preview(reader, &metadata.content_type, policy, direction)
                .await
        } else {
            client
                .inspect_file_retaining_original(reader, &metadata.content_type, policy, direction)
                .await
                .map(|outcome| outcome.decision)
        }
        .map_err(|error| input_error.unwrap_or_else(|| service_error(error)))?;
        return match decision {
            StreamingDecision::Allow => {
                original.prepare_replay().await?;
                Ok(Some(original))
            }
            StreamingDecision::Block => Ok(None),
            StreamingDecision::Modify => Err(StatusCode::BadGateway),
        };
    }

    let mut staged = staging_file()?;
    let mut original = None;
    let outcome = if metadata.encoding != ContentEncoding::Identity {
        let mut encoded = staging_file()?;
        feed(incoming, &mut encoded, direction, metadata.length).await?;
        rewind(&mut encoded).await?;
        let mut decoded = staging_file()?;
        metadata
            .encoding
            .decode(&mut encoded, &mut decoded, MAX_BINARY_STREAM_BYTES)
            .await
            .map_err(|error| encoding_error(error).code())?;
        rewind(&mut decoded).await?;
        original = Some(encoded);
        client
            .inspect_binary_streaming(
                decoded,
                &mut staged,
                &metadata.content_type,
                policy,
                direction,
            )
            .await
            .map_err(service_error)?
    } else {
        let (input, writer) = tokio::io::duplex(MAX_BINARY_CHUNK_BYTES);
        let feed = feed(incoming, writer, direction, metadata.length);
        let inspect = client.inspect_binary_streaming(
            input,
            &mut staged,
            &metadata.content_type,
            policy,
            direction,
        );
        tokio::pin!(feed, inspect);
        tokio::select! {
            biased;
            sent = &mut feed => {
                sent?;
                inspect.await.map_err(service_error)?
            }
            outcome = &mut inspect => {
                let outcome = outcome.map_err(service_error)?;
                feed.await?;
                outcome
            }
        }
    };
    if outcome.decision == StreamingDecision::Block {
        return Ok(None);
    }
    rewind(&mut staged).await?;
    if staged
        .metadata()
        .await
        .map_err(|_| StatusCode::BadGateway)?
        .len()
        != outcome.output_bytes
    {
        return Err(StatusCode::BadGateway);
    }
    if let Some(mut encoded) = original {
        if outcome.decision == StreamingDecision::Allow {
            rewind(&mut encoded).await?;
            return Ok(Some(StagedBody::File(BufWriter::new(encoded))));
        }
        let mut encoded = staging_file()?;
        metadata
            .encoding
            .encode(staged, &mut encoded, MAX_BINARY_STREAM_BYTES)
            .await
            .map_err(|error| encoding_error(error).code())?;
        rewind(&mut encoded).await?;
        return Ok(Some(StagedBody::File(BufWriter::new(encoded))));
    }
    Ok(Some(StagedBody::File(BufWriter::new(staged))))
}

fn staging_file() -> Result<tokio::fs::File, StatusCode> {
    tempfile::tempfile()
        .map(tokio::fs::File::from_std)
        .map_err(|_| StatusCode::BadGateway)
}

async fn rewind(file: &mut tokio::fs::File) -> Result<(), StatusCode> {
    file.flush().await.map_err(|_| StatusCode::BadGateway)?;
    file.rewind()
        .await
        .map(|_| ())
        .map_err(|_| StatusCode::BadGateway)
}

async fn feed(
    incoming: &mut Streaming<ProcessingRequest>,
    mut writer: impl AsyncWrite + Unpin,
    direction: Direction,
    expected: Option<usize>,
) -> Result<(), StatusCode> {
    let mut length = 0;
    loop {
        let body = next_body(incoming, direction, expected, &mut length).await?;
        writer
            .write_all(&body.body)
            .await
            .map_err(|_| StatusCode::BadGateway)?;
        if body.end_of_stream {
            return Ok(());
        }
    }
}

async fn next_body(
    incoming: &mut Streaming<ProcessingRequest>,
    direction: Direction,
    expected: Option<usize>,
    length: &mut usize,
) -> Result<HttpBody, StatusCode> {
    let event = incoming
        .message()
        .await
        .map_err(|error| {
            eprintln!("streaming inspection could not read ext_proc event: {error}");
            StatusCode::BadRequest
        })?
        .ok_or(StatusCode::BadRequest)?;
    let body = match (direction, event.request) {
        (Direction::Request, Some(Input::RequestBody(body)))
        | (Direction::Response, Some(Input::ResponseBody(body))) => body,
        _ => return Err(StatusCode::BadRequest),
    };
    if event.observability_mode || body.grpc_message_compressed || body.drain_complete {
        eprintln!(
            "streaming inspection received unsupported flags: observability={}, compression={}, draining={}",
            event.observability_mode, body.grpc_message_compressed, body.drain_complete
        );
        return Err(StatusCode::BadRequest);
    }
    *length += body.body.len();
    if *length > MAX_BINARY_STREAM_BYTES {
        return Err(StatusCode::PayloadTooLarge);
    }
    if expected
        .is_some_and(|expected| *length > expected || (body.end_of_stream && expected != *length))
    {
        eprintln!(
            "streaming inspection has mismatched body length: expected {expected:?}, got {length}"
        );
        return Err(StatusCode::BadRequest);
    }
    Ok(body)
}

fn service_error(error: StreamingFailure) -> StatusCode {
    eprintln!("streaming inspection failed: {:?}", error.kind);
    match error.kind {
        StreamingFailureKind::Session(ClientError::Inspection(ErrorReason::InvalidContent)) => {
            StatusCode::BadRequest
        }
        StreamingFailureKind::Session(
            ClientError::SizeLimit
            | ClientError::Rpc {
                reason: Some(RpcReason::SizeLimit),
                ..
            },
        ) => StatusCode::PayloadTooLarge,
        _ => StatusCode::BadGateway,
    }
}

fn headers_response(
    direction: Direction,
    header_mutation: Option<HeaderMutation>,
) -> ProcessingResponse {
    let headers = HeadersResponse {
        response: Some(CommonResponse {
            header_mutation,
            ..Default::default()
        }),
    };
    wrap(if direction == Direction::Request {
        Output::RequestHeaders(headers)
    } else {
        Output::ResponseHeaders(headers)
    })
}

fn streamed_body(direction: Direction, bytes: Bytes, end_of_stream: bool) -> ProcessingResponse {
    body_response(
        direction,
        CommonResponse {
            body_mutation: Some(BodyMutation {
                mutation: Some(body_mutation::Mutation::StreamedResponse(
                    StreamedBodyResponse {
                        body: bytes,
                        end_of_stream,
                        ..Default::default()
                    },
                )),
            }),
            ..Default::default()
        },
    )
}

fn body_response(direction: Direction, response: CommonResponse) -> ProcessingResponse {
    let response = BodyResponse {
        response: Some(response),
    };
    wrap(if direction == Direction::Request {
        Output::RequestBody(response)
    } else {
        Output::ResponseBody(response)
    })
}

fn reject(code: StatusCode) -> ProcessingResponse {
    wrap(Output::ImmediateResponse(ImmediateResponse {
        status: Some(HttpStatus { code: code as i32 }),
        details: "ocip_binary_stream".into(),
        ..Default::default()
    }))
}

fn wrap(response: Output) -> ProcessingResponse {
    ProcessingResponse {
        response: Some(response),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unknown_length_spills_to_disk_without_changing_the_body() {
        let mut staged = StagedBody::original(None).unwrap();
        let chunk = vec![0xff; MAX_MEMORY_FILE_BYTES];
        staged.retain(&chunk).await.unwrap();
        assert!(matches!(staged, StagedBody::Memory { .. }));
        staged.retain(b"tail").await.unwrap();
        staged.prepare_replay().await.unwrap();
        let StagedBody::File(mut file) = staged else {
            panic!("oversized memory body must spill");
        };
        let mut received = Vec::new();
        file.get_mut().read_to_end(&mut received).await.unwrap();
        assert_eq!(received.len(), chunk.len() + 4);
        assert!(received.starts_with(&chunk));
        assert!(received.ends_with(b"tail"));
    }
}
