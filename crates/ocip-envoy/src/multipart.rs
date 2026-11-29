use std::{pin::Pin, sync::Arc};

use ocip_client::{
    Client, ClientError, ContentProfile, Direction, ErrorReason, MAX_MULTIPART_STREAM_BYTES,
    RpcReason, StreamingDecision, StreamingFailure, StreamingFailureKind,
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, DuplexStream};
use tokio_stream::Stream;
use tonic::{Request, Response, Status, Streaming};

use crate::{
    envoy::{
        service::ext_proc::v3::{
            BodyMutation, BodyResponse, CommonResponse, HeaderMutation, HeadersResponse,
            HttpHeaders, ImmediateResponse, ProcessingRequest, ProcessingResponse,
            StreamedBodyResponse, body_mutation,
            external_processor_server::{ExternalProcessor, ExternalProcessorServer},
            processing_request::Request as Input,
            processing_response::Response as Output,
        },
        r#type::v3::{HttpStatus, StatusCode},
    },
    processor::{MAX_MESSAGE_BYTES, read_length, set_once},
};

// Envoy can coalesce socket reads before sending a full-duplex callback.
const MAX_EXT_PROC_INPUT_BYTES: usize = 2 * 1024 * 1024;

/// Request-side processor for a dedicated FULL_DUPLEX_STREAMED upload route.
pub struct MultipartProcessor {
    client: Client,
    policy: Arc<str>,
}

impl MultipartProcessor {
    pub fn new(client: Client, policy: &str) -> Self {
        Self {
            client,
            policy: policy.into(),
        }
    }

    pub fn into_service(self) -> ExternalProcessorServer<Self> {
        ExternalProcessorServer::new(self)
            .max_decoding_message_size(MAX_EXT_PROC_INPUT_BYTES)
            .max_encoding_message_size(MAX_MESSAGE_BYTES)
    }
}

#[tonic::async_trait]
impl ExternalProcessor for MultipartProcessor {
    type ProcessStream = Pin<Box<dyn Stream<Item = Result<ProcessingResponse, Status>> + Send>>;

    async fn process(
        &self,
        request: Request<Streaming<ProcessingRequest>>,
    ) -> Result<Response<Self::ProcessStream>, Status> {
        let mut incoming = request.into_inner();
        let mut client = self.client.clone();
        let policy = self.policy.clone();
        let outgoing = async_stream::try_stream! {
            let Some(first) = incoming.message().await? else { return; };
            let Some(Input::RequestHeaders(headers)) = first.request.filter(|_| !first.observability_mode) else {
                eprintln!("multipart upload did not start with enforcement request headers");
                yield reject(StatusCode::BadRequest);
                return;
            };
            let (content_type, length) = match upload_headers(&headers) {
                Ok(metadata) => metadata,
                Err(status) => {
                    eprintln!("multipart request headers rejected: {status:?}");
                    yield reject(status);
                    return;
                }
            };
            let mut staged = match tempfile::tempfile() {
                Ok(file) => tokio::fs::File::from_std(file),
                Err(_) => {
                    yield reject(StatusCode::BadGateway);
                    return;
                }
            };
            yield wrap(Output::RequestHeaders(HeadersResponse {
                response: Some(CommonResponse {
                    header_mutation: Some(HeaderMutation {
                        remove_headers: ["content-md5", "content-digest", "repr-digest", "digest"]
                            .map(String::from).to_vec(),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            }));

            let result = inspect(&mut client, &mut incoming, &mut staged, &content_type, &policy, length).await;
            match result {
                Ok(StreamingDecision::Allow | StreamingDecision::Modify) => {
                    let mut buffer = [0; 16 * 1024];
                    loop {
                        let count = staged.read(&mut buffer).await.map_err(|_| Status::internal("upload staging read failed"))?;
                        yield streamed_body(&buffer[..count], count == 0);
                        if count == 0 { break; }
                    }
                }
                Ok(StreamingDecision::Block) => yield reject(StatusCode::Forbidden),
                Err(code) => yield reject(code),
            }
        };
        Ok(Response::new(Box::pin(outgoing)))
    }
}

fn upload_headers(message: &HttpHeaders) -> Result<(String, Option<usize>), StatusCode> {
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
        .filter(|value| {
            matches!(
                ContentProfile::from_media_type(value),
                Some(ContentProfile::Multipart(_))
            )
        })
        .ok_or(StatusCode::UnsupportedMediaType)?;
    if content_encoding.is_some_and(|value| !value.eq_ignore_ascii_case("identity")) {
        return Err(StatusCode::UnsupportedMediaType);
    }
    let length = length
        .map(|value| read_length(value, MAX_MULTIPART_STREAM_BYTES))
        .transpose()
        .map_err(|error| error.code())?;
    Ok((content_type.into(), length))
}

async fn inspect(
    client: &mut Client,
    incoming: &mut Streaming<ProcessingRequest>,
    staged: &mut tokio::fs::File,
    content_type: &str,
    policy: &str,
    length: Option<usize>,
) -> Result<StreamingDecision, StatusCode> {
    let (input, writer) = tokio::io::duplex(16 * 1024);
    let outcome = {
        let feed = feed(incoming, writer, length);
        let inspect = client.inspect_multipart_streaming(
            input,
            &mut *staged,
            content_type,
            policy,
            Direction::Request,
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
    if outcome.decision != StreamingDecision::Block {
        staged.flush().await.map_err(|_| StatusCode::BadGateway)?;
        staged.rewind().await.map_err(|_| StatusCode::BadGateway)?;
        if staged
            .metadata()
            .await
            .map_err(|_| StatusCode::BadGateway)?
            .len()
            != outcome.output_bytes
        {
            return Err(StatusCode::BadGateway);
        }
    }
    Ok(outcome.decision)
}

async fn feed(
    incoming: &mut Streaming<ProcessingRequest>,
    mut writer: DuplexStream,
    expected: Option<usize>,
) -> Result<(), StatusCode> {
    let mut length = 0;
    while let Some(event) = incoming.message().await.map_err(|error| {
        eprintln!("multipart upload could not read ext_proc event: {error}");
        StatusCode::BadRequest
    })? {
        let Some(Input::RequestBody(body)) = event.request else {
            eprintln!(
                "multipart upload received a non-body event: trailers={}",
                matches!(event.request, Some(Input::RequestTrailers(_)))
            );
            return Err(StatusCode::BadRequest);
        };
        if event.observability_mode || body.grpc_message_compressed || body.drain_complete {
            eprintln!(
                "multipart upload received unsupported flags: observability={}, compression={}, draining={}",
                event.observability_mode, body.grpc_message_compressed, body.drain_complete
            );
            return Err(StatusCode::BadRequest);
        }
        length += body.body.len();
        if length > MAX_MULTIPART_STREAM_BYTES {
            return Err(StatusCode::PayloadTooLarge);
        }
        writer
            .write_all(&body.body)
            .await
            .map_err(|_| StatusCode::BadGateway)?;
        if body.end_of_stream {
            return if expected.is_none_or(|expected| expected == length) {
                Ok(())
            } else {
                eprintln!(
                    "multipart upload has mismatched body length: expected {expected:?}, got {length}"
                );
                Err(StatusCode::BadRequest)
            };
        }
    }
    eprintln!("multipart upload ended without an end-of-stream body callback");
    Err(StatusCode::BadRequest)
}

fn service_error(error: StreamingFailure) -> StatusCode {
    eprintln!("multipart upload inspection failed: {:?}", error.kind);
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

fn streamed_body(bytes: &[u8], end_of_stream: bool) -> ProcessingResponse {
    wrap(Output::RequestBody(BodyResponse {
        response: Some(CommonResponse {
            body_mutation: Some(BodyMutation {
                mutation: Some(body_mutation::Mutation::StreamedResponse(
                    StreamedBodyResponse {
                        body: bytes.to_vec(),
                        end_of_stream,
                        ..Default::default()
                    },
                )),
            }),
            ..Default::default()
        }),
    }))
}

fn reject(code: StatusCode) -> ProcessingResponse {
    wrap(Output::ImmediateResponse(ImmediateResponse {
        status: Some(HttpStatus { code: code as i32 }),
        details: "ocip_multipart_stream".into(),
        ..Default::default()
    }))
}

fn wrap(response: Output) -> ProcessingResponse {
    ProcessingResponse {
        response: Some(response),
        ..Default::default()
    }
}
