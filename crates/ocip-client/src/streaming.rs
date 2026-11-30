use std::{future::poll_fn, io, pin::Pin, task::Poll};

use bytes::{BufMut, Bytes, BytesMut};
use ocip_core::inspection::{MAX_FILE_PREVIEW_BYTES, MAX_RETAINED_FILE_CHUNK_BYTES};
use ocip_core::{resources::ByteLimits, session::Decision};
use ocip_proto::v1alpha1::{
    Action, ContentChunk, ContentEnd, InputCredit, InspectRequest, InspectResponse,
    InspectRetainedFileRequest, OutputAck, OutputChunk, PreviewFileRequest, ProcessingMode,
    SessionAccepted, SessionComplete, SessionStart, StreamingOptions as WireStreamingOptions,
    inspect_request::Payload as RequestPayload, inspect_response::Payload as ResponsePayload,
    preview_file_response,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout_at};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::io::poll_read_buf;
use tonic::{Code, Request, Streaming};
use uuid::Uuid;

use crate::{
    Client, ClientError, ContentProfile, DEADLINE, Direction, ErrorReason, MAX_BINARY_CHUNK_BYTES,
    MAX_BINARY_STREAM_BYTES, MAX_BODY_BYTES, MAX_CHUNK_BYTES, MAX_RETAINED_FILE_REQUEST_BYTES,
    Outcome, StreamingBlock, buffered, message, rpc_error,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamingDecision {
    Allow,
    Modify,
    Block,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StreamingOptions {
    pub output_window_bytes: u64,
    pub allow_buffered_fallback: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamingOutcome {
    pub decision: StreamingDecision,
    /// Bytes accepted by the local writer, including any released blocked prefix.
    pub output_bytes: u64,
    pub audit_id: [u8; 16],
    /// Transport evidence from a streaming block. Buffered outcomes omit it.
    pub block: Option<StreamingBlock>,
}

#[derive(Debug)]
pub enum StreamingFailureKind {
    Session(ClientError),
    Input(io::Error),
    Output(io::Error),
}

#[derive(Debug)]
pub struct StreamingFailure {
    pub kind: StreamingFailureKind,
    /// Bytes the output writer accepted. This can include a partially written chunk.
    pub released_output_bytes: u64,
}

impl From<ClientError> for StreamingFailureKind {
    fn from(error: ClientError) -> Self {
        Self::Session(error)
    }
}

impl Client {
    /// Inspects identity-encoded UTF-8 plain text without buffering the whole body.
    ///
    /// An ACK is sent after the writer accepts the entire output chunk. The writer
    /// owns flushing and its own buffer limits. Bytes it accepts are provisional
    /// until terminal verification and cannot be rolled back by this call.
    /// Dropping the future cancels the RPC. Buffered fallback is disabled.
    pub async fn inspect_streaming(
        &mut self,
        input: impl AsyncRead,
        output: impl AsyncWrite,
        policy_ref: &str,
        direction: Direction,
        output_window_bytes: u64,
    ) -> Result<StreamingOutcome, StreamingFailure> {
        self.inspect_streaming_with_options(
            input,
            output,
            policy_ref,
            direction,
            StreamingOptions {
                output_window_bytes,
                allow_buffered_fallback: false,
            },
        )
        .await
        .map(|(_, outcome)| outcome)
    }

    /// Requests streaming, optionally allowing the peer to choose buffered mode
    /// in its first acceptance. Returns the effective mode and outcome.
    ///
    /// The buffered path retains input up to the negotiated cap and writes an
    /// allowed or modified body only after terminal and gRPC verification.
    pub async fn inspect_streaming_with_options(
        &mut self,
        input: impl AsyncRead,
        output: impl AsyncWrite,
        policy_ref: &str,
        direction: Direction,
        options: StreamingOptions,
    ) -> Result<(ProcessingMode, StreamingOutcome), StreamingFailure> {
        self.inspect_stream_with_type(
            input,
            output,
            ("text/plain", StreamProfile::Text),
            policy_ref,
            direction,
            options,
        )
        .await
    }

    /// Streams a multipart form, whose binary output is provisional until the
    /// terminal result and gRPC status are verified. Use a staging writer if
    /// the caller needs a block to prevent all delivery.
    pub async fn inspect_multipart_streaming(
        &mut self,
        input: impl AsyncRead,
        output: impl AsyncWrite,
        content_type: &str,
        policy_ref: &str,
        direction: Direction,
    ) -> Result<StreamingOutcome, StreamingFailure> {
        if !matches!(
            ContentProfile::from_media_type(content_type),
            Some(ContentProfile::Multipart(_))
        ) {
            return Err(StreamingFailure {
                kind: ClientError::Protocol.into(),
                released_output_bytes: 0,
            });
        }
        self.inspect_binary_streaming(input, output, content_type, policy_ref, direction)
            .await
    }

    /// Streams an opaque file or multipart form. The output is provisional
    /// until the terminal decision and gRPC status are verified. Stage it to
    /// prevent delivery on a block or error.
    pub async fn inspect_binary_streaming(
        &mut self,
        input: impl AsyncRead,
        output: impl AsyncWrite,
        content_type: &str,
        policy_ref: &str,
        direction: Direction,
    ) -> Result<StreamingOutcome, StreamingFailure> {
        let profile = match ContentProfile::from_media_type(content_type) {
            Some(ContentProfile::File) => StreamProfile::File,
            Some(ContentProfile::Multipart(_)) => StreamProfile::Multipart,
            _ => {
                return Err(StreamingFailure {
                    kind: ClientError::Protocol.into(),
                    released_output_bytes: 0,
                });
            }
        };
        self.inspect_stream_with_type(
            input,
            output,
            (content_type, profile),
            policy_ref,
            direction,
            StreamingOptions {
                output_window_bytes: MAX_BINARY_CHUNK_BYTES as u64,
                allow_buffered_fallback: false,
            },
        )
        .await
        .map(|(_, outcome)| outcome)
    }

    /// Inspects an opaque file whose unchanged bytes remain with the caller.
    /// The caller may release those bytes after a verified ALLOW. Older peers
    /// may still echo the unchanged file, which the SDK drains and validates.
    pub async fn inspect_file_retaining_original(
        &mut self,
        input: impl AsyncRead,
        content_type: &str,
        policy_ref: &str,
        direction: Direction,
    ) -> Result<StreamingOutcome, StreamingFailure> {
        if ContentProfile::from_media_type(content_type) != Some(ContentProfile::File) {
            return Err(StreamingFailure {
                kind: ClientError::Protocol.into(),
                released_output_bytes: 0,
            });
        }
        self.inspect_stream_with_type(
            input,
            tokio::io::sink(),
            (content_type, StreamProfile::RetainedFile),
            policy_ref,
            direction,
            StreamingOptions {
                output_window_bytes: MAX_BINARY_CHUNK_BYTES as u64,
                allow_buffered_fallback: false,
            },
        )
        .await
        .map(|(_, outcome)| outcome)
    }

    /// Inspects a complete identity-coded file. The caller can forward its
    /// original bytes after ALLOW. Peers without the unary method use streaming.
    pub async fn inspect_retained_file(
        &mut self,
        body: Bytes,
        content_type: &str,
        policy_ref: &str,
        direction: Direction,
    ) -> Result<StreamingDecision, StreamingFailure> {
        let without_output = |error: ClientError| StreamingFailure {
            kind: error.into(),
            released_output_bytes: 0,
        };
        let start =
            retained_file_start(content_type, policy_ref, direction).map_err(without_output)?;
        if body.len() > MAX_RETAINED_FILE_REQUEST_BYTES {
            return Err(without_output(ClientError::SizeLimit));
        }
        let mut request = Request::new(InspectRetainedFileRequest {
            start: Some(start),
            body: body.clone(),
        });
        request.set_timeout(DEADLINE);
        let response =
            match tokio::time::timeout(DEADLINE, self.grpc.inspect_retained_file(request))
                .await
                .map_err(|_| without_output(ClientError::Timeout))?
            {
                Ok(response) => response.into_inner(),
                Err(status) if status.code() == Code::Unimplemented => {
                    return self
                        .inspect_file_retaining_original(
                            std::io::Cursor::new(body),
                            content_type,
                            policy_ref,
                            direction,
                        )
                        .await
                        .map(|outcome| outcome.decision);
                }
                Err(status) => return Err(without_output(rpc_error(status))),
            };
        retained_file_decision(response.complete, &response.policy_version).map_err(without_output)
    }

    /// Inspects the first 8 KiB or less and streams the original file when
    /// the server needs the rest. The caller keeps the file until ALLOW.
    pub async fn inspect_file_with_preview(
        &mut self,
        input: impl AsyncRead,
        content_type: &str,
        policy_ref: &str,
        direction: Direction,
    ) -> Result<StreamingDecision, StreamingFailure> {
        let without_output = |error: ClientError| StreamingFailure {
            kind: error.into(),
            released_output_bytes: 0,
        };
        let start =
            retained_file_start(content_type, policy_ref, direction).map_err(without_output)?;
        tokio::pin!(input);
        let mut prefix = Vec::with_capacity(MAX_FILE_PREVIEW_BYTES + 1);
        let mut bounded = input.as_mut().take((MAX_FILE_PREVIEW_BYTES + 1) as u64);
        timeout_at(
            Instant::now() + std::time::Duration::from_secs(30),
            bounded.read_to_end(&mut prefix),
        )
        .await
        .map_err(|_| without_output(ClientError::Timeout))?
        .map_err(|error| StreamingFailure {
            kind: StreamingFailureKind::Input(error),
            released_output_bytes: 0,
        })?;
        let end_of_body = prefix.len() <= MAX_FILE_PREVIEW_BYTES;
        let prefix = Bytes::from(prefix);
        let mut request = Request::new(PreviewFileRequest {
            start: Some(start),
            prefix: prefix.slice(..prefix.len().min(MAX_FILE_PREVIEW_BYTES)),
            end_of_body,
        });
        request.set_timeout(DEADLINE);
        match tokio::time::timeout(DEADLINE, self.grpc.preview_file(request))
            .await
            .map_err(|_| without_output(ClientError::Timeout))?
        {
            Ok(response) => {
                let response = response.into_inner();
                match response.result {
                    Some(preview_file_response::Result::Complete(complete)) => {
                        let decision =
                            retained_file_decision(Some(complete), &response.policy_version)
                                .map_err(without_output)?;
                        if decision == StreamingDecision::Allow && !end_of_body {
                            return Err(without_output(ClientError::Protocol));
                        }
                        return Ok(decision);
                    }
                    Some(preview_file_response::Result::ContinueInspection(_))
                        if !response.policy_version.is_empty() => {}
                    _ => return Err(without_output(ClientError::Protocol)),
                }
            }
            Err(status) if status.code() == Code::Unimplemented => {}
            Err(status) => return Err(without_output(rpc_error(status))),
        }
        self.inspect_file_retaining_original(
            std::io::Cursor::new(prefix).chain(input),
            content_type,
            policy_ref,
            direction,
        )
        .await
        .map(|outcome| outcome.decision)
    }

    async fn inspect_stream_with_type(
        &mut self,
        input: impl AsyncRead,
        output: impl AsyncWrite,
        (content_type, profile): (&str, StreamProfile),
        policy_ref: &str,
        direction: Direction,
        options: StreamingOptions,
    ) -> Result<(ProcessingMode, StreamingOutcome), StreamingFailure> {
        let timeout = if profile != StreamProfile::Text {
            std::time::Duration::from_secs(30)
        } else {
            DEADLINE
        };
        let deadline = Instant::now() + timeout;
        let mut progress = Progress::default();
        let result = timeout_at(deadline, async {
            let (sender, request) = prepare(
                policy_ref,
                direction,
                options,
                content_type,
                timeout,
                profile == StreamProfile::RetainedFile,
            )?;
            let responses = self
                .grpc
                .inspect(request)
                .await
                .map_err(rpc_error)?
                .into_inner();
            transfer(
                sender,
                responses,
                input,
                output,
                options,
                profile,
                &mut progress,
            )
            .await
        })
        .await;
        progress.finish(result)
    }
}

fn retained_file_start(
    content_type: &str,
    policy_ref: &str,
    direction: Direction,
) -> Result<SessionStart, ClientError> {
    validate_offer(
        policy_ref,
        direction,
        StreamingOptions {
            output_window_bytes: MAX_BINARY_CHUNK_BYTES as u64,
            allow_buffered_fallback: false,
        },
        content_type,
    )?;
    if ContentProfile::from_media_type(content_type) != Some(ContentProfile::File) {
        return Err(ClientError::Protocol);
    }
    Ok(SessionStart {
        session_id: Uuid::new_v4().as_bytes().to_vec(),
        mode: ProcessingMode::Buffered as i32,
        direction: direction as i32,
        content_type: content_type.into(),
        content_encoding: "identity".into(),
        policy_ref: policy_ref.into(),
        streaming: None,
    })
}

fn retained_file_decision(
    complete: Option<SessionComplete>,
    policy_version: &str,
) -> Result<StreamingDecision, ClientError> {
    let complete = complete
        .filter(|complete| !policy_version.is_empty() && complete.observed_action.is_none())
        .ok_or(ClientError::Protocol)?;
    match buffered::read_terminal(&complete)? {
        (Decision::Allow, _) => Ok(StreamingDecision::Allow),
        (Decision::Block, _) => Ok(StreamingDecision::Block),
        (Decision::Error, Some(reason)) => Err(ClientError::Inspection(reason)),
        _ => Err(ClientError::Protocol),
    }
}

type RequestStream = Request<ReceiverStream<InspectRequest>>;

#[derive(Clone, Copy, PartialEq)]
enum StreamProfile {
    Text,
    File,
    RetainedFile,
    Multipart,
}

fn prepare(
    policy_ref: &str,
    direction: Direction,
    options: StreamingOptions,
    content_type: &str,
    timeout: std::time::Duration,
    retain_original: bool,
) -> Result<(mpsc::Sender<InspectRequest>, RequestStream), ClientError> {
    validate_offer(policy_ref, direction, options, content_type)?;
    let content_encoding = "identity";
    let (sender, receiver) = mpsc::channel(if retain_original { 4 } else { 1 });
    sender
        .try_send(message(RequestPayload::Start(SessionStart {
            session_id: Uuid::new_v4().as_bytes().to_vec(),
            mode: ProcessingMode::Streaming as i32,
            direction: direction as i32,
            content_type: content_type.into(),
            content_encoding: content_encoding.into(),
            policy_ref: policy_ref.into(),
            streaming: Some(WireStreamingOptions {
                initial_output_credit_bytes: options.output_window_bytes,
                allow_buffered_fallback: options.allow_buffered_fallback,
                retain_original,
            }),
        })))
        .map_err(|_| ClientError::Protocol)?;
    let mut request = Request::new(ReceiverStream::new(receiver));
    request.set_timeout(timeout);
    Ok((sender, request))
}

fn validate_offer(
    policy_ref: &str,
    direction: Direction,
    options: StreamingOptions,
    content_type: &str,
) -> Result<(), ClientError> {
    if policy_ref.is_empty()
        || direction == Direction::Unspecified
        || options.output_window_bytes < 4
    {
        return Err(ClientError::Protocol);
    }
    const LIMITS: ByteLimits = ByteLimits {
        metadata_bytes: 512,
        chunk_bytes: MAX_CHUNK_BYTES as u64,
        input_bytes: MAX_BODY_BYTES as u64,
        output_bytes: MAX_BODY_BYTES as u64,
    };
    let content_encoding = "identity";
    if !LIMITS.allows_metadata([
        16,
        policy_ref.len() as u64,
        content_type.len() as u64,
        content_encoding.len() as u64,
    ]) || options.output_window_bytes
        > if content_type == "text/plain" {
            LIMITS.output_bytes
        } else {
            MAX_BINARY_CHUNK_BYTES as u64
        }
    {
        return Err(ClientError::SizeLimit);
    }

    Ok(())
}

#[derive(Default)]
struct Progress {
    released: u64,
    terminal: bool,
}

impl Progress {
    fn finish<T>(
        self,
        result: Result<Result<T, StreamingFailureKind>, tokio::time::error::Elapsed>,
    ) -> Result<T, StreamingFailure> {
        let kind = match result {
            Ok(Ok(outcome)) => return Ok(outcome),
            Ok(Err(error)) => error,
            Err(_) if self.terminal => ClientError::Indeterminate {
                code: Code::DeadlineExceeded,
            }
            .into(),
            Err(_) => ClientError::Timeout.into(),
        };
        Err(StreamingFailure {
            kind,
            released_output_bytes: self.released,
        })
    }
}

async fn transfer(
    sender: mpsc::Sender<InspectRequest>,
    mut responses: Streaming<InspectResponse>,
    input: impl AsyncRead,
    output: impl AsyncWrite,
    options: StreamingOptions,
    profile: StreamProfile,
    progress: &mut Progress,
) -> Result<(ProcessingMode, StreamingOutcome), StreamingFailureKind> {
    let Some(ResponsePayload::Accepted(accepted)) = responses
        .message()
        .await
        .map_err(rpc_error)?
        .and_then(|message| message.payload)
    else {
        return Err(ClientError::Protocol.into());
    };
    if accepted.mode == ProcessingMode::Buffered as i32 && options.allow_buffered_fallback {
        let result = buffered::transfer(
            sender,
            responses,
            Some(accepted),
            (input, None),
            buffered::TransferProfile {
                content: crate::ContentProfile::PlainText,
                mode: ProcessingMode::Buffered,
                body_limit: MAX_BODY_BYTES,
            },
            &mut progress.terminal,
        )
        .await?;
        progress.terminal = false;
        let (decision, bytes) = match result.outcome {
            Outcome::Allow => (StreamingDecision::Allow, result.original),
            Outcome::Modify(body) => (StreamingDecision::Modify, body),
            Outcome::Block => (StreamingDecision::Block, Vec::new()),
        };
        tokio::pin!(output);
        write_output(output, &bytes, progress).await?;
        return Ok((
            ProcessingMode::Buffered,
            StreamingOutcome {
                decision,
                output_bytes: progress.released,
                audit_id: result.audit_id,
                block: None,
            },
        ));
    }
    let mut session = Session::new(accepted, options.output_window_bytes, profile)?;
    tokio::pin!(input, output);
    let mut buffer = BytesMut::with_capacity(session.input_chunk_bytes);
    let mut pending_input = None;
    let mut sender_closed = false;
    let terminal = loop {
        let ack_pending = progress.released > session.acknowledged_output;
        let can_read_input = !sender_closed
            && !session.end_sent
            && pending_input.is_none()
            && session.input_credit_available();
        let read_len = session.read_capacity();
        tokio::select! {
            biased;
            response = responses.message() => match response.map_err(rpc_error)?.and_then(|message| message.payload) {
                Some(ResponsePayload::Output(chunk)) => {
                    session.validate_output(&chunk, progress.released)?;
                    write_output(output.as_mut(), &chunk.data, progress).await?;
                    session.next_output_sequence += 1;
                }
                Some(ResponsePayload::InputCredit(credit)) => session.input_credit(credit)?,
                Some(ResponsePayload::Complete(complete)) => break session.terminal(complete, progress.released)?,
                _ => return Err(ClientError::Protocol.into()),
            },
            permit = sender.reserve(), if !sender_closed && (ack_pending || pending_input.is_some()) => {
                match permit {
                    Ok(permit) => {
                        let payload = if ack_pending {
                            session.acknowledged_output = progress.released;
                            RequestPayload::OutputAck(OutputAck { output_bytes: progress.released })
                        } else {
                            let pending = pending_input.take().expect("ready input or acknowledgement");
                            session.record_input(&pending);
                            pending
                        };
                        permit.send(message(payload));
                    }
                    Err(_) => sender_closed = true,
                }
            },
            read = read_chunk(input.as_mut(), &mut buffer, read_len, profile == StreamProfile::RetainedFile), if can_read_input => {
                read.map_err(StreamingFailureKind::Input)?;
                pending_input = Some(session.input_message(buffer.split().freeze())?);
            }
        }
    };

    progress.terminal = true;
    drop(sender);
    match responses.message().await {
        Ok(None) => match terminal {
            Terminal::Outcome(outcome) => Ok((ProcessingMode::Streaming, outcome)),
            Terminal::InspectionError(reason) => Err(ClientError::Inspection(reason).into()),
        },
        Ok(Some(_)) => Err(ClientError::Protocol.into()),
        Err(error) => Err(ClientError::Indeterminate { code: error.code() }.into()),
    }
}

async fn read_chunk(
    mut input: Pin<&mut impl AsyncRead>,
    buffer: &mut BytesMut,
    limit: usize,
    coalesce: bool,
) -> io::Result<()> {
    buffer.reserve(limit);
    // Fill the frame with bytes that are already available. Once we have
    // bytes, return Ready even if the next read is Pending so select cannot
    // cancel a partially consumed read.
    poll_fn(|cx| {
        loop {
            let remaining = limit - buffer.len();
            let mut bounded = (&mut *buffer).limit(remaining);
            match poll_read_buf(input.as_mut(), cx, &mut bounded) {
                Poll::Ready(Ok(added)) => {
                    if !coalesce || added == 0 || buffer.len() == limit {
                        return Poll::Ready(Ok(()));
                    }
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending if !buffer.is_empty() => return Poll::Ready(Ok(())),
                Poll::Pending => return Poll::Pending,
            }
        }
    })
    .await
}

async fn write_output(
    mut output: std::pin::Pin<&mut impl AsyncWrite>,
    mut bytes: &[u8],
    progress: &mut Progress,
) -> Result<(), StreamingFailureKind> {
    while !bytes.is_empty() {
        let written = output
            .write(bytes)
            .await
            .map_err(StreamingFailureKind::Output)?;
        if written == 0 || written > bytes.len() {
            return Err(StreamingFailureKind::Output(io::Error::new(
                io::ErrorKind::WriteZero,
                "output did not accept the chunk",
            )));
        }
        progress.released += written as u64;
        bytes = &bytes[written..];
    }
    Ok(())
}

enum Terminal {
    Outcome(StreamingOutcome),
    InspectionError(ErrorReason),
}

struct Session {
    chunk_bytes: usize,
    input_chunk_bytes: usize,
    input_window_bytes: u64,
    input_window_chunks: u64,
    original_on_allow: bool,
    max_input: u64,
    max_output: u64,
    output_window: u64,
    sent_bytes: u64,
    sent_chunks: u64,
    consumed_bytes: u64,
    consumed_chunks: u64,
    acknowledged_output: u64,
    next_output_sequence: u64,
    end_sent: bool,
    profile: StreamProfile,
}

impl Session {
    fn new(
        accepted: SessionAccepted,
        offered_output_window: u64,
        profile: StreamProfile,
    ) -> Result<Self, ClientError> {
        let limits = accepted.limits.ok_or(ClientError::Protocol)?;
        let streaming = accepted.streaming.ok_or(ClientError::Protocol)?;
        if accepted.mode != ProcessingMode::Streaming as i32
            || accepted.policy_version.is_empty()
            || limits.max_chunk_bytes == 0
            || limits.idle_timeout_ms == 0
            || limits.session_timeout_ms == 0
            || streaming.initial_input_credit_chunks == 0
            || streaming.initial_input_credit_bytes == 0
            || (streaming.original_on_allow && profile != StreamProfile::RetainedFile)
            || !(4..=offered_output_window).contains(&streaming.initial_output_credit_bytes)
        {
            return Err(ClientError::Protocol);
        }
        let chunk_cap = match profile {
            StreamProfile::Text => MAX_CHUNK_BYTES,
            StreamProfile::RetainedFile if streaming.original_on_allow => {
                MAX_RETAINED_FILE_CHUNK_BYTES
            }
            _ => MAX_BINARY_CHUNK_BYTES,
        };
        let chunk_bytes = chunk_cap.min(limits.max_chunk_bytes as usize);
        let cap = if profile == StreamProfile::Text {
            MAX_BODY_BYTES
        } else {
            MAX_BINARY_STREAM_BYTES
        } as u64;
        Ok(Self {
            chunk_bytes,
            input_chunk_bytes: (chunk_bytes as u64).min(streaming.initial_input_credit_bytes)
                as usize,
            input_window_bytes: streaming
                .initial_input_credit_bytes
                .min(4 * chunk_bytes as u64),
            input_window_chunks: if streaming.original_on_allow {
                u64::from(streaming.initial_input_credit_chunks.min(4))
            } else {
                1
            },
            original_on_allow: streaming.original_on_allow,
            max_input: limits.max_input_bytes.min(cap),
            max_output: limits.max_output_bytes.min(cap),
            output_window: streaming.initial_output_credit_bytes,
            sent_bytes: 0,
            sent_chunks: 0,
            consumed_bytes: 0,
            consumed_chunks: 0,
            acknowledged_output: 0,
            next_output_sequence: 0,
            end_sent: false,
            profile,
        })
    }

    fn input_credit_available(&self) -> bool {
        if !self.original_on_allow {
            return self.sent_bytes == self.consumed_bytes
                && self.sent_chunks == self.consumed_chunks;
        }
        self.sent_bytes - self.consumed_bytes < self.input_window_bytes
            && self.sent_chunks - self.consumed_chunks < self.input_window_chunks
    }

    fn read_capacity(&self) -> usize {
        self.input_chunk_bytes
            .min((self.input_window_bytes - (self.sent_bytes - self.consumed_bytes)) as usize)
            .min((self.max_input - self.sent_bytes + 1) as usize)
    }

    fn input_message(&self, data: Bytes) -> Result<RequestPayload, ClientError> {
        if data.is_empty() {
            return Ok(RequestPayload::End(ContentEnd {}));
        }
        if data.len() as u64 > self.max_input - self.sent_bytes {
            return Err(ClientError::SizeLimit);
        }
        Ok(RequestPayload::Chunk(ContentChunk {
            sequence: self.sent_chunks,
            offset: self.sent_bytes,
            data,
        }))
    }

    fn record_input(&mut self, payload: &RequestPayload) {
        match payload {
            RequestPayload::Chunk(chunk) => {
                self.sent_chunks += 1;
                self.sent_bytes += chunk.data.len() as u64;
            }
            RequestPayload::End(_) => self.end_sent = true,
            _ => unreachable!("staged input is a chunk or end"),
        }
    }

    fn input_credit(&mut self, credit: InputCredit) -> Result<(), ClientError> {
        if !(self.consumed_bytes..=self.sent_bytes).contains(&credit.consumed_bytes)
            || !(self.consumed_chunks..=self.sent_chunks).contains(&credit.consumed_chunks)
        {
            return Err(ClientError::Protocol);
        }
        self.consumed_bytes = credit.consumed_bytes;
        self.consumed_chunks = credit.consumed_chunks;
        Ok(())
    }

    fn validate_output(&self, chunk: &OutputChunk, released: u64) -> Result<(), ClientError> {
        let total = released + chunk.data.len() as u64;
        if self.original_on_allow
            || (self.sent_chunks == 0 && !self.end_sent)
            || chunk.sequence != self.next_output_sequence
            || chunk.data.is_empty()
            || chunk.data.len() > self.chunk_bytes
            || total > self.max_output
            || total - self.acknowledged_output > self.output_window
            || (self.profile == StreamProfile::Text && std::str::from_utf8(&chunk.data).is_err())
        {
            return Err(ClientError::Protocol);
        }
        Ok(())
    }

    fn terminal(&self, terminal: SessionComplete, released: u64) -> Result<Terminal, ClientError> {
        if terminal.observed_action.is_some() {
            return Err(ClientError::Protocol);
        }
        let audit_id = terminal
            .audit_id
            .try_into()
            .map_err(|_| ClientError::Protocol)?;
        let action = Action::try_from(terminal.action).map_err(|_| ClientError::Protocol)?;
        let reason =
            ErrorReason::try_from(terminal.error_reason).map_err(|_| ClientError::Protocol)?;
        let decision = match (
            action,
            reason,
            terminal.output_bytes,
            terminal.streaming_block,
        ) {
            (Action::Allow | Action::Modify, ErrorReason::Unspecified, Some(bytes), None)
                if self.end_sent
                    && bytes == released
                    && (action != Action::Modify
                        || matches!(
                            self.profile,
                            StreamProfile::Text | StreamProfile::Multipart
                        ))
                    && (action != Action::Allow
                        || self.original_on_allow
                        || bytes == self.sent_bytes) =>
            {
                if action == Action::Allow {
                    StreamingDecision::Allow
                } else {
                    StreamingDecision::Modify
                }
            }
            (Action::Block, ErrorReason::Unspecified, None, Some(block))
                if block.sent_output_bytes == released
                    && block.partial_output_possible == (released > 0) =>
            {
                StreamingDecision::Block
            }
            (Action::Error, reason, None, None) if reason != ErrorReason::Unspecified => {
                return Ok(Terminal::InspectionError(reason));
            }
            _ => return Err(ClientError::Protocol),
        };
        Ok(Terminal::Outcome(StreamingOutcome {
            decision,
            output_bytes: released,
            audit_id,
            block: terminal.streaming_block,
        }))
    }
}

#[cfg(test)]
mod tests;
