use std::io;

use ocip_core::resources::ByteLimits;
use ocip_proto::v1alpha1::{
    Action, ContentChunk, ContentEnd, InputCredit, InspectRequest, InspectResponse, OutputAck,
    OutputChunk, ProcessingMode, SessionAccepted, SessionComplete, SessionStart,
    StreamingOptions as WireStreamingOptions, inspect_request::Payload as RequestPayload,
    inspect_response::Payload as ResponsePayload,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::time::{Instant, timeout_at};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request, Streaming};
use uuid::Uuid;

use crate::{
    Client, ClientError, ContentProfile, DEADLINE, Direction, ErrorReason, MAX_BODY_BYTES,
    MAX_CHUNK_BYTES, MAX_MULTIPART_STREAM_BYTES, Outcome, StreamingBlock, buffered, message,
    rpc_error,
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
        self.inspect_stream_with_type(input, output, "text/plain", policy_ref, direction, options)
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
        self.inspect_stream_with_type(
            input,
            output,
            content_type,
            policy_ref,
            direction,
            StreamingOptions {
                output_window_bytes: MAX_CHUNK_BYTES as u64,
                allow_buffered_fallback: false,
            },
        )
        .await
        .map(|(_, outcome)| outcome)
    }

    async fn inspect_stream_with_type(
        &mut self,
        input: impl AsyncRead,
        output: impl AsyncWrite,
        content_type: &str,
        policy_ref: &str,
        direction: Direction,
        options: StreamingOptions,
    ) -> Result<(ProcessingMode, StreamingOutcome), StreamingFailure> {
        let multipart = content_type != "text/plain";
        let timeout = if multipart {
            std::time::Duration::from_secs(30)
        } else {
            DEADLINE
        };
        let deadline = Instant::now() + timeout;
        let mut progress = Progress::default();
        let result = timeout_at(deadline, async {
            let (sender, request) = prepare(policy_ref, direction, options, content_type, timeout)?;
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
                multipart,
                &mut progress,
            )
            .await
        })
        .await;
        progress.finish(result)
    }
}

type RequestStream = Request<ReceiverStream<InspectRequest>>;

fn prepare(
    policy_ref: &str,
    direction: Direction,
    options: StreamingOptions,
    content_type: &str,
    timeout: std::time::Duration,
) -> Result<(mpsc::Sender<InspectRequest>, RequestStream), ClientError> {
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
    ]) || options.output_window_bytes > LIMITS.output_bytes
    {
        return Err(ClientError::SizeLimit);
    }

    let (sender, receiver) = mpsc::channel(1);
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
            }),
        })))
        .map_err(|_| ClientError::Protocol)?;
    let mut request = Request::new(ReceiverStream::new(receiver));
    request.set_timeout(timeout);
    Ok((sender, request))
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
    multipart: bool,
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
    let mut session = Session::new(accepted, options.output_window_bytes, multipart)?;
    tokio::pin!(input, output);
    let mut buffer = [0_u8; MAX_CHUNK_BYTES];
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
            read = input.read(&mut buffer[..read_len]), if can_read_input => {
                let length = read.map_err(StreamingFailureKind::Input)?;
                pending_input = Some(session.input_message(&buffer[..length])?);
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
    multipart: bool,
}

impl Session {
    fn new(
        accepted: SessionAccepted,
        offered_output_window: u64,
        multipart: bool,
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
            || !(4..=offered_output_window).contains(&streaming.initial_output_credit_bytes)
        {
            return Err(ClientError::Protocol);
        }
        let chunk_bytes = MAX_CHUNK_BYTES.min(limits.max_chunk_bytes as usize);
        let cap = if multipart {
            MAX_MULTIPART_STREAM_BYTES
        } else {
            MAX_BODY_BYTES
        } as u64;
        Ok(Self {
            chunk_bytes,
            input_chunk_bytes: (chunk_bytes as u64).min(streaming.initial_input_credit_bytes)
                as usize,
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
            multipart,
        })
    }

    fn input_credit_available(&self) -> bool {
        self.sent_bytes == self.consumed_bytes && self.sent_chunks == self.consumed_chunks
    }

    fn read_capacity(&self) -> usize {
        self.input_chunk_bytes
            .min((self.max_input - self.sent_bytes + 1) as usize)
    }

    fn input_message(&self, data: &[u8]) -> Result<RequestPayload, ClientError> {
        if data.is_empty() {
            return Ok(RequestPayload::End(ContentEnd {}));
        }
        if data.len() as u64 > self.max_input - self.sent_bytes {
            return Err(ClientError::SizeLimit);
        }
        Ok(RequestPayload::Chunk(ContentChunk {
            sequence: self.sent_chunks,
            offset: self.sent_bytes,
            data: data.to_vec(),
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
        if (self.sent_chunks == 0 && !self.end_sent)
            || chunk.sequence != self.next_output_sequence
            || chunk.data.is_empty()
            || chunk.data.len() > self.chunk_bytes
            || total > self.max_output
            || total - self.acknowledged_output > self.output_window
            || (!self.multipart && std::str::from_utf8(&chunk.data).is_err())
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
                    && (action != Action::Allow || bytes == self.sent_bytes) =>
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
