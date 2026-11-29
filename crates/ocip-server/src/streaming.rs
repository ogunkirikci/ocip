use std::time::Instant;

use ocip_core::inspection::{ContentProfile, InspectionError, MultipartStream, Policy};
use ocip_core::resources::{AdmissionError, ByteLimits, SessionClock, SessionPermit, WorkerStop};
use ocip_core::session::Decision;
use ocip_core::streaming::{LiteralStream, OutputCredit, StreamingError};
use ocip_proto::v1alpha1::{
    Action, ContentChunk, ErrorReason, InputCredit, InspectRequest, InspectResponse, OutputChunk,
    ProcessingMode, StreamingBlock, StreamingLimits, StreamingOptions, inspect_request,
    inspect_response,
};
use tokio_stream::Stream;
use tonic::{Code, Status, Streaming};

use crate::{
    DEMO_PATTERN, LIMITS, admission_status, cancelled, clamd, complete, deadline_status,
    protocol_error, read_message, response, size_limit, status, terminal,
};

const MAX_OUTPUT_CREDIT: u64 = LIMITS.chunk_bytes;

pub(super) struct Profile {
    pub(super) limits: StreamingLimits,
    transform: Transform,
    body_limits: ByteLimits,
    credit: OutputCredit,
}

enum Transform {
    Text(LiteralStream<'static>),
    Multipart(MultipartStream<'static>),
}

pub(super) fn negotiate(
    mode: ProcessingMode,
    options: Option<StreamingOptions>,
    policy: Policy<'static>,
    allow_partial_block: bool,
    content: &ContentProfile,
    body_limits: ByteLimits,
) -> Result<Option<Profile>, Status> {
    let unsupported = || status(Code::FailedPrecondition, "UNSUPPORTED_PROFILE");
    if mode == ProcessingMode::Buffered {
        return if options.is_none() {
            Ok(None)
        } else {
            Err(protocol_error())
        };
    }
    let options = options.ok_or_else(unsupported)?;
    let window = options.initial_output_credit_bytes.min(MAX_OUTPUT_CREDIT);
    let credit = OutputCredit::new(window).map_err(|_| protocol_error())?;
    if let ContentProfile::Multipart(boundary) = content {
        let transform = MultipartStream::new(boundary.clone(), policy, DEMO_PATTERN, body_limits);
        return Ok(Some(Profile {
            limits: StreamingLimits {
                max_lookahead_bytes: transform.lookahead_bytes(),
                initial_output_credit_bytes: window,
                initial_input_credit_bytes: body_limits.chunk_bytes,
                initial_input_credit_chunks: 1,
            },
            transform: Transform::Multipart(transform),
            body_limits,
            credit,
        }));
    }
    let transform = match policy {
        Policy::Allow => LiteralStream::new(DEMO_PATTERN, DEMO_PATTERN, LIMITS),
        Policy::Mask { replacement } => LiteralStream::new(DEMO_PATTERN, replacement, LIMITS),
        Policy::BlockOnMatch if allow_partial_block => {
            LiteralStream::block_on_match(DEMO_PATTERN, LIMITS)
        }
        _ if options.allow_buffered_fallback => return Ok(None),
        _ => return Err(unsupported()),
    }
    .map_err(|_| Status::internal("invalid streaming policy"))?;
    let limits = StreamingLimits {
        max_lookahead_bytes: transform.lookahead_bytes() as u32,
        initial_output_credit_bytes: window,
        initial_input_credit_bytes: LIMITS.chunk_bytes,
        initial_input_credit_chunks: 1,
    };
    Ok(Some(Profile {
        limits,
        transform: Transform::Text(transform),
        body_limits,
        credit,
    }))
}

pub(super) fn run(
    profile: Profile,
    mut inbound: Streaming<InspectRequest>,
    mut clock: SessionClock,
    permit: SessionPermit,
    mut scanner: Option<clamd::Scan>,
) -> impl Stream<Item = Result<InspectResponse, Status>> + Send {
    async_stream::try_stream! {
        let Profile { mut transform, body_limits, credit, .. } = profile;
        let text_output = matches!(transform, Transform::Text(_));
        let mut state = StreamState {
            input_bytes: 0,
            input_chunks: 0,
            input_finished: false,
            output_chunks: 0,
            body_limits,
            credit,
        };

        loop {
            let chunk = if state.input_finished {
                None
            } else {
                loop {
                    if let Some(chunk) = state.read(&mut inbound, &mut clock, true).await? {
                        break Some(chunk);
                    }
                    if state.input_finished {
                        break None;
                    }
                }
            };

            if let (Some(scan), Some(chunk)) = (&mut scanner, &chunk) {
                clock.enter_processing(Instant::now()).map_err(deadline_status)?;
                if let Err(reason) = scan.push(&chunk.data).await {
                    yield complete(Action::Error, reason, None);
                    return;
                }
                clock.progress(Instant::now()).map_err(deadline_status)?;
            }
            // This reference transform does bounded work on one 1 KiB chunk.
            // The worker slot is released before waiting on transport credit.
            let started = Instant::now();
            let worker = match permit.try_start_worker(started) {
                Ok(worker) => worker,
                Err(AdmissionError::WorkersBusy) => {
                    yield complete(Action::Error, ErrorReason::EngineUnavailable, None);
                    return;
                }
                Err(error) => Err(admission_status(error))?,
            };
            let check = || worker.check(Instant::now());
            let transformed = match (&mut transform, chunk.as_ref()) {
                (Transform::Text(transform), Some(chunk)) => transform.push(&chunk.data, check).map(|output| (output.into_bytes(), None)),
                (Transform::Text(transform), None) => transform.finish(check).map(|completion| (completion.output.into_bytes(), Some((completion.decision, completion.output_bytes)))),
                (Transform::Multipart(transform), Some(chunk)) => transform.push(&chunk.data, &mut { check }).map(|output| (output, None)).map_err(StreamingError::Inspection),
                (Transform::Multipart(transform), None) => transform.finish(&mut { check }).map(|(output, decision, bytes)| (output, Some((decision, bytes)))).map_err(StreamingError::Inspection),
            };
            drop(worker);
            clock.check(Instant::now()).map_err(deadline_status)?;
            let (output, completion) = match transformed {
                Ok(value) => value,
                Err(StreamingError::Blocked) => {
                    yield blocked(state.credit.sent_bytes());
                    return;
                }
                Err(StreamingError::Inspection(InspectionError::SizeLimit)) => Err(size_limit())?,
                Err(StreamingError::Inspection(InspectionError::Worker(WorkerStop::Cancelled))) => Err(cancelled())?,
                Err(error) => {
                    let reason = match error {
                        StreamingError::Inspection(InspectionError::InvalidContent) => ErrorReason::InvalidContent,
                        StreamingError::Inspection(InspectionError::Worker(WorkerStop::Timeout)) => ErrorReason::EngineTimeout,
                        _ => ErrorReason::InternalProcessing,
                    };
                    yield complete(Action::Error, reason, None);
                    return;
                }
            };
            let mut remaining = output.as_slice();
            while !remaining.is_empty() {
                let max_length = remaining.len().min(state.credit.available_bytes() as usize);
                let length = if text_output {
                    std::str::from_utf8(remaining).expect("text transform emitted UTF-8").floor_char_boundary(max_length)
                } else {
                    max_length
                };
                if length == 0 {
                    state.read(&mut inbound, &mut clock, false).await?;
                    continue;
                }
                let (data, rest) = remaining.split_at(length);
                remaining = rest;
                clock.progress(Instant::now()).map_err(deadline_status)?;
                state.credit.record_output(length as u64)
                    .map_err(|_| Status::internal("output credit accounting failed"))?;
                let sequence = state.output_chunks;
                state.output_chunks += 1;
                yield response(inspect_response::Payload::Output(OutputChunk {
                    sequence,
                    data: data.to_vec(),
                }));
            }

            if let Some((decision, output_bytes)) = completion {
                let detected = if let Some(scan) = scanner.take() {
                    clock.enter_processing(Instant::now()).map_err(deadline_status)?;
                    match scan.finish().await {
                        Ok(detected) => detected,
                        Err(reason) => {
                            yield complete(Action::Error, reason, None);
                            return;
                        }
                    }
                } else {
                    false
                };
                if detected || decision == Decision::Block {
                    yield blocked(state.credit.sent_bytes());
                    return;
                }
                let action = if decision == Decision::Allow { Action::Allow } else { Action::Modify };
                yield complete(action, ErrorReason::Unspecified, Some(output_bytes));
                return;
            }
            if !state.input_finished {
                yield response(inspect_response::Payload::InputCredit(InputCredit {
                    consumed_bytes: state.input_bytes,
                    consumed_chunks: state.input_chunks,
                }));
            }
        }
    }
}

fn blocked(sent_output_bytes: u64) -> InspectResponse {
    let mut blocked = terminal(Action::Block, ErrorReason::Unspecified, None);
    blocked.streaming_block = Some(StreamingBlock {
        sent_output_bytes,
        partial_output_possible: sent_output_bytes != 0,
    });
    response(inspect_response::Payload::Complete(blocked))
}

struct StreamState {
    input_bytes: u64,
    input_chunks: u64,
    input_finished: bool,
    output_chunks: u64,
    body_limits: ByteLimits,
    credit: OutputCredit,
}

impl StreamState {
    async fn read(
        &mut self,
        inbound: &mut Streaming<InspectRequest>,
        clock: &mut SessionClock,
        input_credit_available: bool,
    ) -> Result<Option<ContentChunk>, Status> {
        let message = read_message(inbound, clock)
            .await?
            .ok_or_else(protocol_error)?;
        let chunk = match message.payload {
            Some(inspect_request::Payload::Chunk(chunk))
                if input_credit_available && !self.input_finished =>
            {
                if chunk.sequence != self.input_chunks
                    || chunk.offset != self.input_bytes
                    || chunk.data.is_empty()
                {
                    return Err(protocol_error());
                }
                let bytes = chunk.data.len() as u64;
                self.input_bytes = self
                    .input_bytes
                    .checked_add(bytes)
                    .filter(|total| {
                        bytes <= self.body_limits.chunk_bytes
                            && *total <= self.body_limits.input_bytes
                    })
                    .ok_or_else(size_limit)?;
                self.input_chunks += 1;
                Some(chunk)
            }
            Some(inspect_request::Payload::End(_)) if !self.input_finished => {
                self.input_finished = true;
                None
            }
            Some(inspect_request::Payload::OutputAck(ack)) => {
                let before = self.credit.available_bytes();
                self.credit
                    .acknowledge(ack.output_bytes)
                    .map_err(|_| protocol_error())?;
                if before == self.credit.available_bytes() {
                    return Ok(None);
                }
                None
            }
            Some(inspect_request::Payload::Abort(_)) => return Err(cancelled()),
            _ => return Err(protocol_error()),
        };
        clock.progress(Instant::now()).map_err(deadline_status)?;
        Ok(chunk)
    }
}
