use ocip_core::resources::ByteLimits;
use ocip_core::session::{BufferedSession, Decision, Event, FinalStatus, Side, State};
use ocip_proto::v1alpha1::{
    Action, ContentChunk, ContentEnd, ErrorReason, InspectRequest, InspectResponse,
    SessionAccepted, SessionComplete, inspect_request::Payload as RequestPayload,
    inspect_response::Payload as ResponsePayload,
};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::mpsc;
use tonic::Streaming;

use crate::{
    ClientError, ContentProfile, MAX_BINARY_CHUNK_BYTES, MAX_CHUNK_BYTES, ObservationDecision,
    Outcome, ProcessingMode, StreamingFailureKind, message, rpc_error,
};

pub(super) struct BufferedResult {
    pub(super) outcome: Outcome,
    pub(super) original: Vec<u8>,
    pub(super) audit_id: [u8; 16],
    pub(super) observation: Option<ObservationDecision>,
}

pub(super) struct TransferProfile {
    pub content: ContentProfile,
    pub mode: ProcessingMode,
    pub body_limit: usize,
}

pub(super) async fn transfer(
    sender: mpsc::Sender<InspectRequest>,
    mut responses: Streaming<InspectResponse>,
    accepted: Option<SessionAccepted>,
    input: (impl AsyncRead, Option<&[u8]>),
    profile: TransferProfile,
    terminal_received: &mut bool,
) -> Result<BufferedResult, StreamingFailureKind> {
    let (reader, known_body) = input;
    let TransferProfile {
        content,
        mode,
        body_limit,
    } = profile;
    tokio::pin!(reader);
    let accepted = match accepted {
        Some(accepted) => accepted,
        None => match responses
            .message()
            .await
            .map_err(rpc_error)?
            .and_then(|response| response.payload)
        {
            Some(ResponsePayload::Accepted(accepted)) => accepted,
            _ => return Err(ClientError::Protocol.into()),
        },
    };
    let limits = accepted.limits.ok_or(ClientError::Protocol)?;
    if accepted.mode != mode as i32
        || accepted.policy_version.is_empty()
        || accepted.streaming.is_some()
        || limits.max_chunk_bytes == 0
        || limits.idle_timeout_ms == 0
        || limits.session_timeout_ms == 0
        || (mode == ProcessingMode::Observe && limits.max_output_bytes != 0)
    {
        return Err(ClientError::Protocol.into());
    }
    let chunk_cap = if mode == ProcessingMode::Buffered && content == ContentProfile::File {
        MAX_BINARY_CHUNK_BYTES
    } else {
        MAX_CHUNK_BYTES
    };
    let limits = ByteLimits {
        metadata_bytes: 512,
        chunk_bytes: (chunk_cap as u64).min(limits.max_chunk_bytes.into()),
        input_bytes: (body_limit as u64).min(limits.max_input_bytes),
        output_bytes: (body_limit as u64).min(limits.max_output_bytes),
    };
    if known_body.is_some_and(|body| body.len() as u64 > limits.input_bytes) {
        return Err(ClientError::SizeLimit.into());
    }

    let mut session = BufferedSession::with_limits(Side::Client, limits);
    apply(&mut session, Event::Start)?;
    apply(&mut session, Event::Accepted)?;
    let mut sender = Some(sender);
    let mut original = Vec::new();
    let mut output = Vec::new();
    let mut offset = 0_u64;
    let mut sequence = 0_u64;
    let mut buffer = vec![0_u8; limits.chunk_bytes as usize];
    let mut pending_input = None;
    let mut terminal = None;

    loop {
        let can_send = sender.is_some() && session.state() == State::Active;
        let read_capacity = limits.chunk_bytes.min(limits.input_bytes - offset + 1) as usize;
        tokio::select! {
            biased;
            incoming = responses.message() => match incoming {
                Ok(Some(response)) => match response.payload {
                    Some(ResponsePayload::Output(chunk)) => {
                        apply(&mut session, Event::OutputChunk {
                            sequence: chunk.sequence,
                            len: chunk.data.len() as u64,
                        })?;
                        output.extend_from_slice(&chunk.data);
                    }
                    Some(ResponsePayload::Complete(complete)) => {
                        let (decision, reason) = read_terminal(&complete)?;
                        let observed = match (mode, decision, complete.observed_action) {
                            (ProcessingMode::Observe, Decision::Allow, Some(action)) => {
                                Some(ObservationDecision::from_wire(action).ok_or(ClientError::Protocol)?)
                            }
                            (ProcessingMode::Observe, Decision::Error, None)
                            | (ProcessingMode::Buffered, _, None) => None,
                            _ => return Err(ClientError::Protocol.into()),
                        };
                        apply(&mut session, Event::Complete(decision))?;
                        if matches!(decision, Decision::Modify { .. })
                            && !content.validates_replacement(known_body.unwrap_or(&original), &output) {
                            return Err(ClientError::Protocol.into());
                        }
                        let audit_id = complete.audit_id.try_into().map_err(|_| ClientError::Protocol)?;
                        terminal = Some((reason, audit_id, observed));
                        *terminal_received = true;
                        drop(sender.take());
                    }
                    _ => return Err(ClientError::Protocol.into()),
                },
                Ok(None) => {
                    apply(&mut session, Event::FinalStatus(FinalStatus::Ok))?;
                    let (reason, audit_id, observation) = terminal.ok_or(ClientError::Protocol)?;
                    let outcome = match session.state() {
                        State::Completed(Decision::Allow)
                            if content.validates(known_body.unwrap_or(&original)) => Outcome::Allow,
                        State::Completed(Decision::Block) => Outcome::Block,
                        State::Completed(Decision::Modify { .. }) => Outcome::Modify(output),
                        State::Completed(Decision::Error) => {
                            return Err(ClientError::Inspection(reason.ok_or(ClientError::Protocol)?).into());
                        }
                        _ => return Err(ClientError::Protocol.into()),
                    };
                    return Ok(BufferedResult { outcome, original, audit_id, observation });
                }
                Err(status) => {
                    return Err(if *terminal_received {
                        ClientError::Indeterminate { code: status.code() }
                    } else {
                        rpc_error(status)
                    }.into());
                }
            },
            permit = async { sender.as_ref().expect("enabled sender").clone().reserve_owned().await },
                if can_send && pending_input.is_some() => {
                let Ok(permit) = permit else {
                    drop(sender.take());
                    continue;
                };
                let length = pending_input.take().expect("staged input");
                if length == 0 {
                    apply(&mut session, Event::ContentEnd)?;
                    drop(permit.send(message(RequestPayload::End(ContentEnd {}))));
                    apply(&mut session, Event::HalfClose)?;
                    drop(sender.take());
                } else {
                    apply(&mut session, Event::ContentChunk { sequence, offset, len: length as u64 })?;
                    let data = &buffer[..length];
                    if known_body.is_none() {
                        original.extend_from_slice(data);
                    }
                    drop(permit.send(message(RequestPayload::Chunk(ContentChunk {
                        sequence,
                        offset,
                        data: bytes::Bytes::copy_from_slice(data),
                    }))));
                    offset += length as u64;
                    sequence += 1;
                }
            },
            read = reader.read(&mut buffer[..read_capacity]), if can_send && pending_input.is_none() => {
                let length = read.map_err(StreamingFailureKind::Input)?;
                if length as u64 > limits.input_bytes - offset {
                    return Err(ClientError::SizeLimit.into());
                }
                pending_input = Some(length);
            }
        }
    }
}

fn apply(session: &mut BufferedSession, event: Event) -> Result<(), ClientError> {
    session.apply(event).map_err(|_| ClientError::Protocol)?;
    Ok(())
}

pub(super) fn read_terminal(
    complete: &SessionComplete,
) -> Result<(Decision, Option<ErrorReason>), ClientError> {
    if complete.audit_id.len() != 16 || complete.streaming_block.is_some() {
        return Err(ClientError::Protocol);
    }
    let action = Action::try_from(complete.action).map_err(|_| ClientError::Protocol)?;
    let reason = ErrorReason::try_from(complete.error_reason).map_err(|_| ClientError::Protocol)?;
    let decision = match (action, complete.output_bytes, reason) {
        (Action::Allow, None, ErrorReason::Unspecified) => Decision::Allow,
        (Action::Block, None, ErrorReason::Unspecified) => Decision::Block,
        (Action::Modify, Some(output_bytes), ErrorReason::Unspecified) => {
            Decision::Modify { output_bytes }
        }
        (Action::Error, None, reason) if reason != ErrorReason::Unspecified => {
            return Ok((Decision::Error, Some(reason)));
        }
        _ => return Err(ClientError::Protocol),
    };
    Ok((decision, None))
}
