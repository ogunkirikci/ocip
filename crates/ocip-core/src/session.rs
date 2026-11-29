//! Buffered session ordering and byte accounting for the client and server.

use crate::resources::ByteLimits;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Side {
    Client,
    Server,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Decision {
    Allow,
    Block,
    Modify { output_bytes: u64 },
    Error,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum State {
    WaitingForStart,
    Opening,
    Active,
    InputEnded,
    Output,
    AwaitingStatus(Decision),
    Completed(Decision),
    Aborted,
    Failed,
}

impl State {
    fn is_terminal(self) -> bool {
        matches!(self, Self::Completed(_) | Self::Aborted | Self::Failed)
    }
}

/// A validated transport observation, independent of a specific RPC library.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FinalStatus {
    Ok,
    Cancelled,
    Failed,
}

/// Chunk lengths are the actual payload lengths supplied by the caller.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Event {
    Start,
    Accepted,
    ContentChunk {
        sequence: u64,
        offset: u64,
        len: u64,
    },
    ContentEnd,
    /// The client send direction closed without cancelling the RPC.
    HalfClose,
    OutputChunk {
        sequence: u64,
        len: u64,
    },
    Complete(Decision),
    /// The client sent, or the server received, a SessionAbort message.
    Abort,
    /// Local or transport cancellation has won the terminal race.
    Cancel,
    /// A local error or server-side rejection terminates the session.
    Fail,
    /// The client observed the final RPC status.
    FinalStatus(FinalStatus),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventOutcome {
    Applied,
    /// Late event after a local terminal outcome. The caller must discard its payload.
    Ignored,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionError {
    InvalidTransition,
    EmptyChunk,
    InvalidSequence,
    InvalidOffset,
    CounterOverflow,
    SizeLimit,
    InvalidOutputLength,
    MissingTerminal,
}

#[derive(Debug, Default)]
struct Chunks {
    next_sequence: u64,
    bytes: u64,
}

impl Chunks {
    fn record(
        &mut self,
        sequence: u64,
        len: u64,
        chunk_limit: u64,
        total_limit: u64,
    ) -> Result<(), SessionError> {
        if len == 0 {
            return Err(SessionError::EmptyChunk);
        }
        if sequence != self.next_sequence {
            return Err(SessionError::InvalidSequence);
        }
        let next_sequence = self
            .next_sequence
            .checked_add(1)
            .ok_or(SessionError::CounterOverflow)?;
        let bytes = self
            .bytes
            .checked_add(len)
            .ok_or(SessionError::CounterOverflow)?;
        if len > chunk_limit || bytes > total_limit {
            return Err(SessionError::SizeLimit);
        }
        self.next_sequence = next_sequence;
        self.bytes = bytes;
        Ok(())
    }
}

/// A single-owner state machine. Callers handle metadata, policy and payload validation.
#[derive(Debug)]
pub struct BufferedSession {
    side: Side,
    state: State,
    send_closed: bool,
    abort_requested: bool,
    limits: ByteLimits,
    input: Chunks,
    output: Chunks,
}

impl BufferedSession {
    /// For protocol-only checks. Use `with_limits` for session processing.
    pub fn new(side: Side) -> Self {
        Self::with_limits(side, ByteLimits::UNBOUNDED)
    }

    pub fn with_limits(side: Side, limits: ByteLimits) -> Self {
        Self {
            side,
            state: State::WaitingForStart,
            send_closed: false,
            abort_requested: false,
            limits,
            input: Chunks::default(),
            output: Chunks::default(),
        }
    }

    pub fn state(&self) -> State {
        self.state
    }

    pub fn input_bytes(&self) -> u64 {
        self.input.bytes
    }

    pub fn output_bytes(&self) -> u64 {
        self.output.bytes
    }

    /// Applies an event at the point this endpoint observes it.
    ///
    /// A protocol violation fails the session. Only an applied chunk may be
    /// processed by the caller. On the client, a verified decision is available
    /// in the completed state after a successful final transport status.
    pub fn apply(&mut self, event: Event) -> Result<EventOutcome, SessionError> {
        if self.state.is_terminal() {
            return Ok(EventOutcome::Ignored);
        }
        match self.advance(event) {
            Ok(()) => Ok(EventOutcome::Applied),
            Err(error) => {
                self.state = State::Failed;
                Err(error)
            }
        }
    }

    fn advance(&mut self, event: Event) -> Result<(), SessionError> {
        match event {
            Event::Start if self.state == State::WaitingForStart => self.state = State::Opening,
            Event::Accepted if self.state == State::Opening => self.state = State::Active,
            Event::ContentChunk {
                sequence,
                offset,
                len,
            } if self.state == State::Active && !self.abort_requested => {
                if offset != self.input.bytes {
                    return Err(SessionError::InvalidOffset);
                }
                self.input.record(
                    sequence,
                    len,
                    self.limits.chunk_bytes,
                    self.limits.input_bytes,
                )?;
            }
            Event::ContentEnd if self.state == State::Active && !self.abort_requested => {
                self.state = State::InputEnded;
            }
            Event::HalfClose
                if !self.send_closed
                    && (matches!(
                        self.state,
                        State::InputEnded | State::Output | State::AwaitingStatus(_)
                    ) || self.abort_requested) =>
            {
                self.send_closed = true;
            }
            Event::OutputChunk { sequence, len }
                if matches!(self.state, State::InputEnded | State::Output) =>
            {
                self.output.record(
                    sequence,
                    len,
                    self.limits.chunk_bytes,
                    self.limits.output_bytes,
                )?;
                self.state = State::Output;
            }
            Event::Complete(decision) => self.complete(decision)?,
            Event::Abort
                if !self.send_closed
                    && !self.abort_requested
                    && matches!(
                        self.state,
                        State::Opening | State::Active | State::InputEnded | State::Output
                    ) =>
            {
                match self.side {
                    Side::Server => self.state = State::Aborted,
                    Side::Client => self.abort_requested = true,
                }
            }
            Event::Cancel => self.state = State::Aborted,
            Event::Fail => self.state = State::Failed,
            Event::FinalStatus(status) if self.side == Side::Client => {
                self.state = match (self.state, status) {
                    (State::AwaitingStatus(decision), FinalStatus::Ok) => {
                        State::Completed(decision)
                    }
                    (_, FinalStatus::Ok) => return Err(SessionError::MissingTerminal),
                    (State::AwaitingStatus(_), _) => State::Failed,
                    (_, FinalStatus::Cancelled) if self.abort_requested => State::Aborted,
                    _ => State::Failed,
                };
            }
            _ => return Err(SessionError::InvalidTransition),
        }
        Ok(())
    }

    fn complete(&mut self, decision: Decision) -> Result<(), SessionError> {
        match (self.state, decision) {
            (State::Active, Decision::Block | Decision::Error)
            | (State::InputEnded, Decision::Allow | Decision::Block | Decision::Error) => {}
            (State::InputEnded | State::Output, Decision::Modify { output_bytes }) => {
                if output_bytes != self.output.bytes {
                    return Err(SessionError::InvalidOutputLength);
                }
            }
            _ => return Err(SessionError::InvalidTransition),
        }
        self.state = match self.side {
            Side::Client => State::AwaitingStatus(decision),
            Side::Server => State::Completed(decision),
        };
        Ok(())
    }
}
