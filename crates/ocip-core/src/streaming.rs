//! Incremental UTF-8 transformation for a single leftmost, non-overlapping literal.

use std::collections::VecDeque;

use crate::inspection::{InspectionError, append};
use crate::resources::{ByteLimits, WorkerStop};
use crate::session::Decision;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamingError {
    EmptyPattern,
    Closed,
    Blocked,
    InputAllocation,
    Inspection(InspectionError),
}

impl From<InspectionError> for StreamingError {
    fn from(error: InspectionError) -> Self {
        Self::Inspection(error)
    }
}

impl From<WorkerStop> for StreamingError {
    fn from(error: WorkerStop) -> Self {
        Self::Inspection(InspectionError::Worker(error))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct StreamingCompletion {
    pub output: String,
    pub decision: Decision,
    pub output_bytes: u64,
}

/// Returns only committed, UTF-8-complete output. The caller owns transport
/// credit, downstream release, and session deadlines.
pub struct LiteralStream<'a> {
    pattern: &'a str,
    replacement: Option<&'a str>,
    limits: ByteLimits,
    pending: Vec<u8>,
    input_bytes: u64,
    output_bytes: u64,
    changed: bool,
    closed: bool,
}

impl<'a> LiteralStream<'a> {
    pub fn new(
        pattern: &'a str,
        replacement: &'a str,
        limits: ByteLimits,
    ) -> Result<Self, StreamingError> {
        Self::with_replacement(pattern, Some(replacement), limits)
    }

    /// Stops on the first literal and discards output staged by that operation.
    /// Output previously returned to the caller can already be in flight.
    pub fn block_on_match(pattern: &'a str, limits: ByteLimits) -> Result<Self, StreamingError> {
        Self::with_replacement(pattern, None, limits)
    }

    fn with_replacement(
        pattern: &'a str,
        replacement: Option<&'a str>,
        limits: ByteLimits,
    ) -> Result<Self, StreamingError> {
        if pattern.is_empty() {
            return Err(StreamingError::EmptyPattern);
        }
        Ok(Self {
            pattern,
            replacement,
            limits,
            pending: Vec::new(),
            input_bytes: 0,
            output_bytes: 0,
            changed: false,
            closed: false,
        })
    }

    /// Resolving the next input position can require the rest of a literal or
    /// the rest of a UTF-8 scalar, whichever is longer.
    pub fn lookahead_bytes(&self) -> usize {
        (self.pattern.len() - 1).max(3)
    }

    /// Number of output bytes returned to the caller by successful operations.
    pub fn output_bytes(&self) -> u64 {
        self.output_bytes
    }

    pub fn push(
        &mut self,
        input: &[u8],
        checkpoint: impl FnMut() -> Result<(), WorkerStop>,
    ) -> Result<String, StreamingError> {
        self.advance(input, false, checkpoint)
    }

    pub fn finish(
        &mut self,
        checkpoint: impl FnMut() -> Result<(), WorkerStop>,
    ) -> Result<StreamingCompletion, StreamingError> {
        let output = self.advance(&[], true, checkpoint)?;
        let decision = if self.changed {
            Decision::Modify {
                output_bytes: self.output_bytes,
            }
        } else {
            Decision::Allow
        };
        Ok(StreamingCompletion {
            output,
            decision,
            output_bytes: self.output_bytes,
        })
    }

    fn advance(
        &mut self,
        input: &[u8],
        finishing: bool,
        checkpoint: impl FnMut() -> Result<(), WorkerStop>,
    ) -> Result<String, StreamingError> {
        if self.closed {
            return Err(StreamingError::Closed);
        }
        let result = self.transform(input, finishing, checkpoint);
        if finishing || result.is_err() {
            self.closed = true;
            self.pending = Vec::new();
        }
        result
    }

    fn transform(
        &mut self,
        input: &[u8],
        finishing: bool,
        mut checkpoint: impl FnMut() -> Result<(), WorkerStop>,
    ) -> Result<String, StreamingError> {
        let added = input.len() as u64;
        let total_input = self
            .input_bytes
            .checked_add(added)
            .filter(|sum| added <= self.limits.chunk_bytes && *sum <= self.limits.input_bytes)
            .ok_or(InspectionError::SizeLimit)?;
        checkpoint()?;
        self.pending
            .try_reserve(input.len())
            .map_err(|_| StreamingError::InputAllocation)?;
        self.pending.extend_from_slice(input);

        let text = match std::str::from_utf8(&self.pending) {
            Ok(text) => text,
            Err(error) if !finishing && error.error_len().is_none() => {
                std::str::from_utf8(&self.pending[..error.valid_up_to()])
                    .map_err(|_| InspectionError::InvalidContent)?
            }
            Err(_) => return Err(InspectionError::InvalidContent.into()),
        };
        let available = ByteLimits {
            output_bytes: self.limits.output_bytes - self.output_bytes,
            ..self.limits
        };
        let mut output = String::new();
        let mut offset = 0;
        let mut literal_start = 0;
        let mut changed = self.changed;
        while offset < text.len() {
            checkpoint()?;
            let suffix = &text[offset..];
            if suffix.starts_with(self.pattern) {
                let replacement = self.replacement.ok_or(StreamingError::Blocked)?;
                append(&mut output, &text[literal_start..offset], available)?;
                append(&mut output, replacement, available)?;
                offset += self.pattern.len();
                literal_start = offset;
                changed |= self.pattern != replacement;
            } else if !finishing && self.pattern.as_bytes().starts_with(&self.pending[offset..]) {
                // A later chunk can complete the literal, including partial UTF-8 bytes.
                break;
            } else {
                let character = suffix.chars().next().expect("nonempty UTF-8 suffix");
                offset += character.len_utf8();
            }
        }
        append(&mut output, &text[literal_start..offset], available)?;
        checkpoint()?;
        self.pending.drain(..offset);
        self.input_bytes = total_input;
        self.output_bytes += output.len() as u64;
        self.changed = changed;
        Ok(output)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CreditError {
    WindowTooSmall,
    EmptyChunk,
    Exhausted,
    CounterOverflow,
    InvalidAcknowledgement,
    Allocation,
}

/// Tracks bytes handed off to the transport. Each outstanding chunk occupies
/// one entry and at least one byte of the negotiated window.
pub struct OutputCredit {
    window: u64,
    sent: u64,
    acknowledged: u64,
    chunk_ends: VecDeque<u64>,
}

impl OutputCredit {
    pub fn new(window: u64) -> Result<Self, CreditError> {
        if window < 4 {
            return Err(CreditError::WindowTooSmall);
        }
        Ok(Self {
            window,
            sent: 0,
            acknowledged: 0,
            chunk_ends: VecDeque::new(),
        })
    }

    pub fn available_bytes(&self) -> u64 {
        self.window - (self.sent - self.acknowledged)
    }

    pub fn sent_bytes(&self) -> u64 {
        self.sent
    }

    /// Records a nonempty output chunk at the transport handoff boundary.
    pub fn record_output(&mut self, bytes: u64) -> Result<(), CreditError> {
        if bytes == 0 {
            return Err(CreditError::EmptyChunk);
        }
        if bytes > self.available_bytes() {
            return Err(CreditError::Exhausted);
        }
        let end = self
            .sent
            .checked_add(bytes)
            .ok_or(CreditError::CounterOverflow)?;
        self.chunk_ends
            .try_reserve(1)
            .map_err(|_| CreditError::Allocation)?;
        self.chunk_ends.push_back(end);
        self.sent = end;
        Ok(())
    }

    /// Accepts a cumulative count at a previously handed-off chunk boundary.
    pub fn acknowledge(&mut self, bytes: u64) -> Result<(), CreditError> {
        if bytes == self.acknowledged {
            return Ok(());
        }
        let index = self
            .chunk_ends
            .binary_search(&bytes)
            .map_err(|_| CreditError::InvalidAcknowledgement)?;
        self.chunk_ends.drain(..=index);
        self.acknowledged = bytes;
        Ok(())
    }
}
