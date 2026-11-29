use memchr::{memchr, memmem};

use super::{
    BAD_FORM, MAX_PART_HEADERS, MAX_PARTS, MultipartBoundary, PartKind, append, trim_padding,
};
use crate::inspection::{
    Inspection, InspectionError, LiteralDetector, Policy, inspect_buffered, json,
};
use crate::resources::{ByteLimits, WorkerStop};
use crate::session::Decision;

pub const MAX_MULTIPART_STREAM_BYTES: usize = 16 * 1024 * 1024;
const MAX_FIELD_BYTES: usize = 64 * 1024;

enum State {
    Boundary,
    Headers,
    Data(PartKind),
    Done,
}

/// Incremental multipart parser. File bytes are consumed as they arrive.
/// Only part headers, an eligible form field, and delimiter lookbehind are retained.
pub struct MultipartStream<'a> {
    marker: String,
    state: State,
    pending: Vec<u8>,
    parts: usize,
    policy: Policy<'a>,
    pattern: &'a str,
    limits: ByteLimits,
    file_tail: Vec<u8>,
    part_started: bool,
    blocked: bool,
    changed: bool,
    output_bytes: u64,
}

impl<'a> MultipartStream<'a> {
    pub fn new(
        boundary: MultipartBoundary,
        policy: Policy<'a>,
        pattern: &'a str,
        limits: ByteLimits,
    ) -> Self {
        Self {
            marker: format!("--{}", boundary.0),
            state: State::Boundary,
            pending: Vec::new(),
            parts: 0,
            policy,
            pattern,
            limits,
            file_tail: Vec::new(),
            part_started: false,
            blocked: matches!(policy, Policy::Block),
            changed: false,
            output_bytes: 0,
        }
    }

    pub fn lookahead_bytes(&self) -> u32 {
        (MAX_FIELD_BYTES + self.marker.len() + 2) as u32
    }

    pub fn push(
        &mut self,
        chunk: &[u8],
        checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
    ) -> Result<Vec<u8>, InspectionError> {
        self.pending.extend_from_slice(chunk);
        self.process(false, checkpoint)
    }

    pub fn finish(
        &mut self,
        checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
    ) -> Result<(Vec<u8>, Decision, u64), InspectionError> {
        let output = self.process(true, checkpoint)?;
        if !matches!(self.state, State::Done) {
            return Err(BAD_FORM);
        }
        let decision = if self.blocked {
            Decision::Block
        } else if self.changed {
            Decision::Modify {
                output_bytes: self.output_bytes,
            }
        } else {
            Decision::Allow
        };
        Ok((output, decision, self.output_bytes))
    }

    fn process(
        &mut self,
        eof: bool,
        checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
    ) -> Result<Vec<u8>, InspectionError> {
        let mut output = Vec::new();
        let marker = format!("\n{}", self.marker);
        let delimiter = memmem::Finder::new(marker.as_bytes());
        loop {
            checkpoint()?;
            match self.state {
                State::Boundary => {
                    let Some(line_end) = memchr(b'\n', &self.pending)
                        .map(|index| index + 1)
                        .or_else(|| eof.then_some(self.pending.len()))
                    else {
                        if self.pending.len() >= MAX_PART_HEADERS {
                            return Err(BAD_FORM);
                        }
                        break;
                    };
                    let line = &self.pending[..line_end];
                    let without_crlf = line.strip_suffix(b"\r\n");
                    if without_crlf.is_none() && !eof {
                        return Err(BAD_FORM);
                    }
                    let suffix = without_crlf
                        .unwrap_or(line)
                        .strip_prefix(self.marker.as_bytes())
                        .ok_or(BAD_FORM)?;
                    if suffix
                        .strip_prefix(b"--")
                        .is_some_and(|rest| trim_padding(rest).is_empty())
                        && self.parts > 0
                    {
                        self.state = State::Done;
                    } else if without_crlf.is_some() && trim_padding(suffix).is_empty() {
                        self.state = State::Headers;
                    } else {
                        return Err(BAD_FORM);
                    }
                    self.copy_pending(line_end, &mut output)?;
                }
                State::Headers => {
                    let available = &self.pending[..self.pending.len().min(MAX_PART_HEADERS)];
                    let Some(end) = memmem::find(available, b"\r\n\r\n").map(|index| index + 4)
                    else {
                        if eof || available.len() == MAX_PART_HEADERS {
                            return Err(BAD_FORM);
                        }
                        break;
                    };
                    let kind = super::parse_part_headers(&available[..end])?.1;
                    self.parts += 1;
                    if self.parts > MAX_PARTS {
                        return Err(InspectionError::SizeLimit);
                    }
                    self.state = State::Data(kind);
                    self.part_started = false;
                    self.copy_pending(end, &mut output)?;
                }
                State::Data(kind) => {
                    if !self.part_started && self.pending.starts_with(self.marker.as_bytes()) {
                        return Err(BAD_FORM);
                    }
                    if let Some(newline) = delimiter.find(&self.pending) {
                        if newline == 0 || self.pending[newline - 1] != b'\r' {
                            return Err(BAD_FORM);
                        }
                        self.part_data(kind, newline - 1, &mut output, checkpoint)?;
                        self.copy_pending(2, &mut output)?;
                        self.file_tail.clear();
                        self.state = State::Boundary;
                    } else if kind == PartKind::File {
                        let count = self.pending.len().saturating_sub(marker.len() + 1);
                        self.part_data(kind, count, &mut output, checkpoint)?;
                        self.part_started |= count != 0;
                        break;
                    } else {
                        if self.pending.len() > MAX_FIELD_BYTES + marker.len() + 1 {
                            return Err(InspectionError::SizeLimit);
                        }
                        break;
                    }
                }
                State::Done => {
                    if !self.pending.is_empty() {
                        return Err(BAD_FORM);
                    }
                    break;
                }
            }
        }
        self.output_bytes = self
            .output_bytes
            .checked_add(output.len() as u64)
            .filter(|size| self.limits.allows_output(*size))
            .ok_or(InspectionError::SizeLimit)?;
        Ok(output)
    }

    fn part_data(
        &mut self,
        kind: PartKind,
        count: usize,
        output: &mut Vec<u8>,
        checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
    ) -> Result<(), InspectionError> {
        if kind != PartKind::File && count > MAX_FIELD_BYTES {
            return Err(InspectionError::SizeLimit);
        }
        let data = &self.pending[..count];
        let verdict = match kind {
            PartKind::Text | PartKind::Json => {
                let detector =
                    LiteralDetector::new(self.pattern).ok_or(InspectionError::InvalidMatch)?;
                if kind == PartKind::Text {
                    inspect_buffered(data, self.policy, &detector, self.limits, &mut *checkpoint)?
                } else {
                    json::inspect(data, self.policy, &detector, self.limits, checkpoint)?
                }
            }
            PartKind::File => {
                if matches!(self.policy, Policy::BlockOnMatch) && count != 0 {
                    self.file_tail.extend_from_slice(data);
                    self.blocked |=
                        memmem::find(&self.file_tail, self.pattern.as_bytes()).is_some();
                    let keep = self.pattern.len().saturating_sub(1);
                    let discard = self.file_tail.len().saturating_sub(keep);
                    self.file_tail.drain(..discard);
                }
                Inspection::Allow
            }
            PartKind::Charset if !data.eq_ignore_ascii_case(b"utf-8") => return Err(BAD_FORM),
            PartKind::Charset => Inspection::Allow,
        };
        match verdict {
            Inspection::Allow => {}
            Inspection::Block => self.blocked = true,
            Inspection::Modify(text) => {
                let bytes = text.as_bytes();
                if bytes.starts_with(self.marker.as_bytes())
                    || memmem::find_iter(bytes, self.marker.as_bytes())
                        .any(|index| index > 0 && bytes[index - 1] == b'\n')
                {
                    return Err(BAD_FORM);
                }
                self.changed = true;
                append(output, bytes, self.limits)?;
                self.pending.drain(..count);
                return Ok(());
            }
        }
        self.copy_pending(count, output)
    }

    fn copy_pending(&mut self, count: usize, output: &mut Vec<u8>) -> Result<(), InspectionError> {
        if !self.blocked {
            append(output, &self.pending[..count], self.limits)?;
        }
        self.pending.drain(..count);
        Ok(())
    }
}
