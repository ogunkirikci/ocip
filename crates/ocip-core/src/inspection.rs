//! Buffered inspection and bounded text replacement.

use std::ops::Range;

mod json;
mod multipart;

pub use multipart::{MultipartBoundary, MultipartStream};

/// Maximum buffered input and output per inspection session.
pub const MAX_BUFFERED_BODY_BYTES: usize = 1024 * 1024;
/// Maximum streamed file or multipart body per inspection session.
pub const MAX_BINARY_STREAM_BYTES: usize = 16 * 1024 * 1024;
/// Maximum binary frame payload in the reference implementation.
pub const MAX_BINARY_CHUNK_BYTES: usize = 64 * 1024;
/// Larger input frames for raw files whose gateway retains the original.
pub const MAX_RETAINED_FILE_CHUNK_BYTES: usize = 256 * 1024;
/// Wire limit for the unary retained-file operation.
pub const MAX_RETAINED_FILE_REQUEST_BYTES: usize = 256 * 1024;
/// Wire limit for the raw-file preview.
pub const MAX_FILE_PREVIEW_BYTES: usize = 8 * 1024;
pub const MAX_MULTIPART_STREAM_BYTES: usize = MAX_BINARY_STREAM_BYTES;

use crate::resources::{ByteLimits, WorkerStop};
use crate::session::Decision;

/// Accepts plain text with an absent or UTF-8 charset.
pub fn is_plain_utf8_media_type(value: &str) -> bool {
    let mut parts = value.split(';');
    if !parts
        .next()
        .unwrap_or_default()
        .trim()
        .eq_ignore_ascii_case("text/plain")
    {
        return false;
    }
    let mut charset_seen = false;
    for parameter in parts {
        let Some((key, value)) = parameter.split_once('=') else {
            return false;
        };
        if key.trim().eq_ignore_ascii_case("charset") {
            let value = value.trim();
            let charset = value
                .strip_prefix('"')
                .and_then(|part| part.strip_suffix('"'))
                .unwrap_or(value);
            if charset_seen || !charset.eq_ignore_ascii_case("utf-8") {
                return false;
            }
            charset_seen = true;
        }
    }
    true
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ContentProfile {
    PlainText,
    Json,
    File,
    Multipart(MultipartBoundary),
}

impl ContentProfile {
    pub fn supports_binary_streaming(&self) -> bool {
        matches!(self, Self::File | Self::Multipart(_))
    }

    pub fn from_media_type(value: &str) -> Option<Self> {
        if is_plain_utf8_media_type(value) {
            return Some(Self::PlainText);
        }
        let media = value.parse::<mime::Mime>().ok()?;
        if media.essence_str() == "multipart/form-data" {
            return MultipartBoundary::from_media_type(&media).map(Self::Multipart);
        }
        if is_json(&media) {
            let mut charsets = media.params().filter(|(name, _)| *name == mime::CHARSET);
            if charsets
                .next()
                .is_none_or(|(_, value)| value == mime::UTF_8)
                && charsets.next().is_none()
            {
                return Some(Self::Json);
            }
            return None;
        }
        match media.essence_str() {
            "application/octet-stream" | "application/pdf" | "application/zip" => Some(Self::File),
            _ if matches!(media.type_(), mime::IMAGE | mime::AUDIO | mime::VIDEO)
                && media.subtype() != mime::STAR =>
            {
                Some(Self::File)
            }
            _ => None,
        }
    }

    pub fn validates(&self, body: &[u8]) -> bool {
        match self {
            Self::PlainText => std::str::from_utf8(body).is_ok(),
            Self::Json => json::validate(body).is_ok(),
            Self::File => true,
            Self::Multipart(boundary) => boundary.validates(body),
        }
    }

    pub fn validates_replacement(&self, original: &[u8], replacement: &[u8]) -> bool {
        match self {
            Self::File => false,
            Self::Multipart(boundary) => boundary.validates_replacement(original, replacement),
            _ => self.validates(replacement),
        }
    }
}

/// Matches a byte pattern across chunk boundaries while retaining only its
/// possible prefix between calls.
pub struct BinaryMatcher<'a> {
    pattern: &'a [u8],
    tail: Vec<u8>,
}

impl<'a> BinaryMatcher<'a> {
    pub fn new(pattern: &'a [u8]) -> Self {
        Self {
            pattern,
            tail: Vec::new(),
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> bool {
        self.tail.extend_from_slice(chunk);
        let matched = memchr::memmem::find(&self.tail, self.pattern).is_some();
        let discard = self
            .tail
            .len()
            .saturating_sub(self.pattern.len().saturating_sub(1));
        self.tail.drain(..discard);
        matched
    }

    pub fn reset(&mut self) {
        self.tail.clear();
    }
}

fn is_json(media: &mime::Mime) -> bool {
    media.type_() == mime::APPLICATION
        && media.subtype() != mime::STAR
        && matches!(
            (media.subtype(), media.suffix()),
            (mime::JSON, None) | (_, Some(mime::JSON))
        )
}

/// Finds the leftmost match at or after a UTF-8 boundary.
/// Matches must be nonempty, use byte offsets and end on a UTF-8 boundary.
pub trait Detector {
    fn next_match(
        &self,
        text: &str,
        from: usize,
        checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
    ) -> Result<Option<Range<usize>>, WorkerStop>;
}

/// Case-sensitive literal matching for the reference and conformance profiles.
pub struct LiteralDetector<'a> {
    pattern: &'a str,
}

impl<'a> LiteralDetector<'a> {
    pub fn new(pattern: &'a str) -> Option<Self> {
        if pattern.is_empty() {
            return None;
        }
        Some(Self { pattern })
    }
}

impl Detector for LiteralDetector<'_> {
    fn next_match(
        &self,
        text: &str,
        from: usize,
        checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
    ) -> Result<Option<Range<usize>>, WorkerStop> {
        checkpoint()?;
        Ok(text.get(from..).and_then(|tail| {
            tail.find(self.pattern).map(|offset| {
                let start = from + offset;
                start..start + self.pattern.len()
            })
        }))
    }
}

#[derive(Clone, Copy)]
pub enum Policy<'a> {
    Allow,
    Block,
    BlockOnMatch,
    Mask { replacement: &'a str },
}

pub enum Inspection<T = String> {
    Allow,
    Block,
    Modify(T),
}

impl Inspection<String> {
    fn into_bytes(self) -> Inspection<Vec<u8>> {
        match self {
            Self::Allow => Inspection::Allow,
            Self::Block => Inspection::Block,
            Self::Modify(text) => Inspection::Modify(text.into_bytes()),
        }
    }

    pub fn decision(&self) -> Decision {
        match self {
            Self::Allow => Decision::Allow,
            Self::Block => Decision::Block,
            Self::Modify(body) => Decision::Modify {
                output_bytes: body.len() as u64,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InspectionError {
    SizeLimit,
    InvalidContent,
    UnsupportedPolicy,
    InvalidMatch,
    OutputAllocation,
    Worker(WorkerStop),
}

impl From<WorkerStop> for InspectionError {
    fn from(error: WorkerStop) -> Self {
        Self::Worker(error)
    }
}

/// Inspects the complete body after ContentEnd. The session owner handles media
/// type and encoding and supplies a checkpoint tied to the worker permit.
pub fn inspect_buffered(
    body: &[u8],
    policy: Policy<'_>,
    detector: &dyn Detector,
    limits: ByteLimits,
    mut checkpoint: impl FnMut() -> Result<(), WorkerStop>,
) -> Result<Inspection, InspectionError> {
    if body.len() as u64 > limits.input_bytes {
        return Err(InspectionError::SizeLimit);
    }

    checkpoint()?;
    let text = std::str::from_utf8(body).map_err(|_| InspectionError::InvalidContent)?;
    checkpoint()?;
    let result = match policy {
        Policy::Allow => Inspection::Allow,
        Policy::Block => Inspection::Block,
        Policy::BlockOnMatch => {
            if checked_match(detector, text, 0, &mut checkpoint)?.is_some() {
                Inspection::Block
            } else {
                Inspection::Allow
            }
        }
        Policy::Mask { replacement } => mask(text, detector, replacement, limits, &mut checkpoint)?,
    };
    checkpoint()?;
    Ok(result)
}

/// Runs the buffered reference policy for the declared content format.
pub fn inspect_profile(
    profile: &ContentProfile,
    body: &[u8],
    policy: Policy<'_>,
    detector: &LiteralDetector<'_>,
    limits: ByteLimits,
    mut checkpoint: impl FnMut() -> Result<(), WorkerStop>,
) -> Result<Inspection<Vec<u8>>, InspectionError> {
    if body.len() as u64 > limits.input_bytes {
        return Err(InspectionError::SizeLimit);
    }
    checkpoint()?;
    let result = match profile {
        ContentProfile::PlainText => {
            inspect_buffered(body, policy, detector, limits, &mut checkpoint)?.into_bytes()
        }
        ContentProfile::Json => {
            json::inspect(body, policy, detector, limits, &mut checkpoint)?.into_bytes()
        }
        ContentProfile::Multipart(boundary) => {
            boundary.inspect(body, policy, detector, limits, &mut checkpoint)?
        }
        ContentProfile::File => match policy {
            Policy::Allow => Inspection::Allow,
            Policy::Block => Inspection::Block,
            Policy::BlockOnMatch
                if memchr::memmem::find(body, detector.pattern.as_bytes()).is_some() =>
            {
                Inspection::Block
            }
            Policy::BlockOnMatch => Inspection::Allow,
            Policy::Mask { .. } => return Err(InspectionError::UnsupportedPolicy),
        },
    };
    checkpoint()?;
    Ok(result)
}

fn checked_match(
    detector: &dyn Detector,
    text: &str,
    from: usize,
    checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
) -> Result<Option<Range<usize>>, InspectionError> {
    checkpoint()?;
    let found = detector.next_match(text, from, checkpoint)?;
    if let Some(range) = &found
        && (range.start < from || range.start >= range.end || text.get(range.clone()).is_none())
    {
        return Err(InspectionError::InvalidMatch);
    }
    Ok(found)
}

fn mask(
    text: &str,
    detector: &dyn Detector,
    replacement: &str,
    limits: ByteLimits,
    checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
) -> Result<Inspection, InspectionError> {
    let mut output = String::new();
    let mut written_through = 0;
    let mut search_from = 0;
    while let Some(range) = checked_match(detector, text, search_from, checkpoint)? {
        search_from = range.end;
        if &text[range.clone()] == replacement {
            continue;
        }
        append(&mut output, &text[written_through..range.start], limits)?;
        append(&mut output, replacement, limits)?;
        written_through = range.end;
    }

    if written_through == 0 {
        return Ok(Inspection::Allow);
    }
    append(&mut output, &text[written_through..], limits)?;
    if output == text {
        return Ok(Inspection::Allow);
    }
    Ok(Inspection::Modify(output))
}

pub(crate) fn append(
    output: &mut String,
    text: &str,
    limits: ByteLimits,
) -> Result<(), InspectionError> {
    let bytes = output
        .len()
        .checked_add(text.len())
        .ok_or(InspectionError::SizeLimit)?;
    if !limits.allows_output(bytes as u64) {
        return Err(InspectionError::SizeLimit);
    }
    output
        .try_reserve(text.len())
        .map_err(|_| InspectionError::OutputAllocation)?;
    output.push_str(text);
    Ok(())
}
