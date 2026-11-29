mod streaming;
pub use streaming::{MAX_MULTIPART_STREAM_BYTES, MultipartStream};

use std::ops::Range;

use httparse::{EMPTY_HEADER, Status};
use memchr::memmem;

use super::{
    ContentProfile, Inspection, InspectionError, LiteralDetector, Policy, inspect_buffered,
    is_json, json,
};
use crate::resources::{ByteLimits, WorkerStop};

const MAX_PARTS: usize = 128;
const MAX_PART_HEADERS: usize = 8 * 1024;
const BAD_FORM: InspectionError = InspectionError::InvalidContent;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MultipartBoundary(String);

impl MultipartBoundary {
    pub(super) fn from_media_type(media: &mime::Mime) -> Option<Self> {
        let mut boundaries = media.params().filter(|(name, _)| *name == mime::BOUNDARY);
        let value = boundaries.next()?.1.as_str();
        if boundaries.next().is_some()
            || !(1..=70).contains(&value.len())
            || value.ends_with(' ')
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"'()+_,-./:=? ".contains(&byte))
        {
            return None;
        }
        Some(Self(value.into()))
    }

    pub(super) fn validates(&self, body: &[u8]) -> bool {
        self.parts(body, &mut || Ok(())).is_ok_and(|parts| {
            parts
                .iter()
                .all(|part| part.validates(&body[part.span.clone()]))
        })
    }

    pub(super) fn validates_replacement(&self, before: &[u8], after: &[u8]) -> bool {
        let (Ok(original), Ok(updated)) = (
            self.parts(before, &mut || Ok(())),
            self.parts(after, &mut || Ok(())),
        ) else {
            return false;
        };
        if original.len() != updated.len() {
            return false;
        }
        let (mut left, mut right) = (0, 0);
        for (old, new) in original.into_iter().zip(updated) {
            let data = &after[new.span.clone()];
            if before[left..old.span.start] != after[right..new.span.start]
                || old.kind != new.kind
                || (old.kind.is_opaque() && before[old.span.clone()] != *data)
                || !old.validates(&before[old.span.clone()])
                || !new.validates(data)
            {
                return false;
            }
            (left, right) = (old.span.end, new.span.end);
        }
        before[left..] == after[right..]
    }

    pub(super) fn inspect(
        &self,
        body: &[u8],
        policy: Policy<'_>,
        detector: &LiteralDetector<'_>,
        limits: ByteLimits,
        checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
    ) -> Result<Inspection<Vec<u8>>, InspectionError> {
        let parts = self.parts(body, checkpoint)?;
        let delimiter = format!("\n--{}", self.0);
        let mut blocked = matches!(policy, Policy::Block);
        let mut output = Vec::new();
        let mut copied_through = 0;
        for part in parts {
            checkpoint()?;
            let data = &body[part.span.clone()];
            let decision = match part.kind {
                PartKind::Text => {
                    inspect_buffered(data, policy, detector, limits, &mut *checkpoint)?
                }
                PartKind::Json => json::inspect(data, policy, detector, limits, checkpoint)?,
                PartKind::File
                    if matches!(policy, Policy::BlockOnMatch)
                        && memmem::find(data, detector.pattern.as_bytes()).is_some() =>
                {
                    Inspection::Block
                }
                PartKind::Charset if !part.validates(data) => return Err(BAD_FORM),
                _ => Inspection::Allow,
            };
            match decision {
                Inspection::Allow => {}
                Inspection::Block => blocked = true,
                Inspection::Modify(text) => {
                    let bytes = text.as_bytes();
                    if bytes.starts_with(&delimiter.as_bytes()[1..])
                        || memmem::find(bytes, delimiter.as_bytes()).is_some()
                    {
                        return Err(BAD_FORM);
                    }
                    append(&mut output, &body[copied_through..part.span.start], limits)?;
                    append(&mut output, bytes, limits)?;
                    copied_through = part.span.end;
                }
            }
        }

        if blocked {
            return Ok(Inspection::Block);
        }
        if copied_through == 0 {
            return Ok(Inspection::Allow);
        }
        append(&mut output, &body[copied_through..], limits)?;
        Ok(Inspection::Modify(output))
    }

    fn parts(
        &self,
        body: &[u8],
        checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
    ) -> Result<Vec<Part>, InspectionError> {
        if body.len() > super::MAX_BUFFERED_BODY_BYTES {
            return Err(InspectionError::SizeLimit);
        }
        let start = format!("--{}", self.0);
        let marker = format!("\n{start}");
        let delimiter = memmem::Finder::new(marker.as_bytes());
        let first = body.strip_prefix(start.as_bytes()).ok_or(BAD_FORM)?;
        let Some(first_headers) = boundary_line(first)? else {
            return Err(BAD_FORM);
        };
        let mut parts = Vec::new();
        let mut offset = body.len() - first_headers.len();

        loop {
            checkpoint()?;
            if parts.len() == MAX_PARTS {
                return Err(InspectionError::SizeLimit);
            }
            let available = &body[offset..];
            let head = &available[..available.len().min(MAX_PART_HEADERS)];
            let (length, kind) = parse_part_headers(head)?;
            let data_start = offset + length;
            let tail = &body[data_start..];
            let newline = delimiter.find(tail).ok_or(BAD_FORM)?;
            if tail.starts_with(start.as_bytes()) || newline == 0 || tail[newline - 1] != b'\r' {
                return Err(BAD_FORM);
            }
            let end = data_start + newline - 1;
            let after_delimiter = &tail[newline + marker.len()..];
            parts.push(Part {
                span: data_start..end,
                kind,
            });
            match boundary_line(after_delimiter)? {
                Some(next) => offset = body.len() - next.len(),
                None => return Ok(parts),
            }
        }
    }
}

fn parse_part_headers(head: &[u8]) -> Result<(usize, PartKind), InspectionError> {
    let mut headers = [EMPTY_HEADER; 2];
    let Status::Complete((length, headers)) =
        httparse::parse_headers(head, &mut headers).map_err(|_| BAD_FORM)?
    else {
        return Err(BAD_FORM);
    };
    if !head[..length]
        .split_inclusive(|&byte| byte == b'\n')
        .all(|line| line.ends_with(b"\r\n"))
    {
        return Err(BAD_FORM);
    }
    Ok((length, part_kind(headers)?))
}

fn boundary_line(tail: &[u8]) -> Result<Option<&[u8]>, InspectionError> {
    let closing = tail.strip_prefix(b"--");
    let tail = trim_padding(closing.unwrap_or(tail));
    match (closing.is_some(), tail.strip_prefix(b"\r\n")) {
        (false, Some(next)) => Ok(Some(next)),
        (true, Some([])) => Ok(None),
        (true, None) if tail.is_empty() => Ok(None),
        _ => Err(BAD_FORM),
    }
}

fn trim_padding(bytes: &[u8]) -> &[u8] {
    let start = bytes.iter().position(|byte| !matches!(byte, b' ' | b'\t'));
    &bytes[start.unwrap_or(bytes.len())..]
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PartKind {
    Text,
    Json,
    File,
    Charset,
}

impl PartKind {
    fn is_opaque(self) -> bool {
        matches!(self, Self::File | Self::Charset)
    }
}

struct Part {
    span: Range<usize>,
    kind: PartKind,
}

impl Part {
    fn validates(&self, data: &[u8]) -> bool {
        match self.kind {
            PartKind::Text => ContentProfile::PlainText.validates(data),
            PartKind::Json => ContentProfile::Json.validates(data),
            PartKind::File => true,
            PartKind::Charset => data.eq_ignore_ascii_case(b"utf-8"),
        }
    }
}

fn part_kind(headers: &[httparse::Header<'_>]) -> Result<PartKind, InspectionError> {
    let mut disposition = None;
    let mut media = None;
    for header in headers {
        if header.name.eq_ignore_ascii_case("content-disposition") && disposition.is_none() {
            disposition = Some(header.value);
        } else if header.name.eq_ignore_ascii_case("content-type") && media.is_none() {
            let value = std::str::from_utf8(header.value).map_err(|_| BAD_FORM)?;
            media = Some(value);
        } else {
            return Err(BAD_FORM);
        }
    }
    let (name, has_filename) = disposition_params(disposition.ok_or(BAD_FORM)?)?;
    let parsed = media
        .map(str::parse::<mime::Mime>)
        .transpose()
        .map_err(|_| BAD_FORM)?;
    if parsed
        .as_ref()
        .is_some_and(|mime| mime.type_() == mime::MULTIPART)
    {
        return Err(BAD_FORM);
    }
    if has_filename {
        return if name == b"_charset_" {
            Err(BAD_FORM)
        } else {
            Ok(PartKind::File)
        };
    }
    let Some(media) = media else {
        return Ok(if name == b"_charset_" {
            PartKind::Charset
        } else {
            PartKind::Text
        });
    };
    match ContentProfile::from_media_type(media) {
        Some(ContentProfile::PlainText) if name == b"_charset_" => Ok(PartKind::Charset),
        Some(ContentProfile::PlainText) => Ok(PartKind::Text),
        Some(ContentProfile::Json) if name != b"_charset_" => Ok(PartKind::Json),
        _ if name == b"_charset_"
            || parsed
                .as_ref()
                .is_some_and(|mime| mime.essence_str() == "text/plain" || is_json(mime)) =>
        {
            Err(BAD_FORM)
        }
        _ => Ok(PartKind::File),
    }
}

fn token(bytes: &[u8]) -> (&[u8], &[u8]) {
    let end = bytes
        .iter()
        .position(|byte| !(byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^`_|~".contains(byte)));
    bytes.split_at(end.unwrap_or(bytes.len()))
}

fn disposition_params(bytes: &[u8]) -> Result<(Vec<u8>, bool), InspectionError> {
    let (kind, mut tail) = token(trim_padding(bytes));
    if !kind.eq_ignore_ascii_case(b"form-data") {
        return Err(BAD_FORM);
    }
    let mut name = None;
    let mut filename = false;
    while !trim_padding(tail).is_empty() {
        let pair = trim_padding(tail).strip_prefix(b";").ok_or(BAD_FORM)?;
        let (key, next) = token(trim_padding(pair));
        let value = trim_padding(next).strip_prefix(b"=").ok_or(BAD_FORM)?;
        let (value, next) = parameter_value(trim_padding(value))?;
        tail = next;
        if key.eq_ignore_ascii_case(b"name") && name.is_none() && !value.is_empty() {
            name = Some(value);
        } else if key.eq_ignore_ascii_case(b"filename") && !filename {
            filename = true;
        } else {
            return Err(BAD_FORM);
        }
    }
    Ok((name.ok_or(BAD_FORM)?, filename))
}

fn parameter_value(bytes: &[u8]) -> Result<(Vec<u8>, &[u8]), InspectionError> {
    let Some(mut tail) = bytes.strip_prefix(b"\"") else {
        let (value, next) = token(bytes);
        return if value.is_empty() {
            Err(BAD_FORM)
        } else {
            Ok((value.to_vec(), next))
        };
    };
    let mut value = Vec::new();
    while let Some((&byte, rest)) = tail.split_first() {
        match byte {
            b'"' => return Ok((value, rest)),
            b'\\' => {
                let (&escaped, next) = rest.split_first().ok_or(BAD_FORM)?;
                value.push(escaped);
                tail = next;
            }
            _ => {
                value.push(byte);
                tail = rest;
            }
        }
    }
    Err(BAD_FORM)
}

fn append(output: &mut Vec<u8>, data: &[u8], limits: ByteLimits) -> Result<(), InspectionError> {
    let size = output
        .len()
        .checked_add(data.len())
        .ok_or(InspectionError::SizeLimit)?;
    if !limits.allows_output(size as u64) {
        return Err(InspectionError::SizeLimit);
    }
    output
        .try_reserve(data.len())
        .map_err(|_| InspectionError::OutputAllocation)?;
    output.extend_from_slice(data);
    Ok(())
}
