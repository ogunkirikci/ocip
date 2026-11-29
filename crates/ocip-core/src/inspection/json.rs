use std::fmt;

use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};

use super::{Detector, Inspection, InspectionError, Policy, append, checked_match, mask};
use crate::resources::{ByteLimits, WorkerStop};

pub(super) fn validate(body: &[u8]) -> Result<&str, InspectionError> {
    let text = std::str::from_utf8(body).map_err(|_| InspectionError::InvalidContent)?;
    // Validate the complete grammar and bound nesting. The original source is
    // kept for transformation so keys, whitespace and number lexemes survive.
    serde_json::from_str::<JsonSyntax>(text).map_err(|_| InspectionError::InvalidContent)?;
    Ok(text)
}

// Validate without building a value tree or interpreting object keys.
struct JsonSyntax;

impl<'de> Deserialize<'de> for JsonSyntax {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for JsonSyntax {
    type Value = Self;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a valid JSON value")
    }

    fn visit_unit<E>(self) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_str<E>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Self, A::Error> {
        while sequence.next_element::<Self>()?.is_some() {}
        Ok(self)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        while map.next_entry::<String, Self>()?.is_some() {}
        Ok(self)
    }
}

pub(super) fn inspect(
    body: &[u8],
    policy: Policy<'_>,
    detector: &dyn Detector,
    limits: ByteLimits,
    checkpoint: &mut dyn FnMut() -> Result<(), WorkerStop>,
) -> Result<Inspection, InspectionError> {
    let text = validate(body)?;
    checkpoint()?;
    match policy {
        Policy::Allow => return Ok(Inspection::Allow),
        Policy::Block => return Ok(Inspection::Block),
        _ => {}
    }

    let source = text.as_bytes();
    let mut remaining = 0;
    let mut written = 0;
    let mut output = String::new();
    while let Some(quote) = memchr::memchr(b'"', &source[remaining..]) {
        checkpoint()?;
        let start = remaining + quote;
        let end = string_end(source, start)?;
        remaining = end;
        let next = source[end..]
            .iter()
            .find(|byte| !byte.is_ascii_whitespace());
        if next == Some(&b':') {
            continue;
        }
        let value = serde_json::from_str::<std::borrow::Cow<'_, str>>(&text[start..end])
            .map_err(|_| InspectionError::InvalidContent)?;
        match policy {
            Policy::BlockOnMatch if checked_match(detector, &value, 0, checkpoint)?.is_some() => {
                return Ok(Inspection::Block);
            }
            Policy::Mask { replacement } => {
                if let Inspection::Modify(masked) =
                    mask(&value, detector, replacement, limits, checkpoint)?
                {
                    append(&mut output, &text[written..start], limits)?;
                    let quoted = serde_json::to_string(&masked)
                        .map_err(|_| InspectionError::InvalidContent)?;
                    append(&mut output, &quoted, limits)?;
                    written = end;
                }
            }
            _ => {}
        }
    }
    if written == 0 {
        return Ok(Inspection::Allow);
    }
    append(&mut output, &text[written..], limits)?;
    Ok(Inspection::Modify(output))
}

fn string_end(source: &[u8], start: usize) -> Result<usize, InspectionError> {
    let mut offset = start + 1;
    while let Some(next) = memchr::memchr2(b'"', b'\\', &source[offset..]) {
        let at = offset + next;
        if source[at] == b'"' {
            return Ok(at + 1);
        }
        offset = at + 2;
    }
    Err(InspectionError::InvalidContent)
}
