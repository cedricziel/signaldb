//! Flat v3 maps. Decode only the position table, never source text or URLs.
//! Each segment is a delta from the previous segment, except generated
//! columns, which reset at the beginning of each generated line.

use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Raw {
    version: u8,
    #[serde(deserialize_with = "strings::<_, true>")]
    sources: Vec<String>,
    #[serde(default, deserialize_with = "strings::<_, false>")]
    names: Vec<String>,
    mappings: String,
    #[serde(default)]
    source_root: Option<String>,
}

// Enforce the limit while reading. Millions of empty JSON strings can
// otherwise allocate many times the body limit before validation runs.
fn strings<'de, D: serde::Deserializer<'de>, const NULLABLE: bool>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    use serde::de::{Error, SeqAccess, Visitor};
    struct Strings<const NULLABLE: bool>;
    impl<'de, const NULLABLE: bool> Visitor<'de> for Strings<NULLABLE> {
        type Value = Vec<String>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded source or symbol list")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut values = Vec::new();
            while let Some(text) = seq.next_element::<Option<String>>()? {
                // Empty paths already resolve to unmapped frames. Keep one slot
                // for each null source so later source deltas still line up.
                let text = match text {
                    Some(text) => text,
                    None if NULLABLE => String::new(),
                    None => return Err(A::Error::custom("null symbol")),
                };
                if values.len() >= 200_000 || !safe_text(&text) {
                    return Err(A::Error::custom("invalid source or symbol"));
                }
                values.push(text);
            }
            Ok(values)
        }
    }
    deserializer.deserialize_seq(Strings::<NULLABLE>)
}

struct Segment {
    generated: (u32, u32),
    source: Option<u32>,
    line: u32,
    column: u32,
    name: Option<u32>,
}

pub(super) struct Map {
    raw: Raw,
    segments: Vec<Segment>,
}

fn safe_text(text: &str) -> bool {
    text.len() <= 1024
        && !text
            .chars()
            .any(|c| c.is_control() || matches!(c, '\u{2028}' | '\u{2029}'))
}

// Base64 VLQ uses five payload bits per digit and a sign bit in the first.
// Bound the shift even for malformed, unterminated continuation sequences.
fn delta(bytes: &mut std::str::Bytes<'_>) -> Option<i64> {
    let mut value = 0i64;
    for shift in (0..35).step_by(5) {
        let digit = match bytes.next()? {
            c @ b'A'..=b'Z' => c - b'A',
            c @ b'a'..=b'z' => c - b'a' + 26,
            c @ b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        value |= i64::from(digit & 31) << shift;
        if digit < 32 {
            return Some(if value & 1 == 1 {
                -(value >> 1)
            } else {
                value >> 1
            });
        }
    }
    None
}

impl Map {
    pub(super) fn parse(bytes: &[u8]) -> Option<Self> {
        let raw: Raw = serde_json::from_slice(bytes).ok()?;
        if raw.version != 3 || raw.source_root.as_deref().is_some_and(|s| !safe_text(s)) {
            return None;
        }
        let mut segments = Vec::new();
        let mut running = [0i64; 5];
        for (line, mappings) in raw.mappings.split(';').enumerate() {
            running[0] = 0;
            if mappings.is_empty() {
                continue;
            }
            for encoded in mappings.split(',') {
                if segments.len() >= 1_000_000 {
                    return None;
                }
                let mut bytes = encoded.bytes();
                let mut count = 0;
                while bytes.len() != 0 {
                    let change = delta(&mut bytes)?;
                    let field = running.get_mut(count)?;
                    *field += change;
                    if !(0..i64::from(u32::MAX)).contains(field) {
                        return None;
                    }
                    count += 1;
                }
                if !matches!(count, 1 | 4 | 5) {
                    return None;
                }
                let [col, source, original_line, original_col, name] = running.map(|v| v as u32);
                if count >= 4 {
                    raw.sources.get(source as usize)?;
                }
                if count == 5 {
                    raw.names.get(name as usize)?;
                }
                segments.push(Segment {
                    generated: (line as u32, col),
                    source: (count >= 4).then_some(source),
                    line: original_line,
                    column: original_col,
                    name: (count == 5).then_some(name),
                });
            }
        }
        // Decode in wire order before ordering positions for binary search.
        // Stable sorting preserves precedence at identical positions.
        segments.sort_by_key(|s| s.generated);
        Some(Self { raw, segments })
    }

    pub(super) fn stripped(&self) -> Option<Vec<u8>> {
        serde_json::to_vec(&self.raw).ok()
    }

    pub(super) fn lookup(&self, line: u32, column: u32) -> Option<(String, Option<&str>)> {
        let pos = (line.checked_sub(1)?, column.checked_sub(1)?);
        let end = self.segments.partition_point(|s| s.generated <= pos);
        let segment = self.segments.get(end.checked_sub(1)?)?;
        if segment.generated.0 != pos.0 {
            return None;
        }
        let source = self.raw.sources.get(segment.source? as usize)?;
        if source.is_empty() {
            return None;
        }
        let root = self.raw.source_root.as_deref().unwrap_or_default();
        let slash = if root.is_empty() || root.ends_with('/') {
            ""
        } else {
            "/"
        };
        let name = segment
            .name
            .and_then(|i| self.raw.names.get(i as usize))
            .map(String::as_str)
            .filter(|s| !s.is_empty());
        Some((
            format!(
                "{root}{slash}{source}:{}:{}",
                segment.line + 1,
                segment.column + 1
            ),
            name,
        ))
    }
}
