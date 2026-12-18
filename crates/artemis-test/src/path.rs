//! Dotted paths into response values: `"products.0.sku"`.

use std::fmt;

use artemis_core::{PathSegment, Value};

/// Split a dotted path into segments: a segment of digits is a list index,
/// anything else a field name (GraphQL names never start with a digit).
/// The empty path is the root.
pub(crate) fn segments(path: &str) -> Vec<PathSegment> {
    if path.is_empty() {
        return Vec::new();
    }
    path.split('.')
        .map(|s| match s.parse::<usize>() {
            Ok(i) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => {
                PathSegment::Index(i)
            }
            _ => PathSegment::Field(s.to_owned()),
        })
        .collect()
}

/// Render path segments the way [`segments`] reads them.
pub(crate) fn render(path: &[PathSegment]) -> String {
    let mut out = String::new();
    for (i, seg) in path.iter().enumerate() {
        if i > 0 {
            out.push('.');
        }
        match seg {
            PathSegment::Field(f) => out.push_str(f),
            PathSegment::Index(n) => out.push_str(&n.to_string()),
        }
    }
    out
}

/// Why a path does not lead to a value.
#[derive(Debug, Clone, PartialEq)]
pub struct PathError {
    /// The path asked for.
    pub path: String,
    /// The prefix that did resolve.
    pub resolved: String,
    /// What was found there instead.
    pub reason: String,
}

impl fmt::Display for PathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.resolved.is_empty() {
            write!(f, "no value at `{}`: {}", self.path, self.reason)
        } else {
            write!(
                f,
                "no value at `{}`: `{}` resolved, then {}",
                self.path, self.resolved, self.reason
            )
        }
    }
}

impl std::error::Error for PathError {}

/// Parse an ASCII decimal `usize` in one pass if `seg` is non-empty and
/// consists solely of ASCII digits (matching `segments`).
#[inline]
fn parse_index(seg: &str) -> Option<usize> {
    let bytes = seg.as_bytes();
    let &first = bytes.first()?;
    if !first.is_ascii_digit() {
        return None;
    }
    let mut n = usize::from(first - b'0');
    for &b in &bytes[1..] {
        if !b.is_ascii_digit() {
            return None;
        }
        n = n.checked_mul(10)?.checked_add(usize::from(b - b'0'))?;
    }
    Some(n)
}

/// Fast-path lookup returning `Option<&Value>` in a register (no 72-byte
/// `PathError` return slot on the stack). On `None`, callers fall back to
/// [`lookup`] to build the detailed error.
pub(crate) fn lookup_fast<'v>(root: &'v Value, path: &str) -> Option<&'v Value> {
    if path.is_empty() {
        return Some(root);
    }
    let bytes = path.as_bytes();
    let mut start = 0usize;
    let mut current = root;
    loop {
        let mut end = start;
        while end < bytes.len() && bytes[end] != b'.' {
            end += 1;
        }
        let seg = &path[start..end];
        current = match current {
            Value::Object(map) => {
                if parse_index(seg).is_some() {
                    return None;
                }
                map.get(seg)?
            }
            Value::List(items) => {
                let n = parse_index(seg)?;
                items.get(n)?
            }
            _ => return None,
        };
        if end == bytes.len() {
            return Some(current);
        }
        start = end + 1;
    }
}

/// Check whether dotted `path` matches `segs` with the exact same segment
/// parsing as [`segments`], without allocating.
#[inline]
pub(crate) fn matches_segments(path: &str, segs: &[PathSegment]) -> bool {
    if path.is_empty() {
        return segs.is_empty();
    }
    let mut iter = segs.iter();
    for seg in path.split('.') {
        let Some(actual) = iter.next() else {
            return false;
        };
        let ok = if let Some(n) = parse_index(seg) {
            matches!(actual, PathSegment::Index(i) if *i == n)
        } else {
            matches!(actual, PathSegment::Field(f) if f == seg)
        };
        if !ok {
            return false;
        }
    }
    iter.next().is_none()
}

/// Follow `path` from `root` without allocating on the happy path.
pub(crate) fn lookup<'v>(root: &'v Value, path: &str) -> Result<&'v Value, PathError> {
    if path.is_empty() {
        return Ok(root);
    }
    let mut current = root;
    for (i, seg) in path.split('.').enumerate() {
        let index = parse_index(seg);
        let next = match (index, current) {
            (None, Value::Object(map)) => map.get(seg).ok_or_else(|| {
                let keys: Vec<&str> = map.keys().map(String::as_str).collect();
                format!(
                    "the object has no field `{seg}` (fields: {})",
                    keys.join(", ")
                )
            }),
            (Some(n), Value::List(items)) => items.get(n).ok_or_else(|| {
                format!(
                    "index {n} is out of bounds (the list has {} items)",
                    items.len()
                )
            }),
            (Some(n), other) => Err(format!("`{n}` cannot be applied to {}", describe(other))),
            (None, other) => Err(format!("`{seg}` cannot be applied to {}", describe(other))),
        };
        match next {
            Ok(v) => current = v,
            Err(reason) => {
                let segs = segments(path);
                return Err(PathError {
                    path: path.to_owned(),
                    resolved: render(&segs[..i]),
                    reason,
                });
            }
        }
    }
    Ok(current)
}

/// A short description of a value for messages: its kind and JSON,
/// truncated.
pub(crate) fn describe(value: &Value) -> String {
    let kind = match value {
        Value::Null => return "null".to_owned(),
        Value::Boolean(_) => "a boolean",
        Value::Int(_) => "an integer",
        Value::Float(_) => "a float",
        Value::String(_) => "a string",
        Value::Enum(_) => "an enum value",
        Value::List(_) => "a list",
        Value::Object(_) | Value::Typed(_) => "an object",
    };
    format!("{kind} {}", truncate(&value.to_json_string(), 200))
}

pub(crate) fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_owned();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… ({} bytes)", &s[..end], s.len())
}
