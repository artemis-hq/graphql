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

/// Compare a dotted path string against `PathSegment`s without allocating.
pub(crate) fn matches_segments(path: &str, segs: &[PathSegment]) -> bool {
    if path.is_empty() {
        return segs.is_empty();
    }
    let mut iter = path.split('.');
    for seg in segs {
        let Some(s) = iter.next() else {
            return false;
        };
        let ok = if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
            match s.parse::<usize>() {
                Ok(i) => matches!(seg, PathSegment::Index(n) if *n == i),
                Err(_) => matches!(seg, PathSegment::Field(f) if f == s),
            }
        } else {
            matches!(seg, PathSegment::Field(f) if f == s)
        };
        if !ok {
            return false;
        }
    }
    iter.next().is_none()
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

/// Follow `path` from `root` without allocating; returns `None` if any step fails.
pub(crate) fn lookup_fast<'v>(root: &'v Value, path: &str) -> Option<&'v Value> {
    if path.is_empty() {
        return Some(root);
    }
    let mut current = root;
    for seg in path.split('.') {
        let index = if !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_digit()) {
            seg.parse::<usize>().ok()
        } else {
            None
        };
        current = match (index, current) {
            (None, Value::Object(map)) => map.get(seg)?,
            (Some(n), Value::List(items)) => items.get(n)?,
            _ => return None,
        };
    }
    Some(current)
}

/// Follow `path` from `root` without allocating on the happy path.
pub(crate) fn lookup<'v>(root: &'v Value, path: &str) -> Result<&'v Value, PathError> {
    if path.is_empty() {
        return Ok(root);
    }
    let mut current = root;
    for (i, seg) in path.split('.').enumerate() {
        let index = if !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_digit()) {
            seg.parse::<usize>().ok()
        } else {
            None
        };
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
