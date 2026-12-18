//! Decoding GraphQL responses from JSON (what a transport sent) back into
//! [`Response`]s, so responses received over HTTP, SSE, multipart or
//! WebSocket get the same assertions as in-process ones.
//!
//! The inverse of [`Response::to_json_string`](artemis_core::ExecutionResponse::to_json_string):
//! decoding its output gives back an equal response. Uses `artemis-core`'s
//! JSON decoder (no serde).

use std::borrow::Cow;

use artemis_core::incremental::{
    CompletedResult, IncrementalParts, IncrementalResult, PendingResult,
};
use artemis_core::json::{self, DEFAULT_MAX_NESTING, TopLevel};
use artemis_core::{GraphQLError, OrderedMap, PathSegment, SourceLocation, Value};
use artemis_server::Response;

/// Decode a JSON response (`{"data", "errors", "extensions"}`, plus the
/// incremental delivery fields `pending`, `incremental`, `completed`,
/// `hasNext`).
///
/// ```
/// let r = artemis_test::decode::response_from_json(
///     r#"{"errors":[{"message":"boom","path":["a",0]}],"data":{"a":[null]}}"#,
/// )
/// .unwrap();
/// assert_eq!(r.errors[0].message, "boom");
/// assert_eq!(r.errors[0].path.len(), 2);
/// ```
pub fn response_from_json(json: &str) -> Result<Response, String> {
    if let Ok(response) = decode_response_fast(json) {
        return Ok(response);
    }
    response_from_json_slow(json)
}

#[cold]
#[inline(never)]
fn response_from_json_slow(json: &str) -> Result<Response, String> {
    let mut data = None;
    let mut errs = None;
    let mut extensions = None;
    let mut has_next = None;
    let mut pending = None;
    let mut incremental = None;
    let mut completed = None;
    let mut unexpected: Option<String> = None;

    let top = json::parse_object_members(json.as_bytes(), |key, value| match key {
        "data" => data = Some(value),
        "errors" => errs = Some(value),
        "extensions" => extensions = Some(value),
        "hasNext" => has_next = Some(value),
        "pending" => pending = Some(value),
        "incremental" => incremental = Some(value),
        "completed" => completed = Some(value),
        other => {
            if unexpected.is_none() {
                unexpected = Some(other.to_owned());
            }
        }
    })
    .map_err(|e| format!("not JSON ({e})"))?;

    if !matches!(top, TopLevel::Object) {
        return Err("a response must be a JSON object".to_owned());
    }
    finish_response(
        Members {
            data,
            errors: errs,
            extensions,
            has_next,
            pending,
            incremental,
            completed,
        },
        unexpected,
    )
}

/// Decode a response from its JSON value (see [`response_from_json`]).
pub fn response_from_value(value: Value) -> Result<Response, String> {
    let Value::Object(obj) = value else {
        return Err("a response must be a JSON object".to_owned());
    };
    let mut data = None;
    let mut errs = None;
    let mut extensions = None;
    let mut has_next = None;
    let mut pending = None;
    let mut incremental = None;
    let mut completed = None;
    let mut unexpected = None;
    for (k, v) in obj {
        match k.as_str() {
            "data" => data = Some(v),
            "errors" => errs = Some(v),
            "extensions" => extensions = Some(v),
            "hasNext" => has_next = Some(v),
            "pending" => pending = Some(v),
            "incremental" => incremental = Some(v),
            "completed" => completed = Some(v),
            _ => {
                if unexpected.is_none() {
                    unexpected = Some(k);
                }
            }
        }
    }
    finish_response(
        Members {
            data,
            errors: errs,
            extensions,
            has_next,
            pending,
            incremental,
            completed,
        },
        unexpected,
    )
}

/// The members of a response object, as decoded.
struct Members {
    data: Option<Value>,
    errors: Option<Value>,
    extensions: Option<Value>,
    has_next: Option<Value>,
    pending: Option<Value>,
    incremental: Option<Value>,
    completed: Option<Value>,
}

/// The checks both decoders share, in the order PR #46 made them: `errors`
/// and `extensions` are decoded before an unexpected key is reported
/// (`unexpected`: the first, in document order).
fn finish_response(members: Members, unexpected: Option<String>) -> Result<Response, String> {
    let Members {
        data,
        errors: errs,
        extensions,
        has_next,
        pending,
        incremental,
        completed,
    } = members;
    let errors = match errs {
        None => Vec::new(),
        Some(v) => errors(v, "errors")?,
    };
    let extensions = match extensions {
        None => OrderedMap::new(),
        Some(Value::Object(m)) => m,
        Some(_) => return Err("`extensions` must be an object".to_owned()),
    };
    if let Some(key) = unexpected {
        return Err(format!("unexpected response key `{key}`"));
    }
    let mut response = Response::new(data, errors);
    response.extensions = extensions;
    if has_next.is_none() && (pending.is_some() || incremental.is_some() || completed.is_some()) {
        return Err("incremental delivery fields without `hasNext`".to_owned());
    }
    if let Some(has_next) = has_next {
        let Value::Boolean(has_next) = has_next else {
            return Err("`hasNext` must be a boolean".to_owned());
        };
        response.incremental = Some(Box::new(IncrementalParts {
            pending: list(pending, "pending")?
                .into_iter()
                .map(pending_result)
                .collect::<Result<_, _>>()?,
            incremental: list(incremental, "incremental")?
                .into_iter()
                .map(incremental_result)
                .collect::<Result<_, _>>()?,
            completed: list(completed, "completed")?
                .into_iter()
                .map(completed_result)
                .collect::<Result<_, _>>()?,
            has_next,
        }));
    }
    Ok(response)
}

/// Decode one GraphQL error (`{"message", "locations", "path",
/// "extensions"}`).
pub fn error_from_value(value: Value) -> Result<GraphQLError, String> {
    let Value::Object(obj) = value else {
        return Err("an error must be an object".to_owned());
    };
    let mut message = None;
    let mut locations = None;
    let mut err_path = None;
    let mut extensions = None;
    let mut unexpected = None;
    for (k, v) in obj {
        match k.as_str() {
            "message" => message = Some(v),
            "locations" => locations = Some(v),
            "path" => err_path = Some(v),
            "extensions" => extensions = Some(v),
            _ => {
                if unexpected.is_none() {
                    unexpected = Some(k);
                }
            }
        }
    }
    let Some(Value::String(message)) = message else {
        return Err("an error needs a string `message`".to_owned());
    };
    let mut error = GraphQLError::new(message);
    if let Some(locations) = locations {
        for loc in list(Some(locations), "locations")? {
            let (Some(line), Some(column)) =
                (usize_field(&loc, "line"), usize_field(&loc, "column"))
            else {
                return Err(format!("invalid location {}", loc.to_json_string()));
            };
            error.locations.push(SourceLocation::new(line, column));
        }
    }
    if let Some(p) = err_path {
        error.path = path(p)?;
    }
    match extensions {
        None => {}
        Some(Value::Object(m)) => error.extensions = m,
        Some(_) => return Err("error `extensions` must be an object".to_owned()),
    }
    if let Some(key) = unexpected {
        return Err(format!("unexpected error key `{key}`"));
    }
    Ok(error)
}

fn usize_field(v: &Value, name: &str) -> Option<usize> {
    match v.as_object()?.get(name)? {
        Value::Int(n) => usize::try_from(*n).ok(),
        _ => None,
    }
}

fn list(v: Option<Value>, what: &str) -> Result<Vec<Value>, String> {
    match v {
        None => Ok(Vec::new()),
        Some(Value::List(items)) => Ok(items),
        Some(_) => Err(format!("`{what}` must be a list")),
    }
}

fn errors(v: Value, what: &str) -> Result<Vec<GraphQLError>, String> {
    list(Some(v), what)?
        .into_iter()
        .map(error_from_value)
        .collect()
}

fn path(v: Value) -> Result<Vec<PathSegment>, String> {
    list(Some(v), "path")?
        .into_iter()
        .map(|s| match s {
            Value::String(f) => Ok(PathSegment::Field(f)),
            Value::Int(n) => usize::try_from(n)
                .map(PathSegment::Index)
                .map_err(|_| format!("invalid path index {n}")),
            other => Err(format!("invalid path segment {}", other.to_json_string())),
        })
        .collect()
}

fn take_obj(v: Value, what: &str) -> Result<OrderedMap<String, Value>, String> {
    match v {
        Value::Object(m) => Ok(m),
        _ => Err(format!("a `{what}` entry must be an object")),
    }
}

fn pending_result(v: Value) -> Result<PendingResult, String> {
    let obj = take_obj(v, "pending")?;
    let mut id = None;
    let mut p = None;
    let mut label = None;
    for (k, val) in obj {
        match k.as_str() {
            "id" => id = Some(val),
            "path" => p = Some(val),
            "label" => label = Some(val),
            _ => {}
        }
    }
    let Some(Value::String(id)) = id else {
        return Err("a `pending` entry needs a string `id`".to_owned());
    };
    let path = match p {
        None => Vec::new(),
        Some(v) => path(v)?,
    };
    let label = match label {
        None => None,
        Some(Value::String(l)) => Some(l),
        Some(_) => return Err("a `pending` label must be a string".to_owned()),
    };
    Ok(PendingResult { id, path, label })
}

fn incremental_result(v: Value) -> Result<IncrementalResult, String> {
    let obj = take_obj(v, "incremental")?;
    let mut id = None;
    let mut errs = None;
    let mut items = None;
    let mut data = None;
    let mut sub_path = None;
    for (k, val) in obj {
        match k.as_str() {
            "id" => id = Some(val),
            "errors" => errs = Some(val),
            "items" => items = Some(val),
            "data" => data = Some(val),
            "subPath" => sub_path = Some(val),
            _ => {}
        }
    }
    let Some(Value::String(id)) = id else {
        return Err("an `incremental` entry needs a string `id`".to_owned());
    };
    let errors = match errs {
        None => Vec::new(),
        Some(v) => errors(v, "errors")?,
    };
    if let Some(items) = items {
        return Ok(IncrementalResult::Stream {
            id,
            items: list(Some(items), "items")?,
            errors,
        });
    }
    let Some(data) = data else {
        return Err("an `incremental` entry needs `data` or `items`".to_owned());
    };
    let sub_path = match sub_path {
        None => Vec::new(),
        Some(p) => path(p)?,
    };
    Ok(IncrementalResult::Defer {
        id,
        data,
        sub_path,
        errors,
    })
}

fn completed_result(v: Value) -> Result<CompletedResult, String> {
    let obj = take_obj(v, "completed")?;
    let mut id = None;
    let mut errs = None;
    for (k, val) in obj {
        match k.as_str() {
            "id" => id = Some(val),
            "errors" => errs = Some(val),
            _ => {}
        }
    }
    let Some(Value::String(id)) = id else {
        return Err("a `completed` entry needs a string `id`".to_owned());
    };
    let errors = match errs {
        None => Vec::new(),
        Some(v) => errors(v, "errors")?,
    };
    Ok(CompletedResult { id, errors })
}

// ---------------------------------------------------------------------------
// Direct `&str` JSON response decoder (no redundant UTF-8 validation and no
// throwaway `OrderedMap` / `Vec<Value>` / key `String`s for response envelopes,
// errors, or incremental entries). Any malformed input or edge case (duplicate
// keys, unexpected keys, type errors) falls back to `response_from_json_slow`
// so error messages and priority remain identical.

const HINT_LEVELS: usize = 8;
const MAX_HINT: usize = 64;

fn decode_response_fast(src: &str) -> Result<Response, ()> {
    let mut dec = JsonDecoder::new(src);
    dec.skip_ws();
    let resp = dec.response_object()?;
    dec.finish()?;
    Ok(resp)
}

#[cfg(feature = "ws")]
pub(crate) enum DecodedWsOp {
    Next(Response),
    Complete,
    Error(Vec<GraphQLError>),
    Other,
}

/// Direct `&str` decoder for a `graphql-transport-ws` operation message
/// (`next`, `complete`, `error`), avoiding redundant UTF-8 validation and the
/// throwaway `payload` `OrderedMap` allocation on `next` frames. Returns `Err`
/// on malformed JSON or edge cases so the caller can fall back to the general
/// decoder for exact error messages.
#[cfg(feature = "ws")]
pub(crate) fn decode_ws_op_fast(src: &str) -> Result<(Option<String>, DecodedWsOp), ()> {
    let mut dec = JsonDecoder::new(src);
    dec.skip_ws();
    let mut id: Option<String> = None;
    let mut kind: Option<WsKind> = None;
    let mut payload_resp: Option<Response> = None;
    let mut payload_errs: Option<Vec<GraphQLError>> = None;
    let mut saw_payload = false;

    dec.object_members(|key, d| match key {
        "id" => {
            if id.is_some() {
                return Err(());
            }
            if d.peek() == Some(b'"') {
                id = Some(d.string()?);
                Ok(())
            } else {
                Err(())
            }
        }
        "type" => {
            if kind.is_some() {
                return Err(());
            }
            let s = d.string_cow()?;
            kind = Some(match s.as_ref() {
                "next" => WsKind::Next,
                "complete" => WsKind::Complete,
                "error" => WsKind::Error,
                _ => WsKind::Other,
            });
            Ok(())
        }
        "payload" => {
            if saw_payload {
                return Err(());
            }
            saw_payload = true;
            match kind {
                Some(WsKind::Next) => {
                    payload_resp = Some(d.response_object()?);
                    Ok(())
                }
                Some(WsKind::Error) => {
                    payload_errs = Some(d.error_list()?);
                    Ok(())
                }
                Some(WsKind::Complete | WsKind::Other) => d.skip_value(),
                // `payload` appeared before `type`: fall back to general path.
                None => Err(()),
            }
        }
        _ => d.skip_value(),
    })?;
    dec.finish()?;

    let op = match kind.unwrap_or(WsKind::Other) {
        WsKind::Next => DecodedWsOp::Next(payload_resp.ok_or(())?),
        WsKind::Complete => DecodedWsOp::Complete,
        WsKind::Error => DecodedWsOp::Error(payload_errs.ok_or(())?),
        WsKind::Other => DecodedWsOp::Other,
    };
    Ok((id, op))
}

#[cfg(feature = "ws")]
#[derive(Clone, Copy)]
enum WsKind {
    Next,
    Complete,
    Error,
    Other,
}

struct JsonDecoder<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
    depth_left: usize,
    lists: [u8; HINT_LEVELS],
    objects: [u8; HINT_LEVELS],
}

impl<'a> JsonDecoder<'a> {
    #[inline]
    const fn new(src: &'a str) -> Self {
        Self {
            bytes: src.as_bytes(),
            src,
            pos: 0,
            depth_left: DEFAULT_MAX_NESTING,
            lists: [0; HINT_LEVELS],
            objects: [0; HINT_LEVELS],
        }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    #[inline]
    fn skip_ws(&mut self) {
        let bytes = self.bytes;
        let mut i = self.pos;
        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
            i += 1;
        }
        self.pos = i;
    }

    #[inline]
    fn finish(&mut self) -> Result<(), ()> {
        self.skip_ws();
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(())
        }
    }

    #[inline]
    fn enter(&mut self) -> Result<(), ()> {
        if self.depth_left == 0 {
            return Err(());
        }
        self.depth_left -= 1;
        Ok(())
    }

    #[inline]
    const fn leave(&mut self) {
        self.depth_left += 1;
    }

    #[inline]
    const fn level(&self) -> usize {
        DEFAULT_MAX_NESTING - self.depth_left
    }

    #[inline]
    fn hint(hints: [u8; HINT_LEVELS], level: usize) -> usize {
        hints.get(level).map_or(0, |&h| usize::from(h))
    }

    #[inline]
    fn record(hints: &mut [u8; HINT_LEVELS], level: usize, len: usize) {
        if let Some(h) = hints.get_mut(level) {
            *h = u8::try_from(len.min(MAX_HINT)).unwrap_or(0);
        }
    }

    #[inline]
    fn expect_bytes(&mut self, lit: &[u8]) -> Result<(), ()> {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err(())
        }
    }

    #[inline]
    fn scan_string_end(&self, mut i: usize) -> usize {
        const LO: u64 = 0x0101_0101_0101_0101;
        const HI: u64 = 0x8080_8080_8080_8080;
        let bytes = self.bytes;
        while let Some(chunk) = bytes.get(i..i + 8) {
            let mut word = [0u8; 8];
            word.copy_from_slice(chunk);
            let w = u64::from_le_bytes(word);
            let ctrl = w.wrapping_sub(LO * 0x20) & !w;
            let q = w ^ (LO * u64::from(b'"'));
            let quote = q.wrapping_sub(LO) & !q;
            let bs = w ^ (LO * u64::from(b'\\'));
            let backslash = bs.wrapping_sub(LO) & !bs;
            let stops = (ctrl | quote | backslash) & HI;
            if stops != 0 {
                return i + (stops.trailing_zeros() / 8) as usize;
            }
            i += 8;
        }
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'"' || b == b'\\' || b < 0x20 {
                break;
            }
            i += 1;
        }
        i
    }

    #[inline]
    fn string_cow(&mut self) -> Result<Cow<'a, str>, ()> {
        if self.peek() != Some(b'"') {
            return Err(());
        }
        let start = self.pos + 1;
        let end = self.scan_string_end(start);
        if self.bytes.get(end) == Some(&b'"') {
            self.pos = end + 1;
            return Ok(Cow::Borrowed(&self.src[start..end]));
        }
        self.string_escaped(start, end).map(Cow::Owned)
    }

    #[inline]
    fn string(&mut self) -> Result<String, ()> {
        if self.peek() != Some(b'"') {
            return Err(());
        }
        let start = self.pos + 1;
        let end = self.scan_string_end(start);
        if self.bytes.get(end) == Some(&b'"') {
            let s = self.src[start..end].to_owned();
            self.pos = end + 1;
            return Ok(s);
        }
        self.string_escaped(start, end)
    }

    #[cold]
    fn string_escaped(&mut self, start: usize, first_stop: usize) -> Result<String, ()> {
        if self.bytes.get(first_stop) != Some(&b'\\') {
            return Err(());
        }
        let mut out = String::with_capacity(first_stop - start + 16);
        out.push_str(&self.src[start..first_stop]);
        self.pos = first_stop;
        loop {
            let run = self.pos;
            self.pos = self.scan_string_end(self.pos);
            let Some(&b) = self.bytes.get(self.pos) else {
                return Err(());
            };
            if b < 0x20 {
                return Err(());
            }
            out.push_str(&self.src[run..self.pos]);
            if b == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            self.pos += 1;
            let esc = *self.bytes.get(self.pos).ok_or(())?;
            self.pos += 1;
            match esc {
                b'"' => out.push('"'),
                b'\\' => out.push('\\'),
                b'/' => out.push('/'),
                b'b' => out.push('\u{8}'),
                b'f' => out.push('\u{c}'),
                b'n' => out.push('\n'),
                b'r' => out.push('\r'),
                b't' => out.push('\t'),
                b'u' => {
                    let first = self.hex4()?;
                    let code = match first {
                        0xD800..=0xDBFF => {
                            if !self.bytes[self.pos..].starts_with(b"\\u") {
                                return Err(());
                            }
                            self.pos += 2;
                            let second = self.hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&second) {
                                return Err(());
                            }
                            0x10000 + ((first - 0xD800) << 10) + (second - 0xDC00)
                        }
                        0xDC00..=0xDFFF => return Err(()),
                        c => c,
                    };
                    out.push(char::from_u32(code).ok_or(())?);
                }
                _ => return Err(()),
            }
        }
    }

    fn hex4(&mut self) -> Result<u32, ()> {
        let digits = self.bytes.get(self.pos..self.pos + 4).ok_or(())?;
        let mut code = 0u32;
        for &d in digits {
            let v = match d {
                b'0'..=b'9' => d - b'0',
                b'a'..=b'f' => d - b'a' + 10,
                b'A'..=b'F' => d - b'A' + 10,
                _ => return Err(()),
            };
            code = (code << 4) | u32::from(v);
        }
        self.pos += 4;
        Ok(code)
    }

    #[inline]
    fn object_members(
        &mut self,
        mut on_member: impl FnMut(&str, &mut Self) -> Result<(), ()>,
    ) -> Result<(), ()> {
        if self.peek() != Some(b'{') {
            return Err(());
        }
        self.enter()?;
        self.pos += 1;
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.leave();
            return Ok(());
        }
        loop {
            self.skip_ws();
            let key = self.string_cow()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(());
            }
            self.pos += 1;
            self.skip_ws();
            on_member(&key, self)?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    self.leave();
                    return Ok(());
                }
                _ => return Err(()),
            }
        }
    }

    #[inline]
    fn array_items<T>(
        &mut self,
        mut parse_item: impl FnMut(&mut Self) -> Result<T, ()>,
    ) -> Result<Vec<T>, ()> {
        if self.peek() != Some(b'[') {
            return Err(());
        }
        self.enter()?;
        self.pos += 1;
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            self.leave();
            return Ok(Vec::new());
        }
        let first = parse_item(self)?;
        self.skip_ws();
        match self.peek() {
            Some(b']') => {
                self.pos += 1;
                self.leave();
                return Ok(vec![first]);
            }
            Some(b',') => self.pos += 1,
            _ => return Err(()),
        }
        let mut out = Vec::with_capacity(4);
        out.push(first);
        loop {
            self.skip_ws();
            out.push(parse_item(self)?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    self.leave();
                    return Ok(out);
                }
                _ => return Err(()),
            }
        }
    }

    fn response_object(&mut self) -> Result<Response, ()> {
        let mut data: Option<Value> = None;
        let mut errs: Option<Vec<GraphQLError>> = None;
        let mut extensions: Option<OrderedMap<String, Value>> = None;
        let mut has_next: Option<bool> = None;
        let mut pending: Option<Vec<PendingResult>> = None;
        let mut incremental: Option<Vec<IncrementalResult>> = None;
        let mut completed: Option<Vec<CompletedResult>> = None;

        self.object_members(|key, d| match key {
            "data" => {
                if data.is_some() {
                    return Err(());
                }
                data = Some(d.value()?);
                Ok(())
            }
            "errors" => {
                if errs.is_some() {
                    return Err(());
                }
                errs = Some(d.error_list()?);
                Ok(())
            }
            "extensions" => {
                if extensions.is_some() {
                    return Err(());
                }
                extensions = Some(d.object_map()?);
                Ok(())
            }
            "hasNext" => {
                if has_next.is_some() {
                    return Err(());
                }
                has_next = Some(d.bool()?);
                Ok(())
            }
            "pending" => {
                if pending.is_some() {
                    return Err(());
                }
                pending = Some(d.array_items(Self::pending_entry)?);
                Ok(())
            }
            "incremental" => {
                if incremental.is_some() {
                    return Err(());
                }
                incremental = Some(d.array_items(Self::incremental_entry)?);
                Ok(())
            }
            "completed" => {
                if completed.is_some() {
                    return Err(());
                }
                completed = Some(d.array_items(Self::completed_entry)?);
                Ok(())
            }
            _ => Err(()),
        })?;

        if has_next.is_none() && (pending.is_some() || incremental.is_some() || completed.is_some())
        {
            return Err(());
        }
        let mut response = Response::new(data, errs.unwrap_or_default());
        if let Some(ext) = extensions {
            response.extensions = ext;
        }
        if let Some(has_next) = has_next {
            response.incremental = Some(Box::new(IncrementalParts {
                pending: pending.unwrap_or_default(),
                incremental: incremental.unwrap_or_default(),
                completed: completed.unwrap_or_default(),
                has_next,
            }));
        }
        Ok(response)
    }

    fn bool(&mut self) -> Result<bool, ()> {
        match self.peek() {
            Some(b't') => {
                self.expect_bytes(b"true")?;
                Ok(true)
            }
            Some(b'f') => {
                self.expect_bytes(b"false")?;
                Ok(false)
            }
            _ => Err(()),
        }
    }

    fn usize_int(&mut self) -> Result<usize, ()> {
        let Value::Int(n) = self.number()? else {
            return Err(());
        };
        usize::try_from(n).map_err(|_| ())
    }

    fn error_list(&mut self) -> Result<Vec<GraphQLError>, ()> {
        self.array_items(Self::error_entry)
    }

    fn error_entry(&mut self) -> Result<GraphQLError, ()> {
        let mut message: Option<String> = None;
        let mut locations: Option<Vec<SourceLocation>> = None;
        let mut err_path: Option<Vec<PathSegment>> = None;
        let mut extensions: Option<OrderedMap<String, Value>> = None;

        self.object_members(|key, d| match key {
            "message" => {
                if message.is_some() {
                    return Err(());
                }
                message = Some(d.string()?);
                Ok(())
            }
            "locations" => {
                if locations.is_some() {
                    return Err(());
                }
                locations = Some(d.array_items(Self::location_entry)?);
                Ok(())
            }
            "path" => {
                if err_path.is_some() {
                    return Err(());
                }
                err_path = Some(d.path_list()?);
                Ok(())
            }
            "extensions" => {
                if extensions.is_some() {
                    return Err(());
                }
                extensions = Some(d.object_map()?);
                Ok(())
            }
            _ => Err(()),
        })?;

        let mut error = GraphQLError::new(message.ok_or(())?);
        if let Some(locs) = locations {
            error.locations = locs;
        }
        if let Some(p) = err_path {
            error.path = p;
        }
        if let Some(ext) = extensions {
            error.extensions = ext;
        }
        Ok(error)
    }

    fn location_entry(&mut self) -> Result<SourceLocation, ()> {
        let mut line: Option<usize> = None;
        let mut column: Option<usize> = None;
        self.object_members(|key, d| match key {
            "line" => {
                if line.is_some() {
                    return Err(());
                }
                line = Some(d.usize_int()?);
                Ok(())
            }
            "column" => {
                if column.is_some() {
                    return Err(());
                }
                column = Some(d.usize_int()?);
                Ok(())
            }
            _ => d.skip_value(),
        })?;
        Ok(SourceLocation::new(line.ok_or(())?, column.ok_or(())?))
    }

    fn path_list(&mut self) -> Result<Vec<PathSegment>, ()> {
        self.array_items(|d| match d.peek() {
            Some(b'"') => d.string().map(PathSegment::Field),
            Some(b'-' | b'0'..=b'9') => d.usize_int().map(PathSegment::Index),
            _ => Err(()),
        })
    }

    fn pending_entry(&mut self) -> Result<PendingResult, ()> {
        let mut id: Option<String> = None;
        let mut p: Option<Vec<PathSegment>> = None;
        let mut label: Option<String> = None;
        self.object_members(|key, d| match key {
            "id" => {
                if id.is_some() {
                    return Err(());
                }
                id = Some(d.string()?);
                Ok(())
            }
            "path" => {
                if p.is_some() {
                    return Err(());
                }
                p = Some(d.path_list()?);
                Ok(())
            }
            "label" => {
                if label.is_some() {
                    return Err(());
                }
                label = Some(d.string()?);
                Ok(())
            }
            _ => Err(()),
        })?;
        Ok(PendingResult {
            id: id.ok_or(())?,
            path: p.unwrap_or_default(),
            label,
        })
    }

    fn incremental_entry(&mut self) -> Result<IncrementalResult, ()> {
        let mut id: Option<String> = None;
        let mut errs: Option<Vec<GraphQLError>> = None;
        let mut items: Option<Vec<Value>> = None;
        let mut data: Option<Value> = None;
        let mut sub_path: Option<Vec<PathSegment>> = None;
        self.object_members(|key, d| match key {
            "id" => {
                if id.is_some() {
                    return Err(());
                }
                id = Some(d.string()?);
                Ok(())
            }
            "errors" => {
                if errs.is_some() {
                    return Err(());
                }
                errs = Some(d.error_list()?);
                Ok(())
            }
            "items" => {
                if items.is_some() {
                    return Err(());
                }
                items = Some(d.array_values()?);
                Ok(())
            }
            "data" => {
                if data.is_some() {
                    return Err(());
                }
                data = Some(d.value()?);
                Ok(())
            }
            "subPath" => {
                if sub_path.is_some() {
                    return Err(());
                }
                sub_path = Some(d.path_list()?);
                Ok(())
            }
            _ => Err(()),
        })?;
        let id = id.ok_or(())?;
        let errors = errs.unwrap_or_default();
        if let Some(items) = items {
            return Ok(IncrementalResult::Stream { id, items, errors });
        }
        let data = data.ok_or(())?;
        Ok(IncrementalResult::Defer {
            id,
            data,
            sub_path: sub_path.unwrap_or_default(),
            errors,
        })
    }

    fn completed_entry(&mut self) -> Result<CompletedResult, ()> {
        let mut id: Option<String> = None;
        let mut errs: Option<Vec<GraphQLError>> = None;
        self.object_members(|key, d| match key {
            "id" => {
                if id.is_some() {
                    return Err(());
                }
                id = Some(d.string()?);
                Ok(())
            }
            "errors" => {
                if errs.is_some() {
                    return Err(());
                }
                errs = Some(d.error_list()?);
                Ok(())
            }
            _ => Err(()),
        })?;
        Ok(CompletedResult {
            id: id.ok_or(())?,
            errors: errs.unwrap_or_default(),
        })
    }

    fn value(&mut self) -> Result<Value, ()> {
        match self.peek() {
            Some(b'{') => self.object_value(),
            Some(b'[') => self.array_values().map(Value::List),
            Some(b'"') => self.string().map(Value::String),
            Some(b't') => self.expect_bytes(b"true").map(|()| Value::Boolean(true)),
            Some(b'f') => self.expect_bytes(b"false").map(|()| Value::Boolean(false)),
            Some(b'n') => self.expect_bytes(b"null").map(|()| Value::Null),
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => Err(()),
        }
    }

    fn array_values(&mut self) -> Result<Vec<Value>, ()> {
        if self.peek() != Some(b'[') {
            return Err(());
        }
        self.enter()?;
        self.pos += 1;
        let level = self.level();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            self.leave();
            Self::record(&mut self.lists, level, 0);
            return Ok(Vec::new());
        }
        let first = self.value()?;
        self.skip_ws();
        match self.peek() {
            Some(b']') => {
                self.pos += 1;
                self.leave();
                Self::record(&mut self.lists, level, 1);
                return Ok(vec![first]);
            }
            Some(b',') => self.pos += 1,
            _ => return Err(()),
        }
        let hint = Self::hint(self.lists, level);
        let mut items = Vec::with_capacity(if hint >= 2 { hint } else { 4 });
        items.push(first);
        loop {
            self.skip_ws();
            items.push(self.value()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(()),
            }
        }
        self.leave();
        Self::record(&mut self.lists, level, items.len());
        Ok(items)
    }

    #[inline]
    fn object_pair(&mut self) -> Result<(String, Value), ()> {
        let key = self.string()?;
        self.skip_ws();
        if self.peek() != Some(b':') {
            return Err(());
        }
        self.pos += 1;
        self.skip_ws();
        let val = self.value()?;
        self.skip_ws();
        Ok((key, val))
    }

    fn object_value(&mut self) -> Result<Value, ()> {
        if self.peek() != Some(b'{') {
            return Err(());
        }
        self.enter()?;
        self.pos += 1;
        let level = self.level();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.leave();
            Self::record(&mut self.objects, level, 0);
            return Ok(Value::empty_object());
        }
        let (k1, v1) = self.object_pair()?;
        match self.peek() {
            Some(b'}') => {
                self.pos += 1;
                self.leave();
                Self::record(&mut self.objects, level, 1);
                return Ok(Value::object([(k1, v1)]));
            }
            Some(b',') => self.pos += 1,
            _ => return Err(()),
        }

        self.skip_ws();
        let (k2, v2) = self.object_pair()?;
        match self.peek() {
            Some(b'}') => {
                self.pos += 1;
                self.leave();
                Self::record(&mut self.objects, level, 2);
                return Ok(Value::object([(k1, v1), (k2, v2)]));
            }
            Some(b',') => self.pos += 1,
            _ => return Err(()),
        }

        self.skip_ws();
        let (k3, v3) = self.object_pair()?;
        match self.peek() {
            Some(b'}') => {
                self.pos += 1;
                self.leave();
                Self::record(&mut self.objects, level, 3);
                return Ok(Value::object([(k1, v1), (k2, v2), (k3, v3)]));
            }
            Some(b',') => self.pos += 1,
            _ => return Err(()),
        }

        let hint = Self::hint(self.objects, level).max(4);
        let mut map = OrderedMap::with_capacity(hint);
        map.insert(k1, v1);
        map.insert(k2, v2);
        map.insert(k3, v3);
        loop {
            self.skip_ws();
            let (key, value) = self.object_pair()?;
            map.insert(key, value);
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(()),
            }
        }
        self.leave();
        Self::record(&mut self.objects, level, map.len());
        Ok(Value::Object(map))
    }

    fn object_map(&mut self) -> Result<OrderedMap<String, Value>, ()> {
        if self.peek() != Some(b'{') {
            return Err(());
        }
        self.enter()?;
        self.pos += 1;
        let level = self.level();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.leave();
            Self::record(&mut self.objects, level, 0);
            return Ok(OrderedMap::new());
        }
        let first_key = self.string()?;
        self.skip_ws();
        if self.peek() != Some(b':') {
            return Err(());
        }
        self.pos += 1;
        self.skip_ws();
        let first_val = self.value()?;
        self.skip_ws();
        match self.peek() {
            Some(b'}') => {
                self.pos += 1;
                self.leave();
                Self::record(&mut self.objects, level, 1);
                let mut map = OrderedMap::with_capacity(1);
                map.insert(first_key, first_val);
                return Ok(map);
            }
            Some(b',') => self.pos += 1,
            _ => return Err(()),
        }
        let hint = Self::hint(self.objects, level);
        let mut map = OrderedMap::with_capacity(if hint >= 2 { hint } else { 4 });
        map.insert(first_key, first_val);
        loop {
            self.skip_ws();
            let key = self.string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(());
            }
            self.pos += 1;
            self.skip_ws();
            let value = self.value()?;
            map.insert(key, value);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(()),
            }
        }
        self.leave();
        Self::record(&mut self.objects, level, map.len());
        Ok(map)
    }

    #[inline]
    fn digits(&mut self, acc: &mut u64) -> usize {
        let bytes = self.bytes;
        let start = self.pos;
        let mut i = start;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            *acc = acc
                .wrapping_mul(10)
                .wrapping_add(u64::from(bytes[i] - b'0'));
            i += 1;
        }
        self.pos = i;
        i - start
    }

    fn number(&mut self) -> Result<Value, ()> {
        let start = self.pos;
        let negative = self.peek() == Some(b'-');
        if negative {
            self.pos += 1;
        }
        let mut mantissa = 0u64;
        let digit_count = match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(());
                }
                1
            }
            Some(b'1'..=b'9') => self.digits(&mut mantissa),
            _ => return Err(()),
        };
        let mut integral = true;
        if self.peek() == Some(b'.') {
            integral = false;
            self.pos += 1;
            if self.digits(&mut mantissa) == 0 {
                return Err(());
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            integral = false;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            let mut exp = 0u64;
            if self.digits(&mut exp) == 0 {
                return Err(());
            }
        }
        if integral && digit_count <= 18 {
            let magnitude = i64::try_from(mantissa).unwrap_or(i64::MAX);
            return Ok(Value::Int(if negative { -magnitude } else { magnitude }));
        }
        let token = &self.src[start..self.pos];
        if integral && let Ok(n) = token.parse::<i64>() {
            return Ok(Value::Int(n));
        }
        let f = token.parse::<f64>().map_err(|_| ())?;
        if f.is_finite() {
            Ok(Value::Float(f))
        } else {
            Err(())
        }
    }

    fn skip_value(&mut self) -> Result<(), ()> {
        match self.peek() {
            Some(b'"') => {
                let _ = self.string_cow()?;
                Ok(())
            }
            Some(b'{') => self.object_members(|_, d| d.skip_value()),
            Some(b'[') => {
                self.enter()?;
                self.pos += 1;
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    self.leave();
                    return Ok(());
                }
                loop {
                    self.skip_ws();
                    self.skip_value()?;
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.pos += 1,
                        Some(b']') => {
                            self.pos += 1;
                            self.leave();
                            return Ok(());
                        }
                        _ => return Err(()),
                    }
                }
            }
            Some(b't') => self.expect_bytes(b"true"),
            Some(b'f') => self.expect_bytes(b"false"),
            Some(b'n') => self.expect_bytes(b"null"),
            Some(b'-' | b'0'..=b'9') => self.number().map(|_| ()),
            _ => Err(()),
        }
    }
}
