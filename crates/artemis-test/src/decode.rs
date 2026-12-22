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

/// Use the lightweight direct `&str` parser for compact responses (typical SSE,
/// WebSocket, and incremental frames) where `artemis-core`'s UTF-8 validation
/// and throwaway envelope `OrderedMap`s dominate; delegate larger payloads to
/// `artemis-core::json`, which uses internal SWAR string scanning and
/// `OrderedMap::push_unique`.
const SMALL_JSON_LIMIT: usize = 512;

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
    if json.len() <= SMALL_JSON_LIMIT
        && let Ok(resp) = ResponseParser::new(json).parse_response()
    {
        return Ok(resp);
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

/// Fast direct `&str` JSON response decoder that avoids redundant UTF-8
/// validation and intermediate `Value::Object` maps for `errors`, `pending`,
/// `incremental`, and `completed`. Falls back to `response_from_json_slow` on
/// any syntax error, schema error, duplicate envelope key, or `\u` escape so
/// diagnostics and edge-case semantics stay byte-for-byte identical.
struct ResponseParser<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
    depth_left: usize,
}

impl<'a> ResponseParser<'a> {
    const fn new(src: &'a str) -> Self {
        Self {
            bytes: src.as_bytes(),
            src,
            pos: 0,
            depth_left: DEFAULT_MAX_NESTING,
        }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    #[inline]
    fn skip_ws(&mut self) {
        while let Some(b' ' | b'\t' | b'\r' | b'\n') = self.peek() {
            self.pos += 1;
        }
    }

    #[inline]
    fn eat(&mut self, byte: u8) -> bool {
        if self.peek() == Some(byte) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_bytes(&mut self, lit: &[u8]) -> Result<(), ()> {
        if self.bytes.get(self.pos..self.pos + lit.len()) == Some(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err(())
        }
    }

    fn string_cow(&mut self) -> Result<Cow<'a, str>, ()> {
        if !self.eat(b'"') {
            return Err(());
        }
        let start = self.pos;
        let bytes = self.bytes;
        let mut i = start;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'"' {
                self.pos = i + 1;
                return Ok(Cow::Borrowed(&self.src[start..i]));
            }
            if b == b'\\' {
                self.pos = i;
                return self.string_escaped(start);
            }
            if b < 0x20 {
                return Err(());
            }
            i += 1;
        }
        Err(())
    }

    #[cold]
    fn string_escaped(&mut self, start: usize) -> Result<Cow<'a, str>, ()> {
        let mut out = String::from(&self.src[start..self.pos]);
        while let Some(&b) = self.bytes.get(self.pos) {
            match b {
                b'"' => {
                    self.pos += 1;
                    return Ok(Cow::Owned(out));
                }
                b'\\' => {
                    self.pos += 1;
                    let esc = *self.bytes.get(self.pos).ok_or(())?;
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{0008}'),
                        b'f' => out.push('\u{000C}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        _ => return Err(()),
                    }
                }
                0..=0x1F => return Err(()),
                _ => {
                    let seg_start = self.pos;
                    self.pos += 1;
                    while let Some(&c) = self.bytes.get(self.pos) {
                        if c == b'"' || c == b'\\' || c < 0x20 {
                            break;
                        }
                        self.pos += 1;
                    }
                    out.push_str(&self.src[seg_start..self.pos]);
                }
            }
        }
        Err(())
    }

    fn string_owned(&mut self) -> Result<String, ()> {
        self.string_cow().map(Cow::into_owned)
    }

    fn number(&mut self) -> Result<Value, ()> {
        let start = self.pos;
        let neg = self.eat(b'-');
        let mut acc: u64 = 0;
        let mut digits: usize;
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                digits = 1;
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(());
                }
            }
            Some(b @ b'1'..=b'9') => {
                self.pos += 1;
                acc = u64::from(b - b'0');
                digits = 1;
                let bytes = self.bytes;
                let mut i = self.pos;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    if digits < 18 {
                        acc = acc * 10 + u64::from(bytes[i] - b'0');
                    }
                    digits += 1;
                    i += 1;
                }
                self.pos = i;
            }
            _ => return Err(()),
        }
        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(());
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(());
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if !is_float {
            if digits <= 18
                && let Ok(n) = i64::try_from(acc)
            {
                return Ok(Value::Int(if neg { -n } else { n }));
            }
            if let Ok(i) = self.src[start..self.pos].parse::<i64>() {
                return Ok(Value::Int(i));
            }
        }
        let f = self.src[start..self.pos].parse::<f64>().map_err(|_| ())?;
        if f.is_finite() {
            Ok(Value::Float(f))
        } else {
            Err(())
        }
    }

    fn parse_usize(&mut self) -> Result<usize, ()> {
        match self.number()? {
            Value::Int(n) => usize::try_from(n).map_err(|_| ()),
            _ => Err(()),
        }
    }

    fn parse_bool(&mut self) -> Result<bool, ()> {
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

    fn parse_object_fields(
        &mut self,
        mut on_field: impl FnMut(&str, &mut Self) -> Result<(), ()>,
    ) -> Result<(), ()> {
        if self.depth_left == 0 || !self.eat(b'{') {
            return Err(());
        }
        self.depth_left -= 1;
        self.skip_ws();
        if self.eat(b'}') {
            self.depth_left += 1;
            return Ok(());
        }
        loop {
            self.skip_ws();
            let key = self.string_cow()?;
            self.skip_ws();
            if !self.eat(b':') {
                return Err(());
            }
            self.skip_ws();
            on_field(&key, self)?;
            self.skip_ws();
            if self.eat(b',') {
                continue;
            }
            if self.eat(b'}') {
                self.depth_left += 1;
                return Ok(());
            }
            return Err(());
        }
    }

    fn parse_array_items<T>(
        &mut self,
        mut on_item: impl FnMut(&mut Self) -> Result<T, ()>,
    ) -> Result<Vec<T>, ()> {
        if self.depth_left == 0 || !self.eat(b'[') {
            return Err(());
        }
        self.depth_left -= 1;
        self.skip_ws();
        let mut out = Vec::new();
        if self.eat(b']') {
            self.depth_left += 1;
            return Ok(out);
        }
        loop {
            self.skip_ws();
            out.push(on_item(self)?);
            self.skip_ws();
            if self.eat(b',') {
                continue;
            }
            if self.eat(b']') {
                self.depth_left += 1;
                return Ok(out);
            }
            return Err(());
        }
    }

    fn parse_value(&mut self) -> Result<Value, ()> {
        self.parse_value_with(false)
    }

    fn parse_value_with(&mut self, shared_small: bool) -> Result<Value, ()> {
        match self.peek() {
            Some(b'{') => self.parse_value_object(shared_small),
            Some(b'[') => self
                .parse_array_items(|p| p.parse_value_with(shared_small))
                .map(Value::List),
            Some(b'"') => self.string_owned().map(Value::String),
            Some(b't') => {
                self.expect_bytes(b"true")?;
                Ok(Value::Boolean(true))
            }
            Some(b'f') => {
                self.expect_bytes(b"false")?;
                Ok(Value::Boolean(false))
            }
            Some(b'n') => {
                self.expect_bytes(b"null")?;
                Ok(Value::Null)
            }
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => Err(()),
        }
    }

    fn parse_member(&mut self, shared_small: bool) -> Result<(String, Value), ()> {
        self.skip_ws();
        let k = self.string_owned()?;
        self.skip_ws();
        if !self.eat(b':') {
            return Err(());
        }
        self.skip_ws();
        let v = self.parse_value_with(shared_small)?;
        self.skip_ws();
        Ok((k, v))
    }

    fn parse_value_object(&mut self, shared_small: bool) -> Result<Value, ()> {
        if self.depth_left == 0 || !self.eat(b'{') {
            return Err(());
        }
        self.depth_left -= 1;
        self.skip_ws();
        if self.eat(b'}') {
            self.depth_left += 1;
            return Ok(Value::empty_object());
        }
        let (k1, v1) = self.parse_member(shared_small)?;
        if self.eat(b'}') {
            self.depth_left += 1;
            return Ok(if shared_small {
                Value::object([(k1, v1)])
            } else {
                let mut m = OrderedMap::with_capacity(1);
                m.insert(k1, v1);
                Value::Object(m)
            });
        }
        if !self.eat(b',') {
            return Err(());
        }
        let (k2, v2) = self.parse_member(shared_small)?;
        if self.eat(b'}') {
            self.depth_left += 1;
            return Ok(if shared_small {
                Value::object([(k1, v1), (k2, v2)])
            } else {
                let mut m = OrderedMap::with_capacity(2);
                m.insert(k1, v1);
                m.insert(k2, v2);
                Value::Object(m)
            });
        }
        if !self.eat(b',') {
            return Err(());
        }
        if shared_small {
            let (k3, v3) = self.parse_member(true)?;
            if self.eat(b'}') {
                self.depth_left += 1;
                return Ok(Value::object([(k1, v1), (k2, v2), (k3, v3)]));
            }
            if !self.eat(b',') {
                return Err(());
            }
            let mut m = OrderedMap::with_capacity(6);
            m.insert(k1, v1);
            m.insert(k2, v2);
            m.insert(k3, v3);
            return self.finish_value_object(m, true);
        }
        let mut m = OrderedMap::with_capacity(4);
        m.insert(k1, v1);
        m.insert(k2, v2);
        self.finish_value_object(m, false)
    }

    fn finish_value_object(
        &mut self,
        mut m: OrderedMap<String, Value>,
        shared_small: bool,
    ) -> Result<Value, ()> {
        loop {
            let (k, v) = self.parse_member(shared_small)?;
            m.insert(k, v);
            if self.eat(b',') {
                continue;
            }
            if self.eat(b'}') {
                self.depth_left += 1;
                return Ok(Value::Object(m));
            }
            return Err(());
        }
    }

    fn parse_map(&mut self) -> Result<OrderedMap<String, Value>, ()> {
        let Value::Object(m) = self.parse_value_object(false)? else {
            return Err(());
        };
        Ok(m)
    }

    fn parse_path(&mut self) -> Result<Vec<PathSegment>, ()> {
        self.parse_array_items(|p| match p.peek() {
            Some(b'"') => p.string_owned().map(PathSegment::Field),
            Some(b'-' | b'0'..=b'9') => p.parse_usize().map(PathSegment::Index),
            _ => Err(()),
        })
    }

    fn parse_location(&mut self) -> Result<SourceLocation, ()> {
        let mut line = None;
        let mut column = None;
        self.parse_object_fields(|key, p| match key {
            "line" => {
                line = Some(p.parse_usize()?);
                Ok(())
            }
            "column" => {
                column = Some(p.parse_usize()?);
                Ok(())
            }
            _ => {
                let _ = p.parse_value()?;
                Ok(())
            }
        })?;
        Ok(SourceLocation::new(line.ok_or(())?, column.ok_or(())?))
    }

    fn parse_error(&mut self) -> Result<GraphQLError, ()> {
        let mut message = None;
        let mut locations = None;
        let mut path = None;
        let mut extensions = None;
        self.parse_object_fields(|key, p| match key {
            "message" if message.is_none() => {
                message = Some(p.string_owned()?);
                Ok(())
            }
            "locations" if locations.is_none() => {
                locations = Some(p.parse_array_items(Self::parse_location)?);
                Ok(())
            }
            "path" if path.is_none() => {
                path = Some(p.parse_path()?);
                Ok(())
            }
            "extensions" if extensions.is_none() => {
                extensions = Some(p.parse_map()?);
                Ok(())
            }
            _ => Err(()),
        })?;
        let mut err = GraphQLError::new(message.ok_or(())?);
        if let Some(locations) = locations {
            err.locations = locations;
        }
        if let Some(path) = path {
            err.path = path;
        }
        if let Some(extensions) = extensions {
            err.extensions = extensions;
        }
        Ok(err)
    }

    fn parse_pending(&mut self) -> Result<PendingResult, ()> {
        let mut id = None;
        let mut path = None;
        let mut label = None;
        self.parse_object_fields(|key, p| match key {
            "id" if id.is_none() => {
                id = Some(p.string_owned()?);
                Ok(())
            }
            "path" if path.is_none() => {
                path = Some(p.parse_path()?);
                Ok(())
            }
            "label" if label.is_none() => {
                label = Some(p.string_owned()?);
                Ok(())
            }
            _ => Err(()),
        })?;
        Ok(PendingResult {
            id: id.ok_or(())?,
            path: path.unwrap_or_default(),
            label,
        })
    }

    fn parse_incremental_entry(&mut self) -> Result<IncrementalResult, ()> {
        let mut id = None;
        let mut items = None;
        let mut data = None;
        let mut sub_path = None;
        let mut errors = None;
        self.parse_object_fields(|key, p| match key {
            "id" if id.is_none() => {
                id = Some(p.string_owned()?);
                Ok(())
            }
            "items" if items.is_none() => {
                items = Some(p.parse_array_items(|p| p.parse_value_with(true))?);
                Ok(())
            }
            "data" if data.is_none() => {
                data = Some(p.parse_value_with(true)?);
                Ok(())
            }
            "subPath" if sub_path.is_none() => {
                sub_path = Some(p.parse_path()?);
                Ok(())
            }
            "errors" if errors.is_none() => {
                errors = Some(p.parse_array_items(Self::parse_error)?);
                Ok(())
            }
            _ => Err(()),
        })?;
        let id = id.ok_or(())?;
        let errors = errors.unwrap_or_default();
        if let Some(items) = items {
            Ok(IncrementalResult::Stream { id, items, errors })
        } else {
            Ok(IncrementalResult::Defer {
                id,
                data: data.ok_or(())?,
                sub_path: sub_path.unwrap_or_default(),
                errors,
            })
        }
    }

    fn parse_completed(&mut self) -> Result<CompletedResult, ()> {
        let mut id = None;
        let mut errors = None;
        self.parse_object_fields(|key, p| match key {
            "id" if id.is_none() => {
                id = Some(p.string_owned()?);
                Ok(())
            }
            "errors" if errors.is_none() => {
                errors = Some(p.parse_array_items(Self::parse_error)?);
                Ok(())
            }
            _ => Err(()),
        })?;
        Ok(CompletedResult {
            id: id.ok_or(())?,
            errors: errors.unwrap_or_default(),
        })
    }

    fn parse_response(&mut self) -> Result<Response, ()> {
        self.skip_ws();
        let mut data = None;
        let mut errors = None;
        let mut extensions = None;
        let mut has_next = None;
        let mut pending = None;
        let mut incremental = None;
        let mut completed = None;
        self.parse_object_fields(|key, p| match key {
            "data" if data.is_none() => {
                data = Some(p.parse_value()?);
                Ok(())
            }
            "errors" if errors.is_none() => {
                errors = Some(p.parse_array_items(Self::parse_error)?);
                Ok(())
            }
            "extensions" if extensions.is_none() => {
                extensions = Some(p.parse_map()?);
                Ok(())
            }
            "hasNext" if has_next.is_none() => {
                has_next = Some(p.parse_bool()?);
                Ok(())
            }
            "pending" if pending.is_none() => {
                pending = Some(p.parse_array_items(Self::parse_pending)?);
                Ok(())
            }
            "incremental" if incremental.is_none() => {
                incremental = Some(p.parse_array_items(Self::parse_incremental_entry)?);
                Ok(())
            }
            "completed" if completed.is_none() => {
                completed = Some(p.parse_array_items(Self::parse_completed)?);
                Ok(())
            }
            _ => Err(()),
        })?;
        self.skip_ws();
        if self.pos != self.bytes.len() {
            return Err(());
        }
        if has_next.is_none() && (pending.is_some() || incremental.is_some() || completed.is_some())
        {
            return Err(());
        }
        let mut response = Response::new(data, errors.unwrap_or_default());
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
    let mut unexpected: Option<String> = None;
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
    let mut error_path = None;
    let mut extensions = None;
    let mut unexpected = None;
    for (k, v) in obj {
        match k.as_str() {
            "message" => message = Some(v),
            "locations" => locations = Some(v),
            "path" => error_path = Some(v),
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
    if let Some(p) = error_path {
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
    let path = path(p.unwrap_or(Value::List(Vec::new())))?;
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
        return Err("a `incremental` entry needs a string `id`".to_owned());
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_and_slow_paths_agree_on_valid_and_fallback_inputs() {
        let valid_cases = [
            r#"{"data":{"a":1,"b":2,"c":3,"d":4,"nested":{"x":[true,false,null,-5,2.5,1e2]}}}"#,
            r#"{"data":{"one":1,"two":{"a":1,"b":2},"dup":{"a":1,"a":2},"min":-9223372036854775808,"max":9223372036854775807,"nz":-0}}"#,
            r#"{"data":{"escaped":"a\"b\\c\nd\te\rf"}}"#,
            r#"{"data":{"unicode":"\u0041\u00e9"}}"#,
            r#"{"data":{"dup":1},"data":{"dup":2}}"#,
            r#"{"errors":[{"message":"m","locations":[{"line":1,"column":2}],"path":["a",0],"extensions":{"code":"E"}}],"data":null}"#,
            r#"{"errors":[{"message":"m","locations":[],"locations":[{"line":2,"column":3}]}]}"#,
            r#"{"data":{"items":[]},"pending":[{"id":"0","path":["items"],"label":"l"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[{"sku":"a","stock":1},{"a":1,"b":2,"c":3},{"a":1,"b":2,"c":3,"d":4}],"extra":true}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ];
        for json in valid_cases {
            let fast = response_from_json(json).unwrap_or_else(|e| panic!("{json}: {e}"));
            let slow = response_from_json_slow(json).unwrap_or_else(|e| panic!("{json}: {e}"));
            assert_eq!(fast, slow, "{json}");
        }
        // Payload larger than `SMALL_JSON_LIMIT` delegates cleanly to `response_from_json_slow`.
        let large = format!(r#"{{"data":{{"pad":"{}"}}}}"#, "x".repeat(SMALL_JSON_LIMIT));
        assert_eq!(
            response_from_json(&large).unwrap(),
            response_from_json_slow(&large).unwrap()
        );

        let invalid_cases = [
            "[1,2,3]",
            r#"{"data":{}} trailing"#,
            r#"{"data":{},"oops":1}"#,
            r#"{"pending":[]}"#,
            r#"{"data":{"bad":01}}"#,
        ];
        for json in invalid_cases {
            assert_eq!(
                response_from_json(json).unwrap_err(),
                response_from_json_slow(json).unwrap_err(),
                "{json}"
            );
        }
    }
}
