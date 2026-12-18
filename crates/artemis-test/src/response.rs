//! [`TestResponse`]: a response with assertions and typed extraction.

use std::fmt;

use artemis_core::json::DEFAULT_MAX_NESTING;
use artemis_core::{GraphQLError, OrderedMap, PathSegment, Value};
use artemis_server::{FromValue, FromValueRef, Response};

use crate::path::{self, PathError, describe, truncate};

/// A response (in process, or decoded from HTTP) with assertions that
/// panic with the whole response in the message, and typed extraction of
/// `data` by dotted path (`"products.0.sku"`: field names and list indices).
///
/// Every assertion returns `&Self`, so they chain:
///
/// ```
/// use artemis_server::Server;
/// use artemis_test::{ExpectedError, Tester};
///
/// let server = Server::builder()
///     .sdl("type Query { sku: String! stock(sku: String!): Int }")
///     .query("sku", |_| Ok("apollo-1"))
///     .query("stock", |ctx| {
///         let sku: String = ctx.arg("sku")?;
///         Err(artemis_server::Error::new(format!("no product {sku}")).with_code("NOT_FOUND"))
///             as artemis_server::Result<i64>
///     })
///     .build()
///     .unwrap();
/// let tester = Tester::new(server);
///
/// let response = tester.query(r#"{ sku stock(sku: "x") }"#).execute_blocking();
/// response
///     .assert_error(ExpectedError::message("no product x").path("stock").code("NOT_FOUND"))
///     .assert_data(r#"{"sku":"apollo-1","stock":null}"#);
/// let sku: String = response.get("sku");
/// assert_eq!(sku, "apollo-1");
/// ```
#[derive(Clone, PartialEq)]
pub struct TestResponse {
    response: Response,
}

impl fmt::Debug for TestResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_json_string())
    }
}

impl From<Response> for TestResponse {
    fn from(response: Response) -> Self {
        Self::new(response)
    }
}

impl TestResponse {
    /// Wrap a response.
    pub fn new(response: Response) -> Self {
        Self { response }
    }

    /// The response.
    pub fn response(&self) -> &Response {
        &self.response
    }

    /// The response, unwrapped.
    pub fn into_response(self) -> Response {
        self.response
    }

    /// The response as compact JSON (what a transport sends).
    pub fn to_json_string(&self) -> String {
        self.response.to_json_string()
    }

    /// The errors (empty when there are none).
    pub fn errors(&self) -> &[GraphQLError] {
        &self.response.errors
    }

    /// `true` unless this is a payload of an incremental response that
    /// announces more (`hasNext: true`).
    pub fn is_last(&self) -> bool {
        self.response.is_last()
    }

    /// `data`.
    ///
    /// # Panics
    ///
    /// If the response has no `data` (a request error).
    #[inline]
    #[track_caller]
    pub fn data(&self) -> &Value {
        match &self.response.data {
            Some(data) => data,
            None => self.panic_no_data(),
        }
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn panic_no_data(&self) -> ! {
        panic!(
            "the response has no `data` (a request error)\n{}",
            self.context()
        )
    }

    /// The value at `path` in `data` (`""` is `data` itself), or why there
    /// is none.
    pub fn try_get_value(&self, path: &str) -> Result<&Value, PathError> {
        match &self.response.data {
            Some(data) => path::lookup(data, path),
            None => Err(PathError {
                path: path.to_owned(),
                resolved: String::new(),
                reason: "the response has no `data` (a request error)".to_owned(),
            }),
        }
    }

    /// The value at `path` in `data`.
    ///
    /// # Panics
    ///
    /// If there is no value at `path`; the message says where the path
    /// stopped resolving and shows the response.
    #[track_caller]
    pub fn get_value(&self, path: &str) -> &Value {
        if let Some(data) = &self.response.data
            && let Some(v) = path::lookup_fast(data, path)
        {
            return v;
        }
        self.panic_missing_value(path)
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn panic_missing_value(&self, path: &str) -> ! {
        let e = self
            .try_get_value(path)
            .expect_err("lookup_fast returned None");
        panic!("{e}\n{}", self.context())
    }

    #[cold]
    #[inline(never)]
    fn format_missing_value(&self, path: &str) -> String {
        self.try_get_value(path)
            .expect_err("lookup_fast returned None")
            .to_string()
    }

    #[cold]
    #[inline(never)]
    fn format_conversion_error(
        path: &str,
        type_name: &'static str,
        err: &dyn fmt::Display,
        value: &Value,
    ) -> String {
        format!(
            "the value at `{path}` is not a `{type_name}`: {err} (it is {})",
            describe(value)
        )
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn panic_conversion_error(
        &self,
        path: &str,
        type_name: &'static str,
        err: &dyn fmt::Display,
        value: &Value,
    ) -> ! {
        panic!(
            "the value at `{path}` is not a `{type_name}`: {err} (it is {})\n{}",
            describe(value),
            self.context()
        )
    }

    /// The value at `path` in `data`, converted with [`FromValue`] (the
    /// same conversions resolvers use for arguments: `String`, `i64`,
    /// `bool`, `Option<T>`, `Vec<T>`, input objects and enums deriving
    /// them, …).
    #[inline]
    pub fn try_get<T: FromValue>(&self, path: &str) -> Result<T, String> {
        let Some(value) = self
            .response
            .data
            .as_ref()
            .and_then(|data| path::lookup_fast(data, path))
        else {
            return Err(self.format_missing_value(path));
        };
        match T::from_value(value) {
            Ok(v) => Ok(v),
            Err(e) => Err(Self::format_conversion_error(
                path,
                std::any::type_name::<T>(),
                &e,
                value,
            )),
        }
    }

    /// The value at `path` in `data`, converted with [`FromValue`].
    ///
    /// # Panics
    ///
    /// If there is no value at `path` or it does not convert to `T`.
    #[inline]
    #[track_caller]
    pub fn get<T: FromValue>(&self, path: &str) -> T {
        let value = self.get_value(path);
        match T::from_value(value) {
            Ok(v) => v,
            Err(e) => self.panic_conversion_error(path, std::any::type_name::<T>(), &e, value),
        }
    }

    /// The value at `path` in `data`, borrowed with [`FromValueRef`]
    /// (`&str`, `&[Value]`, `&Value`, …).
    ///
    /// # Panics
    ///
    /// If there is no value at `path` or it does not convert to `T`.
    #[inline]
    #[track_caller]
    pub fn get_ref<'a, T: FromValueRef<'a>>(&'a self, path: &str) -> T {
        let value = self.get_value(path);
        match T::from_value_ref(value) {
            Ok(v) => v,
            Err(e) => self.panic_conversion_error(path, std::any::type_name::<T>(), &e, value),
        }
    }

    /// Assert that there are no errors.
    ///
    /// # Panics
    ///
    /// Listing every error (message, path, code) and the response.
    #[inline]
    #[track_caller]
    pub fn assert_ok(&self) -> &Self {
        if !self.response.errors.is_empty() {
            self.panic_unexpected_errors();
        }
        self
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn panic_unexpected_errors(&self) -> ! {
        panic!(
            "expected no errors, got {}:\n{}{}",
            self.response.errors.len(),
            list_errors(&self.response.errors),
            self.context()
        )
    }

    /// Assert that this is a request error: errors and no `data` (parse,
    /// validation, operation selection or variable coercion failed).
    ///
    /// # Panics
    ///
    /// If the response has `data` or has no errors.
    #[inline]
    #[track_caller]
    pub fn assert_request_error(&self) -> &Self {
        if self.response.data.is_some() || self.response.errors.is_empty() {
            self.panic_not_request_error();
        }
        self
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn panic_not_request_error(&self) -> ! {
        panic!(
            "expected a request error (errors and no `data`)\n{}",
            self.context()
        )
    }

    /// Assert that some error matches `expected`.
    ///
    /// # Panics
    ///
    /// Saying, for every error, which parts of `expected` it failed.
    #[inline]
    #[track_caller]
    pub fn assert_error(&self, expected: ExpectedError) -> &Self {
        if self.response.errors.iter().any(|e| expected.matches(e)) {
            return self;
        }
        self.panic_missing_error(&expected)
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn panic_missing_error(&self, expected: &ExpectedError) -> ! {
        let errors = &self.response.errors;
        let mut msg = format!("expected an error {expected}\n");
        if errors.is_empty() {
            msg.push_str("but the response has no errors\n");
        } else {
            msg.push_str(&format!(
                "but none of the {} errors matched:\n",
                errors.len()
            ));
            for (i, e) in errors.iter().enumerate() {
                msg.push_str(&format!(
                    "  [{i}] {}\n      mismatched: {}\n",
                    error_line(e),
                    expected.mismatches(e).join(", ")
                ));
            }
        }
        panic!("{msg}{}", self.context());
    }

    /// Assert that the errors match `expected`, one for one, in order.
    ///
    /// # Panics
    ///
    /// On a different number of errors or the first that does not match.
    #[track_caller]
    pub fn assert_errors(&self, expected: &[ExpectedError]) -> &Self {
        let errors = &self.response.errors;
        if errors.len() != expected.len() {
            panic!(
                "expected {} errors, got {}:\n{}{}",
                expected.len(),
                errors.len(),
                list_errors(errors),
                self.context()
            );
        }
        for (i, (e, x)) in errors.iter().zip(expected).enumerate() {
            if !x.matches(e) {
                let mismatches = x.mismatches(e);
                panic!(
                    "error [{i}] does not match {x}\n  got {}\n  mismatched: {}\n{}",
                    error_line(e),
                    mismatches.join(", "),
                    self.context()
                );
            }
        }
        self
    }

    /// Assert that `data` equals the JSON `expected` (key order matters:
    /// it is the order of the selection set).
    ///
    /// # Panics
    ///
    /// If `expected` is not JSON, or `data` differs: the message shows both
    /// and the first path where they differ.
    #[track_caller]
    pub fn assert_data(&self, expected: &str) -> &Self {
        if let Some(data) = &self.response.data
            && json_eq_value(expected, data)
        {
            return self;
        }
        self.assert_data_slow(expected)
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn assert_data_slow(&self, expected: &str) -> &Self {
        let expected_value = parse_expected(expected);
        let data = self.data();
        if *data != expected_value {
            panic!(
                "`data` differs at `{}`\n  expected: {}\n    actual: {}\n{}",
                first_difference(data, &expected_value),
                expected_value.to_json_string(),
                data.to_json_string(),
                self.context()
            );
        }
        self
    }

    /// Assert that the value at `path` in `data` equals the JSON
    /// `expected`.
    ///
    /// # Panics
    ///
    /// If there is no value at `path` or it differs.
    #[track_caller]
    pub fn assert_data_at(&self, path: &str, expected: &str) -> &Self {
        if let Some(data) = &self.response.data
            && let Some(actual) = path::lookup_fast(data, path)
            && json_eq_value(expected, actual)
        {
            return self;
        }
        self.assert_data_at_slow(path, expected)
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn assert_data_at_slow(&self, path: &str, expected: &str) -> &Self {
        let expected_value = parse_expected(expected);
        let actual = self.get_value(path);
        if *actual != expected_value {
            let at = first_difference(actual, &expected_value);
            panic!(
                "the value at `{path}` differs{}\n  expected: {}\n    actual: {}\n{}",
                if at.is_empty() {
                    String::new()
                } else {
                    format!(" at `{at}` below it")
                },
                expected_value.to_json_string(),
                actual.to_json_string(),
                self.context()
            );
        }
        self
    }

    /// Assert that the whole response serialises to the JSON `expected`
    /// (compared after parsing, so whitespace does not matter; key order
    /// does).
    ///
    /// # Panics
    ///
    /// If it differs; the message shows both.
    #[track_caller]
    pub fn assert_json(&self, expected: &str) -> &Self {
        if json_eq_response(expected, &self.response) {
            return self;
        }
        self.assert_json_slow(expected)
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn assert_json_slow(&self, expected: &str) -> &Self {
        let expected_value = parse_expected(expected);
        if !response_eq_value(&self.response, &expected_value) {
            let actual = self.response.to_value();
            panic!(
                "the response differs at `{}`\n  expected: {}\n    actual: {}",
                first_difference(&actual, &expected_value),
                expected_value.to_json_string(),
                actual.to_json_string()
            );
        }
        self
    }

    fn context(&self) -> String {
        format!("response: {}", truncate(&self.to_json_string(), 4000))
    }
}

/// Zero-allocation strict RFC 8259 JSON matcher comparing an expected JSON
/// string directly against an existing [`Value`] or [`Response`].
///
/// Only returns `true` when `artemis_core::json::parse(expected)` would
/// succeed with an identical value (exact key order, no duplicate keys, same
/// nesting limit, strict numbers and escapes). On any mismatch, syntax error,
/// duplicate key, `Value::Typed`, or incremental response it returns `false`
/// so the cold fallback runs `Value::from_json` and produces the exact same
/// semantics and diagnostics.
fn json_eq_value(expected: &str, actual: &Value) -> bool {
    let mut m = JsonMatcher::new(expected);
    m.skip_ws();
    m.match_value(actual) && m.finish()
}

fn json_eq_response(expected: &str, response: &Response) -> bool {
    if response.incremental.is_some() {
        return false;
    }
    let mut m = JsonMatcher::new(expected);
    m.skip_ws();
    m.match_response(response) && m.finish()
}

struct JsonMatcher<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
    depth_left: usize,
}

impl<'a> JsonMatcher<'a> {
    #[inline]
    const fn new(src: &'a str) -> Self {
        Self {
            bytes: src.as_bytes(),
            src,
            pos: 0,
            depth_left: DEFAULT_MAX_NESTING,
        }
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
    fn finish(&mut self) -> bool {
        self.skip_ws();
        self.pos == self.bytes.len()
    }

    #[inline]
    fn expect_byte(&mut self, b: u8) -> bool {
        if self.bytes.get(self.pos) == Some(&b) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    #[inline]
    fn expect_bytes(&mut self, lit: &[u8]) -> bool {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            true
        } else {
            false
        }
    }

    #[inline]
    fn enter(&mut self) -> bool {
        if self.depth_left == 0 {
            return false;
        }
        self.depth_left -= 1;
        true
    }

    #[inline]
    const fn leave(&mut self) {
        self.depth_left += 1;
    }

    #[inline]
    fn match_str(&mut self, target: &str) -> bool {
        let bytes = self.bytes;
        if bytes.get(self.pos) != Some(&b'"') {
            return false;
        }
        let start = self.pos + 1;
        let tbytes = target.as_bytes();
        let end = start + tbytes.len();
        if end < bytes.len() && bytes[end] == b'"' {
            let slice = &bytes[start..end];
            let mut ok = true;
            for (&a, &b) in slice.iter().zip(tbytes) {
                if a != b || a < 0x20 || a == b'\\' || a == b'"' {
                    ok = false;
                    break;
                }
            }
            if ok {
                self.pos = end + 1;
                return true;
            }
        }
        self.match_str_escaped(target)
    }

    #[cold]
    fn match_str_escaped(&mut self, target: &str) -> bool {
        let bytes = self.bytes;
        let tbytes = target.as_bytes();
        let mut i = self.pos + 1; // after opening quote
        let mut ti = 0usize;
        while i < bytes.len() {
            let b = bytes[i];
            match b {
                b'"' => {
                    if ti == tbytes.len() {
                        self.pos = i + 1;
                        return true;
                    }
                    return false;
                }
                b'\\' => {
                    i += 1;
                    if i >= bytes.len() {
                        return false;
                    }
                    let esc = bytes[i];
                    i += 1;
                    let ch = match esc {
                        b'"' => '"',
                        b'\\' => '\\',
                        b'/' => '/',
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => {
                            let Some(code) = Self::hex4(bytes, &mut i) else {
                                return false;
                            };
                            let cp = match code {
                                0xD800..=0xDBFF => {
                                    if !bytes[i..].starts_with(b"\\u") {
                                        return false;
                                    }
                                    i += 2;
                                    let Some(low) = Self::hex4(bytes, &mut i) else {
                                        return false;
                                    };
                                    if !(0xDC00..=0xDFFF).contains(&low) {
                                        return false;
                                    }
                                    0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00)
                                }
                                0xDC00..=0xDFFF => return false,
                                c => c,
                            };
                            let Some(c) = char::from_u32(cp) else {
                                return false;
                            };
                            c
                        }
                        _ => return false,
                    };
                    let mut buf = [0u8; 4];
                    let encoded = ch.encode_utf8(&mut buf).as_bytes();
                    if !tbytes[ti..].starts_with(encoded) {
                        return false;
                    }
                    ti += encoded.len();
                }
                0..=0x1F => return false,
                _ => {
                    if tbytes.get(ti) != Some(&b) {
                        return false;
                    }
                    ti += 1;
                    i += 1;
                }
            }
        }
        false
    }

    fn hex4(bytes: &[u8], i: &mut usize) -> Option<u32> {
        let digits = bytes.get(*i..*i + 4)?;
        let mut code = 0u32;
        for &d in digits {
            let v = match d {
                b'0'..=b'9' => d - b'0',
                b'a'..=b'f' => d - b'a' + 10,
                b'A'..=b'F' => d - b'A' + 10,
                _ => return None,
            };
            code = (code << 4) | u32::from(v);
        }
        *i += 4;
        Some(code)
    }

    #[inline]
    fn match_int(&mut self, expected: i64) -> bool {
        let bytes = self.bytes;
        let start = self.pos;
        let mut i = start;
        let negative = bytes.get(i) == Some(&b'-');
        if negative {
            i += 1;
        }
        let mut acc = 0u64;
        let digit_count = match bytes.get(i) {
            Some(&b'0') => {
                i += 1;
                if matches!(bytes.get(i), Some(b'0'..=b'9')) {
                    return false;
                }
                1
            }
            Some(&d @ b'1'..=b'9') => {
                acc = u64::from(d - b'0');
                i += 1;
                let digits_start = i - 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    acc = acc
                        .wrapping_mul(10)
                        .wrapping_add(u64::from(bytes[i] - b'0'));
                    i += 1;
                }
                i - digits_start
            }
            _ => return false,
        };
        // A fraction or exponent produces `Value::Float`, never `Value::Int`.
        if matches!(bytes.get(i), Some(b'.' | b'e' | b'E')) {
            return false;
        }
        let parsed = if digit_count <= 18 {
            let magnitude = i64::try_from(acc).unwrap_or(i64::MAX);
            if negative { -magnitude } else { magnitude }
        } else {
            let Ok(n) = self.src[start..i].parse::<i64>() else {
                return false;
            };
            n
        };
        if parsed == expected {
            self.pos = i;
            true
        } else {
            false
        }
    }

    #[cold]
    fn match_float(&mut self, expected: f64) -> bool {
        let bytes = self.bytes;
        let start = self.pos;
        let mut i = start;
        if bytes.get(i) == Some(&b'-') {
            i += 1;
        }
        match bytes.get(i) {
            Some(&b'0') => {
                i += 1;
                if matches!(bytes.get(i), Some(b'0'..=b'9')) {
                    return false;
                }
            }
            Some(b'1'..=b'9') => {
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            _ => return false,
        }
        let mut integral = true;
        if bytes.get(i) == Some(&b'.') {
            integral = false;
            i += 1;
            let frac_start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i == frac_start {
                return false;
            }
        }
        if matches!(bytes.get(i), Some(b'e' | b'E')) {
            integral = false;
            i += 1;
            if matches!(bytes.get(i), Some(b'+' | b'-')) {
                i += 1;
            }
            let exp_start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i == exp_start {
                return false;
            }
        }
        let token = &self.src[start..i];
        // An integral number fitting `i64` decodes as `Value::Int`, not `Float`.
        if integral && token.parse::<i64>().is_ok() {
            return false;
        }
        let Ok(f) = token.parse::<f64>() else {
            return false;
        };
        #[allow(clippy::float_cmp)]
        if f.is_finite() && f == expected {
            self.pos = i;
            true
        } else {
            false
        }
    }

    #[inline]
    fn match_value(&mut self, value: &Value) -> bool {
        match value {
            Value::Null => self.expect_bytes(b"null"),
            Value::Boolean(true) => self.expect_bytes(b"true"),
            Value::Boolean(false) => self.expect_bytes(b"false"),
            Value::Int(n) => self.match_int(*n),
            Value::Float(f) => self.match_float(*f),
            Value::String(s) => self.match_str(s),
            Value::List(items) => self.match_list(items),
            Value::Object(map) => self.match_object(map),
            Value::Enum(_) | Value::Typed(_) => false,
        }
    }

    fn match_list(&mut self, items: &[Value]) -> bool {
        if !self.expect_byte(b'[') || !self.enter() {
            return false;
        }
        self.skip_ws();
        if items.is_empty() {
            let ok = self.expect_byte(b']');
            self.leave();
            return ok;
        }
        for (i, item) in items.iter().enumerate() {
            if i > 0 {
                self.skip_ws();
                if !self.expect_byte(b',') {
                    return false;
                }
                self.skip_ws();
            }
            if !self.match_value(item) {
                return false;
            }
        }
        self.skip_ws();
        if !self.expect_byte(b']') {
            return false;
        }
        self.leave();
        true
    }

    fn match_object(&mut self, map: &OrderedMap<String, Value>) -> bool {
        if !self.expect_byte(b'{') || !self.enter() {
            return false;
        }
        self.skip_ws();
        if map.is_empty() {
            let ok = self.expect_byte(b'}');
            self.leave();
            return ok;
        }
        if let Some(slice) = map.try_as_slice() {
            for (i, (k, v)) in slice.iter().enumerate() {
                if i > 0 {
                    self.skip_ws();
                    if !self.expect_byte(b',') {
                        return false;
                    }
                    self.skip_ws();
                }
                if !self.match_str(k) {
                    return false;
                }
                self.skip_ws();
                if !self.expect_byte(b':') {
                    return false;
                }
                self.skip_ws();
                if !self.match_value(v) {
                    return false;
                }
            }
        } else {
            for (i, (k, v)) in map.iter().enumerate() {
                if i > 0 {
                    self.skip_ws();
                    if !self.expect_byte(b',') {
                        return false;
                    }
                    self.skip_ws();
                }
                if !self.match_str(k) {
                    return false;
                }
                self.skip_ws();
                if !self.expect_byte(b':') {
                    return false;
                }
                self.skip_ws();
                if !self.match_value(v) {
                    return false;
                }
            }
        }
        self.skip_ws();
        if !self.expect_byte(b'}') {
            return false;
        }
        self.leave();
        true
    }

    fn match_field_prefix(&mut self, first: &mut bool, name: &str) -> bool {
        if !*first {
            self.skip_ws();
            if !self.expect_byte(b',') {
                return false;
            }
            self.skip_ws();
        }
        *first = false;
        if !self.match_str(name) {
            return false;
        }
        self.skip_ws();
        if !self.expect_byte(b':') {
            return false;
        }
        self.skip_ws();
        true
    }

    fn match_response(&mut self, response: &Response) -> bool {
        if !self.expect_byte(b'{') || !self.enter() {
            return false;
        }
        self.skip_ws();
        let mut first = true;
        if !response.errors.is_empty()
            && (!self.match_field_prefix(&mut first, "errors")
                || !self.match_errors(&response.errors))
        {
            return false;
        }
        if let Some(data) = &response.data
            && (!self.match_field_prefix(&mut first, "data") || !self.match_value(data))
        {
            return false;
        }
        if !response.extensions.is_empty()
            && (!self.match_field_prefix(&mut first, "extensions")
                || !self.match_object(&response.extensions))
        {
            return false;
        }
        self.skip_ws();
        if !self.expect_byte(b'}') {
            return false;
        }
        self.leave();
        true
    }

    fn match_errors(&mut self, errors: &[GraphQLError]) -> bool {
        if !self.expect_byte(b'[') || !self.enter() {
            return false;
        }
        self.skip_ws();
        for (i, e) in errors.iter().enumerate() {
            if i > 0 {
                self.skip_ws();
                if !self.expect_byte(b',') {
                    return false;
                }
                self.skip_ws();
            }
            if !self.match_error(e) {
                return false;
            }
        }
        self.skip_ws();
        if !self.expect_byte(b']') {
            return false;
        }
        self.leave();
        true
    }

    fn match_error(&mut self, error: &GraphQLError) -> bool {
        if !self.expect_byte(b'{') || !self.enter() {
            return false;
        }
        self.skip_ws();
        let mut first = true;
        if !self.match_field_prefix(&mut first, "message") || !self.match_str(&error.message) {
            return false;
        }
        if !error.locations.is_empty() {
            if !self.match_field_prefix(&mut first, "locations")
                || !self.expect_byte(b'[')
                || !self.enter()
            {
                return false;
            }
            self.skip_ws();
            for (i, loc) in error.locations.iter().enumerate() {
                if i > 0 {
                    self.skip_ws();
                    if !self.expect_byte(b',') {
                        return false;
                    }
                    self.skip_ws();
                }
                if !self.expect_byte(b'{') || !self.enter() {
                    return false;
                }
                self.skip_ws();
                let mut lf = true;
                let line = i64::try_from(loc.line).unwrap_or(i64::MAX);
                let col = i64::try_from(loc.column).unwrap_or(i64::MAX);
                if !self.match_field_prefix(&mut lf, "line")
                    || !self.match_int(line)
                    || !self.match_field_prefix(&mut lf, "column")
                    || !self.match_int(col)
                {
                    return false;
                }
                self.skip_ws();
                if !self.expect_byte(b'}') {
                    return false;
                }
                self.leave();
            }
            self.skip_ws();
            if !self.expect_byte(b']') {
                return false;
            }
            self.leave();
        }
        if !error.path.is_empty() {
            if !self.match_field_prefix(&mut first, "path")
                || !self.expect_byte(b'[')
                || !self.enter()
            {
                return false;
            }
            self.skip_ws();
            for (i, seg) in error.path.iter().enumerate() {
                if i > 0 {
                    self.skip_ws();
                    if !self.expect_byte(b',') {
                        return false;
                    }
                    self.skip_ws();
                }
                let ok = match seg {
                    PathSegment::Field(name) => self.match_str(name),
                    PathSegment::Index(idx) => {
                        self.match_int(i64::try_from(*idx).unwrap_or(i64::MAX))
                    }
                };
                if !ok {
                    return false;
                }
            }
            self.skip_ws();
            if !self.expect_byte(b']') {
                return false;
            }
            self.leave();
        }
        if !error.extensions.is_empty()
            && (!self.match_field_prefix(&mut first, "extensions")
                || !self.match_object(&error.extensions))
        {
            return false;
        }
        self.skip_ws();
        if !self.expect_byte(b'}') {
            return false;
        }
        self.leave();
        true
    }
}

/// Compare `response` against a JSON [`Value`] with the exact key order and
/// values of [`Response::to_value`], without cloning `data`, `errors` or
/// `extensions` on the passing path.
fn response_eq_value(response: &Response, expected: &Value) -> bool {
    if response.incremental.is_some() {
        return response.to_value() == *expected;
    }
    let Value::Object(map) = expected else {
        return false;
    };
    let mut iter = map.iter();
    if !response.errors.is_empty() {
        let Some((k, Value::List(list))) = iter.next() else {
            return false;
        };
        if k != "errors"
            || list.len() != response.errors.len()
            || !response
                .errors
                .iter()
                .zip(list)
                .all(|(e, v)| error_eq_value(e, v))
        {
            return false;
        }
    }
    if let Some(data) = &response.data {
        let Some((k, v)) = iter.next() else {
            return false;
        };
        if k != "data" || v != data {
            return false;
        }
    }
    if !response.extensions.is_empty() {
        let Some((k, Value::Object(ext))) = iter.next() else {
            return false;
        };
        if k != "extensions" || *ext != response.extensions {
            return false;
        }
    }
    iter.next().is_none()
}

fn error_eq_value(error: &GraphQLError, expected: &Value) -> bool {
    let Value::Object(map) = expected else {
        return false;
    };
    let mut iter = map.iter();
    let Some((k, Value::String(msg))) = iter.next() else {
        return false;
    };
    if k != "message" || *msg != error.message {
        return false;
    }
    if !error.locations.is_empty() {
        let Some((k, Value::List(locs))) = iter.next() else {
            return false;
        };
        if k != "locations" || locs.len() != error.locations.len() {
            return false;
        }
        for (loc, v) in error.locations.iter().zip(locs) {
            let Value::Object(m) = v else {
                return false;
            };
            let mut l_iter = m.iter();
            let expected_line = i64::try_from(loc.line).unwrap_or(i64::MAX);
            let expected_col = i64::try_from(loc.column).unwrap_or(i64::MAX);
            if !matches!(l_iter.next(), Some((lk, Value::Int(lv))) if lk == "line" && *lv == expected_line)
                || !matches!(l_iter.next(), Some((ck, Value::Int(cv))) if ck == "column" && *cv == expected_col)
                || l_iter.next().is_some()
            {
                return false;
            }
        }
    }
    if !error.path.is_empty() {
        let Some((k, Value::List(segs))) = iter.next() else {
            return false;
        };
        if k != "path" || segs.len() != error.path.len() {
            return false;
        }
        for (seg, v) in error.path.iter().zip(segs) {
            let ok = match (seg, v) {
                (PathSegment::Field(name), Value::String(s)) => name == s,
                (PathSegment::Index(idx), Value::Int(n)) => {
                    i64::try_from(*idx).unwrap_or(i64::MAX) == *n
                }
                _ => false,
            };
            if !ok {
                return false;
            }
        }
    }
    if !error.extensions.is_empty() {
        let Some((k, Value::Object(ext))) = iter.next() else {
            return false;
        };
        if k != "extensions" || *ext != error.extensions {
            return false;
        }
    }
    iter.next().is_none()
}

#[track_caller]
fn parse_expected(expected: &str) -> Value {
    match Value::from_json(expected) {
        Ok(v) => v,
        Err(e) => panic!("the expected value is not JSON ({e}): {expected}"),
    }
}

/// The first path (dotted) where `a` and `b` differ; empty if they differ
/// at the root.
fn first_difference(a: &Value, b: &Value) -> String {
    fn walk(a: &Value, b: &Value, at: &mut Vec<PathSegment>) -> bool {
        match (a, b) {
            (Value::Object(x), Value::Object(y)) => {
                if x.len() != y.len() || x.keys().zip(y.keys()).any(|(k, l)| k != l) {
                    return true;
                }
                for ((k, v), (_, w)) in x.iter().zip(y.iter()) {
                    if v != w {
                        at.push(PathSegment::Field(k.clone()));
                        return walk(v, w, at);
                    }
                }
                false
            }
            (Value::List(x), Value::List(y)) if x.len() == y.len() => {
                for (i, (v, w)) in x.iter().zip(y).enumerate() {
                    if v != w {
                        at.push(PathSegment::Index(i));
                        return walk(v, w, at);
                    }
                }
                false
            }
            _ => a != b,
        }
    }
    let mut at = Vec::new();
    walk(a, b, &mut at);
    path::render(&at)
}

fn list_errors(errors: &[GraphQLError]) -> String {
    let mut out = String::new();
    for (i, e) in errors.iter().enumerate() {
        out.push_str(&format!("  [{i}] {}\n", error_line(e)));
    }
    out
}

/// One error on one line: message, path, code, other extensions.
fn error_line(e: &GraphQLError) -> String {
    let mut line = format!("{:?}", e.message);
    if !e.path.is_empty() {
        line.push_str(&format!(" at `{}`", path::render(&e.path)));
    }
    if !e.extensions.is_empty() {
        line.push_str(&format!(
            " extensions {}",
            Value::Object(e.extensions.clone()).to_json_string()
        ));
    }
    line
}

/// Inline storage for short strings inside [`ExpectedError`] (messages, dotted
/// paths, error codes) so the common passing assertion allocates nothing.
const SMALL_STR_CAP: usize = 31;

#[derive(Clone)]
enum SmallStr {
    Inline { len: u8, buf: [u8; SMALL_STR_CAP] },
    Heap(String),
}

impl SmallStr {
    #[inline]
    fn from_str(s: &str) -> Self {
        let bytes = s.as_bytes();
        if bytes.len() <= SMALL_STR_CAP {
            let mut buf = [0u8; SMALL_STR_CAP];
            buf[..bytes.len()].copy_from_slice(bytes);
            #[allow(clippy::cast_possible_truncation)]
            Self::Inline {
                len: bytes.len() as u8,
                buf,
            }
        } else {
            Self::Heap(s.to_owned())
        }
    }

    #[inline]
    fn as_str(&self) -> &str {
        match self {
            Self::Inline { len, buf } => {
                std::str::from_utf8(&buf[..usize::from(*len)]).expect("stored from valid &str")
            }
            Self::Heap(s) => s.as_str(),
        }
    }
}

impl fmt::Debug for SmallStr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

/// What an expected error looks like: [`TestResponse::assert_error`] passes
/// when an error matches every part that is set.
///
/// ```
/// use artemis_test::ExpectedError;
///
/// let expected = ExpectedError::message_containing("not found").path("product").code("NOT_FOUND");
/// assert_eq!(
///     expected.to_string(),
///     r#"{message containing "not found", path `product`, code "NOT_FOUND"}"#
/// );
/// ```
#[derive(Debug, Clone, Default)]
#[must_use]
pub struct ExpectedError {
    message: Option<(SmallStr, bool)>,
    path: Option<SmallStr>,
    code: Option<SmallStr>,
    extensions: Vec<(String, Value)>,
}

impl ExpectedError {
    /// Any error.
    #[inline]
    pub fn any() -> Self {
        Self::default()
    }

    /// An error whose message is exactly `message`.
    #[inline]
    pub fn message(message: impl AsRef<str>) -> Self {
        Self {
            message: Some((SmallStr::from_str(message.as_ref()), false)),
            ..Self::default()
        }
    }

    /// An error whose message contains `fragment`.
    #[inline]
    pub fn message_containing(fragment: impl AsRef<str>) -> Self {
        Self {
            message: Some((SmallStr::from_str(fragment.as_ref()), true)),
            ..Self::default()
        }
    }

    /// … at the response path `path` (dotted: `"products.1.stock"`; `""`
    /// for an error without a path, such as a request error).
    #[inline]
    pub fn path(mut self, path: &str) -> Self {
        self.path = Some(SmallStr::from_str(path));
        self
    }

    /// … with `extensions.code` equal to `code`.
    #[inline]
    pub fn code(mut self, code: &str) -> Self {
        if self.code.is_none() && self.extensions.is_empty() {
            self.code = Some(SmallStr::from_str(code));
            self
        } else {
            self.extension("code", Value::from(code))
        }
    }

    /// … with `extensions[name]` equal to `value`.
    pub fn extension(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.extensions.push((name.into(), value.into()));
        self
    }

    /// Whether `error` satisfies every set criterion (allocates nothing).
    #[inline]
    fn matches(&self, error: &GraphQLError) -> bool {
        if let Some((m, contains)) = &self.message {
            let expected = m.as_str();
            let ok = if *contains {
                error.message.contains(expected)
            } else {
                error.message == expected
            };
            if !ok {
                return false;
            }
        }
        if let Some(p) = &self.path
            && !path::matches_segments(p.as_str(), &error.path)
        {
            return false;
        }
        if let Some(code) = &self.code
            && !matches!(error.extensions.get("code"), Some(Value::String(s)) if s == code.as_str())
        {
            return false;
        }
        self.extensions
            .iter()
            .all(|(name, value)| error.extensions.get(name.as_str()) == Some(value))
    }

    /// The parts of `self` that `error` does not satisfy (empty: it
    /// matches).
    pub fn mismatches(&self, error: &GraphQLError) -> Vec<String> {
        let mut out = Vec::new();
        if let Some((m, contains)) = &self.message {
            let expected = m.as_str();
            let ok = if *contains {
                error.message.contains(expected)
            } else {
                error.message == expected
            };
            if !ok {
                out.push("message".to_owned());
            }
        }
        if let Some(p) = &self.path
            && !path::matches_segments(p.as_str(), &error.path)
        {
            out.push("path".to_owned());
        }
        if let Some(code) = &self.code
            && !matches!(error.extensions.get("code"), Some(Value::String(s)) if s == code.as_str())
        {
            out.push("extensions.code".to_owned());
        }
        for (name, value) in &self.extensions {
            if error.extensions.get(name.as_str()) != Some(value) {
                out.push(format!("extensions.{name}"));
            }
        }
        out
    }
}

impl fmt::Display for ExpectedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut parts = Vec::new();
        match &self.message {
            Some((m, false)) => parts.push(format!("message {:?}", m.as_str())),
            Some((m, true)) => parts.push(format!("message containing {:?}", m.as_str())),
            None => {}
        }
        if let Some(p) = &self.path {
            parts.push(format!(
                "path `{}`",
                path::render(&path::segments(p.as_str()))
            ));
        }
        if let Some(code) = &self.code {
            parts.push(format!(
                "code {}",
                Value::from(code.as_str()).to_json_string()
            ));
        }
        for (name, value) in &self.extensions {
            if name == "code" {
                parts.push(format!("code {}", value.to_json_string()));
            } else {
                parts.push(format!("extensions.{name} {}", value.to_json_string()));
            }
        }
        if parts.is_empty() {
            f.write_str("{any}")
        } else {
            write!(f, "{{{}}}", parts.join(", "))
        }
    }
}

#[cfg(test)]
mod tests {
    use artemis_core::{GraphQLError, OrderedMap, PathSegment, Value};
    use artemis_server::Response;

    use super::{ExpectedError, TestResponse, json_eq_value};

    #[test]
    fn json_matcher_handles_escapes_numbers_and_edge_cases() {
        let obj = Value::object([
            ("s", Value::from("a\"b\\c\n\t\u{1F600}")),
            ("z", Value::Int(0)),
            ("neg", Value::Int(-42)),
            ("f", Value::Float(1.5)),
            ("b", Value::Boolean(true)),
            ("n", Value::Null),
            ("list", Value::List(vec![Value::Int(1), Value::Int(2)])),
        ]);
        assert!(json_eq_value(
            r#" { "s" : "a\"b\\c\n\t\uD83D\uDE00" , "z": -0, "neg": -42, "f": 1.5, "b": true, "n": null, "list": [ 1 , 2 ] } "#,
            &obj
        ));
        // Int vs Float mismatch.
        assert!(!json_eq_value("1.0", &Value::Int(1)));
        assert!(!json_eq_value("1", &Value::Float(1.0)));
        // Invalid JSON syntax must return false so fallback reports syntax error.
        assert!(!json_eq_value("01", &Value::Int(1)));
        assert!(!json_eq_value("\"a\nb\"", &Value::from("a\nb")));
        assert!(!json_eq_value("\"\\uD83D\"", &Value::from("x")));
        assert!(!json_eq_value("1 trailing", &Value::Int(1)));
        // Value::Enum never equals a JSON string.
        assert!(!json_eq_value(r#""ACTIVE""#, &Value::Enum("ACTIVE".into())));

        // Duplicate keys in expected JSON fall back to `parse_expected` and still pass.
        let r = TestResponse::new(Response::new(
            Some(Value::object([("a", Value::Int(2))])),
            Vec::new(),
        ));
        r.assert_data(r#"{"a":1,"a":2}"#);
    }

    #[test]
    fn expected_error_inline_heap_and_extension_ordering() {
        let mut ext = OrderedMap::new();
        ext.insert("code".to_owned(), Value::from("NOT_FOUND"));
        ext.insert("x".to_owned(), Value::Int(7));
        let mut err = GraphQLError::new("a very long error message that exceeds thirty-one bytes!");
        err.path = vec![PathSegment::Field("items".into()), PathSegment::Index(1)];
        err.extensions = ext;
        let resp = TestResponse::new(Response::from_errors(vec![err]));

        resp.assert_error(
            ExpectedError::message("a very long error message that exceeds thirty-one bytes!")
                .path("items.01")
                .code("NOT_FOUND")
                .extension("x", 7),
        );
        let ordered = ExpectedError::any().extension("x", 7).code("NOT_FOUND");
        assert_eq!(ordered.to_string(), r#"{extensions.x 7, code "NOT_FOUND"}"#);
        resp.assert_error(ordered);
    }
}
