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
    #[track_caller]
    pub fn data(&self) -> &Value {
        match &self.response.data {
            Some(data) => data,
            None => panic!(
                "the response has no `data` (a request error)\n{}",
                self.context()
            ),
        }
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
        match self.try_get_value(path) {
            Ok(v) => v,
            Err(e) => panic!("{e}\n{}", self.context()),
        }
    }

    /// The value at `path` in `data`, converted with [`FromValue`] (the
    /// same conversions resolvers use for arguments: `String`, `i64`,
    /// `bool`, `Option<T>`, `Vec<T>`, input objects and enums deriving
    /// them, …).
    pub fn try_get<T: FromValue>(&self, path: &str) -> Result<T, String> {
        let value = self.try_get_value(path).map_err(|e| e.to_string())?;
        T::from_value(value).map_err(|e| {
            format!(
                "the value at `{path}` is not a `{}`: {e} (it is {})",
                std::any::type_name::<T>(),
                describe(value)
            )
        })
    }

    /// The value at `path` in `data`, converted with [`FromValue`].
    ///
    /// # Panics
    ///
    /// If there is no value at `path` or it does not convert to `T`.
    #[track_caller]
    pub fn get<T: FromValue>(&self, path: &str) -> T {
        match self.try_get(path) {
            Ok(v) => v,
            Err(e) => panic!("{e}\n{}", self.context()),
        }
    }

    /// The value at `path` in `data`, borrowed with [`FromValueRef`]
    /// (`&str`, `&[Value]`, `&Value`, …).
    ///
    /// # Panics
    ///
    /// If there is no value at `path` or it does not convert to `T`.
    #[track_caller]
    pub fn get_ref<'a, T: FromValueRef<'a>>(&'a self, path: &str) -> T {
        let value = self.get_value(path);
        match T::from_value_ref(value) {
            Ok(v) => v,
            Err(e) => panic!(
                "the value at `{path}` is not a `{}`: {e} (it is {})\n{}",
                std::any::type_name::<T>(),
                describe(value),
                self.context()
            ),
        }
    }

    /// Assert that there are no errors.
    ///
    /// # Panics
    ///
    /// Listing every error (message, path, code) and the response.
    #[track_caller]
    pub fn assert_ok(&self) -> &Self {
        if !self.response.errors.is_empty() {
            self.panic_not_ok();
        }
        self
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn panic_not_ok(&self) -> ! {
        panic!(
            "expected no errors, got {}:\n{}{}",
            self.response.errors.len(),
            list_errors(&self.response.errors),
            self.context()
        );
    }

    /// Assert that this is a request error: errors and no `data` (parse,
    /// validation, operation selection or variable coercion failed).
    ///
    /// # Panics
    ///
    /// If the response has `data` or has no errors.
    #[track_caller]
    pub fn assert_request_error(&self) -> &Self {
        if self.response.data.is_some() || self.response.errors.is_empty() {
            panic!(
                "expected a request error (errors and no `data`)\n{}",
                self.context()
            );
        }
        self
    }

    /// Assert that some error matches `expected`.
    ///
    /// # Panics
    ///
    /// Saying, for every error, which parts of `expected` it failed.
    #[track_caller]
    pub fn assert_error(&self, expected: ExpectedError) -> &Self {
        let errors = &self.response.errors;
        if errors.iter().any(|e| expected.matches(e)) {
            return self;
        }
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
            && value_eq_json(data, expected)
        {
            return self;
        }
        self.assert_data_slow(expected);
        self
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn assert_data_slow(&self, expected: &str) {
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
            && value_eq_json(actual, expected)
        {
            return self;
        }
        self.assert_data_at_slow(path, expected);
        self
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn assert_data_at_slow(&self, path: &str, expected: &str) {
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
        if response_eq_json(&self.response, expected) {
            return self;
        }
        self.assert_json_slow(expected);
        self
    }

    #[cold]
    #[inline(never)]
    #[track_caller]
    fn assert_json_slow(&self, expected: &str) {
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
    }

    fn context(&self) -> String {
        format!("response: {}", truncate(&self.to_json_string(), 4000))
    }
}

/// Zero-allocation streaming RFC 8259 JSON matcher for the passing path of
/// `assert_data`, `assert_data_at`, and `assert_json`. Returns `false` on any
/// mismatch, syntax error, duplicate key, `\u` escape, `Value::Typed`,
/// incremental response, or nesting beyond `DEFAULT_MAX_NESTING` so the caller
/// falls back to `parse_expected` for identical semantics and diagnostics.
struct JsonMatcher<'a> {
    bytes: &'a [u8],
    src: &'a str,
    pos: usize,
    depth_left: usize,
}

impl<'a> JsonMatcher<'a> {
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

    #[inline]
    fn expect_bytes(&mut self, lit: &[u8]) -> bool {
        if self.bytes.get(self.pos..self.pos + lit.len()) == Some(lit) {
            self.pos += lit.len();
            true
        } else {
            false
        }
    }

    #[inline]
    fn finish(&mut self) -> bool {
        self.skip_ws();
        self.pos == self.bytes.len()
    }

    fn match_str(&mut self, expected: &str) -> bool {
        if !self.eat(b'"') {
            return false;
        }
        let start = self.pos;
        while let Some(&b) = self.bytes.get(self.pos) {
            if b == b'"' {
                let matched = &self.src[start..self.pos] == expected;
                self.pos += 1;
                return matched;
            }
            if b == b'\\' {
                return self.match_str_escaped(start, expected);
            }
            if b < 0x20 {
                return false;
            }
            self.pos += 1;
        }
        false
    }

    #[cold]
    fn match_str_escaped(&mut self, start: usize, expected: &str) -> bool {
        let exp = expected.as_bytes();
        let prefix = &self.bytes[start..self.pos];
        if !exp.starts_with(prefix) {
            return false;
        }
        let mut exp_pos = prefix.len();
        while let Some(&b) = self.bytes.get(self.pos) {
            match b {
                b'"' => {
                    self.pos += 1;
                    return exp_pos == exp.len();
                }
                b'\\' => {
                    self.pos += 1;
                    let Some(&esc) = self.bytes.get(self.pos) else {
                        return false;
                    };
                    self.pos += 1;
                    let decoded = match esc {
                        b'"' => b'"',
                        b'\\' => b'\\',
                        b'/' => b'/',
                        b'b' => 0x08,
                        b'f' => 0x0C,
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        // Fall back to `Value::from_json` for `\uXXXX` escapes.
                        _ => return false,
                    };
                    if exp.get(exp_pos) != Some(&decoded) {
                        return false;
                    }
                    exp_pos += 1;
                }
                0..=0x1F => return false,
                _ => {
                    if exp.get(exp_pos) != Some(&b) {
                        return false;
                    }
                    self.pos += 1;
                    exp_pos += 1;
                }
            }
        }
        false
    }

    fn scan_number(&mut self) -> Option<(&'a str, bool)> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return None;
                }
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return None,
        }
        let mut has_frac_or_exp = false;
        if self.peek() == Some(b'.') {
            has_frac_or_exp = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return None;
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            has_frac_or_exp = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return None;
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        Some((&self.src[start..self.pos], has_frac_or_exp))
    }

    fn match_int(&mut self, expected: i64) -> bool {
        let Some((s, has_frac_or_exp)) = self.scan_number() else {
            return false;
        };
        !has_frac_or_exp && s.parse::<i64>() == Ok(expected)
    }

    #[allow(clippy::float_cmp)]
    fn match_float(&mut self, expected: f64) -> bool {
        let Some((s, has_frac_or_exp)) = self.scan_number() else {
            return false;
        };
        // Integers that fit in `i64` parse as `Value::Int`, which never equals `Value::Float`.
        if !has_frac_or_exp && s.parse::<i64>().is_ok() {
            return false;
        }
        s.parse::<f64>()
            .is_ok_and(|f| f.is_finite() && f == expected)
    }

    fn match_object(&mut self, map: &OrderedMap<String, Value>) -> bool {
        if self.depth_left == 0 || !self.eat(b'{') {
            return false;
        }
        self.depth_left -= 1;
        self.skip_ws();
        for (i, (k, v)) in map.iter().enumerate() {
            if i > 0 {
                self.skip_ws();
                if !self.eat(b',') {
                    return false;
                }
                self.skip_ws();
            }
            if !self.match_str(k) {
                return false;
            }
            self.skip_ws();
            if !self.eat(b':') {
                return false;
            }
            self.skip_ws();
            if !self.match_value(v) {
                return false;
            }
        }
        self.skip_ws();
        if !self.eat(b'}') {
            return false;
        }
        self.depth_left += 1;
        true
    }

    fn match_value(&mut self, expected: &Value) -> bool {
        match expected {
            Value::Null => self.expect_bytes(b"null"),
            Value::Boolean(true) => self.expect_bytes(b"true"),
            Value::Boolean(false) => self.expect_bytes(b"false"),
            Value::Int(n) => self.match_int(*n),
            Value::Float(f) => self.match_float(*f),
            Value::String(s) => self.match_str(s),
            Value::List(items) => {
                if self.depth_left == 0 || !self.eat(b'[') {
                    return false;
                }
                self.depth_left -= 1;
                self.skip_ws();
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        self.skip_ws();
                        if !self.eat(b',') {
                            return false;
                        }
                        self.skip_ws();
                    }
                    if !self.match_value(item) {
                        return false;
                    }
                }
                self.skip_ws();
                if !self.eat(b']') {
                    return false;
                }
                self.depth_left += 1;
                true
            }
            Value::Object(map) => self.match_object(map),
            // `Value::from_json` never produces `Enum`, and `Typed` may match a JSON object
            // after materialization; fall back to the slow path for both.
            Value::Enum(_) | Value::Typed(_) => false,
        }
    }

    fn match_key(&mut self, key: &str, first: &mut bool) -> bool {
        if *first {
            *first = false;
        } else {
            self.skip_ws();
            if !self.eat(b',') {
                return false;
            }
            self.skip_ws();
        }
        if !self.match_str(key) {
            return false;
        }
        self.skip_ws();
        if !self.eat(b':') {
            return false;
        }
        self.skip_ws();
        true
    }

    fn match_error(&mut self, error: &GraphQLError) -> bool {
        if self.depth_left == 0 || !self.eat(b'{') {
            return false;
        }
        self.depth_left -= 1;
        self.skip_ws();
        let mut first = true;
        if !self.match_key("message", &mut first) || !self.match_str(&error.message) {
            return false;
        }
        if !error.locations.is_empty() {
            if !self.match_key("locations", &mut first) || self.depth_left == 0 || !self.eat(b'[') {
                return false;
            }
            self.depth_left -= 1;
            self.skip_ws();
            for (i, loc) in error.locations.iter().enumerate() {
                if i > 0 {
                    self.skip_ws();
                    if !self.eat(b',') {
                        return false;
                    }
                    self.skip_ws();
                }
                if self.depth_left == 0 || !self.eat(b'{') {
                    return false;
                }
                self.depth_left -= 1;
                self.skip_ws();
                let mut lfirst = true;
                let line = i64::try_from(loc.line).unwrap_or(i64::MAX);
                let col = i64::try_from(loc.column).unwrap_or(i64::MAX);
                if !self.match_key("line", &mut lfirst)
                    || !self.match_int(line)
                    || !self.match_key("column", &mut lfirst)
                    || !self.match_int(col)
                {
                    return false;
                }
                self.skip_ws();
                if !self.eat(b'}') {
                    return false;
                }
                self.depth_left += 1;
            }
            self.skip_ws();
            if !self.eat(b']') {
                return false;
            }
            self.depth_left += 1;
        }
        if !error.path.is_empty() {
            if !self.match_key("path", &mut first) || self.depth_left == 0 || !self.eat(b'[') {
                return false;
            }
            self.depth_left -= 1;
            self.skip_ws();
            for (i, seg) in error.path.iter().enumerate() {
                if i > 0 {
                    self.skip_ws();
                    if !self.eat(b',') {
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
            if !self.eat(b']') {
                return false;
            }
            self.depth_left += 1;
        }
        if !error.extensions.is_empty()
            && (!self.match_key("extensions", &mut first) || !self.match_object(&error.extensions))
        {
            return false;
        }
        self.skip_ws();
        if !self.eat(b'}') {
            return false;
        }
        self.depth_left += 1;
        true
    }

    fn match_response(&mut self, response: &Response) -> bool {
        if response.incremental.is_some() || self.depth_left == 0 || !self.eat(b'{') {
            return false;
        }
        self.depth_left -= 1;
        self.skip_ws();
        let mut first = true;
        if !response.errors.is_empty() {
            if !self.match_key("errors", &mut first) || self.depth_left == 0 || !self.eat(b'[') {
                return false;
            }
            self.depth_left -= 1;
            self.skip_ws();
            for (i, err) in response.errors.iter().enumerate() {
                if i > 0 {
                    self.skip_ws();
                    if !self.eat(b',') {
                        return false;
                    }
                    self.skip_ws();
                }
                if !self.match_error(err) {
                    return false;
                }
            }
            self.skip_ws();
            if !self.eat(b']') {
                return false;
            }
            self.depth_left += 1;
        }
        if let Some(data) = &response.data
            && (!self.match_key("data", &mut first) || !self.match_value(data))
        {
            return false;
        }
        if !response.extensions.is_empty()
            && (!self.match_key("extensions", &mut first)
                || !self.match_object(&response.extensions))
        {
            return false;
        }
        self.skip_ws();
        if !self.eat(b'}') {
            return false;
        }
        self.depth_left += 1;
        true
    }
}

fn value_eq_json(actual: &Value, expected: &str) -> bool {
    let mut m = JsonMatcher::new(expected);
    m.skip_ws();
    m.match_value(actual) && m.finish()
}

fn response_eq_json(response: &Response, expected: &str) -> bool {
    let mut m = JsonMatcher::new(expected);
    m.skip_ws();
    m.match_response(response) && m.finish()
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
    message: Option<(String, bool)>,
    path: Option<String>,
    extensions: Vec<(String, Value)>,
}

impl ExpectedError {
    /// Any error.
    pub fn any() -> Self {
        Self::default()
    }

    /// An error whose message is exactly `message`.
    pub fn message(message: impl Into<String>) -> Self {
        Self {
            message: Some((message.into(), false)),
            ..Self::default()
        }
    }

    /// An error whose message contains `fragment`.
    pub fn message_containing(fragment: impl Into<String>) -> Self {
        Self {
            message: Some((fragment.into(), true)),
            ..Self::default()
        }
    }

    /// … at the response path `path` (dotted: `"products.1.stock"`; `""`
    /// for an error without a path, such as a request error).
    pub fn path(mut self, path: &str) -> Self {
        self.path = Some(path.to_owned());
        self
    }

    /// … with `extensions.code` equal to `code`.
    pub fn code(self, code: &str) -> Self {
        self.extension("code", Value::from(code))
    }

    /// … with `extensions[name]` equal to `value`.
    pub fn extension(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.extensions.push((name.into(), value.into()));
        self
    }

    /// Whether `error` satisfies every set criterion (allocates nothing).
    fn matches(&self, error: &GraphQLError) -> bool {
        if let Some((m, contains)) = &self.message {
            let ok = if *contains {
                error.message.contains(m.as_str())
            } else {
                error.message == *m
            };
            if !ok {
                return false;
            }
        }
        if let Some(p) = &self.path
            && !path::matches_segments(p, &error.path)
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
            let ok = if *contains {
                error.message.contains(m.as_str())
            } else {
                error.message == *m
            };
            if !ok {
                out.push("message".to_owned());
            }
        }
        if let Some(p) = &self.path
            && !path::matches_segments(p, &error.path)
        {
            out.push("path".to_owned());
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
            Some((m, false)) => parts.push(format!("message {m:?}")),
            Some((m, true)) => parts.push(format!("message containing {m:?}")),
            None => {}
        }
        if let Some(p) = &self.path {
            parts.push(format!("path `{}`", path::render(&path::segments(p))));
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
    use super::*;
    use crate::test_panic;

    #[test]
    fn json_matcher_fast_and_fallback_paths() {
        let data = Value::object([
            ("null", Value::Null),
            ("t", Value::Boolean(true)),
            ("f", Value::Boolean(false)),
            ("min", Value::Int(i64::MIN)),
            ("flt", Value::Float(1.5)),
            ("str", Value::from("a\"b\\c\nd\te")),
            ("uni", Value::from("A")),
            ("list", Value::List(vec![Value::Int(1), Value::Int(2)])),
            ("empty", Value::empty_object()),
        ]);
        let resp = TestResponse::new(Response::new(Some(data), Vec::new()));

        // Fast path: all scalar kinds, simple escapes, whitespace.
        let expected_fast = r#" {
            "null": null,
            "t": true,
            "f": false,
            "min": -9223372036854775808,
            "flt": 1.5,
            "str": "a\"b\\c\nd\te",
            "uni": "A",
            "list": [ 1 , 2 ],
            "empty": {}
        } "#;
        assert!(value_eq_json(resp.data(), expected_fast));
        resp.assert_data(expected_fast);
        resp.assert_data_at("list.1", "2");
        resp.assert_json(&format!(r#"{{"data":{expected_fast}}}"#));

        // Fallback path: `\u0041` escape and duplicate keys still pass identically.
        let with_unicode = r#"{"null":null,"t":true,"f":false,"min":-9223372036854775808,"flt":1.5,"str":"a\"b\\c\nd\te","uni":"\u0041","list":[1,2],"empty":{}}"#;
        assert!(!value_eq_json(resp.data(), with_unicode));
        resp.assert_data(with_unicode);

        let dup_keys = r#"{"a":1,"a":2}"#;
        let dup_resp = TestResponse::new(Response::new(
            Some(Value::object([("a", Value::Int(2))])),
            Vec::new(),
        ));
        assert!(!value_eq_json(dup_resp.data(), dup_keys));
        dup_resp.assert_data(dup_keys);

        // Int vs Float mismatch and trailing garbage must not pass fast path.
        assert!(!value_eq_json(&Value::Float(1.0), "1"));
        assert!(!value_eq_json(&Value::Int(1), "1.0"));
        assert!(!value_eq_json(&Value::Int(1), "1 trailing"));
        assert!(!value_eq_json(&Value::Enum("A".to_owned()), r#""A""#));

        // Panic order: invalid JSON with no `data` still reports invalid JSON first.
        let no_data = TestResponse::new(Response::new(None, Vec::new()));
        let (msg, _, _) = test_panic::capture(|| {
            no_data.assert_data("{nope");
        });
        assert!(msg.starts_with("the expected value is not JSON"), "{msg}");
    }

    #[test]
    fn expected_error_matches_dotted_paths_with_indices() {
        let err = GraphQLError::new("boom").with_path(vec![
            PathSegment::Field("items".to_owned()),
            PathSegment::Index(1),
            PathSegment::Field("sku".to_owned()),
        ]);
        let expected = ExpectedError::message("boom").path("items.1.sku");
        assert!(expected.matches(&err));
        assert_eq!(expected.mismatches(&err), Vec::<String>::new());
        assert_eq!(
            ExpectedError::any().path("items.01.sku").to_string(),
            "{path `items.1.sku`}"
        );
        assert!(ExpectedError::any().path("items.01.sku").matches(&err));
        assert!(!ExpectedError::any().path("items.2.sku").matches(&err));
    }
}
