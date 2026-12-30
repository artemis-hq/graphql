//! [`TestResponse`]: a response with assertions and typed extraction.

use std::fmt;

use artemis_core::{GraphQLError, PathSegment, Value};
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
    response: Box<Response>,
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
        Self {
            response: Box::new(response),
        }
    }

    /// The response.
    pub fn response(&self) -> &Response {
        &self.response
    }

    /// The response, unwrapped.
    pub fn into_response(self) -> Response {
        *self.response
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
            panic!(
                "expected no errors, got {}:\n{}{}",
                self.response.errors.len(),
                list_errors(&self.response.errors),
                self.context()
            );
        }
        self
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
    let Some((k, msg_val)) = iter.next() else {
        return false;
    };
    let msg = match msg_val {
        Value::String(s) => s.as_str(),
        Value::SharedStr(s) => s.as_ref(),
        _ => return false,
    };
    if k != "message" || msg != error.message {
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
                (PathSegment::Field(name), Value::SharedStr(s)) => name == s.as_ref(),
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
    path: Option<Vec<PathSegment>>,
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
        self.path = Some(path::segments(path));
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
            && *p != error.path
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
            && *p != error.path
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
            parts.push(format!("path `{}`", path::render(p)));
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
