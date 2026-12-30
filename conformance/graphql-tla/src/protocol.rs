//! Wire-level JSON message framing and helpers for the `graphql-tla` protocol.

use std::io::Write;

use artemis_core::json;
use artemis_server::{PathSegment, Response, Value};

pub(crate) const CAPABILITIES: [&str; 24] = [
    "idle",
    "invalid-results",
    "uncoercible-results",
    "custom-scalar-results",
    "scalar-results",
    "mutation",
    "subscription",
    "subscription-stream",
    "parent-values",
    "incremental-defer",
    "incremental-stream",
    "parse",
    "parse-sdl",
    "validate",
    "custom-scalar-literals",
    "custom-directives",
    "schema",
    "schema-extensions",
    "introspect",
    "coerce",
    "absent-vs-null",
    "nested-fields",
    "subscription-source",
    "request-extensions",
];

/// Write one line to the kit. U+2028 and U+2029 can only occur inside JSON
/// strings, where some line readers take them for line endings, so they are
/// escaped.
pub(crate) fn send_line(line: &str) {
    let line = line
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

pub(crate) fn send<const N: usize>(pairs: [(&str, Value); N]) {
    send_line(&Value::object(pairs).to_json_string());
}

pub(crate) fn send_error(id: &Value, message: impl Into<String>) {
    send([
        ("type", "error".into()),
        ("id", id.clone()),
        ("message", Value::String(message.into())),
    ]);
}

/// A `response` message carrying the response exactly as Artemis serializes
/// it: the kit also reads the line as text.
pub(crate) fn send_response(id: &Value, response: &Response) {
    send_result("response", id, response);
}

/// A `response`, or an `update`: a later result of an incremental stream.
pub(crate) fn send_result(kind: &str, id: &Value, response: &Response) {
    send_line(&format!(
        "{{\"type\":\"{kind}\",\"id\":{},\"response\":{}}}",
        id.to_json_string(),
        response.to_json_string()
    ));
}

pub(crate) fn member<'a>(message: &'a Value, key: &str) -> Option<&'a Value> {
    message.as_object().and_then(|o| o.get(key))
}

pub(crate) fn text<'a>(message: &'a Value, key: &str) -> &'a str {
    member(message, key).and_then(Value::as_str).unwrap_or("")
}

pub(crate) fn messages(errors: impl IntoIterator<Item = String>) -> Value {
    Value::List(
        errors
            .into_iter()
            .map(|message| Value::object([("message", Value::String(message))]))
            .collect(),
    )
}

pub(crate) fn path_to_value(path: &[PathSegment]) -> Value {
    Value::List(
        path.iter()
            .map(|segment| match segment {
                PathSegment::Field(name) => Value::String(name.clone()),
                PathSegment::Index(index) => Value::Int(i64::try_from(*index).unwrap_or(i64::MAX)),
            })
            .collect(),
    )
}

/// The `id` of a line the adapter's JSON parser refused. The kit writes
/// `type` and `id` first, before any string that could hold this text.
pub(crate) fn id_of_unreadable(line: &str) -> Option<Value> {
    let rest = &line[line.find("\"id\":")? + 5..];
    let end = rest.find([',', '}'])?;
    json::parse(rest[..end].trim()).ok()
}
