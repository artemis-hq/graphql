//! Decoding GraphQL responses from JSON (what a transport sent) back into
//! [`Response`]s, so responses received over HTTP, SSE, multipart or
//! WebSocket get the same assertions as in-process ones.
//!
//! The inverse of [`Response::to_json_string`](artemis_core::ExecutionResponse::to_json_string):
//! decoding its output gives back an equal response. Uses `artemis-core`'s
//! JSON decoder (no serde).

use artemis_core::incremental::{
    CompletedResult, IncrementalParts, IncrementalResult, PendingResult,
};
use artemis_core::json::{self, TopLevel};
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
    let Value::Object(mut obj) = value else {
        return Err("a response must be a JSON object".to_owned());
    };
    let data = obj.shift_remove("data");
    let errs = obj.shift_remove("errors");
    let extensions = obj.shift_remove("extensions");
    let has_next = obj.shift_remove("hasNext");
    let pending = obj.shift_remove("pending");
    let incremental = obj.shift_remove("incremental");
    let completed = obj.shift_remove("completed");
    let unexpected = obj.keys().next().cloned();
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
    let Value::Object(mut obj) = value else {
        return Err("an error must be an object".to_owned());
    };
    let message = match obj.shift_remove("message") {
        Some(Value::String(message)) => message,
        Some(Value::SharedStr(message)) => (*message).to_owned(),
        _ => return Err("an error needs a string `message`".to_owned()),
    };
    let mut error = GraphQLError::new(message);
    if let Some(locations) = obj.shift_remove("locations") {
        for loc in list(Some(locations), "locations")? {
            let (Some(line), Some(column)) =
                (usize_field(&loc, "line"), usize_field(&loc, "column"))
            else {
                return Err(format!("invalid location {}", loc.to_json_string()));
            };
            error.locations.push(SourceLocation::new(line, column));
        }
    }
    if let Some(p) = obj.shift_remove("path") {
        error.path = path(p)?;
    }
    match obj.shift_remove("extensions") {
        None => {}
        Some(Value::Object(m)) => error.extensions = m,
        Some(_) => return Err("error `extensions` must be an object".to_owned()),
    }
    if let Some(key) = obj.keys().next() {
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
            Value::SharedStr(f) => Ok(PathSegment::Field((*f).to_owned())),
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

fn take_id(obj: &mut OrderedMap<String, Value>, what: &str) -> Result<String, String> {
    match obj.shift_remove("id") {
        Some(Value::String(id)) => Ok(id),
        Some(Value::SharedStr(id)) => Ok((*id).to_owned()),
        _ => Err(format!("a `{what}` entry needs a string `id`")),
    }
}

fn pending_result(v: Value) -> Result<PendingResult, String> {
    let mut obj = take_obj(v, "pending")?;
    let id = take_id(&mut obj, "pending")?;
    let path = path(obj.shift_remove("path").unwrap_or(Value::List(Vec::new())))?;
    let label = match obj.shift_remove("label") {
        None => None,
        Some(Value::String(l)) => Some(l),
        Some(Value::SharedStr(l)) => Some((*l).to_owned()),
        Some(_) => return Err("a `pending` label must be a string".to_owned()),
    };
    Ok(PendingResult { id, path, label })
}

fn incremental_result(v: Value) -> Result<IncrementalResult, String> {
    let mut obj = take_obj(v, "incremental")?;
    let id = take_id(&mut obj, "incremental")?;
    let errors = match obj.shift_remove("errors") {
        None => Vec::new(),
        Some(v) => errors(v, "errors")?,
    };
    if let Some(items) = obj.shift_remove("items") {
        return Ok(IncrementalResult::Stream {
            id,
            items: list(Some(items), "items")?,
            errors,
        });
    }
    let Some(data) = obj.shift_remove("data") else {
        return Err("an `incremental` entry needs `data` or `items`".to_owned());
    };
    let sub_path = match obj.shift_remove("subPath") {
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
    let mut obj = take_obj(v, "completed")?;
    let id = take_id(&mut obj, "completed")?;
    let errors = match obj.shift_remove("errors") {
        None => Vec::new(),
        Some(v) => errors(v, "errors")?,
    };
    Ok(CompletedResult { id, errors })
}
