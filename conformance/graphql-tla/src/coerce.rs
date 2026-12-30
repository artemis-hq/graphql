//! Vector-area handlers (`parse`, `schema`, `validate`, `introspect`, `coerce`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use artemis_core::{TypeDef, TypeRef, json};
use artemis_parser::Definition;
use artemis_server::{Error, Request, Requirements, Server, Value};

use crate::executor::block_on;
use crate::protocol::{member, messages, path_to_value, send_error, send_line, text};

/// Servers without resolvers, by SDL: what `schema`, `validate` and
/// `introspect` build, the way a service would before serving the schema.
#[derive(Default)]
pub(crate) struct Plain(HashMap<String, Result<Server, String>>);

impl Plain {
    fn get(&mut self, sdl: &str) -> &Result<Server, String> {
        if !self.0.contains_key(sdl) {
            let built = Server::builder()
                .sdl(sdl)
                .requirements(Requirements::none())
                .build()
                .map_err(|e| e.to_string());
            self.0.insert(sdl.to_owned(), built);
        }
        &self.0[sdl]
    }
}

#[derive(Default)]
struct CoerceRecord {
    calls: Vec<Value>,
    source_calls: Vec<Value>,
}

/// Recorded calls of one `coerce` vector, behind a single lock.
struct CoerceRun {
    subscribe_raise: bool,
    record: Mutex<CoerceRecord>,
}

/// Convert a coerced argument [`Value`] to JSON for `calls` / `sourceCalls`.
/// Enum values become strings and non-finite floats become strings
/// (`"Infinity"`, `"-Infinity"`, `"NaN"`).
fn arg_to_json(value: &Value) -> Value {
    match value {
        Value::Float(f) if !f.is_finite() => {
            let text = if f.is_nan() {
                "NaN"
            } else if f.is_sign_negative() {
                "-Infinity"
            } else {
                "Infinity"
            };
            Value::String(text.into())
        }
        Value::Enum(s) => Value::String(s.clone()),
        Value::List(items) => Value::List(items.iter().map(arg_to_json).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), arg_to_json(v)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// What a `coerce` resolver returns by field type: `"ok"` for a leaf, `{}` for
/// an object, and `[{}, {}]` for a list of objects.
fn coerce_value_for(ty: &TypeRef, schema: &artemis_core::Schema) -> Value {
    match ty.nullable_type() {
        TypeRef::List(inner) => {
            let item = coerce_value_for(inner, schema);
            if matches!(item, Value::Object(_)) {
                Value::List(vec![item.clone(), item])
            } else {
                Value::List(vec![item])
            }
        }
        TypeRef::Named(name) => {
            if matches!(schema.type_def(name), Some(TypeDef::Object(_))) {
                Value::object::<&str>([])
            } else {
                Value::String("ok".into())
            }
        }
        TypeRef::NonNull(_) => unreachable!(),
    }
}

/// Servers for the `coerce` area, cached by SDL.
#[derive(Default)]
pub(crate) struct CoerceServers(HashMap<String, Result<Server, String>>);

impl CoerceServers {
    fn get(&mut self, sdl: &str) -> &Result<Server, String> {
        if !self.0.contains_key(sdl) {
            let built = build_coerce_server(sdl);
            self.0.insert(sdl.to_owned(), built);
        }
        &self.0[sdl]
    }
}

fn build_coerce_server(sdl: &str) -> Result<Server, String> {
    let schema = artemis_core::Schema::from_sdl(sdl).map_err(|e| e.to_string())?;
    let subscription = schema.subscription_type_name().map(str::to_owned);
    let mut builder = Server::builder()
        .sdl(sdl)
        .requirements(Requirements::none());
    for (name, def) in schema.types() {
        if name.starts_with("__") {
            continue;
        }
        let TypeDef::Object(object) = def else {
            continue;
        };
        if Some(name) == subscription.as_ref() {
            for (field_name, field_def) in &object.fields {
                let return_val = coerce_value_for(&field_def.ty, &schema);
                let fname = field_name.clone();
                builder = builder
                    .subscription(field_name.clone(), move |ctx| {
                        let run = ctx.data_arc::<CoerceRun>()?;
                        let args = Value::Object(
                            ctx.args()
                                .iter()
                                .map(|(k, v)| (k.clone(), arg_to_json(v)))
                                .collect(),
                        );
                        run.record.lock().unwrap().source_calls.push(Value::object([
                            ("field", Value::String(fname.clone())),
                            ("arguments", args),
                        ]));
                        if run.subscribe_raise {
                            return Err(Error::new("the source stream can't be established"));
                        }
                        Ok(futures_util::stream::once(std::future::ready(
                            Ok::<_, Error>(Value::object::<&str>([])),
                        )))
                    })
                    .subscription_event(field_name.clone(), move |ctx| {
                        let run = ctx.data_arc::<CoerceRun>()?;
                        let args = Value::Object(
                            ctx.args()
                                .iter()
                                .map(|(k, v)| (k.clone(), arg_to_json(v)))
                                .collect(),
                        );
                        run.record.lock().unwrap().calls.push(Value::object([
                            ("path", path_to_value(ctx.path())),
                            ("arguments", args),
                        ]));
                        Ok(return_val.clone())
                    });
            }
        } else {
            for (field_name, field_def) in &object.fields {
                let return_val = coerce_value_for(&field_def.ty, &schema);
                builder = builder.resolver(name.clone(), field_name.clone(), move |ctx| {
                    let run = ctx.data_arc::<CoerceRun>()?;
                    let args = Value::Object(
                        ctx.args()
                            .iter()
                            .map(|(k, v)| (k.clone(), arg_to_json(v)))
                            .collect(),
                    );
                    run.record.lock().unwrap().calls.push(Value::object([
                        ("path", path_to_value(ctx.path())),
                        ("arguments", args),
                    ]));
                    Ok(return_val.clone())
                });
            }
        }
    }
    builder.build().map_err(|e| e.to_string())
}

/// Whether `source` is a document of the grammar the kit names: an
/// executable document when it names none.
fn parse_ok(source: &str, grammar: &str) -> bool {
    let output = match grammar {
        "" | "executable" => artemis_parser::parse_executable(source),
        "typeSystem" | "typeSystemExtension" => artemis_parser::parse_type_system(source),
        _ => artemis_parser::parse(source),
    };
    if !output.errors.is_empty() {
        return false;
    }
    // Artemis has one type system grammar, which takes extensions too.
    grammar != "typeSystem"
        || !output.document.definitions.iter().any(|definition| {
            matches!(
                definition,
                Definition::SchemaExtension(_)
                    | Definition::TypeExtension(_)
                    | Definition::DirectiveExtension(_)
            )
        })
}

enum JsonMapError {
    LoneSurrogate(String),
    RequestError(String),
}

fn parse_json_object(
    raw: &str,
    label: &str,
) -> Result<artemis_core::OrderedMap<String, Value>, JsonMapError> {
    match json::parse(raw) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(_) => Err(JsonMapError::RequestError(format!(
            "{label} must be a JSON object"
        ))),
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("surrogate") {
                Err(JsonMapError::LoneSurrogate(msg))
            } else {
                Err(JsonMapError::RequestError(format!(
                    "invalid {label} JSON: {msg}"
                )))
            }
        }
    }
}

fn coerce_error_result(err: JsonMapError) -> Vec<(&'static str, Value)> {
    match err {
        JsonMapError::LoneSurrogate(msg) => {
            vec![(
                "unsupported",
                Value::String(format!("lone surrogate: {msg}")),
            )]
        }
        JsonMapError::RequestError(msg) => vec![
            ("response", Value::object([("errors", messages([msg]))])),
            ("calls", Value::List(Vec::new())),
        ],
    }
}

fn answer_coerce(coerce: &mut CoerceServers, message: &Value) -> Vec<(&'static str, Value)> {
    let server = match coerce.get(text(message, "schema")) {
        Ok(server) => server.clone(),
        Err(e) => panic!("the schema did not build: {e}"),
    };
    let subscribe = member(message, "subscribe").and_then(Value::as_str);
    let variables = match parse_json_object(text(message, "variables"), "variables") {
        Ok(map) => map,
        Err(err) => return coerce_error_result(err),
    };
    let extensions = match member(message, "extensions").and_then(Value::as_str) {
        Some(ext_str) => match parse_json_object(ext_str, "extensions") {
            Ok(map) => Some(map),
            Err(err) => return coerce_error_result(err),
        },
        None => None,
    };

    let run = Arc::new(CoerceRun {
        subscribe_raise: subscribe == Some("raise"),
        record: Mutex::new(CoerceRecord::default()),
    });
    let mut request = Request::new(text(message, "document"))
        .variables(variables)
        .data_arc(Arc::clone(&run));
    if let Some(op_name) = member(message, "operationName").and_then(Value::as_str) {
        request = request.operation_name(op_name);
    }
    if let Some(ext) = extensions {
        request = request.extensions(ext);
    }

    let response = if subscribe.is_some() {
        block_on(async {
            match server.subscribe(request).await {
                Ok(mut stream) => {
                    let first = stream
                        .next()
                        .await
                        .expect("response stream ended without a result");
                    stream.close();
                    first
                }
                Err(resp) => resp,
            }
        })
    } else {
        block_on(server.execute(request))
    };

    let response = json::parse(&response.to_json_string()).unwrap_or(Value::Null);
    let mut record = run.record.lock().unwrap();
    let calls = std::mem::take(&mut record.calls);
    let mut out = vec![("response", response), ("calls", Value::List(calls))];
    if subscribe.is_some() {
        let source_calls = std::mem::take(&mut record.source_calls);
        out.push(("sourceCalls", Value::List(source_calls)));
    }
    out
}

/// The fields of the `result` for a vector, or `None` if `message` isn't a
/// vector area's request.
fn answer(
    plain: &mut Plain,
    coerce: &mut CoerceServers,
    message: &Value,
) -> Option<Vec<(&'static str, Value)>> {
    Some(match text(message, "type") {
        "parse" => vec![(
            "ok",
            parse_ok(text(message, "source"), text(message, "grammar")).into(),
        )],
        "schema" => match plain.get(text(message, "sdl")) {
            Ok(_) => vec![("valid", true.into())],
            Err(e) => vec![("valid", false.into()), ("errors", messages([e.clone()]))],
        },
        "validate" => {
            let document = text(message, "document");
            let errors: Vec<String> = match plain.get(text(message, "schema")) {
                Ok(server) => {
                    let parsed = artemis_parser::parse_executable(document);
                    if parsed.errors.is_empty() {
                        artemis_core::validation::validate(server.schema(), &parsed.document)
                            .iter()
                            .map(ToString::to_string)
                            .collect()
                    } else {
                        parsed.errors.iter().map(ToString::to_string).collect()
                    }
                }
                // The kit's schemas are valid: not building one is the
                // implementation's failure, not a verdict on the document.
                Err(e) => panic!("the schema did not build: {e}"),
            };
            vec![
                ("valid", errors.is_empty().into()),
                ("errors", messages(errors)),
            ]
        }
        "introspect" => {
            let response = match plain.get(text(message, "sdl")) {
                Ok(server) => {
                    let response = block_on(server.execute(Request::new(text(message, "query"))));
                    json::parse(&response.to_json_string()).unwrap_or(Value::Null)
                }
                // A schema that doesn't build is a request error.
                Err(e) => Value::object([("errors", messages([e.clone()]))]),
            };
            vec![("response", response)]
        }
        "coerce" => answer_coerce(coerce, message),
        _ => return None,
    })
}

/// Answer a vector: its `result`, or `error` if Artemis panicked on it,
/// which the kit records as a crash.
pub(crate) fn answer_vector(
    plain: &mut Plain,
    coerce: &mut CoerceServers,
    id: &Value,
    message: &Value,
) -> bool {
    let answered = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        answer(plain, coerce, message)
    }));
    match answered {
        Ok(None) => return false,
        Ok(Some(fields)) => {
            let mut result = vec![("type", "result".into()), ("id", id.clone())];
            result.extend(fields);
            send_line(&Value::object(result).to_json_string());
        }
        Err(panic) => {
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("panic");
            send_error(id, message.lines().next().unwrap_or("panic"));
        }
    }
    true
}
