//! The generated registration against `artemis-server`'s startup
//! verification, for every row of `spec/Classification.tla`: where the
//! field's parent is (no root, the query, mutation or subscription root),
//! whether it takes arguments, whether it is `@external`, whether the
//! schema is a federation subgraph, how it is configured, and its type's
//! shape.
//!
//! Each row is generated, the builder calls the generated registration
//! makes (`resolver`, `resolver_impl`, `property_field`, `entity`,
//! `entity_impl`, and `subscription` / `subscription_impl` for
//! subscription root fields, `subscription_event` /
//! `subscription_event_impl` for their event resolvers, `resolver` /
//! `list_stream_impl` for list-stream fields) are read from the code and made on a real
//! `ServerBuilder` with the same SDL and the default
//! `Requirements`, and `build` must succeed: codegen and the
//! server never disagree about which resolvers are required. The row's
//! outcome in the generated code (method or struct field, sync or async,
//! return type) is checked against the model too.

use artemis_codegenerator::{Config, Generator};
use artemis_server::{Server, Value};

/// The string arguments of every `.{method}(` call in `code`.
fn calls(code: &str, method: &str) -> Vec<Vec<String>> {
    let pat = format!(".{method}(");
    let mut out = Vec::new();
    for (i, _) in code.match_indices(&pat) {
        let mut rest = &code[i + pat.len()..];
        let mut args = Vec::new();
        while let Some(s) = rest.strip_prefix('"') {
            let end = s.find('"').expect("closing quote");
            args.push(s[..end].to_owned());
            rest = s[end + 1..].trim_start_matches([',', ' ']);
        }
        if !args.is_empty() {
            out.push(args);
        }
    }
    out
}

/// Build a server from `sdl` with the registrations `code` makes.
fn serve(sdl: &str, code: &str) -> Result<(), String> {
    let mut b = Server::builder().sdl(sdl);
    for a in calls(code, "resolver")
        .into_iter()
        .chain(calls(code, "resolver_impl"))
    {
        b = b.resolver(a[0].clone(), a[1].clone(), |_| Ok(Value::Null));
    }
    for a in calls(code, "subscription")
        .into_iter()
        .chain(calls(code, "subscription_impl"))
    {
        b = b.subscription(a[0].clone(), |_| {
            Ok(artemis_server::stream::iter(Vec::<Value>::new()))
        });
    }
    // Per-event steps: the server checks that each has a subscribe
    // resolver and is on a subscription root field.
    for a in calls(code, "subscription_event")
        .into_iter()
        .chain(calls(code, "subscription_event_impl"))
    {
        b = b.subscription_event(a[0].clone(), |_| Ok(Value::Null));
    }
    // List-stream resolvers: the server checks the field is a list and not
    // of the subscription root.
    for a in calls(code, "list_stream_impl") {
        b = b.resolver(a[0].clone(), a[1].clone(), |_| {
            Ok(artemis_server::stream::iter(Vec::<Value>::new()))
        });
    }
    for a in calls(code, "property_field") {
        b = b.property_field(a[0].clone(), a[1].clone());
    }
    for a in calls(code, "entity")
        .into_iter()
        .chain(calls(code, "entity_impl"))
    {
        b = b.entity(a[0].clone(), |_, _| Ok(Value::Null));
    }
    b.build().map(|_| ()).map_err(|e| e.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Root {
    None,
    Query,
    Mutation,
    Subscription,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    None,
    Resolve,
    Async,
    Property,
    Stream,
    StreamAsync,
}

/// The type of the field per shape, the Rust type the generator gives it,
/// and (a list) the Rust type of its items.
const SHAPES: [(&str, &str, Option<&str>); 4] = [
    ("Int!", "i32", None),
    ("Int", "Option<i32>", None),
    ("[Int!]!", "Vec<i32>", Some("i32")),
    ("[Int]", "Option<Vec<Option<i32>>>", Some("Option<i32>")),
];

struct Row {
    root: Root,
    args: bool,
    ext: bool,
    federated: bool,
    mode: Mode,
    shape: usize,
}

impl Row {
    fn parent(&self) -> &'static str {
        match self.root {
            Root::None => "P",
            Root::Query => "Query",
            Root::Mutation => "Mutation",
            Root::Subscription => "Subscription",
        }
    }

    fn sdl(&self) -> String {
        let mut sdl = String::new();
        if self.federated {
            sdl.push_str(
                "extend schema @link(url: \"https://specs.apollo.dev/federation/v2.3\", \
                 import: [\"@key\", \"@external\"])\n",
            );
        } else if self.ext {
            sdl.push_str("directive @external on FIELD_DEFINITION\n");
        }
        let field = format!(
            "f{}: {}{}",
            if self.args { "(x: Int)" } else { "" },
            SHAPES[self.shape].0,
            if self.ext { " @external" } else { "" }
        );
        let key = if self.federated {
            " @key(fields: \"id\")"
        } else {
            ""
        };
        let types = match self.root {
            Root::None => format!("type Query {{ p: P }}\ntype P{key} {{ id: ID! {field} }}\n"),
            Root::Query => format!("type Query {{ {field} }}\n"),
            Root::Mutation | Root::Subscription => format!(
                "type Query {{ x: Int }}\ntype {} {{ {field} }}\n",
                self.parent()
            ),
        };
        sdl.push_str(&types);
        sdl
    }

    fn config(&self) -> Config {
        let coordinate = format!("{}.f", self.parent());
        match self.mode {
            Mode::None => Config::new(),
            Mode::Resolve => Config::new().resolver(coordinate),
            Mode::Async => Config::new().resolver_async(coordinate),
            Mode::Property => Config::new().property(coordinate),
            Mode::Stream => Config::new().list_stream(coordinate),
            Mode::StreamAsync => Config::new().list_stream_async(coordinate),
        }
    }

    const fn stream(&self) -> bool {
        matches!(self.mode, Mode::Stream | Mode::StreamAsync)
    }

    /// spec/Classification.tla: `ConfigErr`, `Role`, `isAsync`,
    /// `streamed`.
    fn model(&self) -> Option<(bool, bool, bool)> {
        let root = self.root != Root::None;
        let list = SHAPES[self.shape].2.is_some();
        if (root && self.mode == Mode::Property)
            || (self.stream() && (!list || self.root == Root::Subscription))
        {
            return None;
        }
        let external = self.ext && self.federated;
        let method = root
            || match self.mode {
                Mode::Resolve | Mode::Async | Mode::Stream | Mode::StreamAsync => true,
                Mode::Property => false,
                Mode::None => self.args && !external,
            };
        Some((
            method,
            method && matches!(self.mode, Mode::Async | Mode::StreamAsync),
            method && self.stream(),
        ))
    }
}

#[test]
fn generated_registrations_pass_the_server_startup_check() {
    let mut rows = 0;
    let mut failures = Vec::new();
    for root in [Root::None, Root::Query, Root::Mutation, Root::Subscription] {
        for args in [false, true] {
            for ext in [false, true] {
                for federated in [false, true] {
                    for mode in [
                        Mode::None,
                        Mode::Resolve,
                        Mode::Async,
                        Mode::Property,
                        Mode::Stream,
                        Mode::StreamAsync,
                    ] {
                        for (shape, (graphql, _, _)) in SHAPES.iter().enumerate() {
                            rows += 1;
                            let row = Row {
                                root,
                                args,
                                ext,
                                federated,
                                mode,
                                shape,
                            };
                            if let Some(problem) = check(&row) {
                                failures.push(format!(
                                    "root {root:?}, args {args}, ext {ext}, federated {federated}, \
                                     mode {mode:?}, shape {graphql}: {problem}"
                                ));
                            }
                        }
                    }
                }
            }
        }
    }
    assert_eq!(rows, 768);
    assert!(
        failures.is_empty(),
        "{} rows:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

fn check(row: &Row) -> Option<String> {
    let sdl = row.sdl();
    let generated = Generator::new()
        .schema_str("s.graphql", sdl.as_str())
        .config(row.config())
        .render();
    let Some((method, is_async, streamed)) = row.model() else {
        return match generated {
            Ok(_) => Some("accepted a configuration error".to_owned()),
            // A list-stream option on a field that is not a list (or of
            // the subscription root) is located in the SDL.
            Err(e) if row.stream() => {
                let d = &e.diagnostics[0];
                (e.diagnostics.len() != 1
                    || !matches!(d.location, artemis_codegenerator::Location::Sdl { .. })
                    || !d.message.starts_with("list_stream"))
                .then(|| format!("unexpected diagnostics: {e}"))
            }
            Err(_) => None,
        };
    };
    let code = match generated {
        Ok(code) => code,
        Err(e) => return Some(format!("generation failed: {e}")),
    };
    let (_, ty, item) = SHAPES[row.shape];
    // A subscription root field's method returns its event stream, a
    // list stream's the stream of its items.
    let ty = &if row.root == Root::Subscription {
        format!("impl Stream<Item: StreamItem<{ty}>> + Send + use<Self>")
    } else if streamed {
        format!(
            "impl Stream<Item: StreamItem<{}>> + Send + use<Self>",
            item.expect("a list")
        )
    } else {
        ty.to_owned()
    };
    let target = vec![row.parent().to_owned(), "f".to_owned()];
    let stream_ok = if streamed && is_async {
        calls(&code, "list_stream_impl") == [target]
    } else if streamed {
        calls(&code, "resolver").contains(&target) && calls(&code, "list_stream_impl").is_empty()
    } else {
        calls(&code, "list_stream_impl").is_empty()
    };
    if !stream_ok {
        return Some(format!(
            "list stream registration mismatch (streamed={streamed}, is_async={is_async})"
        ));
    }
    let returns = if is_async {
        format!("-> impl Future<Output = Result<{ty}, Error>> + Send;")
    } else {
        format!("-> Result<{ty}, Error>;")
    };
    let pat = "    fn f(";
    // The trait method's signature (wrapped or not), up to its `;`.
    let has_method = code.match_indices(pat).any(|(i, _)| {
        let signature = &code[i..i + code[i..].find(';').map_or(0, |e| e + 1)];
        signature
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace("( ", "(")
            .replace(", )", ")")
            .ends_with(&returns)
    });
    let has_field = code.contains(&format!("    pub f: {ty},\n"));
    if method != has_method || method == has_field {
        return Some(format!(
            "expected {}, generated method {has_method}, field {has_field}",
            if method {
                format!("a method `{returns}`")
            } else {
                "a struct field".to_owned()
            }
        ));
    }
    serve(&sdl, &code).err()
}

/// A subscription root field with a per-event step (sync or async, with
/// and without arguments) registers a subscribe resolver and the event
/// step, and the server accepts both.
#[test]
fn event_steps_pass_the_server_startup_check() {
    let sdl = "type Query { a: Int } type Subscription { s(x: Int): Int! t: [String] }";
    let code = Generator::new()
        .schema_str("s.graphql", sdl)
        .config(
            Config::new()
                .subscription_event("Subscription.s", "u8")
                .subscription_event_async("Subscription.t", "String"),
        )
        .render()
        .unwrap();
    assert_eq!(calls(&code, "subscription_event"), [["s"]]);
    assert_eq!(calls(&code, "subscription_event_impl"), [["t"]]);
    assert_eq!(serve(sdl, &code), Ok(()));
    // An event step alone (without its subscribe resolver) is what the
    // server refuses, so the pairing matters.
    let alone = Server::builder()
        .sdl(sdl)
        .subscription("t", |_| {
            Ok(artemis_server::stream::iter(Vec::<Value>::new()))
        })
        .subscription_event("s", |_| Ok(Value::Null))
        .build();
    assert!(alone.is_err());
}
