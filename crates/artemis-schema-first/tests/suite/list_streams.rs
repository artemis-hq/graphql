//! List-stream resolvers (`stream` on `#[query]`, `#[mutation]`,
//! `#[resolver]`): sync and async setup, `&self`, every parameter role a
//! resolver takes (`#[parent]` included), `Result` error mapping at setup
//! and per item, the free-function form, all checked against the SDL at
//! compile time (`tests/fixtures/list_streams.graphql`) and executed with
//! and without `@stream`.

#![allow(
    clippy::unused_async,
    clippy::unused_async_trait_impl,
    clippy::unnecessary_wraps
)]

use std::fmt;
use std::sync::Arc;

use artemis_schema_first::{query, resolvers};
use artemis_server::stream::{Iter, Stream, iter};
use artemis_server::{Ctx, Error, Request, Server, Value};

/// Application data: the shelves.
struct Library {
    shelves: Vec<(&'static str, Vec<&'static str>)>,
}

#[derive(Debug)]
struct Refused(&'static str);

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Refused {}

/// Mapped through the server's error mapping (a `Result`'s `E` and an
/// item's `Err` both go through it).
impl artemis_server::ToFieldError for Refused {
    fn to_field_error(&self) -> artemis_server::FieldError {
        artemis_server::FieldError::new(self.0)
    }
}

struct Lists {
    words: Vec<&'static str>,
}

#[resolvers(schema = "tests/fixtures/list_streams.graphql")]
impl Lists {
    /// Sync setup, `Result` items: an `Err` item ends the list with a
    /// field error.
    #[query(stream)]
    fn numbers(
        to: i32,
    ) -> Result<impl Stream<Item = Result<i32, Refused>> + Send + 'static, Refused> {
        if to < 0 {
            return Err(Refused("negative"));
        }
        Ok(iter((1..=to).map(|n| {
            if n == 13 {
                Err(Refused("unlucky"))
            } else {
                Ok(n)
            }
        })))
    }

    /// `&self`, an optional argument and the context; nullable items.
    #[query(stream)]
    fn words(
        &self,
        prefix: Option<String>,
        ctx: &Ctx<'_>,
    ) -> Iter<std::vec::IntoIter<Option<String>>> {
        let _ = ctx.path();
        let prefix = prefix.unwrap_or_default();
        iter(
            self.words
                .iter()
                .map(|w| (!w.is_empty()).then(|| format!("{prefix}{w}")))
                .collect::<Vec<_>>(),
        )
    }

    /// Async setup reading shared data.
    #[query(stream)]
    async fn shelves(#[data] library: Arc<Library>) -> impl Stream<Item = Value> + Send + 'static {
        iter(
            library
                .shelves
                .iter()
                .map(|(label, _)| Value::object([("label", Value::from(*label))]))
                .collect::<Vec<_>>(),
        )
    }

    #[query]
    fn count() -> i32 {
        0
    }

    /// A field of an object type, with its parent and data: async setup
    /// with a `Result`, an argument with a default handled in Rust.
    #[resolver(Shelf.books, stream)]
    async fn books(
        #[parent("label")] label: String,
        first: Option<i32>,
        #[data] library: Arc<Library>,
    ) -> Result<impl Stream<Item = Value> + Send + 'static, Error> {
        let first = usize::try_from(first.unwrap_or(10)).map_err(|_| Error::new("negative"))?;
        let titles = library
            .shelves
            .iter()
            .find(|(l, _)| *l == label)
            .map(|(_, t)| t.clone())
            .unwrap_or_default();
        Ok(iter(
            titles
                .into_iter()
                .take(first)
                .map(|t| Value::object([("title", Value::from(t))]))
                .collect::<Vec<_>>(),
        ))
    }
}

/// The free-function form, on the mutation root.
#[artemis_schema_first::mutation("log", stream, schema = "tests/fixtures/list_streams.graphql")]
fn log_numbers(n: i32) -> impl Stream<Item = i32> + Send + 'static {
    iter(0..n)
}

/// A free `#[query(stream)]` without a schema: registered on `Query`.
#[query(stream)]
fn unchecked(#[data] library: &Library) -> impl Stream<Item = usize> + Send + use<> {
    iter(0..library.shelves.len())
}

fn server() -> Server {
    Server::builder()
        .sdl(include_str!("../fixtures/list_streams.graphql"))
        .sdl("extend type Query { unchecked: [Int!]! }")
        .incremental_delivery(true)
        .map_error_impl::<Refused>()
        .app_data(Library {
            shelves: vec![
                ("A", vec!["Dune", "Emma", "Ulysses"]),
                ("B", vec!["Odyssey"]),
            ],
        })
        .register(Lists {
            words: vec!["a", "", "b"],
        })
        .register((register_log_numbers, register_unchecked))
        .build()
        .unwrap()
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

fn execute(server: &Server, query: &str) -> String {
    rt().block_on(server.execute(Request::new(query)))
        .to_json_string()
}

fn incremental(server: &Server, query: &str) -> Vec<String> {
    rt().block_on(async {
        match server.execute_incremental(Request::new(query)).await {
            Err(response) => vec![response.to_json_string()],
            Ok(mut stream) => {
                let mut out = Vec::new();
                while let Some(payload) = stream.next().await {
                    out.push(payload.to_json_string());
                }
                out
            }
        }
    })
}

#[test]
fn list_streams_are_collected_without_stream() {
    let server = server();
    assert_eq!(
        execute(
            &server,
            r#"{ numbers(to: 3) words(prefix: "-") shelves { label books(first: 2) { title } } unchecked }"#
        ),
        r#"{"data":{"numbers":[1,2,3],"words":["-a",null,"-b"],"shelves":[{"label":"A","books":[{"title":"Dune"},{"title":"Emma"}]},{"label":"B","books":[{"title":"Odyssey"}]}],"unchecked":[0,1]}}"#
    );
    assert_eq!(
        execute(&server, "mutation { log(n: 3) }"),
        r#"{"data":{"log":[0,1,2]}}"#
    );
}

#[test]
fn list_streams_stream_their_items() {
    let server = server();
    assert_eq!(
        incremental(&server, "{ numbers(to: 3) @stream(initialCount: 1) }"),
        [
            r#"{"data":{"numbers":[1]},"pending":[{"id":"0","path":["numbers"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[2]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[3]}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
    // A field of an object type, below a list: one stream per parent.
    let payloads = incremental(
        &server,
        "{ shelves { label books @stream(initialCount: 0) { title } } }",
    );
    let all = payloads.join("\n");
    assert!(all.contains(r#""items":[{"title":"Dune"}]"#), "{all}");
    assert!(all.contains(r#""items":[{"title":"Odyssey"}]"#), "{all}");
    assert!(
        payloads.last().unwrap().ends_with(r#""hasNext":false}"#),
        "{all}"
    );
}

#[test]
fn setup_and_item_errors_are_field_errors() {
    let server = server();
    // Setup refused: the (non-null) list's field error nulls the data.
    let out = execute(&server, "{ numbers(to: -1) }");
    assert!(out.contains(r#""message":"negative""#), "{out}");
    assert!(out.contains(r#""data":null"#), "{out}");
    // An `Err` item ends the list with a field error at the list field.
    let out = execute(&server, "{ numbers(to: 20) }");
    assert!(out.contains(r#""message":"unlucky""#), "{out}");
    assert!(out.contains(r#""path":["numbers"]"#), "{out}");
    let payloads = incremental(&server, "{ numbers(to: 20) @stream(initialCount: 12) }");
    let all = payloads.join("\n");
    assert!(
        all.contains(r#""completed":[{"id":"0","errors":[{"message":"unlucky""#),
        "{all}"
    );
    // An async setup error.
    let out = execute(&server, "{ shelves { books(first: -1) { title } } }");
    assert!(out.contains(r#""message":"negative""#), "{out}");
}

struct ShelfStreamRenames;

#[resolvers(Shelf)]
impl ShelfStreamRenames {
    #[resolver("books", stream)]
    fn list_after() -> impl Stream<Item = Value> + Send + 'static {
        iter([Value::object([("title", Value::from("After"))])])
    }

    #[resolver(stream, "otherBooks")]
    fn list_before() -> impl Stream<Item = Value> + Send + 'static {
        iter([Value::object([("title", Value::from("Before"))])])
    }
}

#[test]
fn default_type_resolver_positional_rename_with_stream_in_either_order() {
    let server = Server::builder()
        .sdl(
            "
            type Query { shelf: Shelf! }
            type Shelf { books: [Book!]! otherBooks: [Book!]! }
            type Book { title: String! }
            ",
        )
        .query("shelf", |_| {
            Ok(Value::Object(artemis_server::OrderedMap::new()))
        })
        .register(ShelfStreamRenames)
        .build()
        .unwrap();
    assert_eq!(
        execute(
            &server,
            "{ shelf { books { title } otherBooks { title } } }"
        ),
        r#"{"data":{"shelf":{"books":[{"title":"After"}],"otherBooks":[{"title":"Before"}]}}}"#
    );
}
