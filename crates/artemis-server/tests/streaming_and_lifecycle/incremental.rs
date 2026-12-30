//! Incremental delivery (`@defer` / `@stream`) through the server: the
//! builder option, `execute_incremental` and `subscribe`, async-list
//! resolvers and their startup checks, the request scope living until the
//! last payload, error mapping and masking in subsequent payloads, and a
//! federation subgraph.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::common::{build_err, message, problems};
use artemis_dataloader::BatchLoader;
use artemis_server::stream;
use artemis_server::{
    DiagnosticCode, Error, ErrorOrigin, FieldError, Request, Server, ServerBuilder, Value,
};
use artemis_test::{TestResponse, Tester, block_on};

const SDL: &str = r"
    type Query { user(id: Int!): User numbers(to: Int!): [Int!]! secret: String broken: [Int] }
    type User { id: Int! name: String! bio: String friends: [User!]! }
";

struct BioLoader {
    calls: Arc<AtomicUsize>,
}

impl BatchLoader for BioLoader {
    type Key = i64;
    type Value = String;
    type Error = String;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, String>> + Send {
        self.calls.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok(keys.iter().map(|k| (*k, format!("bio {k}"))).collect()))
    }
}

fn user(id: i64) -> Value {
    Value::object([
        ("id", Value::Int(id)),
        ("name", Value::String(format!("user {id}"))),
    ])
}

fn builder(calls: &Arc<AtomicUsize>) -> ServerBuilder {
    let calls = Arc::clone(calls);
    Server::builder()
        .sdl(SDL)
        .incremental_delivery(true)
        .loader_factory(move || {
            artemis_dataloader::DataLoader::new(BioLoader {
                calls: Arc::clone(&calls),
            })
        })
        .query("user", |ctx| {
            let id: i64 = ctx.arg("id")?;
            Ok(user(id))
        })
        .query("numbers", |ctx| {
            let to: i64 = ctx.arg("to")?;
            Ok(stream::iter(1..=to))
        })
        .query("secret", |_| -> Result<Value, Error> {
            Err(Error::internal_message("database password is hunter2"))
        })
        .query("broken", |_| {
            Ok(stream::iter(vec![
                Ok(Value::Int(1)),
                Err(Error::internal_message("stream backend exploded")),
            ]))
        })
        .resolver("User", "bio", |ctx| {
            let id = ctx
                .parent_value()
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64);
            let loader = ctx.loader::<BioLoader>()?;
            Ok(async move {
                loader
                    .load(id.unwrap_or_default())
                    .await
                    .map_err(Error::internal_message)
            })
        })
        .resolver("User", "friends", |ctx| {
            let id = ctx
                .parent_value()
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or_default();
            Ok(Value::List((1..=3).map(|i| user(id * 10 + i)).collect()))
        })
}

/// Every payload of `query` as JSON (or the request error).
async fn collect(server: &Server, query: &str) -> Vec<String> {
    match Tester::new(server.clone())
        .query(query)
        .execute_incremental()
        .await
    {
        Err(response) => vec![response.to_json_string()],
        Ok(stream) => stream
            .collect()
            .await
            .iter()
            .map(TestResponse::to_json_string)
            .collect(),
    }
}

#[test]
fn deferred_fields_load_through_the_request_scope_until_the_last_payload() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = builder(&calls).build().unwrap();
    let payloads = block_on(collect(
        &server,
        "{ user(id: 1) { name ... @defer { bio friends { name ... @defer { bio } } } } }",
    ));
    assert_eq!(
        payloads,
        [
            r#"{"data":{"user":{"name":"user 1"}},"pending":[{"id":"0","path":["user"]}],"hasNext":true}"#,
            r#"{"pending":[{"id":"1","path":["user","friends",0]},{"id":"2","path":["user","friends",1]},{"id":"3","path":["user","friends",2]}],"incremental":[{"id":"0","data":{"bio":"bio 1","friends":[{"name":"user 11"},{"name":"user 12"},{"name":"user 13"}]}}],"completed":[{"id":"0"}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"1","data":{"bio":"bio 11"}},{"id":"2","data":{"bio":"bio 12"}},{"id":"3","data":{"bio":"bio 13"}}],"completed":[{"id":"1"},{"id":"2"},{"id":"3"}],"hasNext":false}"#,
        ]
    );
    // One wave for the first fragment, one for the three nested ones.
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn execute_returns_the_merged_result_and_subscribe_streams() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = builder(&calls).build().unwrap();
    let query =
        "{ user(id: 2) { name ... @defer { bio } } numbers(to: 3) @stream(initialCount: 1) }";
    let merged = block_on(server.execute(Request::new(query)));
    assert_eq!(
        merged.to_json_string(),
        r#"{"data":{"user":{"name":"user 2","bio":"bio 2"},"numbers":[1,2,3]}}"#
    );
    let streamed: Vec<String> = block_on(async {
        let mut stream = server.subscribe(Request::new(query)).await.unwrap();
        let mut out = Vec::new();
        while let Some(p) = stream.next().await {
            out.push(p.to_json_string());
        }
        out
    });
    assert_eq!(
        streamed,
        [
            r#"{"data":{"user":{"name":"user 2"},"numbers":[1]},"pending":[{"id":"0","path":["user"]},{"id":"1","path":["numbers"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"1","items":[2]}],"hasNext":true}"#,
            // The deferred fragment's load is dispatched before the stream
            // resumes (I-6, `spec/IncrementalDispatch.tla` in artemis-core):
            // a ready stream no longer holds it back until the stream ends.
            r#"{"incremental":[{"id":"0","data":{"bio":"bio 2"}},{"id":"1","items":[3]}],"completed":[{"id":"0"}],"hasNext":true}"#,
            // The async list's end is only known when it is polled again.
            r#"{"completed":[{"id":"1"}],"hasNext":false}"#,
        ]
    );
    // The payloads add up to `execute`'s result.
    let incremental = block_on(async {
        Tester::new(server.clone())
            .query(query)
            .execute_incremental()
            .await
            .unwrap()
            .collect_incremental()
            .await
    });
    assert_eq!(incremental.merged().response(), &merged);
}

#[test]
fn errors_in_subsequent_payloads_are_mapped_and_masked() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = builder(&calls).build().unwrap();
    let payloads = block_on(collect(
        &server,
        "{ user(id: 1) { id } ... @defer { secret } broken @stream }",
    ));
    let all = payloads.join("\n");
    assert!(!all.contains("hunter2"), "{all}");
    assert!(!all.contains("exploded"), "{all}");
    assert!(
        all.contains(
            r#"{"id":"0","data":{"secret":null},"errors":[{"message":"Internal server error""#
        ),
        "{all}"
    );
    assert!(
        all.contains(r#""completed":[{"id":"1","errors":[{"message":"Internal server error""#),
        "{all}"
    );
    assert!(payloads.last().unwrap().ends_with(r#""hasNext":false}"#));
}

#[test]
fn errors_in_subsequent_payloads_apply_fallback_and_transformers_once() {
    let calls = Arc::new(AtomicUsize::new(0));
    let origins = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&origins);
    let server = builder(&calls)
        .fallback_error_mapper(|_| FieldError::new("unavailable"))
        .transform_field_error(move |err, origin| {
            seen.lock().unwrap().push(origin);
            err.extensions
                .insert("tagged".to_owned(), Value::Boolean(true));
        })
        .build()
        .unwrap();
    let payloads = block_on(collect(
        &server,
        "{ user(id: 1) { id } ... @defer { secret } broken @stream }",
    ));
    let all = payloads.join("\n");
    assert_eq!(
        all.matches(r#""message":"unavailable""#).count(),
        2,
        "{all}"
    );
    assert_eq!(all.matches(r#""tagged":true"#).count(), 2, "{all}");
    assert!(!all.contains("Internal server error"), "{all}");
    assert_eq!(
        *origins.lock().unwrap(),
        [ErrorOrigin::UnmappedInternal, ErrorOrigin::UnmappedInternal]
    );
}

#[test]
fn list_streams_are_collected_without_stream() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server = builder(&calls).build().unwrap();
    let response = block_on(server.execute(Request::new("{ numbers(to: 4) }")));
    assert_eq!(
        response.to_json_string(),
        r#"{"data":{"numbers":[1,2,3,4]}}"#
    );
}

#[test]
fn incremental_delivery_is_off_by_default() {
    let server = Server::builder()
        .sdl("type Query { a: Int b: Int }")
        .query("a", |_| Ok(1))
        .query("b", |_| Ok(2))
        .build()
        .unwrap();
    let payloads = block_on(collect(&server, "{ a ... @defer { b } }"));
    assert_eq!(
        payloads,
        [
            r#"{"errors":[{"message":"Unknown directive \"@defer\".","locations":[{"line":1,"column":9}]}]}"#
        ]
    );
    // Without an active directive, execute_incremental is execute.
    let payloads = block_on(collect(&server, "{ a b }"));
    assert_eq!(payloads, [r#"{"data":{"a":1,"b":2}}"#]);
}

#[test]
fn list_stream_registrations_are_verified() {
    let err = build_err(
        Server::builder()
            .sdl("type Query { n: Int items: [Int] } type Subscription { s: [Int] }")
            .query("n", |_| Ok(1))
            .query("n", |_| Ok(stream::iter([1])))
            .query("items", |_| Ok(stream::iter([1])))
            .query("items", |_| Ok(vec![1]))
            .query("missing", |_| Ok(stream::iter([1])))
            .resolver("Subscription", "s", |_| Ok(stream::iter([1]))),
    );
    let mut found = problems(&err);
    found.sort_by_key(|(code, coord)| (code.as_str(), coord.clone()));
    assert_eq!(
        found,
        [
            (
                DiagnosticCode::DuplicateResolver,
                Some("Query.items".to_owned())
            ),
            (
                DiagnosticCode::DuplicateResolver,
                Some("Query.n".to_owned())
            ),
            (
                DiagnosticCode::MissingSubscribeResolver,
                Some("Subscription.s".to_owned())
            ),
            (
                DiagnosticCode::ResolverOnSubscriptionField,
                Some("Subscription.s".to_owned())
            ),
            (
                DiagnosticCode::UnknownField,
                Some("Query.missing".to_owned())
            ),
        ],
        "{err}"
    );
    let err = build_err(
        Server::builder()
            .sdl("type Query { n: Int! }")
            .query("n", |_| Ok(stream::iter([1]))),
    );
    assert!(message(&err, DiagnosticCode::NotAListField).contains("not a list"));
}

#[test]
fn dropping_the_stream_cancels_pending_work() {
    struct Flag(Arc<AtomicUsize>);
    impl Drop for Flag {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let dropped = Arc::new(AtomicUsize::new(0));
    let d = Arc::clone(&dropped);
    let server = Server::builder()
        .sdl("type Query { ticks: [Int!]! }")
        .incremental_delivery(true)
        .query("ticks", move |_| {
            let flag = Flag(Arc::clone(&d));
            Ok(stream::iter((0..).inspect(move |_| {
                let _keep = &flag;
            })))
        })
        .build()
        .unwrap();
    block_on(async {
        let mut stream = server
            .execute_incremental(Request::new("{ ticks @stream(initialCount: 2) }"))
            .await
            .unwrap();
        assert_eq!(
            stream.next().await.unwrap().to_json_string(),
            r#"{"data":{"ticks":[0,1]},"pending":[{"id":"0","path":["ticks"]}],"hasNext":true}"#
        );
        assert_eq!(
            stream.next().await.unwrap().to_json_string(),
            r#"{"incremental":[{"id":"0","items":[2]}],"hasNext":true}"#
        );
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        drop(stream);
    });
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
}

const SUBGRAPH_SDL: &str = r#"
    extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
    type Query { topProducts: [Product!]! }
    type Product @key(fields: "id") { id: ID! name: String! reviews: [String!]! }
"#;

fn product(id: &str) -> Value {
    Value::object([
        ("__typename", Value::from("Product")),
        ("id", Value::String(id.to_owned())),
        ("name", Value::String(format!("product {id}"))),
    ])
}

#[test]
fn federation_subgraphs_support_incremental_delivery() {
    let server = Server::builder()
        .sdl(SUBGRAPH_SDL)
        .incremental_delivery(true)
        .query("topProducts", |_| Ok(vec![product("1"), product("2")]))
        .resolver("Product", "reviews", |ctx| {
            let id = ctx
                .parent_value()
                .as_object()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            Ok(stream::iter(
                (1..=2).map(move |i| format!("review {i} of {id}")),
            ))
        })
        .entity("Product", |_ctx, rep| {
            Ok(rep.get("id").and_then(Value::as_str).map(product))
        })
        .build()
        .unwrap();
    assert!(server.is_federated());
    // The subgraph SDL does not advertise the built-in directives.
    let sdl = server.service_sdl().unwrap();
    assert!(!sdl.contains("directive @defer"), "{sdl}");
    assert!(!sdl.contains("directive @stream"), "{sdl}");

    let request = Request::new(
        r"query($r: [_Any!]!) { _entities(representations: $r) { ... on Product { name ... @defer { reviews @stream(initialCount: 1) } } } }",
    )
    .variable(
        "r",
        Value::List(vec![Value::object([
            ("__typename", Value::from("Product")),
            ("id", Value::from("7")),
        ])]),
    );
    let payloads: Vec<String> = block_on(async {
        let mut stream = server.execute_incremental(request).await.unwrap();
        let mut out = Vec::new();
        while let Some(p) = stream.next().await {
            out.push(p.to_json_string());
        }
        out
    });
    assert_eq!(
        payloads,
        [
            r#"{"data":{"_entities":[{"name":"product 7"}]},"pending":[{"id":"0","path":["_entities",0]}],"hasNext":true}"#,
            r#"{"pending":[{"id":"1","path":["_entities",0,"reviews"]}],"incremental":[{"id":"0","data":{"reviews":["review 1 of 7"]}},{"id":"1","items":["review 2 of 7"]}],"completed":[{"id":"0"}],"hasNext":true}"#,
            r#"{"completed":[{"id":"1"}],"hasNext":false}"#,
        ]
    );
}
