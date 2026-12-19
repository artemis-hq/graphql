//! `merge_incremental` against the real publisher (the server side that
//! crates/artemis-core/spec/Publisher.tla models): every payload sequence
//! the server sends for the query shapes Publisher.tla's scenarios name
//! (nested, shared, stream in a fragment, best id, mixed, orphan), with
//! and without failures, is accepted by the checker (no false alarm), and
//! when nothing fails the merged data is the data `execute` returns.

use artemis_server::{Error, Server, Value, stream};
use artemis_test::{Tester, block_on};

const SDL: &str = r"
    type Query { a: A b: String c: String list: [Item!] list2: [Int!] bad: String! }
    type A { b: String c: String a: A bad: String! }
    type Item { x: Int y: String bad: String! }
";

fn a(depth: u8) -> Value {
    let mut fields = vec![("b", Value::from("ab")), ("c", Value::from("ac"))];
    if depth > 0 {
        fields.push(("a", a(depth - 1)));
    }
    Value::object(fields)
}

fn item(i: i64) -> Value {
    Value::object([("x", Value::from(i)), ("y", Value::from(format!("y{i}")))])
}

fn tester() -> Tester {
    let server = Server::builder()
        .sdl(SDL)
        .incremental_delivery(true)
        .query("a", |_| Ok(a(2)))
        .query("b", |_| Ok("b"))
        .query("c", |_| Ok("c"))
        .query("bad", |_| -> Result<Value, Error> {
            Err(Error::new("bad"))
        })
        .resolver("A", "bad", |_| -> Result<Value, Error> {
            Err(Error::new("A.bad"))
        })
        .resolver("Item", "bad", |_| -> Result<Value, Error> {
            Err(Error::new("Item.bad"))
        })
        .query("list", |_| Ok(stream::iter((1..=3).map(item))))
        .query("list2", |_| Ok(stream::iter(1..=3_i64)))
        .build()
        .expect("valid server");
    Tester::new(server)
}

/// Shapes without failures: the merge equals `execute` (keys sorted: the
/// merge appends deferred fields).
const CLEAN: &[&str] = &[
    // nested
    r#"{ ... @defer(label: "P") { ... @defer(label: "F") { b } c } }"#,
    "{ a { b ... @defer { c a { b ... @defer { c } } } } }",
    // shared
    "{ ... @defer { c ... @defer { b a { b } } } ... @defer { b } }",
    // stream in a fragment
    "{ ... @defer { list @stream { x } } b }",
    "{ ... @defer { list @stream(initialCount: 1) { x } } ... @defer { list @stream(initialCount: 1) { x } } }",
    // best id
    "{ a { b } ... @defer { a { b } } a { ... @defer { b c } } }",
    // mixed: a stream in a fragment, a fragment in a stream
    "{ ... @defer { list2 @stream } list @stream { x ... @defer { y } } }",
    "{ list @stream(initialCount: 2) { ... @defer { y ... @defer { x } } } }",
    "{ list2 @stream(initialCount: 3) list @stream(initialCount: 0) { x } }",
];

/// Shapes with failures: accepted, with the errors reported.
const FAILING: &[&str] = &[
    // nested, the parent fails
    "{ a { ... @defer { ... @defer { b } bad } } }",
    // shared, failing
    "{ a { ... @defer { c ... @defer { b bad } } ... @defer { b bad } } }",
    // stream in a fragment whose sibling fails
    "{ ... @defer { list @stream { x } } ... @defer { list @stream { x } bad } }",
    // best id, the longer path fails
    "{ a { b } ... @defer { a { b } } a { ... @defer { b c bad } } }",
    // mixed
    "{ ... @defer { list2 @stream bad } list @stream { x ... @defer { y bad } } }",
    // orphan: the stream's fragment fails before it is announced
    "{ ... @defer { list @stream { x } bad } }",
    // a failing stream item
    "{ list @stream(initialCount: 0) { x bad } b }",
];

fn sorted(v: &Value) -> Value {
    match v {
        Value::Object(o) => {
            let mut fields: Vec<(String, Value)> =
                o.iter().map(|(k, v)| (k.clone(), sorted(v))).collect();
            fields.sort_by(|x, y| x.0.cmp(&y.0));
            Value::object(fields)
        }
        Value::List(l) => Value::List(l.iter().map(sorted).collect()),
        other => other.clone(),
    }
}

fn collect(t: &Tester, query: &str) -> artemis_test::Incremental {
    block_on(async {
        t.query(query)
            .execute_incremental()
            .await
            .unwrap_or_else(|r| panic!("{query}: request error {r:?}"))
            .collect_incremental()
            .await
    })
}

#[test]
fn every_clean_shape_merges_into_the_executed_data() {
    let t = tester();
    for query in CLEAN {
        let incremental = collect(&t, query);
        assert!(incremental.payloads().len() > 1, "{query}: not incremental");
        let executed = t.execute_blocking(*query);
        executed.assert_ok();
        incremental.merged().assert_ok();
        assert_eq!(
            sorted(incremental.merged().data()),
            sorted(executed.data()),
            "{query}\n{:#?}",
            incremental.payloads_to_json_strings()
        );
    }
}

#[test]
fn every_failing_shape_is_accepted_with_its_errors() {
    let t = tester();
    for query in FAILING {
        let incremental = collect(&t, query);
        assert!(incremental.payloads().len() > 1, "{query}: not incremental");
        let json = incremental.payloads_to_json_strings().join("\n");
        assert!(json.contains("\"errors\""), "{query}: no errors\n{json}");
    }
}
