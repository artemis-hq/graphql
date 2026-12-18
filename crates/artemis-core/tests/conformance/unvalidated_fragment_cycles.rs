//! Fragment cycles in documents executed with validation off
//! (`ExecutionRequest::validate = false`; validation rejects them all).
//!
//! - A cycle within one selection set is expanded once, deferred or not: a
//!   plain spread of a fragment already visited is skipped (spec
//!   `CollectFields`), and so is a deferred spread of a fragment that is
//!   being expanded. Before the fix the deferred one recursed until the
//!   stack overflowed on the incremental paths.
//! - A cycle through a field (`fragment F on O { kid { ...F } }`) has no
//!   finite expansion: it recursed for as long as the resolvers returned
//!   objects, on every entry point. It is now rejected before execution
//!   with validation's error.
//!
//! Each case runs on a thread with a small stack, so a regression aborts
//! quickly instead of depending on the default stack size.

#[path = "../incremental/harness.rs"]
mod harness;

use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use artemis_core::{
    ExecutionResponse, Schema, SchemaBuilder, Stream, Value, execute, execute_incremental,
    subscribe, subscription,
};
use harness::{Case, Kind, World, block_on, check, render, wire};

const SDL: &str = r"
type Query { a: Int obj: O objs: [O] }
type Mutation { m: O }
type Subscription { s: O }
type O { a: Int b: Int kid: O }
";

fn schema() -> Schema {
    let mut b = SchemaBuilder::new().add_sdl(SDL).incremental_delivery(true);
    for (t, f, k) in [
        ("Query", "obj", Kind::Sync),
        ("Query", "objs", Kind::Sync),
        ("Mutation", "m", Kind::Sync),
        ("O", "b", Kind::Async),
    ] {
        b = wire(b, t, f, k);
    }
    // `kid` returns an object at every level: only the document bounds the
    // depth.
    b = b.sync_resolver("O", "kid", |_| {
        Ok(Value::object([("a", Value::Int(2)), ("b", Value::Int(3))]))
    });
    b = b.sync_subscription("Subscription", "s", |_| {
        Ok(subscription::event_stream(subscription::iter(
            (0..2).map(|i| Ok(Value::object([("a", Value::Int(i))]))),
        )))
    });
    b.build().expect("schema")
}

const ROOT: &str =
    r#"{"a":0,"obj":{"a":1,"b":{"$at":1,"$v":2}},"objs":[{"a":1,"b":3}],"m":{"a":1,"b":2}}"#;

fn unvalidated(query: &str) -> Case {
    let mut case = Case::new(query, ROOT);
    case.validate = false;
    case
}

/// Run `f` on a thread with a 1 MiB stack.
fn small_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(1 << 20)
        .spawn(f)
        .expect("thread")
        .join()
        .expect("no panic")
}

fn drain<S: Stream<Item = ExecutionResponse> + Unpin>(mut stream: S, world: &World) -> Vec<String> {
    let mut cx = Context::from_waker(Waker::noop());
    let mut out = Vec::new();
    loop {
        match Pin::new(&mut stream).poll_next(&mut cx) {
            Poll::Ready(Some(r)) => out.push(r.to_json_string()),
            Poll::Ready(None) => break,
            Poll::Pending => {
                world.tick();
                assert!(world.now_tick() < 150, "stuck");
            }
        }
    }
    out
}

/// `(execute, execute_incremental payloads)` as JSON.
fn both(query: &'static str) -> (String, Vec<String>) {
    small_stack(move || {
        let schema = schema();
        let case = unvalidated(query);
        let world = World::default();
        let plain = block_on(execute(&schema, case.request(&world)), &world).to_json_string();
        assert_eq!(world.live(), 0);
        let world = World::default();
        let incremental = match block_on(execute_incremental(&schema, case.request(&world)), &world)
        {
            Ok(stream) => drain(stream, &world),
            Err(r) => vec![r.to_json_string()],
        };
        assert_eq!(world.live(), 0);
        // Fast and general incremental paths agree, at every truncation.
        check(&schema, &case);
        (plain, incremental)
    })
}

#[test]
fn deferred_self_spread_is_expanded_once() {
    let (plain, incremental) = both("{ ...F } fragment F on Query { a ...F @defer }");
    assert_eq!(plain, r#"{"data":{"a":0}}"#);
    assert_eq!(incremental, [r#"{"data":{"a":0}}"#]);
}

#[test]
fn deferred_cycles_in_one_selection_set() {
    for (query, plain, incremental) in [
        // Mutual, both deferred.
        (
            "{ ...F } fragment F on Query { a ...G @defer } fragment G on Query { obj { a } ...F @defer }",
            r#"{"data":{"a":0,"obj":{"a":1}}}"#,
            vec![
                r#"{"data":{"a":0},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
                r#"{"incremental":[{"id":"0","data":{"obj":{"a":1}}}],"completed":[{"id":"0"}],"hasNext":false}"#,
            ],
        ),
        // Through an inline fragment, with a label.
        (
            r#"{ ...F } fragment F on Query { a ... on Query { ...F @defer(label: "x") } }"#,
            r#"{"data":{"a":0}}"#,
            vec![r#"{"data":{"a":0}}"#],
        ),
        // The outer spread deferred too: one deferred fragment.
        (
            "{ ...F @defer } fragment F on Query { a ...F @defer }",
            r#"{"data":{"a":0}}"#,
            vec![
                r#"{"data":{},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
                r#"{"incremental":[{"id":"0","data":{"a":0}}],"completed":[{"id":"0"}],"hasNext":false}"#,
            ],
        ),
        // Deferred, then plain back to the first.
        (
            "{ ...F } fragment F on Query { a ...G @defer } fragment G on Query { obj { a } ...F }",
            r#"{"data":{"a":0,"obj":{"a":1}}}"#,
            vec![
                r#"{"data":{"a":0},"pending":[{"id":"0","path":[]}],"hasNext":true}"#,
                r#"{"incremental":[{"id":"0","data":{"obj":{"a":1}}}],"completed":[{"id":"0"}],"hasNext":false}"#,
            ],
        ),
        // Below a field, in a stream item.
        (
            "{ objs @stream(initialCount: 0) { ...F } } fragment F on O { a ...F @defer }",
            r#"{"data":{"objs":[{"a":1}]}}"#,
            vec![
                r#"{"data":{"objs":[]},"pending":[{"id":"0","path":["objs"]}],"hasNext":true}"#,
                r#"{"incremental":[{"id":"0","items":[{"a":1}]}],"completed":[{"id":"0"}],"hasNext":false}"#,
            ],
        ),
    ] {
        let (got_plain, got_incremental) = both(query);
        assert_eq!(got_plain, plain, "{query}");
        assert_eq!(got_incremental, incremental, "{query}");
    }
}

/// A plain cycle in one selection set was already expanded once; unchanged.
#[test]
fn plain_cycle_in_one_selection_set_unchanged() {
    let (plain, incremental) = both("{ ...F } fragment F on Query { a ...F }");
    assert_eq!(plain, r#"{"data":{"a":0}}"#);
    assert_eq!(incremental, [r#"{"data":{"a":0}}"#]);
}

#[test]
fn cycles_through_a_field_are_rejected() {
    for (query, error) in [
        (
            "{ obj { ...F } } fragment F on O { a kid { ...F } }",
            r#"{"errors":[{"message":"Cannot spread fragment \"F\" within itself.","locations":[{"line":1,"column":44}]}]}"#,
        ),
        (
            "{ obj { ...F } } fragment F on O { a kid { ...F @defer } }",
            r#"{"errors":[{"message":"Cannot spread fragment \"F\" within itself.","locations":[{"line":1,"column":44}]}]}"#,
        ),
        (
            "{ obj { ...F } } fragment F on O { ...G @defer } fragment G on O { kid { ... on O { ...F } } }",
            r#"{"errors":[{"message":"Cannot spread fragment \"F\" within itself via G.","locations":[{"line":1,"column":85}]}]}"#,
        ),
        (
            "{ objs @stream(initialCount: 0) { ...F } } fragment F on O { a kid { b ...F } }",
            r#"{"errors":[{"message":"Cannot spread fragment \"F\" within itself.","locations":[{"line":1,"column":72}]}]}"#,
        ),
    ] {
        let (plain, incremental) = both(query);
        assert_eq!(plain, error, "{query}");
        assert_eq!(incremental, [error], "{query}");
    }
}

#[test]
fn cycle_through_a_field_in_a_mutation_and_a_subscription() {
    small_stack(|| {
        let schema = schema();
        let world = World::default();
        let case = unvalidated("mutation { m { ...F } } fragment F on O { a kid { ...F } }");
        let r = block_on(execute(&schema, case.request(&world)), &world);
        assert_eq!(
            r.to_json_string(),
            r#"{"errors":[{"message":"Cannot spread fragment \"F\" within itself.","locations":[{"line":1,"column":51}]}]}"#
        );

        let world = World::default();
        let case = unvalidated("subscription { s { ...F } } fragment F on O { a kid { ...F } }");
        let Err(r) = block_on(subscribe(&schema, case.request(&world)), &world) else {
            panic!("a request error");
        };
        assert_eq!(
            r.to_json_string(),
            r#"{"errors":[{"message":"Cannot spread fragment \"F\" within itself.","locations":[{"line":1,"column":55}]}]}"#
        );

        // Within one selection set: each event expands it once.
        let world = World::default();
        let case = unvalidated("subscription { s { ...F } } fragment F on O { a ...F @defer }");
        let stream = block_on(subscribe(&schema, case.request(&world)), &world).expect("stream");
        assert_eq!(
            drain(stream, &world),
            [r#"{"data":{"s":{"a":0}}}"#, r#"{"data":{"s":{"a":1}}}"#]
        );
    });
}

/// Unchanged: with validation on, every cycle is a validation error.
#[test]
fn validated_documents_report_every_cycle() {
    let schema = schema();
    for query in [
        "{ ...F } fragment F on Query { a ...F @defer }",
        "{ ...F } fragment F on Query { a ...F }",
        "{ obj { ...F } } fragment F on O { a kid { ...F } }",
    ] {
        let world = World::default();
        let r = block_on(
            execute(&schema, Case::new(query, ROOT).request(&world)),
            &world,
        );
        assert!(r.data.is_none(), "{query}");
        assert!(
            r.errors[0]
                .message
                .starts_with("Cannot spread fragment \"F\" within itself"),
            "{query}: {}",
            render(&r)
        );
    }
}

/// A cycle the operation does not reach, and the same fragment at several
/// levels without a cycle, execute normally.
#[test]
fn no_cycle_reached() {
    let (plain, _) = both(
        "{ obj { ...F kid { ...F } } } fragment F on O { a } fragment G on O { kid { ...G } }",
    );
    assert_eq!(plain, r#"{"data":{"obj":{"a":1,"kid":{"a":2}}}}"#);
}
