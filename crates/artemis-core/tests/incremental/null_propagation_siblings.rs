//! A null propagating out of an object whose other fields are still
//! pending (found by the random differential of PR #43).
//!
//! The executor completes an object's fields in one pass and joins the ones
//! that suspend. When a non-null field of the object resolves to null, the
//! object itself becomes null (or the null propagates further, to the
//! nearest nullable ancestor) with one error for that position; its pending
//! siblings are still awaited, their own errors are reported (each at its
//! own position: the spec's one-error-per-position rule), and their futures
//! and item streams are dropped once joined, or as soon as the response is
//! dropped.
//!
//! The owned-parent hybrid path (custom resolvers mixed with fields read
//! from an owned parent object whose keys do not match the selection)
//! stopped building the object's entries once a field had bubbled and
//! registered the fields started after that under slot 0; joining two or
//! more pending fields then wrote into the empty map and panicked with
//! `index out of bounds` (`OrderedMap::set_value_at`). Every shape below
//! compares the response with an oracle that never had the bug: the same
//! request with a no-op instrumentation (which takes the borrowed path),
//! and the same request with the parent object's keys in selection order
//! (the in-place path). It also checks the error and the nulled position
//! directly, that every resolver future and item stream is gone at the end,
//! and that dropping the response early drops them too.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use crate::harness::{Case, Kind, Mode, World, block_on, check, render, wire};
use artemis_core::{
    ExecutionResponse, Instrumentation, PathSegment, Schema, SchemaBuilder, Stream, Value, execute,
    execute_incremental, subscribe, subscription,
};

const SDL: &str = r"
type Query {
  obj: O
  objA: O
  objP: O
  objNN: O!
  objs: [O]
  objsNN: [O!]
  streamed: [O]
}
type Mutation { m: O after: String }
type Subscription { s: O }
type O {
  id: ID!
  sNN: String!
  aNN: String!
  nnItems: [Int!]!
  plain: String
  sync: String
  async: String
  async2: String
  list: [Int]
  syncList: [Int]
  asyncList: [Int]
  asyncObj: P
  streamObjs: [P]
  kid: O
  child: O
  childNN: O!
}
type P { x: String ax: String }
";

fn schema() -> Schema {
    let mut b = SchemaBuilder::new().add_sdl(SDL).incremental_delivery(true);
    for (t, f, k) in [
        ("Query", "obj", Kind::Sync),
        ("Query", "objA", Kind::Async),
        ("Query", "objNN", Kind::Sync),
        ("Query", "objs", Kind::Sync),
        ("Query", "objsNN", Kind::Sync),
        ("Query", "streamed", Kind::AsyncList),
        ("Mutation", "m", Kind::Sync),
        ("Mutation", "after", Kind::Async),
        ("O", "sNN", Kind::Sync),
        ("O", "aNN", Kind::Async),
        ("O", "sync", Kind::Sync),
        ("O", "async", Kind::Async),
        ("O", "async2", Kind::Async),
        ("O", "syncList", Kind::Sync),
        ("O", "asyncList", Kind::AsyncList),
        ("O", "asyncObj", Kind::Async),
        ("O", "streamObjs", Kind::AsyncList),
        ("O", "kid", Kind::Sync),
        ("O", "child", Kind::Sync),
        ("O", "childNN", Kind::Sync),
        ("P", "ax", Kind::Async),
    ] {
        b = wire(b, t, f, k);
    }
    b = b.sync_subscription("Subscription", "s", |ctx| {
        let event = ctx
            .parent
            .as_object()
            .and_then(|o| o.get("s"))
            .cloned()
            .unwrap_or(Value::Null);
        Ok(subscription::event_stream(subscription::iter(
            [event.clone(), event].into_iter().map(Ok),
        )))
    });
    b.build().expect("schema")
}

/// The non-null field that resolves to null.
#[derive(Clone, Copy, Debug)]
enum Bubble {
    /// `id: ID!` read from the parent.
    Plain,
    /// `sNN: String!` from a sync resolver.
    Sync,
    /// `aNN: String!` from an async resolver, before the siblings finish.
    AsyncEarly,
    /// `aNN: String!` from an async resolver, after the siblings finish.
    AsyncLate,
    /// `nnItems: [Int!]!` with a null item, read from the parent.
    ListItem,
}

const BUBBLES: [Bubble; 5] = [
    Bubble::Plain,
    Bubble::Sync,
    Bubble::AsyncEarly,
    Bubble::AsyncLate,
    Bubble::ListItem,
];

impl Bubble {
    const fn field(self) -> &'static str {
        match self {
            Self::Plain => "id",
            Self::Sync => "sNN",
            Self::AsyncEarly | Self::AsyncLate => "aNN",
            Self::ListItem => "nnItems",
        }
    }

    const fn value(self) -> &'static str {
        match self {
            Self::Plain | Self::Sync => "null",
            Self::AsyncEarly => r#"{"$at":1,"$v":null}"#,
            Self::AsyncLate => r#"{"$at":7,"$v":null}"#,
            Self::ListItem => "[1,null]",
        }
    }

    /// The path of the error below the object.
    fn error_tail(self) -> Vec<PathSegment> {
        let mut tail = vec![PathSegment::Field(self.field().to_owned())];
        if matches!(self, Self::ListItem) {
            tail.push(PathSegment::Index(1));
        }
        tail
    }
}

/// `(selection, response key, value in the parent)` of a sibling that
/// succeeds.
const SIBLINGS: [(&str, &str, &str); 10] = [
    ("plain", "plain", r#""p""#),
    ("sync", "sync", r#""s""#),
    ("async", "async", r#"{"$at":2,"$v":"a"}"#),
    ("async2", "async2", r#"{"$at":3,"$v":"a2"}"#),
    ("list", "list", "[1,2]"),
    ("syncList", "syncList", "[1,2]"),
    (
        "asyncList",
        "asyncList",
        r#"{"$list":[{"$at":2,"$v":1},2],"$end":4}"#,
    ),
    (
        "asyncObj { x ax }",
        "asyncObj",
        r#"{"$at":2,"$v":{"x":"x","ax":{"$at":4,"$v":"ax"}}}"#,
    ),
    (
        "streamObjs { x ax }",
        "streamObjs",
        r#"[{"$at":1,"$v":{"x":"x","ax":{"$at":3,"$v":"ax"}}},{"x":"y","ax":"ay"}]"#,
    ),
    (
        "kid { plain async }",
        "kid",
        r#"{"async":{"$at":2,"$v":"ka"},"plain":"kp"}"#,
    ),
];

/// How the parent object's keys are laid out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    /// Exactly the selected fields, in selection order (completed in place).
    InPlace,
    /// Reversed, after an unselected key (drained into new entries).
    Drained,
}

/// The selected fields: the siblings with the bubbling field at `at`.
fn fields(
    bubble: Bubble,
    siblings: &[usize],
    at: usize,
) -> Vec<(&'static str, &'static str, &'static str)> {
    let mut out: Vec<_> = siblings.iter().map(|&i| SIBLINGS[i]).collect();
    let at = at.min(out.len());
    out.insert(at, (bubble.field(), bubble.field(), bubble.value()));
    out
}

fn selection(fields: &[(&str, &str, &str)]) -> String {
    fields.iter().map(|f| f.0).collect::<Vec<_>>().join(" ")
}

fn object(fields: &[(&str, &str, &str)], shape: Shape) -> String {
    let mut entries: Vec<String> = fields
        .iter()
        .map(|(_, key, value)| format!("\"{key}\":{value}"))
        .collect();
    if shape == Shape::Drained {
        entries.reverse();
        entries.insert(0, "\"zzz\":0".to_owned());
    }
    format!("{{{}}}", entries.join(","))
}

/// Where the object sits: the query around its selection, the root value
/// around it, the object's path, and the nearest nullable ancestor (`None`:
/// `data` itself is null).
struct Wrapper {
    name: &'static str,
    query: fn(&str) -> String,
    root: fn(&str) -> String,
    object_path: &'static [Seg],
    nulled: Option<&'static [Seg]>,
}

#[derive(Clone, Copy, Debug)]
enum Seg {
    F(&'static str),
    I(usize),
}

fn segs(path: &[Seg]) -> Vec<PathSegment> {
    path.iter()
        .map(|s| match s {
            Seg::F(f) => PathSegment::Field((*f).to_owned()),
            Seg::I(i) => PathSegment::Index(*i),
        })
        .collect()
}

const WRAPPERS: [Wrapper; 9] = [
    Wrapper {
        name: "obj",
        query: |s| format!("{{ obj {{ {s} }} }}"),
        root: |o| format!(r#"{{"obj":{o}}}"#),
        object_path: &[Seg::F("obj")],
        nulled: Some(&[Seg::F("obj")]),
    },
    Wrapper {
        name: "async obj",
        query: |s| format!("{{ objA {{ {s} }} }}"),
        root: |o| format!(r#"{{"objA":{{"$at":1,"$v":{o}}}}}"#),
        object_path: &[Seg::F("objA")],
        nulled: Some(&[Seg::F("objA")]),
    },
    Wrapper {
        name: "borrowed obj",
        query: |s| format!("{{ objP {{ {s} }} }}"),
        root: |o| format!(r#"{{"objP":{o}}}"#),
        object_path: &[Seg::F("objP")],
        nulled: Some(&[Seg::F("objP")]),
    },
    Wrapper {
        name: "non-null obj",
        query: |s| format!("{{ objNN {{ {s} }} }}"),
        root: |o| format!(r#"{{"objNN":{o}}}"#),
        object_path: &[Seg::F("objNN")],
        nulled: None,
    },
    Wrapper {
        name: "list item",
        query: |s| format!("{{ objs {{ {s} }} }}"),
        root: |o| format!(r#"{{"objs":[{o}]}}"#),
        object_path: &[Seg::F("objs"), Seg::I(0)],
        nulled: Some(&[Seg::F("objs"), Seg::I(0)]),
    },
    Wrapper {
        name: "non-null list item",
        query: |s| format!("{{ objsNN {{ {s} }} }}"),
        root: |o| format!(r#"{{"objsNN":[{o}]}}"#),
        object_path: &[Seg::F("objsNN"), Seg::I(0)],
        nulled: Some(&[Seg::F("objsNN")]),
    },
    Wrapper {
        name: "non-null child",
        query: |s| format!("{{ obj {{ childNN {{ {s} }} }} }}"),
        root: |o| format!(r#"{{"obj":{{"childNN":{o}}}}}"#),
        object_path: &[Seg::F("obj"), Seg::F("childNN")],
        nulled: Some(&[Seg::F("obj")]),
    },
    Wrapper {
        name: "non-null grandchild",
        query: |s| format!("{{ obj {{ plain child {{ async childNN {{ {s} }} }} }} }}"),
        root: |o| {
            format!(
                r#"{{"obj":{{"plain":"p","child":{{"async":{{"$at":1,"$v":"c"}},"childNN":{o}}}}}}}"#
            )
        },
        object_path: &[Seg::F("obj"), Seg::F("child"), Seg::F("childNN")],
        nulled: Some(&[Seg::F("obj"), Seg::F("child")]),
    },
    Wrapper {
        name: "non-null all the way",
        query: |s| format!("{{ objNN {{ childNN {{ childNN {{ {s} }} }} }} }}"),
        root: |o| format!(r#"{{"objNN":{{"childNN":{{"childNN":{o}}}}}}}"#),
        object_path: &[Seg::F("objNN"), Seg::F("childNN"), Seg::F("childNN")],
        nulled: None,
    },
];

/// Does nothing; installing it takes the executor's borrowed path.
struct NoopInstrumentation;
impl Instrumentation for NoopInstrumentation {}

struct Outcome {
    rendered: String,
    response: ExecutionResponse,
    live_at_end: isize,
    calls: usize,
}

fn exec(schema: &Schema, case: &Case, instrumented: bool) -> Outcome {
    let world = World::default();
    let mut request = case.request(&world);
    if instrumented {
        request = request.instrumentation(Arc::new(NoopInstrumentation));
    }
    let response = block_on(execute(schema, request), &world);
    Outcome {
        rendered: render(&response),
        response,
        live_at_end: world.live(),
        calls: world.calls(),
    }
}

/// Poll `execute` once, then drop it: nothing it started may survive.
fn exec_dropped_after_first_poll(schema: &Schema, case: &Case) -> isize {
    let world = World::default();
    let mut fut = Box::pin(execute(schema, case.request(&world)));
    let mut cx = Context::from_waker(Waker::noop());
    let _ = fut.as_mut().poll(&mut cx);
    drop(fut);
    world.live()
}

fn value_at<'v>(data: &'v Value, path: &[PathSegment]) -> Option<&'v Value> {
    let mut at = data;
    for seg in path {
        at = match (seg, at) {
            (PathSegment::Field(f), Value::Object(map)) => map.get(f.as_str())?,
            (PathSegment::Index(i), Value::List(items)) => items.get(*i)?,
            _ => return None,
        };
    }
    Some(at)
}

/// Check one plain `execute` of `query` over `root`; returns the rendered
/// response.
fn check_execute(
    schema: &Schema,
    query: &str,
    root: &str,
    error_path: &[PathSegment],
    nulled: Option<&[PathSegment]>,
) -> String {
    let case = Case::new(query, root);
    let got = exec(schema, &case, false);
    let oracle = exec(schema, &case, true);
    let ctx = || format!("{query}\nroot {root}\n{}", got.rendered);
    assert_eq!(
        got.rendered,
        oracle.rendered,
        "differs from the borrowed path: {}",
        ctx()
    );
    assert_eq!(got.calls, oracle.calls, "resolver calls differ: {}", ctx());
    assert_eq!(got.response.errors.len(), 1, "one error: {}", ctx());
    assert_eq!(
        got.response.errors[0].path,
        error_path,
        "error path: {}",
        ctx()
    );
    let data = got.response.data.as_ref().expect("data");
    match nulled {
        None => assert_eq!(*data, Value::Null, "data is null: {}", ctx()),
        Some(path) => assert_eq!(
            value_at(data, path),
            Some(&Value::Null),
            "the nearest nullable ancestor is null: {}",
            ctx()
        ),
    }
    assert_eq!(got.live_at_end, 0, "live futures at the end: {}", ctx());
    assert_eq!(
        oracle.live_at_end,
        0,
        "live futures at the end (oracle): {}",
        ctx()
    );
    assert_eq!(
        exec_dropped_after_first_poll(schema, &case),
        0,
        "live futures after dropping the response: {}",
        ctx()
    );
    got.rendered
}

/// Every sibling set of size 0..=2 (plus all of them).
fn sibling_sets() -> Vec<Vec<usize>> {
    let n = SIBLINGS.len();
    let mut sets = vec![Vec::new()];
    for i in 0..n {
        sets.push(vec![i]);
        for j in (i + 1)..n {
            sets.push(vec![i, j]);
        }
    }
    sets.push((0..n).collect());
    sets
}

/// Run `f` over every bubble, sibling set, position of the bubbling field
/// and parent shape; `f` returns the rendered response, which must not
/// depend on the shape.
fn for_each_shape(
    sets: &[Vec<usize>],
    mut f: impl FnMut(&[(&str, &str, &str)], Bubble, Shape) -> String,
) -> usize {
    let mut n = 0;
    for bubble in BUBBLES {
        for set in sets {
            for at in 0..=set.len() {
                let fields = fields(bubble, set, at);
                let in_place = f(&fields, bubble, Shape::InPlace);
                let drained = f(&fields, bubble, Shape::Drained);
                assert_eq!(
                    in_place,
                    drained,
                    "parent key layout changed the response for {}",
                    selection(&fields)
                );
                n += 2;
            }
        }
    }
    n
}

/// The minimal reproduction: `obj`'s resolver returns an object without the
/// selected keys, `id: ID!` is null, and two fields are still pending.
#[test]
fn minimal_reproduction_two_pending_siblings_after_a_null() {
    let schema = schema();
    let rendered = check_execute(
        &schema,
        "{ obj { id async async2 } }",
        r#"{"obj":{"zzz":0,"async":{"$at":2,"$v":"a"},"async2":{"$at":3,"$v":"b"}}}"#,
        &[
            PathSegment::Field("obj".into()),
            PathSegment::Field("id".into()),
        ],
        Some(&[PathSegment::Field("obj".into())]),
    );
    assert_eq!(
        rendered.lines().next().unwrap(),
        r#"{"errors":[{"message":"Cannot return null for non-nullable field O.id.","locations":[{"line":1,"column":9}],"path":["obj","id"]}],"data":{"obj":null}}"#
    );
}

/// The shape reported by PR #43: a list item whose non-null `id` is null,
/// with an async field and an async list after it.
#[test]
fn reported_shape_list_item_with_async_and_async_list() {
    let schema = schema();
    check_execute(
        &schema,
        "{ streamed { kid { id async asyncList } } }",
        r#"{"streamed":[{"kid":{"x":1,"async":{"$at":1,"$v":"a"},"asyncList":[1]}}]}"#,
        &[
            PathSegment::Field("streamed".into()),
            PathSegment::Index(0),
            PathSegment::Field("kid".into()),
            PathSegment::Field("id".into()),
        ],
        Some(&[
            PathSegment::Field("streamed".into()),
            PathSegment::Index(0),
            PathSegment::Field("kid".into()),
        ]),
    );
}

/// Failing siblings keep their own errors (one per position), whichever path
/// completes the object. (An async list's source error is reported at the
/// list field.)
#[test]
fn failing_siblings_report_their_own_errors() {
    let schema = schema();
    let query = "{ obj { sync id async async2 asyncList } }";
    let fields = r#""sync":{"$err":"sync failed"},"id":null,"async":{"$at":2,"$v":{"$err":"async failed"}},"async2":{"$at":1,"$v":"ok"},"asyncList":[{"$at":3,"$v":{"$err":"item failed"}}]"#;
    let expected = r#"{"errors":[{"message":"sync failed","locations":[{"line":1,"column":9}],"path":["obj","sync"]},{"message":"Cannot return null for non-nullable field O.id.","locations":[{"line":1,"column":14}],"path":["obj","id"]},{"message":"async failed","locations":[{"line":1,"column":17}],"path":["obj","async"]},{"message":"item failed","locations":[{"line":1,"column":30}],"path":["obj","asyncList"]}],"data":{"obj":null}}"#;
    for root in [
        format!(r#"{{"obj":{{{fields}}}}}"#),
        format!(r#"{{"obj":{{"zzz":0,{fields}}}}}"#),
    ] {
        let case = Case::new(query, &root);
        for instrumented in [false, true] {
            let got = exec(&schema, &case, instrumented);
            assert_eq!(got.rendered.lines().next().unwrap(), expected, "{root}");
            assert_eq!(got.live_at_end, 0);
        }
        assert_eq!(exec_dropped_after_first_poll(&schema, &case), 0);
    }
}

/// Every bubble, sibling set (0, 1, 2 or all siblings), position and parent
/// layout, below a nullable field resolved by a sync resolver, an async
/// resolver, or read from the root (borrowed).
#[test]
fn every_sibling_kind_order_and_parent_layout() {
    let schema = schema();
    let sets = sibling_sets();
    let mut n = 0;
    for w in &WRAPPERS[..3] {
        n += for_each_shape(&sets, |fields, bubble, shape| {
            let query = (w.query)(&selection(fields));
            let root = (w.root)(&object(fields, shape));
            let mut error_path = segs(w.object_path);
            error_path.extend(bubble.error_tail());
            check_execute(
                &schema,
                &query,
                &root,
                &error_path,
                w.nulled.map(segs).as_deref(),
            )
        });
    }
    assert!(n > 2_000, "{n} shapes");
}

/// Non-null at several levels and nesting depth: the null reaches the
/// nearest nullable ancestor (or `data`) with one error.
#[test]
fn non_null_chains_and_depth() {
    let schema = schema();
    let sets: Vec<Vec<usize>> = (0..SIBLINGS.len())
        .map(|i| vec![i])
        .chain([vec![2, 6], vec![7, 8], (0..SIBLINGS.len()).collect()])
        .collect();
    for w in &WRAPPERS {
        for_each_shape(&sets, |fields, bubble, shape| {
            let query = (w.query)(&selection(fields));
            let root = (w.root)(&object(fields, shape));
            let mut error_path = segs(w.object_path);
            error_path.extend(bubble.error_tail());
            let r = check_execute(
                &schema,
                &query,
                &root,
                &error_path,
                w.nulled.map(segs).as_deref(),
            );
            let _ = w.name;
            r
        });
    }
}

/// Mutations: the root fields run serially; the object below a root field
/// is completed like any other.
#[test]
fn mutations() {
    let schema = schema();
    let sets: Vec<Vec<usize>> = (0..SIBLINGS.len())
        .map(|i| vec![i])
        .chain([vec![2, 3], vec![6, 9], (0..SIBLINGS.len()).collect()])
        .collect();
    for_each_shape(&sets, |fields, bubble, shape| {
        let sel = selection(fields);
        let o = object(fields, shape);
        let query = format!("mutation {{ m {{ {sel} }} after }}");
        let root = format!(r#"{{"m":{o},"after":{{"$at":1,"$v":"done"}}}}"#);
        let mut error_path = vec![PathSegment::Field("m".into())];
        error_path.extend(bubble.error_tail());
        let rendered = check_execute(
            &schema,
            &query,
            &root,
            &error_path,
            Some(&[PathSegment::Field("m".into())]),
        );
        assert!(rendered.contains(r#""after":"done""#), "{rendered}");
        rendered
    });
}

/// Drive a response stream to its end with the logical clock.
fn drain<S: Stream<Item = ExecutionResponse> + Unpin>(mut stream: S, world: &World) -> Vec<String> {
    let mut cx = Context::from_waker(Waker::noop());
    let mut out = Vec::new();
    loop {
        match Pin::new(&mut stream).poll_next(&mut cx) {
            Poll::Ready(Some(r)) => out.push(render(&r)),
            Poll::Ready(None) => break,
            Poll::Pending => {
                world.tick();
                assert!(world.now_tick() < 150, "stuck");
            }
        }
    }
    out
}

/// Subscriptions: each event is executed like a query, with the event as
/// the root field's (owned) value.
#[test]
fn subscription_events() {
    let schema = schema();
    let sets: Vec<Vec<usize>> = (0..SIBLINGS.len())
        .map(|i| vec![i])
        .chain([vec![2, 3], vec![6, 9], (0..SIBLINGS.len()).collect()])
        .collect();
    for_each_shape(&sets, |fields, bubble, shape| {
        let sel = selection(fields);
        let query = format!("subscription {{ s {{ {sel} }} }}");
        let root = format!(r#"{{"s":{}}}"#, object(fields, shape));
        let case = Case::new(&query, &root);
        let run = |instrumented: bool| {
            let world = World::default();
            let mut request = case.request(&world);
            if instrumented {
                request = request.instrumentation(Arc::new(NoopInstrumentation));
            }
            let stream = block_on(subscribe(&schema, request), &world).expect("subscribed");
            let events = drain(stream, &world);
            (events, world.live())
        };
        let (events, live) = run(false);
        let (oracle, oracle_live) = run(true);
        assert_eq!(events, oracle, "{query}\n{root}");
        assert_eq!((live, oracle_live), (0, 0), "{query}");
        assert_eq!(events.len(), 2, "{query}");
        let field = bubble.field();
        let tail = if matches!(bubble, Bubble::ListItem) {
            ",1"
        } else {
            ""
        };
        for event in &events {
            let json = event.lines().next().unwrap();
            assert_eq!(json.matches("\"message\"").count(), 1, "{query}\n{json}");
            assert!(
                json.contains(&format!(r#""path":["s","{field}"{tail}]"#)),
                "{query}\n{json}"
            );
            assert!(json.ends_with(r#""data":{"s":null}}"#), "{query}\n{json}");
        }
        events.concat()
    });
}

/// Run an incremental request to the end on the general executor's normal
/// (fast) paths, optionally instrumented; `(payloads, live at end)`.
fn incremental(schema: &Schema, case: &Case, instrumented: bool) -> (Vec<String>, isize) {
    let world = World::default();
    let mut request = case.request(&world);
    if instrumented {
        request = request.instrumentation(Arc::new(NoopInstrumentation));
    }
    let payloads = match block_on(execute_incremental(schema, request), &world) {
        Ok(stream) => drain(stream, &world),
        Err(r) => vec![render(&r)],
    };
    (payloads, world.live())
}

/// Under `@defer` and `@stream`: fast and general incremental paths agree
/// (every payload, at every truncation, with nothing left alive: the PR #43
/// harness), the instrumented run agrees, and the whole response carries
/// exactly one error.
#[test]
fn under_defer_and_stream() {
    type Template = (fn(&str) -> String, fn(&str) -> String);
    let schema = schema();
    let sets: Vec<Vec<usize>> = (0..SIBLINGS.len())
        .map(|i| vec![i])
        .chain([vec![2, 6], vec![7, 8], (0..SIBLINGS.len()).collect()])
        .collect();
    let templates: [Template; 7] = [
        (
            |s| format!("{{ obj {{ ... @defer {{ {s} }} }} }}"),
            |o| format!(r#"{{"obj":{o}}}"#),
        ),
        (
            |s| format!("{{ obj {{ __typename ... @defer(label: \"d\") {{ kid {{ {s} }} }} }} }}"),
            |o| format!(r#"{{"obj":{{"kid":{o}}}}}"#),
        ),
        (
            |s| format!("{{ ... @defer {{ obj {{ {s} }} }} }}"),
            |o| format!(r#"{{"obj":{o}}}"#),
        ),
        (
            |s| format!("{{ obj {{ ... @defer {{ childNN {{ {s} }} }} }} }}"),
            |o| format!(r#"{{"obj":{{"childNN":{o}}}}}"#),
        ),
        (
            |s| format!("{{ objs @stream(initialCount: 0) {{ {s} }} }}"),
            |o| format!(r#"{{"objs":[{o}]}}"#),
        ),
        (
            |s| format!("{{ streamed @stream(initialCount: 0) {{ {s} }} }}"),
            |o| format!(r#"{{"streamed":[{{"$at":1,"$v":{o}}}]}}"#),
        ),
        (
            |s| format!("{{ obj {{ kid {{ {s} streamObjs @stream {{ x ax }} }} }} }}"),
            |o| format!(r#"{{"obj":{{"kid":{o}}}}}"#),
        ),
    ];
    for (query_of, root_of) in templates {
        for_each_shape(&sets, |fields, _bubble, shape| {
            let mut sel = selection(fields);
            let mut fields_owned: Vec<_> = fields.to_vec();
            if query_of("").contains("streamObjs @stream") {
                // The template selects `streamObjs` itself.
                fields_owned.retain(|f| f.1 != "streamObjs");
                sel = selection(&fields_owned);
                fields_owned.push(SIBLINGS[8]);
            }
            let query = query_of(&sel);
            let root = root_of(&object(&fields_owned, shape));
            let case = Case::new(&query, &root);
            check(&schema, &case);
            let (payloads, live) = incremental(&schema, &case, false);
            let (oracle, oracle_live) = incremental(&schema, &case, true);
            assert_eq!(payloads, oracle, "{query}\n{root}");
            assert_eq!((live, oracle_live), (0, 0), "{query}");
            let errors: usize = payloads
                .iter()
                .map(|p| p.lines().next().unwrap().matches("\"message\"").count())
                .sum();
            assert_eq!(errors, 1, "{query}\n{root}\n{payloads:#?}");
            let _ = Mode::Eager;
            payloads.concat()
        });
    }
}
