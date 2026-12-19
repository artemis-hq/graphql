//! Regression tests for issues found in the Milestone 3 code review.

use std::any::Any;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use artemis_core::{
    BatchDispatcher, BoxFuture, ExecutionRequest, FieldError, FieldInstrumentationContext,
    FieldWrapContext, FieldWrapper, Instrumentation, InstrumentationPhases,
    MaxComplexityInstrumentation, MaxDepthInstrumentation, NextField, ObjectField, OrderedMap,
    ResolveFuture, ScalarCoercer, Schema, SchemaBuilder, TypedObject, Value, execute,
    is_timeout_response, validate,
};

use crate::common::parse;

/// A dispatcher that reports pending keys but dispatches none on its first wave,
/// and only releases the waiting resolver on a later wave.
struct StallingDispatcher {
    released: Arc<AtomicBool>,
    waves: std::sync::atomic::AtomicUsize,
}

impl BatchDispatcher for StallingDispatcher {
    fn has_pending(&self) -> bool {
        !self.released.load(Ordering::SeqCst)
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(async move {
            let wave = self.waves.fetch_add(1, Ordering::SeqCst);
            if wave == 0 {
                0
            } else {
                self.released.store(true, Ordering::SeqCst);
                1
            }
        })
    }
}

/// Future that stays pending until `flag` is set, re-waking itself each poll.
struct WaitFor(Arc<AtomicBool>);

impl std::future::Future for WaitFor {
    type Output = ();
    fn poll(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0.load(Ordering::SeqCst) {
            std::task::Poll::Ready(())
        } else {
            // Deliberately registers no waker: only the dispatch driver can make progress.
            std::task::Poll::Pending
        }
    }
}

#[tokio::test]
async fn empty_dispatch_wave_does_not_hang_execution() {
    let released = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&released);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String }")
        .async_resolver("Query", "a", move |_| {
            let flag = Arc::clone(&flag);
            async move {
                WaitFor(flag).await;
                Ok(Value::from("done"))
            }
        })
        .build()
        .unwrap();

    let dispatcher = Arc::new(StallingDispatcher {
        released,
        waves: std::sync::atomic::AtomicUsize::new(0),
    });
    // Run execution in its own task so nothing but the dispatch driver can wake it
    // (a timer in the same task would mask a missing wake-up).
    let task = tokio::spawn(async move {
        execute(
            &schema,
            ExecutionRequest::new("{ a }").dispatcher(dispatcher),
        )
        .await
    });
    let resp = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("execution must not hang after an empty dispatch wave")
        .expect("execution task panicked");
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(resp.data, Some(Value::object([("a", Value::from("done"))])));
}

fn chained_fragments(n: usize) -> String {
    let mut doc = String::from("{ user { ...F0 } }\n");
    for i in 0..n {
        let next = i + 1;
        if next < n {
            writeln!(
                doc,
                "fragment F{i} on User {{ a {{ ...F{next} }} b {{ ...F{next} }} }}"
            )
            .unwrap();
        } else {
            writeln!(doc, "fragment F{i} on User {{ id }}").unwrap();
        }
    }
    doc
}

fn user_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { user: User users(first: Int): [User!]! }
            type User { id: ID! a: User b: User friends(first: Int): [User!]! }
            ",
        )
        .build()
        .unwrap()
}

#[test]
fn depth_and_complexity_are_linear_in_re_spread_fragments() {
    // Without memoization this is ~2^40 traversals and never finishes, so run it on
    // a watchdog thread instead of letting the test hang.
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let schema = user_schema();
        let doc = parse(&chained_fragments(40));
        let depth = MaxDepthInstrumentation::new(100).measure_document(&doc);
        let complexity = MaxComplexityInstrumentation::new(10).measure_document(&schema, &doc);
        let _ = tx.send((depth, complexity));
    });
    let (depth, complexity) = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("depth/complexity measurement must not be exponential in fragment spreads");
    assert_eq!(depth, 41);
    assert!(complexity > 10);
}

#[test]
fn variable_limit_argument_cannot_bypass_complexity_limit() {
    let schema = user_schema();
    let doc = parse("query($n: Int) { users(first: $n) { friends(first: $n) { id } } }");

    let limiter = MaxComplexityInstrumentation::new(20);
    // users: 1 + 100 * (friends: 1 + 100 * 1)
    assert_eq!(limiter.measure_document(&schema, &doc), 1 + 100 * (1 + 100));

    let mut errors = Vec::new();
    limiter.on_validate_end(&schema, &doc, &mut errors);
    assert_eq!(errors.len(), 1);
    assert!(errors[0].message.contains("Query complexity"));

    // The cap is configurable.
    let lenient = MaxComplexityInstrumentation::new(20).with_variable_list_multiplier(2);
    assert_eq!(lenient.measure_document(&schema, &doc), 1 + 2 * (1 + 2));

    // Literal limits are still honoured exactly.
    let literal = parse("{ users(first: 3) { id } }");
    assert_eq!(limiter.measure_document(&schema, &literal), 1 + 3);
}

#[tokio::test]
async fn unknown_fields_are_omitted_when_validation_is_disabled() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String }")
        .sync_resolver("Query", "a", |_| Ok(Value::from("x")))
        .build()
        .unwrap();

    let resp = execute(&schema, ExecutionRequest::new("{ a b }").validate(false)).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(resp.data, Some(Value::object([("a", Value::from("x"))])));

    // Also under a serial (mutation) root.
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String } type Mutation { m: String }")
        .sync_resolver("Mutation", "m", |_| Ok(Value::from("y")))
        .build()
        .unwrap();
    let resp = execute(
        &schema,
        ExecutionRequest::new("mutation { m nope }").validate(false),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(resp.data, Some(Value::object([("m", Value::from("y"))])));
}

#[tokio::test]
async fn custom_scalar_literal_may_contain_variables() {
    let schema = SchemaBuilder::new()
        .add_sdl("scalar JSON type Query { echo(j: JSON): JSON }")
        .sync_resolver("Query", "echo", |ctx| {
            Ok(ctx.arg_value("j").cloned().unwrap_or(Value::Null))
        })
        .build()
        .unwrap();

    let doc = parse("query($x: Int) { echo(j: {k: $x, l: [$x, 2]}) }");
    assert_eq!(validate(&schema, &doc), []);

    let resp = execute(
        &schema,
        ExecutionRequest::new("query($x: Int) { echo(j: {k: $x, l: [$x, 2]}) }")
            .variable("x", Value::Int(7)),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "echo",
            Value::object([
                ("k", Value::Int(7)),
                ("l", Value::List(vec![Value::Int(7), Value::Int(2)])),
            ]),
        )]))
    );
}

#[tokio::test]
async fn schema_defaults_coerce_nested_input_field_defaults() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            input Inner { f: Float = 1 }
            input Outer { inner: Inner = {} }
            type Query { a(i: Inner = {}): String b(o: Outer = {}): String }
            ",
        )
        .sync_resolver("Query", "a", |ctx| {
            Ok(Value::String(format!("{:?}", ctx.arg_value("i"))))
        })
        .sync_resolver("Query", "b", |ctx| {
            Ok(Value::String(format!("{:?}", ctx.arg_value("o"))))
        })
        .build()
        .unwrap();

    let resp = execute(&schema, ExecutionRequest::new("{ a b }")).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let data = resp.data.unwrap();
    let obj = data.as_object().unwrap();
    for field in ["a", "b"] {
        let debug = obj.get(field).and_then(Value::as_str).unwrap();
        assert!(debug.contains("Float(1.0)"), "{field}: {debug}");
        assert!(!debug.contains("Int(1)"), "{field}: {debug}");
    }
}

#[test]
fn overlapping_field_errors_are_reported_in_document_order() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String b: String c: String d: String }")
        .build()
        .unwrap();
    let doc = parse("{ x: a x: b y: c y: d z: a z: c }");
    let first: Vec<String> = validate(&schema, &doc)
        .into_iter()
        .map(|e| e.message)
        .collect();
    assert_eq!(first.len(), 3, "{first:?}");
    assert!(first[0].contains("\"x\""), "{first:?}");
    assert!(first[1].contains("\"y\""), "{first:?}");
    assert!(first[2].contains("\"z\""), "{first:?}");
}

struct NoopFieldCallbacks;

impl Instrumentation for NoopFieldCallbacks {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn on_field_start(
        &self,
        _ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn Any + Send>> {
        None
    }
}

struct PassthroughFieldWrapper;

impl FieldWrapper for PassthroughFieldWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        next.resolve(ctx)
    }
}

impl Instrumentation for PassthroughFieldWrapper {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn has_field_callbacks(&self) -> bool {
        false
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

struct MapTypedObject {
    type_name: &'static str,
    fields: OrderedMap<String, Value>,
}

impl TypedObject for MapTypedObject {
    fn type_name(&self) -> &'static str {
        self.type_name
    }

    fn field(&self, name: &str) -> Option<ObjectField<'_>> {
        self.fields.get(name).map(ObjectField::Value)
    }

    fn to_value_object(&self) -> OrderedMap<String, Value> {
        self.fields.clone()
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn error_order_is_independent_of_parent_representation() {
    let sdl = r"
        type Query {
            linearObj: Wrapper
            sharedObj: Wrapper
            uniqueObj: Wrapper
            hashedObj: Wrapper
            projectedObj: Wrapper
            typedObj: Wrapper
            borrowedLinear: Wrapper
            borrowedShared: Wrapper
            borrowedHashed: Wrapper
            borrowedProjected: Wrapper
            borrowedTyped: Wrapper
        }
        type Wrapper {
            child: Child
            children: [Child]
        }
        type Child {
            pad0: String
            id: ID!
            pad1: String
            f0: String
            f3(n: Int): [Int]
        }
    ";

    let linear_child_json = r#"{"id": null, "f0": "ok"}"#;
    let linear_wrapper_val = Value::from_json(&format!(
        r#"{{"child": {linear_child_json}, "children": [{linear_child_json}]}}"#
    ))
    .expect("valid linear wrapper");

    let shared_child = Value::object([("id", Value::Null), ("f0", Value::from("ok"))]);
    let shared_wrapper_val = Arc::new(Value::object([
        ("child", shared_child.clone()),
        ("children", Value::List(vec![shared_child.clone()])),
    ]));

    let mut hashed_child_pairs: Vec<(String, Value)> = (0..14)
        .map(|i| (format!("extra_{i}"), Value::Int(i)))
        .collect();
    hashed_child_pairs.push(("id".to_owned(), Value::Null));
    hashed_child_pairs.push(("f0".to_owned(), Value::from("ok")));
    let hashed_child = Value::object(hashed_child_pairs);
    let mut hashed_wrapper_pairs: Vec<(String, Value)> = (0..14)
        .map(|i| (format!("w_extra_{i}"), Value::Int(i)))
        .collect();
    hashed_wrapper_pairs.push(("child".to_owned(), hashed_child.clone()));
    hashed_wrapper_pairs.push(("children".to_owned(), Value::List(vec![hashed_child])));
    let hashed_wrapper_val = Arc::new(Value::object(hashed_wrapper_pairs));

    // Produce a real `Projected` child map by executing a sparse all-leaf query
    // over a shared `SharedSlice` object (`f0` + `pad0`, omitting `id` so `id`
    // is missing and fails non-null on `Child.id`) and feeding it back in.
    let proj_schema = SchemaBuilder::new()
        .add_sdl("type Query { c: P } type P { pad0: String pad1: String f0: String pad2: String }")
        .build()
        .unwrap();
    let mut proj_req = ExecutionRequest::new("{ c { f0 pad0 } }");
    proj_req.root_value = Value::object([(
        "c",
        Value::object([
            ("pad0", Value::from("p0")),
            ("pad1", Value::from("p1")),
            ("f0", Value::from("ok")),
            ("pad2", Value::from("p2")),
        ]),
    )]);
    let proj_data = execute(&proj_schema, proj_req).await.data.unwrap();
    let projected_child = proj_data.as_object().unwrap().get("c").unwrap().clone();
    let projected_wrapper_val = Arc::new(Value::object([
        ("child", projected_child.clone()),
        ("children", Value::List(vec![projected_child])),
    ]));

    let typed_child_map: OrderedMap<String, Value> = [
        ("id".to_owned(), Value::Null),
        ("f0".to_owned(), Value::from("ok")),
    ]
    .into_iter()
    .collect();
    let typed_child = Value::Typed(Arc::new(MapTypedObject {
        type_name: "Child",
        fields: typed_child_map,
    }));
    let typed_wrapper_map: OrderedMap<String, Value> = [
        ("child".to_owned(), typed_child.clone()),
        ("children".to_owned(), Value::List(vec![typed_child])),
    ]
    .into_iter()
    .collect();
    let typed_wrapper_val = Value::Typed(Arc::new(MapTypedObject {
        type_name: "Wrapper",
        fields: typed_wrapper_map,
    }));

    let linear_for_res = linear_wrapper_val.clone();
    let shared_for_res = Arc::clone(&shared_wrapper_val);
    let hashed_for_res = Arc::clone(&hashed_wrapper_val);
    let projected_for_res = Arc::clone(&projected_wrapper_val);
    let typed_for_res = typed_wrapper_val.clone();

    let schema = SchemaBuilder::new()
        .add_sdl(sdl)
        .sync_resolver("Query", "linearObj", move |_| Ok(linear_for_res.clone()))
        .sync_resolver("Query", "sharedObj", move |_| {
            Ok((*shared_for_res).clone())
        })
        .sync_resolver("Query", "uniqueObj", |_| {
            let mk_child = || Value::object([("id", Value::Null), ("f0", Value::from("ok"))]);
            Ok(Value::object([
                ("child", mk_child()),
                ("children", Value::List(vec![mk_child()])),
            ]))
        })
        .sync_resolver("Query", "hashedObj", move |_| {
            Ok((*hashed_for_res).clone())
        })
        .sync_resolver("Query", "projectedObj", move |_| {
            Ok((*projected_for_res).clone())
        })
        .sync_resolver("Query", "typedObj", move |_| Ok(typed_for_res.clone()))
        // Resolver-backed non-iterable `f3` for `[Int]`.
        .sync_resolver("Child", "f3", |_| Ok(Value::Int(42)))
        .build()
        .unwrap();

    let root_value = Value::object([
        ("borrowedLinear", linear_wrapper_val),
        ("borrowedShared", (*shared_wrapper_val).clone()),
        ("borrowedHashed", (*hashed_wrapper_val).clone()),
        ("borrowedProjected", (*projected_wrapper_val).clone()),
        ("borrowedTyped", typed_wrapper_val),
    ]);

    let roots = [
        "linearObj",
        "sharedObj",
        "uniqueObj",
        "hashedObj",
        "projectedObj",
        "typedObj",
        "borrowedLinear",
        "borrowedShared",
        "borrowedHashed",
        "borrowedProjected",
        "borrowedTyped",
    ];

    for sel in ["child { id f0 f3 }", "children { id f0 f3 }"] {
        let mut baseline: Option<(Option<Value>, Vec<String>)> = None;
        for root_field in roots {
            for inst_mode in 0u8..=2 {
                let query = format!("{{ w: {root_field} {{ {sel} }} }}");
                let mut req = ExecutionRequest::new(query);
                req.root_value = root_value.clone();
                match inst_mode {
                    1 => {
                        req = req.instrumentation(
                            Arc::new(NoopFieldCallbacks) as Arc<dyn Instrumentation>
                        );
                    }
                    2 => {
                        req = req.instrumentation(
                            Arc::new(PassthroughFieldWrapper) as Arc<dyn Instrumentation>
                        );
                    }
                    _ => {}
                }
                let resp = execute(&schema, req).await;
                assert_eq!(
                    resp.errors.len(),
                    2,
                    "sel={sel} root={root_field} inst={inst_mode}: {:?}",
                    resp.errors
                );
                assert!(
                    resp.errors[0]
                        .message
                        .contains("Cannot return null for non-nullable field Child.id"),
                    "sel={sel} root={root_field} inst={inst_mode}: expected id error first (document order), got {:?}",
                    resp.errors
                );
                assert!(
                    resp.errors[1].message.contains("Expected Iterable"),
                    "sel={sel} root={root_field} inst={inst_mode}: expected f3 error second (document order), got {:?}",
                    resp.errors
                );
                let sig: Vec<String> = resp
                    .errors
                    .iter()
                    .map(|e| format!("{} @{:?}", e.message, e.path))
                    .collect();
                match &baseline {
                    None => baseline = Some((resp.data, sig)),
                    Some((base_data, base_sig)) => {
                        assert_eq!(
                            &resp.data, base_data,
                            "sel={sel} root={root_field} inst={inst_mode} data mismatch"
                        );
                        assert_eq!(
                            &sig, base_sig,
                            "sel={sel} root={root_field} inst={inst_mode} errors mismatch"
                        );
                    }
                }
            }
        }
    }

    // Argument coercion error on a later field must still follow an earlier
    // field's error in document order, even with field wrappers active.
    for inst_mode in 0u8..=2 {
        let mut req =
            ExecutionRequest::new(r#"{ w: borrowedShared { child { id f3(n: "not_an_int") } } }"#)
                .validate(false);
        req.root_value = root_value.clone();
        match inst_mode {
            1 => {
                req = req.instrumentation(Arc::new(NoopFieldCallbacks) as Arc<dyn Instrumentation>);
            }
            2 => {
                req = req
                    .instrumentation(Arc::new(PassthroughFieldWrapper) as Arc<dyn Instrumentation>);
            }
            _ => {}
        }
        let resp = execute(&schema, req).await;
        assert_eq!(
            resp.errors.len(),
            2,
            "arg coercion inst={inst_mode}: {:?}",
            resp.errors
        );
        assert!(
            resp.errors[0]
                .message
                .contains("Cannot return null for non-nullable field Child.id"),
            "arg coercion inst={inst_mode}: expected id error first, got {:?}",
            resp.errors
        );
        assert_eq!(
            resp.errors[1].path.last().map(|s| format!("{s:?}")),
            Some("Field(\"f3\")".to_owned()),
            "arg coercion inst={inst_mode}: expected f3 arg error second, got {:?}",
            resp.errors
        );
    }
}

/// Response values (narrowed `SharedSlice` / `Projected` views) fed back in as
/// parents must behave identically to plain decoded maps.
#[tokio::test]
async fn reexecute_over_narrowed_and_projected_response_views() {
    let sdl = r"
        type Query { o: O l: [O] ro: O rl: [O!] }
        type O { a: Int b: String c: Int! d: ID e: Float f: Boolean g: Int h: String i: Int j: Int cs: String }
    ";
    let leaf = |k: i64| {
        Value::object([
            ("a", Value::Int(k)),
            ("b", Value::from("b")),
            ("c", Value::Int(3)),
            ("d", Value::from("d")),
            ("e", Value::Float(1.5)),
            ("f", Value::Boolean(true)),
            ("g", Value::Int(7)),
            ("h", Value::from("h")),
            ("i", Value::Int(9)),
            ("j", Value::Int(10)),
        ])
    };
    let root = Value::object([
        ("o", leaf(1)),
        (
            "l",
            Value::List(vec![leaf(2), leaf(3), Value::Null, leaf(4)]),
        ),
    ]);
    let schema = SchemaBuilder::new()
        .add_sdl(sdl)
        .sync_resolver("Query", "ro", |ctx| {
            Ok(ctx
                .data
                .get::<Arc<Value>>()
                .and_then(|v| v.as_object()?.get("o").cloned())
                .unwrap_or(Value::Null))
        })
        .sync_resolver("Query", "rl", |ctx| {
            Ok(ctx
                .data
                .get::<Arc<Value>>()
                .and_then(|v| v.as_object()?.get("l").cloned())
                .unwrap_or(Value::Null))
        })
        .sync_resolver("O", "cs", |ctx| {
            Ok(ctx
                .parent
                .as_object()
                .and_then(|m| m.get("h").cloned())
                .unwrap_or(Value::Null))
        })
        .build()
        .unwrap();

    let firsts = [
        "{ o { c d e } l { c d e } }",
        "{ o { j a e c h } l { j a e c h } }",
        "{ o { j i h g f e d c a } l { j i h g f e d c a } }",
        "{ o { a b c d e f g h i j } l { a b c d e f g h i j } }",
    ];
    let seconds = [
        "{ o { a c } l { a c } }",
        "{ o { e c } l { e c } }",
        "{ o { x: h c y: a } l { x: h c y: a } }",
        "{ o { c cs h } l { h cs c } }",
        "{ o { __typename e } l { e __typename d } }",
        "{ ro { a c } rl { a c } }",
        "{ ro { e c h } rl { h e c } }",
        "{ ro { c cs } rl { cs c } }",
        "{ ro { j a } rl { c j a g } }",
    ];

    for first in firsts {
        let mut req = ExecutionRequest::new(first);
        req.root_value = root.clone();
        let view = execute(&schema, req).await.data.expect("first pass data");
        let plain = Value::from_json(&view.to_json_string()).unwrap();
        for second in seconds {
            let mut outs = Vec::new();
            for input in [&view, &plain] {
                let mut req = ExecutionRequest::new(second);
                req.root_value = input.clone();
                req.data.insert(Arc::new(input.clone()));
                let resp = execute(&schema, req).await;
                outs.push(format!(
                    "{} | {:?}",
                    resp.data
                        .as_ref()
                        .map_or_else(|| "<none>".to_owned(), Value::to_json_string),
                    resp.errors
                        .iter()
                        .map(|e| format!("{} @{:?}", e.message, e.path))
                        .collect::<Vec<_>>()
                ));
            }
            assert_eq!(outs[0], outs[1], "first={first} second={second}");
        }
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn borrowed_all_leaf_list_null_item_bubbling_matrix() {
    let sdl = r"
        type Query {
            nullable: [Item]
            nonNullItems: [Item!]
            nonNullList: [Item]!
            nonNullBoth: [Item!]!
            wrap: Wrap
        }
        type Wrap {
            nullable: [Item]
            nonNullItems: [Item!]
            nonNullList: [Item]!
            nonNullBoth: [Item!]!
        }
        type Item {
            id: ID!
            name: String
        }
    ";
    let schema = SchemaBuilder::new().add_sdl(sdl).build().unwrap();

    let ok_item = Value::object([("id", Value::from("1")), ("name", Value::from("ok"))]);
    let list_with_null = Value::List(vec![ok_item.clone(), Value::Null, ok_item]);
    let wrap = Value::object([
        ("nullable", list_with_null.clone()),
        ("nonNullItems", list_with_null.clone()),
        ("nonNullList", list_with_null.clone()),
        ("nonNullBoth", list_with_null.clone()),
    ]);
    let root = Value::object([
        ("nullable", list_with_null.clone()),
        ("nonNullItems", list_with_null.clone()),
        ("nonNullList", list_with_null.clone()),
        ("nonNullBoth", list_with_null),
        ("wrap", wrap),
    ]);

    for inst in [false, true] {
        let run = |q: &str| {
            let mut req = ExecutionRequest::new(q);
            req.root_value = root.clone();
            if inst {
                req = req.instrumentation(Arc::new(NoopFieldCallbacks) as Arc<dyn Instrumentation>);
            }
            execute(&schema, req)
        };

        // `[Item]` and `[Item]!`: null item stays null, no error.
        for q in [
            "{ nullable { id name } }",
            "{ nonNullList { id name } }",
            "{ wrap { nullable { id name } } }",
            "{ wrap { nonNullList { id name } } }",
        ] {
            let resp = run(q).await;
            assert!(
                resp.errors.is_empty(),
                "inst={inst} q={q}: {:?}",
                resp.errors
            );
            let json = resp.data.unwrap().to_json_string();
            assert!(
                json.contains(r#"[{"id":"1","name":"ok"},null,{"id":"1","name":"ok"}]"#),
                "inst={inst} q={q}: {json}"
            );
        }

        // `[Item!]`: null item bubbles to nullify the list field, with 1 non-null error at index 1.
        let resp = run("{ nonNullItems { id name } }").await;
        assert_eq!(
            resp.data,
            Some(Value::object([("nonNullItems", Value::Null)])),
            "inst={inst}: [Item!] must bubble null item to null list"
        );
        assert_eq!(resp.errors.len(), 1, "inst={inst}: {:?}", resp.errors);
        assert_eq!(
            format!("{:?}", resp.errors[0].path),
            r#"[Field("nonNullItems"), Index(1)]"#
        );

        let resp = run("{ wrap { nonNullItems { id name } } }").await;
        assert_eq!(
            resp.data,
            Some(Value::object([(
                "wrap",
                Value::object([("nonNullItems", Value::Null)])
            )])),
            "inst={inst}: nested [Item!] must bubble null item to null list"
        );
        assert_eq!(resp.errors.len(), 1, "inst={inst}: {:?}", resp.errors);
        assert_eq!(
            format!("{:?}", resp.errors[0].path),
            r#"[Field("wrap"), Field("nonNullItems"), Index(1)]"#
        );

        // `[Item!]!` at root: null item bubbles past non-null list -> data: Some(Value::Null).
        let resp = run("{ nonNullBoth { id name } }").await;
        assert_eq!(
            resp.data,
            Some(Value::Null),
            "inst={inst}: root [Item!]! must bubble to data: null"
        );
        assert_eq!(resp.errors.len(), 1, "inst={inst}: {:?}", resp.errors);
        assert_eq!(
            format!("{:?}", resp.errors[0].path),
            r#"[Field("nonNullBoth"), Index(1)]"#
        );

        // `[Item!]!` inside nullable `wrap`: null item bubbles to nullify `wrap`.
        let resp = run("{ wrap { nonNullBoth { id name } } }").await;
        assert_eq!(
            resp.data,
            Some(Value::object([("wrap", Value::Null)])),
            "inst={inst}: nested [Item!]! must bubble to null wrap"
        );
        assert_eq!(resp.errors.len(), 1, "inst={inst}: {:?}", resp.errors);
        assert_eq!(
            format!("{:?}", resp.errors[0].path),
            r#"[Field("wrap"), Field("nonNullBoth"), Index(1)]"#
        );
    }
}

struct DeadlineTriggerItem {
    deadline: Option<Arc<std::sync::Mutex<Option<std::time::Instant>>>>,
    reached: Option<Arc<AtomicBool>>,
}

impl TypedObject for DeadlineTriggerItem {
    fn type_name(&self) -> &'static str {
        "Item"
    }

    fn field(&self, name: &str) -> Option<ObjectField<'_>> {
        if name == "id" {
            if let Some(flag) = &self.reached {
                flag.store(true, Ordering::SeqCst);
            }
            if let Some(slot) = &self.deadline {
                let deadline = *slot.lock().unwrap();
                crate::common::sleep_past_deadline(deadline);
            }
            return Some(ObjectField::Value(&Value::Null));
        }
        None
    }

    fn to_value_object(&self) -> OrderedMap<String, Value> {
        OrderedMap::new()
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

struct DeadlineTriggerScalar {
    deadline: Arc<std::sync::Mutex<Option<std::time::Instant>>>,
    trigger_reached: Arc<AtomicBool>,
    reached: Arc<AtomicBool>,
}

impl ScalarCoercer for DeadlineTriggerScalar {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        match value {
            Value::String(s) if s == "SLEEP" => {
                self.trigger_reached.store(true, Ordering::SeqCst);
                let deadline = *self.deadline.lock().unwrap();
                crate::common::sleep_past_deadline(deadline);
                Ok(Value::from("slept"))
            }
            Value::String(s) if s == "AFTER" => {
                self.reached.store(true, Ordering::SeqCst);
                Ok(Value::from("after"))
            }
            other => Ok(other.clone()),
        }
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        Ok(value.clone())
    }
}

#[tokio::test]
async fn borrowed_all_leaf_list_cancellation_aborts_mid_loop() {
    let sdl = r"
        scalar Trigger
        type Query {
            items: [Item!]!
            wrap: Wrap!
            plainItems: [PlainItem!]!
            plainWrap: PlainWrap!
        }
        type Wrap { items: [Item!]! }
        type Item { id: ID! name: String }
        type PlainWrap { plainItems: [PlainItem!]! }
        type PlainItem { id: ID! tag: Trigger }
    ";

    let deadline_slot = Arc::new(std::sync::Mutex::new(None));
    let scalar_trigger_reached = Arc::new(AtomicBool::new(false));
    let scalar_reached = Arc::new(AtomicBool::new(false));
    let schema = SchemaBuilder::new()
        .add_sdl(sdl)
        .scalar_coercer(
            "Trigger",
            DeadlineTriggerScalar {
                deadline: Arc::clone(&deadline_slot),
                trigger_reached: Arc::clone(&scalar_trigger_reached),
                reached: Arc::clone(&scalar_reached),
            },
        )
        .build()
        .unwrap();

    // Case 1: `SharedSlice` items with a `TypedObject` deadline trigger at
    // index 64 and a sentinel at index 128 (crossing the every-64 cancel check).
    let typed_trigger_reached = Arc::new(AtomicBool::new(false));
    let typed_reached = Arc::new(AtomicBool::new(false));
    let fast_item = Value::object([("id", Value::from("ok")), ("name", Value::from("n"))]);
    let mut mixed_items: Vec<Value> = vec![fast_item; 200];
    mixed_items[64] = Value::Typed(Arc::new(DeadlineTriggerItem {
        deadline: Some(Arc::clone(&deadline_slot)),
        reached: Some(Arc::clone(&typed_trigger_reached)),
    }));
    mixed_items[128] = Value::Typed(Arc::new(DeadlineTriggerItem {
        deadline: None,
        reached: Some(Arc::clone(&typed_reached)),
    }));
    let mixed_list = Value::List(mixed_items);

    // Case 2: 100% `Value::Object` (`SharedSlice`) items using a leaf scalar
    // coercer trigger at index 64 and sentinel at index 128.
    let plain_ok = Value::object([("id", Value::from("ok")), ("tag", Value::from("ok"))]);
    let mut plain_items: Vec<Value> = vec![plain_ok; 200];
    plain_items[64] = Value::object([("id", Value::from("64")), ("tag", Value::from("SLEEP"))]);
    plain_items[128] = Value::object([("id", Value::from("128")), ("tag", Value::from("AFTER"))]);
    let plain_list = Value::List(plain_items);

    let root = Value::object([
        ("items", mixed_list.clone()),
        ("wrap", Value::object([("items", mixed_list)])),
        ("plainItems", plain_list.clone()),
        ("plainWrap", Value::object([("plainItems", plain_list)])),
    ]);

    for q in ["{ items { id name } }", "{ wrap { items { id name } } }"] {
        typed_trigger_reached.store(false, Ordering::SeqCst);
        typed_reached.store(false, Ordering::SeqCst);
        let deadline = std::time::Instant::now() + Duration::from_millis(80);
        *deadline_slot.lock().unwrap() = Some(deadline);
        let mut req = ExecutionRequest::new(q).deadline(Some(deadline));
        req.root_value = root.clone();
        let resp = execute(&schema, req).await;
        assert!(
            typed_trigger_reached.load(Ordering::SeqCst),
            "{q}: expected list loop to reach deadline trigger at idx 64 before timing out"
        );
        assert!(
            is_timeout_response(&resp),
            "{q}: expected timeout response, got {resp:?}"
        );
        assert!(
            !typed_reached.load(Ordering::SeqCst),
            "{q}: borrowed all-leaf list loop continued past cancellation checkpoint at idx 128"
        );
    }

    for q in [
        "{ plainItems { id tag } }",
        "{ plainWrap { plainItems { id tag } } }",
    ] {
        scalar_trigger_reached.store(false, Ordering::SeqCst);
        scalar_reached.store(false, Ordering::SeqCst);
        let deadline = std::time::Instant::now() + Duration::from_millis(80);
        *deadline_slot.lock().unwrap() = Some(deadline);
        let mut req = ExecutionRequest::new(q).deadline(Some(deadline));
        req.root_value = root.clone();
        let resp = execute(&schema, req).await;
        assert!(
            scalar_trigger_reached.load(Ordering::SeqCst),
            "{q}: expected list loop to reach scalar deadline trigger at idx 64 before timing out"
        );
        assert!(
            is_timeout_response(&resp),
            "{q}: expected timeout response, got {resp:?}"
        );
        assert!(
            !scalar_reached.load(Ordering::SeqCst),
            "{q}: borrowed all-leaf list loop continued past cancellation checkpoint at idx 128"
        );
    }
}
