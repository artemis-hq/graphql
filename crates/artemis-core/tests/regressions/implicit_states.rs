//! Regression tests reproducing implicit-state bugs found by auditing and
//! model-checking `crates/artemis-core`.

use std::fmt::Write as _;
use std::time::Duration;

use artemis_core::{
    FieldDef, InputValueDef, MaxComplexityInstrumentation, MaxDepthInstrumentation, ObjectType,
    OrderedMap, Schema, SchemaBuilder, TypeDef, TypeRef, Value, validate,
};

use crate::common::parse;

// ---------------------------------------------------------------------------
// Bug 1: Fragment measurement memo poisoning on cyclic fragments
// ---------------------------------------------------------------------------

#[test]
fn depth_measurement_is_order_independent_and_unpoisoned_on_cyclic_fragments() {
    // Fragment A has depth 3 and spreads B; B has field x (depth 1) spreading A.
    // Starting from B, simple path B -> x -> A -> f1.f2.f3 has depth 4.
    let doc_ab = parse(
        r"
        query { ...A ...B }
        fragment A on Query { f1 { f2 { f3 } } ...B }
        fragment B on Query { x { ...A } }
        ",
    );
    let doc_ba = parse(
        r"
        query { ...B ...A }
        fragment A on Query { f1 { f2 { f3 } } ...B }
        fragment B on Query { x { ...A } }
        ",
    );

    let limiter = MaxDepthInstrumentation::new(100);
    let depth_ab = limiter.measure_document(&doc_ab);
    let depth_ba = limiter.measure_document(&doc_ba);

    assert_eq!(
        depth_ab, depth_ba,
        "depth must not depend on spread order: AB={depth_ab}, BA={depth_ba}"
    );
    assert!(
        depth_ab >= 4,
        "cyclic spread ...B must not be poisoned to depth 1 (got {depth_ab})"
    );
}

#[test]
fn complexity_measurement_is_order_independent_and_unpoisoned_on_cyclic_fragments() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                users(first: Int): [User!]!
            }
            type User { id: ID! }
            ",
        )
        .build()
        .unwrap();

    let doc_ab = parse(
        r"
        query { ...A ...B }
        fragment A on Query { users(first: 100) { id } ...B }
        fragment B on Query { ...A }
        ",
    );
    let doc_ba = parse(
        r"
        query { ...B ...A }
        fragment A on Query { users(first: 100) { id } ...B }
        fragment B on Query { ...A }
        ",
    );

    let limiter = MaxComplexityInstrumentation::new(10_000);
    let cost_ab = limiter.measure_document(&schema, &doc_ab);
    let cost_ba = limiter.measure_document(&schema, &doc_ba);

    assert_eq!(
        cost_ab, cost_ba,
        "complexity must not depend on spread order: AB={cost_ab}, BA={cost_ba}"
    );
    assert!(
        cost_ab >= 202,
        "cyclic spread ...B must not be poisoned to cost 0 (got {cost_ab})"
    );
}

#[test]
fn cyclic_diamond_fragments_stay_linear_in_depth_and_complexity() {
    // 40-level diamond WITH a back-edge ...F0 at the bottom: must still run in
    // linear time without exponential blowup.
    let mut src = String::from("{ user { ...F0 } }\n");
    for i in 0..40 {
        let next = i + 1;
        if next < 40 {
            writeln!(
                src,
                "fragment F{i} on User {{ a {{ ...F{next} }} b {{ ...F{next} }} }}"
            )
            .unwrap();
        } else {
            writeln!(src, "fragment F{i} on User {{ id ...F0 }}").unwrap();
        }
    }

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { user: User } type User { id: ID! a: User b: User }")
            .build()
            .unwrap();
        let doc = parse(&src);
        let depth = MaxDepthInstrumentation::new(100).measure_document(&doc);
        let complexity = MaxComplexityInstrumentation::new(100).measure_document(&schema, &doc);
        let _ = tx.send((depth, complexity));
    });

    let (depth, complexity) = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("cyclic diamond must finish in linear time");
    assert!(depth >= 41, "expected depth >= 41, got {depth}");
    assert!(
        complexity > 100,
        "expected complexity > 100, got {complexity}"
    );
}

// ---------------------------------------------------------------------------
// Bug 2: Schema default coercion circular-default blowup & arbitrary nesting
// ---------------------------------------------------------------------------

#[test]
fn circular_input_object_default_is_rejected_without_exponential_blowup() {
    // Self-referential nullable input object with `{}` default on two fields plus
    // 14 unrelated input objects. The old fixed-point loop built 2^17 objects and
    // cloned the whole schema 16 times!
    let mut sdl = String::from(
        r"
        input Tree {
            left: Tree = {}
            right: Tree = {}
        }
        type Query { test(t: Tree): String }
        ",
    );
    for i in 0..14 {
        writeln!(sdl, "input Unrelated{i} {{ x: Int }}").unwrap();
    }

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = Schema::from_sdl(&sdl);
        let _ = tx.send(res.map(|_| ()).map_err(|e| e.to_string()));
    });

    let result = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("circular default coercion must not blow up");
    let err = result.expect_err("circular default value must be rejected as a SchemaError");
    assert!(
        err.to_lowercase().contains("circular"),
        "expected circular default diagnostic, got: {err}"
    );
}

#[test]
fn non_circular_self_referential_input_defaults_remain_valid() {
    // `child: Node = null` and `child: Node = { child: null }` terminate finitely.
    let s1 = Schema::from_sdl(
        r"
        input Node { child: Node = null, f: Float = 1 }
        type Query { test(n: Node = {}): String }
        ",
    );
    assert!(s1.is_ok(), "{:?}", s1.err());

    let s2 = Schema::from_sdl(
        r"
        input Node { child: Node = { child: null }, f: Float = 1 }
        type Query { test(n: Node = {}): String }
        ",
    );
    assert!(s2.is_ok(), "{:?}", s2.err());
}

// ---------------------------------------------------------------------------
// Bug 3: Programmatic defaults & reserved `__` names in extensions / builder
// ---------------------------------------------------------------------------

#[test]
fn type_extensions_reject_reserved_dunder_names() {
    let err = Schema::from_sdl(
        r"
        type Query { a: String }
        extend type Query { __evil: String }
        ",
    )
    .expect_err("extend type must reject fields beginning with __");
    assert!(err.to_string().contains("__evil"), "{err}");

    let err_enum = Schema::from_sdl(
        r"
        enum Status { OK }
        extend enum Status { __BAD }
        type Query { s: Status }
        ",
    )
    .expect_err("extend enum must reject values beginning with __");
    assert!(err_enum.to_string().contains("__BAD"), "{err_enum}");

    let err_input = Schema::from_sdl(
        r"
        input Filter { q: String }
        extend input Filter { __secret: String }
        type Query { f(filter: Filter): String }
        ",
    )
    .expect_err("extend input must reject fields beginning with __");
    assert!(err_input.to_string().contains("__secret"), "{err_input}");
}

#[test]
fn programmatic_schema_validates_defaults_and_reserved_names() {
    // Programmatic invalid default (String default for Int argument) must be caught.
    let mut args = OrderedMap::new();
    args.insert(
        "n".to_owned(),
        InputValueDef {
            name: "n".to_owned(),
            description: None,
            ty: TypeRef::named("Int"),
            default_value: Some(Value::String("not-an-int".to_owned())),
            default_value_ast: None,
            deprecation: None,
            directives: Vec::new(),
        },
    );
    let mut fields = OrderedMap::new();
    fields.insert(
        "f".to_owned(),
        FieldDef {
            name: "f".to_owned(),
            description: None,
            arguments: args,
            ty: TypeRef::named("String"),
            deprecation: None,
            directives: Vec::new(),
        },
    );
    let err = SchemaBuilder::new()
        .add_type(TypeDef::Object(ObjectType {
            name: "Query".to_owned(),
            description: None,
            interfaces: Vec::new(),
            fields,
            directives: Vec::new(),
        }))
        .build()
        .expect_err("programmatic invalid default_value must fail schema validation");
    assert!(err.to_string().contains("Invalid default value"), "{err}");

    // Programmatic reserved __ type name must be rejected rather than silently overwritten.
    let mut dummy_fields = OrderedMap::new();
    dummy_fields.insert(
        "x".to_owned(),
        FieldDef {
            name: "x".to_owned(),
            description: None,
            arguments: OrderedMap::new(),
            ty: TypeRef::named("String"),
            deprecation: None,
            directives: Vec::new(),
        },
    );
    let err_dunder = SchemaBuilder::new()
        .add_sdl("type Query { ok: String }")
        .add_type(TypeDef::Object(ObjectType {
            name: "__Type".to_owned(),
            description: None,
            interfaces: Vec::new(),
            fields: dummy_fields,
            directives: Vec::new(),
        }))
        .build()
        .expect_err("programmatic type starting with __ must be rejected");
    assert!(err_dunder.to_string().contains("__Type"), "{err_dunder}");
}

// ---------------------------------------------------------------------------
// Bug 4: MergeValidator global pair-cache poisoning & inline-fragment dupes
// ---------------------------------------------------------------------------

#[test]
fn merge_validator_does_not_silence_fragment_conflict_after_earlier_sub_conflict() {
    let schema = Schema::from_sdl(
        r"
        type Query { a: Obj b: Obj }
        type Obj { x: String y: Int z: String }
        ",
    )
    .unwrap();

    // `a` has direct sub-conflict on `k` AND spreads F1/F2 (which conflict on `m`).
    // `b` independently spreads F1 and F2 and MUST also report the `m` conflict!
    let doc = parse(
        r"
        query {
            a { k: x ...F1 }
            a { k: y ...F2 }
            b { ...F1 ...F2 }
        }
        fragment F1 on Obj { m: x }
        fragment F2 on Obj { m: z }
        ",
    );

    let errors = validate(&schema, &doc);
    let msgs: Vec<&str> = errors.iter().map(|e| e.message.as_str()).collect();
    assert!(
        msgs.iter().any(|m| m.contains("\"m\"")),
        "conflict on \"m\" between F1 and F2 in `b` was silenced! errors: {msgs:?}"
    );
}

#[test]
fn merge_validator_does_not_duplicate_errors_inside_inline_fragments() {
    let schema = Schema::from_sdl("type Query { x: String y: String }").unwrap();
    let doc = parse(
        r"
        query {
            ... on Query {
                a: x
                a: y
            }
        }
        ",
    );

    let errors = validate(&schema, &doc);
    assert_eq!(
        errors.len(),
        1,
        "conflict inside inline fragment must be reported once, got: {errors:?}"
    );
}

#[test]
fn circular_mutual_input_object_defaults_are_rejected() {
    let err = Schema::from_sdl(
        r"
        input A { b: B = {} }
        input B { a: A = {} }
        type Query { test(a: A): String }
        ",
    )
    .expect_err("mutual circular defaults must be rejected");
    assert!(
        err.to_string().to_lowercase().contains("circular"),
        "expected circular default diagnostic, got: {err}"
    );
}

#[test]
fn merge_validator_upgrades_pair_cache_from_mutually_exclusive_to_always() {
    let schema = Schema::from_sdl(
        r"
        interface Pet { name: String }
        type Dog implements Pet { name: String, a: String, b: String }
        type Cat implements Pet { name: String, a: String, b: String }
        type Query { pet: Pet, dog: Dog }
        ",
    )
    .unwrap();

    // F1 and F2 select different fields (`a` vs `b`) aliased to `x`, both returning String.
    // Under mutually exclusive parent branches (`Dog` vs `Cat`), they are ALLOWED.
    // Under a non-mutually-exclusive branch (`dog: Dog`), they MUST conflict even though
    // `(F1, F2)` was already compared under `MutuallyExclusiveOnly`!
    let doc = parse(
        r"
        query {
            pet {
                ... on Dog { ...F1 }
                ... on Cat { ...F2 }
            }
            dog {
                ...F1
                ...F2
            }
        }
        fragment F1 on Pet { x: a }
        fragment F2 on Pet { x: b }
        ",
    );

    let errors = validate(&schema, &doc);
    assert!(
        errors
            .iter()
            .any(|e| e.message.contains("\"x\"") && e.message.contains("different fields")),
        "expected conflict when upgrading pair cache from MutuallyExclusiveOnly to Always: {errors:?}"
    );
}

#[tokio::test]
async fn dispatch_driver_completes_sibling_external_io_during_async_dispatch() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use artemis_core::{BatchDispatcher, BoxFuture, ExecutionRequest, execute};
    use tokio::sync::Notify;

    struct AsyncWaveDispatcher {
        pending: AtomicBool,
        wave_gate: Arc<Notify>,
        released: Arc<AtomicBool>,
        resolver_notify: Arc<Notify>,
    }

    impl BatchDispatcher for AsyncWaveDispatcher {
        fn has_pending(&self) -> bool {
            self.pending.load(Ordering::SeqCst)
        }

        fn dispatch(&self) -> BoxFuture<'_, usize> {
            Box::pin(async move {
                if !self.pending.swap(false, Ordering::SeqCst) {
                    return 0;
                }
                self.wave_gate.notified().await;
                self.released.store(true, Ordering::SeqCst);
                self.resolver_notify.notify_waiters();
                1
            })
        }
    }

    let wave_gate = Arc::new(Notify::new());
    let io_gate = Arc::new(Notify::new());
    let released = Arc::new(AtomicBool::new(false));
    let resolver_notify = Arc::new(Notify::new());

    let dispatcher = Arc::new(AsyncWaveDispatcher {
        pending: AtomicBool::new(false),
        wave_gate: Arc::clone(&wave_gate),
        released: Arc::clone(&released),
        resolver_notify: Arc::clone(&resolver_notify),
    });

    let disp_for_key = Arc::clone(&dispatcher);
    let released_for_key = Arc::clone(&released);
    let notify_for_key = Arc::clone(&resolver_notify);
    let io_for_sibling = Arc::clone(&io_gate);

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { batched: String! external: String! }")
        .async_resolver("Query", "batched", move |_| {
            let disp = Arc::clone(&disp_for_key);
            let rel = Arc::clone(&released_for_key);
            let notify = Arc::clone(&notify_for_key);
            async move {
                let notified = notify.notified();
                disp.pending.store(true, Ordering::SeqCst);
                if !rel.load(Ordering::SeqCst) {
                    notified.await;
                }
                Ok(Value::from("from-batch"))
            }
        })
        .async_resolver("Query", "external", move |_| {
            let gate = Arc::clone(&io_for_sibling);
            async move {
                gate.notified().await;
                Ok(Value::from("from-io"))
            }
        })
        .build()
        .unwrap();

    let driver_task = tokio::spawn(async move {
        execute(
            &schema,
            ExecutionRequest::new("{ batched external }").dispatcher(dispatcher),
        )
        .await
    });

    // Let the first poll start the async dispatch wave, then wake the sibling external I/O
    // while the dispatch wave is still Pending, and finally release the dispatch wave.
    tokio::task::yield_now().await;
    io_gate.notify_one();
    tokio::task::yield_now().await;
    wave_gate.notify_one();

    let resp = tokio::time::timeout(Duration::from_secs(5), driver_task)
        .await
        .expect("execution must not hang when external I/O wakes mid-dispatch")
        .expect("task panicked");
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([
            ("batched", Value::from("from-batch")),
            ("external", Value::from("from-io")),
        ]))
    );
}

// ---------------------------------------------------------------------------
// Bug: FieldTimingInstrumentation shared by concurrent executions
// (spec/asis/FieldTimingAsIs.tla: NoForeignSamples, NoLostSamples)
// ---------------------------------------------------------------------------

mod field_timing_sessions {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use artemis_core::{
        ExecutionInfo, ExecutionRequest, ExecutionResponse, FieldTimingInstrumentation,
        Instrumentation, Schema, SchemaBuilder, Value, execute,
    };
    use tokio::sync::Notify;

    fn gated_schema(gate: &Arc<Notify>) -> Schema {
        let g = Arc::clone(gate);
        SchemaBuilder::new()
            .add_sdl("type Query { slow: Int, fast: Int }")
            .async_resolver("Query", "slow", move |_| {
                let g = Arc::clone(&g);
                async move {
                    g.notified().await;
                    Ok(Value::Int(1))
                }
            })
            .sync_resolver("Query", "fast", |_| Ok(Value::Int(2)))
            .build()
            .unwrap()
    }

    fn traced_fields(resp: &ExecutionResponse) -> Vec<String> {
        let tracing = resp.extensions.get("tracing").expect("tracing attached");
        let Some(Value::List(entries)) = tracing.as_object().and_then(|o| o.get("resolvers"))
        else {
            panic!("tracing.resolvers missing");
        };
        let mut names: Vec<String> = entries
            .iter()
            .filter_map(|e| e.as_object()?.get("fieldName")?.as_str().map(str::to_owned))
            .collect();
        names.sort();
        names
    }

    /// Trace (NoForeignSamples): A starts, suspends on `slow`; B runs `{ fast }`
    /// to completion; A resumes and ends. A's tracing held B's `fast`.
    #[tokio::test]
    async fn concurrent_execution_does_not_receive_another_requests_samples() {
        let gate = Arc::new(Notify::new());
        let schema = gated_schema(&gate);
        let timing = Arc::new(FieldTimingInstrumentation::new(true));

        let a = execute(
            &schema,
            ExecutionRequest::new("{ slow }").instrumentation(timing.clone()),
        );
        let b = async {
            tokio::task::yield_now().await;
            let r = execute(
                &schema,
                ExecutionRequest::new("{ fast }").instrumentation(timing.clone()),
            )
            .await;
            gate.notify_one();
            r
        };
        let (ra, rb) = tokio::join!(a, b);
        assert_eq!(traced_fields(&ra), ["slow"]);
        assert_eq!(traced_fields(&rb), ["fast"]);
    }

    /// Trace (NoLostSamples): B records `fast` and suspends on `slow`; A's
    /// `on_execute_start` cleared the shared buffer, so B's tracing lost `fast`.
    #[tokio::test]
    async fn concurrent_execution_start_does_not_erase_another_requests_samples() {
        let gate = Arc::new(Notify::new());
        let schema = gated_schema(&gate);
        let timing = Arc::new(FieldTimingInstrumentation::new(true));

        let b = execute(
            &schema,
            ExecutionRequest::new("{ fast slow }").instrumentation(timing.clone()),
        );
        let a = async {
            tokio::task::yield_now().await;
            let r = execute(
                &schema,
                ExecutionRequest::new("{ __typename }").instrumentation(timing.clone()),
            )
            .await;
            gate.notify_one();
            r
        };
        let (rb, ra) = tokio::join!(b, a);
        assert_eq!(traced_fields(&rb), ["fast", "slow"]);
        assert_eq!(traced_fields(&ra), ["__typename"]);
        assert_eq!(
            timing.timings().len(),
            2,
            "timings() is the last finished execution"
        );
    }

    #[derive(Default)]
    struct Lifecycle {
        started: AtomicUsize,
        ended: AtomicUsize,
        cancelled: AtomicUsize,
    }

    impl Instrumentation for Lifecycle {
        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.started.fetch_add(1, Ordering::SeqCst);
        }
        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _r: &mut ExecutionResponse) {
            self.ended.fetch_add(1, Ordering::SeqCst);
        }
        fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
            self.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A dropped execution (client disconnect) closes its hooks with
    /// `on_execute_cancelled`, so per-execution state is released; a completed
    /// one closes with `on_execute_end` only.
    #[tokio::test]
    async fn every_execute_start_is_closed_by_exactly_one_end_or_cancel() {
        let gate = Arc::new(Notify::new());
        let schema = gated_schema(&gate);
        let lifecycle = Arc::new(Lifecycle::default());
        let timing = Arc::new(FieldTimingInstrumentation::new(true));

        let request = || {
            ExecutionRequest::new("{ fast slow }")
                .instrumentation(lifecycle.clone())
                .instrumentation(timing.clone())
        };

        // Cancelled mid-flight: poll once so `slow` parks on `gate`, then drop.
        {
            use std::future::Future;
            use std::task::{Context, Waker};
            let fut = std::pin::pin!(execute(&schema, request()));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(
                fut.poll(&mut cx).is_pending(),
                "execution should still be pending"
            );
        }
        assert_eq!(lifecycle.started.load(Ordering::SeqCst), 1);
        assert_eq!(lifecycle.ended.load(Ordering::SeqCst), 0);
        assert_eq!(lifecycle.cancelled.load(Ordering::SeqCst), 1);

        // Completed: end only, and the cancelled run left nothing behind.
        let done = async {
            tokio::task::yield_now().await;
            gate.notify_one();
        };
        let (resp, ()) = tokio::join!(execute(&schema, request()), done);
        assert_eq!(lifecycle.started.load(Ordering::SeqCst), 2);
        assert_eq!(lifecycle.ended.load(Ordering::SeqCst), 1);
        assert_eq!(lifecycle.cancelled.load(Ordering::SeqCst), 1);
        assert_eq!(traced_fields(&resp), ["fast", "slow"]);
    }
}

// ---------------------------------------------------------------------------
// Executor mode split (ef34258): the zero-instrumentation fast path and the
// instrumented path must produce identical responses.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn instrumented_and_uninstrumented_execution_agree() {
    use std::sync::Arc;

    use artemis_core::{ExecutionRequest, FieldError, Instrumentation, execute};

    struct Noop;
    impl Instrumentation for Noop {}

    let schema = SchemaBuilder::new()
        .add_sdl(
            r#"
            "desc" type Query { a: Int, items: [Item!]!, slow: Item, boom: Int!, list: [[Int]] }
            interface Node { id: ID! }
            type Item implements Node { id: ID!, name: String, bad: String!, child: Item, slowName: String }
            type Mutation { m1: Int, m2: Item! }
            enum E { X Y @deprecated(reason: "r") }
            input In { a: Int = 3, e: E }
            "#,
        )
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("id", Value::from("1")), ("name", Value::from("one"))]),
                Value::object([("id", Value::from("2"))]),
            ]))
        })
        .async_resolver("Query", "slow", |_| async {
            Ok(Value::object([("id", Value::from("s"))]))
        })
        .sync_resolver("Query", "boom", |_| Err(FieldError::new("boom")))
        .async_resolver("Item", "slowName", |_| async { Ok(Value::from("sn")) })
        .sync_resolver("Query", "list", |_| {
            Ok(Value::List(vec![Value::List(vec![Value::Int(1), Value::Null])]))
        })
        .async_resolver("Mutation", "m1", |_| async { Ok(Value::Int(1)) })
        .async_resolver("Mutation", "m2", |_| async { Ok(Value::Null) })
        .build()
        .unwrap();

    let cases: &[(&str, bool)] = &[
        (artemis_bench::corpora::graphql::INTROSPECTION_QUERY, true),
        ("{ __typename a }", true),
        (
            "{ __schema { queryType { name } t: types { name kind } description } }",
            true,
        ),
        (
            r#"{ __type(name: "Item") { name fields { name type { kind ofType { name kind } } } interfaces { name } } }"#,
            true,
        ),
        (
            r#"{ __type(name: "E") { enumValues(includeDeprecated: true) { name isDeprecated deprecationReason } } }"#,
            true,
        ),
        (
            r#"{ __type(name: "In") { inputFields { name defaultValue type { name } } } }"#,
            true,
        ),
        (r#"{ __type(name: "Nope") { name } }"#, true),
        (
            "query($n: String!) { __type(name: $n) { name __typename } }",
            true,
        ),
        ("{ items { id name bad __typename } }", true),
        (
            "{ items { id slowName child { id } } slow { id slowName } }",
            true,
        ),
        ("{ boom a }", true),
        ("{ list }", true),
        (
            "{ a unknownField __schema { unknown queryType { name } } }",
            false,
        ),
        (r#"{ __type(name: "Item", extra: 1) { name } }"#, false),
        ("mutation { m1 m2 { id } }", true),
        (
            "{ x: __typename ...F } fragment F on Query { __typename a }",
            true,
        ),
        ("{ __schema { __typename queryType { __typename } } }", true),
    ];
    for &(query, validate) in cases {
        let mut vars = OrderedMap::new();
        vars.insert("n".to_owned(), Value::from("Item"));
        let request = || {
            ExecutionRequest::new(query)
                .validate(validate)
                .variables(vars.clone())
        };
        let plain = execute(&schema, request()).await;
        let instrumented = execute(&schema, request().instrumentation(Arc::new(Noop))).await;
        assert_eq!(
            plain.to_json_string(),
            instrumented.to_json_string(),
            "modes disagree for {query}"
        );
    }
}

// ---------------------------------------------------------------------------
// ExecutionRequest dual instrumentation storage + PhaseMasks bit-index alignment
// ---------------------------------------------------------------------------

mod request_instrumentations {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use artemis_core::{
        ExecuteAction, ExecuteContext, ExecutionInfo, ExecutionRequest, ExecutionResponse,
        Instrumentation, InstrumentationPhases, MaxDepthInstrumentation, NextExecute,
        RequestAction, RequestContext, RequestEndContext, Schema, SchemaBuilder, Value, execute,
        execute_document, execute_incremental, subscribe, subscription,
    };

    fn test_schema() -> Schema {
        SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    a: String
                    nested: Nested
                }
                type Nested {
                    leaf: String
                }
                type Subscription {
                    ticks: String
                }
                ",
            )
            .incremental_delivery(true)
            .sync_resolver("Query", "a", |_| Ok(Value::from("ok")))
            .sync_resolver("Query", "nested", |_| {
                Ok(Value::object([("leaf", Value::from("deep"))]))
            })
            .sync_subscription("Subscription", "ticks", |_| {
                Ok(subscription::event_stream(subscription::iter([Ok(
                    Value::from("t1"),
                )])))
            })
            .sync_resolver("Subscription", "ticks", |ctx| Ok(ctx.parent.clone()))
            .build()
            .unwrap()
    }

    /// Hook declaring ONLY `VALIDATE`, recording every phase invocation to catch
    /// both silent bypasses and shifted-bitmask invocations of undeclared phases.
    struct SharedValidateOnly {
        validate_starts: AtomicUsize,
        unexpected_request_starts: AtomicUsize,
        unexpected_request_ends: AtomicUsize,
        unexpected_execute_starts: AtomicUsize,
        unexpected_execute_ends: AtomicUsize,
        order_log: Option<Arc<Mutex<Vec<&'static str>>>>,
        label: &'static str,
    }

    impl SharedValidateOnly {
        fn new(label: &'static str, order_log: Option<Arc<Mutex<Vec<&'static str>>>>) -> Self {
            Self {
                validate_starts: AtomicUsize::new(0),
                unexpected_request_starts: AtomicUsize::new(0),
                unexpected_request_ends: AtomicUsize::new(0),
                unexpected_execute_starts: AtomicUsize::new(0),
                unexpected_execute_ends: AtomicUsize::new(0),
                order_log,
                label,
            }
        }
    }

    impl Instrumentation for SharedValidateOnly {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::VALIDATE
        }

        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            self.unexpected_request_starts
                .fetch_add(1, Ordering::SeqCst);
            RequestAction::Continue
        }

        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.unexpected_request_ends.fetch_add(1, Ordering::SeqCst);
        }

        fn on_validate_start(&self, _schema: &Schema, _document: &artemis_parser::Document) {
            self.validate_starts.fetch_add(1, Ordering::SeqCst);
            if let Some(log) = &self.order_log {
                log.lock().unwrap().push(self.label);
            }
        }

        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.unexpected_execute_starts
                .fetch_add(1, Ordering::SeqCst);
        }

        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.unexpected_execute_ends.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Hook declaring `REQUEST | EXECUTE` (or `EXECUTE` only) that verifies its
    /// own `RequestStates` slot and phase callbacks run properly.
    struct OwnedReqExecHook {
        phases: InstrumentationPhases,
        request_starts: AtomicUsize,
        request_ends: AtomicUsize,
        execute_starts: AtomicUsize,
        execute_ends: AtomicUsize,
        saw_own_state_in_execute: AtomicUsize,
        saw_own_state_in_request_end: AtomicUsize,
    }

    impl OwnedReqExecHook {
        fn new(phases: InstrumentationPhases) -> Self {
            Self {
                phases,
                request_starts: AtomicUsize::new(0),
                request_ends: AtomicUsize::new(0),
                execute_starts: AtomicUsize::new(0),
                execute_ends: AtomicUsize::new(0),
                saw_own_state_in_execute: AtomicUsize::new(0),
                saw_own_state_in_request_end: AtomicUsize::new(0),
            }
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    struct OwnedMarker(u32);

    impl Instrumentation for OwnedReqExecHook {
        fn phases(&self) -> InstrumentationPhases {
            self.phases
        }

        fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
            self.request_starts.fetch_add(1, Ordering::SeqCst);
            ctx.set_state(OwnedMarker(42));
            RequestAction::Continue
        }

        fn on_request_end(
            &self,
            ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.request_ends.fetch_add(1, Ordering::SeqCst);
            if ctx.state::<OwnedMarker>() == Some(&OwnedMarker(42)) {
                self.saw_own_state_in_request_end
                    .fetch_add(1, Ordering::SeqCst);
            }
        }

        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.execute_starts.fetch_add(1, Ordering::SeqCst);
        }

        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            if ctx.state::<OwnedMarker>() == Some(&OwnedMarker(42)) {
                self.saw_own_state_in_execute.fetch_add(1, Ordering::SeqCst);
            }
            ExecuteAction::future(next.run(ctx))
        }

        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.execute_ends.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Bug 1: pushing directly to `req.instrumentations` after
    /// `with_shared_instrumentations` must NEVER drop the shared hooks
    /// (e.g. `MaxDepthInstrumentation`) on any entry point.
    #[tokio::test]
    async fn shared_security_hook_is_not_dropped_after_direct_push_on_all_entries() {
        let schema = test_schema();
        let depth_guard: Arc<dyn Instrumentation> = Arc::new(MaxDepthInstrumentation::new(1));
        let shared: Arc<[Arc<dyn Instrumentation>]> = Arc::from([depth_guard]);
        let noop_owned: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("O", None));

        let make_req = |query: &str| {
            let mut req = ExecutionRequest::new(query).shared_instrumentations(Arc::clone(&shared));
            req.instrumentations.push(Arc::clone(&noop_owned));
            req
        };

        // 1. execute
        let resp = execute(&schema, make_req("{ nested { leaf } }")).await;
        assert!(
            !resp.errors.is_empty(),
            "execute must not bypass shared MaxDepthInstrumentation when req.instrumentations is pushed"
        );

        // 2. execute_document (borrows &ExecutionRequest)
        let doc = super::parse("{ nested { leaf } }");
        let req_doc = make_req("{ nested { leaf } }");
        let resp_doc = execute_document(&schema, &doc, &req_doc).await;
        assert!(
            !resp_doc.errors.is_empty(),
            "execute_document must not bypass shared MaxDepthInstrumentation when req.instrumentations is pushed"
        );

        // 3. subscribe
        let sub_res = subscribe(&schema, make_req("{ nested { leaf } }")).await;
        assert!(
            sub_res.is_err(),
            "subscribe must not bypass shared MaxDepthInstrumentation when req.instrumentations is pushed"
        );

        // 4. execute_incremental
        let inc_res =
            execute_incremental(&schema, make_req("{ ... @defer { nested { leaf } } }")).await;
        assert!(
            inc_res.is_err(),
            "execute_incremental must not bypass shared MaxDepthInstrumentation when req.instrumentations is pushed"
        );
    }

    /// Bug 2: pushing a `REQUEST | EXECUTE` hook onto `req.instrumentations`
    /// after `with_shared_instrumentations` must NOT shift `PhaseMasks` bit
    /// indices onto the shared hook or corrupt `RequestStates`.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn split_storage_does_not_shift_phase_masks_or_corrupt_request_states() {
        let schema = test_schema();

        // Test across execute, execute_document, subscribe, and execute_incremental.
        for mode in ["execute", "execute_document", "subscribe", "incremental"] {
            let shared_hook = Arc::new(SharedValidateOnly::new("S", None));
            let owned_hook = Arc::new(OwnedReqExecHook::new(
                InstrumentationPhases::REQUEST.union(InstrumentationPhases::EXECUTE),
            ));
            let shared: Arc<[Arc<dyn Instrumentation>]> =
                Arc::from([shared_hook.clone() as Arc<dyn Instrumentation>]);

            let query = match mode {
                "subscribe" => "subscription { ticks }",
                "incremental" => "{ a ... @defer { nested { leaf } } }",
                _ => "{ a }",
            };
            let mut req = ExecutionRequest::new(query).shared_instrumentations(shared);
            req.instrumentations.push(owned_hook.clone());

            match mode {
                "execute" => {
                    let resp = execute(&schema, req).await;
                    assert!(resp.errors.is_empty(), "{mode}: {:?}", resp.errors);
                }
                "execute_document" => {
                    let doc = super::parse(query);
                    let resp = execute_document(&schema, &doc, &req).await;
                    assert!(resp.errors.is_empty(), "{mode}: {:?}", resp.errors);
                }
                "subscribe" => {
                    let mut stream = subscribe(&schema, req)
                        .await
                        .expect("subscribe should succeed");
                    let first = stream.next().await.expect("one event");
                    assert!(first.errors.is_empty(), "{mode}: {:?}", first.errors);
                    assert!(stream.next().await.is_none());
                }
                "incremental" => {
                    let mut stream = execute_incremental(&schema, req)
                        .await
                        .expect("incremental should succeed");
                    let mut count = 0;
                    while let Some(payload) = stream.next().await {
                        assert!(payload.errors.is_empty(), "{mode}: {:?}", payload.errors);
                        count += 1;
                    }
                    assert!(count >= 1);
                }
                _ => unreachable!(),
            }

            assert_eq!(
                shared_hook.validate_starts.load(Ordering::SeqCst),
                1,
                "{mode}: shared VALIDATE hook must run once"
            );
            assert_eq!(
                shared_hook.unexpected_request_starts.load(Ordering::SeqCst),
                0,
                "{mode}: shared VALIDATE-only hook must NOT receive on_request_start (shifted mask)"
            );
            assert_eq!(
                shared_hook.unexpected_request_ends.load(Ordering::SeqCst),
                0,
                "{mode}: shared VALIDATE-only hook must NOT receive on_request_end (shifted mask)"
            );
            assert_eq!(
                shared_hook.unexpected_execute_starts.load(Ordering::SeqCst),
                0,
                "{mode}: shared VALIDATE-only hook must NOT receive on_execute_start (shifted mask)"
            );
            assert_eq!(
                shared_hook.unexpected_execute_ends.load(Ordering::SeqCst),
                0,
                "{mode}: shared VALIDATE-only hook must NOT receive on_execute_end (shifted mask)"
            );
            assert_eq!(
                owned_hook.request_starts.load(Ordering::SeqCst),
                1,
                "{mode}: owned REQUEST hook must run on_request_start once"
            );
            assert_eq!(
                owned_hook.request_ends.load(Ordering::SeqCst),
                1,
                "{mode}: owned REQUEST hook must run on_request_end once"
            );
            assert!(
                owned_hook.execute_starts.load(Ordering::SeqCst) >= 1,
                "{mode}: owned EXECUTE hook must run on_execute_start"
            );
            assert_eq!(
                owned_hook.execute_starts.load(Ordering::SeqCst),
                owned_hook.execute_ends.load(Ordering::SeqCst),
                "{mode}: owned EXECUTE start/end must balance"
            );
            assert_eq!(
                owned_hook.saw_own_state_in_execute.load(Ordering::SeqCst),
                owned_hook.execute_starts.load(Ordering::SeqCst),
                "{mode}: owned hook must see its own RequestStates slot in execute"
            );
            assert_eq!(
                owned_hook
                    .saw_own_state_in_request_end
                    .load(Ordering::SeqCst),
                1,
                "{mode}: owned hook must see its own RequestStates slot in on_request_end"
            );
        }
    }

    /// Bug 2 (non-REQUEST variant): even without `REQUEST`, `subscribe` and
    /// `execute_incremental` call `take_owned_instrumentations()` when building
    /// `SubInstrumentation` / `OwnedRequestHooks`, which shifted `EXECUTE` masks.
    #[tokio::test]
    async fn split_storage_without_request_phase_does_not_shift_stream_masks() {
        let schema = test_schema();
        for mode in ["subscribe", "incremental"] {
            let shared_hook = Arc::new(SharedValidateOnly::new("S", None));
            let owned_hook = Arc::new(OwnedReqExecHook::new(InstrumentationPhases::EXECUTE));
            let shared: Arc<[Arc<dyn Instrumentation>]> =
                Arc::from([shared_hook.clone() as Arc<dyn Instrumentation>]);

            let query = if mode == "subscribe" {
                "subscription { ticks }"
            } else {
                "{ a ... @defer { nested { leaf } } }"
            };
            let mut req = ExecutionRequest::new(query).shared_instrumentations(shared);
            req.instrumentations.push(owned_hook.clone());

            let mut stream = if mode == "subscribe" {
                subscribe(&schema, req).await.unwrap()
            } else {
                execute_incremental(&schema, req).await.unwrap()
            };
            while let Some(resp) = stream.next().await {
                assert!(resp.errors.is_empty(), "{mode}: {:?}", resp.errors);
            }

            assert_eq!(
                shared_hook.validate_starts.load(Ordering::SeqCst),
                1,
                "{mode}"
            );
            assert_eq!(
                shared_hook.unexpected_execute_starts.load(Ordering::SeqCst),
                0,
                "{mode}: shared VALIDATE-only hook must NOT receive on_execute_start"
            );
            assert!(
                owned_hook.execute_starts.load(Ordering::SeqCst) >= 1,
                "{mode}: owned EXECUTE hook must run"
            );
            assert_eq!(
                owned_hook.execute_starts.load(Ordering::SeqCst),
                owned_hook.execute_ends.load(Ordering::SeqCst),
                "{mode}"
            );
        }
    }

    /// Bug 2b: calling `with_instrumentation` or `with_shared_instrumentations`
    /// after a split (`with_shared_instrumentations` + `req.instrumentations.push`)
    /// must preserve canonical `[shared..., owned..., added...]` registration order.
    #[tokio::test]
    async fn builder_after_split_preserves_canonical_onion_order() {
        let schema = test_schema();
        let log = Arc::new(Mutex::new(Vec::new()));
        let s: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("S", Some(log.clone())));
        let o: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("O", Some(log.clone())));
        let x: Arc<dyn Instrumentation> = Arc::new(SharedValidateOnly::new("X", Some(log.clone())));

        let mut req = ExecutionRequest::new("{ a }").shared_instrumentations(Arc::from([s]));
        req.instrumentations.push(o);
        let req = req.instrumentation(x);

        let resp = execute(&schema, req).await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(*log.lock().unwrap(), vec!["S", "O", "X"]);

        // Same check for `with_shared_instrumentations` called after a split.
        let log2 = Arc::new(Mutex::new(Vec::new()));
        let s2: Arc<dyn Instrumentation> =
            Arc::new(SharedValidateOnly::new("S", Some(log2.clone())));
        let o2: Arc<dyn Instrumentation> =
            Arc::new(SharedValidateOnly::new("O", Some(log2.clone())));
        let x2: Arc<dyn Instrumentation> =
            Arc::new(SharedValidateOnly::new("X", Some(log2.clone())));

        let mut req2 = ExecutionRequest::new("{ a }").shared_instrumentations(Arc::from([s2]));
        req2.instrumentations.push(o2);
        let req2 = req2.shared_instrumentations(Arc::from([x2]));

        let resp2 = execute(&schema, req2).await;
        assert!(resp2.errors.is_empty(), "{:?}", resp2.errors);
        assert_eq!(*log2.lock().unwrap(), vec!["S", "O", "X"]);
    }

    /// Bug 3 (`subscription.rs:1706`): an incremental query routed via
    /// `subscribe` whose `REQUEST` hook returns `Skip` (leaving
    /// `!has_active_request`) must pass `started = 0` to `response_stream` and
    /// never invoke `on_request_end` or `on_request_cancelled` (including with
    /// >64 hooks where `slot_has_phase` uses the slice fallback).
    #[tokio::test]
    async fn subscribe_incremental_skipped_request_hook_does_not_close_hooks() {
        struct SkipRequest {
            starts: AtomicUsize,
            ends: AtomicUsize,
            cancels: AtomicUsize,
        }

        impl Instrumentation for SkipRequest {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::REQUEST
            }

            fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
                self.starts.fetch_add(1, Ordering::SeqCst);
                RequestAction::Skip
            }

            fn on_request_end(
                &self,
                _ctx: &RequestEndContext<'_>,
                _response: Option<&mut ExecutionResponse>,
            ) {
                self.ends.fetch_add(1, Ordering::SeqCst);
            }

            fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
                self.cancels.fetch_add(1, Ordering::SeqCst);
            }
        }

        let schema = test_schema();
        for extra_count in [0usize, 65] {
            let skip = Arc::new(SkipRequest {
                starts: AtomicUsize::new(0),
                ends: AtomicUsize::new(0),
                cancels: AtomicUsize::new(0),
            });
            let mut req = ExecutionRequest::new("{ a ... @defer { nested { leaf } } }")
                .instrumentation(skip.clone());
            for _ in 0..extra_count {
                req.instrumentations
                    .push(Arc::new(SharedValidateOnly::new("E", None)));
            }
            let mut stream = subscribe(&schema, req)
                .await
                .expect("subscribe incremental should succeed");
            let mut payloads = 0;
            while let Some(resp) = stream.next().await {
                assert!(resp.errors.is_empty(), "{:?}", resp.errors);
                payloads += 1;
            }
            assert!(payloads >= 1);
            assert_eq!(skip.starts.load(Ordering::SeqCst), 1);
            assert_eq!(skip.ends.load(Ordering::SeqCst), 0);
            assert_eq!(skip.cancels.load(Ordering::SeqCst), 0);
        }
    }
}

// ---------------------------------------------------------------------------
// Implicit state machine #3: Parse-chain `validated` / `validated_by` state
// (`ParseResult::validated` + `NextParse::validated_by`, spec/ParseValidation.tla)
// ---------------------------------------------------------------------------

mod parse_validation {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use artemis_core::{
        ExecutionRequest, GraphQLError, Instrumentation, InstrumentationPhases, NextParse,
        NextValidate, ParseContext, ParseResult, Schema, SchemaBuilder, ValidateContext,
        ValidateResult, ValidationCacheability, Value, execute, execute_incremental, subscribe,
    };

    fn parse_doc(src: &str) -> Arc<artemis_parser::Document> {
        let out = artemis_parser::parse(src);
        assert!(out.is_ok(), "{:?}", out.errors);
        Arc::new(out.document)
    }

    fn test_schema() -> Schema {
        SchemaBuilder::new()
            .add_sdl(
                r"
                type Query {
                    a: String!
                    b: String!
                    o: O
                }
                type O {
                    x: String!
                    kid: O
                }
                ",
            )
            .sync_resolver("Query", "a", |_| Ok(Value::from("ok-a")))
            .sync_resolver("Query", "b", |_| Ok(Value::from("ok-b")))
            .sync_resolver("Query", "o", |_| Ok(Value::Null))
            .build()
            .expect("valid schema")
    }

    /// Trace (`ParseValidationAsIs.tla`, `UnvalidatedRunsBuiltInValidation`):
    /// Hook 0 delegates to hook 1 which returns `ParseResult::validated(doc_a)`
    /// (latching `validated_by = Some(1)`), and hook 0 then downgrades or
    /// replaces it with `ParseResult::parsed(invalid_doc)` (`validated: false`).
    /// Built-in validation must still run and reject `invalid_doc`.
    #[tokio::test]
    async fn outer_downgrade_to_parsed_runs_builtin_validation() {
        struct InnerValidated(Arc<artemis_parser::Document>);
        impl Instrumentation for InnerValidated {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE
            }
            fn wrap_parse<'a>(
                &'a self,
                _ctx: ParseContext<'a>,
                _next: NextParse<'a>,
            ) -> ParseResult {
                ParseResult::validated(Arc::clone(&self.0))
            }
        }

        struct OuterDowngrade {
            replacement: Option<Arc<artemis_parser::Document>>,
        }
        impl Instrumentation for OuterDowngrade {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE
            }
            fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
                let mut res = next.run(ctx);
                if let Some(doc) = &self.replacement {
                    ParseResult::parsed(Arc::clone(doc))
                } else {
                    res.validated = false;
                    res
                }
            }
        }

        let schema = test_schema();
        let valid_doc = parse_doc("{ a }");
        let invalid_doc = parse_doc("{ doesNotExist }");

        // Case 1: outer replaces inner's validated doc with an unvalidated invalid doc.
        let req = ExecutionRequest::new("{ a }")
            .instrumentation(Arc::new(OuterDowngrade {
                replacement: Some(Arc::clone(&invalid_doc)),
            }))
            .instrumentation(Arc::new(InnerValidated(Arc::clone(&valid_doc))));
        let resp = execute(&schema, req).await;
        assert!(
            !resp.errors.is_empty() && resp.data.is_none(),
            "downgraded replacement doc must fail built-in validation, got {resp:?}"
        );

        // Case 2: outer mutates `res.validated = false` on the same Arc returned by inner.
        let req_same = ExecutionRequest::new("{ doesNotExist }")
            .instrumentation(Arc::new(OuterDowngrade { replacement: None }))
            .instrumentation(Arc::new(InnerValidated(Arc::clone(&invalid_doc))));
        let resp_same = execute(&schema, req_same).await;
        assert!(
            !resp_same.errors.is_empty() && resp_same.data.is_none(),
            "same-doc downgrade (`res.validated = false`) must run built-in validation, got {resp_same:?}"
        );

        // Also check `execute_incremental` and `subscribe` entry points.
        let req_inc = ExecutionRequest::new("{ a }")
            .instrumentation(Arc::new(OuterDowngrade {
                replacement: Some(Arc::clone(&invalid_doc)),
            }))
            .instrumentation(Arc::new(InnerValidated(Arc::clone(&valid_doc))));
        let inc_res = execute_incremental(&schema, req_inc).await;
        assert!(
            inc_res.is_err(),
            "execute_incremental must reject downgraded invalid doc"
        );

        let req_sub = ExecutionRequest::new("{ a }")
            .instrumentation(Arc::new(OuterDowngrade {
                replacement: Some(Arc::clone(&invalid_doc)),
            }))
            .instrumentation(Arc::new(InnerValidated(Arc::clone(&valid_doc))));
        let sub_res = subscribe(&schema, req_sub).await;
        assert!(
            sub_res.is_err(),
            "subscribe must reject downgraded invalid doc"
        );
    }

    /// Trace (`ParseValidationAsIs.tla`, `UnvalidatedRunsCycleGuard`):
    /// Under `request.validate(false)`, an outer hook downgrades inner's
    /// `ParseResult::validated(valid_doc)` to `ParseResult::parsed(cyclic_doc)`.
    /// `fragment_cycles::cycle_through_field` must NOT be skipped.
    #[tokio::test]
    async fn outer_downgrade_to_parsed_runs_fragment_cycle_guard_when_unvalidated() {
        struct InnerValidated(Arc<artemis_parser::Document>);
        impl Instrumentation for InnerValidated {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE
            }
            fn wrap_parse<'a>(
                &'a self,
                _ctx: ParseContext<'a>,
                _next: NextParse<'a>,
            ) -> ParseResult {
                ParseResult::validated(Arc::clone(&self.0))
            }
        }

        struct OuterDowngrade(Arc<artemis_parser::Document>);
        impl Instrumentation for OuterDowngrade {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE
            }
            fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
                let _ = next.run(ctx);
                ParseResult::parsed(Arc::clone(&self.0))
            }
        }

        let schema = test_schema();
        let valid_doc = parse_doc("{ a }");
        let cyclic_doc = parse_doc("query { o { ...F } } fragment F on O { x kid { ...F } }");

        let req = ExecutionRequest::new("{ a }")
            .validate(false)
            .instrumentation(Arc::new(OuterDowngrade(cyclic_doc)))
            .instrumentation(Arc::new(InnerValidated(valid_doc)));
        let resp = execute(&schema, req).await;
        assert!(
            !resp.errors.is_empty() && resp.data.is_none(),
            "downgraded cyclic fragment under validate(false) must be rejected by cycle guard, got {resp:?}"
        );
    }

    /// Trace (`ParseValidationAsIs.tla`, `AttributedValidatorExact` /
    /// `ValidationHookDispatchExact`):
    /// Hook 0 delegates to hook 1 (`PerRequest` validate), which returns
    /// `ParseResult::validated(doc_a)`. Hook 0 then swaps it for
    /// `ParseResult::validated(doc_b)`. Attribution must update to hook 0 so
    /// hook 0 skips its own `wrap_validate` and hook 1's `PerRequest`
    /// `wrap_validate` runs on `doc_b`.
    #[tokio::test]
    async fn outer_swap_validated_doc_reattributes_validator_and_runs_inner_per_request_validate() {
        struct OuterSwap {
            doc_b: Arc<artemis_parser::Document>,
            validate_calls: AtomicUsize,
        }
        impl Instrumentation for OuterSwap {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
            }
            fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
                let _inner = next.run(ctx);
                ParseResult::validated(Arc::clone(&self.doc_b))
            }
            fn wrap_validate<'a>(
                &'a self,
                ctx: ValidateContext<'a>,
                next: NextValidate<'a>,
            ) -> ValidateResult {
                self.validate_calls.fetch_add(1, Ordering::SeqCst);
                next.run(ctx)
            }
        }

        struct InnerPerReq {
            doc_a: Arc<artemis_parser::Document>,
            validate_calls: AtomicUsize,
        }
        impl Instrumentation for InnerPerReq {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
            }
            fn validation_cacheability(&self) -> ValidationCacheability {
                ValidationCacheability::PerRequest
            }
            fn wrap_parse<'a>(
                &'a self,
                _ctx: ParseContext<'a>,
                _next: NextParse<'a>,
            ) -> ParseResult {
                ParseResult::validated(Arc::clone(&self.doc_a))
            }
            fn wrap_validate<'a>(
                &'a self,
                ctx: ValidateContext<'a>,
                next: NextValidate<'a>,
            ) -> ValidateResult {
                self.validate_calls.fetch_add(1, Ordering::SeqCst);
                next.run(ctx)
            }
        }

        let schema = test_schema();
        let outer = Arc::new(OuterSwap {
            doc_b: parse_doc("{ b }"),
            validate_calls: AtomicUsize::new(0),
        });
        let inner = Arc::new(InnerPerReq {
            doc_a: parse_doc("{ a }"),
            validate_calls: AtomicUsize::new(0),
        });

        let req = ExecutionRequest::new("{ a }")
            .instrumentation(outer.clone())
            .instrumentation(inner.clone());
        let resp = execute(&schema, req).await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            outer.validate_calls.load(Ordering::SeqCst),
            0,
            "outer supplied doc_b and must be skipped on its own hit"
        );
        assert_eq!(
            inner.validate_calls.load(Ordering::SeqCst),
            1,
            "inner is PerRequest and did NOT supply doc_b, so its wrap_validate must run"
        );
    }

    /// Trace (`ParseValidationAsIs.tla`, `AttributedValidatorExact`):
    /// Three-layer chain: hook 2 returns `validated(doc_a)`, hook 1 downgrades
    /// to `parsed(doc_a)`, hook 0 upgrades back to `validated(doc_a)`.
    /// Attribution must be hook 0, not hook 2.
    #[tokio::test]
    async fn three_layer_downgrade_then_upgrade_attributes_outer_validator() {
        struct OuterUpgrade {
            validate_calls: AtomicUsize,
        }
        impl Instrumentation for OuterUpgrade {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
            }
            fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
                let mut res = next.run(ctx);
                res.validated = true;
                res
            }
            fn wrap_validate<'a>(
                &'a self,
                ctx: ValidateContext<'a>,
                next: NextValidate<'a>,
            ) -> ValidateResult {
                self.validate_calls.fetch_add(1, Ordering::SeqCst);
                next.run(ctx)
            }
        }

        struct MiddleDowngrade;
        impl Instrumentation for MiddleDowngrade {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE
            }
            fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
                let mut res = next.run(ctx);
                res.validated = false;
                res
            }
        }

        struct InnerPerReq {
            doc_a: Arc<artemis_parser::Document>,
            validate_calls: AtomicUsize,
        }
        impl Instrumentation for InnerPerReq {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
            }
            fn validation_cacheability(&self) -> ValidationCacheability {
                ValidationCacheability::PerRequest
            }
            fn wrap_parse<'a>(
                &'a self,
                _ctx: ParseContext<'a>,
                _next: NextParse<'a>,
            ) -> ParseResult {
                ParseResult::validated(Arc::clone(&self.doc_a))
            }
            fn wrap_validate<'a>(
                &'a self,
                ctx: ValidateContext<'a>,
                next: NextValidate<'a>,
            ) -> ValidateResult {
                self.validate_calls.fetch_add(1, Ordering::SeqCst);
                next.run(ctx)
            }
        }

        let schema = test_schema();
        let outer = Arc::new(OuterUpgrade {
            validate_calls: AtomicUsize::new(0),
        });
        let inner = Arc::new(InnerPerReq {
            doc_a: parse_doc("{ a }"),
            validate_calls: AtomicUsize::new(0),
        });

        let req = ExecutionRequest::new("{ a }")
            .instrumentation(outer.clone())
            .instrumentation(Arc::new(MiddleDowngrade))
            .instrumentation(inner.clone());
        let resp = execute(&schema, req).await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            outer.validate_calls.load(Ordering::SeqCst),
            0,
            "outer re-validated after middle downgrade; must skip its own wrap_validate"
        );
        assert_eq!(
            inner.validate_calls.load(Ordering::SeqCst),
            1,
            "inner's earlier attribution was cleared by middle downgrade; its PerRequest validate must run"
        );
    }

    struct OuterRecover {
        doc: Arc<artemis_parser::Document>,
        mark_validated: bool,
        validate_calls: AtomicUsize,
    }
    impl Instrumentation for OuterRecover {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            let res = next.run(ctx);
            assert!(res.result.is_err());
            if self.mark_validated {
                ParseResult::validated(Arc::clone(&self.doc))
            } else {
                ParseResult::parsed(Arc::clone(&self.doc))
            }
        }
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.validate_calls.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    struct InnerPerReq {
        doc: Arc<artemis_parser::Document>,
        validate_calls: AtomicUsize,
    }
    impl Instrumentation for InnerPerReq {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
        }
        fn validation_cacheability(&self) -> ValidationCacheability {
            ValidationCacheability::PerRequest
        }
        fn wrap_parse<'a>(&'a self, _ctx: ParseContext<'a>, _next: NextParse<'a>) -> ParseResult {
            ParseResult::validated(Arc::clone(&self.doc))
        }
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.validate_calls.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    /// Trace (`ParseValidationAsIs.tla`, `ErrorNeverLatchesValidated`):
    /// Inner returns `ParseResult { result: Err(...), validated: true }` (public
    /// fields allow constructing this), and outer recovers by returning
    /// `ParseResult::parsed(invalid_doc)` (or `ParseResult::validated(valid_doc)`).
    /// The `Err` must NEVER latch `validated_by`.
    #[tokio::test]
    async fn error_with_validated_true_does_not_latch_validation_for_outer_fallback() {
        struct InnerErrValidated {
            validate_calls: AtomicUsize,
        }
        impl Instrumentation for InnerErrValidated {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
            }
            fn validation_cacheability(&self) -> ValidationCacheability {
                ValidationCacheability::PerRequest
            }
            fn wrap_parse<'a>(
                &'a self,
                _ctx: ParseContext<'a>,
                _next: NextParse<'a>,
            ) -> ParseResult {
                ParseResult {
                    result: Err(vec![GraphQLError::new("boom")]),
                    validated: true,
                }
            }
            fn wrap_validate<'a>(
                &'a self,
                ctx: ValidateContext<'a>,
                next: NextValidate<'a>,
            ) -> ValidateResult {
                self.validate_calls.fetch_add(1, Ordering::SeqCst);
                next.run(ctx)
            }
        }

        let schema = test_schema();

        // Case 1: outer recovers with unvalidated invalid doc -> built-in validation must reject it.
        let inner1 = Arc::new(InnerErrValidated {
            validate_calls: AtomicUsize::new(0),
        });
        let outer1 = Arc::new(OuterRecover {
            doc: parse_doc("{ doesNotExist }"),
            mark_validated: false,
            validate_calls: AtomicUsize::new(0),
        });
        let resp1 = execute(
            &schema,
            ExecutionRequest::new("{ a }")
                .instrumentation(outer1.clone())
                .instrumentation(inner1.clone()),
        )
        .await;
        assert!(
            !resp1.errors.is_empty() && resp1.data.is_none(),
            "fallback parsed doc after Err(validated: true) must fail built-in validation, got {resp1:?}"
        );

        // Case 2: outer recovers with validated valid doc -> attribution must be outer (0), not inner (1).
        let inner2 = Arc::new(InnerErrValidated {
            validate_calls: AtomicUsize::new(0),
        });
        let outer2 = Arc::new(OuterRecover {
            doc: parse_doc("{ a }"),
            mark_validated: true,
            validate_calls: AtomicUsize::new(0),
        });
        let resp2 = execute(
            &schema,
            ExecutionRequest::new("{ a }")
                .instrumentation(outer2.clone())
                .instrumentation(inner2.clone()),
        )
        .await;
        assert!(resp2.errors.is_empty(), "{:?}", resp2.errors);
        assert_eq!(
            outer2.validate_calls.load(Ordering::SeqCst),
            0,
            "outer supplied the validated fallback doc and must skip its own wrap_validate"
        );
        assert_eq!(
            inner2.validate_calls.load(Ordering::SeqCst),
            1,
            "inner returned Err and must NOT be treated as validated_by; its PerRequest validate must run"
        );
    }

    /// Pass-through invariant (`PersistedApq.tla`): an outer pass-through parse
    /// hook returning inner's `ParseResult::validated(doc)` unchanged MUST
    /// preserve `validated_by = Some(inner_idx)` so any `DocumentOnly` validator
    /// between outer and inner still runs.
    #[tokio::test]
    async fn pass_through_preserves_inner_validator_attribution() {
        struct PassThroughParse;
        impl Instrumentation for PassThroughParse {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE
            }
            fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
                next.run(ctx)
            }
        }

        struct MiddleDocOnlyValidator {
            calls: AtomicUsize,
        }
        impl Instrumentation for MiddleDocOnlyValidator {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::VALIDATE
            }
            fn validation_cacheability(&self) -> ValidationCacheability {
                ValidationCacheability::DocumentOnly
            }
            fn wrap_validate<'a>(
                &'a self,
                ctx: ValidateContext<'a>,
                next: NextValidate<'a>,
            ) -> ValidateResult {
                self.calls.fetch_add(1, Ordering::SeqCst);
                next.run(ctx)
            }
        }

        struct InnerValidated(Arc<artemis_parser::Document>);
        impl Instrumentation for InnerValidated {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE
            }
            fn wrap_parse<'a>(
                &'a self,
                _ctx: ParseContext<'a>,
                _next: NextParse<'a>,
            ) -> ParseResult {
                ParseResult::validated(Arc::clone(&self.0))
            }
        }

        let schema = test_schema();
        let middle = Arc::new(MiddleDocOnlyValidator {
            calls: AtomicUsize::new(0),
        });
        let req = ExecutionRequest::new("{ a }")
            .instrumentation(Arc::new(PassThroughParse))
            .instrumentation(middle.clone())
            .instrumentation(Arc::new(InnerValidated(parse_doc("{ a }"))));
        let resp = execute(&schema, req).await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            middle.calls.load(Ordering::SeqCst),
            1,
            "DocumentOnly validator outer to InnerValidated (index 1 < 2) must still run on pass-through"
        );
    }

    /// Three-layer chain: hook 2 returns `validated(doc_a)`, hook 1 converts
    /// it into `ParseResult::errors(...)`, and hook 0 recovers with either
    /// `ParseResult::parsed(invalid_doc)` or `ParseResult::validated(doc_a)`.
    /// Hook 1's `Err` must clear hook 2's attribution even when hook 0 recovers
    /// with the exact same `Arc<Document>`.
    #[tokio::test]
    async fn three_layer_error_then_recover_clears_inner_attribution() {
        struct MiddleErr;
        impl Instrumentation for MiddleErr {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE
            }
            fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
                let _ = next.run(ctx);
                ParseResult::errors(vec![GraphQLError::new("middle failed")])
            }
        }

        let schema = test_schema();
        let doc_a = parse_doc("{ a }");

        // Case 1: outer recovers with unvalidated invalid doc -> built-in validation must reject it.
        let inner1 = Arc::new(InnerPerReq {
            doc: Arc::clone(&doc_a),
            validate_calls: AtomicUsize::new(0),
        });
        let outer1 = Arc::new(OuterRecover {
            doc: parse_doc("{ doesNotExist }"),
            mark_validated: false,
            validate_calls: AtomicUsize::new(0),
        });
        let resp1 = execute(
            &schema,
            ExecutionRequest::new("{ a }")
                .instrumentation(outer1.clone())
                .instrumentation(Arc::new(MiddleErr))
                .instrumentation(inner1.clone()),
        )
        .await;
        assert!(
            !resp1.errors.is_empty() && resp1.data.is_none(),
            "recovery to parsed invalid doc after middle Err must fail validation, got {resp1:?}"
        );

        // Case 2: outer recovers with validated `Arc::clone(&doc_a)` -> must attribute to outer (0), not inner (2).
        let inner2 = Arc::new(InnerPerReq {
            doc: Arc::clone(&doc_a),
            validate_calls: AtomicUsize::new(0),
        });
        let outer2 = Arc::new(OuterRecover {
            doc: Arc::clone(&doc_a),
            mark_validated: true,
            validate_calls: AtomicUsize::new(0),
        });
        let resp2 = execute(
            &schema,
            ExecutionRequest::new("{ a }")
                .instrumentation(outer2.clone())
                .instrumentation(Arc::new(MiddleErr))
                .instrumentation(inner2.clone()),
        )
        .await;
        assert!(resp2.errors.is_empty(), "{:?}", resp2.errors);
        assert_eq!(outer2.validate_calls.load(Ordering::SeqCst), 0);
        assert_eq!(inner2.validate_calls.load(Ordering::SeqCst), 1);
    }

    /// Even if an inner hook returned a unique `Arc<Document>` (`strong_count == 1`)
    /// and an outer hook mutates it via `Arc::make_mut` while keeping
    /// `validated: true`, `ParseValidationState`'s `Weak` anchor forces a new
    /// `Arc` allocation and re-attributes `validated_by` to the outer hook.
    #[tokio::test]
    async fn outer_arc_make_mut_on_unique_validated_doc_reattributes_to_outer() {
        struct OuterMutate {
            validate_calls: AtomicUsize,
        }
        impl Instrumentation for OuterMutate {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
            }
            fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
                let mut res = next.run(ctx);
                if let Ok(doc_arc) = &mut res.result {
                    let doc = Arc::make_mut(doc_arc);
                    *doc = artemis_parser::parse("{ b }").document;
                }
                res
            }
            fn wrap_validate<'a>(
                &'a self,
                ctx: ValidateContext<'a>,
                next: NextValidate<'a>,
            ) -> ValidateResult {
                self.validate_calls.fetch_add(1, Ordering::SeqCst);
                next.run(ctx)
            }
        }

        struct InnerUniquePerReq {
            validate_calls: AtomicUsize,
        }
        impl Instrumentation for InnerUniquePerReq {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
            }
            fn validation_cacheability(&self) -> ValidationCacheability {
                ValidationCacheability::PerRequest
            }
            fn wrap_parse<'a>(
                &'a self,
                _ctx: ParseContext<'a>,
                _next: NextParse<'a>,
            ) -> ParseResult {
                ParseResult::validated(Arc::new(artemis_parser::parse("{ a }").document))
            }
            fn wrap_validate<'a>(
                &'a self,
                ctx: ValidateContext<'a>,
                next: NextValidate<'a>,
            ) -> ValidateResult {
                self.validate_calls.fetch_add(1, Ordering::SeqCst);
                next.run(ctx)
            }
        }

        let schema = test_schema();
        let outer = Arc::new(OuterMutate {
            validate_calls: AtomicUsize::new(0),
        });
        let inner = Arc::new(InnerUniquePerReq {
            validate_calls: AtomicUsize::new(0),
        });
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ a }")
                .instrumentation(outer.clone())
                .instrumentation(inner.clone()),
        )
        .await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(outer.validate_calls.load(Ordering::SeqCst), 0);
        assert_eq!(inner.validate_calls.load(Ordering::SeqCst), 1);
    }
}

/// Regression tests for `ResolverRegistry` dual-map sync (`fields` vs
/// `list_streams`) and per-request resolver override precedence under
/// `@stream` (`spec/asis/ResolverRegistryAsIs.tla`,
/// `spec/ResolverRegistry.tla`).
mod resolver_registry {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use artemis_core::incremental::{IncrementalResult, item_stream};
    use artemis_core::{
        ExecutionRequest, ExecutionResponse, FieldError, FieldWrapContext, FieldWrapper,
        Instrumentation, InstrumentationPhases, NextField, ResolveFuture, ResolverRegistry,
        SchemaBuilder, Value, execute, execute_incremental, subscription,
    };

    async fn collect_incremental(
        schema: &artemis_core::Schema,
        request: ExecutionRequest,
    ) -> Vec<ExecutionResponse> {
        match execute_incremental(schema, request).await {
            Err(resp) => vec![resp],
            Ok(mut stream) => {
                let mut payloads = Vec::new();
                while let Some(p) = stream.next().await {
                    payloads.push(p);
                }
                payloads
            }
        }
    }

    fn collect_streamed_strings(payloads: &[ExecutionResponse], field: &str) -> Vec<String> {
        let mut out = Vec::new();
        for p in payloads {
            assert!(p.errors.is_empty(), "payload errors: {:?}", p.errors);
            if let Some(Value::Object(obj)) = &p.data
                && let Some(Value::List(items)) = obj.get(field)
            {
                for item in items {
                    out.push(item.as_str().expect("string item").to_owned());
                }
            }
            if let Some(parts) = &p.incremental {
                for inc in &parts.incremental {
                    if let IncrementalResult::Stream { items, errors, .. } = inc {
                        assert!(errors.is_empty(), "stream errors: {errors:?}");
                        for item in items {
                            out.push(item.as_str().expect("string item").to_owned());
                        }
                    }
                }
                for comp in &parts.completed {
                    assert!(
                        comp.errors.is_empty(),
                        "completed errors: {:?}",
                        comp.errors
                    );
                }
            }
        }
        out
    }

    /// Bug 1 (`MapsInSync` + `SameRegistryOverrideEffective`): registering a
    /// `ListStreamResolver` on `(T, f)` and then overwriting it with
    /// `register_field` on the same `ResolverRegistry` used to leave the stale
    /// `ListStreamResolver` in `list_streams`, so plain `{ items }` ran the
    /// new field resolver while `{ items @stream(initialCount: 1) }` ran the
    /// stale stream resolver.
    #[tokio::test]
    async fn same_registry_field_override_clears_stale_list_stream() {
        let stream_calls = Arc::new(AtomicUsize::new(0));
        let field_calls = Arc::new(AtomicUsize::new(0));

        let sc = Arc::clone(&stream_calls);
        let fc = Arc::clone(&field_calls);
        let mut reg = ResolverRegistry::new();
        reg.register_sync_list_stream("Query", "items", move |_| {
            sc.fetch_add(1, Ordering::SeqCst);
            Ok(item_stream(subscription::iter(vec![
                Ok(Value::from("stale_stream_1")),
                Ok(Value::from("stale_stream_2")),
            ])))
        })
        .register_sync_resolver("Query", "items", move |_| {
            fc.fetch_add(1, Ordering::SeqCst);
            Ok(Value::List(vec![
                Value::from("new_field_1"),
                Value::from("new_field_2"),
            ]))
        });

        assert!(
            reg.list_stream_resolver("Query", "items").is_none(),
            "overwriting a list_stream with register_field must clear get_list_stream"
        );
        assert_eq!(
            reg.list_stream_fields().count(),
            0,
            "overwriting a list_stream with register_field must remove it from list_stream_fields"
        );

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { items: [String!]! }")
            .incremental_delivery(true)
            .resolvers(reg)
            .build()
            .unwrap();

        let plain = execute(&schema, ExecutionRequest::new("{ items }")).await;
        assert!(plain.errors.is_empty(), "{:?}", plain.errors);
        assert_eq!(
            plain.data,
            Some(Value::object([(
                "items",
                Value::List(vec![Value::from("new_field_1"), Value::from("new_field_2")])
            )]))
        );

        let payloads = collect_incremental(
            &schema,
            ExecutionRequest::new("{ items @stream(initialCount: 1) }"),
        )
        .await;
        assert_eq!(
            collect_streamed_strings(&payloads, "items"),
            vec!["new_field_1".to_owned(), "new_field_2".to_owned()],
            "@stream must execute the overriding field resolver, not the stale list stream"
        );
        assert_eq!(stream_calls.load(Ordering::SeqCst), 0);
        assert_eq!(field_calls.load(Ordering::SeqCst), 2);
    }

    /// Bug 2 (`RequestOverridePrecedence`): when a schema registers a
    /// `ListStreamResolver` for `(T, f)` and a per-request `with_resolvers`
    /// overrides `(T, f)` with a plain `FieldResolver`, `@stream` used to fall
    /// through `req.list_stream_resolver().or_else(|| schema.list_stream_resolver())` to
    /// the schema's stream resolver, silently ignoring the per-request
    /// override (and skipping `FieldWrapper` hooks).
    #[tokio::test]
    async fn per_request_field_override_takes_precedence_under_stream() {
        struct CountingWrapper(Arc<AtomicUsize>);
        impl FieldWrapper for CountingWrapper {
            fn wrap_field<'a>(
                &'a self,
                ctx: FieldWrapContext<'a>,
                next: NextField<'a>,
            ) -> ResolveFuture<'a> {
                self.0.fetch_add(1, Ordering::SeqCst);
                next.resolve(ctx)
            }
        }
        struct CountingInst(CountingWrapper);
        impl Instrumentation for CountingInst {
            fn phases(&self) -> InstrumentationPhases {
                InstrumentationPhases::FIELD
            }
            fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
                Some(&self.0)
            }
        }

        let schema_stream_calls = Arc::new(AtomicUsize::new(0));
        let req_field_calls = Arc::new(AtomicUsize::new(0));
        let wrap_calls = Arc::new(AtomicUsize::new(0));

        let sc = Arc::clone(&schema_stream_calls);
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { items: [String!]! other: String }")
            .incremental_delivery(true)
            .sync_list_stream("Query", "items", move |_| {
                sc.fetch_add(1, Ordering::SeqCst);
                Ok(item_stream(subscription::iter(vec![
                    Ok(Value::from("schema_stream_1")),
                    Ok(Value::from("schema_stream_2")),
                ])))
            })
            .build()
            .unwrap();

        let rc = Arc::clone(&req_field_calls);
        let mut req_reg = ResolverRegistry::new();
        req_reg.register_sync_resolver("Query", "items", move |_| {
            rc.fetch_add(1, Ordering::SeqCst);
            Ok(Value::List(vec![
                Value::from("req_field_1"),
                Value::from("req_field_2"),
            ]))
        });

        let inst = Arc::new(CountingInst(CountingWrapper(Arc::clone(&wrap_calls))));
        let payloads = collect_incremental(
            &schema,
            ExecutionRequest::new("{ items @stream(initialCount: 1) }")
                .resolvers(Arc::new(req_reg))
                .instrumentation(inst),
        )
        .await;

        assert_eq!(
            collect_streamed_strings(&payloads, "items"),
            vec!["req_field_1".to_owned(), "req_field_2".to_owned()],
            "per-request field resolver must take precedence over schema list stream under @stream"
        );
        assert_eq!(schema_stream_calls.load(Ordering::SeqCst), 0);
        assert_eq!(req_field_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            wrap_calls.load(Ordering::SeqCst),
            1,
            "field wrapper must run when the winning entry is a FieldResolver"
        );

        // Overriding an unrelated field leaves the schema's list stream active.
        let mut unrelated_reg = ResolverRegistry::new();
        unrelated_reg.register_sync_resolver("Query", "other", |_| Ok(Value::from("override")));
        let payloads2 = collect_incremental(
            &schema,
            ExecutionRequest::new("{ items @stream(initialCount: 1) }")
                .resolvers(Arc::new(unrelated_reg)),
        )
        .await;
        assert_eq!(
            collect_streamed_strings(&payloads2, "items"),
            vec!["schema_stream_1".to_owned(), "schema_stream_2".to_owned()],
        );
        assert_eq!(schema_stream_calls.load(Ordering::SeqCst), 1);

        // Per-request ListStream override wins over schema ListStream.
        let mut stream_override_reg = ResolverRegistry::new();
        stream_override_reg.register_sync_list_stream(
            "Query",
            "items",
            |_| -> Result<_, FieldError> {
                Ok(item_stream(subscription::iter(vec![
                    Ok(Value::from("req_stream_1")),
                    Ok(Value::from("req_stream_2")),
                ])))
            },
        );
        let payloads3 = collect_incremental(
            &schema,
            ExecutionRequest::new("{ items @stream(initialCount: 1) }")
                .resolvers(Arc::new(stream_override_reg)),
        )
        .await;
        assert_eq!(
            collect_streamed_strings(&payloads3, "items"),
            vec!["req_stream_1".to_owned(), "req_stream_2".to_owned()],
        );
        assert_eq!(schema_stream_calls.load(Ordering::SeqCst), 1);
    }
}

// ---------------------------------------------------------------------------
// CacheControl lifecycle & Cache-Control header merge state machine
// ---------------------------------------------------------------------------

mod cache_control_states {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use artemis_core::{
        CACHE_CONTROL_DIRECTIVE_SDL, CacheControlInstrumentation, CacheControlOptions,
        ExecutionRequest, Instrumentation, SchemaBuilder, Value, execute, execute_incremental,
    };
    use tokio::sync::Notify;

    #[tokio::test]
    async fn incremental_defer_suppresses_cache_control_header_and_extensions() {
        let schema = SchemaBuilder::new()
            .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
            .add_sdl(
                r"
                type Query {
                    pubField: String! @cacheControl(maxAge: 60)
                    secretField: String! @cacheControl(maxAge: 0, scope: PRIVATE)
                }
                ",
            )
            .incremental_delivery(true)
            .sync_resolver("Query", "pubField", |_| Ok(Value::from("public-val")))
            .sync_resolver("Query", "secretField", |_| Ok(Value::from("secret-val")))
            .build()
            .expect("valid schema");

        let cc = Arc::new(CacheControlInstrumentation::with_options(
            CacheControlOptions::new().include_extension(true),
        ));
        let req =
            ExecutionRequest::new("{ pubField ... @defer { secretField } }").instrumentation(cc);
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("incremental stream");

        let mut payloads = Vec::new();
        while let Some(p) = stream.next().await {
            payloads.push(p);
        }
        assert_eq!(payloads.len(), 2, "expected initial + deferred payload");
        assert!(payloads[0].incremental.is_some());
        assert_eq!(
            payloads[0].headers.get("cache-control"),
            None,
            "initial incremental payload must not emit Cache-Control from initial fields alone"
        );
        assert!(
            !payloads[0].extensions.contains_key("cacheControl"),
            "initial incremental payload must not attach extensions.cacheControl"
        );
        assert_eq!(payloads[1].headers.get("cache-control"), None);
        assert!(
            !payloads[1].extensions.contains_key("cacheControl"),
            "follow-up deferred payload must not attach extensions.cacheControl"
        );
    }

    #[tokio::test]
    async fn concurrent_incremental_units_do_not_emit_or_corrupt_cache_control() {
        let arrived = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(Notify::new());
        let a1 = Arc::clone(&arrived);
        let g1 = Arc::clone(&gate);
        let a2 = Arc::clone(&arrived);
        let g2 = Arc::clone(&gate);

        let schema = SchemaBuilder::new()
            .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
            .add_sdl(
                r"
                type Query {
                    fast: String! @cacheControl(maxAge: 60)
                    d1: String! @cacheControl(maxAge: 60)
                    d2: String! @cacheControl(maxAge: 10, scope: PRIVATE)
                }
                ",
            )
            .incremental_delivery(true)
            .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
            .async_resolver("Query", "d1", move |_| {
                let a = Arc::clone(&a1);
                let g = Arc::clone(&g1);
                async move {
                    if a.fetch_add(1, Ordering::SeqCst) == 0 {
                        g.notified().await;
                    } else {
                        g.notify_waiters();
                    }
                    Ok(Value::from("v1"))
                }
            })
            .async_resolver("Query", "d2", move |_| {
                let a = Arc::clone(&a2);
                let g = Arc::clone(&g2);
                async move {
                    if a.fetch_add(1, Ordering::SeqCst) == 0 {
                        g.notified().await;
                    } else {
                        g.notify_waiters();
                    }
                    Ok(Value::from("v2"))
                }
            })
            .build()
            .expect("valid schema");

        let cc = Arc::new(CacheControlInstrumentation::with_options(
            CacheControlOptions::new().include_extension(true),
        ));
        let req = ExecutionRequest::new("{ fast ... @defer { d1 } ... @defer { d2 } }")
            .instrumentation(cc);
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("incremental stream");

        let mut payloads = Vec::new();
        while let Some(p) = stream.next().await {
            payloads.push(p);
        }
        assert!(payloads.len() >= 2);
        for (idx, p) in payloads.iter().enumerate() {
            assert_eq!(
                p.headers.get("cache-control"),
                None,
                "payload {idx} must not emit Cache-Control"
            );
            assert!(
                !p.extensions.contains_key("cacheControl"),
                "payload {idx} must not attach extensions.cacheControl"
            );
        }
    }

    #[tokio::test]
    async fn multi_entry_cache_control_header_preserves_custom_and_restricts_all_entries() {
        let schema = SchemaBuilder::new()
            .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
            .add_sdl(
                r"
                type Query {
                    first: String! @cacheControl(maxAge: 60)
                    appendNoStore: String! @cacheControl(maxAge: 60)
                    appendZeroPrivate: String! @cacheControl(maxAge: 60)
                    appendTenPrivate: String! @cacheControl(maxAge: 60)
                }
                ",
            )
            .sync_resolver("Query", "first", |ctx| {
                ctx.set_response_header("cache-control", "max-age=60, public");
                Ok(Value::from("a"))
            })
            .sync_resolver("Query", "appendNoStore", |ctx| {
                ctx.append_response_header("cache-control", "no-store");
                Ok(Value::from("b"))
            })
            .sync_resolver("Query", "appendZeroPrivate", |ctx| {
                ctx.append_response_header("cache-control", "max-age=0, private");
                Ok(Value::from("c"))
            })
            .sync_resolver("Query", "appendTenPrivate", |ctx| {
                ctx.append_response_header("cache-control", "max-age=10, private");
                Ok(Value::from("d"))
            })
            .build()
            .expect("valid schema");

        let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::new());

        // 1. Appended `no-store` must NOT be wiped by merging entry 0 (`max-age=60, public`).
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ first appendNoStore }").instrumentation(Arc::clone(&cc)),
        )
        .await;
        assert!(resp.is_ok());
        let values: Vec<&str> = resp.headers.get_all("cache-control").collect();
        assert_eq!(
            values,
            vec!["max-age=60, public", "no-store"],
            "appended custom Cache-Control (`no-store`) must remain untouched"
        );

        // 2. Appended `max-age=0, private` must restrict overall policy to 0 (omitted when allow_zero_max_age is false).
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ first appendZeroPrivate }").instrumentation(Arc::clone(&cc)),
        )
        .await;
        assert!(resp.is_ok());
        assert_eq!(
            resp.headers.get("cache-control"),
            None,
            "appended max-age=0, private must override entry 0 max-age=60, public"
        );

        // 3. Appended `max-age=10, private` must restrict entry 0 `max-age=60, public` to `max-age=10, private`.
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ first appendTenPrivate }").instrumentation(Arc::clone(&cc)),
        )
        .await;
        assert!(resp.is_ok());
        assert_eq!(
            resp.headers.get_all("cache-control").collect::<Vec<_>>(),
            vec!["max-age=10, private"],
            "all plugin-form entries must merge to strictest policy"
        );
    }
}

// ---------------------------------------------------------------------------
// ResponseHeaders / ResponseHeaderSink / ResponseHeadersHandle state machine
// ---------------------------------------------------------------------------

mod response_headers_states {
    use std::sync::Arc;

    use artemis_core::{
        CACHE_CONTROL_DIRECTIVE_SDL, CacheControlInstrumentation, ExecutionRequest,
        Instrumentation, ResponseHeaders, SchemaBuilder, Value, execute_incremental,
    };

    #[test]
    fn invalid_set_header_does_not_erase_prior_valid_header() {
        let mut headers = ResponseHeaders::new();
        headers.insert("cache-control", "no-store");

        // Invalid value (CRLF injection) must NOT erase `no-store`.
        headers.insert("cache-control", "max-age=60\r\nX-Injected: 1");
        assert_eq!(headers.get("cache-control"), Some("no-store"));
        assert_eq!(headers.len(), 1);

        // Invalid value (NUL, DEL, non-ASCII) must also be rejected without erasing.
        headers.insert("cache-control", "bad\0val");
        headers.insert("cache-control", "bad\x7fval");
        headers.insert("cache-control", "café");
        assert_eq!(headers.get("cache-control"), Some("no-store"));
        assert_eq!(headers.len(), 1);

        // Invalid append must not be stored.
        headers.append("cache-control", "bad\nval");
        headers.append("bad name", "ok");
        headers.insert("", "ok");
        assert_eq!(
            headers.get_all("cache-control").collect::<Vec<_>>(),
            vec!["no-store"]
        );
        assert_eq!(headers.len(), 1);
    }

    #[tokio::test]
    async fn incremental_initial_complete_preserves_resolver_headers_and_no_store() {
        let schema = SchemaBuilder::new()
            .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
            .add_sdl(
                r"
                type Obj {
                    secret: String!
                }
                type Query {
                    pubField: String! @cacheControl(maxAge: 60)
                    maybeObj: Obj
                }
                ",
            )
            .incremental_delivery(true)
            .sync_resolver("Query", "pubField", |ctx| {
                ctx.set_response_header("x-custom", "preserved");
                ctx.set_response_header("cache-control", "no-store");
                Ok(Value::from("ok"))
            })
            .sync_resolver("Query", "maybeObj", |_| Ok(Value::Null))
            .build()
            .expect("valid schema");

        let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::new());
        let req = ExecutionRequest::new("{ pubField maybeObj { ... @defer { secret } } }")
            .instrumentation(cc);
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("incremental stream");

        let first = stream.next().await.expect("initial complete payload");
        assert!(
            stream.next().await.is_none(),
            "expected single complete payload"
        );
        assert!(
            first.incremental.is_none(),
            "FinalPayload::InitialComplete has incremental == None"
        );
        assert_eq!(
            first.headers.get("x-custom"),
            Some("preserved"),
            "run_initial_body must drain unit.ctx.response_headers on InitialComplete"
        );
        assert_eq!(
            first.headers.get("cache-control"),
            Some("no-store"),
            "resolver Cache-Control: no-store must reach CacheControlInstrumentation::on_execute_end"
        );
    }
}

// ---------------------------------------------------------------------------
// StreamTimeout / IncrementalStream / setup cancel ordering (ST-1, ST-3)
// ---------------------------------------------------------------------------

mod stream_timeout_states {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use artemis_core::{
        BoxFuture, Cancellation, ExecutionRequest, ExecutionResponse, Instrumentation,
        RequestAction, RequestContext, RequestEndContext, SchemaBuilder, Timer, Value,
        execute_incremental, is_timeout_response, subscribe,
    };

    struct TokioTimer;
    impl Timer for TokioTimer {
        fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
            Box::pin(tokio::time::sleep(duration))
        }
    }

    struct SlowEndHook {
        sleep: Duration,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Instrumentation for SlowEndHook {
        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            self.events.lock().unwrap().push("req_start");
            RequestAction::Continue
        }

        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.events.lock().unwrap().push("req_end");
            std::thread::sleep(self.sleep);
        }

        fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
            self.events.lock().unwrap().push("req_cancel");
        }
    }

    #[tokio::test]
    async fn st1_deadline_expiring_during_on_request_end_preserves_initial_complete_payload() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let schema = SchemaBuilder::new()
            .add_sdl("type Obj { x: String! } type Query { ok: String! empty: Obj }")
            .incremental_delivery(true)
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .sync_resolver("Query", "empty", |_| Ok(Value::Null))
            .build()
            .expect("valid schema");

        let hook: Arc<dyn Instrumentation> = Arc::new(SlowEndHook {
            sleep: Duration::from_millis(55),
            events: Arc::clone(&events),
        });
        let req = ExecutionRequest::new("{ ok empty { ... @defer { x } } }")
            .instrumentation(hook)
            .timeout(Some(Duration::from_millis(25)));
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("stream starts");

        let payload = stream.next().await.expect("final payload");
        assert!(stream.next().await.is_none());
        assert_eq!(
            *events.lock().unwrap(),
            vec!["req_start", "req_end"],
            "on_request_end ran"
        );
        assert!(
            !is_timeout_response(&payload),
            "ST-1: deadline expiring during on_request_end must NOT discard InitialComplete payload: {payload:?}"
        );
        assert_eq!(
            payload
                .data
                .as_ref()
                .and_then(Value::as_object)
                .and_then(|o| o.get("ok")),
            Some(&Value::from("done"))
        );
    }

    #[tokio::test]
    async fn st1_deadline_expiring_during_on_request_end_preserves_last_deferred_payload() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { fast: String! deferred: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "fast", |_| Ok(Value::from("first")))
            .async_resolver("Query", "deferred", |_| async {
                tokio::task::yield_now().await;
                Ok(Value::from("second"))
            })
            .build()
            .expect("valid schema");

        let hook: Arc<dyn Instrumentation> = Arc::new(SlowEndHook {
            sleep: Duration::from_millis(55),
            events: Arc::clone(&events),
        });
        let req = ExecutionRequest::new("{ fast ... @defer { deferred } }")
            .instrumentation(hook)
            .timeout(Some(Duration::from_millis(25)));
        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("stream starts");

        let first = stream.next().await.expect("initial payload");
        assert!(!first.is_last());
        let last = stream.next().await.expect("last deferred payload");
        assert!(stream.next().await.is_none());

        assert_eq!(*events.lock().unwrap(), vec!["req_start", "req_end"]);
        assert!(
            !is_timeout_response(&last),
            "ST-1: deadline expiring during on_request_end must NOT discard LastPayload: {last:?}"
        );
        assert!(last.is_last());
        let parts = last.incremental.as_ref().expect("incremental parts");
        assert_eq!(
            parts.completed.len(),
            1,
            "terminal completed entry must be preserved"
        );
    }

    struct ObserveCancelOnCancelHook {
        hook_saw_cancelled: Arc<AtomicBool>,
    }

    impl Instrumentation for ObserveCancelOnCancelHook {
        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            RequestAction::Continue
        }

        fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
            let cancelled = ctx
                .data()
                .get::<Cancellation>()
                .is_some_and(Cancellation::is_cancelled);
            self.hook_saw_cancelled.store(cancelled, Ordering::SeqCst);
        }
    }

    struct DropCancelObserver {
        cancel: Cancellation,
        saw_cancelled: Arc<AtomicBool>,
    }

    impl Drop for DropCancelObserver {
        fn drop(&mut self) {
            self.saw_cancelled
                .store(self.cancel.is_cancelled(), Ordering::SeqCst);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn st3_execute_incremental_setup_timeout_cancels_before_dropping_resolver_and_hooks() {
        let resolver_saw_cancelled = Arc::new(AtomicBool::new(false));
        let hook_saw_cancelled = Arc::new(AtomicBool::new(false));
        let rsc = Arc::clone(&resolver_saw_cancelled);

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { slow: String! }")
            .incremental_delivery(true)
            .async_resolver("Query", "slow", move |ctx| {
                let cancel = ctx.cancellation().expect("cancellation present").clone();
                let obs = DropCancelObserver {
                    cancel,
                    saw_cancelled: Arc::clone(&rsc),
                };
                async move {
                    let _obs = obs;
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    Ok(Value::from("never"))
                }
            })
            .build()
            .expect("valid schema");

        let hook: Arc<dyn Instrumentation> = Arc::new(ObserveCancelOnCancelHook {
            hook_saw_cancelled: Arc::clone(&hook_saw_cancelled),
        });
        // Non-incremental query runs inside `execute_incremental_timed`'s setup future.
        let req = ExecutionRequest::new("{ slow }")
            .instrumentation(hook)
            .timeout(Some(Duration::from_millis(30)))
            .timer(TokioTimer);
        let Err(resp) = execute_incremental(&schema, req).await else {
            panic!("expected setup timeout");
        };
        assert!(is_timeout_response(&resp));
        assert!(
            resolver_saw_cancelled.load(Ordering::SeqCst),
            "ST-3: resolver Drop must observe cancel.is_cancelled() == true on execute_incremental setup timeout"
        );
        assert!(
            hook_saw_cancelled.load(Ordering::SeqCst),
            "ST-3: on_request_cancelled must observe cancel.is_cancelled() == true on execute_incremental setup timeout"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn st3_subscribe_setup_timeout_cancels_before_dropping_resolver_and_hooks() {
        let resolver_saw_cancelled = Arc::new(AtomicBool::new(false));
        let hook_saw_cancelled = Arc::new(AtomicBool::new(false));
        let rsc = Arc::clone(&resolver_saw_cancelled);

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: Boolean } type Subscription { hang: Int! }")
            .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
            .async_subscription("Subscription", "hang", move |ctx| {
                let cancel = ctx.cancellation().expect("cancellation present").clone();
                let obs = DropCancelObserver {
                    cancel,
                    saw_cancelled: Arc::clone(&rsc),
                };
                async move {
                    let _obs = obs;
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    Ok(artemis_core::subscription::event_stream(
                        artemis_core::subscription::iter(std::iter::empty::<
                            Result<Value, artemis_core::FieldError>,
                        >()),
                    ))
                }
            })
            .build()
            .expect("valid schema");

        let hook: Arc<dyn Instrumentation> = Arc::new(ObserveCancelOnCancelHook {
            hook_saw_cancelled: Arc::clone(&hook_saw_cancelled),
        });
        let req = ExecutionRequest::new("subscription { hang }")
            .instrumentation(hook)
            .timeout(Some(Duration::from_millis(30)))
            .timer(TokioTimer);
        let Err(resp) = subscribe(&schema, req).await else {
            panic!("expected subscribe setup timeout");
        };
        assert!(is_timeout_response(&resp));
        assert!(
            resolver_saw_cancelled.load(Ordering::SeqCst),
            "ST-3: subscription setup Drop must observe cancel.is_cancelled() == true on timeout"
        );
        assert!(
            hook_saw_cancelled.load(Ordering::SeqCst),
            "ST-3: on_request_cancelled must observe cancel.is_cancelled() == true on subscribe setup timeout"
        );
    }
}

mod chained_dispatch_states {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use artemis_core::{
        BatchDispatcher, BoxFuture, ExecutionRequest, FieldError, SchemaBuilder, Value,
        execute_incremental, is_timeout_response, subscribe,
    };

    struct RecordingPendingDispatcher {
        pending: AtomicBool,
        dispatch_calls: AtomicUsize,
    }

    impl BatchDispatcher for RecordingPendingDispatcher {
        fn has_pending(&self) -> bool {
            self.pending.load(Ordering::SeqCst)
        }

        fn dispatch(&self) -> BoxFuture<'_, usize> {
            self.dispatch_calls.fetch_add(1, Ordering::SeqCst);
            self.pending.store(false, Ordering::SeqCst);
            Box::pin(async { 1 })
        }
    }

    /// CD-2: `publisher.rs` top-of-loop resume dispatch (`ChainedDispatch::run`)
    /// must NOT start a new dataloader wave when the request's cancellation
    /// deadline has expired.
    #[tokio::test]
    async fn cd2_incremental_resume_path_does_not_start_wave_after_timeout() {
        struct ExpireOnCheckDispatcher {
            pending: AtomicBool,
            armed_expire: AtomicBool,
            dispatch_calls: AtomicUsize,
        }

        impl BatchDispatcher for ExpireOnCheckDispatcher {
            fn has_pending(&self) -> bool {
                let p = self.pending.load(Ordering::SeqCst);
                if p && self.armed_expire.swap(false, Ordering::SeqCst) {
                    // Simulate wall-clock deadline crossing right before the
                    // top-of-loop `ChainedDispatch::run` call at publisher.rs:914.
                    std::thread::sleep(Duration::from_millis(45));
                }
                p
            }

            fn dispatch(&self) -> BoxFuture<'_, usize> {
                self.dispatch_calls.fetch_add(1, Ordering::SeqCst);
                self.pending.store(false, Ordering::SeqCst);
                Box::pin(async { 1 })
            }
        }

        let dispatcher = Arc::new(ExpireOnCheckDispatcher {
            pending: AtomicBool::new(false),
            armed_expire: AtomicBool::new(false),
            dispatch_calls: AtomicUsize::new(0),
        });
        let d_defer = Arc::clone(&dispatcher);

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { user: User nums: [Int!]! } type User { id: Int! bio: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "user", |_| {
                Ok(Value::object([("id", Value::Int(1))]))
            })
            .async_resolver("User", "bio", move |_| {
                let d = Arc::clone(&d_defer);
                async move {
                    d.pending.store(true, Ordering::SeqCst);
                    std::future::pending::<Result<Value, FieldError>>().await
                }
            })
            .sync_list_stream("Query", "nums", |_| {
                Ok(artemis_core::incremental::item_stream(
                    artemis_core::subscription::iter((0..5_i64).map(|i| Ok(Value::Int(i)))),
                ))
            })
            .build()
            .expect("valid schema");

        let req = ExecutionRequest::new(
            "{ user { id ... @defer { bio } } nums @stream(initialCount: 0) }",
        )
        .dispatcher(Arc::clone(&dispatcher) as Arc<dyn BatchDispatcher>)
        .timeout(Some(Duration::from_millis(25)));

        let mut stream = execute_incremental(&schema, req)
            .await
            .expect("initial stream starts");
        // Poll 1: initial payload.
        let first = stream.next().await.expect("initial payload");
        assert!(!first.is_last());
        // Poll 2: deferred `bio` queues key (stays in `running`) and `nums`
        // emits item 0 (puts stream onto `graph.resume`).
        let item0 = stream.next().await.expect("item 0 payload");
        assert!(!item0.is_last());
        assert_eq!(dispatcher.dispatch_calls.load(Ordering::SeqCst), 0);

        // Poll 3: `publish` enters top-of-loop resume check (`!graph.resume.is_empty()
        // && !running.is_empty() && d.has_pending()`). `has_pending()` crosses the
        // 25ms deadline, so `ChainedDispatch::run` MUST NOT start a wave!
        dispatcher.armed_expire.store(true, Ordering::SeqCst);
        let third = stream.next().await.expect("timeout payload");
        assert!(is_timeout_response(&third));
        assert_eq!(
            dispatcher.dispatch_calls.load(Ordering::SeqCst),
            0,
            "CD-2: incremental resume path must not start a dataloader wave after timeout"
        );
    }

    /// CD-3: `subscription.rs` `create_source_event_stream` must pass
    /// `.with_cancellation(...)` to `DispatchDriver` so a timed-out subscribe
    /// resolver does not trigger new dataloader waves after deadline expiry.
    #[tokio::test]
    async fn cd3_subscription_setup_dispatch_driver_respects_cancellation_timeout() {
        let dispatcher = Arc::new(RecordingPendingDispatcher {
            pending: AtomicBool::new(false),
            dispatch_calls: AtomicUsize::new(0),
        });
        let d_sub = Arc::clone(&dispatcher);

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: Boolean } type Subscription { events: Int! }")
            .sync_resolver("Query", "ok", |_| Ok(Value::Boolean(true)))
            .async_subscription("Subscription", "events", move |_| {
                let d = Arc::clone(&d_sub);
                async move {
                    // Burn past the 25ms setup deadline on the first poll, queue a
                    // dataloader key, and suspend. DispatchDriver must see
                    // cancellation and refuse to start a batch wave!
                    std::thread::sleep(Duration::from_millis(45));
                    d.pending.store(true, Ordering::SeqCst);
                    std::future::pending::<
                        Result<artemis_core::subscription::EventStream, FieldError>,
                    >()
                    .await
                }
            })
            .build()
            .expect("valid schema");

        let req = ExecutionRequest::new("subscription { events }")
            .dispatcher(Arc::clone(&dispatcher) as Arc<dyn BatchDispatcher>)
            .timeout(Some(Duration::from_millis(25)));

        let Err(resp) = subscribe(&schema, req).await else {
            panic!("expected subscription setup timeout");
        };
        assert!(is_timeout_response(&resp));
        assert_eq!(
            dispatcher.dispatch_calls.load(Ordering::SeqCst),
            0,
            "CD-3: subscription setup DispatchDriver must not start a wave after timeout"
        );
    }
}

mod timed_execute_states {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use artemis_core::{
        ExecuteAction, ExecuteContext, ExecutionInfo, ExecutionRequest, ExecutionResponse,
        GraphQLError, Instrumentation, InstrumentationPhases, NextExecute, NextParse, NextValidate,
        ParseContext, ParseResult, RequestAction, RequestContext, RequestEndContext, SchemaBuilder,
        ValidateContext, ValidateResult, Value, execute, execute_document, execute_incremental,
        is_timeout_response, subscribe,
    };

    struct SlowExecuteEndHook {
        sleep: Duration,
        wrap_future: bool,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Instrumentation for SlowExecuteEndHook {
        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            self.events.lock().unwrap().push("req_start");
            RequestAction::Continue
        }

        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.events.lock().unwrap().push("req_end");
        }

        fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
            self.events.lock().unwrap().push("req_cancel");
        }

        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("exec_start");
        }

        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            if self.wrap_future {
                ExecuteAction::Future(Box::pin(async move { next.run(ctx).await }))
            } else {
                ExecuteAction::Continue(ctx, next)
            }
        }

        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.events.lock().unwrap().push("exec_end");
            std::thread::sleep(self.sleep);
        }

        fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("exec_cancel");
        }
    }

    async fn run_single_entry(
        entry: &str,
        schema: &artemis_core::Schema,
        doc: &artemis_parser::Document,
        req: ExecutionRequest,
    ) -> ExecutionResponse {
        match entry {
            "execute" => execute(schema, req).await,
            "execute_document" => execute_document(schema, doc, &req).await,
            "execute_incremental" => match execute_incremental(schema, req).await {
                Ok(mut stream) => {
                    let resp = stream.next().await.expect("single payload");
                    assert!(stream.next().await.is_none());
                    resp
                }
                Err(resp) => resp,
            },
            "subscribe" => match subscribe(schema, req).await {
                Ok(mut stream) => {
                    let resp = stream.next().await.expect("single payload");
                    assert!(stream.next().await.is_none());
                    resp
                }
                Err(resp) => resp,
            },
            other => unreachable!("unknown entry {other}"),
        }
    }

    /// TE-1: Deadline expiring DURING `on_execute_end` must NOT split-brain
    /// (`exec_end` + `req_cancel` + timeout response) on any of the 4 timed
    /// single-response entry points, for both direct body execution and
    /// `ExecuteAction::Future`.
    #[tokio::test]
    async fn te1_deadline_expiring_during_on_execute_end_preserves_response_on_all_four_entries() {
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .build()
            .expect("valid schema");
        let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

        for wrap_future in [false, true] {
            for entry in [
                "execute",
                "execute_document",
                "execute_incremental",
                "subscribe",
            ] {
                let events = Arc::new(Mutex::new(Vec::new()));
                let hook: Arc<dyn Instrumentation> = Arc::new(SlowExecuteEndHook {
                    sleep: Duration::from_millis(55),
                    wrap_future,
                    events: Arc::clone(&events),
                });
                let req = ExecutionRequest::new("{ ok }")
                    .instrumentation(hook)
                    .timeout(Some(Duration::from_millis(25)));
                let resp = run_single_entry(entry, &schema, &doc, req).await;
                assert!(
                    !is_timeout_response(&resp),
                    "TE-1 ({entry}, wrap_future={wrap_future}): deadline expiring during on_execute_end must NOT turn committed response into timeout: {resp:?}"
                );
                assert_eq!(
                    resp.data
                        .as_ref()
                        .and_then(Value::as_object)
                        .and_then(|o| o.get("ok")),
                    Some(&Value::from("done")),
                    "TE-1 ({entry}, wrap_future={wrap_future}): response data must be preserved"
                );
                assert_eq!(
                    *events.lock().unwrap(),
                    vec!["req_start", "exec_start", "exec_end", "req_end"],
                    "TE-1 ({entry}, wrap_future={wrap_future}): hooks must pair cleanly without split-brain"
                );
            }
        }
    }

    struct SlowRespondHook {
        sleep: Duration,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Instrumentation for SlowRespondHook {
        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            self.events.lock().unwrap().push("req_start");
            RequestAction::Continue
        }

        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.events.lock().unwrap().push("req_end");
        }

        fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
            self.events.lock().unwrap().push("req_cancel");
        }

        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("exec_start");
        }

        fn wrap_execute<'a>(
            &'a self,
            _ctx: ExecuteContext<'a>,
            _next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            std::thread::sleep(self.sleep);
            ExecuteAction::Respond(ExecutionResponse::new(
                Some(Value::object([("ok", Value::from("cached"))])),
                Vec::new(),
            ))
        }

        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.events.lock().unwrap().push("exec_end");
        }

        fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("exec_cancel");
        }
    }

    /// TE-2: `ExecuteAction::Respond` when already past the timeout deadline
    /// must NOT call `on_execute_end`; it must cancel execute & request hooks
    /// and return `request_timeout_response()`.
    #[tokio::test]
    async fn te2_wrap_execute_respond_after_deadline_cancels_hooks_and_times_out() {
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .build()
            .expect("valid schema");
        let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

        for entry in [
            "execute",
            "execute_document",
            "execute_incremental",
            "subscribe",
        ] {
            let events = Arc::new(Mutex::new(Vec::new()));
            let hook: Arc<dyn Instrumentation> = Arc::new(SlowRespondHook {
                sleep: Duration::from_millis(55),
                events: Arc::clone(&events),
            });
            let req = ExecutionRequest::new("{ ok }")
                .instrumentation(hook)
                .timeout(Some(Duration::from_millis(25)));
            let resp = run_single_entry(entry, &schema, &doc, req).await;
            assert!(
                is_timeout_response(&resp),
                "TE-2 ({entry}): Respond after deadline must time out: {resp:?}"
            );
            assert_eq!(
                *events.lock().unwrap(),
                vec!["req_start", "exec_start", "exec_cancel", "req_cancel"],
                "TE-2 ({entry}): Respond after deadline must cancel execute and request hooks (never exec_end)"
            );
        }
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum SleepIn {
        RequestStart,
        Parse,
    }

    struct SlowStartOrParseHook {
        sleep_in: SleepIn,
        parse_err: bool,
        with_request_phase: bool,
        sleep: Duration,
        validate_ran: Arc<AtomicBool>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Instrumentation for SlowStartOrParseHook {
        fn phases(&self) -> InstrumentationPhases {
            let mut p = InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE);
            if self.with_request_phase {
                p = p.union(InstrumentationPhases::REQUEST);
            }
            p
        }

        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            self.events.lock().unwrap().push("req_start");
            if self.sleep_in == SleepIn::RequestStart {
                std::thread::sleep(self.sleep);
            }
            RequestAction::Continue
        }

        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.events.lock().unwrap().push("req_end");
        }

        fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
            self.events.lock().unwrap().push("req_cancel");
        }

        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            if self.sleep_in == SleepIn::Parse {
                std::thread::sleep(self.sleep);
            }
            if self.parse_err {
                ParseResult {
                    result: Err(vec![GraphQLError::new("custom parse error")]),
                    validated: false,
                }
            } else {
                next.run(ctx)
            }
        }

        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.validate_ran.store(true, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    /// TE-3: Missing pre-prepare cancellation checks on `execute_document`,
    /// `execute_incremental`, and `subscribe` allowed validation to run after
    /// the timeout deadline had already elapsed.
    #[tokio::test]
    async fn te3_pre_prepare_cancellation_skips_validation_across_all_entries() {
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .build()
            .expect("valid schema");
        let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

        // 1. execute_document: on_request_start exceeds deadline -> wrap_validate must NOT run.
        {
            let validate_ran = Arc::new(AtomicBool::new(false));
            let events = Arc::new(Mutex::new(Vec::new()));
            let hook: Arc<dyn Instrumentation> = Arc::new(SlowStartOrParseHook {
                sleep_in: SleepIn::RequestStart,
                parse_err: false,
                with_request_phase: true,
                sleep: Duration::from_millis(55),
                validate_ran: Arc::clone(&validate_ran),
                events: Arc::clone(&events),
            });
            let req = ExecutionRequest::new("{ ok }")
                .instrumentation(hook)
                .timeout(Some(Duration::from_millis(25)));
            let resp = execute_document(&schema, &doc, &req).await;
            assert!(is_timeout_response(&resp));
            assert!(
                !validate_ran.load(Ordering::SeqCst),
                "TE-3 (execute_document): wrap_validate must not run when already expired"
            );
            assert_eq!(*events.lock().unwrap(), vec!["req_start", "req_cancel"]);
        }

        // 2. execute / execute_incremental / subscribe: slow wrap_parse exceeds deadline
        //    and returns Ok -> wrap_validate must NOT run (both with and without REQUEST hook).
        for with_request_phase in [true, false] {
            for entry in ["execute", "execute_incremental", "subscribe"] {
                let validate_ran = Arc::new(AtomicBool::new(false));
                let events = Arc::new(Mutex::new(Vec::new()));
                let hook: Arc<dyn Instrumentation> = Arc::new(SlowStartOrParseHook {
                    sleep_in: SleepIn::Parse,
                    parse_err: false,
                    with_request_phase,
                    sleep: Duration::from_millis(55),
                    validate_ran: Arc::clone(&validate_ran),
                    events: Arc::clone(&events),
                });
                let req = ExecutionRequest::new("{ ok }")
                    .instrumentation(hook)
                    .timeout(Some(Duration::from_millis(25)));
                let resp = run_single_entry(entry, &schema, &doc, req).await;
                assert!(
                    is_timeout_response(&resp),
                    "TE-3 ({entry}, req_hook={with_request_phase}): expected timeout: {resp:?}"
                );
                assert!(
                    !validate_ran.load(Ordering::SeqCst),
                    "TE-3 ({entry}, req_hook={with_request_phase}): wrap_validate must not run after slow parse expired deadline"
                );
                if with_request_phase {
                    assert_eq!(*events.lock().unwrap(), vec!["req_start", "req_cancel"]);
                }
            }
        }
    }

    struct SlowValidateHook {
        validate_err: bool,
        with_request_phase: bool,
        with_execute_phase: bool,
        sleep: Duration,
        exec_started: Arc<AtomicBool>,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Instrumentation for SlowValidateHook {
        fn phases(&self) -> InstrumentationPhases {
            let mut p = InstrumentationPhases::VALIDATE;
            if self.with_request_phase {
                p = p.union(InstrumentationPhases::REQUEST);
            }
            if self.with_execute_phase {
                p = p.union(InstrumentationPhases::EXECUTE);
            }
            p
        }

        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            self.events.lock().unwrap().push("req_start");
            RequestAction::Continue
        }

        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.events.lock().unwrap().push("req_end");
        }

        fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
            self.events.lock().unwrap().push("req_cancel");
        }

        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            std::thread::sleep(self.sleep);
            if self.validate_err {
                ValidateResult::errors(vec![GraphQLError::new("custom validate error")])
            } else {
                next.run(ctx)
            }
        }

        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.exec_started.store(true, Ordering::SeqCst);
            self.events.lock().unwrap().push("exec_start");
        }

        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.events.lock().unwrap().push("exec_end");
        }

        fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("exec_cancel");
        }
    }

    /// TE-4: Slow validation exceeding the deadline must NOT enter
    /// `on_execute_start` on any of the 4 timed single-response entries.
    #[tokio::test]
    async fn te4_pre_execute_cancellation_after_slow_validate_skips_on_execute_start() {
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .build()
            .expect("valid schema");
        let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

        for entry in [
            "execute",
            "execute_document",
            "execute_incremental",
            "subscribe",
        ] {
            let exec_started = Arc::new(AtomicBool::new(false));
            let events = Arc::new(Mutex::new(Vec::new()));
            let hook: Arc<dyn Instrumentation> = Arc::new(SlowValidateHook {
                validate_err: false,
                with_request_phase: true,
                with_execute_phase: true,
                sleep: Duration::from_millis(55),
                exec_started: Arc::clone(&exec_started),
                events: Arc::clone(&events),
            });
            let req = ExecutionRequest::new("{ ok }")
                .instrumentation(hook)
                .timeout(Some(Duration::from_millis(25)));
            let resp = run_single_entry(entry, &schema, &doc, req).await;
            assert!(
                is_timeout_response(&resp),
                "TE-4 ({entry}): expected timeout after slow validate: {resp:?}"
            );
            assert!(
                !exec_started.load(Ordering::SeqCst),
                "TE-4 ({entry}): on_execute_start must not run after validate exceeded deadline"
            );
            assert_eq!(*events.lock().unwrap(), vec!["req_start", "req_cancel"]);
        }
    }

    /// TE-5: Parse and prepare/validation errors produced after the deadline
    /// has already elapsed must consistently return `request_timeout_response()`
    /// and run `on_request_cancelled` (never `on_request_end`) across all 4
    /// entries, whether `REQUEST` hooks are active or not.
    #[tokio::test]
    async fn te5_parse_and_prepare_errors_after_deadline_return_timeout_consistently() {
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .incremental_delivery(true)
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .build()
            .expect("valid schema");
        let doc = artemis_parser::parse("{ ok }").into_result().unwrap();

        // 1. Parse error after deadline
        for with_request_phase in [true, false] {
            for entry in ["execute", "execute_incremental", "subscribe"] {
                let events = Arc::new(Mutex::new(Vec::new()));
                let hook: Arc<dyn Instrumentation> = Arc::new(SlowStartOrParseHook {
                    sleep_in: SleepIn::Parse,
                    parse_err: true,
                    with_request_phase,
                    sleep: Duration::from_millis(55),
                    validate_ran: Arc::new(AtomicBool::new(false)),
                    events: Arc::clone(&events),
                });
                let req = ExecutionRequest::new("{ ok }")
                    .instrumentation(hook)
                    .timeout(Some(Duration::from_millis(25)));
                let resp = run_single_entry(entry, &schema, &doc, req).await;
                assert!(
                    is_timeout_response(&resp),
                    "TE-5 parse err ({entry}, req_hook={with_request_phase}): must return timeout: {resp:?}"
                );
                if with_request_phase {
                    assert_eq!(
                        *events.lock().unwrap(),
                        vec!["req_start", "req_cancel"],
                        "TE-5 parse err ({entry}): must cancel request hooks"
                    );
                }
            }
        }

        // 2. Prepare/validate error after deadline
        for (with_request_phase, with_execute_phase) in
            [(true, false), (false, true), (false, false)]
        {
            for entry in [
                "execute",
                "execute_document",
                "execute_incremental",
                "subscribe",
            ] {
                let events = Arc::new(Mutex::new(Vec::new()));
                let hook: Arc<dyn Instrumentation> = Arc::new(SlowValidateHook {
                    validate_err: true,
                    with_request_phase,
                    with_execute_phase,
                    sleep: Duration::from_millis(55),
                    exec_started: Arc::new(AtomicBool::new(false)),
                    events: Arc::clone(&events),
                });
                let req = ExecutionRequest::new("{ ok }")
                    .instrumentation(hook)
                    .timeout(Some(Duration::from_millis(25)));
                let resp = run_single_entry(entry, &schema, &doc, req).await;
                assert!(
                    is_timeout_response(&resp),
                    "TE-5 validate err ({entry}, req={with_request_phase}, exec={with_execute_phase}): must return timeout: {resp:?}"
                );
                if with_request_phase {
                    assert_eq!(
                        *events.lock().unwrap(),
                        vec!["req_start", "req_cancel"],
                        "TE-5 validate err ({entry}): must cancel request hooks"
                    );
                }
            }
        }
    }

    struct OuterFutureHook {
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Instrumentation for OuterFutureHook {
        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            self.events.lock().unwrap().push("outer:req_start");
            RequestAction::Continue
        }

        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.events.lock().unwrap().push("outer:req_end");
        }

        fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
            self.events.lock().unwrap().push("outer:req_cancel");
        }

        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("outer:exec_start");
        }

        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            ExecuteAction::Future(Box::pin(async move { next.run(ctx).await }))
        }

        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.events.lock().unwrap().push("outer:exec_end");
        }

        fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("outer:exec_cancel");
        }
    }

    struct InnerNestedHook {
        sleep: Duration,
        respond_after_sleep: bool,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl Instrumentation for InnerNestedHook {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::EXECUTE
        }

        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("inner:exec_start");
        }

        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            if self.respond_after_sleep {
                std::thread::sleep(self.sleep);
                ExecuteAction::Respond(ExecutionResponse::new(
                    Some(Value::object([("ok", Value::from("inner_cached"))])),
                    Vec::new(),
                ))
            } else {
                ExecuteAction::Continue(ctx, next)
            }
        }

        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.events.lock().unwrap().push("inner:exec_end");
            if !self.respond_after_sleep {
                std::thread::sleep(self.sleep);
            }
        }

        fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
            self.events.lock().unwrap().push("inner:exec_cancel");
        }
    }

    /// Multi-hook `NextExecute::run`: inner `on_execute_end` crossing the
    /// deadline must not split-brain outer `on_execute_cancelled` /
    /// `on_request_cancelled`, and inner `ExecuteAction::Respond` after
    /// deadline must cancel both inner and outer execute + request hooks.
    #[tokio::test]
    async fn te6_nested_wrap_execute_agrees_on_commit_and_cancel() {
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .build()
            .expect("valid schema");

        // Case 1: deadline expires during inner `on_execute_end` -> commit everywhere.
        let events = Arc::new(Mutex::new(Vec::new()));
        let req = ExecutionRequest::new("{ ok }")
            .instrumentation(Arc::new(OuterFutureHook {
                events: Arc::clone(&events),
            }))
            .instrumentation(Arc::new(InnerNestedHook {
                sleep: Duration::from_millis(55),
                respond_after_sleep: false,
                events: Arc::clone(&events),
            }))
            .timeout(Some(Duration::from_millis(25)));
        let resp = execute(&schema, req).await;
        assert!(
            !is_timeout_response(&resp),
            "committed response preserved: {resp:?}"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "outer:req_start",
                "outer:exec_start",
                "inner:exec_start",
                "inner:exec_end",
                "outer:exec_end",
                "outer:req_end",
            ]
        );

        // Case 2: inner `wrap_execute` returns `Respond` after deadline -> cancel everywhere.
        let events = Arc::new(Mutex::new(Vec::new()));
        let req = ExecutionRequest::new("{ ok }")
            .instrumentation(Arc::new(OuterFutureHook {
                events: Arc::clone(&events),
            }))
            .instrumentation(Arc::new(InnerNestedHook {
                sleep: Duration::from_millis(55),
                respond_after_sleep: true,
                events: Arc::clone(&events),
            }))
            .timeout(Some(Duration::from_millis(25)));
        let resp = execute(&schema, req).await;
        assert!(
            is_timeout_response(&resp),
            "expired inner Respond times out: {resp:?}"
        );
        assert_eq!(
            *events.lock().unwrap(),
            vec![
                "outer:req_start",
                "outer:exec_start",
                "inner:exec_start",
                "inner:exec_cancel",
                "outer:exec_cancel",
                "outer:req_cancel",
            ]
        );
    }

    /// Panic inside `on_execute_end` after commit must still cancel outer
    /// `RequestHooks` and transition `CancelGuard` to `Cancelled` (preserving
    /// `Timeout.tla`'s `PanicLeavesDoneAndDisposed`).
    #[tokio::test]
    async fn te7_panic_in_on_execute_end_cancels_request_hooks_and_cancellation() {
        struct PanicInExecEndHook {
            events: Arc<Mutex<Vec<&'static str>>>,
            cancel_slot: Arc<Mutex<Option<artemis_core::Cancellation>>>,
        }
        impl Instrumentation for PanicInExecEndHook {
            fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
                self.events.lock().unwrap().push("req_start");
                *self.cancel_slot.lock().unwrap() =
                    ctx.data().get::<artemis_core::Cancellation>().cloned();
                RequestAction::Continue
            }
            fn on_request_end(
                &self,
                _ctx: &RequestEndContext<'_>,
                _response: Option<&mut ExecutionResponse>,
            ) {
                self.events.lock().unwrap().push("req_end");
            }
            fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
                self.events.lock().unwrap().push("req_cancel");
            }
            fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
                self.events.lock().unwrap().push("exec_start");
            }
            fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
                self.events.lock().unwrap().push("exec_end");
                panic!("boom in on_execute_end");
            }
            fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
                self.events.lock().unwrap().push("exec_cancel");
            }
        }

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { ok: String! }")
            .sync_resolver("Query", "ok", |_| Ok(Value::from("done")))
            .build()
            .expect("valid schema");
        let events = Arc::new(Mutex::new(Vec::new()));
        let cancel_slot = Arc::new(Mutex::new(None));
        let req = ExecutionRequest::new("{ ok }")
            .instrumentation(Arc::new(PanicInExecEndHook {
                events: Arc::clone(&events),
                cancel_slot: Arc::clone(&cancel_slot),
            }))
            .timeout(Some(Duration::from_secs(10)));

        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            futures_poll_once(execute(&schema, req))
        }));
        assert!(panicked.is_err(), "panic in on_execute_end must propagate");
        assert_eq!(
            *events.lock().unwrap(),
            vec!["req_start", "exec_start", "exec_end", "req_cancel"]
        );
        let cancel = cancel_slot
            .lock()
            .unwrap()
            .clone()
            .expect("cancellation captured");
        assert!(
            cancel.is_cancelled(),
            "CancelGuard must transition to Cancelled on panic during on_execute_end"
        );
    }

    fn futures_poll_once<F: std::future::Future>(fut: F) -> std::task::Poll<F::Output> {
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut fut = std::pin::pin!(fut);
        fut.as_mut().poll(&mut cx)
    }
}
