//! Tests for the default stack-safety depth guard and iterative document walks.
//!
//! Deep cases run on a thread with an explicit 2 MiB stack so regressions
//! manifest immediately instead of depending on the host default stack size.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{
    DEFAULT_MAX_DEPTH, ExecutionRequest, FieldTimingInstrumentation, FieldWrapContext,
    FieldWrapper, Instrumentation, InstrumentationPhases, MaxComplexityInstrumentation,
    MaxDepthInstrumentation, NextField, ParseOptions, ResolveFuture, Schema, SchemaBuilder, Value,
    execute, execute_incremental, subscribe, subscription, validate,
};

const STACK_2MIB: usize = 2 * 1024 * 1024;

fn on_2mib_stack<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::Builder::new()
        .stack_size(STACK_2MIB)
        .spawn(f)
        .expect("spawn 2 MiB thread")
        .join()
        .expect("thread must not panic or overflow")
}

use crate::common::block_on;

fn build_schema(sub_calls: Option<Arc<AtomicUsize>>) -> Schema {
    let sdl = r"
        type Query { a: Int! kid: Node list: [Node!]! }
        type Mutation { kid: Node }
        type Subscription { a: Int! kid: Node }
        type Node { a: Int! kid: Node list: [Node!]! }
    ";
    let node_val = || Value::object([("a", Value::Int(1))]);
    SchemaBuilder::new()
        .add_sdl(sdl)
        .incremental_delivery(true)
        .sync_resolver("Query", "a", |_| Ok(Value::Int(1)))
        .sync_resolver("Query", "kid", move |_| Ok(node_val()))
        .sync_resolver("Query", "list", move |_| Ok(Value::List(vec![node_val()])))
        .sync_resolver("Mutation", "kid", move |_| Ok(node_val()))
        .sync_resolver("Node", "kid", move |_| Ok(node_val()))
        .sync_resolver("Node", "list", move |_| Ok(Value::List(vec![node_val()])))
        .sync_subscription("Subscription", "a", |_| {
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::Int(1),
            )])))
        })
        .sync_subscription("Subscription", "kid", move |_| {
            if let Some(c) = &sub_calls {
                c.fetch_add(1, Ordering::SeqCst);
            }
            Ok(subscription::event_stream(subscription::iter([Ok(
                node_val(),
            )])))
        })
        .build()
        .expect("valid schema")
}

fn plain_nested(prefix: &str, field: &str, depth: usize, leaf: &str) -> String {
    let mut s = String::from(prefix);
    s.push_str("{ ");
    for _ in 0..depth.saturating_sub(1) {
        let _ = write!(s, "{field} {{ ");
    }
    s.push_str(leaf);
    for _ in 0..depth.saturating_sub(1) {
        s.push_str(" }");
    }
    s.push_str(" }");
    s
}

/// Validated fragment chain of `chain_len` fragments (`F0`..`F{chain_len-1}`),
/// total depth `chain_len + 1` (root `kid` + `chain_len - 1` `kid` steps + leaf).
fn fragment_chain(prefix: &str, chain_len: usize, leaf: &str) -> String {
    let mut s = format!("{prefix}{{ kid {{ ...F0 }} }}\n");
    for i in 0..chain_len - 1 {
        let _ = writeln!(s, "fragment F{i} on Node {{ kid {{ ...F{} }} }}", i + 1);
    }
    let last = chain_len - 1;
    let _ = writeln!(s, "fragment F{last} on Node {{ {leaf} }}");
    s
}

fn flat_fragment_chain(prefix: &str, root_type: &str, chain_len: usize, leaf: &str) -> String {
    let mut s = format!("{prefix}{{ ...F0 }}\n");
    for i in 0..chain_len {
        let _ = writeln!(s, "fragment F{i} on {root_type} {{ ...F{} }}", i + 1);
    }
    let _ = writeln!(s, "fragment F{chain_len} on {root_type} {{ {leaf} }}");
    s
}

#[test]
fn deep_plain_nesting_is_rejected_on_2mib_stack() {
    on_2mib_stack(|| {
        let schema = build_schema(None);

        // 150-level plain query overflows a 2 MiB debug thread on `main` (at 129).
        let q = plain_nested("", "kid", 150, "a");
        let resp = block_on(execute(&schema, ExecutionRequest::new(q)));
        assert!(resp.data.is_none(), "expected request error: {resp:?}");
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 150 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );

        // Same for a deep mutation.
        let m = plain_nested("mutation ", "kid", 150, "a");
        let resp = block_on(execute(&schema, ExecutionRequest::new(m)));
        assert!(resp.data.is_none(), "expected request error: {resp:?}");
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 150 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );
    });
}

#[test]
fn long_validated_fragment_chain_is_rejected_on_2mib_stack() {
    on_2mib_stack(|| {
        let schema = build_schema(None);

        // 1,000-fragment chain overflows both debug and release on `main`.
        let q = fragment_chain("", 1_000, "a");
        let resp = block_on(execute(&schema, ExecutionRequest::new(q)));
        assert!(resp.data.is_none(), "expected request error: {resp:?}");
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 1001 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );

        // 3,500-fragment chain also overflowed `validate`'s `NoFragmentCycles`
        // on `main` (at 2,943 in debug).
        let huge = fragment_chain("", 3_500, "a");
        let doc = artemis_parser::parse(&huge).into_result().expect("parses");
        assert!(validate(&schema, &doc).is_empty(), "valid document");
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(huge).parse_options(ParseOptions::default()),
        ));
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 3501 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );
    });
}

#[test]
fn deep_nesting_through_defer_and_stream_is_rejected_on_2mib_stack() {
    on_2mib_stack(|| {
        let schema = build_schema(None);

        // Plain deep query reaching `@defer` at the leaf (overflowed at 133 on `main`).
        let q = plain_nested("", "kid", 150, "... @defer { a }");
        let Err(resp) = block_on(execute_incremental(&schema, ExecutionRequest::new(q))) else {
            panic!("expected request error");
        };
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 150 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );

        // Deep nested list reaching `@defer` (overflowed at 77 on `main`).
        let q = plain_nested("", "list", 100, "... @defer { a }");
        let Err(resp) = block_on(execute_incremental(&schema, ExecutionRequest::new(q))) else {
            panic!("expected request error");
        };
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 100 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );

        // Deep nested list reaching `@stream` (overflowed at 77 on `main`).
        let q = plain_nested("", "list", 99, "list @stream(initialCount: 0) { a }");
        let Err(resp) = block_on(execute_incremental(&schema, ExecutionRequest::new(q))) else {
            panic!("expected request error");
        };
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 100 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );

        // Validated 1,000-fragment chain reaching `@defer`, via both
        // `execute_incremental` and `subscribe`.
        let q = fragment_chain("", 1_000, "... @defer { a }");
        let Err(resp) = block_on(execute_incremental(
            &schema,
            ExecutionRequest::new(q.clone()),
        )) else {
            panic!("expected request error");
        };
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 1001 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );

        let Err(resp) = block_on(subscribe(&schema, ExecutionRequest::new(q))) else {
            panic!("expected request error");
        };
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 1001 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );
    });
}

#[test]
fn deep_nesting_through_subscription_is_rejected_on_2mib_stack() {
    on_2mib_stack(|| {
        let sub_calls = Arc::new(AtomicUsize::new(0));
        let schema = build_schema(Some(Arc::clone(&sub_calls)));

        // Plain deep subscription (overflowed at 129 on `main`).
        let q = plain_nested("subscription ", "kid", 150, "a");
        let Err(resp) = block_on(subscribe(&schema, ExecutionRequest::new(q))) else {
            panic!("expected request error");
        };
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 150 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );

        // Long validated fragment chain in a subscription.
        let q = fragment_chain("subscription ", 1_000, "a");
        let Err(resp) = block_on(subscribe(&schema, ExecutionRequest::new(q))) else {
            panic!("expected request error");
        };
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 1001 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );

        assert_eq!(
            sub_calls.load(Ordering::SeqCst),
            0,
            "subscribe resolver must not run when depth guard rejects"
        );
    });
}

#[test]
fn flat_fragment_chains_and_parallel_merging_do_not_overflow_2mib_stack() {
    on_2mib_stack(|| {
        let schema = build_schema(None);

        // 3,500-fragment flat chain (depth 1): overflowed `validate` (at 2,960)
        // and `execute` field collection (at 1,985) on `main`.
        let q = flat_fragment_chain("", "Query", 3_500, "a");
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q).parse_options(ParseOptions::default()),
        ));
        assert!(resp.is_ok(), "{:?}", resp.errors);
        assert_eq!(resp.data, Some(Value::object([("a", Value::Int(1))])));

        // Same flat chain with `@defer` at the leaf.
        let q_defer = flat_fragment_chain("", "Query", 3_500, "... @defer { a }");
        block_on(async {
            let mut stream = execute_incremental(
                &schema,
                ExecutionRequest::new(q_defer).parse_options(ParseOptions::default()),
            )
            .await
            .expect("stream");
            let mut payloads = 0;
            while let Some(r) = stream.next().await {
                assert!(r.is_ok(), "{:?}", r.errors);
                payloads += 1;
            }
            assert_eq!(payloads, 2);
        });

        // Nested `@defer` chain at depth 1 (exercises iterative `Collector`,
        // iterative `DeferUsage::drop`, and iterative publisher `attach`).
        let mut q_nested_defer = String::from("{ ...F0 @defer }\n");
        for i in 0..1_000 {
            let _ = writeln!(
                q_nested_defer,
                "fragment F{i} on Query {{ ...F{} @defer }}",
                i + 1
            );
        }
        q_nested_defer.push_str("fragment F1000 on Query { a }\n");
        block_on(async {
            let mut stream = execute_incremental(&schema, ExecutionRequest::new(q_nested_defer))
                .await
                .expect("stream");
            let mut payloads = 0;
            while let Some(r) = stream.next().await {
                assert!(r.is_ok(), "{:?}", r.errors);
                payloads += 1;
            }
            assert_eq!(payloads, 2);
        });

        // Flat chain at a subscription root (exercises `collect_subscription_root_fields`).
        let q_sub = flat_fragment_chain("subscription ", "Subscription", 3_500, "a");
        block_on(async {
            let mut stream = subscribe(
                &schema,
                ExecutionRequest::new(q_sub).parse_options(ParseOptions::default()),
            )
            .await
            .expect("stream");
            let first = stream.next().await.expect("event");
            assert!(first.is_ok(), "{:?}", first.errors);
            assert_eq!(first.data, Some(Value::object([("a", Value::Int(1))])));
        });

        // Parallel merging fragment chains (exercises `overlapping_fields_can_be_merged`
        // across 1,000 nested fragment pairs without native stack recursion).
        let mut parallel = String::from("{ kid { ...A0 ...B0 } }\n");
        for i in 0..1_000 {
            let _ = writeln!(
                parallel,
                "fragment A{i} on Node {{ kid {{ ...A{} ...B{} }} }}",
                i + 1,
                i + 1
            );
            let _ = writeln!(
                parallel,
                "fragment B{i} on Node {{ kid {{ ...A{} ...B{} }} }}",
                i + 1,
                i + 1
            );
        }
        parallel.push_str("fragment A1000 on Node { a }\nfragment B1000 on Node { a }\n");
        let doc = artemis_parser::parse(&parallel)
            .into_result()
            .expect("parses");
        assert!(validate(&schema, &doc).is_empty(), "valid parallel chain");
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(parallel).parse_options(ParseOptions::default()),
        ));
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 1002 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );

        // Depth and complexity instrumentations on a 7,000-fragment chain
        // (overflowed `tarjan_sccs` at 6,159 on `main`).
        let huge = fragment_chain("", 7_000, "a");
        let doc = artemis_parser::parse(&huge).into_result().expect("parses");
        assert_eq!(
            MaxDepthInstrumentation::new(usize::MAX).measure_document(&doc),
            7_001
        );
        assert_eq!(
            MaxComplexityInstrumentation::new(usize::MAX).measure_document(&schema, &doc),
            7_001
        );
    });
}

#[test]
fn default_max_depth_boundary_is_safe_on_2mib_stack() {
    on_2mib_stack(|| {
        let schema = build_schema(None);

        // Worst-case stack consumer in debug builds: nested list fields on the
        // incremental spine with `@defer` / `@stream` and field timing enabled.
        let at_limit_defer = plain_nested("", "list", DEFAULT_MAX_DEPTH, "... @defer { a }");
        let req = ExecutionRequest::new(at_limit_defer)
            .instrumentation(Arc::new(FieldTimingInstrumentation::new(false)));
        block_on(async {
            let mut stream = execute_incremental(&schema, req).await.expect("at limit");
            let mut count = 0;
            while let Some(r) = stream.next().await {
                assert!(r.is_ok(), "{:?}", r.errors);
                count += 1;
            }
            assert_eq!(count, 2);
        });

        let at_limit_stream = plain_nested(
            "",
            "list",
            DEFAULT_MAX_DEPTH - 1,
            "list @stream(initialCount: 0) { a }",
        );
        let req = ExecutionRequest::new(at_limit_stream)
            .instrumentation(Arc::new(FieldTimingInstrumentation::new(false)));
        block_on(async {
            let mut stream = execute_incremental(&schema, req).await.expect("at limit");
            let mut count = 0;
            while let Some(r) = stream.next().await {
                assert!(r.is_ok(), "{:?}", r.errors);
                count += 1;
            }
            assert_eq!(count, 2);
        });

        // Subscription at exact limit succeeds.
        let at_limit_sub = plain_nested("subscription ", "kid", DEFAULT_MAX_DEPTH, "a");
        block_on(async {
            let mut stream = subscribe(&schema, ExecutionRequest::new(at_limit_sub))
                .await
                .expect("at limit");
            let ev = stream.next().await.expect("event");
            assert!(ev.is_ok(), "{:?}", ev.errors);
        });

        // One level past the limit is rejected.
        let over_limit = plain_nested("", "kid", DEFAULT_MAX_DEPTH + 1, "a");
        let resp = block_on(execute(&schema, ExecutionRequest::new(over_limit)));
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!(
                "Query depth {} exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.",
                DEFAULT_MAX_DEPTH + 1
            )
        );
    });
}

/// A pass-through field wrapper: with it installed, a selection of two or more
/// fields takes the object-level wrapped route (`execute_compiled_fields_wrapped`,
/// PR #59), which did not exist when the default limit was chosen.
struct PassThrough;

impl FieldWrapper for PassThrough {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        next.resolve(ctx)
    }
}

impl Instrumentation for PassThrough {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }

    fn has_field_callbacks(&self) -> bool {
        false
    }

    fn field_wrapper(&self) -> Option<&dyn artemis_core::FieldWrapper> {
        Some(self)
    }
}

/// `{ a kid { a kid { ... a } } }`: two fields per level (the wrapped route
/// needs siblings), `depth` levels of `field`.
fn nested_with_sibling(field: &str, depth: usize) -> String {
    let mut s = String::from("{ ");
    for _ in 0..depth {
        let _ = write!(s, "a {field} {{ ");
    }
    s.push('a');
    for _ in 0..depth {
        s.push_str(" }");
    }
    s.push_str(" }");
    s
}

/// The default limit keeps its headroom on the instrumented and
/// field-wrapped routes after PR #59. Measured on a 2 MiB debug thread with
/// `max_depth(None)`: nested lists with field callbacks and no wrapper (the
/// worst route) overflow past 87 levels, plain uninstrumented lists past 96,
/// and the wrapped route only past 240 (its object futures are boxed).
#[test]
fn default_max_depth_boundary_is_safe_on_the_field_wrapped_route() {
    on_2mib_stack(|| {
        let schema = build_schema(None);
        for field in ["kid", "list"] {
            for (wrap, time) in [(true, false), (true, true), (false, true)] {
                let query = nested_with_sibling(field, DEFAULT_MAX_DEPTH - 1);
                let mut req = ExecutionRequest::new(query);
                if wrap {
                    req = req.instrumentation(Arc::new(PassThrough));
                }
                if time {
                    req = req.instrumentation(Arc::new(FieldTimingInstrumentation::new(false)));
                }
                let resp = block_on(execute(&schema, req));
                assert!(
                    resp.errors.is_empty(),
                    "{field} wrap={wrap} time={time}: {:?}",
                    resp.errors
                );
            }
        }
    });
}

#[test]
fn max_depth_configuration_opt_out_and_instrumentation_coexistence() {
    on_2mib_stack(|| {
        let schema = build_schema(None);

        // Tighter custom limit.
        let q4 = plain_nested("", "kid", 4, "a");
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q4.clone()).max_depth(Some(3)),
        ));
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            "Query depth 4 exceeds maximum allowed depth of 3."
        );
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q4).max_depth(Some(4)),
        ));
        assert!(resp.is_ok(), "{:?}", resp.errors);

        // Looser limit & opt-out with `None`.
        let q60 = plain_nested("", "kid", 60, "a");
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q60.clone()).max_depth(Some(60)),
        ));
        assert!(resp.is_ok(), "{:?}", resp.errors);
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q60.clone()).max_depth(None),
        ));
        assert!(resp.is_ok(), "{:?}", resp.errors);

        // Default guard still protects requests with `validate(false)`.
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q60.clone()).validate(false),
        ));
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 60 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q60.clone())
                .validate(false)
                .max_depth(None),
        ));
        assert!(resp.is_ok(), "{:?}", resp.errors);

        // Coexistence with `MaxDepthInstrumentation`:
        // 1. Stricter instrumentation wins with a single error (no duplicate).
        let inst_strict: Arc<dyn Instrumentation> = Arc::new(MaxDepthInstrumentation::new(3));
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q60.clone()).instrumentation(inst_strict),
        ));
        assert!(resp.data.is_none());
        assert_eq!(resp.errors.len(), 1);
        assert_eq!(
            resp.errors[0].message,
            "Query depth 60 exceeds maximum allowed depth of 3."
        );

        // 2. Looser instrumentation is still bounded by the built-in `max_depth`
        //    (stricter wins) until `max_depth` is raised or disabled.
        let inst_loose: Arc<dyn Instrumentation> = Arc::new(MaxDepthInstrumentation::new(80));
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q60.clone()).instrumentation(Arc::clone(&inst_loose)),
        ));
        assert!(resp.data.is_none());
        assert_eq!(
            resp.errors[0].message,
            format!("Query depth 60 exceeds maximum allowed depth of {DEFAULT_MAX_DEPTH}.")
        );
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(q60)
                .max_depth(None)
                .instrumentation(inst_loose),
        ));
        assert!(resp.is_ok(), "{:?}", resp.errors);
    });
}
