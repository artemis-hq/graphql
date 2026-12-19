//! Regression tests for `ResolverRegistry` dual-map sync (`fields` vs
//! `list_streams`) and per-request resolver override precedence under `@stream`
//! (`spec/ResolverRegistry.tla`).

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
    stream_override_reg.register_sync_list_stream("Query", "items", |_| -> Result<_, FieldError> {
        Ok(item_stream(subscription::iter(vec![
            Ok(Value::from("req_stream_1")),
            Ok(Value::from("req_stream_2")),
        ])))
    });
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
