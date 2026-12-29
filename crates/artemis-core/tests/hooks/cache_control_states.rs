//! Regression tests for `CacheControlInstrumentation` lifecycle and header merging.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::cache_control::record_entity_cache_hint_for;
use artemis_core::{
    CACHE_CONTROL_DIRECTIVE_SDL, CacheControlInstrumentation, CacheControlOptions,
    CacheControlScope, CacheHint, ExecutionRequest, FieldWrapContext, FieldWrapper,
    Instrumentation, InstrumentationPhases, NextField, ResolveFuture, SchemaBuilder, Value,
    execute, execute_document, execute_incremental, subscribe,
};
use artemis_core::{FieldDef, ObjectType};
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
    let req = ExecutionRequest::new("{ pubField ... @defer { secretField } }").instrumentation(cc);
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
    let req =
        ExecutionRequest::new("{ fast ... @defer { d1 } ... @defer { d2 } }").instrumentation(cc);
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

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn resolve_context_dynamic_cache_hints_execute_and_execute_document() {
    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl(
            r"
            type Query {
                post: Post @cacheControl(maxAge: 60)
                dynamicRoot: String! @cacheControl(maxAge: 60, scope: PUBLIC)
            }
            type Post {
                id: ID!
                stock: Int!
            }
            type Mutation {
                update: String! @cacheControl(maxAge: 60)
            }
            type Subscription {
                ticks: Int! @cacheControl(maxAge: 60)
            }
            ",
        )
        .sync_resolver("Query", "post", |_| {
            Ok(Value::object([("id", Value::from("1"))]))
        })
        .sync_resolver("Post", "stock", |ctx| {
            // Unannotated custom-resolved leaf scalar skipped by `wraps_field`.
            ctx.set_cache_hint(CacheHint::no_cache());
            Ok(Value::Int(2))
        })
        .sync_resolver("Query", "dynamicRoot", |ctx| {
            ctx.set_cache_hint(
                CacheHint::new()
                    .max_age(15)
                    .scope(CacheControlScope::Private),
            );
            Ok(Value::from("ok"))
        })
        .sync_resolver("Mutation", "update", |ctx| {
            ctx.set_cache_hint(CacheHint::max_age_only(60));
            Ok(Value::from("updated"))
        })
        .sync_subscription("Subscription", "ticks", |_ctx| {
            Ok(Box::pin(artemis_core::subscription::iter([Ok(
                artemis_core::ResolvedValue::new(Value::Int(1)),
            )])))
        })
        .sync_resolver("Subscription", "ticks", |ctx| {
            ctx.set_cache_hint(CacheHint::max_age_only(60));
            Ok(ctx.parent.clone())
        })
        .build()
        .expect("valid schema");

    // 1. Safe zero-cost no-op when CacheControlInstrumentation is NOT installed.
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ post { id stock } dynamicRoot }"),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(resp.headers.get("cache-control"), None);
    assert!(!resp.extensions.contains_key("cacheControl"));

    // 2. Installed on `execute_document`: dynamic hint overrides static hint via `overrides.data`.
    let cc_ext: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new().include_extension(true),
    ));
    let doc = artemis_parser::parse("{ dynamicRoot }").document;
    let resp = execute_document(
        &schema,
        &doc,
        &ExecutionRequest::new("").instrumentation(Arc::clone(&cc_ext)),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(
        resp.headers.get("cache-control"),
        Some("max-age=15, private")
    );
    let hints = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("hints");
    assert_eq!(
        hints[0].to_json_string(),
        r#"{"path":["dynamicRoot"],"maxAge":15,"scope":"PRIVATE"}"#
    );

    // 3. Unannotated leaf scalar calling `no_cache()` suppresses header when allow_zero_max_age=false
    //    and emits `max-age=0, public` when allow_zero_max_age=true.
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ post { id stock } }").instrumentation(Arc::clone(&cc_ext)),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(resp.headers.get("cache-control"), None);

    let cc_zero: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new()
            .allow_zero_max_age(true)
            .include_extension(true),
    ));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ post { id stock } }").instrumentation(Arc::clone(&cc_zero)),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(resp.headers.get("cache-control"), Some("max-age=0, public"));

    // 4. Mutations and subscriptions ignore dynamic cache hints and never emit Cache-Control.
    let resp = execute(
        &schema,
        ExecutionRequest::new("mutation { update }").instrumentation(Arc::clone(&cc_zero)),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(resp.headers.get("cache-control"), None);
    assert!(!resp.extensions.contains_key("cacheControl"));

    let mut sub = subscribe(
        &schema,
        ExecutionRequest::new("subscription { ticks }").instrumentation(cc_zero),
    )
    .await
    .expect("subscription stream");
    let event = sub.next().await.expect("one event");
    assert!(event.is_ok());
    assert_eq!(event.headers.get("cache-control"), None);
    assert!(!event.extensions.contains_key("cacheControl"));
}

#[tokio::test]
async fn incremental_defer_ignores_dynamic_cache_hints() {
    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl(
            r"
            type Query {
                fast: String! @cacheControl(maxAge: 60)
                deferred: String! @cacheControl(maxAge: 60)
            }
            ",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |ctx| {
            ctx.set_cache_hint(CacheHint::max_age_only(30));
            Ok(Value::from("a"))
        })
        .sync_resolver("Query", "deferred", |ctx| {
            ctx.set_cache_hint(CacheHint::max_age_only(10).scope(CacheControlScope::Private));
            Ok(Value::from("b"))
        })
        .build()
        .expect("valid schema");

    let cc = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new()
            .allow_zero_max_age(true)
            .include_extension(true),
    ));
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new("{ fast ... @defer { deferred } }").instrumentation(cc),
    )
    .await
    .expect("incremental stream");

    let mut count = 0;
    while let Some(p) = stream.next().await {
        count += 1;
        assert_eq!(p.headers.get("cache-control"), None);
        assert!(!p.extensions.contains_key("cacheControl"));
    }
    assert_eq!(count, 2);
}

/// Helper `FieldWrapper` that calls `set_cache_hint` either before or after
/// `next.resolve(ctx)` for a matching field name.
struct HintFieldWrapper {
    target_field: &'static str,
    hint: CacheHint,
    after_resolve: bool,
}

impl FieldWrapper for HintFieldWrapper {
    fn wraps_field(
        &self,
        _parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        field_def.name == self.target_field
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let hint = self.hint;
        if !self.after_resolve {
            ctx.resolve.set_cache_hint(hint);
            return next.resolve(ctx);
        }
        let data = ctx.resolve.data;
        let path = ctx.resolve.path;
        let headers = ctx.resolve.response_headers;
        let schema = ctx.resolve.schema;
        let parent = ctx.resolve.parent;
        let parent_type = ctx.resolve.parent_type;
        let field_def = ctx.resolve.field_def;
        let field_node = ctx.resolve.field_node;
        let field_nodes = ctx.resolve.field_nodes;
        let arguments = ctx.resolve.arguments;
        let variables = ctx.resolve.variables;
        let extensions = ctx.resolve.extensions;
        let local_context = ctx.resolve.local_context;
        let operation = ctx.resolve.operation;
        let fragments = ctx.resolve.fragments;
        let errors = ctx.resolve.errors;
        ResolveFuture::Pending(Box::pin(async move {
            let res = next.resolve(ctx).await;
            let post_ctx = artemis_core::ResolveContext {
                schema,
                parent,
                parent_type,
                field_def,
                field_node,
                field_nodes,
                arguments,
                variables,
                extensions,
                path,
                data,
                local_context,
                operation,
                fragments,
                errors,
                response_headers: headers,
            };
            post_ctx.set_cache_hint(hint);
            res
        }))
    }
}

impl Instrumentation for HintFieldWrapper {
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

/// Helper `FieldWrapper` that records an entity cache hint after `next.resolve(ctx).await`.
struct PostResolveEntityHintWrapper {
    response_name: &'static str,
    type_name: &'static str,
    hint: CacheHint,
}

impl FieldWrapper for PostResolveEntityHintWrapper {
    fn wraps_field(
        &self,
        _parent_type: &ObjectType,
        field_def: &FieldDef,
        _has_custom_resolver: bool,
        _depth: usize,
    ) -> bool {
        field_def.name == "_entities"
    }

    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let data = ctx.resolve.data;
        let headers = ctx.resolve.response_headers;
        let response_name = self.response_name;
        let type_name = self.type_name;
        let hint = self.hint;
        ResolveFuture::Pending(Box::pin(async move {
            let res = next.resolve(ctx).await;
            record_entity_cache_hint_for(data, headers, response_name, type_name, hint);
            res
        }))
    }
}

impl Instrumentation for PostResolveEntityHintWrapper {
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

#[tokio::test]
async fn untracked_execution_sharing_request_data_does_not_contaminate_active_query() {
    let schema = Arc::new(
        SchemaBuilder::new()
            .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
            .add_sdl(
                r"
                type Query {
                    pubField: String! @cacheControl(maxAge: 60, scope: PUBLIC)
                }
                type Mutation {
                    sideEffect: String!
                }
                ",
            )
            .sync_resolver("Mutation", "sideEffect", |ctx| {
                ctx.set_cache_hint(CacheHint::no_cache().scope(CacheControlScope::Private));
                Ok(Value::from("mutated"))
            })
            .build()
            .expect("valid schema"),
    );

    let schema_for_nested = Arc::clone(&schema);
    let outer_schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl(
            r"
            type Query {
                pubField: String! @cacheControl(maxAge: 60, scope: PUBLIC)
            }
            ",
        )
        .async_resolver("Query", "pubField", move |ctx| {
            let nested_schema = Arc::clone(&schema_for_nested);
            let shared_data = ctx.data.clone();
            async move {
                // Run an untracked mutation sharing the active query's `RequestData`.
                let mut mut_req = ExecutionRequest::new("mutation { sideEffect }");
                mut_req.data = shared_data;
                let mut_resp = execute(&nested_schema, mut_req).await;
                assert!(mut_resp.is_ok(), "{:?}", mut_resp.errors);
                Ok(Value::from("public-val"))
            }
        })
        .build()
        .expect("valid outer schema");

    let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new()
            .allow_zero_max_age(true)
            .include_extension(true),
    ));
    let resp = execute(
        &outer_schema,
        ExecutionRequest::new("{ pubField }").instrumentation(cc),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(
        resp.headers.get("cache-control"),
        Some("max-age=60, public"),
        "untracked mutation sharing RequestData must not contaminate active query's Cache-Control"
    );
}

#[tokio::test]
async fn outer_field_wrapper_post_await_set_cache_hint_is_not_lost() {
    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl(
            r"
            type Query {
                secret: String! @cacheControl(maxAge: 60, scope: PUBLIC)
            }
            ",
        )
        .sync_resolver("Query", "secret", |ctx| {
            ctx.set_cache_hint(CacheHint::max_age_only(30));
            Ok(Value::from("sensitive"))
        })
        .build()
        .expect("valid schema");

    let outer: Arc<dyn Instrumentation> = Arc::new(HintFieldWrapper {
        target_field: "secret",
        hint: CacheHint::no_cache().scope(CacheControlScope::Private),
        after_resolve: true,
    });
    let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new()
            .allow_zero_max_age(true)
            .include_extension(true),
    ));

    // Outer wrapper runs around CacheControlInstrumentation and calls `set_cache_hint`
    // AFTER `next.resolve(ctx).await` (when the resolver's earlier hint is already `Applied`).
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ secret }")
            .instrumentation(outer)
            .instrumentation(cc),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(
        resp.headers.get("cache-control"),
        Some("max-age=0, private"),
        "outer FieldWrapper post-await security hint must not be silently dropped"
    );
    let hints = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("hints");
    assert_eq!(
        hints.len(),
        1,
        "post-await restriction must not emit duplicate extension hints: {hints:?}"
    );
}

#[tokio::test]
async fn post_applied_entity_hint_is_not_lost() {
    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl(
            r"
            scalar _Any
            union _Entity = Product
            type Product @cacheControl(maxAge: 60, scope: PUBLIC) {
                id: ID!
            }
            type Query {
                _entities(representations: [_Any!]!): [_Entity]!
            }
            ",
        )
        .sync_resolver("Query", "_entities", |ctx| {
            record_entity_cache_hint_for(
                ctx.data,
                ctx.response_headers,
                "_entities",
                "Product",
                CacheHint::max_age_only(30),
            );
            Ok(Value::List(vec![Value::object([
                ("__typename", Value::from("Product")),
                ("id", Value::from("1")),
            ])]))
        })
        .build()
        .expect("valid schema");

    let outer: Arc<dyn Instrumentation> = Arc::new(PostResolveEntityHintWrapper {
        response_name: "_entities",
        type_name: "Product",
        hint: CacheHint::no_cache().scope(CacheControlScope::Private),
    });
    let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new()
            .allow_zero_max_age(true)
            .include_extension(true),
    ));

    let resp = execute(
        &schema,
        ExecutionRequest::new(
            r#"{ _entities(representations: [{ __typename: "Product", id: "1" }]) { ... on Product { id } } }"#,
        )
        .instrumentation(outer)
        .instrumentation(cc),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(
        resp.headers.get("cache-control"),
        Some("max-age=0, private"),
        "post-Applied entity cache hint must not be silently dropped"
    );
}

#[tokio::test]
async fn inner_field_wrapper_overrides_default_resolved_concrete_field_without_duplicates() {
    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl(
            r"
            type Query {
                item: String! @cacheControl(maxAge: 10, scope: PRIVATE)
            }
            ",
        )
        .build()
        .expect("valid schema");

    let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new().include_extension(true),
    ));
    let inner: Arc<dyn Instrumentation> = Arc::new(HintFieldWrapper {
        target_field: "item",
        hint: CacheHint::new()
            .max_age(60)
            .scope(CacheControlScope::Public),
        after_resolve: false,
    });

    // Default-resolved field (`!has_custom_resolver`) with an inner FieldWrapper
    // raising maxAge (10 -> 60) and relaxing scope (PRIVATE -> PUBLIC).
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ item }")
            .root_value(Value::object([("item", Value::from("hello"))]))
            .instrumentation(cc)
            .instrumentation(inner),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(
        resp.headers.get("cache-control"),
        Some("max-age=60, public"),
        "inner FieldWrapper on default-resolved concrete field must be able to raise maxAge and relax scope"
    );
    let hints: Vec<String> = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("hints")
        .iter()
        .map(Value::to_json_string)
        .collect();
    assert_eq!(
        hints,
        vec![r#"{"path":["item"],"maxAge":60,"scope":"PUBLIC"}"#],
        "must emit exactly one extension hint for path [\"item\"]"
    );

    // Same default-resolved concrete field with an ASYNC inner FieldWrapper calling
    // `set_cache_hint` AFTER `next.resolve(ctx).await`.
    let inner_async: Arc<dyn Instrumentation> = Arc::new(HintFieldWrapper {
        target_field: "item",
        hint: CacheHint::new()
            .max_age(90)
            .scope(CacheControlScope::Public),
        after_resolve: true,
    });
    let resp_async = execute(
        &schema,
        ExecutionRequest::new("{ item }")
            .root_value(Value::object([("item", Value::from("hello"))]))
            .instrumentation(Arc::new(CacheControlInstrumentation::with_options(
                CacheControlOptions::new().include_extension(true),
            )))
            .instrumentation(inner_async),
    )
    .await;
    assert!(resp_async.is_ok(), "{:?}", resp_async.errors);
    assert_eq!(
        resp_async.headers.get("cache-control"),
        Some("max-age=90, public"),
        "async inner FieldWrapper on default-resolved concrete field must be able to override post-await"
    );
    let hints_async: Vec<String> = resp_async
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("hints")
        .iter()
        .map(Value::to_json_string)
        .collect();
    assert_eq!(
        hints_async,
        vec![r#"{"path":["item"],"maxAge":90,"scope":"PUBLIC"}"#],
        "async inner override must emit exactly one extension hint for path [\"item\"]"
    );
}

#[tokio::test]
async fn inner_field_wrapper_overrides_default_resolved_abstract_field_without_duplicates() {
    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl(
            r"
            interface Node { id: ID! }
            type SecretNode implements Node @cacheControl(maxAge: 10, scope: PRIVATE) {
                id: ID!
            }
            type Query {
                node: Node
            }
            ",
        )
        .build()
        .expect("valid schema");

    let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new().include_extension(true),
    ));
    let inner: Arc<dyn Instrumentation> = Arc::new(HintFieldWrapper {
        target_field: "node",
        hint: CacheHint::new()
            .max_age(60)
            .scope(CacheControlScope::Public),
        after_resolve: false,
    });

    // Default-resolved abstract field (`!has_custom_resolver`) with an inner FieldWrapper
    // raising maxAge (10 -> 60) and relaxing scope (PRIVATE -> PUBLIC).
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ node { id } }")
            .root_value(Value::object([(
                "node",
                Value::object([
                    ("__typename", Value::from("SecretNode")),
                    ("id", Value::from("1")),
                ]),
            )]))
            .instrumentation(cc)
            .instrumentation(inner),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(
        resp.headers.get("cache-control"),
        Some("max-age=60, public"),
        "inner FieldWrapper on default-resolved abstract field must be able to raise maxAge and relax scope"
    );
    let hints: Vec<String> = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("hints")
        .iter()
        .map(Value::to_json_string)
        .collect();
    assert_eq!(
        hints,
        vec![r#"{"path":["node"],"maxAge":60,"scope":"PUBLIC"}"#],
        "must emit exactly one extension hint for path [\"node\"]"
    );
}

#[tokio::test]
async fn outer_post_await_hint_on_abstract_list_tightens_every_item_hint() {
    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl(
            r"
            interface Node { id: ID! }
            type PublicNode implements Node @cacheControl(maxAge: 60, scope: PUBLIC) {
                id: ID!
            }
            type Query {
                nodes: [Node!]!
            }
            ",
        )
        .build()
        .expect("valid schema");

    let node = |id: &'static str| {
        Value::object([
            ("__typename", Value::from("PublicNode")),
            ("id", Value::from(id)),
        ])
    };
    let outer: Arc<dyn Instrumentation> = Arc::new(HintFieldWrapper {
        target_field: "nodes",
        hint: CacheHint::max_age_only(5).scope(CacheControlScope::Private),
        after_resolve: true,
    });
    let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new().include_extension(true),
    ));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ nodes { id } }")
            .root_value(Value::object([(
                "nodes",
                Value::List(vec![node("1"), node("2")]),
            )]))
            .instrumentation(outer)
            .instrumentation(cc),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(
        resp.headers.get("cache-control"),
        Some("max-age=5, private")
    );
    let hints: Vec<String> = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("hints")
        .iter()
        .map(Value::to_json_string)
        .collect();
    assert_eq!(
        hints,
        vec![
            r#"{"path":["nodes",0],"maxAge":5,"scope":"PRIVATE"}"#,
            r#"{"path":["nodes",1],"maxAge":5,"scope":"PRIVATE"}"#,
        ],
        "a late hint applies to every resolved item, with no extra field-level entry"
    );
}

/// `(Cache-Control header, extensions.cacheControl.hints as JSON)` of `query`.
async fn header_and_hints(
    schema: &artemis_core::Schema,
    query: &str,
    root_value: Value,
    outer: Vec<Arc<dyn Instrumentation>>,
) -> (Option<String>, Vec<String>) {
    let mut request = ExecutionRequest::new(query).root_value(root_value);
    for inst in outer {
        request = request.instrumentation(inst);
    }
    let cc: Arc<dyn Instrumentation> = Arc::new(CacheControlInstrumentation::with_options(
        CacheControlOptions::new().include_extension(true),
    ));
    let resp = execute(schema, request.instrumentation(cc)).await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let hints = resp
        .extensions
        .get("cacheControl")
        .and_then(Value::as_object)
        .and_then(|o| o.get("hints"))
        .and_then(Value::as_list)
        .expect("hints")
        .iter()
        .map(Value::to_json_string)
        .collect();
    (resp.headers.get("cache-control").map(str::to_owned), hints)
}

#[tokio::test]
async fn repeated_post_await_hints_are_last_write_wins_but_never_relax_recorded_policy() {
    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl("type Query { secret: String! @cacheControl(maxAge: 60, scope: PUBLIC) }")
        .sync_resolver("Query", "secret", |ctx| {
            ctx.set_cache_hint(CacheHint::max_age_only(30));
            Ok(Value::from("sensitive"))
        })
        .build()
        .expect("valid schema");
    let late = |hint| -> Arc<dyn Instrumentation> {
        Arc::new(HintFieldWrapper {
            target_field: "secret",
            hint,
            after_resolve: true,
        })
    };

    // The first instrumentation is outermost, so it writes last.
    let (header, hints) = header_and_hints(
        &schema,
        "{ secret }",
        Value::Null,
        vec![
            late(CacheHint::max_age_only(20)),
            late(CacheHint::private().max_age(5)),
        ],
    )
    .await;
    assert_eq!(header.as_deref(), Some("max-age=20, private"));
    assert_eq!(
        hints,
        [r#"{"path":["secret"],"maxAge":20,"scope":"PRIVATE"}"#]
    );

    let (header, hints) = header_and_hints(
        &schema,
        "{ secret }",
        Value::Null,
        vec![late(CacheHint::public().max_age(3600))],
    )
    .await;
    assert_eq!(header.as_deref(), Some("max-age=30, public"));
    assert_eq!(
        hints,
        [r#"{"path":["secret"],"maxAge":30,"scope":"PUBLIC"}"#]
    );
}

#[tokio::test]
async fn mixed_entity_batch_folds_every_post_applied_and_unmatched_hint() {
    let schema = SchemaBuilder::new()
        .add_sdl(CACHE_CONTROL_DIRECTIVE_SDL)
        .add_sdl(
            r"
            scalar _Any
            union _Entity = Product | User
            type Product @cacheControl(maxAge: 60) { id: ID! }
            type User @cacheControl(maxAge: 90) { id: ID! }
            type Query { _entities(representations: [_Any!]!): [_Entity]! }
            ",
        )
        .sync_resolver("Query", "_entities", |ctx| {
            record_entity_cache_hint_for(
                ctx.data,
                ctx.response_headers,
                "_entities",
                "Product",
                CacheHint::max_age_only(50),
            );
            let entity = |ty: &'static str| {
                Value::object([("__typename", Value::from(ty)), ("id", Value::from("1"))])
            };
            Ok(Value::List(vec![
                entity("Product"),
                entity("User"),
                entity("Product"),
            ]))
        })
        .build()
        .expect("valid schema");
    let late = |type_name, hint| -> Arc<dyn Instrumentation> {
        Arc::new(PostResolveEntityHintWrapper {
            response_name: "_entities",
            type_name,
            hint,
        })
    };

    // `Product` is re-opened twice after both its items applied it; the looser
    // last write must not undo the stricter one. `Missing` matches no item.
    let (header, hints) = header_and_hints(
        &schema,
        r#"{ _entities(representations: [
            { __typename: "Product", id: "1" }
            { __typename: "User", id: "1" }
            { __typename: "Product", id: "1" }
        ]) { __typename } }"#,
        Value::Null,
        vec![
            late("Product", CacheHint::public().max_age(40)),
            late("Product", CacheHint::private().max_age(20)),
            late("Missing", CacheHint::max_age_only(10)),
        ],
    )
    .await;
    assert_eq!(header.as_deref(), Some("max-age=10, private"));
    assert_eq!(
        hints,
        [
            r#"{"path":["_entities",0],"maxAge":50}"#,
            r#"{"path":["_entities",1],"maxAge":90}"#,
            r#"{"path":["_entities",2],"maxAge":50}"#,
            r#"{"path":["_entities"],"maxAge":10,"scope":"PRIVATE"}"#,
        ],
        "late entity hints share one batch-level entry"
    );
}
