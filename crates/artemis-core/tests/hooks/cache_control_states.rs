//! Regression tests for `CacheControlInstrumentation` lifecycle and header merging.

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
