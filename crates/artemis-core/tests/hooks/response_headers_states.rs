//! Regression tests for `ResponseHeaders` / `ResponseHeaderSink` state machine.

use std::sync::Arc;

use artemis_core::{
    CACHE_CONTROL_DIRECTIVE_SDL, CacheControlInstrumentation, ExecutionRequest, Instrumentation,
    ResponseHeaders, SchemaBuilder, Value, execute_incremental,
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
