//! Path-independent publisher terminal emission & `OwnedRequestHooks` lifecycle
//! tests (`spec/Publisher.tla`). Compiled and executed once rather than under
//! both `fast_path` and `on_general`.

use std::pin::Pin;
use std::sync::Arc;

use artemis_core::incremental::item_stream;
use artemis_core::{ExecutionRequest, SchemaBuilder, Stream, Value, execute_incremental};

use crate::common::{
    CatchUnwindFuture, RequestHookRecorder, YieldOnce, assert_incremental_well_formed,
};

/// Regression test for `spec/Publisher.tla` (`NoCancelAfterLastPayload` /
/// `HooksEndedWhenLastReceived` on `InitialComplete`):
/// when an incremental query finishes completely in the initial payload
/// (e.g. `@defer` on a null parent, or `@stream(initialCount: ...)` where all
/// items fit in the initial result) and the consumer stops on `is_last()` and
/// drops `ResponseStream` without polling again for `None`, `on_request_end`
/// must have run (NOT `on_request_cancelled`).
#[tokio::test]
async fn dropping_stream_after_initial_complete_runs_on_request_end() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Child { name: String } type Query { child: Child items: [Int!]! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "child", |_| Ok(Value::Null))
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![Value::Int(1), Value::Int(2)]))
        })
        .build()
        .unwrap();

    for (label, query, expected_json) in [
        (
            "defer_on_null_parent",
            "{ child { ... @defer { name } } }",
            r#"{"data":{"child":null}}"#,
        ),
        (
            "stream_fits_in_initial_count",
            "{ items @stream(initialCount: 5) }",
            r#"{"data":{"items":[1,2]}}"#,
        ),
    ] {
        let rec = RequestHookRecorder::new();
        let req = ExecutionRequest::new(query).instrumentation(rec.clone());
        let mut stream = execute_incremental(&schema, req).await.unwrap();
        let first = stream.next().await.expect("initial complete payload");
        assert!(first.is_last(), "{label}: single payload must be is_last()");
        assert_eq!(first.to_json_string(), expected_json, "{label}");
        // Drop immediately without polling a second time for `None`.
        drop(stream);

        assert_eq!(
            rec.events(),
            ["req:start", "exec:start", "exec:end", "req:end"],
            "{label}: dropping after InitialComplete must end request cleanly, not cancel"
        );
        assert_eq!(rec.end_had_response(), [false], "{label}");
    }
}

/// Regression test for `spec/Publisher.tla` (`NoCancelAfterLastPayload` /
/// `HooksEndedWhenLastReceived` on `LastPayload`):
/// when a multi-payload `@defer` or `@stream` response yields its terminal
/// payload (`hasNext: false` / `is_last()`) and the consumer breaks and drops
/// `ResponseStream` without polling one extra time for `None`, `on_request_end`
/// must already have run (NOT `on_request_cancelled`).
#[tokio::test]
async fn dropping_stream_after_last_payload_runs_on_request_end() {
    use artemis_core::subscription;

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! slow: String! items: [Int!]! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("now")))
        .async_resolver("Query", "slow", |_| async {
            YieldOnce(false).await;
            Ok(Value::from("later"))
        })
        .sync_list_stream("Query", "items", |_| {
            Ok(item_stream(subscription::iter([
                Ok(Value::Int(1)),
                Ok(Value::Int(2)),
            ])))
        })
        .build()
        .unwrap();

    for (label, query) in [
        ("defer", r#"{ fast ... @defer(label: "d") { slow } }"#),
        ("stream", "{ items @stream(initialCount: 0) }"),
    ] {
        let rec = RequestHookRecorder::new();
        let req = ExecutionRequest::new(query).instrumentation(rec.clone());
        let mut stream = execute_incremental(&schema, req).await.unwrap();

        let mut out = Vec::new();
        while let Some(payload) = stream.next().await {
            let last = payload.is_last();
            out.push(payload.to_json_string());
            if last {
                break;
            }
        }
        // Drop right after `hasNext: false` without polling again for `None`.
        drop(stream);

        assert_incremental_well_formed(&out);
        assert!(
            out.len() >= 2,
            "{label}: expected multiple payloads: {out:?}"
        );
        let events = rec.events();
        assert_eq!(
            events.iter().filter(|e| **e == "req:end").count(),
            1,
            "{label}: expected on_request_end once, got {events:?}"
        );
        assert_eq!(
            events.iter().filter(|e| **e == "req:cancelled").count(),
            0,
            "{label}: must not fire on_request_cancelled after hasNext: false, got {events:?}"
        );
        assert_eq!(
            events.last().copied(),
            Some("req:end"),
            "{label}: on_request_end must run after all execute hooks, got {events:?}"
        );
        assert_eq!(rec.end_had_response(), [false], "{label}");
    }
}

/// Dropping before the terminal payload still cancels request hooks, and
/// polling again after the terminal payload returns `None` without closing
/// hooks a second time.
#[tokio::test]
async fn early_drop_cancels_and_extra_poll_after_last_payload_is_none() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! slow: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("now")))
        .async_resolver("Query", "slow", |_| async {
            YieldOnce(false).await;
            Ok(Value::from("later"))
        })
        .build()
        .unwrap();
    let query = r#"{ fast ... @defer(label: "d") { slow } }"#;

    // 1. Drop before first poll -> on_request_cancelled.
    let rec = RequestHookRecorder::new();
    let stream = execute_incremental(
        &schema,
        ExecutionRequest::new(query).instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    drop(stream);
    assert_eq!(rec.events(), ["req:start", "req:cancelled"]);

    // 2. Drop after `hasNext: true` initial payload -> on_request_cancelled.
    let rec = RequestHookRecorder::new();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new(query).instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    let initial = stream.next().await.expect("initial");
    assert!(!initial.is_last());
    drop(stream);
    assert_eq!(
        rec.events(),
        ["req:start", "exec:start", "exec:end", "req:cancelled"]
    );

    // 3. Poll through `hasNext: false` and extra `None` polls -> single `req:end`, fused `None`.
    let rec = RequestHookRecorder::new();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new(query).instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    let p1 = stream.next().await.expect("initial");
    assert!(!p1.is_last());
    let p2 = stream.next().await.expect("last");
    assert!(p2.is_last());
    // Hooks already ended when the terminal payload was delivered.
    assert_eq!(
        rec.events(),
        [
            "req:start",
            "exec:start",
            "exec:end",
            "exec:start",
            "exec:end",
            "req:end"
        ]
    );
    assert!(stream.next().await.is_none());
    assert!(stream.is_finished());
    assert!(stream.next().await.is_none());
    drop(stream);
    assert_eq!(
        rec.events(),
        [
            "req:start",
            "exec:start",
            "exec:end",
            "exec:start",
            "exec:end",
            "req:end"
        ]
    );
}

/// A panic inside a deferred resolver cancels execute and request hooks in
/// inner-to-outer order and leaves the `ResponseStream` fused (`None`).
#[tokio::test]
async fn panic_during_deferred_execution_cancels_hooks_and_fuses_stream() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! boom: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("now")))
        .async_resolver("Query", "boom", |_| async {
            YieldOnce(false).await;
            panic!("deferred resolver panic");
        })
        .build()
        .unwrap();

    let rec = RequestHookRecorder::new();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new("{ fast ... @defer { boom } }").instrumentation(rec.clone()),
    )
    .await
    .unwrap();

    let first = stream.next().await.expect("initial");
    assert!(!first.is_last());

    // Drive the second poll under `catch_unwind`; the resolver panics after yielding once.
    let res = CatchUnwindFuture(std::future::poll_fn(|cx| {
        Pin::new(&mut stream).poll_next(cx)
    }))
    .await;
    assert!(res.is_err(), "deferred resolver panic must propagate");
    assert_eq!(
        rec.events(),
        [
            "req:start",
            "exec:start",
            "exec:end",
            "exec:start",
            "exec:cancelled",
            "req:cancelled",
        ]
    );
    assert!(stream.is_finished());
    assert!(stream.next().await.is_none());
}

/// If the consumer itself panics after reading the terminal `hasNext: false`
/// payload while still holding `ResponseStream`, dropping the completed stream
/// during unwinding (`PublisherEvent::Panic` on `PublisherPhase::Completed`)
/// must stay `Completed` without panicking or firing `on_request_cancelled`.
#[test]
fn consumer_panic_after_last_payload_does_not_abort_or_cancel_hooks() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! slow: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("now")))
        .sync_resolver("Query", "slow", |_| Ok(Value::from("later")))
        .build()
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let rec = RequestHookRecorder::new();
    let rec_clone = Arc::clone(&rec);

    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(async move {
            let mut stream = execute_incremental(
                &schema,
                ExecutionRequest::new("{ fast ... @defer { slow } }").instrumentation(rec_clone),
            )
            .await
            .unwrap();
            let first = stream.next().await.expect("initial");
            assert!(!first.is_last());
            let last = stream.next().await.expect("last");
            assert!(last.is_last());
            panic!("consumer panic while still holding completed stream");
        });
    }));
    assert!(
        res.is_err(),
        "consumer panic propagates cleanly without abort"
    );
    assert_eq!(
        rec.events(),
        [
            "req:start",
            "exec:start",
            "exec:end",
            "exec:start",
            "exec:end",
            "req:end",
        ]
    );
}
