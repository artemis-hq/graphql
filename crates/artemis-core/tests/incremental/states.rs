//! Regression tests for the incremental publisher's lifecycle bugs found by
//! `spec/Publisher.tla` (I-1 to I-5; `spec/README.md` has the traces).
//!
//! Each test drives the real executor through the order of completions of
//! the model's counterexample. "Slow" fields yield once before resolving,
//! so they finish one poll after the fields that resolve at once; no timer
//! is involved.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use super::incremental_support::execute_incremental;
use artemis_core::incremental::{ItemStream, item_stream};
use artemis_core::{ExecutionRequest, FieldError, SchemaBuilder, Stream, Value};

/// Pending once (waking itself), then ready: a field that resolves one poll
/// later than its synchronous siblings.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

async fn payloads(schema: &artemis_core::Schema, query: &str) -> Vec<String> {
    let mut stream = execute_incremental(schema, ExecutionRequest::new(query))
        .await
        .expect("an incremental response");
    let mut out = Vec::new();
    while let Some(payload) = stream.next().await {
        out.push(payload.to_json_string());
    }
    out
}

/// Every `pending` id gets exactly one `completed`, and nothing refers to
/// an id after its `completed`.
fn assert_well_formed(payloads: &[String]) {
    let mut announced = Vec::new();
    let mut completed = Vec::new();
    for (n, payload) in payloads.iter().enumerate() {
        let value = Value::from_json(payload).expect("JSON");
        let obj = value.as_object().expect("object");
        let ids = |key: &str| -> Vec<String> {
            obj.get(key)
                .and_then(Value::as_list)
                .map(|entries| {
                    entries
                        .iter()
                        .map(|e| {
                            e.as_object()
                                .unwrap()
                                .get("id")
                                .unwrap()
                                .as_str()
                                .unwrap()
                                .to_owned()
                        })
                        .collect()
                })
                .unwrap_or_default()
        };
        for id in ids("pending") {
            assert!(
                !announced.contains(&id),
                "{id} announced twice: {payloads:?}"
            );
            announced.push(id);
        }
        for id in ids("incremental") {
            assert!(
                announced.contains(&id),
                "{id} used before pending: {payloads:?}"
            );
            assert!(
                !completed.contains(&id),
                "{id} used after completed: {payloads:?}"
            );
        }
        for id in ids("completed") {
            assert!(
                announced.contains(&id),
                "{id} completed before pending: {payloads:?}"
            );
            assert!(
                !completed.contains(&id),
                "{id} completed twice: {payloads:?}"
            );
            completed.push(id);
        }
        let last = n + 1 == payloads.len();
        assert_eq!(
            obj.get("hasNext").and_then(Value::as_bool),
            Some(!last),
            "hasNext of payload {n}: {payloads:?}"
        );
    }
    announced.sort();
    completed.sort();
    assert_eq!(
        announced, completed,
        "every announced id completes: {payloads:?}"
    );
}

/// I-1 (`NoPanic`). `gB = {F, F2}` fails in the same poll in which `gA`
/// completes `P` and releases `F`: `F` fails, which cancels its other
/// grouped field set `gC` after it was queued to start. The publisher
/// panicked ("a started group has its record").
#[tokio::test]
async fn a_group_cancelled_in_the_poll_that_started_it_is_not_run() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String b: String! c: String }")
        .incremental_delivery(true)
        .sync_resolver("Query", "a", |_| Ok(Value::from("a")))
        .sync_resolver("Query", "b", |_| Err(FieldError::new("bad")))
        .sync_resolver("Query", "c", |_| Ok(Value::from("c")))
        .build()
        .unwrap();
    let result = payloads(
        &schema,
        r#"{ ... @defer(label: "P") { a ... @defer(label: "F") { b c } } ... @defer(label: "F2") { b } }"#,
    )
    .await;
    assert_well_formed(&result);
    assert_eq!(
        result,
        [
            r#"{"data":{},"pending":[{"id":"0","path":[],"label":"P"},{"id":"1","path":[],"label":"F2"}],"hasNext":true}"#,
            r#"{"pending":[{"id":"2","path":[],"label":"F"}],"incremental":[{"id":"0","data":{"a":"a"}}],"completed":[{"id":"0"},{"id":"2","errors":[{"message":"bad","locations":[{"line":1,"column":55}],"path":["b"]}]},{"id":"1","errors":[{"message":"bad","locations":[{"line":1,"column":55}],"path":["b"]}]}],"hasNext":false}"#,
        ]
    );
}

/// An async list that never ends and records being dropped.
fn endless(dropped: Arc<AtomicBool>) -> ItemStream {
    struct Endless(Arc<AtomicBool>);
    impl Stream for Endless {
        type Item = Result<Value, FieldError>;
        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }
    impl Drop for Endless {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    item_stream(Endless(dropped))
}

/// I-2 (`EveryAnnouncedCompletes`). The stream `s` is found in `gL = {A,
/// B}` and announced when `A` completes; `B` then fails (`bad`). As is, the
/// failure cancelled the announced stream: it never got its `completed`
/// and the response ended with it pending. A stream that was announced
/// belongs to the data already delivered (under `A`), so it runs on.
#[tokio::test]
async fn an_announced_stream_outlives_the_failure_of_a_sibling_parent() {
    let dropped = Arc::new(AtomicBool::new(false));
    let source_dropped = Arc::clone(&dropped);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { list: [Int] bad: String! }")
        .incremental_delivery(true)
        .sync_list_stream("Query", "list", move |_| {
            Ok(endless(Arc::clone(&source_dropped)))
        })
        .async_resolver("Query", "bad", |_| async {
            YieldOnce(false).await;
            Err(FieldError::new("bad"))
        })
        .build()
        .unwrap();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new(
            r#"{ ... @defer(label: "A") { list @stream } ... @defer(label: "B") { list @stream bad } }"#,
        ),
    )
    .await
    .unwrap();
    let mut out = Vec::new();
    for _ in 0..2 {
        out.push(stream.next().await.unwrap().to_json_string());
    }
    assert_eq!(
        out,
        [
            r#"{"data":{},"pending":[{"id":"0","path":[],"label":"A"},{"id":"1","path":[],"label":"B"}],"hasNext":true}"#,
            r#"{"pending":[{"id":"2","path":["list"]}],"incremental":[{"id":"0","data":{"list":[]}}],"completed":[{"id":"0"},{"id":"1","errors":[{"message":"bad","locations":[{"line":1,"column":81}],"path":["bad"]}]}],"hasNext":true}"#,
        ]
    );
    // The stream is still pending: no further payload until its source
    // produces, and its source is alive.
    assert!(!dropped.load(Ordering::SeqCst));
    let waker = std::task::Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
    drop(stream);
    assert!(dropped.load(Ordering::SeqCst));
}

/// I-3 (`NoDataAfterCompleted`). `gB = {F1, F2}` is delivered when `F1`
/// completes, after `F2` (the fragment with the longer path) failed. As
/// is, the data went under `F2`'s id, after its `completed`; it belongs
/// under `F1` with a `subPath`.
#[tokio::test]
async fn shared_data_is_not_delivered_under_a_completed_fragment() {
    let schema = SchemaBuilder::new()
        .add_sdl("type A { x: String b: String c: String! } type Query { a: A }")
        .incremental_delivery(true)
        .sync_resolver("Query", "a", |_| {
            Ok(Value::object([("x", Value::from("x"))]))
        })
        .async_resolver("A", "b", |_| async {
            YieldOnce(false).await;
            Ok(Value::from("b"))
        })
        .build()
        .unwrap();
    let result = payloads(
        &schema,
        r#"{ a { x } ... @defer(label: "F1") { a { b } } a { ... @defer(label: "F2") { b c } } }"#,
    )
    .await;
    assert_well_formed(&result);
    assert_eq!(
        result,
        [
            r#"{"data":{"a":{"x":"x"}},"pending":[{"id":"0","path":[],"label":"F1"},{"id":"1","path":["a"],"label":"F2"}],"hasNext":true}"#,
            r#"{"completed":[{"id":"1","errors":[{"message":"Cannot return null for non-nullable field A.c.","locations":[{"line":1,"column":79}],"path":["a","c"]}]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","data":{"b":"b"},"subPath":["a"]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

/// I-4 (`ParentFirst`). `F` is nested in `P`, and `F`'s fields come before
/// `P`'s own in the document. As is, `F` was treated like a fragment whose
/// parent has no fields: announced with `P` in the initial payload and
/// delivered before it.
#[tokio::test]
async fn a_nested_fragment_listed_first_still_waits_for_its_parent() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String b: String }")
        .incremental_delivery(true)
        .async_resolver("Query", "a", |_| async {
            YieldOnce(false).await;
            Ok(Value::from("a"))
        })
        .sync_resolver("Query", "b", |_| Ok(Value::from("b")))
        .build()
        .unwrap();
    let result = payloads(
        &schema,
        r#"{ ... @defer(label: "P") { ... @defer(label: "F") { b } a } }"#,
    )
    .await;
    assert_well_formed(&result);
    assert_eq!(
        result,
        [
            r#"{"data":{},"pending":[{"id":"0","path":[],"label":"P"}],"hasNext":true}"#,
            r#"{"pending":[{"id":"1","path":[],"label":"F"}],"incremental":[{"id":"0","data":{"a":"a"}},{"id":"1","data":{"b":"b"}}],"completed":[{"id":"0"},{"id":"1"}],"hasNext":false}"#,
        ]
    );
}

/// I-4, the failure side: a nested fragment of a fragment that fails is
/// never announced (as is, the promoted `F` was delivered although its
/// parent failed).
#[tokio::test]
async fn a_nested_fragment_listed_first_is_cancelled_with_its_parent() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String! b: String }")
        .incremental_delivery(true)
        .async_resolver("Query", "a", |_| async {
            YieldOnce(false).await;
            Err(FieldError::new("bad"))
        })
        .sync_resolver("Query", "b", |_| Ok(Value::from("b")))
        .build()
        .unwrap();
    let result = payloads(
        &schema,
        r#"{ ... @defer(label: "P") { ... @defer(label: "F") { b } a } }"#,
    )
    .await;
    assert_well_formed(&result);
    assert_eq!(
        result,
        [
            r#"{"data":{},"pending":[{"id":"0","path":[],"label":"P"}],"hasNext":true}"#,
            r#"{"completed":[{"id":"0","errors":[{"message":"bad","locations":[{"line":1,"column":57}],"path":["a"]}]}],"hasNext":false}"#,
        ]
    );
}

/// I-5 (`FailureReported`). `gB = {F, F2}` fails before `P` completes, while
/// `F` (nested in `P`) is not announced yet. As is, `F` vanished. graphql-js
/// ("Announces a nested fragment before completing its shared failure")
/// announces it when `P` completes and completes it with the errors.
#[tokio::test]
async fn a_fragment_that_failed_before_it_was_announced_reports_the_failure() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String b: String! c: String }")
        .incremental_delivery(true)
        .async_resolver("Query", "a", |_| async {
            YieldOnce(false).await;
            Ok(Value::from("a"))
        })
        .sync_resolver("Query", "b", |_| Err(FieldError::new("bad")))
        .sync_resolver("Query", "c", |_| Ok(Value::from("c")))
        .build()
        .unwrap();
    let result = payloads(
        &schema,
        r#"{ ... @defer(label: "P") { a ... @defer(label: "F") { b c } } ... @defer(label: "F2") { b } }"#,
    )
    .await;
    assert_well_formed(&result);
    assert_eq!(
        result,
        [
            r#"{"data":{},"pending":[{"id":"0","path":[],"label":"P"},{"id":"1","path":[],"label":"F2"}],"hasNext":true}"#,
            r#"{"completed":[{"id":"1","errors":[{"message":"bad","locations":[{"line":1,"column":55}],"path":["b"]}]}],"hasNext":true}"#,
            r#"{"pending":[{"id":"2","path":[],"label":"F"}],"incremental":[{"id":"0","data":{"a":"a"}}],"completed":[{"id":"0"},{"id":"2","errors":[{"message":"bad","locations":[{"line":1,"column":55}],"path":["b"]}]}],"hasNext":false}"#,
        ]
    );
}

/// Instrumentation over a cancelled unit (`CancelledHoldsNothing` in
/// `spec/Publisher.tla`, and the `ExecuteHooks` contract): `F` and `G` share
/// the grouped field set running `forever`, which never resolves. Each
/// fragment fails through its own non-null field, so the shared set owes
/// output to no one and is cancelled while running: its resolver future is
/// dropped before the response ends, and every unit's `on_execute_start` is
/// followed by exactly one `on_execute_end` or `on_execute_cancelled`.
#[tokio::test]
async fn a_running_group_cancelled_by_failures_closes_its_hooks() {
    use artemis_core::{ExecutionInfo, ExecutionResponse, Instrumentation};
    use std::sync::atomic::AtomicUsize;

    #[derive(Default)]
    struct Count {
        starts: AtomicUsize,
        ends: AtomicUsize,
        cancelled: AtomicUsize,
    }
    impl Instrumentation for Count {
        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.starts.fetch_add(1, Ordering::SeqCst);
        }
        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.ends.fetch_add(1, Ordering::SeqCst);
        }
        fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
            self.cancelled.fetch_add(1, Ordering::SeqCst);
        }
    }
    struct Guard(Arc<AtomicBool>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let dropped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&dropped);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { bad: String! bad2: String! forever: String }")
        .incremental_delivery(true)
        .sync_resolver("Query", "bad", |_| Err(FieldError::new("bad")))
        .async_resolver("Query", "bad2", |_| async {
            YieldOnce(false).await;
            Err(FieldError::new("bad2"))
        })
        .async_resolver("Query", "forever", move |_| {
            let guard = Guard(Arc::clone(&flag));
            async move {
                let _guard = guard;
                std::future::pending::<()>().await;
                Ok(Value::Null)
            }
        })
        .build()
        .unwrap();
    let count = Arc::new(Count::default());
    let mut request = ExecutionRequest::new(
        r#"{ ... @defer(label: "F") { bad forever } ... @defer(label: "G") { forever bad2 } }"#,
    );
    request.instrumentations.push(count.clone());
    let mut stream = execute_incremental(&schema, request).await.unwrap();
    let mut out = Vec::new();
    while let Some(payload) = stream.next().await {
        out.push(payload.to_json_string());
    }
    assert_well_formed(&out);
    assert!(
        out.last().unwrap().contains(r#""message":"bad2""#),
        "{out:?}"
    );
    assert!(
        dropped.load(Ordering::SeqCst),
        "the cancelled unit's future is dropped"
    );
    // initial result, {F}, {G} end; {F, G} is cancelled.
    assert_eq!(count.starts.load(Ordering::SeqCst), 4);
    assert_eq!(count.ends.load(Ordering::SeqCst), 3);
    assert_eq!(count.cancelled.load(Ordering::SeqCst), 1);
    drop(stream);
    assert_eq!(
        count.cancelled.load(Ordering::SeqCst),
        1,
        "no second close on drop"
    );
}

// ---------------------------------------------------------------------------
// Stream batch handoff across `wrap_execute` `.await`
// (`spec/StreamBatchHandoff.tla`, `src/incremental/exec.rs`)
// ---------------------------------------------------------------------------

/// Polls an inner future once. If it returns `Poll::Pending`, drops it
/// immediately and returns `None`; if it completes on the first poll, returns
/// `Some(output)`.
struct PollOnceOrCancel<F>(Option<F>);

impl<F: Future + Unpin> Future for PollOnceOrCancel<F> {
    type Output = Option<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut fut = self.0.take().expect("polled after completion");
        match Pin::new(&mut fut).poll(cx) {
            Poll::Ready(out) => Poll::Ready(Some(out)),
            Poll::Pending => {
                drop(fut);
                Poll::Ready(None)
            }
        }
    }
}

/// Polls an inner future under `std::panic::catch_unwind`, turning a panic
/// unwind into `Err(())`.
struct CatchUnwindFuture<F>(F);

impl<F: Future + Unpin> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, ()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            Pin::new(&mut self.0).poll(cx)
        }));
        match res {
            Ok(Poll::Ready(out)) => Poll::Ready(Ok(out)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(_) => Poll::Ready(Err(())),
        }
    }
}

/// Regression test for `StreamBatchHandoffAsIs` (`NoPanic` violation):
/// an async `wrap_execute` hook polls `next.run(ctx)` once on a pending async
/// `@stream` batch (past taking `StreamRecord`), drops the inner future on
/// `Poll::Pending`, and returns a fallback `ExecutionResponse`.
///
/// As-is: `run_stream_batch_instrumented` saw `(record_in: None, out_slot: None)`
/// and panicked with `"stream record still present after short-circuit"`.
#[tokio::test]
async fn wrap_execute_cancelling_pending_async_stream_batch_does_not_panic() {
    use artemis_core::{
        ExecuteAction, ExecuteContext, ExecutionResponse, Instrumentation, NextExecute,
    };
    use std::sync::atomic::AtomicUsize;

    struct CancelStreamBatch {
        calls: AtomicUsize,
        cancelled: AtomicBool,
    }

    impl Instrumentation for CancelStreamBatch {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                // Pass through the initial execution.
                return ExecuteAction::Continue(ctx, next);
            }
            ExecuteAction::future(async move {
                let inner = next.run(ctx);
                if let Some(resp) = PollOnceOrCancel(Some(inner)).await {
                    resp
                } else {
                    self.cancelled.store(true, Ordering::SeqCst);
                    let mut resp =
                        ExecutionResponse::new(Some(Value::List(vec![Value::Int(99)])), Vec::new());
                    resp.extensions
                        .insert("fallback".to_owned(), Value::Boolean(true));
                    resp
                }
            })
        }
    }

    let dropped = Arc::new(AtomicBool::new(false));
    let source_dropped = Arc::clone(&dropped);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { items: [Int!] }")
        .incremental_delivery(true)
        .sync_list_stream("Query", "items", move |_| {
            Ok(endless(Arc::clone(&source_dropped)))
        })
        .build()
        .unwrap();

    let hook = Arc::new(CancelStreamBatch {
        calls: AtomicUsize::new(0),
        cancelled: AtomicBool::new(false),
    });
    let mut req = ExecutionRequest::new("{ items @stream(initialCount: 0) }");
    req.instrumentations.push(hook.clone());

    let mut stream = execute_incremental(&schema, req).await.unwrap();
    let mut out = Vec::new();
    while let Some(payload) = stream.next().await {
        out.push(payload.to_json_string());
    }

    assert_well_formed(&out);
    assert!(
        hook.cancelled.load(Ordering::SeqCst),
        "wrapper must have polled and cancelled the pending stream batch"
    );
    assert!(
        dropped.load(Ordering::SeqCst),
        "cancelling the inner future must drop the underlying ItemStream"
    );
    assert_eq!(
        out,
        [
            r#"{"data":{"items":[]},"pending":[{"id":"0","path":["items"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[99]}],"completed":[{"id":"0"}],"hasNext":false,"extensions":{"fallback":true}}"#,
        ]
    );
}

/// Regression test for `StreamBatchHandoffAsIs` (`NoPanic` violation) on both
/// `StreamSource::Sync` and `StreamSource::SyncScoped` batches whose item field
/// resolver suspends: polling `next.run(ctx)` once takes `StreamRecord`,
/// suspends on the async item resolver, and dropping the inner future must not
/// panic at collection.
#[tokio::test]
async fn wrap_execute_cancelling_pending_sync_stream_batch_does_not_panic() {
    use artemis_core::{
        ExecuteAction, ExecuteContext, ExecutionResponse, Instrumentation, LocalContextTree,
        LocalContextUpdate, NextExecute, ResolvedValue,
    };
    use std::sync::atomic::AtomicUsize;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct CancelSyncBatch {
        calls: AtomicUsize,
        cancelled: AtomicBool,
    }

    impl Instrumentation for CancelSyncBatch {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                return ExecuteAction::Continue(ctx, next);
            }
            ExecuteAction::future(async move {
                let inner = next.run(ctx);
                if let Some(resp) = PollOnceOrCancel(Some(inner)).await {
                    resp
                } else {
                    self.cancelled.store(true, Ordering::SeqCst);
                    ExecutionResponse::new(None, Vec::new())
                }
            })
        }
    }

    for scoped in [false, true] {
        let resolver_dropped = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&resolver_dropped);
        let schema = SchemaBuilder::new()
            .add_sdl("type Item { id: Int! slow: String } type Query { items: [Item!] }")
            .incremental_delivery(true)
            .sync_scoped_resolver("Query", "items", move |_| {
                let val = Value::List(vec![Value::object([("id", Value::Int(1))])]);
                if scoped {
                    let tree = LocalContextTree::List(Box::new([Some(LocalContextTree::scoped(
                        LocalContextUpdate::extend(7u32),
                    ))]));
                    Ok(ResolvedValue::with_local_updates(val, Some(Box::new(tree))))
                } else {
                    Ok(ResolvedValue::new(val))
                }
            })
            .async_resolver("Item", "slow", move |_| {
                let guard = DropFlag(Arc::clone(&flag));
                async move {
                    let _guard = guard;
                    std::future::pending::<()>().await;
                    Ok(Value::from("never"))
                }
            })
            .build()
            .unwrap();

        let hook = Arc::new(CancelSyncBatch {
            calls: AtomicUsize::new(0),
            cancelled: AtomicBool::new(false),
        });
        let mut req = ExecutionRequest::new("{ items @stream(initialCount: 0) { id slow } }");
        req.instrumentations.push(hook.clone());

        let mut stream = execute_incremental(&schema, req).await.unwrap();
        let mut out = Vec::new();
        while let Some(payload) = stream.next().await {
            out.push(payload.to_json_string());
        }

        assert_well_formed(&out);
        assert!(hook.cancelled.load(Ordering::SeqCst));
        assert!(
            resolver_dropped.load(Ordering::SeqCst),
            "cancelling the inner future (scoped={scoped}) must drop the pending item resolver"
        );
        assert_eq!(
            out,
            [
                r#"{"data":{"items":[]},"pending":[{"id":"0","path":["items"]}],"hasNext":true}"#,
                r#"{"completed":[{"id":"0"}],"hasNext":false}"#,
            ]
        );
    }
}

/// Regression test for `StreamBatchHandoffAsIs` (`NoPanic` violation) when a
/// `wrap_execute` middleware catches a panic unwind from `run_stream_batch_body`
/// and returns a fallback `ExecutionResponse`.
#[tokio::test]
async fn wrap_execute_catching_panic_in_stream_batch_does_not_panic() {
    use artemis_core::{
        ExecuteAction, ExecuteContext, ExecutionResponse, Instrumentation, NextExecute,
    };
    use std::sync::atomic::AtomicUsize;

    struct CatchStreamPanic {
        calls: AtomicUsize,
        caught: AtomicBool,
    }

    impl Instrumentation for CatchStreamPanic {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                return ExecuteAction::Continue(ctx, next);
            }
            ExecuteAction::future(async move {
                if let Ok(resp) = CatchUnwindFuture(next.run(ctx)).await {
                    resp
                } else {
                    self.caught.store(true, Ordering::SeqCst);
                    ExecutionResponse::new(
                        Some(Value::List(vec![Value::object([("id", Value::Int(-1))])])),
                        Vec::new(),
                    )
                }
            })
        }
    }

    let schema = SchemaBuilder::new()
        .add_sdl("type Item { id: Int! boom: String } type Query { items: [Item!] }")
        .incremental_delivery(true)
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![Value::object([("id", Value::Int(1))])]))
        })
        .async_resolver("Item", "boom", |_| async {
            YieldOnce(false).await;
            panic!("boom inside stream batch");
        })
        .build()
        .unwrap();

    let hook = Arc::new(CatchStreamPanic {
        calls: AtomicUsize::new(0),
        caught: AtomicBool::new(false),
    });
    let mut req = ExecutionRequest::new("{ items @stream(initialCount: 0) { id boom } }");
    req.instrumentations.push(hook.clone());

    let mut stream = execute_incremental(&schema, req).await.unwrap();
    let mut out = Vec::new();
    while let Some(payload) = stream.next().await {
        out.push(payload.to_json_string());
    }

    assert_well_formed(&out);
    assert!(hook.caught.load(Ordering::SeqCst));
    assert_eq!(
        out,
        [
            r#"{"data":{"items":[]},"pending":[{"id":"0","path":["items"]}],"hasNext":true}"#,
            r#"{"incremental":[{"id":"0","items":[{"id":-1}]}],"completed":[{"id":"0"}],"hasNext":false}"#,
        ]
    );
}

/// Verifies both sync `ExecuteAction::Respond` short-circuit and calling
/// `next.run(ctx)` without polling it: the `Pending` `StreamRecord` and its
/// `ItemStream` are dropped cleanly and the stream completes as exhausted.
#[tokio::test]
async fn wrap_execute_short_circuit_and_unpolled_future_drop_stream_record_cleanly() {
    use artemis_core::{
        ExecuteAction, ExecuteContext, ExecutionResponse, Instrumentation, NextExecute,
    };
    use std::sync::atomic::AtomicUsize;

    struct ShortCircuitStream {
        calls: AtomicUsize,
        call_next_without_polling: bool,
    }

    impl Instrumentation for ShortCircuitStream {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                return ExecuteAction::Continue(ctx, next);
            }
            if self.call_next_without_polling {
                ExecuteAction::future(async move {
                    let unpolled = next.run(ctx);
                    drop(unpolled);
                    ExecutionResponse::new(Some(Value::List(vec![Value::Int(7)])), Vec::new())
                })
            } else {
                ExecuteAction::Respond(ExecutionResponse::new(
                    Some(Value::List(vec![Value::Int(5)])),
                    Vec::new(),
                ))
            }
        }
    }

    for call_next_without_polling in [false, true] {
        let dropped = Arc::new(AtomicBool::new(false));
        let source_dropped = Arc::clone(&dropped);
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { items: [Int!] }")
            .incremental_delivery(true)
            .sync_list_stream("Query", "items", move |_| {
                Ok(endless(Arc::clone(&source_dropped)))
            })
            .build()
            .unwrap();

        let hook = Arc::new(ShortCircuitStream {
            calls: AtomicUsize::new(0),
            call_next_without_polling,
        });
        let mut req = ExecutionRequest::new("{ items @stream(initialCount: 0) }");
        req.instrumentations.push(hook);

        let mut stream = execute_incremental(&schema, req).await.unwrap();
        let mut out = Vec::new();
        while let Some(payload) = stream.next().await {
            out.push(payload.to_json_string());
        }

        assert_well_formed(&out);
        assert!(
            dropped.load(Ordering::SeqCst),
            "short-circuit (unpolled={call_next_without_polling}) must drop ItemStream"
        );
        let expected_item = if call_next_without_polling { 7 } else { 5 };
        assert_eq!(
            out,
            [
                r#"{"data":{"items":[]},"pending":[{"id":"0","path":["items"]}],"hasNext":true}"#,
                &format!(
                    r#"{{"incremental":[{{"id":"0","items":[{expected_item}]}}],"completed":[{{"id":"0"}}],"hasNext":false}}"#
                ),
            ]
        );
    }
}

/// Verifies normal completion through async `wrap_execute`: multi-batch
/// `BatchEnd::More` continuation and nested `@defer` records discovered inside
/// streamed items are preserved accurately.
#[tokio::test]
async fn wrap_execute_async_stream_completion_preserves_continuation_and_records() {
    use artemis_core::{ExecuteAction, ExecuteContext, Instrumentation, NextExecute, subscription};
    use std::sync::atomic::AtomicUsize;

    struct PassThroughAndTag {
        batch_calls: AtomicUsize,
    }

    impl Instrumentation for PassThroughAndTag {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let n = self.batch_calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return ExecuteAction::Continue(ctx, next);
            }
            ExecuteAction::future(async move {
                let mut resp = next.run(ctx).await;
                resp.extensions
                    .insert(format!("batch{n}"), Value::Boolean(true));
                resp
            })
        }
    }

    let schema = SchemaBuilder::new()
        .add_sdl("type Item { id: Int! extra: String } type Query { items: [Item!] }")
        .incremental_delivery(true)
        .sync_list_stream("Query", "items", |_| {
            let vals = vec![
                Ok(Value::object([("id", Value::Int(1))])),
                Ok(Value::object([("id", Value::Int(2))])),
            ];
            Ok(item_stream(subscription::iter(vals)))
        })
        .async_resolver("Item", "extra", |ctx| {
            let id = ctx
                .parent
                .as_object()
                .and_then(|m| m.get("id"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            async move {
                YieldOnce(false).await;
                Ok(Value::from(format!("e{id}")))
            }
        })
        .build()
        .unwrap();

    let hook = Arc::new(PassThroughAndTag {
        batch_calls: AtomicUsize::new(0),
    });
    let mut req = ExecutionRequest::new(
        r#"{ items @stream(initialCount: 0) { id ... @defer(label: "d") { extra } } }"#,
    );
    req.instrumentations.push(hook.clone());

    let mut stream = execute_incremental(&schema, req).await.unwrap();
    let mut out = Vec::new();
    while let Some(payload) = stream.next().await {
        out.push(payload.to_json_string());
    }

    assert_well_formed(&out);
    let joined = out.join("\n");
    assert!(joined.contains(r#""id":1"#), "{out:?}");
    assert!(joined.contains(r#""id":2"#), "{out:?}");
    assert!(joined.contains(r#""extra":"e1""#), "{out:?}");
    assert!(joined.contains(r#""extra":"e2""#), "{out:?}");
    assert!(joined.contains(r#""batch1":true"#), "{out:?}");
    assert!(joined.contains(r#""batch2":true"#), "{out:?}");
}

/// Verifies `OuterDrop` in `Completed` phase (`StreamBatchHandoff::Completed`
/// holding `BatchEnd::More(record)`): if the consumer drops the response stream
/// while `wrap_execute` is suspended after `next.run(ctx).await` finished, the
/// held `StreamRecord` and its `ItemStream` are dropped cleanly.
#[tokio::test]
async fn dropping_stream_while_wrap_execute_awaits_after_body_drops_item_stream() {
    use artemis_core::{ExecuteAction, ExecuteContext, Instrumentation, NextExecute};
    use std::sync::atomic::AtomicUsize;

    struct OneThenPending {
        yielded: bool,
        dropped: Arc<AtomicBool>,
    }
    impl Stream for OneThenPending {
        type Item = Result<Value, FieldError>;
        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if self.yielded {
                Poll::Pending
            } else {
                self.yielded = true;
                Poll::Ready(Some(Ok(Value::Int(1))))
            }
        }
    }
    impl Drop for OneThenPending {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    struct SuspendAfterBody {
        calls: AtomicUsize,
        reached_after_body: AtomicBool,
    }
    impl Instrumentation for SuspendAfterBody {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                return ExecuteAction::Continue(ctx, next);
            }
            ExecuteAction::future(async move {
                let resp = next.run(ctx).await;
                // Body has now written `Completed { end: BatchEnd::More(rec), .. }`.
                self.reached_after_body.store(true, Ordering::SeqCst);
                std::future::pending::<()>().await;
                resp
            })
        }
    }

    let dropped = Arc::new(AtomicBool::new(false));
    let source_dropped = Arc::clone(&dropped);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { items: [Int!] }")
        .incremental_delivery(true)
        .sync_list_stream("Query", "items", move |_| {
            Ok(item_stream(OneThenPending {
                yielded: false,
                dropped: Arc::clone(&source_dropped),
            }))
        })
        .build()
        .unwrap();

    let hook = Arc::new(SuspendAfterBody {
        calls: AtomicUsize::new(0),
        reached_after_body: AtomicBool::new(false),
    });
    let mut req = ExecutionRequest::new("{ items @stream(initialCount: 0) }");
    req.instrumentations.push(hook.clone());

    let mut stream = execute_incremental(&schema, req).await.unwrap();
    // Consume initial payload.
    let first = stream
        .next()
        .await
        .expect("initial payload")
        .to_json_string();
    assert_eq!(
        first,
        r#"{"data":{"items":[]},"pending":[{"id":"0","path":["items"]}],"hasNext":true}"#
    );

    // Poll once to drive the first stream batch through `BodyFinish` into the
    // post-body `.await`.
    let waker = std::task::Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(Pin::new(&mut stream).poll_next(&mut cx).is_pending());
    assert!(
        hook.reached_after_body.load(Ordering::SeqCst),
        "stream batch body must have completed into StreamBatchHandoff::Completed"
    );
    assert!(
        !dropped.load(Ordering::SeqCst),
        "ItemStream is still held in Completed(BatchEnd::More)"
    );

    // Dropping the response stream drops `StreamBatchHandoff::Completed`,
    // releasing `BatchEnd::More(record)` and its `ItemStream`.
    drop(stream);
    assert!(
        dropped.load(Ordering::SeqCst),
        "dropping outer stream in Completed phase must drop ItemStream"
    );
}

// ---------------------------------------------------------------------------
// Publisher terminal emission & `OwnedRequestHooks` lifecycle
// (`spec/Publisher.tla`, `spec/asis/PublisherHooksAsIs.tla`)
// ---------------------------------------------------------------------------

/// Records request & execute lifecycle events in exact call order, plus whether
/// `on_request_end` received `Some(_)` or `None`.
struct RequestHookRecorder {
    events: std::sync::Mutex<Vec<&'static str>>,
    end_had_response: std::sync::Mutex<Vec<bool>>,
}

impl RequestHookRecorder {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            events: std::sync::Mutex::new(Vec::new()),
            end_had_response: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn events(&self) -> Vec<&'static str> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn end_had_response(&self) -> Vec<bool> {
        self.end_had_response
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl artemis_core::Instrumentation for RequestHookRecorder {
    fn phases(&self) -> artemis_core::InstrumentationPhases {
        artemis_core::InstrumentationPhases::REQUEST
            .union(artemis_core::InstrumentationPhases::EXECUTE)
    }

    fn on_request_start(
        &self,
        _ctx: &mut artemis_core::RequestContext<'_>,
    ) -> artemis_core::RequestAction {
        self.events.lock().unwrap().push("req:start");
        artemis_core::RequestAction::Continue
    }

    fn on_request_end(
        &self,
        _ctx: &artemis_core::RequestEndContext<'_>,
        response: Option<&mut artemis_core::ExecutionResponse>,
    ) {
        self.events.lock().unwrap().push("req:end");
        self.end_had_response
            .lock()
            .unwrap()
            .push(response.is_some());
    }

    fn on_request_cancelled(&self, _ctx: &artemis_core::RequestEndContext<'_>) {
        self.events.lock().unwrap().push("req:cancelled");
    }

    fn on_execute_start(&self, _info: &artemis_core::ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec:start");
    }

    fn on_execute_end(
        &self,
        _info: &artemis_core::ExecutionInfo<'_>,
        _response: &mut artemis_core::ExecutionResponse,
    ) {
        self.events.lock().unwrap().push("exec:end");
    }

    fn on_execute_cancelled(&self, _info: &artemis_core::ExecutionInfo<'_>) {
        self.events.lock().unwrap().push("exec:cancelled");
    }
}

/// Regression test for `PublisherHooksAsIs` (`NoCancelAfterLastPayload` /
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

/// Regression test for `PublisherHooksAsIs` (`NoCancelAfterLastPayload` /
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

        assert_well_formed(&out);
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
