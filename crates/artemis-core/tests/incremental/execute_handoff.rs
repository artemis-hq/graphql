//! Regression tests for `IncrementalExecuteHandoff` (`run_initial` and
//! `run_group_instrumented` across `wrap_execute`), reproducing the bugs found
//! by `spec/asis/IncrementalExecuteHandoffAsIs.tla`:
//! - `NoPendingWithoutObjectData` / `InitialHasNextMatchesPending`
//! - `GroupSettleRequiresObjectData`
//! - `AllDeliveredRecordsReachable`
//! - `StreamDroppedWhenUnreachableOrAborted`
//!
//! Also covers short-circuit, mid-await cancellation, and caught-unwind paths.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use super::incremental_support::execute_incremental;
use artemis_core::incremental::{ItemStream, item_stream};
use artemis_core::{
    ExecuteAction, ExecuteContext, ExecutionRequest, ExecutionResponse, FieldError, GraphQLError,
    Instrumentation, NextExecute, OrderedMap, SchemaBuilder, Stream, Value,
};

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

/// Polls an inner future once; if it yields `Poll::Pending`, drops it and
/// returns `None`.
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

struct CatchUnwindFuture<F>(F);

impl<F: Future + Unpin> Future for CatchUnwindFuture<F> {
    type Output = Result<F::Output, Box<dyn std::any::Any + Send>>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            Pin::new(&mut self.0).poll(cx)
        }));
        match res {
            Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

/// An async item stream that stays pending forever and flips `dropped` when dropped.
struct PendingItemStream(Arc<AtomicBool>);

impl Stream for PendingItemStream {
    type Item = Result<Value, FieldError>;
    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Pending
    }
}

impl Drop for PendingItemStream {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

fn pending_stream(dropped: Arc<AtomicBool>) -> ItemStream {
    item_stream(PendingItemStream(dropped))
}

async fn drain_stream(mut stream: artemis_core::ResponseStream<'_>) -> Vec<ExecutionResponse> {
    let mut payloads = Vec::new();
    while let Ok(item) =
        tokio::time::timeout(std::time::Duration::from_millis(200), stream.next()).await
    {
        match item {
            Some(resp) => payloads.push(resp),
            None => return payloads,
        }
    }
    let rendered: Vec<String> = payloads
        .iter()
        .map(ExecutionResponse::to_json_string)
        .collect();
    panic!(
        "stream timed out waiting on leaked/orphaned pending work; emitted so far: {rendered:?}"
    );
}

/// Assert every incremental payload in a multi-payload stream is well-formed
/// (`pending`, `incremental`, `completed`, `hasNext`, and every `incremental[].data`
/// is a JSON object).
#[allow(clippy::too_many_lines)]
fn assert_stream_well_formed(payloads: &[ExecutionResponse]) {
    assert!(
        !payloads.is_empty(),
        "stream must yield at least one payload"
    );
    if payloads.len() == 1 {
        let only = &payloads[0];
        assert!(
            only.is_last(),
            "single payload must have is_last() == true: {}",
            only.to_json_string()
        );
        assert!(
            only.incremental.is_none(),
            "single complete payload must not carry incremental parts: {}",
            only.to_json_string()
        );
        return;
    }

    let mut announced = Vec::new();
    let mut completed = Vec::new();
    for (n, resp) in payloads.iter().enumerate() {
        let json = resp.to_json_string();
        let value = Value::from_json(&json).expect("valid JSON");
        let obj = value.as_object().expect("JSON object");
        let last = n + 1 == payloads.len();
        assert_eq!(
            resp.is_last(),
            last,
            "is_last mismatch on payload {n}: {json}"
        );
        assert_eq!(
            obj.get("hasNext").and_then(Value::as_bool),
            Some(!last),
            "hasNext mismatch on payload {n}: {json}"
        );
        if n == 0 {
            assert!(
                obj.get("data").is_some_and(|v| v.as_object().is_some()),
                "multi-payload initial response must carry Object data: {json}"
            );
        }
        if let Some(entries) = obj.get("pending").and_then(Value::as_list) {
            for e in entries {
                let id = e
                    .as_object()
                    .unwrap()
                    .get("id")
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned();
                assert!(
                    !announced.contains(&id),
                    "duplicate pending id {id}: {json}"
                );
                announced.push(id);
            }
        }
        if let Some(entries) = obj.get("incremental").and_then(Value::as_list) {
            for e in entries {
                let entry = e.as_object().unwrap();
                let id = entry.get("id").unwrap().as_str().unwrap().to_owned();
                assert!(
                    announced.contains(&id),
                    "incremental before pending {id}: {json}"
                );
                assert!(
                    !completed.contains(&id),
                    "incremental after completed {id}: {json}"
                );
                if let Some(data) = entry.get("data") {
                    assert!(
                        data.as_object().is_some(),
                        "incremental defer data must be a JSON object, got {data:?}: {json}"
                    );
                }
            }
        }
        if let Some(entries) = obj.get("completed").and_then(Value::as_list) {
            for e in entries {
                let id = e
                    .as_object()
                    .unwrap()
                    .get("id")
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned();
                assert!(
                    announced.contains(&id),
                    "completed before pending {id}: {json}"
                );
                assert!(
                    !completed.contains(&id),
                    "duplicate completed id {id}: {json}"
                );
                completed.push(id);
            }
        }
    }
    announced.sort();
    completed.sort();
    assert_eq!(announced, completed, "every announced id must complete");
}

/// IEH-1 (`NoPendingWithoutObjectData` + `StreamDroppedWhenUnreachableOrAborted`):
/// `wrap_execute` on `run_initial` awaits `next.run(ctx).await` (populating
/// deferred and streamed records with a live `ItemStream`) and then replaces
/// the response with `ExecutionResponse::from_errors(...)` (`data: None`).
#[tokio::test]
async fn initial_wrap_execute_replacing_with_error_response_drops_records_and_streams() {
    struct ReplaceWithError;
    impl Instrumentation for ReplaceWithError {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            ExecuteAction::future(async move {
                let _inner = next.run(ctx).await;
                ExecutionResponse::from_errors(vec![GraphQLError::new("blocked")])
            })
        }
    }

    let defer_ran = Arc::new(AtomicBool::new(false));
    let defer_ran_flag = Arc::clone(&defer_ran);
    let stream_dropped = Arc::new(AtomicBool::new(false));
    let stream_dropped_flag = Arc::clone(&stream_dropped);

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! slow: String! items: [Int!] }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
        .sync_resolver("Query", "slow", move |_| {
            defer_ran_flag.store(true, Ordering::SeqCst);
            Ok(Value::from("later"))
        })
        .sync_list_stream("Query", "items", move |_| {
            Ok(pending_stream(Arc::clone(&stream_dropped_flag)))
        })
        .build()
        .unwrap();

    let mut req = ExecutionRequest::new(
        "{ fast ... @defer(label: \"d\") { slow } items @stream(initialCount: 0) }",
    );
    req.instrumentations.push(Arc::new(ReplaceWithError));

    let stream = execute_incremental(&schema, req).await.unwrap();
    let payloads = drain_stream(stream).await;

    assert_stream_well_formed(&payloads);
    assert_eq!(payloads.len(), 1);
    assert_eq!(
        payloads[0].to_json_string(),
        r#"{"errors":[{"message":"blocked"}]}"#
    );
    assert!(
        !defer_ran.load(Ordering::SeqCst),
        "deferred resolver must not run when initial response was replaced with error"
    );
    assert!(
        stream_dropped.load(Ordering::SeqCst),
        "live ItemStream must be dropped when initial response was replaced with error"
    );
}

/// IEH-2 (`NoPendingWithoutObjectData` + `InitialHasNextMatchesPending`):
/// `wrap_execute` on `run_initial` awaits `next.run(ctx).await` and mutates
/// `resp.data` IN PLACE to `Some(Value::Null)` or a non-object (`Some(Value::Int(42))`)
/// without clearing `resp.incremental`.
#[tokio::test]
async fn initial_wrap_execute_mutating_data_to_null_or_non_object_clears_pending_and_has_next() {
    struct MutateDataInPlace(Value);
    impl Instrumentation for MutateDataInPlace {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let replacement = self.0.clone();
            ExecuteAction::future(async move {
                let mut resp = next.run(ctx).await;
                resp.data = Some(replacement);
                resp
            })
        }
    }

    for replacement in [Value::Null, Value::Int(42)] {
        let defer_ran = Arc::new(AtomicBool::new(false));
        let defer_ran_flag = Arc::clone(&defer_ran);
        let stream_dropped = Arc::new(AtomicBool::new(false));
        let stream_dropped_flag = Arc::clone(&stream_dropped);

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { fast: String! slow: String! items: [Int!] }")
            .incremental_delivery(true)
            .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
            .sync_resolver("Query", "slow", move |_| {
                defer_ran_flag.store(true, Ordering::SeqCst);
                Ok(Value::from("later"))
            })
            .sync_list_stream("Query", "items", move |_| {
                Ok(pending_stream(Arc::clone(&stream_dropped_flag)))
            })
            .build()
            .unwrap();

        let mut req = ExecutionRequest::new(
            "{ fast ... @defer(label: \"d\") { slow } items @stream(initialCount: 0) }",
        );
        req.instrumentations
            .push(Arc::new(MutateDataInPlace(replacement.clone())));

        let stream = execute_incremental(&schema, req).await.unwrap();
        let payloads = drain_stream(stream).await;

        assert_stream_well_formed(&payloads);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].data, Some(replacement));
        assert!(payloads[0].incremental.is_none());
        assert!(payloads[0].is_last());
        assert!(
            !defer_ran.load(Ordering::SeqCst),
            "deferred resolver must not run for non-object initial data"
        );
        assert!(
            stream_dropped.load(Ordering::SeqCst),
            "live ItemStream must be dropped for non-object initial data"
        );
    }
}

/// IEH-3 (`AllDeliveredRecordsReachable` + `StreamDroppedWhenUnreachableOrAborted`
/// + `InitialHasNextMatchesPending` in `run_initial`):
/// `wrap_execute` awaits `next.run(ctx).await` and prunes/replaces individual
/// subtrees (with `null`, key removal, or wrong non-null JSON type).
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn initial_wrap_execute_pruning_subtrees_filters_unreachable_records_and_drops_streams() {
    struct PruneSubtrees {
        calls: AtomicUsize,
        prune_keep: bool,
        use_wrong_type: bool,
    }
    impl Instrumentation for PruneSubtrees {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call != 0 {
                return ExecuteAction::Continue(ctx, next);
            }
            let prune_keep = self.prune_keep;
            let use_wrong_type = self.use_wrong_type;
            ExecuteAction::future(async move {
                let mut resp = next.run(ctx).await;
                if let Some(Value::Object(map)) = &mut resp.data {
                    if use_wrong_type {
                        map.insert("prune".to_owned(), Value::from("redacted"));
                        map.insert("items".to_owned(), Value::from("redacted"));
                    } else {
                        map.insert("prune".to_owned(), Value::Null);
                        map.shift_remove("items");
                    }
                    if prune_keep {
                        map.insert("keep".to_owned(), Value::Null);
                    }
                }
                resp
            })
        }
    }

    // Case 1 & 2: keep survives, prune + items dropped (via null/remove and via wrong type).
    for use_wrong_type in [false, true] {
        let kept_ran = Arc::new(AtomicBool::new(false));
        let kept_flag = Arc::clone(&kept_ran);
        let pruned_ran = Arc::new(AtomicBool::new(false));
        let pruned_flag = Arc::clone(&pruned_ran);
        let stream_dropped = Arc::new(AtomicBool::new(false));
        let stream_flag = Arc::clone(&stream_dropped);

        let schema = SchemaBuilder::new()
            .add_sdl(
                "type Box { v: String! }
                 type Query { fast: String! keep: Box prune: Box items: [Int!] }",
            )
            .incremental_delivery(true)
            .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
            .sync_resolver("Query", "keep", |_| {
                Ok(Value::object([("tag", Value::from("k"))]))
            })
            .sync_resolver("Query", "prune", |_| {
                Ok(Value::object([("tag", Value::from("p"))]))
            })
            .sync_resolver("Box", "v", move |ctx| {
                let tag = ctx
                    .parent
                    .as_object()
                    .unwrap()
                    .get("tag")
                    .unwrap()
                    .as_str()
                    .unwrap();
                if tag == "k" {
                    kept_flag.store(true, Ordering::SeqCst);
                } else {
                    pruned_flag.store(true, Ordering::SeqCst);
                }
                Ok(Value::from(tag))
            })
            .sync_list_stream("Query", "items", move |_| {
                Ok(pending_stream(Arc::clone(&stream_flag)))
            })
            .build()
            .unwrap();

        let mut req = ExecutionRequest::new(
            "{ fast keep { ... @defer(label: \"kept\") { v } } prune { ... @defer(label: \"pruned\") { v } } items @stream(initialCount: 0) }",
        );
        req.instrumentations.push(Arc::new(PruneSubtrees {
            calls: AtomicUsize::new(0),
            prune_keep: false,
            use_wrong_type,
        }));

        let stream = execute_incremental(&schema, req).await.unwrap();
        let payloads = drain_stream(stream).await;

        assert_stream_well_formed(&payloads);
        assert_eq!(payloads.len(), 2);
        assert!(
            kept_ran.load(Ordering::SeqCst),
            "reachable deferred branch must run"
        );
        assert!(
            !pruned_ran.load(Ordering::SeqCst),
            "pruned deferred branch must not run (use_wrong_type={use_wrong_type})"
        );
        assert!(
            stream_dropped.load(Ordering::SeqCst),
            "pruned ItemStream must be dropped (use_wrong_type={use_wrong_type})"
        );
        assert!(
            payloads[0].to_json_string().contains("\"label\":\"kept\""),
            "kept defer must be announced"
        );
        assert!(
            !payloads[0]
                .to_json_string()
                .contains("\"label\":\"pruned\""),
            "pruned defer must not be announced"
        );
    }

    // Case 3: pruning ALL deferred/streamed branches in place leaves InitialComplete
    // with `incremental: None` (no dangling `hasNext: true`!).
    let any_ran = Arc::new(AtomicBool::new(false));
    let any_flag = Arc::clone(&any_ran);
    let stream_dropped = Arc::new(AtomicBool::new(false));
    let stream_flag = Arc::clone(&stream_dropped);
    let schema = SchemaBuilder::new()
        .add_sdl(
            "type Box { v: String! }
             type Query { fast: String! keep: Box prune: Box items: [Int!] }",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
        .sync_resolver("Query", "keep", |_| Ok(Value::Object(OrderedMap::new())))
        .sync_resolver("Query", "prune", |_| Ok(Value::Object(OrderedMap::new())))
        .sync_resolver("Box", "v", move |_| {
            any_flag.store(true, Ordering::SeqCst);
            Ok(Value::from("never"))
        })
        .sync_list_stream("Query", "items", move |_| {
            Ok(pending_stream(Arc::clone(&stream_flag)))
        })
        .build()
        .unwrap();

    let mut req = ExecutionRequest::new(
        "{ fast keep { ... @defer(label: \"kept\") { v } } prune { ... @defer(label: \"pruned\") { v } } items @stream(initialCount: 0) }",
    );
    req.instrumentations.push(Arc::new(PruneSubtrees {
        calls: AtomicUsize::new(0),
        prune_keep: true,
        use_wrong_type: false,
    }));

    let stream = execute_incremental(&schema, req).await.unwrap();
    let payloads = drain_stream(stream).await;

    assert_stream_well_formed(&payloads);
    assert_eq!(payloads.len(), 1);
    assert!(payloads[0].is_last());
    assert!(payloads[0].incremental.is_none());
    assert!(!any_ran.load(Ordering::SeqCst));
    assert!(stream_dropped.load(Ordering::SeqCst));
}

/// IEH-4 (`GroupSettleRequiresObjectData` + `StreamDroppedWhenUnreachableOrAborted`):
/// `wrap_execute` on `run_group_instrumented` returning `data: Some(Value::Null)`
/// or `data: Some(Value::Int(42))` — either via sync short-circuit OR after
/// awaiting `next.run(ctx).await` — must fail the deferred group cleanly (no
/// `incremental[].data: null`), drop nested records & live `ItemStream`s, and
/// never announce nested fragments/streams.
#[tokio::test]
async fn group_wrap_execute_returning_null_or_non_object_data_fails_group_and_drops_records() {
    struct GroupNonObject {
        calls: AtomicUsize,
        short_circuit: bool,
        replacement: Value,
    }
    impl Instrumentation for GroupNonObject {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                return ExecuteAction::Continue(ctx, next);
            }
            let replacement = self.replacement.clone();
            if self.short_circuit {
                return ExecuteAction::Respond(ExecutionResponse::new(
                    Some(replacement),
                    vec![GraphQLError::new("group non-object")],
                ));
            }
            ExecuteAction::future(async move {
                let mut resp = next.run(ctx).await;
                resp.data = Some(replacement);
                resp.errors.push(GraphQLError::new("group non-object"));
                resp
            })
        }
    }

    for short_circuit in [true, false] {
        for replacement in [Value::Null, Value::Int(42)] {
            let inner_ran = Arc::new(AtomicBool::new(false));
            let inner_flag = Arc::clone(&inner_ran);
            let stream_dropped = Arc::new(AtomicBool::new(false));
            let stream_flag = Arc::clone(&stream_dropped);

            let schema = SchemaBuilder::new()
                .add_sdl(
                    "type Box { deep: String! }
                     type Query { fast: String! box: Box items: [Int!] }",
                )
                .incremental_delivery(true)
                .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
                .sync_resolver("Query", "box", |_| Ok(Value::Object(OrderedMap::new())))
                .sync_resolver("Box", "deep", move |_| {
                    inner_flag.store(true, Ordering::SeqCst);
                    Ok(Value::from("inner"))
                })
                .sync_list_stream("Query", "items", move |_| {
                    Ok(pending_stream(Arc::clone(&stream_flag)))
                })
                .build()
                .unwrap();

            let mut req = ExecutionRequest::new(
                "{ fast ... @defer(label: \"outer\") { box { ... @defer(label: \"inner\") { deep } } items @stream(initialCount: 0) } }",
            );
            req.instrumentations.push(Arc::new(GroupNonObject {
                calls: AtomicUsize::new(0),
                short_circuit,
                replacement: replacement.clone(),
            }));

            let stream = execute_incremental(&schema, req).await.unwrap();
            let payloads = drain_stream(stream).await;

            assert_stream_well_formed(&payloads);
            assert_eq!(payloads.len(), 2);
            assert_eq!(
                payloads[1].to_json_string(),
                r#"{"completed":[{"id":"0","errors":[{"message":"group non-object"}]}],"hasNext":false}"#,
                "short_circuit={short_circuit}, replacement={replacement:?}"
            );
            assert!(
                !inner_ran.load(Ordering::SeqCst),
                "nested defer must not run when outer group data is non-object"
            );
            if !short_circuit {
                assert!(
                    stream_dropped.load(Ordering::SeqCst),
                    "nested live ItemStream must be dropped when outer group data is non-object"
                );
            }
        }
    }
}

/// IEH-5 (`AllDeliveredRecordsReachable` + `StreamDroppedWhenUnreachableOrAborted`
/// in `run_group_instrumented`):
/// `wrap_execute` on a deferred group awaits `next.run(ctx).await` and prunes a
/// nested branch + stream from `response.data` (via `null` or wrong JSON type),
/// while keeping a sibling nested branch.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn group_wrap_execute_pruning_subtrees_filters_unreachable_records_and_drops_streams() {
    struct PruneGroupSubtrees {
        calls: AtomicUsize,
        use_wrong_type: bool,
    }
    impl Instrumentation for PruneGroupSubtrees {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call != 1 {
                return ExecuteAction::Continue(ctx, next);
            }
            let use_wrong_type = self.use_wrong_type;
            ExecuteAction::future(async move {
                let mut resp = next.run(ctx).await;
                if let Some(Value::Object(map)) = &mut resp.data {
                    if use_wrong_type {
                        map.insert("prune".to_owned(), Value::from("redacted"));
                        map.insert("items".to_owned(), Value::from("redacted"));
                    } else {
                        map.insert("prune".to_owned(), Value::Null);
                        map.shift_remove("items");
                    }
                }
                resp
            })
        }
    }

    for use_wrong_type in [false, true] {
        let kept_ran = Arc::new(AtomicBool::new(false));
        let kept_flag = Arc::clone(&kept_ran);
        let pruned_ran = Arc::new(AtomicBool::new(false));
        let pruned_flag = Arc::clone(&pruned_ran);
        let stream_dropped = Arc::new(AtomicBool::new(false));
        let stream_flag = Arc::clone(&stream_dropped);

        let schema = SchemaBuilder::new()
            .add_sdl(
                "type Box { v: String! }
                 type Query { fast: String! keep: Box prune: Box items: [Int!] }",
            )
            .incremental_delivery(true)
            .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
            .sync_resolver("Query", "keep", |_| {
                Ok(Value::object([("tag", Value::from("k"))]))
            })
            .sync_resolver("Query", "prune", |_| {
                Ok(Value::object([("tag", Value::from("p"))]))
            })
            .sync_resolver("Box", "v", move |ctx| {
                let tag = ctx
                    .parent
                    .as_object()
                    .unwrap()
                    .get("tag")
                    .unwrap()
                    .as_str()
                    .unwrap();
                if tag == "k" {
                    kept_flag.store(true, Ordering::SeqCst);
                } else {
                    pruned_flag.store(true, Ordering::SeqCst);
                }
                Ok(Value::from(tag))
            })
            .sync_list_stream("Query", "items", move |_| {
                Ok(pending_stream(Arc::clone(&stream_flag)))
            })
            .build()
            .unwrap();

        let mut req = ExecutionRequest::new(
            "{ fast ... @defer(label: \"outer\") { keep { ... @defer(label: \"inner_kept\") { v } } prune { ... @defer(label: \"inner_pruned\") { v } } items @stream(initialCount: 0) } }",
        );
        req.instrumentations.push(Arc::new(PruneGroupSubtrees {
            calls: AtomicUsize::new(0),
            use_wrong_type,
        }));

        let stream = execute_incremental(&schema, req).await.unwrap();
        let payloads = drain_stream(stream).await;

        assert_stream_well_formed(&payloads);
        // `outer` and sync `inner_kept` batch into one subsequent payload.
        assert_eq!(payloads.len(), 2);
        assert!(kept_ran.load(Ordering::SeqCst));
        assert!(!pruned_ran.load(Ordering::SeqCst));
        assert!(stream_dropped.load(Ordering::SeqCst));
        assert!(
            payloads[1]
                .to_json_string()
                .contains("\"label\":\"inner_kept\"")
        );
        assert!(
            !payloads[1]
                .to_json_string()
                .contains("\"label\":\"inner_pruned\"")
        );
        assert!(
            !payloads[1]
                .to_json_string()
                .contains("\"path\":[\"items\"]")
        );
    }
}

/// IEH-6 (lifecycle: cancel pending `next.run(ctx)` and caught unwind in both
/// `run_initial` and `run_group_instrumented`):
/// Polling `next.run(ctx)` past recording a live `ItemStream` and then dropping
/// the pending future (or catching a panic unwind from a sibling async field)
/// drops the partial `ItemStream`, returns the fallback response cleanly, and
/// emits no orphaned records.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn wrap_execute_cancel_or_catch_unwind_on_initial_and_group_drops_partial_records() {
    struct CancelOrCatch {
        target_call: usize,
        catch_panic: bool,
        fallback_data: Option<Value>,
        calls: AtomicUsize,
        aborted: AtomicBool,
    }
    impl Instrumentation for CancelOrCatch {
        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call != self.target_call {
                return ExecuteAction::Continue(ctx, next);
            }
            let catch_panic = self.catch_panic;
            let fallback_data = self.fallback_data.clone();
            ExecuteAction::future(async move {
                let inner = next.run(ctx);
                let aborted = if catch_panic {
                    match CatchUnwindFuture(inner).await {
                        Ok(resp) => return resp,
                        Err(_) => true,
                    }
                } else {
                    match PollOnceOrCancel(Some(inner)).await {
                        Some(resp) => return resp,
                        None => true,
                    }
                };
                if aborted {
                    self.aborted.store(true, Ordering::SeqCst);
                }
                ExecutionResponse::new(fallback_data, vec![GraphQLError::new("fallback")])
            })
        }
    }

    // 1. Initial: cancel pending body AND catch panic in body.
    for catch_panic in [false, true] {
        let stream_dropped = Arc::new(AtomicBool::new(false));
        let stream_flag = Arc::clone(&stream_dropped);
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { items: [Int!] slow: String! }")
            .incremental_delivery(true)
            .sync_list_stream("Query", "items", move |_| {
                Ok(pending_stream(Arc::clone(&stream_flag)))
            })
            .async_resolver("Query", "slow", move |_| async move {
                YieldOnce(false).await;
                assert!(!catch_panic, "initial boom");
                Ok(Value::from("done"))
            })
            .build()
            .unwrap();

        let hook = Arc::new(CancelOrCatch {
            target_call: 0,
            catch_panic,
            fallback_data: None,
            calls: AtomicUsize::new(0),
            aborted: AtomicBool::new(false),
        });
        let mut req = ExecutionRequest::new("{ items @stream(initialCount: 0) slow }");
        req.instrumentations.push(hook.clone());

        let stream = execute_incremental(&schema, req).await.unwrap();
        let payloads = drain_stream(stream).await;

        assert_stream_well_formed(&payloads);
        assert!(hook.aborted.load(Ordering::SeqCst));
        assert!(
            stream_dropped.load(Ordering::SeqCst),
            "partial ItemStream must be dropped (initial, catch_panic={catch_panic})"
        );
        assert_eq!(payloads.len(), 1);
        assert_eq!(
            payloads[0].to_json_string(),
            r#"{"errors":[{"message":"fallback"}]}"#
        );
    }

    // 2. Group: cancel pending body AND catch panic in body, with both
    //    `Some(Value::Null)` (must fail cleanly) and `Some(Value::Object(...))` (must settle cleanly).
    for catch_panic in [false, true] {
        for fallback_is_object in [false, true] {
            let stream_dropped = Arc::new(AtomicBool::new(false));
            let stream_flag = Arc::clone(&stream_dropped);
            let schema = SchemaBuilder::new()
                .add_sdl("type Query { fast: String! items: [Int!] slow: String! }")
                .incremental_delivery(true)
                .sync_resolver("Query", "fast", |_| Ok(Value::from("ok")))
                .sync_list_stream("Query", "items", move |_| {
                    Ok(pending_stream(Arc::clone(&stream_flag)))
                })
                .async_resolver("Query", "slow", move |_| async move {
                    YieldOnce(false).await;
                    assert!(!catch_panic, "group boom");
                    Ok(Value::from("done"))
                })
                .build()
                .unwrap();

            let fallback_data = if fallback_is_object {
                let mut m = OrderedMap::new();
                m.insert("slow".to_owned(), Value::from("recovered"));
                Some(Value::Object(m))
            } else {
                Some(Value::Null)
            };
            let hook = Arc::new(CancelOrCatch {
                target_call: 1,
                catch_panic,
                fallback_data,
                calls: AtomicUsize::new(0),
                aborted: AtomicBool::new(false),
            });
            let mut req = ExecutionRequest::new(
                "{ fast ... @defer(label: \"g\") { items @stream(initialCount: 0) slow } }",
            );
            req.instrumentations.push(hook.clone());

            let stream = execute_incremental(&schema, req).await.unwrap();
            let payloads = drain_stream(stream).await;

            assert_stream_well_formed(&payloads);
            assert!(hook.aborted.load(Ordering::SeqCst));
            assert!(
                stream_dropped.load(Ordering::SeqCst),
                "partial ItemStream must be dropped (group, catch_panic={catch_panic})"
            );
            assert_eq!(payloads.len(), 2);
            if fallback_is_object {
                assert_eq!(
                    payloads[1].to_json_string(),
                    r#"{"incremental":[{"id":"0","data":{"slow":"recovered"},"errors":[{"message":"fallback"}]}],"completed":[{"id":"0"}],"hasNext":false}"#
                );
            } else {
                assert_eq!(
                    payloads[1].to_json_string(),
                    r#"{"completed":[{"id":"0","errors":[{"message":"fallback"}]}],"hasNext":false}"#
                );
            }
        }
    }
}
