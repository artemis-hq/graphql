//! Regression tests for `ChainedDispatch` and `DispatchDriver` timeout/concurrency states
//! (`CD-2`, `CD-3`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use artemis_core::{
    BatchDispatcher, BoxFuture, ExecutionRequest, FieldError, SchemaBuilder, Value,
    execute_incremental, is_timeout_response, subscribe,
};

use crate::common::sleep_past_deadline;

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
        deadline: Instant,
        dispatch_calls: AtomicUsize,
    }

    impl BatchDispatcher for ExpireOnCheckDispatcher {
        fn has_pending(&self) -> bool {
            let p = self.pending.load(Ordering::SeqCst);
            if p && self.armed_expire.swap(false, Ordering::SeqCst) {
                // Simulate wall-clock deadline crossing right before the
                // top-of-loop `ChainedDispatch::run` call at publisher.rs.
                sleep_past_deadline(Some(self.deadline));
            }
            p
        }

        fn dispatch(&self) -> BoxFuture<'_, usize> {
            self.dispatch_calls.fetch_add(1, Ordering::SeqCst);
            self.pending.store(false, Ordering::SeqCst);
            Box::pin(async { 1 })
        }
    }

    let deadline = Instant::now() + Duration::from_millis(80);
    let dispatcher = Arc::new(ExpireOnCheckDispatcher {
        pending: AtomicBool::new(false),
        armed_expire: AtomicBool::new(false),
        deadline,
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

    let req =
        ExecutionRequest::new("{ user { id ... @defer { bio } } nums @stream(initialCount: 0) }")
            .dispatcher(Arc::clone(&dispatcher) as Arc<dyn BatchDispatcher>)
            .deadline(Some(deadline));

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
        .async_subscription("Subscription", "events", move |ctx| {
            let d = Arc::clone(&d_sub);
            let deadline = ctx.deadline();
            async move {
                // Burn past the setup deadline on the first poll, queue a
                // dataloader key, and suspend. DispatchDriver must see
                // cancellation and refuse to start a batch wave!
                sleep_past_deadline(deadline);
                d.pending.store(true, Ordering::SeqCst);
                std::future::pending::<Result<artemis_core::subscription::EventStream, FieldError>>(
                )
                .await
            }
        })
        .build()
        .expect("valid schema");

    let req = ExecutionRequest::new("subscription { events }")
        .dispatcher(Arc::clone(&dispatcher) as Arc<dyn BatchDispatcher>)
        .timeout(Some(Duration::from_millis(80)));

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
