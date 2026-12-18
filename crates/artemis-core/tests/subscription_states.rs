//! Regression tests for what the subscription response-stream model found
//! (`spec/asis/SubscriptionStreamAsIs.tla`), one per violated property, and
//! the stream contract transports rely on (`spec/SubscriptionStream.tla`).
//! See `spec/README.md`.

/// `false`: `subscribe` chooses the compiled plan where it can.
/// `tests/subscription_on_executor.rs` re-runs this file with `true` (its
/// own crate-root constant; this one is then unused).
#[allow(dead_code)]
const FORCE_EXECUTOR: bool = false;

mod support;

use std::future::Future as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use artemis_core::{
    ExecutionInfo, ExecutionRequest, ExecutionResponse, Instrumentation, SchemaBuilder, Value,
    subscription,
};
use support::subscribe;
use support::{channel, poll_once};

/// Counts execute-level hooks.
#[derive(Default)]
struct Hooks {
    started: AtomicUsize,
    ended: AtomicUsize,
    cancelled: AtomicUsize,
}

impl Instrumentation for Hooks {
    fn on_execute_start(&self, _: &ExecutionInfo<'_>) {
        self.started.fetch_add(1, Ordering::SeqCst);
    }
    fn on_execute_end(&self, _: &ExecutionInfo<'_>, _: &mut ExecutionResponse) {
        self.ended.fetch_add(1, Ordering::SeqCst);
    }
    fn on_execute_cancelled(&self, _: &ExecutionInfo<'_>) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
    }
}

/// `PollAfterPanicIsNone` (S-2): a per-event resolver that panics unwinds
/// out of `poll_next`. A transport that isolates subscriptions with
/// `catch_unwind` (several subscriptions multiplexed on one connection task)
/// must be able to poll or drop the stream afterwards. Before the fix the
/// stream stayed `Executing` with a poisoned execution and held its source:
/// the next poll panicked again ("`async fn` resumed after panicking").
/// Now the unwind leaves the stream finished, with the source and the
/// event's execution (its hooks report the cancellation) already dropped.
#[test]
fn a_panicking_event_leaves_the_stream_finished() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { boom: Int }")
        .sync_subscription("Subscription", "boom", move |_| {
            Ok(subscription::event_stream(
                rx.lock().unwrap().take().unwrap(),
            ))
        })
        .sync_resolver("Subscription", "boom", |_| panic!("resolver panicked"))
        .build()
        .unwrap();
    let hooks = Arc::new(Hooks::default());
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut stream = rt
        .block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { boom }").instrumentation(hooks.clone()),
        ))
        .unwrap();
    tx.send(Value::Int(1));
    tx.send(Value::Int(2));
    let first = catch_unwind(AssertUnwindSafe(|| poll_once(&mut stream)));
    assert!(first.is_err(), "the resolver's panic propagates");
    assert_eq!(hooks.started.load(Ordering::SeqCst), 1);
    assert_eq!(
        hooks.cancelled.load(Ordering::SeqCst),
        1,
        "unwound execution"
    );
    assert!(
        tx.receiver_dropped(),
        "the source is released by the unwind"
    );
    let again = catch_unwind(AssertUnwindSafe(|| poll_once(&mut stream)));
    assert!(
        matches!(again, Ok(Poll::Ready(None))),
        "a stream that panicked is finished: polling it again returns None"
    );
    assert!(stream.is_finished());
    assert_eq!(hooks.started.load(Ordering::SeqCst), 1, "no second event");
    drop(stream);
    assert_eq!(hooks.cancelled.load(Ordering::SeqCst), 1);
    assert_eq!(hooks.ended.load(Ordering::SeqCst), 0);
}

/// A panic in the source stream itself is handled the same way.
#[test]
fn a_panicking_source_leaves_the_stream_finished() {
    struct Panics;
    impl subscription::Stream for Panics {
        type Item = Result<Value, artemis_core::FieldError>;
        fn poll_next(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            panic!("source panicked")
        }
    }
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { boom: Int }")
        .sync_subscription("Subscription", "boom", |_| {
            Ok(subscription::event_stream(Panics))
        })
        .build()
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut stream = rt
        .block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { boom }"),
        ))
        .unwrap();
    assert!(catch_unwind(AssertUnwindSafe(|| poll_once(&mut stream))).is_err());
    let again = catch_unwind(AssertUnwindSafe(|| poll_once(&mut stream)));
    assert!(matches!(again, Ok(Poll::Ready(None))));
}

/// `next()` is cancellation-safe (`NextAbandonedLosesNothing`): a transport
/// racing it against a socket read in `select!` drops the `next()` future
/// when the read wins. The event that was executing stays in the stream
/// and its response is the next one returned, exactly once, in order.
#[test]
fn abandoning_next_mid_event_loses_nothing() {
    let (tx, rx) = channel();
    let rx = Mutex::new(Some(rx));
    let gate = Arc::new(Mutex::new(None::<std::task::Waker>));
    let open = Arc::new(AtomicUsize::new(0));
    let (g, o) = (Arc::clone(&gate), Arc::clone(&open));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { n: Int }")
        .sync_subscription("Subscription", "n", move |_| {
            Ok(subscription::event_stream(rx.lock().unwrap().take().unwrap()))
        })
        // Each event's resolver waits until `open` is raised.
        .async_resolver("Subscription", "n", move |ctx| {
            let (g, o) = (Arc::clone(&g), Arc::clone(&o));
            let n = ctx.parent.clone();
            async move {
                std::future::poll_fn(|cx| {
                    if o.load(Ordering::SeqCst) > 0 {
                        Poll::Ready(())
                    } else {
                        *g.lock().unwrap() = Some(cx.waker().clone());
                        Poll::Pending
                    }
                })
                .await;
                Ok(n)
            }
        })
        .build()
        .unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut stream = rt
        .block_on(subscribe(
            &schema,
            ExecutionRequest::new("subscription { n }"),
        ))
        .unwrap();
    tx.send(Value::Int(1));
    tx.send(Value::Int(2));
    tx.close();
    {
        // A `next()` that is polled once (event 1 starts executing), then
        // dropped.
        let mut next = Box::pin(stream.next());
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(next.as_mut().poll(&mut cx).is_pending());
    }
    open.store(1, Ordering::SeqCst);
    if let Some(w) = gate.lock().unwrap().take() {
        w.wake();
    }
    let got: Vec<String> = rt.block_on(async {
        let mut out = Vec::new();
        while let Some(r) = stream.next().await {
            out.push(r.to_json_string());
        }
        out
    });
    assert_eq!(got, [r#"{"data":{"n":1}}"#, r#"{"data":{"n":2}}"#]);
}
