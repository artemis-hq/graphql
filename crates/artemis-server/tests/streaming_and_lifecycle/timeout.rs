//! End-to-end tests for server and request timeouts, preemptive async abort,
//! cooperative sync abort, dataloader/federation/incremental/subscription
//! behavior, and instrumentation cancellation pairing.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use artemis_core::timeout::REQUEST_TIMEOUT_MESSAGE;
use artemis_core::{
    ApqConfig, ExecutionInfo, ExecutionRequest, ExecutionResponse, FieldTimingInstrumentation,
    Instrumentation, RequestAction, RequestContext, RequestEndContext, SchemaBuilder, Timer,
    execute_document, is_timeout_response,
};
use artemis_dataloader::BatchLoader;
use artemis_server::{Request, Server, Value, codes, stream, stream::Stream};

struct DropFlag(Arc<AtomicBool>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct TokioTimer;
impl Timer for TokioTimer {
    fn sleep(&self, duration: Duration) -> artemis_core::BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Block the current thread until wall-clock time reaches or passes `deadline`.
///
/// Synchronous cooperative-cancellation tests check `Instant::now() >= deadline`,
/// so looping on the remaining duration guarantees expiry without flaky sleep
/// races.
fn sleep_past_deadline(deadline: Option<Instant>) {
    let deadline = deadline.expect("timeout deadline configured");
    while let Some(rem) = deadline.checked_duration_since(Instant::now()) {
        std::thread::sleep(rem.saturating_add(Duration::from_millis(1)));
    }
}

#[tokio::test]
async fn async_resolver_is_dropped_immediately_on_timeout() {
    let dropped = Arc::new(AtomicBool::new(false));
    let d = Arc::clone(&dropped);

    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .timeout(Some(Duration::from_millis(100)))
        .query("slow", move |_| {
            let flag = DropFlag(Arc::clone(&d));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok("never")
            }
        })
        .build()
        .unwrap();

    assert_eq!(server.timeout(), Some(Duration::from_millis(100)));
    let start = Instant::now();
    let resp = server.execute(Request::new("{ slow }")).await;
    assert!(start.elapsed() < Duration::from_secs(2));
    assert!(is_timeout_response(&resp));
    assert!(resp.data.is_none());
    assert_eq!(resp.errors[0].message, REQUEST_TIMEOUT_MESSAGE);
    assert_eq!(
        resp.errors[0].extensions.get("code"),
        Some(&Value::String(codes::REQUEST_TIMEOUT.to_owned()))
    );
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn custom_timer_supports_tokio_timer_and_drops_all_siblings() {
    struct DropCounter(Arc<AtomicUsize>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    let dropped = Arc::new(AtomicUsize::new(0));
    let d1 = Arc::clone(&dropped);
    let d2 = Arc::clone(&dropped);

    let server = Server::builder()
        .sdl("type Query { a: String! b: String! }")
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer)
        .query("a", move |_| {
            let guard = DropCounter(Arc::clone(&d1));
            async move {
                let _guard = guard;
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok("a")
            }
        })
        .query("b", move |_| {
            let guard = DropCounter(Arc::clone(&d2));
            async move {
                let _guard = guard;
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok("b")
            }
        })
        .build()
        .unwrap();

    let resp = server.execute(Request::new("{ a b }")).await;
    assert!(is_timeout_response(&resp));
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn serial_mutation_aborts_before_starting_subsequent_fields() {
    let m1_ran = Arc::new(AtomicBool::new(false));
    let m2_ran = Arc::new(AtomicBool::new(false));
    let m1_flag = Arc::clone(&m1_ran);
    let m2_flag = Arc::clone(&m2_ran);

    // Sync m1 exceeds timeout -> sync m2 must never run.
    let server = Server::builder()
        .sdl("type Query { ok: Boolean } type Mutation { m1: Int! m2: Int! }")
        .timeout(Some(Duration::from_millis(100)))
        .query("ok", |_| Ok(true))
        .mutation("m1", move |ctx| {
            m1_flag.store(true, Ordering::SeqCst);
            sleep_past_deadline(ctx.deadline());
            Ok(1)
        })
        .mutation("m2", move |_| {
            m2_flag.store(true, Ordering::SeqCst);
            Ok(2)
        })
        .build()
        .unwrap();

    let resp = server.execute(Request::new("mutation { m1 m2 }")).await;
    assert!(is_timeout_response(&resp));
    assert!(m1_ran.load(Ordering::SeqCst));
    assert!(!m2_ran.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn serial_async_mutation_aborts_before_starting_subsequent_fields() {
    // Async m1 times out mid-flight -> m2 must never run.
    let m2_async_ran = Arc::new(AtomicBool::new(false));
    let m2_async_flag = Arc::clone(&m2_async_ran);
    let server = Server::builder()
        .sdl("type Query { ok: Boolean } type Mutation { m1: Int! m2: Int! }")
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer)
        .query("ok", |_| Ok(true))
        .mutation("m1", |_| async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(1)
        })
        .mutation("m2", move |_| {
            m2_async_flag.store(true, Ordering::SeqCst);
            Ok(2)
        })
        .build()
        .unwrap();

    let resp = server.execute(Request::new("mutation { m1 m2 }")).await;
    assert!(is_timeout_response(&resp));
    assert!(!m2_async_ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn sync_parallel_fields_and_lists_abort_cooperatively() {
    let second_ran = Arc::new(AtomicBool::new(false));
    let second_flag = Arc::clone(&second_ran);
    let item_count = Arc::new(AtomicUsize::new(0));
    let items_counter = Arc::clone(&item_count);

    let server = Server::builder()
        .sdl("type Query { a: Int! b: Int! items: [Item!]! } type Item { val: Int! }")
        .timeout(Some(Duration::from_millis(100)))
        .query("a", |ctx| {
            sleep_past_deadline(ctx.deadline());
            Ok(1)
        })
        .query("b", move |_| {
            second_flag.store(true, Ordering::SeqCst);
            Ok(2)
        })
        .query("items", |_| {
            Ok((0..50_i64)
                .map(|i| Value::object([("id", Value::Int(i))]))
                .collect::<Vec<_>>())
        })
        .resolver("Item", "val", move |ctx| {
            if items_counter.fetch_add(1, Ordering::SeqCst) == 0 {
                sleep_past_deadline(ctx.deadline());
            }
            Ok(1)
        })
        .build()
        .unwrap();

    let resp = server.execute(Request::new("{ a b }")).await;
    assert!(is_timeout_response(&resp));
    assert!(!second_ran.load(Ordering::SeqCst));

    let resp = server.execute(Request::new("{ items { val } }")).await;
    assert!(is_timeout_response(&resp));
    let resolved = item_count.load(Ordering::SeqCst);
    assert!(resolved > 0 && resolved < 50, "resolved {resolved} items");
}

#[derive(Clone)]
struct SlowBatchLoader {
    dropped: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
}

impl BatchLoader for SlowBatchLoader {
    type Key = i64;
    type Value = Value;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        _keys: &[Self::Key],
    ) -> impl Future<Output = Result<HashMap<Self::Key, Self::Value>, Self::Error>> + Send {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let flag = DropFlag(Arc::clone(&self.dropped));
        async move {
            let _flag = flag;
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(HashMap::new())
        }
    }
}

#[tokio::test(start_paused = true)]
async fn dataloader_batch_is_aborted_mid_flight_on_timeout() {
    let dropped = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    let loader = SlowBatchLoader {
        dropped: Arc::clone(&dropped),
        calls: Arc::clone(&calls),
    };

    let server = Server::builder()
        .sdl("type Query { books: [Book!]! } type Book { id: Int! author: String }")
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer)
        .loader(loader)
        .query("books", |_| {
            Ok((1..=5_i64)
                .map(|id| Value::object([("id", Value::Int(id))]))
                .collect::<Vec<_>>())
        })
        .resolver("Book", "author", |ctx| {
            let loader = ctx.loader::<SlowBatchLoader>();
            let id = ctx.parent_field::<i64>("id");
            async move { Ok(loader?.load(id?).await?.unwrap_or(Value::Null)) }
        })
        .build()
        .unwrap();

    let resp = server.execute(Request::new("{ books { author } }")).await;
    assert!(is_timeout_response(&resp));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn federation_async_entities_abort_on_timeout() {
    let dropped = Arc::new(AtomicBool::new(false));
    let d = Arc::clone(&dropped);

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ok: Boolean }
        type Slow @key(fields: "id") { id: ID! }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer)
        .query("ok", |_| Ok(true))
        .entity("Slow", move |ctx, rep| {
            assert!(ctx.deadline().is_some());
            assert!(ctx.remaining_timeout().is_some());
            let flag = DropFlag(Arc::clone(&d));
            async move {
                let _flag = flag;
                let _ = rep;
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(Value::Null)
            }
        })
        .build()
        .unwrap();

    // Async entity batch is dropped on timeout.
    let reps = Value::List(vec![Value::object([
        ("__typename", Value::from("Slow")),
        ("id", Value::from("1")),
    ])]);
    let resp = server
        .execute(
            Request::new(
                "query($r: [_Any!]!) { _entities(representations: $r) { ... on Slow { id } } }",
            )
            .variable("r", reps),
        )
        .await;
    assert!(is_timeout_response(&resp));
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn federation_sync_entities_abort_on_timeout() {
    let sync_calls = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&sync_calls);

    let sdl = r#"
        extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
        type Query { ok: Boolean }
        type SyncSlow @key(fields: "id") { id: ID! }
    "#;

    let server = Server::builder()
        .sdl(sdl)
        .timeout(Some(Duration::from_millis(100)))
        .query("ok", |_| Ok(true))
        .entity("SyncSlow", move |ctx, rep| {
            if sc.fetch_add(1, Ordering::SeqCst) == 0 {
                sleep_past_deadline(ctx.deadline());
            }
            let id = rep.get("id").cloned().unwrap_or(Value::Null);
            Ok(Value::object([("id", id)]))
        })
        .build()
        .unwrap();

    // Sync entity loop aborts mid-batch once deadline expires.
    let sync_reps = Value::List(
        (0..10)
            .map(|i| {
                Value::object([
                    ("__typename", Value::from("SyncSlow")),
                    ("id", Value::from(i.to_string())),
                ])
            })
            .collect(),
    );
    let resp = server
        .execute(
            Request::new(
                "query($r: [_Any!]!) { _entities(representations: $r) { ... on SyncSlow { id } } }",
            )
            .variable("r", sync_reps),
        )
        .await;
    assert!(is_timeout_response(&resp));
    let called = sync_calls.load(Ordering::SeqCst);
    assert!(called > 0 && called < 10, "sync entity ran {called} times");
}

#[tokio::test(start_paused = true)]
async fn ctx_cancellation_notifies_spawned_tasks_on_timeout_and_disconnect() {
    let (task_tx, task_rx) = tokio::sync::oneshot::channel();
    let task_tx = Arc::new(Mutex::new(Some(task_tx)));

    let server = Server::builder()
        .sdl("type Query { work: String! }")
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer)
        .query("work", move |ctx| {
            let cancel = ctx.cancellation().expect("cancellation present").clone();
            assert!(ctx.deadline().is_some());
            assert!(ctx.remaining_timeout().is_some_and(|d| !d.is_zero()));
            assert!(!ctx.is_cancelled());
            let tx = task_tx.lock().unwrap().take().expect("once");
            async move {
                tokio::spawn(async move {
                    cancel.cancelled().await;
                    let _ = tx.send(());
                });
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok("done")
            }
        })
        .build()
        .unwrap();

    let resp = server.execute(Request::new("{ work }")).await;
    assert!(is_timeout_response(&resp));
    tokio::time::timeout(Duration::from_secs(1), task_rx)
        .await
        .expect("spawned task should observe cancellation promptly")
        .expect("spawned task should send completion");

    // Also verify early caller drop (client disconnect) triggers cancellation.
    let (disconnect_tx, disconnect_rx) = tokio::sync::oneshot::channel();
    let disconnect_tx = Arc::new(Mutex::new(Some(disconnect_tx)));
    let started = Arc::new(tokio::sync::Notify::new());
    let s = Arc::clone(&started);
    let server = Server::builder()
        .sdl("type Query { work: String! }")
        .timeout(Some(Duration::from_secs(30)))
        .timer(TokioTimer)
        .query("work", move |ctx| {
            let cancel = ctx.cancellation().unwrap().clone();
            let tx = disconnect_tx.lock().unwrap().take().expect("once");
            let s = Arc::clone(&s);
            async move {
                tokio::spawn(async move {
                    cancel.cancelled().await;
                    let _ = tx.send(());
                });
                s.notify_one();
                std::future::pending::<Result<&'static str, artemis_server::Error>>().await
            }
        })
        .build()
        .unwrap();

    let handle = tokio::spawn(async move { server.execute(Request::new("{ work }")).await });
    started.notified().await;
    handle.abort();
    let _ = handle.await;
    tokio::time::timeout(Duration::from_secs(1), disconnect_rx)
        .await
        .expect("spawned task should observe disconnect cancellation promptly")
        .expect("spawned task should send completion");
}

struct TraceInst {
    name: &'static str,
    events: Arc<Mutex<Vec<String>>>,
}

impl Instrumentation for TraceInst {
    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:req_start", self.name));
        RequestAction::Continue
    }
    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:req_end", self.name));
    }
    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:req_cancel", self.name));
    }
    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:exec_start", self.name));
    }
    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:exec_end", self.name));
    }
    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.events
            .lock()
            .unwrap()
            .push(format!("{}:exec_cancel", self.name));
    }
}

#[tokio::test(start_paused = true)]
async fn instrumentation_runs_cancelled_hooks_inner_to_outer_on_async_timeout() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let server = Server::builder()
        .sdl("type Query { slowAsync: Int! }")
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer)
        .instrumentation(TraceInst {
            name: "outer",
            events: Arc::clone(&events),
        })
        .instrumentation(TraceInst {
            name: "inner",
            events: Arc::clone(&events),
        })
        .instrumentation(FieldTimingInstrumentation::new(true))
        .query("slowAsync", |_| async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(1)
        })
        .build()
        .unwrap();

    let resp = server.execute(Request::new("{ slowAsync }")).await;
    assert!(is_timeout_response(&resp));
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "outer:req_start",
            "inner:req_start",
            "outer:exec_start",
            "inner:exec_start",
            "inner:exec_cancel",
            "outer:exec_cancel",
            "inner:req_cancel",
            "outer:req_cancel",
        ]
    );
}

#[tokio::test]
async fn instrumentation_runs_cancelled_hooks_inner_to_outer_on_sync_timeout() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let server = Server::builder()
        .sdl("type Query { slowSync: Int! nextSync: Int! }")
        .timeout(Some(Duration::from_millis(100)))
        .instrumentation(TraceInst {
            name: "outer",
            events: Arc::clone(&events),
        })
        .instrumentation(TraceInst {
            name: "inner",
            events: Arc::clone(&events),
        })
        .instrumentation(FieldTimingInstrumentation::new(true))
        .query("slowSync", |ctx| {
            sleep_past_deadline(ctx.deadline());
            Ok(1)
        })
        .query("nextSync", |_| Ok(2))
        .build()
        .unwrap();

    let resp = server.execute(Request::new("{ slowSync nextSync }")).await;
    assert!(is_timeout_response(&resp));
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "outer:req_start",
            "inner:req_start",
            "outer:exec_start",
            "inner:exec_start",
            "inner:exec_cancel",
            "outer:exec_cancel",
            "inner:req_cancel",
            "outer:req_cancel",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn per_request_timeout_and_zero_duration_and_persisted_fast_path() {
    let ran = Arc::new(AtomicBool::new(false));
    let r = Arc::clone(&ran);

    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .timeout(Some(Duration::from_secs(30)))
        .timer(TokioTimer)
        .apq(ApqConfig::default())
        .query("slow", move |_| {
            r.store(true, Ordering::SeqCst);
            async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok("ok")
            }
        })
        .build()
        .unwrap();

    // Duration::ZERO aborts before running any resolver (even on persisted fast path).
    let resp = server
        .execute(Request::new("{ slow }").timeout(Duration::ZERO))
        .await;
    assert!(is_timeout_response(&resp));
    assert!(!ran.load(Ordering::SeqCst));

    // Per-request timeout tightens the 30s server timeout to 1s (virtual).
    let resp = server
        .execute(Request::new("{ slow }").timeout(Duration::from_secs(1)))
        .await;
    assert!(is_timeout_response(&resp));
    assert!(ran.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn incremental_defer_and_stream_abort_mid_stream_on_timeout() {
    struct HangingItemStream {
        emitted: bool,
        _flag: DropFlag,
    }
    impl Stream for HangingItemStream {
        type Item = i64;
        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if self.emitted {
                Poll::Pending
            } else {
                self.emitted = true;
                Poll::Ready(Some(1))
            }
        }
    }

    let defer_dropped = Arc::new(AtomicBool::new(false));
    let dd = Arc::clone(&defer_dropped);
    let stream_dropped = Arc::new(AtomicBool::new(false));
    let sd = Arc::clone(&stream_dropped);

    let server = Server::builder()
        .sdl("type Query { fast: String! slow: String! nums: [Int!]! }")
        .incremental_delivery(true)
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer)
        .query("fast", |_| Ok("now"))
        .query("slow", move |_| {
            let flag = DropFlag(Arc::clone(&dd));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok("later")
            }
        })
        .query("nums", move |_| {
            Ok(HangingItemStream {
                emitted: false,
                _flag: DropFlag(Arc::clone(&sd)),
            })
        })
        .build()
        .unwrap();

    // 1. @defer: initial payload succeeds, deferred fragment times out.
    let mut s = server
        .execute_incremental(Request::new("{ fast ... @defer { slow } }"))
        .await
        .expect("stream starts");
    let first = s.next().await.expect("initial payload");
    assert_eq!(
        first
            .data
            .as_ref()
            .and_then(Value::as_object)
            .and_then(|o| o.get("fast")),
        Some(&Value::from("now"))
    );
    assert!(!first.is_last());

    let second = s.next().await.expect("timeout payload");
    assert!(is_timeout_response(&second));
    assert!(second.is_last());
    let code = codes::REQUEST_TIMEOUT;
    assert_eq!(
        second.to_json_string(),
        format!(
            r#"{{"errors":[{{"message":"{REQUEST_TIMEOUT_MESSAGE}","extensions":{{"code":"{code}"}}}}],"hasNext":false}}"#
        )
    );
    assert!(s.next().await.is_none());
    assert!(defer_dropped.load(Ordering::SeqCst));

    // 2. @stream: initialCount: 1 succeeds, subsequent stream item hangs -> aborts stream.
    let mut s = server
        .execute_incremental(Request::new("{ nums @stream(initialCount: 1) }"))
        .await
        .expect("stream starts");
    let first = s.next().await.expect("initial payload");
    assert!(!first.is_last());
    let second = s.next().await.expect("timeout payload");
    assert!(is_timeout_response(&second));
    assert!(second.is_last());
    assert!(s.next().await.is_none());
    assert!(stream_dropped.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn subscription_setup_and_events_respect_timeout_without_killing_idle_stream() {
    struct ChannelStream(tokio::sync::mpsc::UnboundedReceiver<i64>);
    impl Stream for ChannelStream {
        type Item = i64;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.0.poll_recv(cx)
        }
    }

    let sub_setup_dropped = Arc::new(AtomicBool::new(false));
    let ssd = Arc::clone(&sub_setup_dropped);
    let event_resolver_dropped = Arc::new(AtomicBool::new(false));
    let erd = Arc::clone(&event_resolver_dropped);

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<i64>();
    let rx = Arc::new(Mutex::new(Some(rx)));

    let server = Server::builder()
        .sdl("type Query { ok: Boolean } type Subscription { hangSetup: Int! ticks: Tick! } type Tick { id: Int! detail: String! }")
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer)
        .query("ok", |_| Ok(true))
        .subscription("hangSetup", move |_| {
            let flag = DropFlag(Arc::clone(&ssd));
            async move {
                let _flag = flag;
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(stream::iter([1_i64]))
            }
        })
        .subscription("ticks", move |_| {
            let rx = rx.lock().unwrap().take().unwrap();
            Ok(ChannelStream(rx))
        })
        .subscription_event("ticks", |ctx| {
            let id = ctx.parent_value().as_i64().unwrap();
            Ok(Value::object([("id", Value::Int(id))]))
        })
        .resolver("Tick", "detail", move |ctx| {
            let id = ctx.parent_field::<i64>("id").unwrap();
            let flag = DropFlag(Arc::clone(&erd));
            async move {
                if id == 2 {
                    let _flag = flag;
                    tokio::time::sleep(Duration::from_secs(10)).await;
                }
                Ok(format!("tick-{id}"))
            }
        })
        .build()
        .unwrap();

    // 1. Slow subscription setup times out and drops subscribe future.
    let Err(err) = server
        .subscribe(Request::new("subscription { hangSetup }"))
        .await
    else {
        panic!("expected setup timeout");
    };
    assert!(is_timeout_response(&err));
    assert!(sub_setup_dropped.load(Ordering::SeqCst));

    // 2. Live subscription survives idle wait > 2x timeout, times out a slow
    //    event, and continues delivering subsequent events.
    let mut sub = server
        .subscribe(Request::new("subscription { ticks { id detail } }"))
        .await
        .expect("subscribed");

    // Wait longer than the 1s timeout with no events arriving: stream must stay alive!
    tokio::time::sleep(Duration::from_millis(2_100)).await;
    tx.send(1).unwrap();
    let e1 = sub.next().await.expect("first event after idle wait");
    assert_eq!(
        e1.to_json_string(),
        r#"{"data":{"ticks":{"id":1,"detail":"tick-1"}}}"#
    );

    // Event 2 hangs -> times out and drops its resolver future, without ending subscription.
    tx.send(2).unwrap();
    let e2 = sub.next().await.expect("timed out event");
    assert!(is_timeout_response(&e2));
    assert!(event_resolver_dropped.load(Ordering::SeqCst));

    // Event 3 still arrives and succeeds!
    tx.send(3).unwrap();
    let e3 = sub.next().await.expect("third event");
    assert_eq!(
        e3.to_json_string(),
        r#"{"data":{"ticks":{"id":3,"detail":"tick-3"}}}"#
    );

    drop(tx);
    assert!(sub.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn execute_document_enforces_timeout() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { slow: String! }")
        .async_resolver("Query", "slow", |_| async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(Value::from("never"))
        })
        .build()
        .unwrap();
    let doc = artemis_parser::parse("{ slow }").into_result().unwrap();
    let req = ExecutionRequest::new("{ slow }")
        // Virtual time, but cooperative checks read the real clock: stay generous.
        .timeout(Some(Duration::from_secs(1)))
        .timer(TokioTimer);
    let resp = execute_document(&schema, &doc, &req).await;
    assert!(is_timeout_response(&resp));
}

#[tokio::test]
async fn no_timeout_leaves_deadline_none() {
    let server = Server::builder()
        .sdl("type Query { check: Boolean! }")
        .query("check", |ctx| {
            assert!(ctx.deadline().is_none());
            assert!(ctx.remaining_timeout().is_none());
            assert!(ctx.cancellation().is_none());
            assert!(!ctx.is_cancelled());
            Ok(true)
        })
        .build()
        .unwrap();
    assert!(server.timeout().is_none());
    let resp = server.execute(Request::new("{ check }")).await;
    assert!(resp.is_ok());
}
