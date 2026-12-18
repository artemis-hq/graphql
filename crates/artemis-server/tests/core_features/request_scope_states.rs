//! Regression tests for the `RequestScope` + thread-local `ACTIVE_SCOPE` /
//! `SPARE_SCOPE` / `ScopeGuard` / `RecycleScope` state machine
//! (`spec/RequestScope.tla`, `spec/asis/RequestScopeAsIs.tla`).

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};

use artemis_core::ExecutionRequest;
use artemis_dataloader::{BatchLoader, DataLoader};
use artemis_server::{Request, Server};

use crate::common::run;

/// Minimal runtime-agnostic `block_on` with zero thread-local state so TLS
/// destruction tests isolate `artemis-server`'s own thread-locals.
fn poll_to_ready<F: Future>(fut: F) -> F::Output {
    let mut fut = std::pin::pin!(fut);
    let waker = futures_util::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            return out;
        }
    }
}

#[derive(Clone)]
struct TaggedLoader(&'static str);

impl BatchLoader for TaggedLoader {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, Self::Error>> + Send {
        let tag = self.0;
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| (k, format!("{tag}-{k}")))
            .collect()))
    }
}

#[derive(Clone)]
struct SecondLoader(&'static str);

impl BatchLoader for SecondLoader {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, Self::Error>> + Send {
        let tag = self.0;
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| (k, format!("{tag}-2-{k}")))
            .collect()))
    }
}

#[derive(Clone)]
struct ThirdLoader(&'static str);

impl BatchLoader for ThirdLoader {
    type Key = i64;
    type Value = String;
    type Error = std::convert::Infallible;

    fn load_batch(
        &self,
        keys: &[i64],
    ) -> impl Future<Output = Result<HashMap<i64, String>, Self::Error>> + Send {
        let tag = self.0;
        std::future::ready(Ok(keys
            .iter()
            .map(|&k| (k, format!("{tag}-3-{k}")))
            .collect()))
    }
}

/// Bug RS-2a (cross-server TLS bleed, `NoCrossServerOrRequestBleed`):
/// While Server A is executing via `Server::execute` (with its `ACTIVE_SCOPE`
/// initialized), calling `artemis_core::execute(server_b.schema(), ...)`
/// directly must NOT allow Server B's resolvers to read Server A's dataloader.
#[test]
fn direct_core_execute_on_second_server_does_not_bleed_active_scope() {
    let server_b = Arc::new(
        Server::builder()
            .sdl("type Query { item: String }")
            .expose_internal_errors(true)
            .loader(TaggedLoader("server-b"))
            .query("item", |ctx| {
                let loader = ctx.loader::<TaggedLoader>()?;
                Ok(async move { Ok(loader.load(1).await?.unwrap_or_default()) })
            })
            .build()
            .expect("server_b builds"),
    );

    let b_ref = Arc::clone(&server_b);
    let server_a = Server::builder()
        .sdl("type Query { outer: String }")
        .expose_internal_errors(true)
        .loader(TaggedLoader("server-a"))
        .query("outer", move |ctx| {
            // Initialize Server A's RequestScope in ACTIVE_SCOPE.
            let loader_a = ctx.loader::<TaggedLoader>()?;
            let b = Arc::clone(&b_ref);
            Ok(async move {
                let a_val = loader_a.load(1).await?.unwrap_or_default();
                let b_resp = artemis_core::execute(b.schema(), ExecutionRequest::new("{ item }")).await;
                // Server B has no scope bound for Server B, so its loader lookup
                // must fail cleanly instead of reading Server A's loader!
                assert!(
                    !b_resp.errors.is_empty(),
                    "expected missing loader error for direct core::execute on Server B, got data={:?}",
                    b_resp.data
                );
                Ok(a_val)
            })
        })
        .build()
        .expect("server_a builds");

    let resp = run(&server_a, Request::new("{ outer }"));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"outer":"server-a-1"}"#
    );
}

/// Bug RS-2b (cross-server uninitialized scope poisoning, `NoScopePoisoning`):
/// While Server A's `ACTIVE_SCOPE` is still uninitialized, calling
/// `artemis_core::execute(server_b.schema(), ...)` directly must NOT initialize
/// Server A's `RequestScope` with Server B's `ScopedLoaders` (which would
/// poison Server A and panic on `debug_assert_eq!(idx, 0)` or OOB when Server A
/// later requests its own loader at `idx = 1`).
#[test]
fn direct_core_execute_on_second_server_does_not_poison_uninit_active_scope() {
    let server_b = Arc::new(
        Server::builder()
            .sdl("type Query { item: String }")
            .expose_internal_errors(true)
            .loader(TaggedLoader("server-b"))
            .query("item", |ctx| {
                let loader = ctx.loader::<TaggedLoader>()?;
                Ok(async move { Ok(loader.load(1).await?.unwrap_or_default()) })
            })
            .build()
            .expect("server_b builds"),
    );

    let b_ref = Arc::clone(&server_b);
    let server_a = Server::builder()
        .sdl("type Query { poison: Child } type Child { second: String }")
        .expose_internal_errors(true)
        .loader(TaggedLoader("server-a"))
        .loader(SecondLoader("server-a"))
        .query("poison", move |_ctx| {
            // Do NOT touch Server A's loaders yet — ACTIVE_SCOPE is uninitialized!
            let b = Arc::clone(&b_ref);
            async move {
                let b_resp =
                    artemis_core::execute(b.schema(), ExecutionRequest::new("{ item }")).await;
                assert!(
                    !b_resp.errors.is_empty(),
                    "direct core::execute on Server B must not initialize Server A's scope; got data={:?}",
                    b_resp.data
                );
                Ok(artemis_server::Value::object::<&str>([]))
            }
        })
        .resolver("Child", "second", |ctx| {
            // Runs strictly AFTER `poison` returns. Server A asks for its own
            // loader at idx = 1. If Server B poisoned Server A's RequestScope
            // with ScopedLoaders::Single, this panics on debug_assert_eq!(idx, 0)!
            let loader = ctx.loader::<SecondLoader>()?;
            Ok(async move { Ok(loader.load(7).await?.unwrap_or_default()) })
        })
        .build()
        .expect("server_a builds");

    let resp = run(&server_a, Request::new("{ poison { second } }"));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"poison":{"second":"server-a-2-7"}}"#
    );
}

/// Bug RS-2c (cross-server OOB panic in both debug and release builds):
/// Server A initializes `ScopedLoaders::Many` (len 2); Server B has 3 loaders
/// and requests `idx = 2` via direct `artemis_core::execute`. Must return an
/// error, never panic with index out of bounds!
#[test]
fn direct_core_execute_with_more_loaders_does_not_panic_oob() {
    let server_b = Arc::new(
        Server::builder()
            .sdl("type Query { third: String }")
            .expose_internal_errors(true)
            .loader(TaggedLoader("b"))
            .loader(SecondLoader("b"))
            .loader(ThirdLoader("b"))
            .query("third", |ctx| {
                let loader = ctx.loader::<ThirdLoader>()?;
                Ok(async move { Ok(loader.load(9).await?.unwrap_or_default()) })
            })
            .build()
            .expect("server_b builds"),
    );

    let b_ref = Arc::clone(&server_b);
    let server_a = Server::builder()
        .sdl("type Query { outer: String }")
        .expose_internal_errors(true)
        .loader(TaggedLoader("a"))
        .loader(SecondLoader("a"))
        .query("outer", move |ctx| {
            let loader_a = ctx.loader::<TaggedLoader>()?;
            let b = Arc::clone(&b_ref);
            Ok(async move {
                let val = loader_a.load(1).await?.unwrap_or_default();
                let b_resp =
                    artemis_core::execute(b.schema(), ExecutionRequest::new("{ third }")).await;
                assert!(
                    !b_resp.errors.is_empty(),
                    "expected missing loader error on Server B, got {:?}",
                    b_resp.data
                );
                Ok(val)
            })
        })
        .build()
        .expect("server_a builds");

    let resp = run(&server_a, Request::new("{ outer }"));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
}

/// Bug RS-4a (`NoTlsTeardownPanic`):
/// Calling `Server::execute` from a `thread_local!` destructor (after
/// `artemis-server`'s own TLS slots have been destroyed) must NOT panic in
/// `take_spare_scope` / `ScopeGuard::enter` / `loader_at`, and dataloaders
/// still work by falling back to `RequestData` storage.
#[test]
fn execute_during_tls_destruction_does_not_panic() {
    struct RunOnDrop {
        server: Option<Arc<Server>>,
        result: Arc<std::sync::Mutex<Option<String>>>,
    }

    impl Drop for RunOnDrop {
        fn drop(&mut self) {
            if let Some(server) = self.server.take() {
                let resp = poll_to_ready(server.execute(Request::new("{ item }")));
                assert!(resp.errors.is_empty(), "{:?}", resp.errors);
                *self.result.lock().unwrap() = Some(resp.data.unwrap().to_json_string());
            }
        }
    }

    thread_local! {
        static TEARDOWN_HOOK: RefCell<Option<RunOnDrop>> = const { RefCell::new(None) };
    }

    let server = Arc::new(
        Server::builder()
            .sdl("type Query { item: String noop: Boolean! }")
            .expose_internal_errors(true)
            .loader(TaggedLoader("teardown"))
            .query("item", |ctx| {
                let loader = ctx.loader::<TaggedLoader>()?;
                Ok(async move { Ok(loader.load(42).await?.unwrap_or_default()) })
            })
            .query("noop", |_| Ok(true))
            .build()
            .expect("server builds"),
    );

    let result = Arc::new(std::sync::Mutex::new(None));
    let server_for_thread = Arc::clone(&server);
    let result_for_thread = Arc::clone(&result);

    let handle = std::thread::spawn(move || {
        // Initialize TEARDOWN_HOOK FIRST so Rust destroys artemis-server's
        // TLS slots BEFORE running TEARDOWN_HOOK's Drop (LIFO TLS destruction).
        TEARDOWN_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(RunOnDrop {
                server: Some(Arc::clone(&server_for_thread)),
                result: result_for_thread,
            });
        });

        // Touch artemis-server's TLS slots AFTER TEARDOWN_HOOK so they are
        // registered later and destroyed earlier when this thread exits.
        let resp = poll_to_ready(server_for_thread.execute(Request::new("{ noop }")));
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    });

    handle
        .join()
        .expect("thread must not panic during TLS destruction");
    assert_eq!(
        result.lock().unwrap().as_deref(),
        Some(r#"{"item":"teardown-42"}"#)
    );
}

/// Bug RS-4b (`NoTlsTeardownPanic` on `ScopeGuard::enter` / `loader_at`):
/// Polling a pre-created `Server::execute` future (created while TLS was live
/// and yielded once) during thread-local destruction must NOT panic in
/// `ScopeGuard::enter` or `loader_at`.
#[test]
fn polling_precreated_execute_future_during_tls_destruction_does_not_panic() {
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

    type BoxExecFut = Pin<Box<dyn Future<Output = artemis_server::Response>>>;

    struct PollOnDrop(Option<BoxExecFut>);

    impl Drop for PollOnDrop {
        fn drop(&mut self) {
            if let Some(fut) = self.0.take() {
                let _resp = poll_to_ready(fut);
            }
        }
    }

    thread_local! {
        static FUTURE_HOOK: RefCell<Option<PollOnDrop>> = const { RefCell::new(None) };
    }

    let server = Arc::new(
        Server::builder()
            .sdl("type Query { delayed: String }")
            .expose_internal_errors(true)
            .loader(TaggedLoader("delayed"))
            .query("delayed", |ctx| {
                let loader = ctx.loader::<TaggedLoader>();
                async move {
                    YieldOnce(false).await;
                    let loader = loader?;
                    Ok(loader.load(1).await?.unwrap_or_default())
                }
            })
            .build()
            .expect("server builds"),
    );

    let handle = std::thread::spawn(move || {
        // Initialize FUTURE_HOOK FIRST so artemis-server's TLS destroys before it.
        FUTURE_HOOK.with(|slot| {
            *slot.borrow_mut() = Some(PollOnDrop(None));
        });

        // Create and poll the future once so it initializes artemis-server's
        // TLS and yields in Pending state (holding its scope in the future).
        let mut fut: BoxExecFut =
            Box::pin(async move { server.execute(Request::new("{ delayed }")).await });
        let waker = futures_util::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));

        FUTURE_HOOK.with(|slot| {
            slot.borrow_mut().as_mut().unwrap().0 = Some(fut);
        });
    });

    handle
        .join()
        .expect("polling a pre-created future during TLS destruction must not panic");
}

/// Recycling across two different servers on the same thread must rebind the
/// scope's server owner so Server B can still use its own loaders after
/// reusing Server A's untouched recycled scope.
#[test]
fn recycled_scope_rebinds_owner_across_servers_on_same_thread() {
    let created_a = Arc::new(AtomicUsize::new(0));
    let created_a_ref = Arc::clone(&created_a);
    let server_a = Server::builder()
        .sdl("type Query { noop: Boolean! }")
        .loader_factory(move || {
            created_a_ref.fetch_add(1, Ordering::SeqCst);
            DataLoader::new(TaggedLoader("a"))
        })
        .query("noop", |_| Ok(true))
        .build()
        .expect("server_a builds");

    let server_b = Server::builder()
        .sdl("type Query { item: String! }")
        .expose_internal_errors(true)
        .loader(TaggedLoader("b"))
        .query("item", |ctx| {
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { Ok(loader.load(5).await?.unwrap_or_default()) })
        })
        .build()
        .expect("server_b builds");

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        // Server A runs without touching loaders -> recycles untouched scope into SPARE_SCOPE.
        let r_a = server_a.execute(Request::new("{ noop }")).await;
        assert!(r_a.errors.is_empty(), "{:?}", r_a.errors);
        assert_eq!(created_a.load(Ordering::SeqCst), 0);

        // Server B runs on the same thread -> pops recycled scope from SPARE_SCOPE,
        // rebinds owner to Server B, and resolves its own loader cleanly!
        let r_b = server_b.execute(Request::new("{ item }")).await;
        assert!(r_b.errors.is_empty(), "{:?}", r_b.errors);
        assert_eq!(r_b.data.unwrap().to_json_string(), r#"{"item":"b-5"}"#);
    });
}

/// Panic unwind inside a nested `Server::execute` poll restores the outer
/// request's `ACTIVE_SCOPE` via `ScopeGuard::drop`, so the outer request
/// continues using its own dataloader cleanly.
#[test]
fn panic_unwind_in_nested_execute_restores_outer_active_scope() {
    let panicking_inner = Arc::new(
        Server::builder()
            .sdl("type Query { boom: String }")
            .loader(TaggedLoader("inner"))
            .query("boom", |_ctx| -> Result<String, artemis_server::Error> {
                panic!("simulated resolver panic inside nested execute");
            })
            .build()
            .expect("inner builds"),
    );

    let inner_ref = Arc::clone(&panicking_inner);
    let outer = Server::builder()
        .sdl("type Query { run: Child } type Child { after: String }")
        .expose_internal_errors(true)
        .loader(TaggedLoader("outer"))
        .query("run", move |_ctx| {
            let inner = Arc::clone(&inner_ref);
            async move {
                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    poll_to_ready(inner.execute(Request::new("{ boom }")))
                }));
                assert!(res.is_err(), "inner execute should have panicked");
                Ok(artemis_server::Value::object::<&str>([]))
            }
        })
        .resolver("Child", "after", |ctx| {
            // Outer's ACTIVE_SCOPE must have been restored on unwind!
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { Ok(loader.load(3).await?.unwrap_or_default()) })
        })
        .build()
        .expect("outer builds");

    let resp = run(&outer, Request::new("{ run { after } }"));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        resp.data.unwrap().to_json_string(),
        r#"{"run":{"after":"outer-3"}}"#
    );
}

/// Dropping a pending `Server::execute` future mid-flight drops `exec.dispatcher`
/// before `ScopeOwner::finish` runs, cleanly recycling unused scopes and leaving
/// `ACTIVE_SCOPE` empty for subsequent requests.
#[test]
fn cancelled_execute_future_drops_dispatcher_and_recycles_cleanly() {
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

    let server = Server::builder()
        .sdl("type Query { slow: Boolean! item: String! }")
        .expose_internal_errors(true)
        .loader(TaggedLoader("ok"))
        .query("slow", |_ctx| async {
            YieldOnce(false).await;
            Ok(true)
        })
        .query("item", |ctx| {
            let loader = ctx.loader::<TaggedLoader>()?;
            Ok(async move { Ok(loader.load(8).await?.unwrap_or_default()) })
        })
        .build()
        .expect("server builds");

    // Poll once (Pending), then drop the future mid-flight.
    {
        let mut fut = std::pin::pin!(server.execute(Request::new("{ slow }")));
        let waker = futures_util::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }

    // Subsequent request on the same thread reuses the recycled scope cleanly.
    let resp = poll_to_ready(server.execute(Request::new("{ item }")));
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(resp.data.unwrap().to_json_string(), r#"{"item":"ok-8"}"#);
}
