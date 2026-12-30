//! Request context and dependency injection.
//!
//! Two kinds of injected values exist:
//!
//! - **application data**, registered once with
//!   [`crate::ServerBuilder::app_data`] and shared by every request
//!   (database pools, clients, configuration);
//! - **request data**, attached to each [`crate::Request`] with
//!   [`crate::Request::data`] by whoever receives the request (the HTTP
//!   transport, a test) — the authenticated user, request headers, a
//!   tenant id.
//!
//! Both are looked up by Rust type from a resolver's [`Ctx`] (or an entity
//! resolver's [`EntityCtx`]); request data shadows application data of the
//! same type. Dataloaders registered on the builder are created fresh for
//! every request and reached with [`Ctx::loader`].
//!
//! Nothing here knows about HTTP: a transport turns its request into a
//! [`crate::Request`] and puts whatever it extracted into request data.

mod app_data;
mod ctx;
mod entity_ctx;
mod extract;
mod shared;

pub(crate) use app_data::AppData;
pub use app_data::ContextData;
pub use ctx::Ctx;
pub(crate) use ctx::{bad_arg_value, missing_arg};
pub use entity_ctx::EntityCtx;
pub use extract::{FromCtx, FromEntityCtx, FromRequestCtx, RequestCtx};
pub use shared::LoaderContext;
pub(crate) use shared::{
    INST_STRIPES, LoaderObserverConfig, LoaderObserverFactory, ScopedLoaders, Shared,
    thread_inst_stripe,
};

#[cfg(test)]
mod scope_bug_tests {
    use std::collections::HashMap;
    use std::future::Future;
    use std::sync::{Arc, Barrier, mpsc};

    use artemis_core::RequestData;
    use artemis_dataloader::{BatchLoader, DataLoader};

    use super::*;
    use crate::error::ErrorPolicy;
    use crate::loaders::LoaderFactory;
    use crate::scope::{AcquiredScope, RequestScope};

    #[derive(Clone)]
    struct DummyLoader;

    impl BatchLoader for DummyLoader {
        type Key = i64;
        type Value = i64;
        type Error = std::convert::Infallible;

        fn load_batch(
            &self,
            keys: &[i64],
        ) -> impl Future<Output = Result<HashMap<i64, i64>, Self::Error>> + Send {
            std::future::ready(Ok(keys.iter().map(|&k| (k, k)).collect()))
        }
    }

    fn dummy_shared() -> Arc<Shared> {
        Arc::new(Shared::new(
            AppData::default(),
            ErrorPolicy::default(),
            vec![LoaderFactory::typed::<DummyLoader, _>(|_| {
                DataLoader::new(DummyLoader)
            })],
            LoaderObserverConfig::None,
        ))
    }

    fn assert_acquired_unused(shared: &Shared, msg: &str) {
        let AcquiredScope::ThreadLocal(scope) =
            crate::scope::acquire_scope(true, false, shared.server_id)
        else {
            panic!("expected ThreadLocal scope");
        };
        assert!(scope.is_unused(), "{msg}");
    }

    /// Bug RS-1a (TOCTOU + Acquire ordering in `recycle_scope`):
    /// If another handle holds an `Arc<RequestScope>` clone, initializes
    /// `OnceLock`, and drops its clone before or concurrently with
    /// `recycle_scope`, `recycle_scope` must NEVER place an initialized
    /// `RequestScope` into `SPARE_SCOPE`.
    #[test]
    fn recycle_scope_never_recycles_concurrently_initialized_scope() {
        const ROUNDS: usize = 100;
        let shared = dummy_shared();

        // Drain any leftover spare scope on this thread.
        let _ = crate::scope::acquire_scope(true, false, shared.server_id);

        // 1. Deterministic exclusivity check: a second strong `Arc` clone
        //    prevents `recycle_scope` from stashing the scope in `SPARE_SCOPE`.
        let scope = Arc::new(RequestScope::new(shared.server_id));
        let other = Arc::clone(&scope);
        crate::scope::recycle_scope(scope);
        let data = RequestData::new();
        let _ = other.loaders(&shared, &data);
        drop(other);
        assert_acquired_unused(
            &shared,
            "recycle_scope must not stash a scope while another Arc clone exists",
        );

        // 2. Bounded concurrency check using one persistent worker thread
        //    across 100 synchronized rounds (no repeated OS thread spawns).
        let (tx, rx) = mpsc::channel::<Arc<RequestScope>>();
        let barrier = Arc::new(Barrier::new(2));
        let worker_barrier = Arc::clone(&barrier);
        let worker_shared = Arc::clone(&shared);

        std::thread::scope(|s| {
            s.spawn(move || {
                let worker_data = RequestData::new();
                while let Ok(worker_scope) = rx.recv() {
                    worker_barrier.wait();
                    let _ = worker_scope.loaders(&worker_shared, &worker_data);
                    drop(worker_scope);
                    worker_barrier.wait();
                }
            });

            for _ in 0..ROUNDS {
                let scope = Arc::new(RequestScope::new(shared.server_id));
                tx.send(Arc::clone(&scope)).expect("worker alive");
                barrier.wait();
                crate::scope::recycle_scope(scope);
                barrier.wait();

                assert_acquired_unused(
                    &shared,
                    "TOCTOU bug: SPARE_SCOPE returned an ALREADY-INITIALIZED RequestScope!",
                );
            }
            drop(tx);
        });
    }

    /// Bug RS-1b (`Arc::strong_count(&scope) == 1` ignores `Weak` refs and
    /// lacks Acquire ordering; `Arc::get_mut` requires strict uniqueness):
    /// A scope with a live `Weak<RequestScope>` (which can be upgraded on
    /// another thread and initialized!) must NOT be recycled into `SPARE_SCOPE`.
    #[test]
    fn recycle_scope_does_not_recycle_while_weak_ref_exists() {
        let shared = dummy_shared();
        let data = RequestData::new();

        // Clear any leftover spare scope on this thread.
        let _ = crate::scope::acquire_scope(true, false, shared.server_id);

        let scope = Arc::new(RequestScope::new(shared.server_id));
        let weak = Arc::downgrade(&scope);
        crate::scope::recycle_scope(scope);

        // With `Arc::get_mut`, `scope` was dropped instead of recycled, so
        // `weak.upgrade()` returns `None` and the spare slot stays clean.
        if let Some(upgraded) = weak.upgrade() {
            let _ = upgraded.loaders(&shared, &data);
            drop(upgraded);
            assert_acquired_unused(
                &shared,
                "Weak reference upgraded and initialized a RequestScope sitting in SPARE_SCOPE!",
            );
        }
    }
}
