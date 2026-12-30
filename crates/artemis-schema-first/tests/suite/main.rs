//! Consolidated non-UI integration test suite for `artemis-schema-first`.
//!
//! Compile-fail trybuild diagnostics stay in `tests/ui.rs`.

use std::future::Future;
use std::sync::OnceLock;

pub(crate) fn block_on<F: Future>(fut: F) -> F::Output {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("tokio runtime")
    })
    .block_on(fut)
}

mod behaviour;
mod extractors;
mod list_streams;
mod local_context;
mod representation;
mod sdl_checked;
mod simple_object;
mod subscriptions;
