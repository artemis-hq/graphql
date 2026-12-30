//! Consolidated non-UI integration test suite for `artemis-schema-first`.
//!
//! Compile-fail trybuild diagnostics stay in `tests/ui.rs`.

use std::future::Future;

pub(crate) fn block_on<F: Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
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
