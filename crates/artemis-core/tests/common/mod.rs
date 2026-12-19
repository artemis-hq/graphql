//! Shared helpers for `artemis-core` integration test binaries.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use artemis_core::{BatchDispatcher, BoxFuture, Timer};
use artemis_dataloader::LoaderRegistry;

/// Run an async future to completion on a single-threaded Tokio runtime.
#[allow(dead_code)]
pub(crate) fn block_on<F: Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(fut)
}

/// Poll a future once with a no-op waker.
#[allow(dead_code)]
pub(crate) fn poll_once<F: Future>(fut: F) -> Poll<F::Output> {
    let mut cx = Context::from_waker(Waker::noop());
    pin!(fut).poll(&mut cx)
}

/// Parse a GraphQL document, panicking on syntax errors.
#[allow(dead_code)]
pub(crate) fn parse(src: &str) -> artemis_parser::Document {
    let out = artemis_parser::parse(src);
    assert!(out.is_ok(), "unexpected parse errors: {:?}", out.errors);
    out.document
}

/// Tokio-backed [`Timer`] compatible with `#[tokio::test(start_paused = true)]`.
#[allow(dead_code)]
pub(crate) struct TokioTimer;

impl Timer for TokioTimer {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Block the current thread until wall-clock time reaches or passes `deadline`.
///
/// Used by synchronous cooperative-cancellation tests where production code
/// checks `std::time::Instant::now() >= deadline`. Looping on the remaining
/// duration guarantees the deadline has actually elapsed even if OS sleep
/// wakes slightly early.
#[allow(dead_code)]
pub(crate) fn sleep_past_deadline(deadline: Option<Instant>) {
    let deadline = deadline.expect("timeout deadline configured");
    while let Some(rem) = deadline.checked_duration_since(Instant::now()) {
        std::thread::sleep(rem.saturating_add(Duration::from_millis(1)));
    }
}

/// Thin adapter exposing `artemis_dataloader::LoaderRegistry` as an
/// `artemis_core::BatchDispatcher`.
#[allow(dead_code)]
pub(crate) struct RegistryDispatcher(pub(crate) Arc<LoaderRegistry>);

impl BatchDispatcher for RegistryDispatcher {
    fn has_pending(&self) -> bool {
        self.0.has_pending()
    }

    fn dispatch(&self) -> BoxFuture<'_, usize> {
        Box::pin(self.0.dispatch_all())
    }
}
