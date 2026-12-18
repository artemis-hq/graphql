//! Shared helpers for `artemis-core` integration test binaries.

use std::future::Future;
use std::sync::Arc;

use artemis_core::{BatchDispatcher, BoxFuture};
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

/// Parse a GraphQL document, panicking on syntax errors.
#[allow(dead_code)]
pub(crate) fn parse(src: &str) -> artemis_parser::Document {
    let out = artemis_parser::parse(src);
    assert!(out.is_ok(), "unexpected parse errors: {:?}", out.errors);
    out.document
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
