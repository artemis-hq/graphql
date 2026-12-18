//! Runtime [`Timer`](artemis_server::Timer) adapter for tokio.

use std::sync::Arc;

use artemis_server::Timer;

/// [`artemis_server::Timer`] backed by `tokio::time::sleep`.
///
/// Automatically installed by [`crate::GraphQL`],
/// [`crate::GraphQLRequest::execute`], and `GraphQLWs` whenever the server or
/// request does not provide a custom timer. You can also pass `TokioTimer`
/// directly to [`artemis_server::ServerBuilder::timer`] (for example when
/// testing `Server::execute` directly under `tokio::time::pause()`).
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioTimer;

impl Timer for TokioTimer {
    fn sleep(&self, duration: std::time::Duration) -> artemis_core::BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Shared [`TokioTimer`] handle.
pub(crate) fn transport_timer() -> Arc<dyn Timer> {
    static SHARED: std::sync::OnceLock<Arc<dyn Timer>> = std::sync::OnceLock::new();
    Arc::clone(SHARED.get_or_init(|| Arc::new(TokioTimer)))
}
