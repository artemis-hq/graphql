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

/// Install [`TokioTimer`] on `request` when neither `request` nor `server`
/// supplies a custom timer and any timeout or deadline is active.
#[inline]
pub(crate) fn attach_if_needed(
    request: &mut artemis_server::Request,
    server: &artemis_server::Server,
) {
    if request.timer.is_none()
        && server.timer().is_none()
        && (request.timeout.is_some() || request.deadline.is_some() || server.timeout().is_some())
    {
        request.timer = Some(transport_timer());
    }
}
