//! Shared helpers for `artemis-server` integration tests.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use artemis_core::Timer;
use artemis_server::{BuildError, DiagnosticCode, Request, Response, Server, Value};

/// Sets an `AtomicBool` to `true` when dropped, verifying cancellation / unwind cleanup.
#[allow(dead_code)]
pub(crate) struct DropFlag(pub(crate) Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// [`Timer`] backed by `tokio::time::sleep` so tests can run under
/// `#[tokio::test(start_paused = true)]` without wall-clock sleeps.
#[allow(dead_code)]
pub(crate) struct TokioTimer;

impl Timer for TokioTimer {
    fn sleep(&self, duration: Duration) -> artemis_core::BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// Build a single-threaded Tokio runtime with all drivers enabled.
#[allow(dead_code)]
pub(crate) fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
}

/// Run an async future to completion on a single-threaded Tokio runtime.
#[allow(dead_code)]
pub(crate) fn block_on<F: Future>(fut: F) -> F::Output {
    rt().block_on(fut)
}

/// Execute `request` to completion on the current thread (the server
/// needs no async runtime).
#[allow(dead_code)]
pub(crate) fn run(server: &Server, request: Request) -> Response {
    artemis_test::block_on(server.execute(request))
}

/// Execute `query` and return the full response as JSON.
#[allow(dead_code)]
pub(crate) fn json(server: &Server, query: &str) -> String {
    run(server, Request::new(query)).to_json_string()
}

/// Execute `query`, assert there are no errors, and return `data` as JSON.
#[allow(dead_code)]
pub(crate) fn data(server: &Server, request: Request) -> String {
    let response = run(server, request);
    assert!(
        response.errors.is_empty(),
        "unexpected errors: {:#?}",
        response.errors
    );
    response.data.expect("data").to_json_string()
}

/// Build a constant [`Value`] from a GraphQL literal.
#[allow(dead_code)]
pub(crate) fn v(src: &str) -> Value {
    let ast = artemis_parser::parse_const_value(src).expect("valid constant value");
    Value::from_const_ast(&ast).expect("constant value")
}

/// The build error of a builder that must fail.
#[allow(dead_code)]
pub(crate) fn build_err(builder: artemis_server::ServerBuilder) -> BuildError {
    match builder.build() {
        Ok(_) => panic!("build should fail"),
        Err(e) => e,
    }
}

/// `(code, coordinate)` pairs of a build error, for exact assertions.
#[allow(dead_code)]
pub(crate) fn problems(err: &BuildError) -> Vec<(DiagnosticCode, Option<String>)> {
    err.diagnostics
        .iter()
        .map(|d| (d.code, d.coordinate.clone()))
        .collect()
}

/// The message of the single diagnostic with `code`.
#[allow(dead_code)]
pub(crate) fn message(err: &BuildError, code: DiagnosticCode) -> String {
    let found: Vec<_> = err.diagnostics_with_code(code).collect();
    assert_eq!(found.len(), 1, "expected one {code}: {err}");
    found[0].message.clone()
}
