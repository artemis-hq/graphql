//! Test helpers for Artemis subgraphs (the DGS test utilities / Spring
//! GraphQL `GraphQlTester` analog). Add it as a dev-dependency.
//!
//! - **In process, no transport** — [`Tester`] builds a request (query,
//!   variables, operation name, extensions, request data) and executes it
//!   on an [`artemis_server::Server`]; the [`TestResponse`] asserts on
//!   errors ([`TestResponse::assert_ok`], [`TestResponse::assert_error`]
//!   with [`ExpectedError`]) and data ([`TestResponse::assert_data`]), and
//!   extracts typed values by dotted path ([`TestResponse::get`], using the
//!   same `FromValue` conversions resolvers use for arguments).
//! - **Federation** — [`Tester::entities`] sends `_entities` with
//!   representations built by [`EntityRepresentation`], [`Tester::service_sdl`] queries
//!   `_service { sdl }`, and [`Tester::assert_subgraph_sdl`] checks that it
//!   is the loaded SDL and that the executable schema has the federation
//!   additions.
//! - **Streams** — [`TestRequest::subscribe`] and
//!   [`TestRequest::execute_incremental`] return a [`TestStream`] to take N
//!   responses, collect to the end, or poll what is ready now without
//!   waiting; [`TestStream::collect_incremental`] and [`merge_incremental`]
//!   merge `@defer` / `@stream` payloads into the complete result.
//! - **No runtime needed** — [`block_on`] is a dependency-free executor for
//!   plain `#[test]`s (core, the dataloader and the server are
//!   runtime-agnostic); everything also works with `.await` under
//!   `#[tokio::test]`.
//! - **HTTP** (feature `http`) — `http::HttpTester` drives an
//!   `artemis-axum` `tower::Service` in process: POST, GET, SSE and
//!   multipart responses decoded back into [`TestResponse`]s. **WebSocket**
//!   (feature `ws`) — `ws::WsClient`, a `graphql-transport-ws` client over
//!   an in-memory socket.
//!
//! Every helper wraps calls a test could write by hand
//! ([`Server::execute`](artemis_server::Server::execute), a `tower`
//! `oneshot`, …); nothing in the runtime crates depends on this one.
//!
//! # Example
//!
//! ```
//! use artemis_server::{Error, Server, Value};
//! use artemis_test::{ExpectedError, Tester};
//!
//! let server = Server::builder()
//!     .sdl(r#"
//!         type Query { product(sku: ID!): Product }
//!         type Product { sku: ID! stock: Int! }
//!     "#)
//!     .query("product", |ctx| {
//!         let sku: String = ctx.arg("sku")?;
//!         if sku == "nope" {
//!             return Err(Error::new("no such product").with_code("NOT_FOUND"));
//!         }
//!         Ok(Value::object([("sku", Value::from(sku)), ("stock", Value::from(3))]))
//!     })
//!     .build()
//!     .unwrap();
//! let tester = Tester::new(server);
//!
//! let ok = tester
//!     .query("query($sku: ID!) { product(sku: $sku) { sku stock } }")
//!     .variable("sku", "apollo-1")
//!     .execute_blocking();
//! ok.assert_ok();
//! assert_eq!(ok.get::<i64>("product.stock"), 3);
//!
//! tester
//!     .execute_blocking(r#"{ product(sku: "nope") { sku } }"#)
//!     .assert_error(ExpectedError::message("no such product").path("product").code("NOT_FOUND"))
//!     .assert_data(r#"{"product":null}"#);
//! ```
//!
//! # Features
//!
//! | Feature | Adds | Needs |
//! |---|---|---|
//! | `http` | `http`: in-process HTTP, SSE and multipart against `artemis-axum` | an async runtime for the service (tokio for SSE keep-alives) |
//! | `ws` | `ws`: an in-memory `graphql-transport-ws` client (implies `http`) | tokio |

// Assertion helpers: panicking with a composed message is the API
// (`if … { panic!(…) }` reads better than `assert!` with long messages), and
// expectations are passed by value so they can be built inline.
#![allow(
    clippy::manual_assert,
    clippy::format_push_string,
    clippy::needless_pass_by_value
)]

pub mod decode;
mod federation;
#[cfg(feature = "http")]
pub mod http;
mod incremental;
mod path;
mod response;
mod runtime;
mod stream;
mod tester;
#[cfg(feature = "ws")]
pub mod ws;

pub use artemis_server::{
    Ftv1DecodeError, Ftv1Error, Ftv1Location, Ftv1Node, Ftv1NodeId, Ftv1Timestamp, Ftv1Trace,
    decode_ftv1, decode_ftv1_bytes,
};
pub use federation::{EntityRepresentation, SERVICE_SDL_QUERY};
pub use incremental::{Incremental, MergeError, merge_incremental};
pub use path::PathError;
pub use response::{ExpectedError, TestResponse};
pub use runtime::{block_on, poll_once};
pub use stream::TestStream;
pub use tester::{TestRequest, Tester};

#[cfg(test)]
pub(crate) mod test_panic {
    use std::cell::{Cell, RefCell};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Once;

    thread_local! {
        static CAPTURING: Cell<bool> = const { Cell::new(false) };
        static LAST_LOCATION: RefCell<Option<(String, u32)>> = const { RefCell::new(None) };
    }

    fn install_hook() {
        static INIT: Once = Once::new();
        INIT.call_once(|| {
            let prev = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                if CAPTURING.with(Cell::get) {
                    if let Some(loc) = info.location() {
                        LAST_LOCATION.with(|slot| {
                            *slot.borrow_mut() = Some((loc.file().to_owned(), loc.line()));
                        });
                    }
                } else {
                    prev(info);
                }
            }));
        });
    }

    /// Run `f`, expecting a panic, and return `(message, file, line)`.
    pub(crate) fn capture(f: impl FnOnce()) -> (String, String, u32) {
        install_hook();
        LAST_LOCATION.with(|slot| *slot.borrow_mut() = None);
        CAPTURING.with(|c| c.set(true));
        let res = catch_unwind(AssertUnwindSafe(f));
        CAPTURING.with(|c| c.set(false));
        let payload = res.expect_err("expected a panic");
        let message = payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default();
        let (file, line) = LAST_LOCATION
            .with(|slot| slot.borrow_mut().take())
            .expect("panic hook recorded a location");
        (message, file, line)
    }
}
