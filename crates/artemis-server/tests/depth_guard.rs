//! Forwarding smoke tests for `ServerBuilder::max_depth` across `execute`,
//! `execute_incremental`, and `subscribe`. Depth-limit semantics and stack
//! safety are covered exhaustively in `artemis-core`.

use artemis_server::{DEFAULT_MAX_DEPTH, Request, Server, Value, stream};

fn block_on<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("tokio runtime")
        .block_on(fut)
}

fn build_server(
    configure: impl FnOnce(artemis_server::ServerBuilder) -> artemis_server::ServerBuilder,
) -> Server {
    let sdl = r"
        type Query { kid: Node }
        type Subscription { kid: Node }
        type Node { a: Int! kid: Node }
    ";
    let node_val = || Value::object([("a", Value::Int(1))]);
    let b = Server::builder()
        .sdl(sdl)
        .incremental_delivery(true)
        .query("kid", move |_| Ok(node_val()))
        .resolver("Node", "kid", move |_| Ok(node_val()))
        .subscription("kid", move |_| Ok(stream::iter([node_val()])));
    configure(b).build().expect("valid server")
}

#[test]
fn server_builder_forwards_max_depth_across_entry_points() {
    let default_server = build_server(|b| b);
    assert_eq!(default_server.max_depth(), Some(DEFAULT_MAX_DEPTH));

    // Tight limit enforced across execute, execute_incremental, and subscribe.
    let tight = build_server(|b| b.max_depth(Some(2)));
    assert_eq!(tight.max_depth(), Some(2));
    assert!(block_on(tight.execute(Request::new("{ kid { a } }"))).is_ok());

    let r = block_on(tight.execute(Request::new("{ kid { kid { a } } }")));
    assert!(r.data.is_none());
    assert_eq!(
        r.errors[0].message,
        "Query depth 3 exceeds maximum allowed depth of 2."
    );

    let Err(r) =
        block_on(tight.execute_incremental(Request::new("{ kid { kid { ... @defer { a } } } }")))
    else {
        panic!("expected depth request error");
    };
    assert_eq!(
        r.errors[0].message,
        "Query depth 3 exceeds maximum allowed depth of 2."
    );

    let Err(r) = block_on(tight.subscribe(Request::new("subscription { kid { kid { a } } }")))
    else {
        panic!("expected depth request error");
    };
    assert_eq!(
        r.errors[0].message,
        "Query depth 3 exceeds maximum allowed depth of 2."
    );

    // Opting out disables the built-in limit.
    let unlimited = build_server(|b| b.max_depth(None));
    assert_eq!(unlimited.max_depth(), None);
    assert!(block_on(unlimited.execute(Request::new("{ kid { kid { a } } }"))).is_ok());
}
