use std::rc::Rc;

use artemis_axum::GraphQL;
use artemis_server::Server;

fn server() -> Server {
    Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .build()
        .unwrap()
}

fn bad_and_context_return(server: Server) {
    let _ = GraphQL::new(server.clone()).and_context(|_parts, _req| 42);
    let _ = GraphQL::new(server).and_context(|_parts, _req| async move { 42 });
}

fn non_send_and_context_future(server: Server) {
    let _ = GraphQL::new(server).and_context(|_parts, request| async move {
        let rc = Rc::new(1);
        std::future::ready(()).await;
        let _ = *rc;
        Ok(request)
    });
}

// The future must be `'static`: it cannot hold the borrowed `&Parts`.
fn borrowed_parts_held_by_future(server: Server) {
    let _ = GraphQL::new(server).and_context(|parts, request| async move {
        let _ = parts.headers.get("authorization");
        Ok(request)
    });
}

fn unknown_parts_method(server: Server) {
    let _ = GraphQL::new(server).and_context(|parts, request| {
        parts.does_not_exist();
        Ok(request)
    });
}

fn main() {
    let s = server();
    bad_and_context_return(s.clone());
    non_send_and_context_future(s.clone());
    borrowed_parts_held_by_future(s.clone());
    unknown_parts_method(s);
}
