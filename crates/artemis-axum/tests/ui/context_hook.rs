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

fn bad_context_return(server: Server) {
    let _ = GraphQL::new(server.clone()).context(|_parts, _req| 42);
    let _ = GraphQL::new(server.clone()).context(|_parts, _req| Ok(42));
    let _ = GraphQL::new(server).context(|_parts, _req| async move { 42 });
}

fn non_send_context_future(server: Server) {
    let _ = GraphQL::new(server).context(|_parts, request| async move {
        let rc = Rc::new(1);
        std::future::ready(()).await;
        let _ = *rc;
        Ok(request)
    });
}

fn unknown_parts_method(server: Server) {
    let _ = GraphQL::new(server.clone()).context(|parts, request| {
        parts.does_not_exist();
        Ok(request)
    });
    let _ = GraphQL::new(server).context(|parts, request| async move {
        parts.does_not_exist();
        Ok(request)
    });
}

fn main() {
    let s = server();
    bad_context_return(s.clone());
    non_send_context_future(s.clone());
    unknown_parts_method(s);
}
