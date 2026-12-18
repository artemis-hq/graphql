use std::rc::Rc;

use artemis_axum::ws::{ConnectionData, GraphQLWs};
use artemis_server::Server;

fn server() -> Server {
    Server::builder()
        .sdl("type Query { ok: Boolean! }")
        .query("ok", |_| Ok(true))
        .build()
        .unwrap()
}

fn bad_ws_init_return(server: Server) {
    let _ = GraphQLWs::new(server.clone()).on_connection_init(|_init| 42);
    let _ = GraphQLWs::new(server.clone()).on_connection_init(|_init| Ok(42));
    let _ = GraphQLWs::new(server).on_connection_init(|_init| async move { 42 });
}

fn non_send_ws_init_future(server: Server) {
    let _ = GraphQLWs::new(server).on_connection_init(|_init| async move {
        let rc = Rc::new(1);
        std::future::ready(()).await;
        let _ = *rc;
        Ok(ConnectionData::new())
    });
}

fn unknown_init_method(server: Server) {
    let _ = GraphQLWs::new(server.clone()).on_connection_init(|init| {
        init.does_not_exist();
        Ok(ConnectionData::new())
    });
    let _ = GraphQLWs::new(server).on_connection_init(|init| async move {
        init.does_not_exist();
        Ok(ConnectionData::new())
    });
}

fn main() {
    let s = server();
    bad_ws_init_return(s.clone());
    non_send_ws_init_future(s.clone());
    unknown_init_method(s);
}
