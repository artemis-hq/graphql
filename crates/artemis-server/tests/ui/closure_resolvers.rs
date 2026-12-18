use std::rc::Rc;

use artemis_server::Server;

struct NotGraphQL;

fn bad_return_type() {
    let _ = Server::builder()
        .sdl("type Query { a: Int b: Int c: Int }")
        .query("a", |_ctx| Ok(NotGraphQL))
        .query("b", |_ctx| 42)
        .query("c", |_ctx| async move { 42 });
}

fn non_send_future() {
    let _ = Server::builder()
        .sdl("type Query { a: Int b(x: Int!): Int }")
        .query("a", |_ctx| async move {
            let rc = Rc::new(1);
            std::future::ready(()).await;
            Ok(*rc)
        })
        .query("b", |ctx| {
            let x: i32 = ctx.arg("x")?;
            Ok(async move {
                let rc = Rc::new(x);
                std::future::ready(()).await;
                Ok(*rc)
            })
        });
}

fn unknown_ctx_method() {
    let _ = Server::builder()
        .sdl("type Query { a: Int b: Int }")
        .query("a", |ctx| ctx.does_not_exist())
        .query("b", |ctx| {
            let _ = ctx.does_not_exist();
            async move { Ok(1) }
        });
}

fn main() {
    bad_return_type();
    non_send_future();
    unknown_ctx_method();
}
