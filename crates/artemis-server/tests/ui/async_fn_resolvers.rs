use std::rc::Rc;

use artemis_server::{Ctx, EntityCtx, Error, Representation, Server, stream};

struct NotGraphQL;

async fn bad_item(_ctx: &Ctx<'_>) -> Result<NotGraphQL, Error> {
    Ok(NotGraphQL)
}

async fn missing_result(_ctx: &Ctx<'_>) -> i32 {
    42
}

async fn not_a_stream(_ctx: &Ctx<'_>) -> Result<i32, Error> {
    Ok(42)
}

async fn by_value_ctx(_ctx: Ctx<'_>) -> Result<i32, Error> {
    Ok(42)
}

async fn non_send_query(ctx: &Ctx<'_>) -> Result<i32, Error> {
    let rc = Rc::new(ctx.arg::<i32>("x")?);
    std::future::ready(()).await;
    Ok(*rc)
}

async fn non_send_subscription(
    _ctx: &Ctx<'_>,
) -> Result<stream::Iter<std::ops::Range<i32>>, Error> {
    let rc = Rc::new(1);
    std::future::ready(()).await;
    Ok(stream::iter(0..*rc))
}

async fn non_send_entity(
    _ctx: &EntityCtx<'_>,
    _rep: Representation,
) -> Result<i32, Error> {
    let rc = Rc::new(1);
    std::future::ready(()).await;
    Ok(*rc)
}

fn bad_return_types() {
    let _ = Server::builder()
        .sdl(
            "type Query { a: Int b: Int c: Int }
             type Subscription { ticks: Int! }",
        )
        .query_async_fn("a", bad_item)
        .query_async_fn("b", missing_result)
        .query_async_fn("c", by_value_ctx)
        .subscription_async_fn("ticks", not_a_stream);
}

fn non_send_futures() {
    let _ = Server::builder()
        .sdl(
            r#"
            extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
            type Query { a(x: Int!): Int }
            type Subscription { ticks: Int! }
            type User @key(fields: "id") { id: ID! }
            "#,
        )
        .query_async_fn("a", non_send_query)
        .subscription_async_fn("ticks", non_send_subscription)
        .entity_async_fn("User", non_send_entity);
}

fn main() {
    bad_return_types();
    non_send_futures();
}
