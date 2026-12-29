//! An example federated subgraph — an inventory service — built on
//! `artemis-server` and served over HTTP by `artemis-axum`. It is the
//! workspace's end-to-end test (`tests/end_to_end.rs` boots it on a
//! loopback port).
//!
//! It shows, in one small service:
//!
//! - an SDL file as the source of truth (`schema/inventory.graphql`), a
//!   Federation 2 subgraph with a `Product` entity keyed by `sku`;
//! - query and mutation resolvers registered by type and field name, and
//!   an async list (`products`, returning a `Stream` from `query`) whose items
//!   `@stream` sends one by one;
//! - a dataloader-backed entity reference resolver (`_entities`) and a
//!   dataloader-backed field (`Product.warehouse`), each batched once per
//!   level of the query;
//! - a custom scalar (`DateTime`);
//! - a domain error ([`InventoryError`]) mapped to GraphQL errors with
//!   `extensions.code`;
//! - per-request context built from an HTTP header (`x-user-id` →
//!   [`Viewer`]) by an `artemis-axum` context hook;
//! - a subscription (`stockChanged`) fed by `restock` through an
//!   in-process broadcast ([`Inventory::stock_changes`]), served over
//!   Server-Sent Events at `/graphql` (`Accept: text/event-stream`) and
//!   over WebSocket (`graphql-transport-ws`) at `/graphql/ws`, where the
//!   caller comes from the upgrade request's header or the
//!   `connection_init` payload (`{"x-user-id": "ada"}`).
//!
//! Run it with `cargo run -p artemis-example-subgraph` (add
//! `--features graphiql` for the IDE at <http://127.0.0.1:4001/graphql>).

pub mod datetime;
mod inventory;

use std::sync::Arc;

use artemis_axum::ws::{ConnectionData, ConnectionInit, ConnectionRejection, GraphQLWs};
use artemis_axum::{GraphQL, Shutdown};
use artemis_schema_first::SimpleObject;
use artemis_server::{Error, Id, Request, Server, Value, codes, stream};
use axum::Router;
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::IntoResponse;
use axum::routing::get;

pub use datetime::DateTime;
pub use inventory::{
    CHANGES_CAPACITY, Inventory, InventoryError, Product, ProductLoader, StockChanges, Warehouse,
    WarehouseLoader,
};

/// The subgraph schema.
pub const SCHEMA: &str = include_str!("../schema/inventory.graphql");

/// The header identifying the caller.
pub const USER_HEADER: &str = "x-user-id";

/// The authenticated caller, attached to requests that carry
/// [`USER_HEADER`].
#[derive(SimpleObject, Debug, Clone, PartialEq, Eq)]
pub struct Viewer {
    /// The caller's id.
    pub id: Id,
}

/// Build the subgraph's GraphQL server over `inventory`.
pub fn server(inventory: &Arc<Inventory>) -> Result<Server, artemis_server::BuildError> {
    Server::builder()
        .sdl_named("inventory.graphql", SCHEMA)
        // `@defer` / `@stream`: multipart over HTTP, payloads over SSE and WS.
        .incremental_delivery(true)
        .app_data_arc(Arc::clone(inventory))
        .loader(ProductLoader(Arc::clone(inventory)))
        .loader(WarehouseLoader(Arc::clone(inventory)))
        .scalar("DateTime", datetime::serialize, datetime::parse_value)
        .map_error_impl::<InventoryError>()
        .query("product", |ctx| {
            let loader = ctx.loader::<ProductLoader>()?;
            let sku = ctx.arg::<Id>("sku")?;
            Ok(async move { Ok(loader.load(sku.into_inner()).await?) })
        })
        // An async list: with `@stream` each product is sent as the stream
        // yields it, otherwise the stream is collected into the list.
        .query("products", |ctx| {
            let first = ctx.arg::<Option<usize>>("first")?.unwrap_or(10);
            let since = ctx.arg::<Option<DateTime>>("updatedSince")?;
            let inventory = ctx.data::<Inventory>()?;
            Ok(stream::iter(inventory.list(first, since)))
        })
        .query("me", |ctx| Ok(ctx.data_opt::<Viewer>().cloned()))
        .mutation("restock", |ctx| {
            if ctx.data_opt::<Viewer>().is_none() {
                return Err(
                    Error::new(format!("restocking requires the {USER_HEADER} header"))
                        .with_code(codes::UNAUTHENTICATED),
                );
            }
            let sku: Id = ctx.arg("sku")?;
            let quantity: i64 = ctx.arg("quantity")?;
            Ok(ctx.data::<Inventory>()?.restock(&sku, quantity)?)
        })
        .subscription("stockChanged", |ctx| {
            let sku = ctx.arg::<Option<Id>>("sku")?.map(Id::into_inner);
            Ok(ctx.data::<Inventory>()?.stock_changes(sku, Product::clone))
        })
        .resolver("Product", "warehouse", |ctx| {
            let loader = ctx.loader::<WarehouseLoader>()?;
            let code = ctx.parent::<Product>()?.warehouse.clone();
            Ok(async move {
                loader
                    .load(code.clone())
                    .await?
                    .ok_or_else(|| Error::internal_message(format!("warehouse {code} is missing")))
            })
        })
        .entity_loader::<ProductLoader>("Product", "sku")
        .build()
}

/// The context hook: attach a [`Viewer`] when [`USER_HEADER`] is present;
/// reject a request whose header is empty or not visible ASCII with `400`.
#[allow(clippy::needless_pass_by_value)]
pub fn viewer_from_headers(
    parts: Parts,
    request: Request,
) -> Result<Request, axum::response::Response> {
    let Some(header) = parts.headers.get(USER_HEADER) else {
        return Ok(request);
    };
    match header.to_str() {
        Ok(id) if !id.trim().is_empty() => Ok(request.data(Viewer {
            id: Id::from(id.trim()),
        })),
        _ => Err((
            StatusCode::BAD_REQUEST,
            format!("invalid {USER_HEADER} header"),
        )
            .into_response()),
    }
}

/// The WebSocket init hook: the caller is the upgrade request's
/// [`USER_HEADER`], or the `connection_init` payload's `"x-user-id"`
/// (browsers cannot set headers on a WebSocket); an empty or non-string id
/// is refused (`4403`).
#[allow(clippy::needless_pass_by_value)]
pub fn viewer_from_init(init: ConnectionInit) -> Result<ConnectionData, ConnectionRejection> {
    let header = init
        .parts()
        .headers
        .get(USER_HEADER)
        .map(|h| h.to_str().ok());
    let id = match (header, init.payload_field(USER_HEADER)) {
        (Some(header), _) => header,
        (None, Some(Value::String(id))) => Some(id.as_str()),
        (None, Some(Value::SharedStr(id))) => Some(id.as_ref()),
        (None, Some(_)) => None,
        (None, None) => return Ok(ConnectionData::new()),
    };
    match id.map(str::trim) {
        Some(id) if !id.is_empty() => Ok(ConnectionData::new().data(Viewer { id: Id::from(id) })),
        _ => Err(ConnectionRejection::new(format!("invalid {USER_HEADER}"))),
    }
}

/// The HTTP routes over `server`: GraphQL over HTTP and SSE at `/graphql`,
/// GraphQL over WebSocket at `/graphql/ws`, a liveness probe at `/health`.
/// When `shutdown` is triggered, WebSocket connections are closed with
/// `1001` and event streams end with `complete`. Shared by the three
/// example subgraphs, which differ only in how `server` is built.
pub fn routes(server: Server, shutdown: &Shutdown) -> Router {
    let ws = GraphQLWs::new(server.clone())
        .on_connection_init(viewer_from_init)
        .keep_alive(Some(std::time::Duration::from_secs(15)))
        .shutdown(shutdown.clone());
    let graphql = GraphQL::new(server)
        .context(viewer_from_headers)
        .shutdown(shutdown.clone());
    Router::new()
        .route_service("/graphql", graphql)
        .route_service("/graphql/ws", ws)
        .route("/health", get(|| async { "ok" }))
}

/// The HTTP application (see [`routes`]); its WebSocket connections and
/// event streams are never shut down (use [`serve`] for that).
pub fn app(inventory: &Arc<Inventory>) -> Result<Router, artemis_server::BuildError> {
    Ok(routes(server(inventory)?, &Shutdown::new()))
}

/// Serve [`routes`] over `server` on `listener` until `shutdown` resolves;
/// then WebSocket connections are closed with `1001`, event streams end
/// with `complete` (without that, an open subscription would keep the
/// graceful shutdown waiting forever) and in-flight HTTP requests finish.
pub async fn serve_with(
    listener: tokio::net::TcpListener,
    server: Server,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let ws_shutdown = Shutdown::new();
    let app = routes(server, &ws_shutdown);
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown.await;
            ws_shutdown.trigger();
        })
        .await
}

/// Serve the subgraph on `listener` until `shutdown` resolves.
pub async fn serve(
    listener: tokio::net::TcpListener,
    inventory: Arc<Inventory>,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let server = server(&inventory).map_err(std::io::Error::other)?;
    serve_with(listener, server, shutdown).await
}
