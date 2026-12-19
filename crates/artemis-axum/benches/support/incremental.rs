//! Shared server and HTTP/multipart helpers for the `incremental`,
//! `incremental_allocs`, and `incremental_transport` benchmarks.

use std::hint::black_box;

use artemis_axum::GraphQL;
use artemis_server::{Request, Server, Value, stream as server_stream};
use axum::body::Body;
use http_body_util::BodyExt;
use tower::ServiceExt;

pub(crate) const SDL: &str = r"
type Item { id: ID! name: String! }
type Query {
  hello: String!
  slow: String!
  numbers(n: Int!): [Int!]!
  items(n: Int!): [Item!]!
}
";

pub(crate) fn server() -> Server {
    Server::builder()
        .sdl(SDL)
        .incremental_delivery(true)
        .query("hello", |_| Ok("world"))
        .query("slow", |_| Ok("later"))
        .query("numbers", |ctx| {
            let n: i64 = ctx.arg("n")?;
            Ok(server_stream::iter(0..n))
        })
        .query("items", |ctx| {
            let n: i64 = ctx.arg("n")?;
            Ok(server_stream::iter((0..n).map(|i| {
                Value::object([
                    ("id", Value::String(i.to_string())),
                    ("name", Value::String(format!("item {i}"))),
                ])
            })))
        })
        .build()
        .expect("valid server")
}

pub(crate) fn post_request(query: &str, accept: &'static str) -> http::Request<Body> {
    http::Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", accept)
        .body(Body::from(format!(r#"{{"query":"{query}"}}"#)))
        .unwrap()
}

pub(crate) async fn direct_all(server: &Server, query: &str, encode: bool) -> usize {
    let mut payloads = server
        .execute_incremental(Request::new(query))
        .await
        .unwrap();
    let mut n = 0;
    while let Some(payload) = payloads.next().await {
        if encode {
            black_box(payload.to_json_string());
        } else {
            black_box(&payload);
        }
        n += 1;
    }
    n
}

pub(crate) async fn multipart_all(http: &GraphQL, query: &str) -> usize {
    let response = http
        .clone()
        .oneshot(post_request(query, "multipart/mixed"))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let mut body = response.into_body();
    let mut parts = 0;
    while let Some(frame) = body.frame().await {
        let frame = frame.expect("multipart frame");
        if let Ok(data) = frame.into_data() {
            if data.starts_with(b"\r\n---\r\n") {
                parts += 1;
            }
            black_box(data);
        }
    }
    parts
}

pub(crate) async fn merged_json(http: &GraphQL, query: &str) -> usize {
    let response = http
        .clone()
        .oneshot(post_request(query, "application/json"))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    black_box(bytes.len())
}
