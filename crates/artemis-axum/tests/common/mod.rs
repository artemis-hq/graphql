//! Shared fixtures: a small server and in-process HTTP helpers.

use std::fmt::Write as _;

use artemis_axum::GraphQL;
use artemis_core::{Value, json};
use artemis_server::{Error, Server};
use axum::body::Body;
use http::{HeaderMap, Method, Request, StatusCode};
use tower::ServiceExt;

pub(crate) const GQL: &str = "application/graphql-response+json; charset=utf-8";
pub(crate) const JSON: &str = "application/json; charset=utf-8";

/// The `x-user` header value, attached by context hooks.
pub(crate) struct User(pub(crate) String);

pub(crate) fn server() -> Server {
    Server::builder()
        .sdl(
            r#"
            type Query {
                hello(name: String = "world"): String!
                me: String
                fail: String
                mustFail: String!
                ext(key: String!): String
            }
            type Mutation { incr(by: Int!): Int! }
            type Subscription { ticks: Int! }
            "#,
        )
        .query("hello", |ctx| {
            let name: String = ctx.arg("name")?;
            Ok(format!("Hello, {name}!"))
        })
        .query("me", |ctx| Ok(ctx.data_opt::<User>().map(|u| u.0.clone())))
        .query("fail", |_| {
            Err::<String, _>(Error::new("boom").with_code("BOOM"))
        })
        .query("mustFail", |_| Err::<String, _>(Error::new("bubbles")))
        .query("ext", |ctx| {
            let key: String = ctx.arg("key")?;
            Ok(ctx
                .request_extensions()
                .and_then(|e| e.get(key.as_str()))
                .map(Value::to_json_string))
        })
        .mutation("incr", |ctx| Ok(ctx.arg::<i64>("by")? + 1))
        .subscription("ticks", |_| Ok(artemis_server::stream::iter(0..3_i64)))
        .build()
        .expect("valid server")
}

pub(crate) fn service() -> GraphQL {
    GraphQL::new(server())
}

/// A decoded HTTP response.
#[derive(Debug)]
pub(crate) struct Reply {
    pub(crate) status: StatusCode,
    pub(crate) headers: HeaderMap,
    pub(crate) body: String,
}

impl Reply {
    pub(crate) fn content_type(&self) -> &str {
        self.headers
            .get("content-type")
            .map_or("", |v| v.to_str().unwrap())
    }

    pub(crate) fn json(&self) -> Value {
        json::parse(&self.body).unwrap_or_else(|e| panic!("{e}: {}", self.body))
    }

    /// `data` (absent → `None`).
    pub(crate) fn data(&self) -> Option<Value> {
        self.json().as_object().unwrap().get("data").cloned()
    }

    /// The `errors[].message`s.
    pub(crate) fn error_messages(&self) -> Vec<String> {
        self.json()
            .as_object()
            .unwrap()
            .get("errors")
            .and_then(Value::as_list)
            .unwrap_or_default()
            .iter()
            .map(|e| {
                e.as_object()
                    .unwrap()
                    .get("message")
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect()
    }

    /// Assert a well-formed GraphQL error response with one error
    /// containing `needle`.
    #[track_caller]
    pub(crate) fn assert_error(&self, status: StatusCode, needle: &str) {
        assert_eq!(self.status, status, "{}", self.body);
        assert!(self.data().is_none(), "{}", self.body);
        let messages = self.error_messages();
        assert!(
            messages.iter().any(|m| m.contains(needle)),
            "{needle:?} not in {messages:?}"
        );
    }
}

pub(crate) async fn send<S>(svc: S, request: Request<Body>) -> Reply
where
    S: tower::Service<Request<Body>, Response = axum::response::Response>,
    S::Error: std::fmt::Debug,
{
    let response = svc.oneshot(request).await.expect("infallible");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    Reply {
        status,
        headers,
        body: String::from_utf8(bytes.to_vec()).unwrap(),
    }
}

/// Send `request` and parse the full response body as JSON.
pub(crate) async fn send_json<S>(svc: S, request: Request<Body>) -> (StatusCode, HeaderMap, Value)
where
    S: tower::Service<Request<Body>, Response = axum::response::Response>,
    S::Error: std::fmt::Debug,
{
    let reply = send(svc, request).await;
    let body = reply.json();
    (reply.status, reply.headers, body)
}

/// Send `request` and return the status, `content-type` header, and streaming body.
pub(crate) async fn send_stream<S>(svc: S, request: Request<Body>) -> (StatusCode, String, Body)
where
    S: tower::Service<Request<Body>, Response = axum::response::Response>,
    S::Error: std::fmt::Debug,
{
    let response = svc.oneshot(request).await.expect("infallible");
    let (parts, body) = response.into_parts();
    let content_type = parts
        .headers
        .get("content-type")
        .map_or(String::new(), |v| v.to_str().unwrap().to_owned());
    (parts.status, content_type, body)
}

/// A POST with an `application/json` body and optional `Accept`.
pub(crate) fn post(body: &str, accept: Option<&str>) -> Request<Body> {
    let mut b = Request::post("/graphql").header("content-type", "application/json");
    if let Some(a) = accept {
        b = b.header("accept", a);
    }
    b.body(Body::from(body.to_owned())).unwrap()
}

/// A GET with a raw query string and optional `Accept`.
pub(crate) fn get(query_string: &str, accept: Option<&str>) -> Request<Body> {
    let mut b = Request::builder()
        .method(Method::GET)
        .uri(format!("/graphql?{query_string}"));
    if let Some(a) = accept {
        b = b.header("accept", a);
    }
    b.body(Body::empty()).unwrap()
}

/// Percent-encode a query-string component.
pub(crate) fn enc(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

pub(crate) async fn post_reply(body: &str, accept: Option<&str>) -> Reply {
    send(service(), post(body, accept)).await
}

pub(crate) async fn get_reply(query_string: &str, accept: Option<&str>) -> Reply {
    send(service(), get(query_string, accept)).await
}

/// Shared `TypedObject` test double that panics during serialization.
pub(crate) struct PanickingTyped(pub(crate) &'static str);

impl artemis_core::TypedObject for PanickingTyped {
    fn type_name(&self) -> &'static str {
        "PanickingTyped"
    }

    fn field(&self, _name: &str) -> Option<artemis_core::ObjectField<'_>> {
        None
    }

    fn to_value_object(&self) -> artemis_core::OrderedMap<String, Value> {
        panic!("{}", self.0);
    }

    fn as_any(&self) -> &(dyn std::any::Any + Send + Sync) {
        self
    }

    fn into_any_arc(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}
