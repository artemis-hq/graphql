//! Shared workloads for the `artemis-axum` harnesses.
//!
//! Every workload is one GraphQL-over-HTTP request (plan.md: POST JSON, GET
//! query parameters, `application/graphql-response+json` encoding, error
//! responses), runnable three ways on the same server:
//!
//! - **direct**: build the equivalent [`artemis_server::Request`] and call
//!   [`Server::execute`] — the baseline;
//! - **direct + encode**: the same plus `Response::to_json_string`, so the
//!   remaining delta is HTTP decoding, negotiation and response building;
//! - **service**: the full HTTP request through the [`GraphQL`]
//!   `tower::Service` in process (body collection, JSON decoding,
//!   negotiation, execution, JSON encoding).
//!
//! The service-minus-direct difference is the transport/JSON tax.

#![allow(dead_code, unreachable_pub)]

pub mod incremental;

use artemis_axum::GraphQL;
use artemis_core::{OrderedMap, Value, json};
use artemis_server::{Error, Request, Response, Server};
use axum::body::Body;
use bytes::Bytes;
use http::{Method, StatusCode};
use http_body_util::BodyExt;

const SDL: &str = "
type Query {
  items(first: Int!): [Item!]!
  item(id: ID!): Item
  fail: String
  ingest(input: [ItemInput!]!): Int!
}
type Item { id: ID! name: String! price: Float! tags: [String!]! }
input ItemInput {
  id: ID! name: String! price: Float! quantity: Int! tags: [String!]!
  active: Boolean! meta: MetaInput
}
input MetaInput { warehouse: String! rating: Float! }
";

/// The benchmark server: a list field of small objects, a lookup, a field
/// that always errors, and a field taking a large input list.
pub fn server() -> Server {
    Server::builder()
        .sdl(SDL)
        .query("items", |ctx| {
            let first: i64 = ctx.arg("first")?;
            Ok((0..first).map(item).collect::<Vec<_>>())
        })
        .query("item", |ctx| {
            let id: String = ctx.arg("id")?;
            Ok(id.parse::<i64>().ok().map(item))
        })
        .query("fail", |_| {
            Err::<String, _>(Error::new("not today").with_code("UNAVAILABLE"))
        })
        .query("ingest", |ctx| match ctx.arg_value("input") {
            Some(Value::List(items)) => Ok(i64::try_from(items.len()).unwrap_or(i64::MAX)),
            _ => Err(Error::new("expected a list")),
        })
        .build()
        .expect("valid bench server")
}

#[allow(clippy::cast_precision_loss)]
fn item(i: i64) -> Value {
    Value::object([
        ("id", Value::from(i.to_string())),
        ("name", Value::from(format!("Item {i}"))),
        ("price", Value::Float(i as f64 * 1.25)),
        (
            "tags",
            Value::List(vec![Value::from("new"), Value::from("sale")]),
        ),
    ])
}

const LIST_QUERY: &str = "query Items($n: Int!) { items(first: $n) { id name price tags } }";
/// A query (not a mutation) that contains the word "mutation", which made
/// the GET path parse it to check what it selects.
const MUTATION_WORD_QUERY: &str =
    "query Items($n: Int!) { items(first: $n) { id mutationSafeName: name price tags } }";
const INGEST_QUERY: &str = "query Ingest($input: [ItemInput!]!) { ingest(input: $input) }";

pub const GQL_ACCEPT: &str = "application/graphql-response+json";
pub const JSON_ACCEPT: &str = "application/json";

/// One HTTP request and its direct equivalent.
pub struct Workload {
    pub name: &'static str,
    method: Method,
    /// Path and query string.
    pub path_and_query: String,
    pub accept: &'static str,
    /// POST body (empty for GET).
    pub body: Bytes,
    query: &'static str,
    operation_name: Option<&'static str>,
    variables: OrderedMap<String, Value>,
    /// The status the HTTP path must answer with.
    pub status: StatusCode,
}

fn vars(text: &str) -> OrderedMap<String, Value> {
    match json::parse(text).unwrap() {
        Value::Object(m) => m,
        _ => unreachable!(),
    }
}

fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() {
                char::from(b).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

fn post_body(query: &str, operation_name: Option<&str>, variables: &str) -> Bytes {
    let op = operation_name.map_or_else(String::new, |n| format!(",\"operationName\":\"{n}\""));
    Bytes::from(format!(
        "{{\"query\":{}{op},\"variables\":{variables}}}",
        Value::from(query).to_json_string()
    ))
}

impl Workload {
    fn post(
        name: &'static str,
        accept: &'static str,
        query: &'static str,
        operation_name: Option<&'static str>,
        variables: &str,
        status: StatusCode,
    ) -> Self {
        Self {
            name,
            method: Method::POST,
            path_and_query: "/graphql".to_owned(),
            accept,
            body: post_body(query, operation_name, variables),
            query,
            operation_name,
            variables: vars(variables),
            status,
        }
    }

    pub fn all() -> Vec<Self> {
        let n10 = r#"{"n":10}"#;
        vec![
            Self::post(
                "post_json/items10",
                JSON_ACCEPT,
                LIST_QUERY,
                Some("Items"),
                n10,
                StatusCode::OK,
            ),
            Self::post(
                "post_gql_response_json/items10",
                GQL_ACCEPT,
                LIST_QUERY,
                Some("Items"),
                n10,
                StatusCode::OK,
            ),
            Self {
                name: "get_query_params/items10",
                method: Method::GET,
                path_and_query: format!(
                    "/graphql?query={}&operationName=Items&variables={}",
                    enc(LIST_QUERY),
                    enc(n10)
                ),
                accept: GQL_ACCEPT,
                body: Bytes::new(),
                query: LIST_QUERY,
                operation_name: Some("Items"),
                variables: vars(n10),
                status: StatusCode::OK,
            },
            Self {
                name: "get_query_params/mutation_word",
                method: Method::GET,
                path_and_query: format!(
                    "/graphql?query={}&operationName=Items&variables={}",
                    enc(MUTATION_WORD_QUERY),
                    enc(n10)
                ),
                accept: GQL_ACCEPT,
                body: Bytes::new(),
                query: MUTATION_WORD_QUERY,
                operation_name: Some("Items"),
                variables: vars(n10),
                status: StatusCode::OK,
            },
            Self::post(
                "post_gql_response_json/items100",
                GQL_ACCEPT,
                LIST_QUERY,
                Some("Items"),
                r#"{"n":100}"#,
                StatusCode::OK,
            ),
            Self::post(
                "post_gql_response_json/items1000",
                GQL_ACCEPT,
                LIST_QUERY,
                Some("Items"),
                r#"{"n":1000}"#,
                StatusCode::OK,
            ),
            // A large request: about 38 KB of variables (200 input objects).
            Self::post(
                "post_gql_response_json/ingest200",
                GQL_ACCEPT,
                INGEST_QUERY,
                Some("Ingest"),
                &artemis_bench::corpora::json::large_variables(200),
                StatusCode::OK,
            ),
            Self::post(
                "error/validation_400",
                GQL_ACCEPT,
                "{ items(first: 1) { nope } }",
                None,
                "{}",
                StatusCode::BAD_REQUEST,
            ),
            Self::post(
                "error/field_error_200",
                GQL_ACCEPT,
                "{ fail item(id: \"1\") { id } }",
                None,
                "{}",
                StatusCode::OK,
            ),
            Self {
                name: "error/malformed_json_400",
                method: Method::POST,
                path_and_query: "/graphql".to_owned(),
                accept: GQL_ACCEPT,
                body: Bytes::from_static(b"{\"query\": \"{ items(first: 1) { id } }\","),
                query: "",
                operation_name: None,
                variables: OrderedMap::new(),
                status: StatusCode::BAD_REQUEST,
            },
        ]
    }

    /// `true` when the request never reaches execution over HTTP, so there is
    /// no direct equivalent.
    pub fn rejected_before_execution(&self) -> bool {
        self.query.is_empty()
    }

    /// The HTTP request (in process; relative URI).
    pub fn http_request(&self) -> http::Request<Body> {
        self.http_request_to("")
    }

    /// The HTTP request for `origin` (e.g. `http://127.0.0.1:4000`), with any
    /// body type.
    pub fn http_request_with<B: From<Bytes>>(&self, origin: &str) -> http::Request<B> {
        let mut b = http::Request::builder()
            .method(self.method.clone())
            .uri(format!("{origin}{}", self.path_and_query))
            .header("accept", self.accept);
        if self.method == Method::POST {
            b = b
                .header("content-type", "application/json")
                .header("content-length", self.body.len());
        }
        b.body(B::from(self.body.clone())).unwrap()
    }

    fn http_request_to(&self, origin: &str) -> http::Request<Body> {
        self.http_request_with::<Body>(origin)
    }

    /// The equivalent transport-independent request.
    pub fn direct_request(&self) -> Request {
        let mut r = Request::new(self.query).variables(self.variables.clone());
        r.operation_name = self.operation_name.map(str::to_owned);
        r
    }

    pub async fn run_direct(&self, server: &Server) -> Response {
        server.execute(self.direct_request()).await
    }

    pub async fn run_direct_encoded(&self, server: &Server) -> String {
        self.run_direct(server).await.to_json_string()
    }

    pub async fn run_service(&self, service: &GraphQL) -> (StatusCode, Bytes) {
        let response = service.handle(self.http_request()).await;
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, body)
    }

    /// The harness's own share of [`Workload::run_service`]: building the
    /// HTTP request and collecting a response body, without the service.
    /// Subtract it from the service path to get the transport's own cost.
    pub async fn run_harness_only(&self) -> (StatusCode, Bytes) {
        let request = self.http_request();
        let response = http::Response::new(Body::from(Bytes::from_static(b"{}")));
        drop(request);
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, body)
    }

    /// Check the HTTP and direct paths agree before measuring.
    pub fn assert_equivalent(&self, rt: &tokio::runtime::Runtime, service: &GraphQL) {
        let (status, body) = rt.block_on(self.run_service(service));
        assert_eq!(
            status,
            self.status,
            "{}: {}",
            self.name,
            String::from_utf8_lossy(&body)
        );
        if !self.rejected_before_execution() {
            let direct = rt.block_on(self.run_direct_encoded(service.server()));
            assert_eq!(body, direct.as_bytes(), "{}", self.name);
        }
    }
}

/// Persisted-operation HTTP workloads (APQ hit and trusted allow-list hit over
/// POST and GET) compared against plain cached HTTP requests on the same query.
pub struct PersistedHttpWorkload {
    pub name: &'static str,
    pub service: GraphQL,
    method: Method,
    path_and_query: String,
    body: Bytes,
}

impl PersistedHttpWorkload {
    pub fn all(rt: &tokio::runtime::Runtime) -> Vec<Self> {
        let query = LIST_QUERY;
        let hash = artemis_server::sha256_hex(query.as_bytes());
        let vars_json = r#"{"n":10}"#;
        let ext_json = format!(r#"{{"persistedQuery":{{"version":1,"sha256Hash":"{hash}"}}}}"#);

        // Build and warm APQ server.
        let apq_server = server_builder()
            .apq(artemis_server::ApqConfig::default())
            .build()
            .expect("valid apq bench server");
        let apq_service = GraphQL::new(apq_server);
        let reg_req = http::Request::builder()
            .method(Method::POST)
            .uri("/graphql")
            .header("accept", GQL_ACCEPT)
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"query":{},"operationName":"Items","variables":{vars_json},"extensions":{ext_json}}}"#,
                Value::from(query).to_json_string()
            )))
            .unwrap();
        let reg_resp = rt.block_on(apq_service.handle(reg_req));
        assert_eq!(reg_resp.status(), StatusCode::OK);

        // Build and warm trusted allow-list server.
        let manifest = artemis_server::OperationManifest::new().operation(&hash, query);
        let trusted_server = server_builder()
            .trusted_operations(artemis_server::TrustedOperationsConfig::allow_list(
                manifest,
            ))
            .build()
            .expect("valid trusted bench server");
        let trusted_service = GraphQL::new(trusted_server);
        let warm_req = http::Request::builder()
            .method(Method::POST)
            .uri("/graphql")
            .header("accept", GQL_ACCEPT)
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"documentId":"{hash}","operationName":"Items","variables":{vars_json}}}"#
            )))
            .unwrap();
        let warm_resp = rt.block_on(trusted_service.handle(warm_req));
        assert_eq!(warm_resp.status(), StatusCode::OK);

        let apq_post_body = Bytes::from(format!(
            r#"{{"operationName":"Items","variables":{vars_json},"extensions":{ext_json}}}"#
        ));
        let trusted_post_body = Bytes::from(format!(
            r#"{{"documentId":"{hash}","operationName":"Items","variables":{vars_json}}}"#
        ));

        let workloads = vec![
            Self {
                name: "post_apq_hit/items10",
                service: apq_service.clone(),
                method: Method::POST,
                path_and_query: "/graphql".to_owned(),
                body: apq_post_body,
            },
            Self {
                name: "get_apq_hit/items10",
                service: apq_service,
                method: Method::GET,
                path_and_query: format!(
                    "/graphql?operationName=Items&variables={}&extensions={}",
                    enc(vars_json),
                    enc(&ext_json)
                ),
                body: Bytes::new(),
            },
            Self {
                name: "post_trusted_id_hit/items10",
                service: trusted_service.clone(),
                method: Method::POST,
                path_and_query: "/graphql".to_owned(),
                body: trusted_post_body,
            },
            Self {
                name: "get_trusted_id_hit/items10",
                service: trusted_service,
                method: Method::GET,
                path_and_query: format!(
                    "/graphql?documentId={}&operationName=Items&variables={}",
                    enc(&hash),
                    enc(vars_json)
                ),
                body: Bytes::new(),
            },
        ];

        // Verify every persisted workload produces the exact same bytes as a plain request.
        let plain = GraphQL::new(server());
        let expected = rt.block_on(Workload::all()[1].run_service(&plain)).1;
        for w in &workloads {
            let (status, body) = rt.block_on(w.run_service());
            assert_eq!(status, StatusCode::OK, "{}", w.name);
            assert_eq!(body, expected, "{}", w.name);
        }
        workloads
    }

    pub fn http_request(&self) -> http::Request<Body> {
        let mut b = http::Request::builder()
            .method(self.method.clone())
            .uri(&self.path_and_query)
            .header("accept", GQL_ACCEPT);
        if self.method == Method::POST {
            b = b
                .header("content-type", "application/json")
                .header("content-length", self.body.len());
        }
        b.body(Body::from(self.body.clone())).unwrap()
    }

    pub async fn run_service(&self) -> (StatusCode, Bytes) {
        let response = self.service.handle(self.http_request()).await;
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, body)
    }
}

fn server_builder() -> artemis_server::ServerBuilder {
    Server::builder()
        .sdl(SDL)
        .query("items", |ctx| {
            let first: i64 = ctx.arg("first")?;
            Ok((0..first).map(item).collect::<Vec<_>>())
        })
        .query("item", |ctx| {
            let id: String = ctx.arg("id")?;
            Ok(id.parse::<i64>().ok().map(item))
        })
        .query("fail", |_| {
            Err::<String, _>(Error::new("not today").with_code("UNAVAILABLE"))
        })
        .query("ingest", |ctx| match ctx.arg_value("input") {
            Some(Value::List(items)) => Ok(i64::try_from(items.len()).unwrap_or(i64::MAX)),
            _ => Err(Error::new("expected a list")),
        })
}
