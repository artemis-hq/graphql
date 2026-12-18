//! A GET (or HEAD) never runs a mutation, whoever resolves its document,
//! and the server's late refusal is answered exactly as the transport's
//! own decode-time check (`405`, `Allow: POST`, the same media type and
//! body), through the service on every delivery, the extractor and a
//! handler that executes `into_parts` itself.
//!
//! The race of O-1 (`spec/README.md`) is run for real: a registering POST
//! on another task lands between the GET's check and its execution.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_axum::{GraphQL, GraphQLRequest, GraphQLResponse};
use artemis_core::{Instrumentation, InstrumentationPhases, RequestAction, RequestContext};
use artemis_server::{
    ApqConfig, DEFAULT_PARSE_OPTIONS, OperationTypes, ParseOptions, Request as GqlRequest, Server,
    Value, codes, sha256_hex, stream,
};
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::get;
use http::header::{ACCEPT, ALLOW, CONTENT_TYPE};
use http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;

const BUMP: &str = "mutation { bump }";

/// A `REQUEST` hook resolving `documentId=bump-op` to the mutation and
/// `hello-op` to a query: opaque to the transport's check (O-2).
struct Resolver;
impl Instrumentation for Resolver {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }
    fn supplies_documents(&self) -> bool {
        true
    }
    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        match ctx.document_id() {
            Some("bump-op") => ctx.set_query(BUMP),
            Some("hello-op") => ctx.set_query("{ hello }"),
            _ => {}
        }
        RequestAction::Continue
    }
}

/// A server resolving ids with [`Resolver`], or (`apq`) hashes with APQ.
fn build(bumps: &Arc<AtomicUsize>, apq: bool) -> Server {
    let bumps = Arc::clone(bumps);
    let b = Server::builder()
        .sdl(
            "type Query { hello: String! } type Mutation { bump: Int! } \
             type Subscription { ticks: Int! }",
        )
        .query("hello", |_| Ok("hi"))
        .mutation("bump", move |_| {
            let n = bumps.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(i64::try_from(n).unwrap())
        })
        .subscription("ticks", |_| Ok(stream::iter(0..2)))
        .incremental_delivery(true);
    if apq {
        b.apq(ApqConfig::default())
    } else {
        b.instrumentation(Resolver)
    }
    .build()
    .unwrap()
}

fn server(bumps: &Arc<AtomicUsize>) -> Server {
    build(bumps, false)
}

#[derive(Debug, PartialEq, Eq)]
struct Sent {
    status: StatusCode,
    allow: Option<String>,
    content_type: Option<String>,
    body: Bytes,
}

async fn send<S>(service: S, req: Request<Body>) -> Sent
where
    S: tower::Service<
            Request<Body>,
            Response = axum::response::Response,
            Error = std::convert::Infallible,
        >,
{
    let resp = service.oneshot(req).await.unwrap();
    let header = |h: &HeaderMap, name| {
        h.get(name)
            .map(|v: &http::HeaderValue| v.to_str().unwrap().to_owned())
    };
    let status = resp.status();
    let allow = header(resp.headers(), ALLOW);
    let content_type = header(resp.headers(), CONTENT_TYPE);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    Sent {
        status,
        allow,
        content_type,
        body,
    }
}

fn req(method: &str, uri: &str, accept: &str) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(uri)
        .header(ACCEPT, accept)
        .body(Body::empty())
        .unwrap()
}

const GQL: &str = "application/graphql-response+json";
const EARLY: &str = "/graphql?query=mutation%20%7B%20bump%20%7D";
const LATE: &str = "/graphql?documentId=bump-op";

/// The decode-time refusal of a GET whose `query` text is a mutation: the
/// reference every late refusal must equal.
async fn early_refusal(service: &GraphQL, method: &str, accept: &str) -> Sent {
    let sent = send(service.clone(), req(method, EARLY, accept)).await;
    assert_eq!(sent.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(sent.allow.as_deref(), Some("POST"));
    sent
}

/// The service, on every delivery a GET can negotiate: one response in
/// either JSON type, an event stream, a multipart response; and HEAD.
#[tokio::test]
async fn the_service_answers_the_late_refusal_as_the_early_one() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let service = GraphQL::new(server(&bumps));
    let mut accepts = vec![GQL, "application/json", "multipart/mixed"];
    if cfg!(feature = "sse") {
        accepts.push("text/event-stream");
    }
    for method in ["GET", "HEAD"] {
        for accept in &accepts {
            let early = early_refusal(&service, method, accept).await;
            let late = send(service.clone(), req(method, LATE, accept)).await;
            assert_eq!(late, early, "{method} {accept}");
        }
    }
    assert_eq!(bumps.load(Ordering::SeqCst), 0, "a mutation ran over GET");
    let early = early_refusal(&service, "GET", GQL).await;
    assert_eq!(
        early.content_type.as_deref(),
        Some("application/graphql-response+json; charset=utf-8")
    );
    assert_eq!(
        early.body,
        r#"{"errors":[{"message":"mutations cannot be executed over GET; use POST"}]}"#
    );

    // A query over GET still runs, and so does the mutation over POST.
    let hello = send(
        service.clone(),
        req("GET", "/graphql?documentId=hello-op", GQL),
    )
    .await;
    assert_eq!(hello.status, StatusCode::OK);
    let post = Request::post("/graphql")
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, GQL)
        .body(Body::from(r#"{"documentId":"bump-op"}"#))
        .unwrap();
    assert_eq!(send(service.clone(), post).await.status, StatusCode::OK);
    assert_eq!(bumps.load(Ordering::SeqCst), 1);
}

/// GraphQL over SSE on GET: a subscription still streams.
#[cfg(feature = "sse")]
#[tokio::test]
async fn a_subscription_over_get_still_streams() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let service = GraphQL::new(server(&bumps));
    let sent = send(
        service,
        req(
            "GET",
            "/graphql?query=subscription%20%7B%20ticks%20%7D",
            "text/event-stream",
        ),
    )
    .await;
    assert_eq!(sent.status, StatusCode::OK);
    assert_eq!(
        sent.body,
        ":\n\n\
         event: next\ndata: {\"data\":{\"ticks\":0}}\n\n\
         event: next\ndata: {\"data\":{\"ticks\":1}}\n\n\
         event: complete\ndata:\n\n"
    );
}

/// A context hook that replaces the request does not lift the restriction:
/// the service restricts again after the hook.
#[tokio::test]
async fn a_context_hook_that_replaces_the_request_keeps_the_restriction() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let service = GraphQL::new(server(&bumps));
    let early = early_refusal(&service, "GET", GQL).await;
    let replacing = service.clone().context(|_, request: GqlRequest| {
        assert!(
            !request
                .allowed_operations
                .allows(artemis_parser::OperationType::Mutation)
        );
        Ok(GqlRequest::new(BUMP))
    });
    let sent = send(
        replacing,
        req("GET", "/graphql?query=%7B%20hello%20%7D", GQL),
    )
    .await;
    assert_eq!(sent, early);
    assert_eq!(bumps.load(Ordering::SeqCst), 0);
}

async fn via_extractor(State(server): State<Server>, request: GraphQLRequest) -> GraphQLResponse {
    request.execute(&server).await
}

/// A handler that executes the parts itself: the request still may not run
/// a mutation, and `GraphQLResponse::new` answers the refusal.
async fn via_parts(
    State(server): State<Server>,
    request: GraphQLRequest,
) -> axum::response::Response {
    let (request, format) = request.into_parts();
    assert_eq!(
        request.allowed_operations,
        OperationTypes::ALL.without(OperationTypes::MUTATION)
    );
    let response = server.execute(request).await;
    assert_eq!(
        response.errors[0]
            .extensions
            .get("code")
            .and_then(Value::as_str),
        Some(codes::OPERATION_NOT_ALLOWED)
    );
    let response = GraphQLResponse::new(response, format);
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    response.into_response()
}

#[tokio::test]
async fn the_extractor_and_into_parts_answer_the_late_refusal_as_the_early_one() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let server = server(&bumps);
    let early = early_refusal(&GraphQL::new(server.clone()), "GET", GQL).await;
    let extractor: Router = Router::new()
        .route("/graphql", get(via_extractor))
        .with_state(server.clone());
    let parts: Router = Router::new()
        .route("/graphql", get(via_parts))
        .with_state(server.clone());
    for app in [extractor, parts] {
        assert_eq!(send(app.clone(), req("GET", LATE, GQL)).await, early);
        let head = send(app.clone(), req("HEAD", LATE, GQL)).await;
        assert_eq!(head.status, StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(head.allow.as_deref(), Some("POST"));
        assert!(head.body.is_empty());
    }
    assert_eq!(bumps.load(Ordering::SeqCst), 0, "a mutation ran over GET");
}

/// E-1 / E-2 / E-3 (`spec/ExtractorResponse.tla`, `NoMutationOverSafeMethod` &
/// `SafePartsRestricted`): a handler that uses `GraphQLRequest::request_mut()`
/// to replace the `Request` (resetting `allowed_operations` to `ALL`) still
/// cannot execute a mutation over GET/HEAD — neither via `execute()` on an
/// inline-checked GET (E-1) or a persisted GET (E-2), nor via `into_parts()`
/// (E-3).
#[tokio::test]
async fn request_mut_replacement_keeps_the_get_mutation_restriction() {
    async fn replace_and_execute(
        State(server): State<Server>,
        mut request: GraphQLRequest,
    ) -> GraphQLResponse {
        *request.request_mut() = GqlRequest::new(BUMP);
        request.execute(&server).await
    }

    async fn replace_with_persisted_and_execute(
        State(server): State<Server>,
        mut request: GraphQLRequest,
    ) -> GraphQLResponse {
        *request.request_mut() = GqlRequest::new("").document_id("bump-op");
        request.execute(&server).await
    }

    async fn replace_and_into_parts(
        State(server): State<Server>,
        mut request: GraphQLRequest,
    ) -> axum::response::Response {
        *request.request_mut() = GqlRequest::new(BUMP);
        let (req, format) = request.into_parts();
        assert_eq!(
            req.allowed_operations,
            OperationTypes::ALL.without(OperationTypes::MUTATION)
        );
        let response = server.execute(req).await;
        GraphQLResponse::new(response, format).into_response()
    }

    let bumps = Arc::new(AtomicUsize::new(0));
    let server = server(&bumps);
    let early = early_refusal(&GraphQL::new(server.clone()), "GET", GQL).await;

    // E-1: inline GET (`SafeDecoded`) replaced with mutation via `request_mut()`.
    let e1_app: Router = Router::new()
        .route("/graphql", get(replace_and_execute))
        .with_state(server.clone());
    assert_eq!(
        send(e1_app, req("GET", "/graphql?query=%7B%20hello%20%7D", GQL)).await,
        early
    );

    // E-2: persisted GET (`SafePendingCheck`) replaced with opaque custom-resolved
    // mutation via `request_mut()`.
    let e2_app: Router = Router::new()
        .route("/graphql", get(replace_with_persisted_and_execute))
        .with_state(server.clone());
    assert_eq!(send(e2_app, req("GET", LATE, GQL)).await, early);

    // E-3: GET replaced via `request_mut()` then split with `into_parts()`.
    let e3_app: Router = Router::new()
        .route("/graphql", get(replace_and_into_parts))
        .with_state(server.clone());
    assert_eq!(
        send(e3_app, req("GET", "/graphql?query=%7B%20hello%20%7D", GQL)).await,
        early
    );

    assert_eq!(bumps.load(Ordering::SeqCst), 0, "a mutation ran over GET");
}

fn apq_ext(query: &str) -> String {
    format!(
        r#"{{"persistedQuery":{{"version":1,"sha256Hash":"{}"}}}}"#,
        sha256_hex(query.as_bytes())
    )
}

fn encode(s: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

fn register(query: &str) -> Request<Body> {
    let body = format!(r#"{{"query":"{query}","extensions":{}}}"#, apq_ext(query));
    Request::post("/graphql")
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, GQL)
        .body(Body::from(body))
        .unwrap()
}

fn get_by_hash(query: &str) -> Request<Body> {
    req(
        "GET",
        &format!("/graphql?extensions={}", encode(&apq_ext(query))),
        GQL,
    )
}

/// O-1 with two tasks on a multi-threaded runtime: the GET is checked (its
/// peek of the APQ cache misses), then a POST on another task registers the
/// mutation, then the GET executes. The interleaving is forced: the GET's
/// context hook, which runs after the check, waits for the POST.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registering_post_between_a_gets_check_and_execution() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let server = build(&bumps, true);
    let checked = Arc::new(tokio::sync::Notify::new());
    let registered = Arc::new(tokio::sync::Notify::new());
    let get_service = {
        let (checked, registered) = (Arc::clone(&checked), Arc::clone(&registered));
        GraphQL::new(server.clone()).context(move |_, request| {
            let (checked, registered) = (Arc::clone(&checked), Arc::clone(&registered));
            async move {
                checked.notify_one();
                registered.notified().await;
                Ok(request)
            }
        })
    };
    let post_service = GraphQL::new(server.clone());
    let poster = tokio::spawn(async move {
        checked.notified().await;
        let sent = send(post_service, register(BUMP)).await;
        registered.notify_one();
        sent
    });
    let getter = tokio::spawn(send(get_service, get_by_hash(BUMP)));
    let (registration, got) = (poster.await.unwrap(), getter.await.unwrap());
    assert_eq!(
        registration.status,
        StatusCode::OK,
        "{:?}",
        registration.body
    );
    let early = early_refusal(&GraphQL::new(server), "GET", GQL).await;
    assert_eq!(got, early);
    assert_eq!(bumps.load(Ordering::SeqCst), 1, "the GET ran the mutation");
}

/// O-1 unforced: many rounds of a GET polling a hash while a POST on
/// another task registers it. Every GET is answered "not found" (before
/// the registration) or refused, whichever side of the check and of
/// execution the registration lands; only the POSTs run mutations.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registering_posts_race_polling_gets() {
    const ROUNDS: usize = 64;
    let bumps = Arc::new(AtomicUsize::new(0));
    let service = GraphQL::new(build(&bumps, true)).context(|_, request| async move {
        // Widen the window between the check and execution.
        tokio::task::yield_now().await;
        Ok(request)
    });
    let early = early_refusal(&service, "GET", GQL).await;
    let early = Arc::new(early);
    let mut not_found = 0;
    for round in 0..ROUNDS {
        let mutation = format!("mutation {{ m{round}: bump }}");
        let poster = {
            let (service, mutation) = (service.clone(), mutation.clone());
            tokio::spawn(async move { send(service, register(&mutation)).await })
        };
        let getter = {
            let (service, early) = (service.clone(), Arc::clone(&early));
            tokio::spawn(async move {
                let mut misses = 0;
                loop {
                    let sent = send(service.clone(), get_by_hash(&mutation)).await;
                    if sent == *early {
                        return misses;
                    }
                    assert_eq!(sent.status, StatusCode::OK, "{:?}", sent.body);
                    let body = artemis_core::json::parse_slice(&sent.body).unwrap();
                    assert!(
                        body.to_json_string()
                            .contains(codes::PERSISTED_QUERY_NOT_FOUND),
                        "{}",
                        body.to_json_string()
                    );
                    misses += 1;
                    tokio::task::yield_now().await;
                }
            })
        };
        assert_eq!(poster.await.unwrap().status, StatusCode::OK);
        not_found += getter.await.unwrap();
    }
    assert_eq!(
        bumps.load(Ordering::SeqCst),
        ROUNDS,
        "a GET ran a mutation ({not_found} misses)"
    );
}

#[tokio::test]
async fn get_mutation_check_respects_server_parse_options() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let bumps_clone = Arc::clone(&bumps);
    let server = Server::builder()
        .sdl("type Query { hello: String! } type Mutation { bump: Int! }")
        .query("hello", |_| Ok("hi"))
        .mutation("bump", move |_| {
            let n = bumps_clone.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(i64::try_from(n).unwrap())
        })
        .parse_options(ParseOptions {
            max_tokens: Some(3),
            ..DEFAULT_PARSE_OPTIONS
        })
        .build()
        .unwrap();
    let service = GraphQL::new(server);

    // `mutation { bump }` has 4 tokens: exceeds `max_tokens: Some(3)`, so the
    // GET pre-check treats it as unparsable and server execution reports the
    // GraphQL parse limit error (`400 Bad Request`), rather than `405`.
    let sent = send(service, req("GET", EARLY, GQL)).await;
    assert_eq!(sent.status, StatusCode::BAD_REQUEST);
    let body = String::from_utf8_lossy(&sent.body);
    assert!(
        body.contains("tokens"),
        "expected token limit error, got: {body}"
    );
    assert_eq!(bumps.load(Ordering::SeqCst), 0);
}
