//! The axum integration: mounting, context hooks, the extractor API and the
//! feature-gated `GraphiQL` page — in process, no sockets.

use crate::common::{GQL, JSON, User, post, send, server, service};
use artemis_axum::{GraphQL, GraphQLRequest, GraphQLResponse, ResponseFormat};
use artemis_server::{Request as GqlRequest, Server};
use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::request::Parts;
use axum::response::IntoResponse;
use axum::routing::get;
use http::{Request, StatusCode};

#[tokio::test]
async fn mounts_at_any_path() {
    let app = Router::new()
        .route_service("/api/v1/graphql", service())
        .route("/health", get(|| async { "ok" }));
    let req = Request::post("/api/v1/graphql")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"query":"{ hello }"}"#))
        .unwrap();
    let r = send(app.clone(), req).await;
    assert_eq!(r.status, StatusCode::OK);
    assert_eq!(r.body, r#"{"data":{"hello":"Hello, world!"}}"#);
    let r = send(app.clone(), post(r#"{"query":"{ hello }"}"#, None)).await;
    assert_eq!(r.status, StatusCode::NOT_FOUND);
    let health = Request::get("/health").body(Body::empty()).unwrap();
    assert_eq!(send(app, health).await.body, "ok");
}

#[tokio::test]
async fn nests_in_a_router() {
    let app = Router::new().nest_service("/gql", service());
    let req = Request::get("/gql?query=%7Bhello%7D")
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(app, req).await.status, StatusCode::OK);
}

mod context {
    use super::*;

    #[allow(clippy::needless_pass_by_value)]
    fn user_from_header(
        parts: Parts,
        request: GqlRequest,
    ) -> Result<GqlRequest, axum::response::Response> {
        match parts.headers.get("x-user").map(|v| v.to_str()) {
            None => Ok(request),
            Some(Ok("mallory")) => Err((StatusCode::FORBIDDEN, "go away").into_response()),
            Some(Ok(name)) => Ok(request.data(User(name.to_owned()))),
            Some(Err(_)) => Err(StatusCode::BAD_REQUEST.into_response()),
        }
    }

    fn with_user(user: Option<&str>) -> Request<Body> {
        let mut req = post(r#"{"query":"{ me }"}"#, None);
        if let Some(u) = user {
            req.headers_mut().insert("x-user", u.parse().unwrap());
        }
        req
    }

    #[tokio::test]
    async fn sync_hook_attaches_request_data() {
        let svc = service().context(user_from_header);
        let r = send(svc.clone(), with_user(Some("ada"))).await;
        assert_eq!(r.body, r#"{"data":{"me":"ada"}}"#);
        let r = send(svc.clone(), with_user(None)).await;
        assert_eq!(r.body, r#"{"data":{"me":null}}"#);
        // Requests do not leak context into each other.
        let r = send(svc, with_user(Some("grace"))).await;
        assert_eq!(r.body, r#"{"data":{"me":"grace"}}"#);
    }

    #[tokio::test]
    async fn hook_can_reject() {
        let r = send(
            service().context(user_from_header),
            with_user(Some("mallory")),
        )
        .await;
        assert_eq!(r.status, StatusCode::FORBIDDEN);
        assert_eq!(r.body, "go away");
    }

    #[tokio::test]
    async fn hook_sees_get_requests_too() {
        let mut req = Request::get("/graphql?query=%7Bme%7D")
            .body(Body::empty())
            .unwrap();
        req.headers_mut().insert("x-user", "linus".parse().unwrap());
        let r = send(service().context(user_from_header), req).await;
        assert_eq!(r.body, r#"{"data":{"me":"linus"}}"#);
    }

    #[tokio::test]
    async fn hook_does_not_run_for_rejected_requests() {
        let svc = service().context(|_, _| -> Result<_, _> { panic!("hook must not run") });
        let r = send(svc, post("{", None)).await;
        assert_eq!(r.status, StatusCode::BAD_REQUEST);
    }

    #[derive(Clone)]
    struct Authenticated(String);

    #[tokio::test]
    async fn async_hook_reads_middleware_extensions() {
        let svc = service().context(|parts, request| async move {
            tokio::task::yield_now().await;
            match parts.extensions.get::<Authenticated>() {
                Some(a) => Ok(request.data(User(a.0.clone()))),
                None => Err(StatusCode::UNAUTHORIZED.into_response()),
            }
        });
        // An authentication middleware would insert this extension.
        let mut req = post(
            r#"{"query":"{ me }"}"#,
            Some("application/graphql-response+json"),
        );
        req.extensions_mut()
            .insert(Authenticated("margaret".into()));
        let r = send(svc.clone(), req).await;
        assert_eq!(r.body, r#"{"data":{"me":"margaret"}}"#);
        assert_eq!(r.content_type(), GQL);

        let r = send(svc, post(r#"{"query":"{ me }"}"#, None)).await;
        assert_eq!(r.status, StatusCode::UNAUTHORIZED);
    }

    async fn async_user_from_header(
        parts: Parts,
        request: GqlRequest,
    ) -> Result<GqlRequest, axum::response::Response> {
        tokio::task::yield_now().await;
        user_from_header(parts, request)
    }

    #[tokio::test]
    async fn unannotated_sync_closure_and_async_fn_item_and_owned_parts_after_await() {
        // Unannotated sync closure.
        let sync_closure = service().context(|parts, request| {
            Ok(
                match parts.headers.get("x-user").and_then(|v| v.to_str().ok()) {
                    Some(name) => request.data(User(name.to_owned())),
                    None => request,
                },
            )
        });
        let r = send(sync_closure, with_user(Some("hypatia"))).await;
        assert_eq!(r.body, r#"{"data":{"me":"hypatia"}}"#);

        // Plain `async fn` item using `parts` after `.await`.
        let async_item = service().context(async_user_from_header);
        let r = send(async_item, with_user(Some("emmy"))).await;
        assert_eq!(r.body, r#"{"data":{"me":"emmy"}}"#);

        // Owned `Parts` lets a hook move an extension out across `.await`.
        let moving = service().context(|mut parts, request| async move {
            tokio::task::yield_now().await;
            let auth = parts.extensions.remove::<Authenticated>();
            Ok(match auth {
                Some(a) => request.data(User(a.0)),
                None => request,
            })
        });
        let mut req = post(r#"{"query":"{ me }"}"#, None);
        req.extensions_mut()
            .insert(Authenticated("katherine".into()));
        let r = send(moving, req).await;
        assert_eq!(r.body, r#"{"data":{"me":"katherine"}}"#);
    }
}

mod extractor {
    use super::*;

    async fn handler(
        State(server): State<Server>,
        headers: http::HeaderMap,
        request: GraphQLRequest,
    ) -> GraphQLResponse {
        let user = headers
            .get("x-user")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        match user {
            Some(u) => request.data(User(u)).execute(&server).await,
            None => request.execute(&server).await,
        }
    }

    fn app() -> Router {
        Router::new()
            .route("/graphql", get(handler).post(handler))
            .with_state(server())
    }

    #[tokio::test]
    async fn post_and_get() {
        let mut req = post(
            r#"{"query":"{ me hello }"}"#,
            Some("application/graphql-response+json"),
        );
        req.headers_mut()
            .insert("x-user", "barbara".parse().unwrap());
        let r = send(app(), req).await;
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(r.content_type(), GQL);
        assert_eq!(
            r.body,
            r#"{"data":{"me":"barbara","hello":"Hello, world!"}}"#
        );

        let req = Request::get("/graphql?query=%7Bhello%7D")
            .body(Body::empty())
            .unwrap();
        let r = send(app(), req).await;
        assert_eq!((r.status, r.content_type()), (StatusCode::OK, JSON));
    }

    #[tokio::test]
    async fn rejections_follow_the_spec() {
        let r = send(app(), post("{", Some("application/graphql-response+json"))).await;
        r.assert_error(StatusCode::BAD_REQUEST, "not valid JSON");
        assert_eq!(r.content_type(), GQL);

        let req = Request::get("/graphql?query=mutation%7Bincr(by%3A1)%7D")
            .body(Body::empty())
            .unwrap();
        let r = send(app(), req).await;
        r.assert_error(StatusCode::METHOD_NOT_ALLOWED, "over GET");
        assert_eq!(r.headers["allow"], "POST");

        let r = send(
            app(),
            post(
                r#"{"query":"{ nope }"}"#,
                Some("application/graphql-response+json"),
            ),
        )
        .await;
        r.assert_error(StatusCode::BAD_REQUEST, "nope");

        let r = send(app(), post(r#"{"query":"{ hello }"}"#, Some("text/csv"))).await;
        r.assert_error(StatusCode::NOT_ACCEPTABLE, "Accept");

        let req = Request::post("/graphql").body(Body::from("{}")).unwrap();
        send(app(), req)
            .await
            .assert_error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "Content-Type");
    }

    #[tokio::test]
    async fn honours_default_body_limit() {
        let app = app().layer(DefaultBodyLimit::max(16));
        let r = send(app, post(r#"{"query":"{ hello }"}"#, None)).await;
        r.assert_error(StatusCode::PAYLOAD_TOO_LARGE, "");
        // A non-2xx GraphQL response is application/graphql-response+json
        // even for a legacy client (draft §5.1).
        assert_eq!(r.content_type(), GQL);
    }

    #[tokio::test]
    async fn exposes_the_decoded_request() {
        let app = Router::new().route(
            "/graphql",
            axum::routing::post(|req: GraphQLRequest| async move {
                let (request, format) = req.into_parts();
                format!(
                    "{} {:?} {} {:?}",
                    request.query,
                    request.operation_name,
                    request.variables.len(),
                    format == ResponseFormat::GraphQLResponseJson
                )
            }),
        );
        let r = send(
            app,
            post(
                r#"{"query":"query Q { hello }","operationName":"Q","variables":{"a":1}}"#,
                Some("application/graphql-response+json"),
            ),
        )
        .await;
        assert_eq!(r.body, r#"query Q { hello } Some("Q") 1 true"#);
    }
}

mod graphiql {
    use super::*;

    fn browser_get(uri: &str) -> Request<Body> {
        Request::get(uri)
            .header(
                "accept",
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            )
            .body(Body::empty())
            .unwrap()
    }

    #[cfg(feature = "graphiql")]
    #[tokio::test]
    async fn serves_the_page_to_browsers() {
        let r = send(service(), browser_get("/graphql")).await;
        assert_eq!(r.status, StatusCode::OK);
        assert!(
            r.content_type().starts_with("text/html"),
            "{}",
            r.content_type()
        );
        assert!(r.body.contains("GraphiQL.createFetcher"));

        // A browser GET with a query still executes it.
        let r = send(service(), browser_get("/graphql?query=%7Bhello%7D")).await;
        assert_eq!((r.status, r.content_type()), (StatusCode::OK, JSON));

        // Clients that do not accept HTML still get GraphQL errors.
        let r = send(
            service(),
            Request::get("/graphql").body(Body::empty()).unwrap(),
        )
        .await;
        r.assert_error(StatusCode::BAD_REQUEST, "missing \"query\"");

        // It can be turned off.
        let r = send(service().graphiql(false), browser_get("/graphql")).await;
        r.assert_error(StatusCode::BAD_REQUEST, "missing \"query\"");

        // And mounted elsewhere.
        let page = artemis_axum::graphiql::html(Some("/graphql"));
        assert!(page.contains(r#"const endpoint = "/graphql";"#));
    }

    #[cfg(not(feature = "graphiql"))]
    #[tokio::test]
    async fn is_off_by_default() {
        let r = send(service(), browser_get("/graphql")).await;
        r.assert_error(StatusCode::BAD_REQUEST, "missing \"query\"");
        assert_eq!(r.content_type(), GQL);
    }

    #[tokio::test]
    async fn page_is_not_served_for_html_q0() {
        let req = Request::get("/graphql")
            .header("accept", "text/html;q=0, application/json")
            .body(Body::empty())
            .unwrap();
        let r = send(service(), req).await;
        r.assert_error(StatusCode::BAD_REQUEST, "missing \"query\"");
    }
}

#[test]
fn service_is_clone_send_sync() {
    fn assert_bounds<T: Clone + Send + Sync + 'static>() {}
    assert_bounds::<GraphQL>();
}
