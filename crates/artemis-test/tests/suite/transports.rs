//! The HTTP (feature `http`) and WebSocket (feature `ws`) helpers against
//! `artemis-axum`.

use std::pin::Pin;
use std::task::{Context, Poll};

use artemis_axum::GraphQL;
use artemis_server::{Error, Server, stream};
use artemis_test::ExpectedError;
use artemis_test::http::HttpTester;
use axum::Router;
use axum::http::request::Parts;

struct Viewer(String);

struct Pending;

impl stream::Stream for Pending {
    type Item = i64;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<i64>> {
        Poll::Pending
    }
}

fn server() -> Server {
    Server::builder()
        .sdl(
            r"
            type Query { me: String fast: String! slow: String! items(n: Int!): [Int!]! }
            type Mutation { bump: Int! }
            type Subscription { count(to: Int!): Int! open: Int! }
            ",
        )
        .incremental_delivery(true)
        .query("me", |ctx| {
            Ok(ctx.data_opt::<Viewer>().map(|v| v.0.clone()))
        })
        .query("fast", |_| Ok("now"))
        .query("slow", |_| Ok("later"))
        .query("items", |ctx| Ok(stream::iter(1..=ctx.arg::<i64>("n")?)))
        .mutation("bump", |_| Ok(1))
        .subscription("count", |ctx| {
            let to: i64 = ctx.arg("to")?;
            if to < 0 {
                return Err(Error::new("negative").with_code("BAD_USER_INPUT"));
            }
            Ok(stream::iter(1..=to))
        })
        .subscription("open", |_| Ok(Pending))
        .build()
        .expect("valid server")
}

fn graphql() -> GraphQL {
    GraphQL::new(server()).sse_keep_alive(None).context(
        |parts: Parts, request: artemis_server::Request| {
            Ok(match parts.headers.get("x-user") {
                Some(v) => request.data(Viewer(v.to_str().unwrap().to_owned())),
                None => request,
            })
        },
    )
}

#[tokio::test]
async fn post_and_get() {
    let http = HttpTester::new(graphql());
    let r = http
        .post("query($n: Int!) { items(n: $n) me }")
        .variable("n", 2)
        .header("x-user", "ada")
        .send()
        .await;
    r.assert_status(200);
    assert_eq!(
        r.content_type(),
        "application/graphql-response+json; charset=utf-8"
    );
    r.graphql().assert_data(r#"{"items":[1,2],"me":"ada"}"#);

    let r = http
        .get("query Q($n: Int!) { items(n: $n) }")
        .variables_json(r#"{"n":1}"#)
        .operation_name("Q")
        .accept("application/json")
        .send()
        .await;
    r.assert_status(200);
    assert_eq!(r.content_type(), "application/json; charset=utf-8");
    assert_eq!(r.text(), r#"{"data":{"items":[1]}}"#);

    // A mutation over GET is refused before execution.
    let r = http.get("mutation { bump }").send().await;
    r.assert_status(405);
    assert_eq!(r.header("allow"), Some("POST"));

    // A request error: 400 with the errors decoded.
    let r = http.post("{ nope }").send().await;
    r.assert_status(400);
    r.graphql()
        .assert_request_error()
        .assert_error(ExpectedError::message_containing("Cannot query field"));

    // A malformed body.
    http.post("").raw_body("{").send().await.assert_status(400);
}

#[tokio::test]
async fn behind_a_router() {
    let app = Router::new().route_service("/api/graphql", graphql());
    let http = HttpTester::new(app).at("/api/graphql");
    http.post("{ fast }").send().await.graphql().assert_ok();
    let missing = HttpTester::new(Router::new().route_service("/api/graphql", graphql()));
    missing.post("{ fast }").send().await.assert_status(404);
}

#[tokio::test]
async fn status_failures_show_the_response() {
    let http = HttpTester::new(graphql());
    let r = http.post("{ nope }").send().await;
    let message = std::panic::catch_unwind(|| {
        r.assert_status(200);
    })
    .unwrap_err();
    let message = message.downcast_ref::<String>().unwrap();
    assert!(
        message.starts_with(
            "expected status 200, got 400 Bad Request application/graphql-response+json; charset=utf-8 {\"errors\":[{\"message\":\"Cannot query field"
        ),
        "{message}"
    );
}

#[tokio::test]
async fn server_sent_events() {
    let http = HttpTester::new(graphql());
    let r = http
        .post("subscription { count(to: 2) }")
        .accept("text/event-stream")
        .send()
        .await;
    r.assert_status(200);
    let events = r.sse_responses();
    assert_eq!(events.len(), 2);
    events[1].assert_data(r#"{"count":2}"#);

    // Read as it arrives.
    let mut sse = http.post("subscription { count(to: 3) }").sse().await;
    assert_eq!(sse.status(), 200);
    sse.next_response()
        .await
        .unwrap()
        .assert_data(r#"{"count":1}"#);
    let rest = sse.collect().await;
    assert_eq!(rest.len(), 3, "{rest:?}");
    assert_eq!(rest[2].event.as_deref(), Some("complete"));

    // The subscribe resolver's error: one `next` with it, then `complete`.
    let r = http
        .post("subscription { count(to: -1) }")
        .accept("text/event-stream")
        .send()
        .await;
    r.sse_responses()[0].assert_error(ExpectedError::message("negative").code("BAD_USER_INPUT"));
}

#[tokio::test]
async fn multipart_incremental_delivery() {
    let http = HttpTester::new(graphql());
    let query = r"{ fast ... @defer { slow } items(n: 3) @stream(initialCount: 1) }";
    let incremental = http.post(query).multipart().await;
    assert!(incremental.payloads().len() > 1);
    incremental.merged().assert_ok();
    assert_eq!(incremental.merged().get::<Vec<i64>>("items"), [1, 2, 3]);
    assert_eq!(incremental.merged().get::<String>("slow"), "later");

    // The same payloads in process.
    let tester = artemis_test::Tester::new(server());
    let in_process = tester
        .query(query)
        .execute_incremental()
        .await
        .unwrap()
        .collect_incremental()
        .await;
    assert_eq!(
        incremental.payloads_to_json_strings(),
        in_process.payloads_to_json_strings()
    );

    // And over SSE.
    let r = http.post(query).accept("text/event-stream").send().await;
    let sse: Vec<String> = r
        .sse_responses()
        .iter()
        .map(artemis_test::TestResponse::to_json_string)
        .collect();
    assert_eq!(sse, in_process.payloads_to_json_strings());
}

#[cfg(feature = "ws")]
mod ws {
    use artemis_axum::ws::{ConnectionData, ConnectionInit, GraphQLWs};
    use artemis_server::Value;
    use artemis_test::ws::{OperationError, WsClient, WsMessage};

    fn ws() -> GraphQLWs {
        GraphQLWs::new(super::server()).on_connection_init(|init: ConnectionInit| {
            Ok(match init.payload_field("user") {
                Some(Value::String(u)) => ConnectionData::new().data(super::Viewer(u.clone())),
                _ => ConnectionData::new(),
            })
        })
    }

    #[tokio::test]
    async fn operations() {
        let mut client = WsClient::connect(&ws());
        assert_eq!(
            client.init(Some(r#"{"user":"ada"}"#)).await,
            r#"{"type":"connection_ack"}"#
        );
        client.subscribe("a", "subscription { count(to: 2) }");
        client.subscribe("b", "{ me }");
        // Collect `b` first: `a`'s messages are kept for later.
        let b = client.collect_for("b").await.unwrap();
        b[0].assert_data(r#"{"me":"ada"}"#);
        let a = client.collect_for("a").await.unwrap();
        assert_eq!(a.len(), 2);
        a[1].assert_data(r#"{"count":2}"#);

        client.subscribe_with(
            "c",
            "subscription($to: Int!) { count(to: $to) }",
            Some(Value::object([("to", Value::from(true))])),
        );
        match client.collect_for("c").await {
            Err(OperationError::Error(e)) => {
                e.assert_request_error();
            }
            other => panic!("{other:?}"),
        }
        client.close().await;
    }

    #[tokio::test]
    async fn protocol_errors_close_the_connection() {
        let mut client = WsClient::connect(&ws());
        client.subscribe("a", "{ me }");
        assert_eq!(
            client.recv().await,
            Some(WsMessage::Close(Some((4401, "Unauthorized".to_owned()))))
        );
        assert_eq!(client.recv().await, None);
    }

    #[tokio::test]
    async fn complete_escapes_operation_id_with_quote_and_backslash() {
        let mut client = WsClient::connect(&ws());
        assert_eq!(
            client.init(Some(r#"{"user":"ada"}"#)).await,
            r#"{"type":"connection_ack"}"#
        );
        let id = r#"op"with\slash"#;
        client.subscribe(id, "subscription { open }");
        client.complete(id);
        // Re-subscribing with the same id verifies the server parsed the
        // `complete` JSON cleanly (no 4400 invalid JSON close) and cancelled
        // the earlier operation (no 4409 duplicate subscriber close).
        client.subscribe(id, "{ me }");
        let responses = client.collect_for(id).await.expect("operation succeeded");
        assert_eq!(responses.len(), 1);
        responses[0].assert_data(r#"{"me":"ada"}"#);
        client.close().await;
    }

    #[tokio::test]
    async fn collect_for_unsubscribed_panic_names_collect_for() {
        let mut client = WsClient::connect(&ws());
        assert_eq!(client.init(None).await, r#"{"type":"connection_ack"}"#);
        let err = tokio::spawn(async move {
            let _ = client.collect_for("missing").await;
        })
        .await
        .expect_err("expected panic for unsubscribed id")
        .into_panic();
        let message = err.downcast_ref::<String>().cloned().unwrap_or_default();
        assert!(
            message.starts_with(
                r#"collect_for("missing"): operation "missing" has no active subscription"#
            ),
            "{message}"
        );
    }
}
