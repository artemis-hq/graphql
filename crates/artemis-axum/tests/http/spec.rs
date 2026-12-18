//! GraphQL-over-HTTP conformance, driven in process through the
//! `tower::Service` (no sockets): request decoding, media type negotiation
//! and the status code rules of each response media type.

use crate::common::{GQL, JSON, enc, get_reply, post, post_reply, send, service};
use axum::body::Body;
use http::{Method, Request, StatusCode};

const ACCEPT_GQL: Option<&str> = Some("application/graphql-response+json");
const ACCEPT_JSON: Option<&str> = Some("application/json");

mod post_requests {
    use super::*;

    #[tokio::test]
    async fn executes_a_query() {
        let r = post_reply(r#"{"query":"{ hello }"}"#, None).await;
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(r.content_type(), JSON);
        assert_eq!(r.body, r#"{"data":{"hello":"Hello, world!"}}"#);
    }

    #[tokio::test]
    async fn uses_variables_operation_name_and_extensions() {
        let body = r#"{
            "query": "query A { me } query B($n: String) { hello(name: $n) ext(key: \"trace\") }",
            "operationName": "B",
            "variables": {"n": "Ada"},
            "extensions": {"trace": {"id": 7}},
            "unknownField": [1, 2]
        }"#;
        let r = post_reply(body, ACCEPT_GQL).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.body);
        assert_eq!(
            r.body,
            r#"{"data":{"hello":"Hello, Ada!","ext":"{\"id\":7}"}}"#
        );
    }

    #[tokio::test]
    async fn null_optional_parameters_are_absent() {
        let r = post_reply(
            r#"{"query":"{ hello }","operationName":null,"variables":null,"extensions":null}"#,
            ACCEPT_GQL,
        )
        .await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    }

    #[tokio::test]
    async fn executes_mutations() {
        let r = post_reply(r#"{"query":"mutation { incr(by: 41) }"}"#, ACCEPT_GQL).await;
        assert_eq!(r.body, r#"{"data":{"incr":42}}"#);
    }

    #[tokio::test]
    async fn rejects_malformed_json() {
        for accept in [ACCEPT_GQL, ACCEPT_JSON] {
            for body in ["{", "{\"query\": \"{ hello }\",}", "", "nope", "\"\\x\""] {
                let r = post_reply(body, accept).await;
                r.assert_error(StatusCode::BAD_REQUEST, "not valid JSON");
            }
        }
        // A rejection is a GraphQL request error result: labelled
        // application/graphql-response+json for legacy clients too (§5.1).
        for accept in [ACCEPT_GQL, ACCEPT_JSON, None] {
            let r = post_reply("{", accept).await;
            assert_eq!(r.content_type(), GQL);
        }
    }

    #[tokio::test]
    async fn rejects_invalid_utf8() {
        let req = Request::post("/graphql")
            .header("content-type", "application/json")
            .body(Body::from(b"{\"query\":\"\xff\"}".to_vec()))
            .unwrap();
        send(service(), req)
            .await
            .assert_error(StatusCode::BAD_REQUEST, "invalid UTF-8");
    }

    #[tokio::test]
    async fn rejects_ill_formed_parameters() {
        for (body, needle) in [
            ("[]", "batched requests"),
            (r#"[{"query":"{ hello }"}]"#, "batched requests"),
            ("1", "must be a JSON object"),
            ("{}", "missing \"query\""),
            (r#"{"query":null}"#, "missing \"query\""),
            (r#"{"query":1}"#, "\"query\" must be a string"),
            (r#"{"query":{"x":1}}"#, "\"query\" must be a string"),
            (
                r#"{"query":"{ hello }","operationName":1}"#,
                "\"operationName\" must be a string",
            ),
            (
                r#"{"query":"{ hello }","variables":"{\"n\":1}"}"#,
                "\"variables\" must be a JSON object",
            ),
            (
                r#"{"query":"{ hello }","variables":[1]}"#,
                "\"variables\" must be a JSON object",
            ),
            (
                r#"{"query":"{ hello }","extensions":true}"#,
                "\"extensions\" must be a JSON object",
            ),
        ] {
            for accept in [ACCEPT_GQL, ACCEPT_JSON, None] {
                post_reply(body, accept)
                    .await
                    .assert_error(StatusCode::BAD_REQUEST, needle);
            }
        }
    }

    #[tokio::test]
    async fn requires_application_json() {
        for content_type in [
            None,
            Some("text/plain"),
            Some("application/graphql"),
            Some("application/x-www-form-urlencoded"),
            Some("application/json; charset=latin1"),
            Some("application/jsonx"),
        ] {
            let mut b = Request::post("/graphql").header("accept", "application/json");
            if let Some(ct) = content_type {
                b = b.header("content-type", ct);
            }
            let r = send(
                service(),
                b.body(Body::from(r#"{"query":"{ hello }"}"#)).unwrap(),
            )
            .await;
            r.assert_error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "");
            assert_eq!(r.content_type(), GQL, "{content_type:?}");
        }
        for content_type in [
            "application/json; charset=utf-8",
            "Application/JSON;charset=\"UTF-8\"",
        ] {
            let req = Request::post("/graphql")
                .header("content-type", content_type)
                .body(Body::from(r#"{"query":"{ hello }"}"#))
                .unwrap();
            assert_eq!(send(service(), req).await.status, StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn enforces_the_body_limit() {
        let body = format!(
            r#"{{"query":"{{ hello }}","extensions":{{"pad":"{}"}}}}"#,
            "x".repeat(200)
        );
        let limit = body.len();
        let svc = || service().body_limit(limit);

        // Exactly at the limit is accepted.
        assert_eq!(send(svc(), post(&body, None)).await.status, StatusCode::OK);

        // Over the limit: declared by Content-Length, and streamed without it.
        let over = format!("{body} ");
        let declared = Request::post("/graphql")
            .header("content-type", "application/json")
            .header("content-length", over.len())
            .body(Body::from(over.clone()))
            .unwrap();
        let r = send(svc(), declared).await;
        r.assert_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            &format!("limit of {limit} bytes"),
        );
        let undeclared = post(&over, ACCEPT_GQL);
        assert!(!undeclared.headers().contains_key("content-length"));
        let r = send(svc(), undeclared).await;
        r.assert_error(StatusCode::PAYLOAD_TOO_LARGE, "exceeds the limit");
        assert_eq!(r.content_type(), GQL);
    }

    /// A body delivered in several frames (as hyper delivers a large one),
    /// with empty data frames and trailers mixed in.
    struct Chunked(std::collections::VecDeque<http_body::Frame<bytes::Bytes>>);

    impl http_body::Body for Chunked {
        type Data = bytes::Bytes;
        type Error = std::convert::Infallible;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
            std::task::Poll::Ready(self.0.pop_front().map(Ok))
        }
    }

    fn chunked(body: &str, sizes: &[usize], content_length: bool) -> Request<Body> {
        let mut frames = std::collections::VecDeque::new();
        let mut rest = body.as_bytes();
        frames.push_back(http_body::Frame::data(bytes::Bytes::new()));
        for &n in sizes.iter().chain(std::iter::once(&usize::MAX)) {
            let (head, tail) = rest.split_at(n.min(rest.len()));
            frames.push_back(http_body::Frame::data(bytes::Bytes::copy_from_slice(head)));
            rest = tail;
        }
        frames.push_back(http_body::Frame::trailers(http::HeaderMap::new()));
        let mut b = Request::post("/graphql").header("content-type", "application/json");
        if content_length {
            b = b.header("content-length", body.len());
        }
        b.body(Body::new(Chunked(frames))).unwrap()
    }

    #[tokio::test]
    async fn reads_a_body_in_several_frames() {
        let body = r#"{"query":"query($n: String) { hello(name: $n) }","variables":{"n":"Ada"}}"#;
        for sizes in [&[][..], &[1][..], &[10, 0, 7][..], &[5, 5, 5, 5, 5, 5][..]] {
            for content_length in [true, false] {
                let r = send(service(), chunked(body, sizes, content_length)).await;
                assert_eq!(r.status, StatusCode::OK, "{sizes:?}: {}", r.body);
                assert_eq!(r.body, r#"{"data":{"hello":"Hello, Ada!"}}"#);
            }
        }
        // Over the limit only once the frames add up.
        let svc = service().body_limit(body.len() - 1);
        let r = send(svc, chunked(body, &[20, 20], false)).await;
        r.assert_error(StatusCode::PAYLOAD_TOO_LARGE, "exceeds the limit");
    }

    #[tokio::test]
    async fn default_body_limit_is_2_mib() {
        let big = format!(
            r#"{{"query":"{{ hello }}","extensions":{{"pad":"{}"}}}}"#,
            "x".repeat(2 * 1024 * 1024)
        );
        post_reply(&big, None)
            .await
            .assert_error(StatusCode::PAYLOAD_TOO_LARGE, "2097152 bytes");
    }
}

mod status_codes {
    //! Request errors (no `data`) are 400 in
    //! application/graphql-response+json under every negotiated media type
    //! (§5.4 "MUST reply with an appropriate 4xx or 5xx status code"; §5.1
    //! legacy clients get application/json only for 2xx); responses with
    //! `data` are 200 in the negotiated type.

    use super::*;

    async fn check(body: &str, needle: &str) {
        // No Accept header is treated as application/json.
        for accept in [ACCEPT_GQL, ACCEPT_JSON, None] {
            let r = post_reply(body, accept).await;
            assert_eq!(r.content_type(), GQL, "{accept:?}");
            r.assert_error(StatusCode::BAD_REQUEST, needle);
        }
    }

    #[tokio::test]
    async fn document_parse_failure() {
        check(r#"{"query":"{ hello "}"#, "expected '}'").await;
    }

    #[tokio::test]
    async fn document_validation_failure() {
        check(r#"{"query":"{ nope }"}"#, "nope").await;
    }

    #[tokio::test]
    async fn operation_cannot_be_determined() {
        check(
            r#"{"query":"query A { hello } query B { me }"}"#,
            "operation name",
        )
        .await;
        check(
            r#"{"query":"query A { hello }","operationName":"C"}"#,
            "Unknown operation",
        )
        .await;
    }

    #[tokio::test]
    async fn variable_coercion_failure() {
        check(
            r#"{"query":"mutation($by: Int!) { incr(by: $by) }","variables":{"by":"x"}}"#,
            "$by",
        )
        .await;
        check(
            r#"{"query":"mutation($by: Int!) { incr(by: $by) }"}"#,
            "$by",
        )
        .await;
    }

    /// A subscription is a stream of results, which this one-shot transport
    /// does not carry: the server answers it with a request error at once
    /// (no subscribe resolver runs, nothing hangs), a 400 like any other.
    #[tokio::test]
    async fn subscription_over_post_is_a_request_error() {
        check(
            r#"{"query":"subscription { ticks }"}"#,
            artemis_core::executor::SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
        )
        .await;
        check(
            r#"{"query":"query A { hello } subscription B { ticks }","operationName":"B"}"#,
            "subscription entry point",
        )
        .await;
    }

    #[tokio::test]
    async fn subscription_over_get_is_a_request_error() {
        let qs = format!("query={}", enc("subscription { ticks }"));
        for accept in [ACCEPT_GQL, ACCEPT_JSON, None] {
            let r = get_reply(&qs, accept).await;
            assert_eq!(r.content_type(), GQL, "{accept:?}");
            r.assert_error(
                StatusCode::BAD_REQUEST,
                artemis_core::executor::SUBSCRIPTION_NEEDS_STREAM_MESSAGE,
            );
        }
    }

    #[tokio::test]
    async fn field_errors_are_200() {
        for accept in [ACCEPT_GQL, ACCEPT_JSON] {
            let r = post_reply(r#"{"query":"{ hello fail }"}"#, accept).await;
            assert_eq!(r.status, StatusCode::OK);
            assert_eq!(
                r.body,
                r#"{"errors":[{"message":"boom","locations":[{"line":1,"column":9}],"path":["fail"],"extensions":{"code":"BOOM"}}],"data":{"hello":"Hello, world!","fail":null}}"#
            );
        }
    }

    #[tokio::test]
    async fn null_data_is_200() {
        for accept in [ACCEPT_GQL, ACCEPT_JSON] {
            let r = post_reply(r#"{"query":"{ mustFail }"}"#, accept).await;
            assert_eq!(r.status, StatusCode::OK);
            assert_eq!(r.data(), Some(artemis_core::Value::Null));
            assert_eq!(r.error_messages(), ["bubbles"]);
        }
    }
}

mod negotiation {
    use super::*;

    #[tokio::test]
    async fn picks_the_media_type() {
        for (accept, expected) in [
            (None, JSON),
            (Some("application/json"), JSON),
            (Some("application/graphql-response+json"), GQL),
            (
                Some("application/graphql-response+json, application/json;q=0.9"),
                GQL,
            ),
            (
                Some("application/json, application/graphql-response+json;q=0.5"),
                JSON,
            ),
            (Some("*/*"), JSON),
            (Some("text/html, */*;q=0.8"), JSON),
            (Some("application/*"), JSON),
        ] {
            let r = post_reply(r#"{"query":"{ hello }"}"#, accept).await;
            assert_eq!(r.status, StatusCode::OK, "{accept:?}");
            assert_eq!(r.content_type(), expected, "{accept:?}");
        }
    }

    #[tokio::test]
    async fn unacceptable_is_406() {
        for accept in [
            "text/html",
            "application/xml",
            "application/json;q=0",
            "application/json; charset=latin1",
        ] {
            let r = post_reply(r#"{"query":"{ hello }"}"#, Some(accept)).await;
            r.assert_error(StatusCode::NOT_ACCEPTABLE, "Accept");
            assert_eq!(r.content_type(), JSON);
            let r = get_reply("query=%7Bhello%7D", Some(accept)).await;
            assert_eq!(r.status, StatusCode::NOT_ACCEPTABLE);
        }
    }
}

mod get_requests {
    use super::*;

    #[tokio::test]
    async fn executes_a_query() {
        let r = get_reply(&format!("query={}", enc("{ hello }")), None).await;
        assert_eq!(r.status, StatusCode::OK);
        assert_eq!(r.content_type(), JSON);
        assert_eq!(r.body, r#"{"data":{"hello":"Hello, world!"}}"#);
    }

    #[tokio::test]
    async fn decodes_all_parameters() {
        let qs = format!(
            "operationName=B&query={}&variables={}&extensions={}&other=ignored",
            enc("query A { me } query B($n: String) { hello(name: $n) ext(key: \"k\") }"),
            enc(r#"{"n":"Grace Hopper"}"#),
            enc(r#"{"k":[true]}"#),
        );
        let r = get_reply(&qs, ACCEPT_GQL).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.body);
        assert_eq!(r.content_type(), GQL);
        assert_eq!(
            r.body,
            r#"{"data":{"hello":"Hello, Grace Hopper!","ext":"[true]"}}"#
        );
    }

    #[tokio::test]
    async fn plus_is_a_space() {
        let r = get_reply("query=query+Q+%7B+hello+%7D", None).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    }

    #[tokio::test]
    async fn empty_optional_parameters_are_absent() {
        let r = get_reply(
            "query=%7Bhello%7D&operationName=&variables=&extensions=",
            ACCEPT_GQL,
        )
        .await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.body);
        let r = get_reply("query=%7Bhello%7D&variables=null", ACCEPT_GQL).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    }

    #[tokio::test]
    async fn rejects_mutations_with_405() {
        for qs in [
            format!("query={}", enc("mutation { incr(by: 1) }")),
            format!(
                "query={}&operationName=M",
                enc("query Q { hello } mutation M { incr(by: 1) }")
            ),
        ] {
            for accept in [ACCEPT_GQL, ACCEPT_JSON] {
                let r = get_reply(&qs, accept).await;
                r.assert_error(
                    StatusCode::METHOD_NOT_ALLOWED,
                    "mutations cannot be executed over GET",
                );
                assert_eq!(r.headers["allow"], "POST");
            }
        }
        // Selecting the query of a mixed document is fine.
        let qs = format!(
            "query={}&operationName=Q",
            enc("query Q { hello } mutation M { incr(by: 1) }")
        );
        assert_eq!(get_reply(&qs, None).await.status, StatusCode::OK);
        // A field merely named like the keyword is not a mutation.
        let r = get_reply(&format!("query={}", enc("{ mutation: hello }")), None).await;
        assert_eq!(r.status, StatusCode::OK, "{}", r.body);
    }

    #[tokio::test]
    async fn rejects_ill_formed_parameters() {
        for (qs, needle) in [
            ("", "missing \"query\""),
            ("operationName=A", "missing \"query\""),
            ("query=%7Bhello%7D&query=%7Bme%7D", "must not be repeated"),
            (
                "query=%7Bhello%7D&variables=%7B",
                "\"variables\" is not valid JSON",
            ),
            (
                "query=%7Bhello%7D&variables=%5B1%5D",
                "\"variables\" must be a JSON object",
            ),
            (
                "query=%7Bhello%7D&extensions=1",
                "\"extensions\" must be a JSON object",
            ),
            ("query=%zz", "percent-encoding"),
            ("query=%FF", "UTF-8"),
        ] {
            for accept in [ACCEPT_GQL, ACCEPT_JSON] {
                get_reply(qs, accept)
                    .await
                    .assert_error(StatusCode::BAD_REQUEST, needle);
            }
        }
    }

    #[tokio::test]
    async fn request_errors_follow_the_media_type_rules() {
        let qs = format!("query={}", enc("{ nope }"));
        get_reply(&qs, ACCEPT_GQL)
            .await
            .assert_error(StatusCode::BAD_REQUEST, "nope");
        get_reply(&qs, ACCEPT_JSON)
            .await
            .assert_error(StatusCode::BAD_REQUEST, "nope");
        let qs = format!("query={}", enc("{ hello"));
        get_reply(&qs, ACCEPT_GQL)
            .await
            .assert_error(StatusCode::BAD_REQUEST, "expected '}'");
    }
}

#[tokio::test]
async fn other_methods_are_405() {
    for method in [Method::PUT, Method::DELETE, Method::PATCH, Method::OPTIONS] {
        let req = Request::builder()
            .method(method.clone())
            .uri("/graphql")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"query":"{ hello }"}"#))
            .unwrap();
        let r = send(service(), req).await;
        assert_eq!(r.status, StatusCode::METHOD_NOT_ALLOWED, "{method}");
        assert_eq!(r.headers["allow"], "GET, HEAD, POST");
    }
}
