//! `multipart/mixed` bodies written into shared slabs (PR #42: `part_into`
//! reclaims its buffer when the consumer dropped the previous parts, and
//! reserves 4 KiB slabs once it cannot): whatever the consumer does with
//! the frames (drops each one before polling the next, keeps every one, or
//! collects the body), the body is byte-for-byte the parts of the
//! response's payloads, followed by one closing delimiter, and a frame it
//! keeps never changes while later parts are written. Payload sizes grow
//! past the frame hint and past a slab, and shrink again, so every branch
//! (reclaim, reserve, slab, growth inside `extend_from_slice`) is taken.

use artemis_axum::GraphQL;
use artemis_server::{Server, Value, stream};
use axum::body::Body;
use bytes::Bytes;
use http::Request;
use http_body_util::BodyExt;
use tower::ServiceExt;

const PART: &str = "\r\n---\r\nContent-Type: application/json; charset=utf-8\r\n\r\n";
const CLOSE: &str = "\r\n-----\r\n";

/// Item `i` of `words`: lengths cycle through small, past the first frame,
/// past a 4 KiB slab, and back.
fn word(i: usize) -> String {
    let len = [3, 40, 700, 5000, 1, 9000, 12, 4090][i % 8] + i;
    "x".repeat(len)
}

fn server() -> Server {
    Server::builder()
        .sdl("type Query { hello: String! words(n: Int!): [String!]! }")
        .incremental_delivery(true)
        .query("hello", |_| Ok("world"))
        .query("words", |ctx| {
            let n: i64 = ctx.arg("n")?;
            let n = usize::try_from(n).unwrap_or(0);
            Ok(stream::iter((0..n).map(word)))
        })
        .build()
        .expect("valid server")
}

/// The expected body: every payload `execute_incremental` yields, framed.
async fn expected(query: &str) -> String {
    let mut out = String::new();
    let mut stream = server()
        .execute_incremental(artemis_server::Request::new(query))
        .await
        .expect("incremental");
    while let Some(payload) = stream.next().await {
        out.push_str(PART);
        out.push_str(&payload.to_json_string());
    }
    out.push_str(CLOSE);
    out
}

fn post(query: &str) -> Request<Body> {
    let body = Value::object([("query", Value::from(query))]);
    Request::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", "multipart/mixed")
        .body(Body::from(body.to_json_string()))
        .unwrap()
}

#[derive(Clone, Copy, Debug)]
enum Consumer {
    /// Drops each frame before polling the next (the buffer is reclaimed).
    Drops,
    /// Keeps every frame (no reclaim: slabs).
    Keeps,
    /// `BodyExt::collect`.
    Collects,
}

async fn body(query: &str, consumer: Consumer) -> String {
    let response = GraphQL::new(server()).oneshot(post(query)).await.unwrap();
    let mut body = response.into_body();
    if let Consumer::Collects = consumer {
        let bytes: Bytes = body.collect().await.unwrap().to_bytes();
        return String::from_utf8(bytes.to_vec()).unwrap();
    }
    let mut out = Vec::new();
    let mut kept: Vec<(Bytes, Vec<u8>)> = Vec::new();
    while let Some(frame) = body.frame().await {
        let data = frame.unwrap().into_data().unwrap();
        out.extend_from_slice(&data);
        if let Consumer::Keeps = consumer {
            let copy = data.to_vec();
            kept.push((data, copy));
        }
    }
    // A kept frame still holds the bytes it was handed out with.
    for (i, (frame, copy)) in kept.iter().enumerate() {
        assert_eq!(&frame[..], &copy[..], "frame {i} changed after it was sent");
    }
    String::from_utf8(out).unwrap()
}

#[tokio::test]
async fn bodies_are_the_framed_payloads_whatever_the_consumer_keeps() {
    let mut queries = vec![
        "{ hello }".to_owned(),
        "{ hello ... @defer { words(n: 4) } }".to_owned(),
    ];
    for n in [0, 1, 2, 3, 4, 5, 9, 17, 64] {
        for initial in [0, 1, 3] {
            queries.push(format!(
                "{{ words(n: {n}) @stream(initialCount: {initial}) }}"
            ));
        }
    }
    queries.push("{ words(n: 6) @stream ... @defer { hello w: words(n: 5) } }".to_owned());
    for query in &queries {
        let want = expected(query).await;
        assert_eq!(want.matches(CLOSE).count(), 1);
        for consumer in [Consumer::Drops, Consumer::Keeps, Consumer::Collects] {
            let got = body(query, consumer).await;
            assert!(got == want, "{query} ({consumer:?}): the body differs");
            assert!(got.ends_with(CLOSE));
        }
    }
}

/// `spec/WsFrameBuf.tla` `SerPanicContained` / `IdleBufIsEmpty`: a panic inside
/// `write_json_bytes` during multipart framing must be caught symmetrically with
/// `stream.poll_next` panics, clean `buf`, emit a clean `Internal server error`
/// part, and terminate with the close delimiter.
#[tokio::test]
async fn a_serialization_panic_ends_multipart_cleanly() {
    use std::any::Any;
    use std::sync::Arc;

    use artemis_core::{ObjectField, OrderedMap, TypedObject};

    struct PanickingTyped;
    impl TypedObject for PanickingTyped {
        fn type_name(&self) -> &'static str {
            "PanickingTyped"
        }
        fn field(&self, _name: &str) -> Option<ObjectField<'_>> {
            None
        }
        fn to_value_object(&self) -> OrderedMap<String, Value> {
            panic!("boom during multipart serialization");
        }
        fn as_any(&self) -> &(dyn Any + Send + Sync) {
            self
        }
        fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
            self
        }
    }

    let srv = Server::builder()
        .sdl("scalar Json type Query { hello: String! boom: Json! }")
        .incremental_delivery(true)
        .query("hello", |_| Ok("world"))
        .query("boom", |_| {
            Ok(Value::object([
                ("pad", Value::from("a".repeat(3000))),
                (
                    "boom",
                    Value::Typed(Arc::new(PanickingTyped) as Arc<dyn TypedObject>),
                ),
            ]))
        })
        .build()
        .expect("valid server");

    let response = GraphQL::new(srv)
        .oneshot(post("{ hello ... @defer { boom } }"))
        .await
        .unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    let expected_body = format!(
        "{PART}{{\"data\":{{\"hello\":\"world\"}},\"pending\":[{{\"id\":\"0\",\"path\":[]}}],\"hasNext\":true}}\
         {PART}{{\"errors\":[{{\"message\":\"Internal server error\"}}]}}\
         {CLOSE}"
    );
    assert_eq!(text, expected_body);
}
