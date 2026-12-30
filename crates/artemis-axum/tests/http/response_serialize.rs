//! Integration tests for `GraphQL::on_response_serialized`,
//! `GraphQL::and_on_response_serialized`, and `ResponseSerializeMetrics`.

use std::any::Any;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use artemis_axum::{GraphQL, ResponseSerializeMetrics};
use artemis_core::{ObjectField, OrderedMap, TypedObject, Value};
use artemis_server::{Request as GqlRequest, Server};
use axum::body::Body;
use axum::response::IntoResponse;
use http::{HeaderValue, Request, StatusCode};

use crate::common::{GQL, get, post, send};

#[derive(Debug, Clone)]
struct SlowOrLargeTyped {
    size: usize,
    sleep: Duration,
}

impl TypedObject for SlowOrLargeTyped {
    fn type_name(&self) -> &'static str {
        "SlowOrLargeTyped"
    }

    fn field(&self, _name: &str) -> Option<ObjectField<'_>> {
        None
    }

    fn to_value_object(&self) -> OrderedMap<String, Value> {
        if !self.sleep.is_zero() {
            std::thread::sleep(self.sleep);
        }
        let mut map = OrderedMap::new();
        map.insert("blob".to_owned(), Value::from("x".repeat(self.size)));
        map
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
        self
    }

    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}

fn payload_server() -> Server {
    Server::builder()
        .sdl(
            r"
            scalar JSON
            type Query {
                small: String!
                medium: String!
                large: String!
                underestimated: JSON!
                slow: JSON!
                hang: String!
            }
            type Mutation {
                bump: Boolean!
            }
            type Subscription {
                ticks: Int!
            }
            ",
        )
        .incremental_delivery(true)
        .query("small", |_| Ok("ok".to_owned()))
        .query("medium", |_| Ok("m".repeat(12_000)))
        .query("large", |_| Ok("l".repeat(80_000)))
        .query("underestimated", |_| {
            Ok(Value::Typed(Arc::new(SlowOrLargeTyped {
                size: 76_000,
                sleep: Duration::ZERO,
            }) as Arc<dyn TypedObject>))
        })
        .query("slow", |_| {
            Ok(Value::Typed(Arc::new(SlowOrLargeTyped {
                size: 16,
                sleep: Duration::from_millis(6),
            }) as Arc<dyn TypedObject>))
        })
        .query("hang", |_| async {
            std::future::pending::<()>().await;
            Ok("never".to_owned())
        })
        .mutation("bump", |_| Ok(true))
        .subscription("ticks", |_| Ok(artemis_server::stream::iter(0..2_i64)))
        .build()
        .expect("valid server")
}

#[tokio::test]
async fn reports_accurate_bytes_status_and_duration_across_slab_and_overflow_paths() {
    let captured = Arc::new(Mutex::new(Vec::<ResponseSerializeMetrics>::new()));
    let cap = Arc::clone(&captured);
    let svc = GraphQL::new(payload_server()).on_response_serialized(move |_gql, metrics, resp| {
        assert_eq!(resp.status(), metrics.status);
        cap.lock().unwrap().push(*metrics);
    });

    for query in [
        r#"{"query":"{ small }"}"#,
        r#"{"query":"{ medium }"}"#,
        r#"{"query":"{ large }"}"#,
        r#"{"query":"{ underestimated }"}"#,
        r#"{"query":"{ slow }"}"#,
        r#"{"query":"{ doesNotExist }"}"#,
    ] {
        let reply = send(svc.clone(), post(query, Some(GQL))).await;
        let recorded = captured.lock().unwrap().pop().expect("hook must run");
        assert_eq!(recorded.encoded_bytes, reply.body.len(), "query={query}");
        assert_eq!(recorded.status, reply.status, "query={query}");
        if query.contains("doesNotExist") {
            assert_eq!(recorded.status, StatusCode::BAD_REQUEST);
        } else {
            assert_eq!(recorded.status, StatusCode::OK);
            assert_eq!(
                reply.error_messages(),
                Vec::<String>::new(),
                "query={query}"
            );
        }
        if query.contains("large") || query.contains("underestimated") {
            assert!(
                recorded.encoded_bytes > 64 * 1024,
                "query={query} must exercise overflow (>64 KiB), got {} bytes",
                recorded.encoded_bytes
            );
        }
        if query.contains("slow") {
            assert!(
                recorded.duration >= Duration::from_millis(4),
                "expected real serialization timing for slow TypedObject, got {:?}",
                recorded.duration
            );
        }
    }
}

#[tokio::test]
async fn hook_composition_order_replace_semantics_and_on_response_ordering() {
    let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let e1 = Arc::clone(&events);
    let e2 = Arc::clone(&events);
    let e3 = Arc::clone(&events);

    let svc = GraphQL::new(payload_server())
        .on_response_serialized(move |_gql, metrics, resp| {
            e1.lock().unwrap().push("ser-1");
            resp.headers_mut()
                .insert("x-encoded-bytes", HeaderValue::from(metrics.encoded_bytes));
        })
        .and_on_response_serialized(move |_gql, metrics, resp| {
            e2.lock().unwrap().push("ser-2");
            assert_eq!(resp.status(), metrics.status);
            assert!(resp.headers().contains_key("x-encoded-bytes"));
            resp.headers_mut()
                .append("x-order", HeaderValue::from_static("ser-2"));
        })
        .on_response(move |_gql, resp| {
            e3.lock().unwrap().push("resp-1");
            assert!(
                resp.headers().contains_key("x-encoded-bytes")
                    || resp.headers().contains_key("x-replaced-bytes")
            );
            resp.headers_mut()
                .append("x-order", HeaderValue::from_static("resp-1"));
        });

    let reply = send(svc.clone(), post(r#"{"query":"{ small }"}"#, Some(GQL))).await;
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(
        reply.headers["x-encoded-bytes"],
        reply.body.len().to_string()
    );
    assert_eq!(*events.lock().unwrap(), vec!["ser-1", "ser-2", "resp-1"]);

    // Replacing with `on_response_serialized` drops earlier serialization hooks.
    events.lock().unwrap().clear();
    let replaced = svc.on_response_serialized(|_gql, metrics, resp| {
        resp.headers_mut()
            .insert("x-replaced-bytes", HeaderValue::from(metrics.encoded_bytes));
    });
    let reply = send(replaced, post(r#"{"query":"{ small }"}"#, Some(GQL))).await;
    assert!(!reply.headers.contains_key("x-encoded-bytes"));
    assert_eq!(
        reply.headers["x-replaced-bytes"],
        reply.body.len().to_string()
    );
    assert_eq!(*events.lock().unwrap(), vec!["resp-1"]);
}

#[tokio::test]
async fn get_head_handle_timeout_and_late_get_mutation_refusal() {
    let captured = Arc::new(Mutex::new(Vec::<ResponseSerializeMetrics>::new()));
    let cap = Arc::clone(&captured);
    let svc = GraphQL::new(payload_server()).on_response_serialized(move |_gql, metrics, resp| {
        cap.lock().unwrap().push(*metrics);
        resp.headers_mut()
            .insert("x-ser-bytes", HeaderValue::from(metrics.encoded_bytes));
    });

    // GET
    let reply = send(svc.clone(), get("query=%7Bsmall%7D", Some(GQL))).await;
    let m = captured.lock().unwrap().pop().unwrap();
    assert_eq!(reply.status, StatusCode::OK);
    assert_eq!(m.status, StatusCode::OK);
    assert_eq!(m.encoded_bytes, reply.body.len());

    // HEAD: empty body, Content-Length matches metrics.encoded_bytes, header preserved
    let head_req = Request::head("/graphql?query=%7Bsmall%7D")
        .header("accept", GQL)
        .body(Body::empty())
        .unwrap();
    let head_reply = send(svc.clone(), head_req).await;
    let m = captured.lock().unwrap().pop().unwrap();
    assert_eq!(head_reply.status, StatusCode::OK);
    assert_eq!(head_reply.body, "");
    assert_eq!(
        head_reply.headers["content-length"],
        m.encoded_bytes.to_string()
    );
    assert_eq!(
        head_reply.headers["x-ser-bytes"],
        m.encoded_bytes.to_string()
    );

    // Direct `GraphQL::handle` path
    let resp = svc
        .handle(post(r#"{"query":"{ small }"}"#, Some(GQL)))
        .await;
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let m = captured.lock().unwrap().pop().unwrap();
    assert_eq!(m.status, status);
    assert_eq!(m.encoded_bytes, bytes.len());

    // Late GET mutation refusal (context hook swaps query for mutation) -> 405
    let cap = Arc::clone(&captured);
    let late_svc = GraphQL::new(payload_server())
        .context(|_parts, _req| Ok(GqlRequest::new("mutation { bump }")))
        .on_response_serialized(move |_gql, metrics, _resp| {
            cap.lock().unwrap().push(*metrics);
        });
    let late_reply = send(late_svc, get("query=%7Bsmall%7D", Some(GQL))).await;
    let m = captured.lock().unwrap().pop().unwrap();
    assert_eq!(late_reply.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(m.status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(m.encoded_bytes, late_reply.body.len());

    // Execution timeout -> 504
    let cap = Arc::clone(&captured);
    let timed_svc = GraphQL::new(payload_server())
        .timeout(Some(Duration::from_millis(20)))
        .on_response_serialized(move |_gql, metrics, _resp| {
            cap.lock().unwrap().push(*metrics);
        });
    let timed_reply = send(timed_svc, post(r#"{"query":"{ hang }"}"#, Some(GQL))).await;
    let m = captured.lock().unwrap().pop().unwrap();
    assert_eq!(timed_reply.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(m.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(m.encoded_bytes, timed_reply.body.len());
}

#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn skipped_on_rejections_context_errors_and_streams_but_runs_on_multipart_error() {
    let calls = Arc::new(Mutex::new(Vec::<ResponseSerializeMetrics>::new()));
    let c = Arc::clone(&calls);

    let svc = GraphQL::new(payload_server())
        .body_limit(64)
        .on_response_serialized(move |_gql, metrics, _resp| {
            c.lock().unwrap().push(*metrics);
        });

    // 400 malformed JSON
    let r = send(svc.clone(), post("{bad", Some(GQL))).await;
    assert_eq!(r.status, StatusCode::BAD_REQUEST);
    // 405 PUT
    let put = Request::put("/graphql")
        .header("accept", GQL)
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        send(svc.clone(), put).await.status,
        StatusCode::METHOD_NOT_ALLOWED
    );
    // 406 unacceptable Accept
    assert_eq!(
        send(
            svc.clone(),
            post(r#"{"query":"{ small }"}"#, Some("text/plain"))
        )
        .await
        .status,
        StatusCode::NOT_ACCEPTABLE
    );
    // 413 oversized body
    let big = format!(r#"{{"query":"{{ {} }}"}}"#, "a".repeat(128));
    assert_eq!(
        send(svc.clone(), post(&big, Some(GQL))).await.status,
        StatusCode::PAYLOAD_TOO_LARGE
    );
    // 415 wrong content-type
    let wrong_ct = Request::post("/graphql")
        .header("content-type", "text/plain")
        .header("accept", GQL)
        .body(Body::from("{}"))
        .unwrap();
    assert_eq!(
        send(svc.clone(), wrong_ct).await.status,
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    assert!(calls.lock().unwrap().is_empty());

    // Context hook Err(401)
    let c = Arc::clone(&calls);
    let reject_svc = GraphQL::new(payload_server())
        .context(|_parts, _req| Err((StatusCode::UNAUTHORIZED, "no").into_response()))
        .on_response_serialized(move |_gql, metrics, _resp| {
            c.lock().unwrap().push(*metrics);
        });
    assert_eq!(
        send(reject_svc, post(r#"{"query":"{ small }"}"#, Some(GQL)))
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );
    assert!(calls.lock().unwrap().is_empty());

    // Context hook timeout -> 504
    let c = Arc::clone(&calls);
    let ctx_timeout_svc = GraphQL::new(payload_server())
        .timeout(Some(Duration::from_millis(15)))
        .context(|_parts, req| async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(req)
        })
        .on_response_serialized(move |_gql, metrics, _resp| {
            c.lock().unwrap().push(*metrics);
        });
    assert_eq!(
        send(ctx_timeout_svc, post(r#"{"query":"{ small }"}"#, Some(GQL)))
            .await
            .status,
        StatusCode::GATEWAY_TIMEOUT
    );
    assert!(calls.lock().unwrap().is_empty());

    // Multipart streaming 200 -> skipped
    let mp = send(
        svc.clone(),
        post(
            r#"{"query":"{ small ... @defer { slow } }"}"#,
            Some("multipart/mixed"),
        ),
    )
    .await;
    assert_eq!(mp.status, StatusCode::OK);
    assert!(calls.lock().unwrap().is_empty());

    // Multipart pre-stream 400 request error -> runs
    let mp_err = send(
        svc.clone(),
        post(r#"{"query":"{ doesNotExist }"}"#, Some("multipart/mixed")),
    )
    .await;
    assert_eq!(mp_err.status, StatusCode::BAD_REQUEST);
    let m = calls
        .lock()
        .unwrap()
        .pop()
        .expect("multipart 400 must invoke hook");
    assert_eq!(m.status, StatusCode::BAD_REQUEST);
    assert_eq!(m.encoded_bytes, mp_err.body.len());

    // SSE stream -> skipped
    #[cfg(feature = "sse")]
    {
        let sse = send(
            svc,
            post(
                r#"{"query":"subscription { ticks }"}"#,
                Some("text/event-stream"),
            ),
        )
        .await;
        assert_eq!(sse.status, StatusCode::OK);
        assert!(calls.lock().unwrap().is_empty());
    }
}

/// End-to-end HTTP pipeline test combining:
/// - `DocumentCache` (`document_cache_hit()` observed via
///   `optional_outer_instrumentation(Some(...))`),
/// - `ServerBuilder::loader_observer` (per-request coalesced batch start/end),
/// - `GraphQL::on_response_serialized` (encoded bytes, status, and duration).
mod http_pipeline_observability {
    use std::collections::HashMap;
    use std::future::Future;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use artemis_axum::{GraphQL, ResponseSerializeMetrics};
    use artemis_core::{
        ExecuteAction, ExecuteContext, ExecutionResponse, Instrumentation, InstrumentationPhases,
        NextExecute, RequestEndContext, Value,
    };
    use artemis_server::{BatchEndEvent, BatchStartEvent, LoaderObserver, Server, TryBatchLoader};
    use http::{HeaderValue, StatusCode};

    use crate::common::{GQL, post, send};

    #[derive(Default)]
    struct OuterCacheHitProbe {
        execute_hits: Mutex<Vec<Option<bool>>>,
        request_end_hits: Mutex<Vec<Option<bool>>>,
    }

    impl Instrumentation for OuterCacheHitProbe {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::REQUEST | InstrumentationPhases::EXECUTE
        }

        fn wrap_execute<'a>(
            &'a self,
            ctx: ExecuteContext<'a>,
            next: NextExecute<'a>,
        ) -> ExecuteAction<'a> {
            self.execute_hits
                .lock()
                .unwrap()
                .push(ctx.document_cache_hit());
            ExecuteAction::Continue(ctx, next)
        }

        fn on_request_end(
            &self,
            ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.request_end_hits
                .lock()
                .unwrap()
                .push(ctx.document_cache_hit());
        }
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct BatchSummary {
        key_count: usize,
        ok_count: usize,
        missing_count: usize,
        err_count: usize,
        batch_failed: bool,
    }

    #[derive(Clone, Default)]
    struct BatchRecorder {
        starts: Arc<Mutex<Vec<usize>>>,
        ends: Arc<Mutex<Vec<BatchSummary>>>,
    }

    impl LoaderObserver for BatchRecorder {
        fn on_batch_start(&self, event: &BatchStartEvent<'_>) {
            self.starts.lock().unwrap().push(event.key_count);
        }

        fn on_batch_end(&self, event: &BatchEndEvent<'_>) {
            self.ends.lock().unwrap().push(BatchSummary {
                key_count: event.key_count,
                ok_count: event.ok_count,
                missing_count: event.missing_count,
                err_count: event.err_count,
                batch_failed: event.batch_failed,
            });
        }
    }

    #[derive(Clone)]
    struct ItemTryLoader;

    impl TryBatchLoader for ItemTryLoader {
        type Key = i64;
        type Value = String;
        type Error = std::convert::Infallible;

        fn load_batch_try(
            &self,
            keys: &[i64],
        ) -> impl Future<Output = Result<HashMap<i64, Result<String, Self::Error>>, Self::Error>> + Send
        {
            let map = keys
                .iter()
                .filter(|&&id| id > 0)
                .map(|&id| (id, Ok(format!("item-{id}"))))
                .collect();
            std::future::ready(Ok(map))
        }
    }

    fn build_pipeline_server(
        outer: Arc<OuterCacheHitProbe>,
        loader_recorder: BatchRecorder,
    ) -> Server {
        Server::builder()
            .sdl(
                r"
                type Query {
                    items(ids: [Int!]!): [Item!]!
                }
                type Item {
                    id: Int!
                    label: String
                }
                ",
            )
            .loader_try(ItemTryLoader)
            .loader_observer(loader_recorder)
            .optional_outer_instrumentation(Some(outer))
            .query("items", |ctx| {
                let ids: Vec<i64> = ctx.arg("ids")?;
                Ok(ids
                    .into_iter()
                    .map(|id| Value::object([("id", Value::Int(id))]))
                    .collect::<Vec<_>>())
            })
            .resolver("Item", "label", |ctx| {
                let loader = ctx.loader_try::<ItemTryLoader>()?;
                let id: i64 = ctx.parent_field("id")?;
                Ok(async move { Ok(loader.load(id).await?) })
            })
            .build()
            .expect("valid server")
    }

    #[tokio::test]
    async fn http_pipeline_combines_document_cache_hit_loader_observer_and_response_serialize() {
        let outer = Arc::new(OuterCacheHitProbe::default());
        let loader_recorder = BatchRecorder::default();
        let serialize_metrics = Arc::new(Mutex::new(Vec::<ResponseSerializeMetrics>::new()));
        let metrics_sink = Arc::clone(&serialize_metrics);

        let server = build_pipeline_server(Arc::clone(&outer), loader_recorder.clone());
        let svc = GraphQL::new(server).on_response_serialized(move |_gql, metrics, resp| {
            assert_eq!(resp.status(), metrics.status);
            metrics_sink.lock().unwrap().push(*metrics);
            resp.headers_mut()
                .insert("x-encoded-bytes", HeaderValue::from(metrics.encoded_bytes));
        });

        let body = r#"{"query":"{ items(ids: [1, 2, 0]) { id label } }"}"#;
        let expected_json = r#"{"data":{"items":[{"id":1,"label":"item-1"},{"id":2,"label":"item-2"},{"id":0,"label":null}]}}"#;

        // Request 1: DocumentCache miss, single coalesced batch of 3 keys (2 ok, 1 missing).
        let first = send(svc.clone(), post(body, Some(GQL))).await;
        assert_eq!(first.status, StatusCode::OK);
        assert_eq!(first.body, expected_json);
        assert_eq!(
            first.headers["x-encoded-bytes"],
            first.body.len().to_string()
        );

        // Request 2: identical document -> DocumentCache hit, fresh per-request loader batch.
        let second = send(svc, post(body, Some(GQL))).await;
        assert_eq!(second.status, StatusCode::OK);
        assert_eq!(second.body, expected_json);
        assert_eq!(
            second.headers["x-encoded-bytes"],
            second.body.len().to_string()
        );

        // Outer instrumentation observed miss then hit in both execute and request-end hooks.
        assert_eq!(
            *outer.execute_hits.lock().unwrap(),
            vec![Some(false), Some(true)]
        );
        assert_eq!(
            *outer.request_end_hits.lock().unwrap(),
            vec![Some(false), Some(true)]
        );

        // LoaderObserver observed one coalesced 3-key batch per HTTP request.
        assert_eq!(*loader_recorder.starts.lock().unwrap(), vec![3, 3]);
        assert_eq!(
            *loader_recorder.ends.lock().unwrap(),
            vec![
                BatchSummary {
                    key_count: 3,
                    ok_count: 2,
                    missing_count: 1,
                    err_count: 0,
                    batch_failed: false,
                },
                BatchSummary {
                    key_count: 3,
                    ok_count: 2,
                    missing_count: 1,
                    err_count: 0,
                    batch_failed: false,
                },
            ]
        );

        // ResponseSerializeMetrics recorded both responses with exact bytes, status, and duration.
        let recorded = serialize_metrics.lock().unwrap().clone();
        assert_eq!(recorded.len(), 2);
        for (metrics, reply) in recorded.iter().zip([&first, &second]) {
            assert_eq!(metrics.status, StatusCode::OK);
            assert_eq!(metrics.encoded_bytes, reply.body.len());
            assert_eq!(metrics.encoded_bytes, expected_json.len());
            assert!(metrics.duration < Duration::from_secs(10));
        }
    }
}
