//! Integration tests for `artemis-opentelemetry` capturing real span trees
//! with `opentelemetry_sdk`'s `InMemorySpanExporter`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[cfg(feature = "http")]
use artemis_axum::GraphQL;
use artemis_opentelemetry::{
    DocumentRecording, FieldAttributesFn, FieldSpans, OpenTelemetryInstrumentation,
    OpenTelemetryOptions, ParentTraceContext, RequestAttributesFn, ResponseAttributesFn,
    W3cTraceContextPropagator, semconv,
};
#[cfg(feature = "http")]
use artemis_opentelemetry::{
    RequestTraceContext, current_context, current_span_context, inject_current_context,
};
use artemis_server::{Error, FederatedTracingOptions, FieldError, Request, Server, Value, stream};
#[cfg(feature = "http")]
use axum::Router;
#[cfg(feature = "http")]
use axum::body::Body;
#[cfg(feature = "http")]
use axum::http::{Request as HttpRequest, StatusCode};
use opentelemetry::propagation::text_map_propagator::FieldIter;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
#[cfg(feature = "http")]
use opentelemetry::trace::Span;
use opentelemetry::trace::{
    Link, SpanId, SpanKind, Status, TraceContextExt, TraceId, TraceState, Tracer, TracerProvider,
};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::trace::{
    InMemorySpanExporter, SamplingDecision, SamplingResult, SdkTracerProvider, ShouldSample,
    SpanData,
};
use tokio::sync::Notify;
#[cfg(feature = "http")]
use tower::ServiceExt;

fn test_tracer() -> (SdkTracerProvider, InMemorySpanExporter) {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    (provider, exporter)
}

fn attr_str<'a>(span: &'a SpanData, key: &str) -> Option<&'a str> {
    span.attributes.iter().find_map(|kv| {
        if kv.key.as_str() == key {
            match &kv.value {
                opentelemetry::Value::String(s) => Some(s.as_str()),
                _ => None,
            }
        } else {
            None
        }
    })
}

fn attr_bool(span: &SpanData, key: &str) -> Option<bool> {
    span.attributes.iter().find_map(|kv| {
        if kv.key.as_str() == key {
            match &kv.value {
                opentelemetry::Value::Bool(b) => Some(*b),
                _ => None,
            }
        } else {
            None
        }
    })
}

fn attr_i64(span: &SpanData, key: &str) -> Option<i64> {
    span.attributes.iter().find_map(|kv| {
        if kv.key.as_str() == key {
            match &kv.value {
                opentelemetry::Value::I64(n) => Some(*n),
                _ => None,
            }
        } else {
            None
        }
    })
}

fn find_span<'a>(spans: &'a [SpanData], name: &str) -> &'a SpanData {
    spans.iter().find(|s| s.name == name).unwrap_or_else(|| {
        panic!(
            "missing span `{name}` in {:?}",
            spans.iter().map(|s| &s.name).collect::<Vec<_>>()
        )
    })
}

fn build_server<T>(inst: OpenTelemetryInstrumentation<T>) -> Server
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    Server::builder()
        .sdl(
            r"
            type Query {
                user(id: ID!): User
                fail: String
                items: [Item!]!
            }
            type Mutation {
                renameUser(id: ID!, name: String!): User!
            }
            type Subscription {
                ticks(count: Int!): Int!
                badSub: Int!
            }
            type User {
                id: ID!
                name: String!
                profile: Profile!
            }
            type Profile {
                bio: String!
            }
            type Item {
                id: Int!
                computed: String!
            }
            ",
        )
        .query("user", |ctx| {
            let id: String = ctx.arg("id")?;
            Ok(Some(Value::object([
                ("id", Value::from(id)),
                ("name", Value::from("Ada")),
                ("profile", Value::object([("bio", Value::from("Pioneer"))])),
            ])))
        })
        .query("fail", |_| {
            Err::<Option<String>, _>(Error::public(
                FieldError::new("boom").with_extension("code", Value::from("EXPLODED")),
            ))
        })
        .query("items", |_| {
            Ok(vec![
                Value::object([("id", Value::Int(1))]),
                Value::object([("id", Value::Int(2))]),
            ])
        })
        .resolver("Item", "computed", |ctx| {
            let id: i64 = ctx.parent_field("id")?;
            Ok(format!("item-{id}"))
        })
        .mutation("renameUser", |ctx| {
            let id: String = ctx.arg("id")?;
            let name: String = ctx.arg("name")?;
            Ok(Value::object([
                ("id", Value::from(id)),
                ("name", Value::from(name)),
                ("profile", Value::object([("bio", Value::from("Updated"))])),
            ]))
        })
        .subscription("ticks", |ctx| {
            let count: i64 = ctx.arg("count")?;
            Ok(stream::iter(1..=count))
        })
        .subscription("badSub", |_| {
            Err::<artemis_server::stream::Iter<std::iter::Empty<i64>>, _>(Error::public(
                FieldError::new("subscription refused")
                    .with_extension("code", Value::from("REFUSED")),
            ))
        })
        .instrumentation(inst)
        .build()
        .expect("valid server")
}

#[tokio::test]
async fn query_emits_request_parse_validate_execute_hierarchy() {
    let (provider, exporter) = test_tracer();
    let server = build_server(OpenTelemetryInstrumentation::new(provider.tracer("test")));

    let resp = server
        .execute(Request::new(
            r#"query GetUser { user(id: "42") { id name } }"#,
        ))
        .await;
    assert!(resp.is_ok());

    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(
        spans.len(),
        4,
        "expected request + parse + validate + execute"
    );

    let root = find_span(&spans, "query");
    let parse = find_span(&spans, semconv::SPAN_PARSE);
    let validate = find_span(&spans, semconv::SPAN_VALIDATE);
    let execute = find_span(&spans, semconv::SPAN_EXECUTE);

    assert_eq!(root.span_kind, SpanKind::Server);
    assert_eq!(root.parent_span_id, SpanId::INVALID);
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_TYPE),
        Some("query")
    );
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_NAME),
        Some("GetUser")
    );
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_DOCUMENT),
        None,
        "off by default"
    );
    assert_eq!(root.status, Status::Unset);

    let root_id = root.span_context.span_id();
    let trace_id = root.span_context.trace_id();
    for child in [parse, validate, execute] {
        assert_eq!(child.span_kind, SpanKind::Internal);
        assert_eq!(child.span_context.trace_id(), trace_id);
        assert_eq!(child.parent_span_id, root_id);
        assert_eq!(child.status, Status::Unset);
    }
}

#[tokio::test]
async fn mutation_and_opt_in_operation_name_in_span_name() {
    let (provider, exporter) = test_tracer();
    let inst = OpenTelemetryInstrumentation::new(provider.tracer("test"))
        .include_operation_name_in_span_name(true);
    let server = build_server(inst);

    let resp = server
        .execute(Request::new(
            r#"mutation RenameUser { renameUser(id: "1", name: "Grace") { name } }"#,
        ))
        .await;
    assert!(resp.is_ok());

    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "mutation RenameUser");
    assert_eq!(root.span_kind, SpanKind::Server);
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_TYPE),
        Some("mutation")
    );
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_NAME),
        Some("RenameUser")
    );

    let exec = find_span(&spans, semconv::SPAN_EXECUTE);
    assert_eq!(exec.parent_span_id, root.span_context.span_id());
}

#[tokio::test]
async fn subscription_emits_subscribe_and_per_event_spans() {
    let (provider, exporter) = test_tracer();
    let server = build_server(OpenTelemetryInstrumentation::new(provider.tracer("test")));

    let mut sub = server
        .subscribe(Request::new("subscription WatchTicks { ticks(count: 2) }"))
        .await
        .expect("subscribed");
    let e1 = sub.next().await.expect("event 1");
    assert!(e1.is_ok());
    let e2 = sub.next().await.expect("event 2");
    assert!(e2.is_ok());
    assert!(sub.next().await.is_none());

    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "subscription");
    let parse = find_span(&spans, semconv::SPAN_PARSE);
    let validate = find_span(&spans, semconv::SPAN_VALIDATE);
    let sub_span = find_span(&spans, semconv::SPAN_SUBSCRIBE);
    let events: Vec<&SpanData> = spans
        .iter()
        .filter(|s| s.name == semconv::SPAN_SUBSCRIPTION_EVENT)
        .collect();
    assert_eq!(events.len(), 2, "one span per yielded event");

    let root_id = root.span_context.span_id();
    let trace_id = root.span_context.trace_id();
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_TYPE),
        Some("subscription")
    );
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_NAME),
        Some("WatchTicks")
    );
    for child in [parse, validate, sub_span, events[0], events[1]] {
        assert_eq!(child.span_context.trace_id(), trace_id);
        assert_eq!(child.parent_span_id, root_id);
        assert_eq!(child.status, Status::Unset);
    }
}

#[tokio::test]
async fn parse_validate_execute_and_subscribe_errors_set_status_and_events() {
    let (provider, exporter) = test_tracer();
    let server = build_server(OpenTelemetryInstrumentation::new(provider.tracer("test")));

    // 1. Parse error -> fallback request span name "GraphQL Operation".
    let r1 = server.execute(Request::new("{ ???")).await;
    assert_ne!(r1.errors.len(), 0);
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, semconv::SPAN_REQUEST_FALLBACK);
    let parse = find_span(&spans, semconv::SPAN_PARSE);
    assert!(matches!(root.status, Status::Error { .. }));
    assert_eq!(
        attr_str(root, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_REQUEST)
    );
    assert!(matches!(parse.status, Status::Error { .. }));
    assert_eq!(
        attr_str(parse, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_PARSE)
    );
    assert!(!parse.events.is_empty());
    exporter.reset();

    // 2. Validation error
    let r2 = server
        .execute(Request::new("query BadQuery { nope }"))
        .await;
    assert_eq!(r2.errors.len(), 1);
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    let validate = find_span(&spans, semconv::SPAN_VALIDATE);
    assert!(matches!(root.status, Status::Error { .. }));
    assert_eq!(
        attr_str(root, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_REQUEST)
    );
    assert!(matches!(validate.status, Status::Error { .. }));
    assert_eq!(
        attr_str(validate, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_VALIDATE)
    );
    assert!(!validate.events.is_empty());
    exporter.reset();

    // 3. Execution / resolver error
    let r3 = server.execute(Request::new("{ fail }")).await;
    assert_eq!(r3.errors.len(), 1);
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    let exec = find_span(&spans, semconv::SPAN_EXECUTE);
    assert!(matches!(root.status, Status::Error { .. }));
    assert_eq!(
        attr_str(root, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_REQUEST)
    );
    assert!(matches!(exec.status, Status::Error { .. }));
    assert_eq!(
        attr_str(exec, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_EXECUTE)
    );
    assert_eq!(semconv::ERROR_TYPE_EXECUTE, "graphql.execute");
    assert_eq!(exec.events.len(), 1);
    assert_eq!(exec.events[0].name, semconv::EVENT_GRAPHQL_ERROR);
    exporter.reset();

    // 4. Subscribe error
    let r4 = server
        .subscribe(Request::new("subscription { badSub }"))
        .await;
    assert!(r4.is_err());
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "subscription");
    let sub_span = find_span(&spans, semconv::SPAN_SUBSCRIBE);
    assert!(matches!(root.status, Status::Error { .. }));
    assert_eq!(
        attr_str(root, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_REQUEST)
    );
    assert!(matches!(sub_span.status, Status::Error { .. }));
    assert_eq!(
        attr_str(sub_span, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_SUBSCRIBE)
    );
    exporter.reset();

    // 5. Field span error
    let field_server = build_server(
        OpenTelemetryInstrumentation::new(provider.tracer("test"))
            .field_spans(FieldSpans::Resolvers),
    );
    let r5 = field_server.execute(Request::new("{ fail }")).await;
    assert_eq!(r5.errors.len(), 1);
    let spans = exporter.get_finished_spans().unwrap();
    let field = find_span(&spans, "Query.fail");
    assert!(matches!(field.status, Status::Error { .. }));
    assert_eq!(
        attr_str(field, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_FIELD)
    );
}

#[tokio::test]
async fn cancelled_query_and_subscription_close_all_open_spans() {
    let (provider, exporter) = test_tracer();
    let entered = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let entered_clone = Arc::clone(&entered);
    let gate_clone = Arc::clone(&gate);

    let server = Server::builder()
        .sdl("type Query { hang: String! } type Subscription { forever: Int! }")
        .query("hang", move |_| {
            let entered = Arc::clone(&entered_clone);
            let gate = Arc::clone(&gate_clone);
            async move {
                entered.notify_one();
                gate.notified().await;
                Ok("never")
            }
        })
        .subscription("forever", |_| Ok(stream::iter(1..=100_i64)))
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test"))
                .field_spans(FieldSpans::Resolvers),
        )
        .build()
        .unwrap();

    // 1. Cancel an in-flight async query while suspended inside a field resolver.
    let mut fut = Box::pin(server.execute(Request::new("{ hang }")));
    tokio::select! {
        _ = &mut fut => panic!("hang should not complete"),
        () = entered.notified() => {}
    }
    drop(fut);

    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    let exec = find_span(&spans, semconv::SPAN_EXECUTE);
    let field = find_span(&spans, "Query.hang");
    assert_eq!(attr_bool(root, semconv::GRAPHQL_CANCELLED), Some(true));
    assert_eq!(attr_bool(exec, semconv::GRAPHQL_CANCELLED), Some(true));
    assert_eq!(attr_bool(field, semconv::GRAPHQL_CANCELLED), Some(true));
    exporter.reset();

    // 2. Drop a subscription stream after consuming only 1 of 100 events.
    let mut sub = server
        .subscribe(Request::new("subscription { forever }"))
        .await
        .expect("subscribed");
    let _first = sub.next().await.expect("first event");
    drop(sub);

    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "subscription");
    assert_eq!(attr_bool(root, semconv::GRAPHQL_CANCELLED), Some(true));
}

#[cfg(feature = "http")]
#[tokio::test]
async fn incoming_traceparent_and_resolver_outbound_span_propagation_through_axum() {
    let (provider, exporter) = test_tracer();
    let outbound_tracer = provider.tracer("outbound");

    let server = Server::builder()
        .sdl("type Query { callDownstream: String! }")
        .query("callDownstream", move |ctx| {
            let tracer = outbound_tracer.clone();
            let req_trace_id = ctx
                .data_opt::<RequestTraceContext>()
                .map(|c| c.span_context().trace_id().to_string());
            async move {
                // Inside the async resolver, `current_context()` and
                // `current_span_context()` point at the active GraphQL span.
                let active_sc = current_span_context();
                assert!(active_sc.is_valid());
                assert_eq!(
                    req_trace_id.as_deref(),
                    Some(active_sc.trace_id().to_string().as_str())
                );

                let mut headers = HashMap::<String, String>::new();
                inject_current_context(&mut headers);
                let outbound_tp = headers.get("traceparent").cloned().unwrap_or_default();

                // Emit a child outbound span linked via `current_context()`.
                let mut child = tracer
                    .span_builder("db.query")
                    .with_kind(SpanKind::Client)
                    .start_with_context(&tracer, &current_context());
                child.end();

                Ok(outbound_tp)
            }
        })
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test"))
                .field_spans(FieldSpans::Resolvers),
        )
        .build()
        .unwrap();

    let graphql = GraphQL::new(server).context(|parts, mut request| {
        if let Some(parent) = ParentTraceContext::from_headers(&parts.headers) {
            request = request.data(parent);
        }
        Ok(request)
    });
    let app = Router::new().route_service("/graphql", graphql);

    let incoming_trace_id = "0af7651916cd43dd8448eb211c80319c";
    let incoming_parent_id = "b7ad6b7169203331";
    let traceparent = format!("00-{incoming_trace_id}-{incoming_parent_id}-01");

    let req = HttpRequest::post("/graphql")
        .header("content-type", "application/json")
        .header("accept", "application/graphql-response+json")
        .header("traceparent", &traceparent)
        .body(Body::from(r#"{"query":"{ callDownstream }"}"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let spans = exporter.get_finished_spans().unwrap();
    let expected_trace = TraceId::from_hex(incoming_trace_id).unwrap();
    let expected_parent = SpanId::from_hex(incoming_parent_id).unwrap();

    let root = find_span(&spans, "query");
    let exec = find_span(&spans, semconv::SPAN_EXECUTE);
    let field = find_span(&spans, "Query.callDownstream");
    let db = find_span(&spans, "db.query");

    assert_eq!(root.span_context.trace_id(), expected_trace);
    assert_eq!(root.parent_span_id, expected_parent);
    assert_eq!(exec.span_context.trace_id(), expected_trace);
    assert_eq!(exec.parent_span_id, root.span_context.span_id());
    assert_eq!(field.span_context.trace_id(), expected_trace);
    assert_eq!(field.parent_span_id, exec.span_context.span_id());
    assert_eq!(db.span_context.trace_id(), expected_trace);
    assert_eq!(db.parent_span_id, field.span_context.span_id());
}

#[tokio::test]
async fn parent_trace_context_and_raw_otel_context_link_without_http() {
    let (provider, exporter) = test_tracer();
    let server = build_server(OpenTelemetryInstrumentation::new(provider.tracer("test")));

    let incoming_trace_id = "0af7651916cd43dd8448eb211c80319c";
    let incoming_parent_id = "b7ad6b7169203331";
    let mut carrier = HashMap::new();
    carrier.insert(
        "traceparent".to_owned(),
        format!("00-{incoming_trace_id}-{incoming_parent_id}-01"),
    );

    // 1. Typed `ParentTraceContext` via `ParentTraceContext::extract`.
    let parent = ParentTraceContext::extract(&carrier).expect("valid traceparent");
    let resp = server
        .execute(Request::new(r#"{ user(id: "1") { id } }"#).data(parent.clone()))
        .await;
    assert!(resp.is_ok());

    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    assert_eq!(
        root.span_context.trace_id(),
        TraceId::from_hex(incoming_trace_id).unwrap()
    );
    assert_eq!(
        root.parent_span_id,
        SpanId::from_hex(incoming_parent_id).unwrap()
    );
    exporter.reset();

    // 2. Raw `opentelemetry::Context` attached directly to request data.
    let resp2 = server
        .execute(Request::new(r#"{ user(id: "1") { id } }"#).data(parent.into_inner()))
        .await;
    assert!(resp2.is_ok());

    let spans2 = exporter.get_finished_spans().unwrap();
    let root2 = find_span(&spans2, "query");
    assert_eq!(
        root2.span_context.trace_id(),
        TraceId::from_hex(incoming_trace_id).unwrap()
    );
    assert_eq!(
        root2.parent_span_id,
        SpanId::from_hex(incoming_parent_id).unwrap()
    );
}

#[derive(Debug, PartialEq, Eq)]
struct AmbientTag(&'static str);

#[derive(Debug, PartialEq, Eq)]
struct PropagatorTag(&'static str);

#[derive(Debug)]
struct TaggingW3cPropagator(W3cTraceContextPropagator);

impl TextMapPropagator for TaggingW3cPropagator {
    fn inject_context(&self, cx: &Context, injector: &mut dyn Injector) {
        self.0.inject_context(cx, injector);
    }

    fn extract_with_context(&self, cx: &Context, extractor: &dyn Extractor) -> Context {
        let next = self.0.extract_with_context(cx, extractor);
        let extracted = {
            let next_span = next.span();
            let next_sc = next_span.span_context();
            next_sc.is_valid() && next_sc != cx.span().span_context()
        };
        if extracted {
            next.with_value(PropagatorTag("from-propagator"))
        } else {
            cx.clone()
        }
    }

    fn fields(&self) -> FieldIter<'_> {
        self.0.fields()
    }
}

#[test]
fn extract_preserves_ambient_context_values_with_valid_traceparent() {
    let incoming_trace_id = "0af7651916cd43dd8448eb211c80319c";
    let incoming_parent_id = "b7ad6b7169203331";
    let traceparent = format!("00-{incoming_trace_id}-{incoming_parent_id}-01");
    let expected_trace = TraceId::from_hex(incoming_trace_id).unwrap();
    let expected_span = SpanId::from_hex(incoming_parent_id).unwrap();

    let mut carrier = HashMap::new();
    carrier.insert("traceparent".to_owned(), traceparent.clone());

    let assert_remote_and_ambient = |parent: ParentTraceContext| {
        let cx = parent.context();
        assert_eq!(cx.get::<AmbientTag>(), Some(&AmbientTag("from-middleware")));
        let span = cx.span();
        let sc = span.span_context();
        assert!(sc.is_valid());
        assert!(sc.is_remote());
        assert_eq!(sc.trace_id(), expected_trace);
        assert_eq!(sc.span_id(), expected_span);
    };

    {
        let _guard = Context::new()
            .with_value(AmbientTag("from-middleware"))
            .attach();

        // W3C fallback via `extract`.
        let extracted = ParentTraceContext::extract(&carrier).expect("valid traceparent");
        assert_remote_and_ambient(extracted);

        // Explicit propagator via `extract_with`.
        let extracted_with =
            ParentTraceContext::extract_with(&carrier, &W3cTraceContextPropagator::new())
                .expect("valid traceparent");
        assert_remote_and_ambient(extracted_with);

        // Arbitrary custom propagator adding its own context value alongside ambient ones.
        let extracted_custom = ParentTraceContext::extract_with(
            &carrier,
            &TaggingW3cPropagator(W3cTraceContextPropagator::new()),
        )
        .expect("valid traceparent");
        assert_eq!(
            extracted_custom.context().get::<PropagatorTag>(),
            Some(&PropagatorTag("from-propagator"))
        );
        assert_remote_and_ambient(extracted_custom);

        #[cfg(feature = "http")]
        {
            let mut headers = http::HeaderMap::new();
            headers.insert("traceparent", traceparent.parse().unwrap());
            assert_remote_and_ambient(
                ParentTraceContext::from_headers(&headers).expect("valid traceparent"),
            );
            assert_remote_and_ambient(
                ParentTraceContext::from_headers_with(&headers, &W3cTraceContextPropagator::new())
                    .expect("valid traceparent"),
            );
        }
    }

    // Also when the ambient context already carries a valid local span plus custom values.
    {
        let (provider, _exporter) = test_tracer();
        let ambient_span = provider.tracer("outer").start("http.request");
        let _guard = Context::new()
            .with_span(ambient_span)
            .with_value(AmbientTag("from-middleware"))
            .attach();

        let extracted = ParentTraceContext::extract(&carrier).expect("valid traceparent");
        assert_remote_and_ambient(extracted);

        let extracted_with =
            ParentTraceContext::extract_with(&carrier, &W3cTraceContextPropagator::new())
                .expect("valid traceparent");
        assert_remote_and_ambient(extracted_with);
    }
}

#[test]
fn extract_returns_none_with_valid_ambient_span_and_no_headers() {
    let (provider, _exporter) = test_tracer();
    let ambient_span = provider.tracer("outer").start("http.request");
    let _guard = Context::new()
        .with_span(ambient_span)
        .with_value(AmbientTag("outer"))
        .attach();

    let empty = HashMap::<String, String>::new();
    assert!(ParentTraceContext::extract(&empty).is_none());
    assert!(ParentTraceContext::extract_with(&empty, &W3cTraceContextPropagator::new()).is_none());

    #[cfg(feature = "http")]
    {
        let empty_headers = http::HeaderMap::new();
        assert!(ParentTraceContext::from_headers(&empty_headers).is_none());
        assert!(
            ParentTraceContext::from_headers_with(
                &empty_headers,
                &W3cTraceContextPropagator::new()
            )
            .is_none()
        );
    }
}

#[test]
fn extract_without_ambient_span_handles_empty_and_valid_headers() {
    let _guard = Context::new().attach();

    let empty = HashMap::<String, String>::new();
    assert!(ParentTraceContext::extract(&empty).is_none());
    assert!(ParentTraceContext::extract_with(&empty, &W3cTraceContextPropagator::new()).is_none());

    let incoming_trace_id = "0af7651916cd43dd8448eb211c80319c";
    let incoming_parent_id = "b7ad6b7169203331";
    let mut carrier = HashMap::new();
    carrier.insert(
        "traceparent".to_owned(),
        format!("00-{incoming_trace_id}-{incoming_parent_id}-01"),
    );

    let expected_trace = TraceId::from_hex(incoming_trace_id).unwrap();
    let expected_span = SpanId::from_hex(incoming_parent_id).unwrap();

    for parent in [
        ParentTraceContext::extract(&carrier).expect("valid traceparent"),
        ParentTraceContext::extract_with(&carrier, &W3cTraceContextPropagator::new())
            .expect("valid traceparent"),
    ] {
        let span = parent.context().span();
        let sc = span.span_context();
        assert!(sc.is_valid());
        assert!(sc.is_remote());
        assert!(sc.is_sampled());
        assert_eq!(sc.trace_id(), expected_trace);
        assert_eq!(sc.span_id(), expected_span);
    }
}

#[tokio::test]
async fn field_spans_filter_resolvers_and_max_depth_and_record_document() {
    // 1. Resolvers + Sanitized document recording
    let (provider, exporter) = test_tracer();
    let inst = OpenTelemetryInstrumentation::new(provider.tracer("test"))
        .field_spans(FieldSpans::Resolvers)
        .document_recording(DocumentRecording::Sanitized);
    let server = build_server(inst);

    let resp = server
        .execute(Request::new(
            r#"query Q { user(id: "secret-user-99") { id name } items { id computed } }"#,
        ))
        .await;
    assert!(resp.is_ok());

    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    let doc = attr_str(root, semconv::GRAPHQL_DOCUMENT).expect("sanitized document recorded");
    assert!(
        doc.contains("user(id: ?)"),
        "expected sanitized literal in `{doc}`"
    );
    assert!(!doc.contains("secret-user-99"));

    // Custom-resolved fields: Query.user, Query.items, Item.computed (x2).
    // Default property lookups (User.id, User.name, Item.id) are NOT spanned.
    let field_names: Vec<&str> = spans
        .iter()
        .filter(|s| s.name.contains('.'))
        .filter(|s| !s.name.starts_with("graphql."))
        .map(|s| s.name.as_ref())
        .collect();
    assert_eq!(
        field_names.iter().filter(|&&n| n == "Query.user").count(),
        1
    );
    assert_eq!(
        field_names.iter().filter(|&&n| n == "Query.items").count(),
        1
    );
    assert_eq!(
        field_names
            .iter()
            .filter(|&&n| n == "Item.computed")
            .count(),
        2
    );
    assert!(!field_names.contains(&"User.id"));
    assert!(!field_names.contains(&"User.name"));
    assert!(!field_names.contains(&"Item.id"));

    // 2. MaxDepth(1) + Raw document recording
    let (provider2, exporter2) = test_tracer();
    let inst2 = OpenTelemetryInstrumentation::new(provider2.tracer("test"))
        .field_spans(FieldSpans::MaxDepth(1))
        .document_recording(DocumentRecording::Raw);
    let server2 = build_server(inst2);
    let raw_query = r#"{ user(id: "7") { id profile { bio } } }"#;
    let resp2 = server2.execute(Request::new(raw_query)).await;
    assert!(resp2.is_ok());

    let spans2 = exporter2.get_finished_spans().unwrap();
    let root2 = find_span(&spans2, "query");
    assert_eq!(attr_str(root2, semconv::GRAPHQL_DOCUMENT), Some(raw_query));
    let field_names2: Vec<&str> = spans2
        .iter()
        .filter(|s| s.name.contains('.') && !s.name.starts_with("graphql."))
        .map(|s| s.name.as_ref())
        .collect();
    assert_eq!(field_names2, vec!["Query.user"]);
}

#[tokio::test]
async fn resolvers_fast_path_preserves_nested_custom_resolvers_and_ftv1() {
    use artemis_server::{FEDERATED_TRACING_EXTENSION_KEY, FederatedTracingRequest};

    const NESTED_SDL: &str = r"
        type Query {
            groups: [Group!]!
        }
        type Group {
            id: ID!
            nested: Nested!
        }
        type Nested {
            label: String!
            computed: String!
        }
    ";

    let (provider, exporter) = test_tracer();
    let server = Server::builder()
        .sdl(NESTED_SDL)
        .query("groups", |_| {
            Ok(Value::List(vec![
                Value::object([
                    ("id", Value::from("g1")),
                    ("nested", Value::object([("label", Value::from("a"))])),
                ]),
                Value::object([
                    ("id", Value::from("g2")),
                    ("nested", Value::object([("label", Value::from("b"))])),
                ]),
            ]))
        })
        .resolver("Nested", "computed", |ctx| {
            let label = ctx
                .parent_value()
                .as_object()
                .and_then(|o| o.get("label"))
                .and_then(Value::as_str)
                .unwrap_or("");
            Ok(format!("computed:{label}"))
        })
        .federated_tracing(FederatedTracingOptions::new())
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test"))
                .field_spans(FieldSpans::Resolvers),
        )
        .build()
        .unwrap();

    let resp = server
        .execute(
            Request::new("{ groups { id nested { label computed } } }")
                .data(FederatedTracingRequest::Ftv1),
        )
        .await;
    assert!(resp.is_ok());
    assert!(
        resp.extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .and_then(Value::as_str)
            .is_some(),
        "ftv1 extension must still be emitted when composed with OTel Resolvers"
    );

    let spans = exporter.get_finished_spans().unwrap();
    let field_names: Vec<&str> = spans
        .iter()
        .filter(|s| s.name.contains('.') && !s.name.starts_with("graphql."))
        .map(|s| s.name.as_ref())
        .collect();
    assert_eq!(
        field_names.iter().filter(|&&n| n == "Query.groups").count(),
        1
    );
    assert_eq!(
        field_names
            .iter()
            .filter(|&&n| n == "Nested.computed")
            .count(),
        2
    );
    assert!(!field_names.contains(&"Group.id"));
    assert!(!field_names.contains(&"Group.nested"));
    assert!(!field_names.contains(&"Nested.label"));
}

#[tokio::test]
async fn noop_tracer_skips_field_work_and_exposes_request_trace_context() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use opentelemetry::trace::noop::NoopTracerProvider;

    let noop_provider = NoopTracerProvider::new();
    let saw_req_ctx = Arc::new(AtomicBool::new(false));
    let saw_flag = Arc::clone(&saw_req_ctx);
    let noop_server = Server::builder()
        .sdl("type Query { ping: String! }")
        .query("ping", move |ctx| {
            if ctx
                .data_opt::<artemis_opentelemetry::RequestTraceContext>()
                .is_some()
            {
                saw_flag.store(true, Ordering::SeqCst);
            }
            Ok("pong")
        })
        .instrumentation(
            OpenTelemetryInstrumentation::new(noop_provider.tracer("noop"))
                .field_spans(FieldSpans::All),
        )
        .build()
        .unwrap();
    let noop_resp = noop_server.execute(Request::new("{ ping }")).await;
    assert!(noop_resp.is_ok());
    assert!(saw_req_ctx.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn timeout_marks_request_and_execute_spans_cancelled() {
    use std::time::Duration;

    struct TokioTimer;
    impl artemis_core::Timer for TokioTimer {
        fn sleep(&self, duration: Duration) -> artemis_core::BoxFuture<'static, ()> {
            Box::pin(tokio::time::sleep(duration))
        }
    }

    let (provider, exporter) = test_tracer();
    let server = Server::builder()
        .sdl("type Query { slow: String! }")
        .timeout(Some(Duration::from_millis(25)))
        .timer(TokioTimer)
        .query("slow", |_| async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok("never")
        })
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test"))
                .field_spans(FieldSpans::Resolvers),
        )
        .build()
        .unwrap();

    let resp = server.execute(Request::new("{ slow }")).await;
    assert!(artemis_server::is_timeout_response(&resp));
    provider.force_flush().unwrap();

    let spans = exporter.get_finished_spans().unwrap();
    let root = spans
        .iter()
        .find(|s| s.span_kind == SpanKind::Server)
        .expect("request span");
    let exec = spans
        .iter()
        .find(|s| s.name == "graphql.execute")
        .expect("execute span");
    let field = spans
        .iter()
        .find(|s| s.name == "Query.slow")
        .expect("field span");

    assert_eq!(attr_bool(root, semconv::GRAPHQL_CANCELLED), Some(true));
    assert_eq!(attr_bool(exec, semconv::GRAPHQL_CANCELLED), Some(true));
    assert_eq!(attr_bool(field, semconv::GRAPHQL_CANCELLED), Some(true));
}

#[tokio::test]
async fn zero_max_depth_disables_field_phase_like_disabled() {
    use artemis_core::{Instrumentation, InstrumentationPhases};

    let (provider, exporter) = test_tracer();

    for field_spans in [
        FieldSpans::Off,
        FieldSpans::MaxDepth(0),
        FieldSpans::ResolversMaxDepth(0),
    ] {
        let inst = OpenTelemetryInstrumentation::new(provider.tracer("test"))
            .field_spans(field_spans.clone());
        assert!(
            !inst.phases().contains(InstrumentationPhases::FIELD),
            "{field_spans:?} must omit InstrumentationPhases::FIELD"
        );
        assert!(
            inst.field_wrapper().is_none(),
            "{field_spans:?} must not return a field wrapper"
        );

        let server = build_server(inst);
        let resp = server
            .execute(Request::new(r#"{ user(id: "1") { id name } }"#))
            .await;
        assert!(resp.is_ok());
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(
            spans.len(),
            4,
            "{field_spans:?} must emit only request/parse/validate/execute spans"
        );
        exporter.reset();
    }

    for field_spans in [FieldSpans::MaxDepth(1), FieldSpans::ResolversMaxDepth(1)] {
        let inst = OpenTelemetryInstrumentation::new(provider.tracer("test"))
            .field_spans(field_spans.clone());
        assert!(
            inst.phases().contains(InstrumentationPhases::FIELD),
            "{field_spans:?} must include InstrumentationPhases::FIELD"
        );
        assert!(
            inst.field_wrapper().is_some(),
            "{field_spans:?} must return a field wrapper"
        );
    }
}

#[tokio::test]
async fn mixed_sync_and_async_list_resolvers_emit_exact_field_spans() {
    for mode in [FieldSpans::Resolvers, FieldSpans::All] {
        let (provider, exporter) = test_tracer();
        let server = Server::builder()
            .sdl(
                "type Query { items: [Item!]! }
                 type Item { id: Int! tag: String! computed: String! }",
            )
            .query("items", |_| {
                Ok(vec![
                    Value::object([("id", Value::Int(0)), ("tag", Value::from("a"))]),
                    Value::object([("id", Value::Int(1)), ("tag", Value::from("b"))]),
                    Value::object([("id", Value::Int(2)), ("tag", Value::from("c"))]),
                ])
            })
            .resolver("Item", "computed", |ctx| {
                let id: i64 = ctx.parent_field("id").unwrap();
                async move {
                    if id == 1 {
                        tokio::task::yield_now().await;
                    }
                    Ok(format!("c-{id}"))
                }
            })
            .instrumentation(
                OpenTelemetryInstrumentation::new(provider.tracer("test"))
                    .field_spans(mode.clone()),
            )
            .build()
            .unwrap();

        let resp = server
            .execute(Request::new("{ items { id tag computed } }"))
            .await;
        assert!(resp.is_ok(), "{mode:?}: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"id":0,"tag":"a","computed":"c-0"},{"id":1,"tag":"b","computed":"c-1"},{"id":2,"tag":"c","computed":"c-2"}]}}"#
        );

        let spans = exporter.get_finished_spans().unwrap();
        let mut paths: Vec<&str> = spans
            .iter()
            .filter_map(|s| attr_str(s, semconv::GRAPHQL_FIELD_PATH))
            .collect();
        paths.sort_unstable();
        if matches!(mode, FieldSpans::Resolvers) {
            assert_eq!(
                paths,
                vec![
                    "items",
                    "items.0.computed",
                    "items.1.computed",
                    "items.2.computed",
                ]
            );
        } else {
            assert_eq!(
                paths,
                vec![
                    "items",
                    "items.0.computed",
                    "items.0.id",
                    "items.0.tag",
                    "items.1.computed",
                    "items.1.id",
                    "items.1.tag",
                    "items.2.computed",
                    "items.2.id",
                    "items.2.tag",
                ]
            );
        }
    }
}

#[tokio::test]
async fn field_meta_cache_distinguishes_return_types_across_schemas() {
    let (provider, exporter) = test_tracer();

    let server_int = Server::builder()
        .sdl("type Query { item: Item! } type Item { value: Int! }")
        .query("item", |_| Ok(Value::object([("value", Value::Int(7))])))
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test")).field_spans(FieldSpans::All),
        )
        .build()
        .unwrap();
    let server_str = Server::builder()
        .sdl("type Query { item: Item! } type Item { value: String! }")
        .query("item", |_| {
            Ok(Value::object([("value", Value::from("seven"))]))
        })
        .instrumentation(
            OpenTelemetryInstrumentation::new(provider.tracer("test")).field_spans(FieldSpans::All),
        )
        .build()
        .unwrap();

    assert!(
        server_int
            .execute(Request::new("{ item { value } }"))
            .await
            .is_ok()
    );
    let spans_int = exporter.get_finished_spans().unwrap();
    let val_int = find_span(&spans_int, "Item.value");
    assert_eq!(
        attr_str(val_int, semconv::GRAPHQL_FIELD_RETURN_TYPE),
        Some("Int!")
    );
    exporter.reset();

    assert!(
        server_str
            .execute(Request::new("{ item { value } }"))
            .await
            .is_ok()
    );
    let spans_str = exporter.get_finished_spans().unwrap();
    let val_str = find_span(&spans_str, "Item.value");
    assert_eq!(
        attr_str(val_str, semconv::GRAPHQL_FIELD_RETURN_TYPE),
        Some("String!")
    );
}

#[tokio::test]
async fn sanitized_document_cache_handles_multi_operation_requests() {
    let (provider, exporter) = test_tracer();
    let server = build_server(
        OpenTelemetryInstrumentation::new(provider.tracer("test"))
            .document_recording(DocumentRecording::Sanitized)
            .include_operation_name_in_span_name(true),
    );

    let multi = r#"
        query First { user(id: "secret-1") { id } }
        query Second { user(id: "secret-2") { name } }
    "#;

    // Run twice each (miss + DocumentCache hit) for both operation names.
    for (op, expected_name) in [
        ("First", "query First"),
        ("First", "query First"),
        ("Second", "query Second"),
        ("Second", "query Second"),
    ] {
        let resp = server.execute(Request::new(multi).operation_name(op)).await;
        assert!(resp.is_ok(), "{op}: {:?}", resp.errors);
        let spans = exporter.get_finished_spans().unwrap();
        let root = find_span(&spans, expected_name);
        assert_eq!(attr_str(root, semconv::GRAPHQL_OPERATION_NAME), Some(op));
        let doc = attr_str(root, semconv::GRAPHQL_DOCUMENT).expect("sanitized doc");
        assert!(!doc.contains("secret-1") && !doc.contains("secret-2"));
        assert!(doc.contains("user(id: ?)"));
        exporter.reset();
    }
}

#[derive(Clone, Debug)]
struct ClientMeta {
    name: &'static str,
    tenant_id: &'static str,
}

#[tokio::test]
async fn custom_request_attributes_attach_from_request_data_alongside_standard_attributes() {
    let (provider, exporter) = test_tracer();
    let options = OpenTelemetryOptions::new().request_attributes(|ctx, attrs| {
        if let Some(meta) = ctx.data().get::<ClientMeta>() {
            attrs.push(KeyValue::new("client.name", meta.name));
            attrs.push(KeyValue::new("tenant.id", meta.tenant_id));
        }
    });
    let server = build_server(OpenTelemetryInstrumentation::with_options(
        provider.tracer("test"),
        options,
    ));

    let resp = server
        .execute(
            Request::new(r#"query GetUser { user(id: "42") { id name } }"#).data(ClientMeta {
                name: "web-app",
                tenant_id: "acme",
            }),
        )
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);

    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_TYPE),
        Some("query")
    );
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_NAME),
        Some("GetUser")
    );
    assert_eq!(attr_str(root, "client.name"), Some("web-app"));
    assert_eq!(attr_str(root, "tenant.id"), Some("acme"));
    exporter.reset();

    // When the hook pushes no attributes, standard attributes remain intact.
    let resp = server
        .execute(Request::new(r#"query GetUser { user(id: "42") { id } }"#))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_TYPE),
        Some("query")
    );
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_NAME),
        Some("GetUser")
    );
    assert_eq!(attr_str(root, "client.name"), None);
    assert_eq!(attr_str(root, "tenant.id"), None);
}

#[derive(Clone, Debug)]
struct TenantHeadSampler {
    allowed_tenant: &'static str,
    observed_tenants: Arc<Mutex<Vec<Option<String>>>>,
}

impl ShouldSample for TenantHeadSampler {
    fn should_sample(
        &self,
        parent_context: Option<&Context>,
        _trace_id: TraceId,
        _name: &str,
        span_kind: &SpanKind,
        attributes: &[KeyValue],
        _links: &[Link],
    ) -> SamplingResult {
        let trace_state = parent_context
            .filter(|cx| cx.has_active_span())
            .map_or_else(TraceState::default, |cx| {
                cx.span().span_context().trace_state().clone()
            });

        // Child spans inherit the parent's sampling decision.
        if let Some(parent) = parent_context
            && parent.has_active_span()
        {
            let decision = if parent.span().span_context().is_sampled() {
                SamplingDecision::RecordAndSample
            } else {
                SamplingDecision::Drop
            };
            return SamplingResult {
                decision,
                attributes: Vec::new(),
                trace_state,
            };
        }

        assert_eq!(span_kind, &SpanKind::Server);
        let tenant = attributes.iter().find_map(|kv| {
            if kv.key.as_str() == "tenant.id" {
                match &kv.value {
                    opentelemetry::Value::String(s) => Some(s.as_str().to_owned()),
                    _ => None,
                }
            } else {
                None
            }
        });
        let sampled = tenant.as_deref() == Some(self.allowed_tenant);
        self.observed_tenants.lock().unwrap().push(tenant);

        SamplingResult {
            decision: if sampled {
                SamplingDecision::RecordAndSample
            } else {
                SamplingDecision::Drop
            },
            attributes: Vec::new(),
            trace_state,
        }
    }
}

#[tokio::test]
async fn custom_request_attributes_are_visible_to_head_based_sampler() {
    let exporter = InMemorySpanExporter::default();
    let observed_tenants = Arc::new(Mutex::new(Vec::new()));
    let sampler = TenantHeadSampler {
        allowed_tenant: "vip-tenant",
        observed_tenants: Arc::clone(&observed_tenants),
    };
    let provider = SdkTracerProvider::builder()
        .with_sampler(sampler)
        .with_simple_exporter(exporter.clone())
        .build();

    let response_hook_calls = Arc::new(AtomicUsize::new(0));
    let response_hook_calls_cb = Arc::clone(&response_hook_calls);
    let options = OpenTelemetryOptions::new()
        .request_attributes(|ctx, attrs| {
            if let Some(meta) = ctx.data().get::<ClientMeta>() {
                attrs.push(KeyValue::new("tenant.id", meta.tenant_id));
            }
        })
        .response_attributes(move |_ctx, _resp, attrs| {
            response_hook_calls_cb.fetch_add(1, Ordering::Relaxed);
            attrs.push(KeyValue::new("response.tagged", true));
        });
    let server = build_server(OpenTelemetryInstrumentation::with_options(
        provider.tracer("test"),
        options,
    ));

    // 1. Allowed tenant: sampler observes `tenant.id = "vip-tenant"` and samples the trace.
    let resp = server
        .execute(
            Request::new(r#"query GetUser { user(id: "42") { id } }"#).data(ClientMeta {
                name: "web",
                tenant_id: "vip-tenant",
            }),
        )
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 4);
    let root = find_span(&spans, "query");
    assert_eq!(attr_str(root, "tenant.id"), Some("vip-tenant"));
    assert_eq!(attr_bool(root, "response.tagged"), Some(true));
    assert_eq!(response_hook_calls.load(Ordering::Relaxed), 1);
    exporter.reset();

    // 2. Non-allowed tenant: sampler observes `tenant.id = "free-tier"` and drops the trace;
    //    `response_attributes` is skipped because the span is not recording.
    let resp = server
        .execute(
            Request::new(r#"query GetUser { user(id: "42") { id } }"#).data(ClientMeta {
                name: "web",
                tenant_id: "free-tier",
            }),
        )
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let spans = exporter.get_finished_spans().unwrap();
    assert!(
        spans.is_empty(),
        "dropped tenant should not export spans: {spans:?}"
    );
    assert_eq!(
        response_hook_calls.load(Ordering::Relaxed),
        1,
        "response_attributes must not run on non-recording spans"
    );

    let seen = observed_tenants.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![Some("vip-tenant".to_owned()), Some("free-tier".to_owned())]
    );
}

#[tokio::test]
async fn response_attributes_apply_on_success_errors_and_subscription_end() {
    let (provider, exporter) = test_tracer();
    let options = OpenTelemetryOptions::new().response_attributes(|ctx, resp, attrs| {
        if let Some(meta) = ctx.data().get::<ClientMeta>() {
            attrs.push(KeyValue::new("tenant.id", meta.tenant_id));
        }
        attrs.push(KeyValue::new("graphql.has_response", resp.is_some()));
        let error_count = resp.map_or(0_i64, |r| {
            i64::try_from(r.errors.len()).expect("error count fits i64")
        });
        attrs.push(KeyValue::new("graphql.error.count", error_count));
    });
    let server = build_server(OpenTelemetryInstrumentation::with_options(
        provider.tracer("test"),
        options,
    ));

    // 1. Successful query
    let resp = server
        .execute(
            Request::new(r#"query GetUser { user(id: "1") { id } }"#).data(ClientMeta {
                name: "cli",
                tenant_id: "acme",
            }),
        )
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    assert_eq!(attr_str(root, "tenant.id"), Some("acme"));
    assert_eq!(attr_bool(root, "graphql.has_response"), Some(true));
    assert_eq!(attr_i64(root, "graphql.error.count"), Some(0));
    exporter.reset();

    // 2. Failing query: error recording AND custom response attributes both present.
    let resp = server
        .execute(Request::new("query Fail { fail }").data(ClientMeta {
            name: "cli",
            tenant_id: "acme",
        }))
        .await;
    assert!(!resp.is_ok());
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    assert!(matches!(root.status, Status::Error { .. }));
    assert_eq!(
        attr_str(root, semconv::ERROR_TYPE),
        Some(semconv::ERROR_TYPE_REQUEST)
    );
    assert_eq!(attr_str(root, "tenant.id"), Some("acme"));
    assert_eq!(attr_bool(root, "graphql.has_response"), Some(true));
    assert_eq!(attr_i64(root, "graphql.error.count"), Some(1));
    exporter.reset();

    // 3. Subscription end: `response` is `None`.
    let mut sub = server
        .subscribe(
            Request::new("subscription WatchTicks { ticks(count: 1) }").data(ClientMeta {
                name: "ws",
                tenant_id: "acme",
            }),
        )
        .await
        .expect("subscribed");
    assert!(sub.next().await.expect("tick 1").is_ok());
    assert!(sub.next().await.is_none());
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "subscription");
    assert_eq!(attr_str(root, "tenant.id"), Some("acme"));
    assert_eq!(attr_bool(root, "graphql.has_response"), Some(false));
    assert_eq!(attr_i64(root, "graphql.error.count"), Some(0));
}

#[tokio::test]
async fn custom_field_attributes_never_run_when_field_spans_disabled() {
    let (provider, exporter) = test_tracer();

    for disabled_mode in [
        FieldSpans::Off,
        FieldSpans::MaxDepth(0),
        FieldSpans::ResolversMaxDepth(0),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&calls);
        let options = OpenTelemetryOptions::new()
            .field_spans(disabled_mode.clone())
            .field_attributes(move |_candidate, _data, attrs| {
                calls_cb.fetch_add(1, Ordering::Relaxed);
                attrs.push(KeyValue::new("custom.field", true));
            });
        let server = build_server(OpenTelemetryInstrumentation::with_options(
            provider.tracer("test"),
            options,
        ));
        let resp = server
            .execute(Request::new("{ items { id computed } }"))
            .await;
        assert!(resp.is_ok(), "{disabled_mode:?}: {:?}", resp.errors);
        assert_eq!(
            calls.load(Ordering::Relaxed),
            0,
            "field_attributes must not be called for {disabled_mode:?}"
        );
        exporter.reset();
    }
}

#[tokio::test]
async fn custom_field_attributes_apply_under_resolvers_mode() {
    let (provider, exporter) = test_tracer();

    let resolver_calls = Arc::new(AtomicUsize::new(0));
    let resolver_calls_cb = Arc::clone(&resolver_calls);
    let options = OpenTelemetryOptions::new()
        .field_spans(FieldSpans::Resolvers)
        .field_attributes(move |candidate, data, attrs| {
            resolver_calls_cb.fetch_add(1, Ordering::Relaxed);
            if let Some(meta) = data.get::<ClientMeta>() {
                attrs.push(KeyValue::new("tenant.id", meta.tenant_id));
            }
            attrs.push(KeyValue::new(
                "custom.field_coord",
                format!(
                    "{}.{}",
                    candidate.parent_type.name, candidate.field_def.name
                ),
            ));
            attrs.push(KeyValue::new(
                "custom.has_resolver",
                candidate.has_custom_resolver,
            ));
            attrs.push(KeyValue::new(
                "custom.depth",
                i64::try_from(candidate.depth).expect("depth fits i64"),
            ));
        });
    let server = build_server(OpenTelemetryInstrumentation::with_options(
        provider.tracer("test"),
        options,
    ));
    let resp = server
        .execute(Request::new("{ items { id computed } }").data(ClientMeta {
            name: "mobile",
            tenant_id: "beta",
        }))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(resolver_calls.load(Ordering::Relaxed), 3);

    let spans = exporter.get_finished_spans().unwrap();
    assert!(
        spans.iter().all(|s| s.name != "Item.id"),
        "default field should not have a span under FieldSpans::Resolvers"
    );
    let items_span = find_span(&spans, "Query.items");
    assert_eq!(attr_str(items_span, "tenant.id"), Some("beta"));
    assert_eq!(
        attr_str(items_span, "custom.field_coord"),
        Some("Query.items")
    );
    assert_eq!(attr_bool(items_span, "custom.has_resolver"), Some(true));
    assert_eq!(attr_i64(items_span, "custom.depth"), Some(1));
    assert_eq!(
        attr_str(items_span, semconv::GRAPHQL_FIELD_PATH),
        Some("items")
    );

    let computed_spans: Vec<&SpanData> =
        spans.iter().filter(|s| s.name == "Item.computed").collect();
    assert_eq!(computed_spans.len(), 2);
    for span in computed_spans {
        assert_eq!(attr_str(span, "tenant.id"), Some("beta"));
        assert_eq!(attr_str(span, "custom.field_coord"), Some("Item.computed"));
        assert_eq!(attr_bool(span, "custom.has_resolver"), Some(true));
        assert_eq!(attr_i64(span, "custom.depth"), Some(2));
    }
}

#[tokio::test]
async fn custom_field_attributes_apply_under_all_mode() {
    let (provider, exporter) = test_tracer();

    let all_calls = Arc::new(AtomicUsize::new(0));
    let all_calls_cb = Arc::clone(&all_calls);
    let server = build_server(
        OpenTelemetryInstrumentation::new(provider.tracer("test"))
            .field_spans(FieldSpans::All)
            .field_attributes(move |candidate, data, attrs| {
                all_calls_cb.fetch_add(1, Ordering::Relaxed);
                if let Some(meta) = data.get::<ClientMeta>() {
                    attrs.push(KeyValue::new("tenant.id", meta.tenant_id));
                }
                attrs.push(KeyValue::new(
                    "custom.has_resolver",
                    candidate.has_custom_resolver,
                ));
                attrs.push(KeyValue::new(
                    "custom.depth",
                    i64::try_from(candidate.depth).expect("depth fits i64"),
                ));
            }),
    );
    let resp = server
        .execute(Request::new("{ items { id computed } }").data(ClientMeta {
            name: "mobile",
            tenant_id: "gamma",
        }))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    assert_eq!(all_calls.load(Ordering::Relaxed), 5);

    let spans = exporter.get_finished_spans().unwrap();
    let id_spans: Vec<&SpanData> = spans.iter().filter(|s| s.name == "Item.id").collect();
    assert_eq!(id_spans.len(), 2);
    for span in id_spans {
        assert_eq!(attr_str(span, "tenant.id"), Some("gamma"));
        assert_eq!(attr_bool(span, "custom.has_resolver"), Some(false));
        assert_eq!(attr_i64(span, "custom.depth"), Some(2));
    }
}

#[tokio::test]
async fn default_options_unchanged_and_debug_includes_custom_hooks() {
    // Verify exported hook type aliases are accessible and match the expected signatures.
    let _req_fn: RequestAttributesFn = Arc::new(|_ctx, _attrs| {});
    let _resp_fn: ResponseAttributesFn = Arc::new(|_ctx, _resp, _attrs| {});
    let _field_fn: FieldAttributesFn = Arc::new(|_candidate, _data, _attrs| {});

    let default_opts = OpenTelemetryOptions::new();
    let default_dbg = format!("{default_opts:?}");
    assert!(
        default_dbg.contains("request_attributes: None"),
        "{default_dbg}"
    );
    assert!(
        default_dbg.contains("response_attributes: None"),
        "{default_dbg}"
    );
    assert!(
        default_dbg.contains("field_attributes: None"),
        "{default_dbg}"
    );

    let configured_opts = OpenTelemetryOptions::new()
        .request_attributes(|_ctx, _attrs| {})
        .response_attributes(|_ctx, _resp, _attrs| {})
        .field_attributes(|_candidate, _data, _attrs| {});
    let configured_dbg = format!("{configured_opts:?}");
    assert!(
        configured_dbg.contains("request_attributes: Some(..)"),
        "{configured_dbg}"
    );
    assert!(
        configured_dbg.contains("response_attributes: Some(..)"),
        "{configured_dbg}"
    );
    assert!(
        configured_dbg.contains("field_attributes: Some(..)"),
        "{configured_dbg}"
    );

    let (provider, exporter) = test_tracer();
    let server = build_server(OpenTelemetryInstrumentation::with_options(
        provider.tracer("test"),
        default_opts,
    ));
    let resp = server
        .execute(Request::new(
            r#"query GetUser { user(id: "42") { id name } }"#,
        ))
        .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 4);
    let root = find_span(&spans, "query");
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_TYPE),
        Some("query")
    );
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_NAME),
        Some("GetUser")
    );
    assert_eq!(root.attributes.len(), 2);
}

fn find_ftv1_field<'a>(
    node: &'a artemis_server::Ftv1Node,
    name: &str,
) -> &'a artemis_server::Ftv1Node {
    node.children
        .iter()
        .find(|c| matches!(&c.id, Some(artemis_server::Ftv1NodeId::ResponseName(n)) if n == name))
        .unwrap_or_else(|| panic!("missing ftv1 node `{name}` in {:?}", node.children))
}

/// Task B8: combining `OpenTelemetryInstrumentation` with
/// `FieldSpans::Resolvers` (which installs a `FieldWrapper`) and
/// `FederatedTracingInstrumentation` (`ftv1`) in either registration order
/// records each concurrent async sibling's own duration in both the decoded
/// `ftv1` protobuf `Trace` and the exported OpenTelemetry field spans.
///
/// Both time fields with the real clock, so `slow`, released once `fast`
/// finished, sleeps for everything elapsed since `t0` plus `SLOW_MARGIN`:
/// `fast`'s end is recorded before the release, so `fast <= t0.elapsed()` at
/// release and `slow >= fast + SLOW_MARGIN` however slowly CI runs.
#[tokio::test]
async fn field_spans_resolvers_with_ftv1_records_individual_async_sibling_durations() {
    use std::time::{Duration, Instant};

    use artemis_server::{
        FEDERATED_TRACING_EXTENSION_KEY, FederatedTracingInstrumentation, FederatedTracingRequest,
        decode_ftv1,
    };

    const FAST_SLEEP: Duration = Duration::from_millis(5);
    const SLOW_MARGIN: Duration = Duration::from_millis(45);

    for otel_first in [true, false] {
        let t0 = Instant::now();
        let (provider, exporter) = test_tracer();
        let fast_done = Arc::new(Notify::new());
        let fast_done_f = Arc::clone(&fast_done);
        let fast_done_s = Arc::clone(&fast_done);

        let otel = OpenTelemetryInstrumentation::new(provider.tracer("test"))
            .field_spans(FieldSpans::Resolvers);
        let ftv1 = FederatedTracingInstrumentation::new();

        let builder = Server::builder()
            .sdl("type Query { fast: String! slow: String! }")
            .query("fast", move |_| {
                let done = Arc::clone(&fast_done_f);
                async move {
                    tokio::time::sleep(FAST_SLEEP).await;
                    done.notify_one();
                    Ok("fast-val")
                }
            })
            .query("slow", move |_| {
                let done = Arc::clone(&fast_done_s);
                async move {
                    done.notified().await;
                    tokio::time::sleep(t0.elapsed() + SLOW_MARGIN).await;
                    Ok("slow-val")
                }
            });
        let server = if otel_first {
            builder.instrumentation(otel).instrumentation(ftv1)
        } else {
            builder.instrumentation(ftv1).instrumentation(otel)
        }
        .build()
        .expect("valid server");

        let resp = server
            .execute(Request::new("{ fast slow }").data(FederatedTracingRequest::Ftv1))
            .await;
        assert!(resp.is_ok(), "otel_first={otel_first}: {:?}", resp.errors);
        let ftv1_b64 = resp
            .extensions
            .get(FEDERATED_TRACING_EXTENSION_KEY)
            .and_then(Value::as_str)
            .expect("ftv1 string");
        assert_eq!(
            resp.to_json_string(),
            format!(
                r#"{{"data":{{"fast":"fast-val","slow":"slow-val"}},"extensions":{{"ftv1":"{ftv1_b64}"}}}}"#
            )
        );

        let trace = decode_ftv1(ftv1_b64).expect("valid ftv1 protobuf");
        let root = trace.root.as_ref().expect("root node");
        let fast_node = find_ftv1_field(root, "fast");
        let slow_node = find_ftv1_field(root, "slow");
        let fast_dur_ns = fast_node.end_time.saturating_sub(fast_node.start_time);
        let slow_dur_ns = slow_node.end_time.saturating_sub(slow_node.start_time);
        let ns = |d: Duration| u64::try_from(d.as_nanos()).expect("fits in u64");
        assert!(fast_node.end_time < slow_node.end_time);
        assert!(fast_dur_ns >= ns(FAST_SLEEP), "fast={fast_dur_ns}ns");
        assert!(
            slow_dur_ns >= fast_dur_ns + ns(SLOW_MARGIN),
            "otel_first={otel_first}: ftv1 fast ({fast_dur_ns}ns) vs slow ({slow_dur_ns}ns)"
        );

        let spans = exporter.get_finished_spans().unwrap();
        let fast_span = find_span(&spans, "Query.fast");
        let slow_span = find_span(&spans, "Query.slow");
        let fast_span_dur = fast_span
            .end_time
            .duration_since(fast_span.start_time)
            .unwrap_or_default();
        let slow_span_dur = slow_span
            .end_time
            .duration_since(slow_span.start_time)
            .unwrap_or_default();
        assert!(
            slow_span_dur >= fast_span_dur + SLOW_MARGIN,
            "otel_first={otel_first}: OTel Query.fast ({fast_span_dur:?}) vs Query.slow ({slow_span_dur:?})"
        );
    }
}

#[tokio::test]
async fn cached_field_path_handles_same_field_at_different_paths_and_aliases() {
    let (provider, exporter) = test_tracer();
    let server = build_server(
        OpenTelemetryInstrumentation::new(provider.tracer("test")).field_spans(FieldSpans::All),
    );

    // Run twice so the second request exercises the cached index-free path fast path
    // AND the fallback when the same `User.id` / `Item.id` appears under aliases and lists.
    for _ in 0..2 {
        let resp = server
            .execute(Request::new(
                r#"{
                    user(id: "1") { id name }
                    other: user(id: "2") { id myName: name }
                    items { id }
                }"#,
            ))
            .await;
        assert!(resp.is_ok(), "{:?}", resp.errors);

        let spans = exporter.get_finished_spans().unwrap();
        let mut paths: Vec<&str> = spans
            .iter()
            .filter_map(|s| attr_str(s, semconv::GRAPHQL_FIELD_PATH))
            .collect();
        paths.sort_unstable();
        assert_eq!(
            paths,
            vec![
                "items",
                "items.0.id",
                "items.1.id",
                "other",
                "other.id",
                "other.myName",
                "user",
                "user.id",
                "user.name",
            ]
        );
        exporter.reset();
    }
}

#[cfg(feature = "http")]
#[test]
fn header_map_extractor_handles_standard_and_fallback_keys() {
    use artemis_opentelemetry::HeaderMapExtractor;

    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        "traceparent",
        "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
            .parse()
            .unwrap(),
    );
    headers.insert("tracestate", "rojo=00f067aa0ba902b7".parse().unwrap());
    headers.insert("x-custom-trace", "abc".parse().unwrap());

    let ext = HeaderMapExtractor(&headers);
    assert_eq!(
        ext.get("traceparent"),
        Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
    );
    assert_eq!(ext.get("tracestate"), Some("rojo=00f067aa0ba902b7"));
    // Mixed-case and non-standard keys take the HeaderMap fallback path.
    assert_eq!(
        ext.get("Traceparent"),
        Some("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
    );
    assert_eq!(ext.get("x-custom-trace"), Some("abc"));
    assert_eq!(ext.get("missing"), None);
}

#[tokio::test]
async fn unvalidated_execution_applies_resolved_operation_name_in_wrap_execute() {
    let (provider, exporter) = test_tracer();
    let server = Server::builder()
        .sdl("type Query { ok: Int! }")
        .query("ok", |_| Ok(1_i64))
        .build()
        .expect("valid server");
    let inst = Arc::new(
        OpenTelemetryInstrumentation::new(provider.tracer("test"))
            .include_operation_name_in_span_name(true),
    );

    // `validate(false)` with no document cache means `wrap_parse` sees
    // `ParseResult::Parsed` and `wrap_validate` does not run, so `wrap_execute`
    // is the first hook to initialize operation metadata via
    // `OperationResolution::Resolved`.
    let resp = artemis_core::execute(
        server.schema(),
        artemis_core::ExecutionRequest::new("query DirectExec { ok }")
            .validate(false)
            .instrumentation(Arc::clone(&inst) as Arc<dyn artemis_core::Instrumentation>),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query DirectExec");
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_TYPE),
        Some("query")
    );
    assert_eq!(
        attr_str(root, semconv::GRAPHQL_OPERATION_NAME),
        Some("DirectExec")
    );
    let exec = find_span(&spans, semconv::SPAN_EXECUTE);
    assert_eq!(
        attr_str(exec, semconv::GRAPHQL_OPERATION_NAME),
        Some("DirectExec")
    );
    exporter.reset();

    // Anonymous operation through the same path omits `graphql.operation.name`.
    let resp = artemis_core::execute(
        server.schema(),
        artemis_core::ExecutionRequest::new("{ ok }")
            .validate(false)
            .instrumentation(inst as Arc<dyn artemis_core::Instrumentation>),
    )
    .await;
    assert!(resp.is_ok(), "{:?}", resp.errors);
    let spans = exporter.get_finished_spans().unwrap();
    let root = find_span(&spans, "query");
    assert_eq!(attr_str(root, semconv::GRAPHQL_OPERATION_NAME), None);
    let exec = find_span(&spans, semconv::SPAN_EXECUTE);
    assert_eq!(attr_str(exec, semconv::GRAPHQL_OPERATION_NAME), None);
}
