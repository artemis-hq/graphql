//! Tests for wrapping instrumentation hooks, per-request state, composition
//! order, cancellation guarantees, subscriptions, and incremental delivery.
//!
//! Includes minimal public-API prototypes of the three follow-up extensions
//! this mechanism is designed for:
//! 1. Parse and validation cache (`DocumentCache`)
//! 2. Persisted operations / APQ with allow-list mode (`PersistedOperations`)
//! 3. Per-request span recorder (`SpanRecorder`, Apollo `ftv1` / OpenTelemetry style)

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use artemis_core::{
    BoxFuture, ExecuteAction, ExecuteContext, ExecutionInfo, ExecutionRequest, ExecutionResponse,
    FieldError, FieldInstrumentationContext, FieldWrapContext, FieldWrapper, GraphQLError,
    Instrumentation, InstrumentationPhases, MaxDepthInstrumentation, NextExecute, NextField,
    NextParse, NextSubscribe, NextValidate, OrderedMap, ParseContext, ParseResult, PathSegment,
    RequestAction, RequestContext, RequestEndContext, ResolveFuture, Schema, SchemaBuilder, Stream,
    SubscribeContext, ValidateContext, ValidateResult, ValidationCacheability, Value, execute,
    execute_document, execute_incremental, subscribe, subscription,
};
use artemis_parser as ast;
use tokio::sync::Notify;

fn simple_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r#"
            type Query {
                hello(name: String = "world"): String!
                secret: String!
                nested: Node!
                items: [Item!]!
                asyncGreeting: String!
            }
            type Mutation {
                bump(n: Int!): Int!
            }
            type Node {
                value: String!
                child: Node
            }
            type Item {
                id: Int!
                label: String!
            }
            type Subscription {
                ticks(count: Int = 2): Int!
            }
            "#,
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "hello", |ctx| {
            let name = ctx
                .arg_value("name")
                .and_then(Value::as_str)
                .unwrap_or("world");
            Ok(Value::String(format!("Hello, {name}!")))
        })
        .sync_resolver("Query", "secret", |_| Ok(Value::from("top-secret")))
        .sync_resolver("Query", "nested", |_| {
            Ok(Value::object([
                ("value", Value::from("root")),
                ("child", Value::object([("value", Value::from("leaf"))])),
            ]))
        })
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("id", Value::Int(1)), ("label", Value::from("one"))]),
                Value::object([("id", Value::Int(2)), ("label", Value::from("two"))]),
            ]))
        })
        .async_resolver("Query", "asyncGreeting", |_| async {
            Ok(Value::from("async-hi"))
        })
        .sync_resolver("Mutation", "bump", |ctx| {
            let n = ctx.arg_value("n").and_then(Value::as_i64).unwrap_or(0);
            Ok(Value::Int(n + 1))
        })
        .sync_subscription("Subscription", "ticks", |ctx| {
            let count = ctx.arg_value("count").and_then(Value::as_i64).unwrap_or(2);
            Ok(subscription::event_stream(subscription::iter(
                (1..=count).map(|n| Ok(Value::Int(n))),
            )))
        })
        .build()
        .expect("valid schema")
}

// ===========================================================================
// 1. Follow-up prototype: Parse & Validation Cache
// ===========================================================================

#[derive(Default)]
struct DocumentCache {
    entries: RwLock<HashMap<String, Arc<ast::Document>>>,
    hits: AtomicUsize,
    misses: AtomicUsize,
    /// When `false`, caches only the parsed AST and still runs validation.
    skip_validation_on_hit: bool,
}

impl DocumentCache {
    fn new(skip_validation_on_hit: bool) -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
            hits: AtomicUsize::new(0),
            misses: AtomicUsize::new(0),
            skip_validation_on_hit,
        }
    }
}

impl Instrumentation for DocumentCache {
    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        if let Some(doc) = self.entries.read().unwrap().get(ctx.source) {
            self.hits.fetch_add(1, Ordering::SeqCst);
            return if self.skip_validation_on_hit {
                ParseResult::validated(Arc::clone(doc))
            } else {
                ParseResult::parsed(Arc::clone(doc))
            };
        }
        self.misses.fetch_add(1, Ordering::SeqCst);
        let parsed = next.run(ctx);
        if !self.skip_validation_on_hit
            && let Ok(doc) = &parsed.result
        {
            self.entries
                .write()
                .unwrap()
                .insert(ctx.source.to_owned(), Arc::clone(doc));
        }
        parsed
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        let result = next.run(ctx);
        if self.skip_validation_on_hit
            && result.is_ok()
            && let (Some(source), Some(doc)) = (ctx.source, ctx.document_arc())
        {
            self.entries
                .write()
                .unwrap()
                .insert(source.to_owned(), Arc::clone(doc));
        }
        result
    }
}

#[derive(Default)]
struct PhaseCounter {
    parse: AtomicUsize,
    validate: AtomicUsize,
    execute: AtomicUsize,
}

impl Instrumentation for PhaseCounter {
    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::DocumentOnly
    }

    fn on_parse_start(&self, _source: &str) {
        self.parse.fetch_add(1, Ordering::SeqCst);
    }

    fn on_validate_start(&self, _schema: &Schema, _document: &ast::Document) {
        self.validate.fetch_add(1, Ordering::SeqCst);
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.execute.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn parse_and_validation_cache_skips_both_phases_on_hit_and_skips_invalid_docs() {
    let schema = simple_schema();
    let cache = Arc::new(DocumentCache::new(true));
    let inner_counter = Arc::new(PhaseCounter::default());
    let depth_limit = Arc::new(MaxDepthInstrumentation::new(2));

    let make_req = |q: &str| {
        ExecutionRequest::new(q)
            .instrumentation(cache.clone())
            .instrumentation(inner_counter.clone())
            .instrumentation(depth_limit.clone())
    };

    // 1. Valid query: miss -> parses, validates (including MaxDepth), caches.
    let r1 = execute(&schema, make_req("{ hello }")).await;
    assert_eq!(r1.to_json_string(), r#"{"data":{"hello":"Hello, world!"}}"#);
    assert_eq!(cache.misses.load(Ordering::SeqCst), 1);
    assert_eq!(cache.hits.load(Ordering::SeqCst), 0);
    assert_eq!(inner_counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(inner_counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(inner_counter.execute.load(Ordering::SeqCst), 1);

    // 2. Same query: hit -> skips BOTH parse and validate!
    let r2 = execute(&schema, make_req("{ hello }")).await;
    assert_eq!(r2.to_json_string(), r#"{"data":{"hello":"Hello, world!"}}"#);
    assert_eq!(cache.hits.load(Ordering::SeqCst), 1);
    assert_eq!(inner_counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(inner_counter.validate.load(Ordering::SeqCst), 1);
    assert_eq!(inner_counter.execute.load(Ordering::SeqCst), 2);

    // 3. Invalid query (exceeds MaxDepth): must NOT be cached.
    let deep = "{ nested { child { value } } }";
    let r3 = execute(&schema, make_req(deep)).await;
    assert!(r3.data.is_none());
    assert!(
        r3.errors[0]
            .message
            .contains("exceeds maximum allowed depth")
    );
    let r4 = execute(&schema, make_req(deep)).await;
    assert!(r4.data.is_none());
    assert_eq!(
        cache.hits.load(Ordering::SeqCst),
        1,
        "rejected doc must not be cached"
    );
    assert_eq!(cache.misses.load(Ordering::SeqCst), 3);

    // 4. Schema validation error: must NOT be cached.
    let bad = "{ doesNotExist }";
    let r5 = execute(&schema, make_req(bad)).await;
    assert!(r5.data.is_none());
    assert!(!cache.entries.read().unwrap().contains_key(bad));
}

#[tokio::test]
async fn parse_only_cache_still_runs_validation_on_hit() {
    let schema = simple_schema();
    let cache = Arc::new(DocumentCache::new(false));
    let inner = Arc::new(PhaseCounter::default());

    let make_req = || {
        ExecutionRequest::new("{ hello }")
            .instrumentation(cache.clone())
            .instrumentation(inner.clone())
    };

    let r1 = execute(&schema, make_req()).await;
    assert!(r1.is_ok());
    let r2 = execute(&schema, make_req()).await;
    assert!(r2.is_ok());

    assert_eq!(cache.hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        inner.parse.load(Ordering::SeqCst),
        1,
        "parse skipped on hit"
    );
    assert_eq!(
        inner.validate.load(Ordering::SeqCst),
        2,
        "validate still runs"
    );
}

// ===========================================================================
// 2. Follow-up prototype: Persisted Operations & APQ (with allow-list mode)
// ===========================================================================

fn toy_hash(s: &str) -> String {
    // Simple deterministic FNV-1a hex digest (no extra crate dependency).
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("{h:016x}")
}

struct PendingApq {
    hash: String,
    query: String,
}

struct PersistedOperations {
    store: RwLock<HashMap<String, String>>,
    allow_list_only: bool,
}

impl PersistedOperations {
    fn apq() -> Self {
        Self {
            store: RwLock::new(HashMap::new()),
            allow_list_only: false,
        }
    }

    fn allow_list(entries: impl IntoIterator<Item = (String, String)>) -> Self {
        Self {
            store: RwLock::new(entries.into_iter().collect()),
            allow_list_only: true,
        }
    }
}

impl Instrumentation for PersistedOperations {
    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        let pq_hash = ctx
            .extensions()
            .get("persistedQuery")
            .and_then(Value::as_object)
            .and_then(|m| m.get("sha256Hash"))
            .and_then(Value::as_str)
            .map(str::to_owned);

        match (pq_hash, ctx.query().is_empty()) {
            (Some(hash), true) => {
                if let Some(doc) = self.store.read().unwrap().get(&hash) {
                    ctx.set_query(doc.clone());
                    RequestAction::Continue
                } else {
                    RequestAction::Respond(ExecutionResponse::from_errors(vec![
                        GraphQLError::new("PersistedQueryNotFound")
                            .with_extension("code", Value::from("PERSISTED_QUERY_NOT_FOUND")),
                    ]))
                }
            }
            (Some(hash), false) => {
                if self.allow_list_only {
                    return RequestAction::Respond(ExecutionResponse::from_errors(vec![
                        GraphQLError::new("PersistedQueryOnly")
                            .with_extension("code", Value::from("PERSISTED_QUERY_ONLY")),
                    ]));
                }
                if toy_hash(ctx.query()) != hash {
                    return RequestAction::Respond(ExecutionResponse::from_errors(vec![
                        GraphQLError::new("provided sha does not match query"),
                    ]));
                }
                ctx.set_state(PendingApq {
                    hash,
                    query: ctx.query().to_owned(),
                });
                RequestAction::Continue
            }
            (None, _) if self.allow_list_only => {
                RequestAction::Respond(ExecutionResponse::from_errors(vec![
                    GraphQLError::new("PersistedQueryOnly")
                        .with_extension("code", Value::from("PERSISTED_QUERY_ONLY")),
                ]))
            }
            (None, _) => RequestAction::Continue,
        }
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        let res = next.run(ctx);
        if res.is_ok()
            && let Some(pending) = ctx.state::<PendingApq>()
        {
            self.store
                .write()
                .unwrap()
                .insert(pending.hash.clone(), pending.query.clone());
        }
        res
    }
}

fn apq_extension(hash: &str) -> Value {
    Value::object([("sha256Hash", Value::from(hash))])
}

#[tokio::test]
async fn apq_lookup_registration_and_composition_with_document_cache() {
    let schema = simple_schema();
    let apq = Arc::new(PersistedOperations::apq());
    let cache = Arc::new(DocumentCache::new(true));
    let inner = Arc::new(PhaseCounter::default());

    let query = "{ hello(name: \"APQ\") }";
    let hash = toy_hash(query);

    // 1. Hash-only miss -> PersistedQueryNotFound before parse/validate/execute!
    let miss = execute(
        &schema,
        ExecutionRequest::new("")
            .extension("persistedQuery", apq_extension(&hash))
            .instrumentation(apq.clone())
            .instrumentation(cache.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert!(miss.data.is_none());
    assert_eq!(miss.errors[0].message, "PersistedQueryNotFound");
    assert_eq!(
        miss.errors[0].extensions.get("code"),
        Some(&Value::from("PERSISTED_QUERY_NOT_FOUND"))
    );
    assert_eq!(inner.parse.load(Ordering::SeqCst), 0);
    assert_eq!(inner.validate.load(Ordering::SeqCst), 0);
    assert_eq!(inner.execute.load(Ordering::SeqCst), 0);

    // 2. Register with query + hash -> parses, validates, registers in APQ + caches doc.
    let reg = execute(
        &schema,
        ExecutionRequest::new(query)
            .extension("persistedQuery", apq_extension(&hash))
            .instrumentation(apq.clone())
            .instrumentation(cache.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert_eq!(reg.to_json_string(), r#"{"data":{"hello":"Hello, APQ!"}}"#);
    assert_eq!(inner.parse.load(Ordering::SeqCst), 1);
    assert_eq!(inner.validate.load(Ordering::SeqCst), 1);

    // 3. Hash-only hit -> APQ substitutes query, DocumentCache serves cached validated AST!
    let hit = execute(
        &schema,
        ExecutionRequest::new("")
            .extension("persistedQuery", apq_extension(&hash))
            .instrumentation(apq.clone())
            .instrumentation(cache.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert_eq!(hit.to_json_string(), r#"{"data":{"hello":"Hello, APQ!"}}"#);
    assert_eq!(cache.hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        inner.parse.load(Ordering::SeqCst),
        1,
        "parse skipped via cache"
    );
    assert_eq!(
        inner.validate.load(Ordering::SeqCst),
        1,
        "validate skipped via cache"
    );
    assert_eq!(inner.execute.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn persisted_operations_allow_list_rejects_arbitrary_documents() {
    let schema = simple_schema();
    let allowed_query = "{ hello }";
    let allowed_hash = toy_hash(allowed_query);
    let allow = Arc::new(PersistedOperations::allow_list([(
        allowed_hash.clone(),
        allowed_query.to_owned(),
    )]));
    let inner = Arc::new(PhaseCounter::default());

    // Arbitrary document refused before parse.
    let refused = execute(
        &schema,
        ExecutionRequest::new("{ secret }")
            .instrumentation(allow.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert!(refused.data.is_none());
    assert_eq!(refused.errors[0].message, "PersistedQueryOnly");
    assert_eq!(inner.parse.load(Ordering::SeqCst), 0);

    // Allow-listed hash succeeds.
    let ok = execute(
        &schema,
        ExecutionRequest::new("")
            .extension("persistedQuery", apq_extension(&allowed_hash))
            .instrumentation(allow.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert_eq!(ok.to_json_string(), r#"{"data":{"hello":"Hello, world!"}}"#);
    assert_eq!(inner.parse.load(Ordering::SeqCst), 1);
}

// ===========================================================================
// 3. Follow-up prototype: Per-request Span Recorder (`ftv1` / OpenTelemetry)
// ===========================================================================

/// Simulates an HTTP header placed in `RequestData` by the transport.
struct TraceHeader {
    include_trace: bool,
}

struct TraceState {
    started: Instant,
    spans: Mutex<Vec<String>>,
}

impl TraceState {
    fn record(&self, label: impl Into<String>) {
        self.spans.lock().unwrap().push(label.into());
    }
}

struct SpanRecorder;

impl Instrumentation for SpanRecorder {
    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        if ctx
            .data()
            .get::<TraceHeader>()
            .is_some_and(|h| h.include_trace)
        {
            let state = TraceState {
                started: Instant::now(),
                spans: Mutex::new(vec!["request:start".to_owned()]),
            };
            ctx.set_state(state);
        }
        RequestAction::Continue
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        if let Some(state) = ctx.state::<TraceState>() {
            state.record("parse:start");
            let res = next.run(ctx);
            state.record(if res.is_ok() { "parse:ok" } else { "parse:err" });
            res
        } else {
            next.run(ctx)
        }
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        if let Some(state) = ctx.state::<TraceState>() {
            state.record("validate:start");
            let res = next.run(ctx);
            state.record(if res.is_ok() {
                "validate:ok"
            } else {
                "validate:err"
            });
            res
        } else {
            next.run(ctx)
        }
    }

    fn on_execute_start(&self, info: &ExecutionInfo<'_>) {
        if let Some(state) = info.state::<TraceState>() {
            state.record("execute:start");
        }
    }

    fn on_field_start(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        ctx.state::<TraceState>()?;
        Some(Box::new(Instant::now()))
    }

    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        field_state: Option<Box<dyn std::any::Any + Send>>,
        result: Result<&Value, &GraphQLError>,
    ) {
        let Some(state) = ctx.state::<TraceState>() else {
            return;
        };
        let _elapsed = field_state
            .and_then(|s| s.downcast::<Instant>().ok())
            .map(|t| t.elapsed());
        let status = if result.is_ok() { "ok" } else { "err" };
        state.record(format!(
            "field:{}.{}:{status}",
            ctx.parent_type.name, ctx.field_def.name
        ));
    }

    fn on_execute_end(&self, info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        if let Some(state) = info.state::<TraceState>() {
            state.record("execute:end");
        }
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        let Some(state) = ctx.state::<TraceState>() else {
            return;
        };
        state.record("request:end");
        if let Some(resp) = response {
            let spans: Vec<Value> = state
                .spans
                .lock()
                .unwrap()
                .iter()
                .cloned()
                .map(Value::String)
                .collect();
            let mut trace = OrderedMap::new();
            trace.insert("spans".to_owned(), Value::List(spans));
            trace.insert(
                "durationNs".to_owned(),
                Value::Int(i64::try_from(state.started.elapsed().as_nanos()).unwrap_or(i64::MAX)),
            );
            resp.extensions
                .insert("ftv1".to_owned(), Value::Object(trace));
        }
    }
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn per_request_span_recorder_isolates_concurrent_requests_and_respects_header() {
    let gate = Arc::new(Notify::new());
    let g = Arc::clone(&gate);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { slow: String! fast: String! }")
        .async_resolver("Query", "slow", move |_| {
            let g = Arc::clone(&g);
            async move {
                g.notified().await;
                Ok(Value::from("slow-done"))
            }
        })
        .sync_resolver("Query", "fast", |_| Ok(Value::from("fast-done")))
        .build()
        .unwrap();

    let tracer = Arc::new(SpanRecorder);

    // 1. Header disabled -> no state allocated, no `ftv1` extension attached.
    let untraced = execute(
        &schema,
        ExecutionRequest::new("{ fast }")
            .data(TraceHeader {
                include_trace: false,
            })
            .instrumentation(tracer.clone()),
    )
    .await;
    assert!(untraced.extensions.get("ftv1").is_none());

    // 2. Concurrent traced requests sharing one `Arc<SpanRecorder>` stay isolated.
    let slow_fut = execute(
        &schema,
        ExecutionRequest::new("{ slow }")
            .data(TraceHeader {
                include_trace: true,
            })
            .instrumentation(tracer.clone()),
    );
    let fast_fut = async {
        tokio::task::yield_now().await;
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ fast }")
                .data(TraceHeader {
                    include_trace: true,
                })
                .instrumentation(tracer.clone()),
        )
        .await;
        gate.notify_one();
        resp
    };
    let (slow_resp, fast_resp) = tokio::join!(slow_fut, fast_fut);

    let spans_of = |r: &ExecutionResponse| -> Vec<String> {
        r.extensions
            .get("ftv1")
            .and_then(Value::as_object)
            .and_then(|o| o.get("spans"))
            .and_then(Value::as_list)
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_owned())
            .collect()
    };

    assert_eq!(
        spans_of(&slow_resp),
        [
            "request:start",
            "parse:start",
            "parse:ok",
            "validate:start",
            "validate:ok",
            "execute:start",
            "field:Query.slow:ok",
            "execute:end",
            "request:end",
        ]
    );
    assert_eq!(
        spans_of(&fast_resp),
        [
            "request:start",
            "parse:start",
            "parse:ok",
            "validate:start",
            "validate:ok",
            "execute:start",
            "field:Query.fast:ok",
            "execute:end",
            "request:end",
        ]
    );

    // 3. Even a parse error receives `on_request_end` and attaches the trace extension!
    let err_resp = execute(
        &schema,
        ExecutionRequest::new("{ ???")
            .data(TraceHeader {
                include_trace: true,
            })
            .instrumentation(tracer),
    )
    .await;
    assert!(err_resp.data.is_none());
    assert_eq!(
        spans_of(&err_resp),
        ["request:start", "parse:start", "parse:err", "request:end"]
    );
}

// ===========================================================================
// 4. Execute Wrapping & Short-Circuiting
// ===========================================================================

struct ShortCircuitExecute {
    intercept_op: &'static str,
}

impl Instrumentation for ShortCircuitExecute {
    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        if ctx.info.operation_name == Some(self.intercept_op) {
            let mut resp = ExecutionResponse::new(
                Some(Value::object([("hello", Value::from("short-circuited"))])),
                Vec::new(),
            );
            resp.extensions
                .insert("cached".to_owned(), Value::Boolean(true));
            return ExecuteAction::Respond(resp);
        }
        ExecuteAction::future(async move {
            let mut resp = next.run(ctx).await;
            resp.extensions
                .insert("wrapped".to_owned(), Value::Boolean(true));
            resp
        })
    }
}

#[tokio::test]
async fn execute_wrapper_can_short_circuit_and_transform_responses() {
    let resolver_ran = Arc::new(AtomicUsize::new(0));
    let ran = Arc::clone(&resolver_ran);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { hello: String! }")
        .sync_resolver("Query", "hello", move |_| {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(Value::from("real"))
        })
        .build()
        .unwrap();

    let wrapper = Arc::new(ShortCircuitExecute {
        intercept_op: "Cached",
    });
    let inner = Arc::new(PhaseCounter::default());

    // Short-circuited operation: resolver and inner execute hooks do NOT run.
    let sc = execute(
        &schema,
        ExecutionRequest::new("query Cached { hello }")
            .operation_name("Cached")
            .instrumentation(wrapper.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert_eq!(
        sc.data,
        Some(Value::object([("hello", Value::from("short-circuited"))]))
    );
    assert_eq!(sc.extensions.get("cached"), Some(&Value::Boolean(true)));
    assert_eq!(resolver_ran.load(Ordering::SeqCst), 0);
    assert_eq!(inner.execute.load(Ordering::SeqCst), 0);

    // Normal operation: resolver runs and wrapper transforms response.
    let normal = execute(
        &schema,
        ExecutionRequest::new("query Live { hello }")
            .operation_name("Live")
            .instrumentation(wrapper)
            .instrumentation(inner.clone()),
    )
    .await;
    assert_eq!(
        normal.data,
        Some(Value::object([("hello", Value::from("real"))]))
    );
    assert_eq!(
        normal.extensions.get("wrapped"),
        Some(&Value::Boolean(true))
    );
    assert_eq!(resolver_ran.load(Ordering::SeqCst), 1);
    assert_eq!(inner.execute.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn execute_document_runs_request_validate_and_execute_hooks() {
    let schema = simple_schema();
    let doc = ast::parse("query Cached { hello }").into_result().unwrap();
    let wrapper = Arc::new(ShortCircuitExecute {
        intercept_op: "Cached",
    });
    let tracer = Arc::new(SpanRecorder);

    let resp = execute_document(
        &schema,
        &doc,
        &ExecutionRequest::new("")
            .operation_name("Cached")
            .data(TraceHeader {
                include_trace: true,
            })
            .instrumentation(tracer)
            .instrumentation(wrapper),
    )
    .await;
    assert_eq!(
        resp.data,
        Some(Value::object([("hello", Value::from("short-circuited"))]))
    );
    assert!(resp.extensions.get("ftv1").is_some());
    assert_eq!(resp.extensions.get("cached"), Some(&Value::Boolean(true)));
}

// ===========================================================================
// 5. Field-Resolver Wrapper & Replacement
// ===========================================================================

struct FieldGuardAndTransform;

impl FieldWrapper for FieldGuardAndTransform {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        let field_name = ctx.resolve.field_def.name.as_str();
        // Short-circuit `secret` with an auth error before resolver runs.
        if field_name == "secret" {
            return ResolveFuture::Ready(Err(
                FieldError::new("forbidden").with_extension("code", Value::from("FORBIDDEN"))
            ));
        }
        // Transform string outputs (works for sync, async, default, and introspection!).
        if field_name == "asyncGreeting" {
            return ResolveFuture::pending(async move {
                let val = next.resolve(ctx).await?;
                Ok(val.map_value(|v| match v {
                    Value::String(s) => Value::String(format!("[async:{s}]")),
                    other => other,
                }))
            });
        }
        next.resolve(ctx).map_value(|res| {
            res.map(|val| match val {
                Value::String(s) => Value::String(s.to_uppercase()),
                other => other,
            })
        })
    }
}

impl Instrumentation for FieldGuardAndTransform {
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}

#[tokio::test]
async fn field_wrapper_intercepts_sync_async_default_and_introspection_fields() {
    let secret_called = Arc::new(AtomicBool::new(false));
    let sc = Arc::clone(&secret_called);
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                hello: String!
                secret: String
                asyncGreeting: String!
                items: [Item!]!
            }
            type Item {
                label: String!
            }
            ",
        )
        .sync_resolver("Query", "hello", |_| Ok(Value::from("hi")))
        .sync_resolver("Query", "secret", move |_| {
            sc.store(true, Ordering::SeqCst);
            Ok(Value::from("leaked"))
        })
        .async_resolver("Query", "asyncGreeting", |_| async {
            Ok(Value::from("later"))
        })
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("label", Value::from("alpha"))]),
                Value::object([("label", Value::from("beta"))]),
            ]))
        })
        .build()
        .unwrap();

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ __typename hello secret asyncGreeting items { label } }")
            .instrumentation(Arc::new(FieldGuardAndTransform)),
    )
    .await;

    assert!(
        !secret_called.load(Ordering::SeqCst),
        "secret resolver must not run"
    );
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(resp.errors[0].message, "forbidden");
    assert_eq!(
        resp.data,
        Some(Value::object([
            ("__typename", Value::from("QUERY")),
            ("hello", Value::from("HI")),
            ("secret", Value::Null),
            ("asyncGreeting", Value::from("[async:later]")),
            (
                "items",
                Value::List(vec![
                    Value::object([("label", Value::from("ALPHA"))]),
                    Value::object([("label", Value::from("BETA"))]),
                ]),
            ),
        ]))
    );
}

// ===========================================================================
// 6. Composition Order with Multiple Extensions
// ===========================================================================

struct RecordingExtension {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
    wrap_fields: bool,
    short_circuit_phase: Option<&'static str>,
}

impl RecordingExtension {
    fn new(name: &'static str, log: Arc<Mutex<Vec<String>>>, wrap_fields: bool) -> Self {
        Self {
            name,
            log,
            wrap_fields,
            short_circuit_phase: None,
        }
    }

    fn short_circuit(mut self, phase: &'static str) -> Self {
        self.short_circuit_phase = Some(phase);
        self
    }

    fn push(&self, event: &str) {
        self.log
            .lock()
            .unwrap()
            .push(format!("{}:{event}", self.name));
    }
}

impl FieldWrapper for RecordingExtension {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.push("field_wrap:before");
        if self.short_circuit_phase == Some("field") {
            self.push("field_wrap:short_circuit");
            return ResolveFuture::ready(Ok(Value::from("short")));
        }
        let log = Arc::clone(&self.log);
        let name = self.name;
        next.resolve(ctx).map(move |res| {
            log.lock().unwrap().push(format!("{name}:field_wrap:after"));
            res
        })
    }
}

impl Instrumentation for RecordingExtension {
    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        self.push("req:start");
        if self.short_circuit_phase == Some("request") {
            self.push("req:short_circuit");
            return RequestAction::Respond(ExecutionResponse::from_errors(vec![
                GraphQLError::new("stopped"),
            ]));
        }
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        self.push("req:end");
    }

    fn on_request_cancelled(&self, _ctx: &RequestEndContext<'_>) {
        self.push("req:cancelled");
    }

    fn on_parse_start(&self, _source: &str) {
        self.push("parse:start");
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        self.push("parse:wrap:before");
        let res = next.run(ctx);
        self.push("parse:wrap:after");
        res
    }

    fn on_parse_end(&self, _errors: &[GraphQLError]) {
        self.push("parse:end");
    }

    fn on_validate_start(&self, _schema: &Schema, _document: &ast::Document) {
        self.push("val:start");
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        self.push("val:wrap:before");
        let res = next.run(ctx);
        self.push("val:wrap:after");
        res
    }

    fn on_validate_end(
        &self,
        _schema: &Schema,
        _document: &ast::Document,
        _errors: &mut Vec<GraphQLError>,
    ) {
        self.push("val:end");
    }

    fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
        self.push("exec:start");
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        self.push("exec:wrap:before");
        if self.short_circuit_phase == Some("execute") {
            self.push("exec:short_circuit");
            return ExecuteAction::Respond(ExecutionResponse::new(
                Some(Value::object([("a", Value::Int(99))])),
                Vec::new(),
            ));
        }
        ExecuteAction::future(async move {
            let resp = next.run(ctx).await;
            self.push("exec:wrap:after");
            resp
        })
    }

    fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.push("exec:end");
    }

    fn on_execute_cancelled(&self, _info: &ExecutionInfo<'_>) {
        self.push("exec:cancelled");
    }

    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        self.wrap_fields.then_some(self)
    }

    fn on_field_start(
        &self,
        _ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        self.push("field:start");
        None
    }

    fn on_field_end(
        &self,
        _ctx: &FieldInstrumentationContext<'_>,
        _state: Option<Box<dyn std::any::Any + Send>>,
        _result: Result<&Value, &GraphQLError>,
    ) {
        self.push("field:end");
    }
}

#[tokio::test]
async fn multiple_extensions_compose_in_strict_onion_order() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String! }")
        .sync_resolver("Query", "a", {
            let log = Arc::clone(&log);
            move |_| {
                log.lock().unwrap().push("resolver".to_owned());
                Ok(Value::from("ok"))
            }
        })
        .build()
        .unwrap();

    let a = Arc::new(RecordingExtension::new("A", Arc::clone(&log), true));
    let b = Arc::new(RecordingExtension::new("B", Arc::clone(&log), true));

    let resp = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(a)
            .instrumentation(b),
    )
    .await;
    assert!(resp.is_ok());

    let events = log.lock().unwrap().clone();
    assert_eq!(
        events,
        [
            "A:req:start",
            "B:req:start",
            "A:parse:start",
            "A:parse:wrap:before",
            "B:parse:start",
            "B:parse:wrap:before",
            "B:parse:wrap:after",
            "B:parse:end",
            "A:parse:wrap:after",
            "A:parse:end",
            "A:val:start",
            "A:val:wrap:before",
            "B:val:start",
            "B:val:wrap:before",
            "B:val:wrap:after",
            "B:val:end",
            "A:val:wrap:after",
            "A:val:end",
            "A:exec:start",
            "A:exec:wrap:before",
            "B:exec:start",
            "B:exec:wrap:before",
            "A:field:start",
            "A:field_wrap:before",
            "B:field:start",
            "B:field_wrap:before",
            "resolver",
            "B:field_wrap:after",
            "B:field:end",
            "A:field_wrap:after",
            "A:field:end",
            "B:exec:wrap:after",
            "B:exec:end",
            "A:exec:wrap:after",
            "A:exec:end",
            "B:req:end",
            "A:req:end",
        ]
    );
}

#[tokio::test]
async fn short_circuiting_middle_extension_skips_inner_and_closes_outer() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: String! }")
        .sync_resolver("Query", "a", |_| Ok(Value::from("ok")))
        .build()
        .unwrap();

    // 1. Short-circuit in `on_request_start` at B: C never runs, A gets `req:end`.
    let log = Arc::new(Mutex::new(Vec::new()));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(Arc::new(RecordingExtension::new(
                "A",
                Arc::clone(&log),
                false,
            )))
            .instrumentation(Arc::new(
                RecordingExtension::new("B", Arc::clone(&log), false).short_circuit("request"),
            ))
            .instrumentation(Arc::new(RecordingExtension::new(
                "C",
                Arc::clone(&log),
                false,
            ))),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(
        *log.lock().unwrap(),
        [
            "A:req:start",
            "B:req:start",
            "B:req:short_circuit",
            "A:req:end"
        ]
    );

    // 2. Short-circuit in `wrap_field` at B: C's field hooks and resolver never run, A sees `short`.
    let log = Arc::new(Mutex::new(Vec::new()));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(Arc::new(RecordingExtension::new(
                "A",
                Arc::clone(&log),
                true,
            )))
            .instrumentation(Arc::new(
                RecordingExtension::new("B", Arc::clone(&log), true).short_circuit("field"),
            ))
            .instrumentation(Arc::new(RecordingExtension::new(
                "C",
                Arc::clone(&log),
                true,
            ))),
    )
    .await;
    assert_eq!(
        resp.data,
        Some(Value::object([("a", Value::from("short"))]))
    );
    let events = log.lock().unwrap();
    assert!(
        !events
            .iter()
            .any(|e| e == "C:field:start" || e == "C:field:end")
    );
    assert!(events.iter().any(|e| e == "B:field:end"));
    assert!(events.iter().any(|e| e == "A:field:end"));
}

// ===========================================================================
// 7. Start / End / Cancel Pairing Guarantees
// ===========================================================================

#[test]
fn panic_in_on_request_start_cancels_already_started_outer_extensions() {
    struct PanicsOnStart;
    impl Instrumentation for PanicsOnStart {
        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            panic!("boom in on_request_start")
        }
    }

    let schema = simple_schema();
    let log = Arc::new(Mutex::new(Vec::new()));
    let a = Arc::new(RecordingExtension::new("A", Arc::clone(&log), false));
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();

    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(execute(
            &schema,
            ExecutionRequest::new("{ hello }")
                .instrumentation(a)
                .instrumentation(Arc::new(PanicsOnStart)),
        ))
    }));
    assert!(res.is_err());
    assert_eq!(*log.lock().unwrap(), ["A:req:start", "A:req:cancelled"]);
}

// ===========================================================================
// 8. Subscriptions: wrap_subscribe, per-event hooks, APQ, cancellation
// ===========================================================================

struct SubscribeInterceptor {
    reject: bool,
    replace_with: Option<Vec<i64>>,
    tag_events: bool,
}

impl Instrumentation for SubscribeInterceptor {
    fn wrap_subscribe<'a>(
        &'a self,
        ctx: SubscribeContext<'a>,
        next: NextSubscribe<'a>,
    ) -> BoxFuture<'a, Result<subscription::EventStream, ExecutionResponse>> {
        Box::pin(async move {
            if self.reject {
                return Err(ExecutionResponse::from_errors(vec![GraphQLError::new(
                    "subscription denied",
                )]));
            }
            if let Some(items) = &self.replace_with {
                let vals: Vec<Result<Value, FieldError>> =
                    items.iter().copied().map(|n| Ok(Value::Int(n))).collect();
                return Ok(subscription::event_stream(subscription::iter(vals)));
            }
            next.run(ctx).await
        })
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        if !self.tag_events {
            return ExecuteAction::Continue(ctx, next);
        }
        ExecuteAction::future(async move {
            let mut resp = next.run(ctx).await;
            resp.extensions
                .insert("eventWrapped".to_owned(), Value::Boolean(true));
            resp
        })
    }
}

#[tokio::test]
async fn subscription_supports_apq_wrap_subscribe_per_event_hooks_and_lifecycle() {
    let schema = simple_schema();
    let sub_query = "subscription { ticks(count: 2) }";
    let sub_hash = toy_hash(sub_query);
    let allow = Arc::new(PersistedOperations::allow_list([(
        sub_hash.clone(),
        sub_query.to_owned(),
    )]));

    // 1. Short-circuit rejection in `wrap_subscribe`: `on_request_end` sees error response.
    let log = Arc::new(Mutex::new(Vec::new()));
    let rejected = subscribe(
        &schema,
        ExecutionRequest::new("")
            .extension("persistedQuery", apq_extension(&sub_hash))
            .instrumentation(Arc::new(RecordingExtension::new(
                "A",
                Arc::clone(&log),
                false,
            )))
            .instrumentation(allow.clone())
            .instrumentation(Arc::new(SubscribeInterceptor {
                reject: true,
                replace_with: None,
                tag_events: false,
            })),
    )
    .await;
    let err = rejected.expect_err("must reject");
    assert_eq!(err.errors[0].message, "subscription denied");
    assert_eq!(
        log.lock().unwrap().last().map(String::as_str),
        Some("A:req:end")
    );

    // 2. Replacing the EventStream in `wrap_subscribe` + per-event `wrap_execute` + completion.
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("")
            .extension("persistedQuery", apq_extension(&sub_hash))
            .instrumentation(Arc::new(RecordingExtension::new(
                "A",
                Arc::clone(&log),
                false,
            )))
            .instrumentation(allow.clone())
            .instrumentation(Arc::new(SubscribeInterceptor {
                reject: false,
                replace_with: Some(vec![10, 20]),
                tag_events: true,
            })),
    )
    .await
    .expect("subscribed");

    let e1 = stream.next().await.expect("event 1");
    assert_eq!(e1.data, Some(Value::object([("ticks", Value::Int(10))])));
    assert_eq!(
        e1.extensions.get("eventWrapped"),
        Some(&Value::Boolean(true))
    );

    let e2 = stream.next().await.expect("event 2");
    assert_eq!(e2.data, Some(Value::object([("ticks", Value::Int(20))])));
    assert_eq!(
        e2.extensions.get("eventWrapped"),
        Some(&Value::Boolean(true))
    );

    assert!(stream.next().await.is_none());
    let events = log.lock().unwrap().clone();
    assert_eq!(events.iter().filter(|e| *e == "A:exec:start").count(), 2);
    assert_eq!(events.iter().filter(|e| *e == "A:exec:end").count(), 2);
    assert_eq!(events.iter().filter(|e| *e == "A:req:end").count(), 1);
    assert_eq!(events.iter().filter(|e| *e == "A:req:cancelled").count(), 0);

    // 3. Dropping an unpolled subscription stream runs `on_request_cancelled`.
    let log = Arc::new(Mutex::new(Vec::new()));
    let stream = subscribe(
        &schema,
        ExecutionRequest::new(sub_query).instrumentation(Arc::new(RecordingExtension::new(
            "A",
            Arc::clone(&log),
            false,
        ))),
    )
    .await
    .expect("subscribed");
    drop(stream);
    let events = log.lock().unwrap().clone();
    assert_eq!(events.iter().filter(|e| *e == "A:req:cancelled").count(), 1);
    assert_eq!(events.iter().filter(|e| *e == "A:req:end").count(), 0);
}

#[tokio::test]
async fn subscription_drop_mid_event_cancels_execute_then_request() {
    struct OneEvent(bool);
    impl Stream for OneEvent {
        type Item = Result<Value, FieldError>;
        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if self.0 {
                Poll::Pending
            } else {
                self.0 = true;
                Poll::Ready(Some(Ok(Value::Int(1))))
            }
        }
    }

    let gate = Arc::new(Notify::new());
    let g = Arc::clone(&gate);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { slow: Int }")
        .sync_subscription("Subscription", "slow", |_| {
            Ok(subscription::event_stream(OneEvent(false)))
        })
        .async_resolver("Subscription", "slow", move |_| {
            let g = Arc::clone(&g);
            async move {
                g.notified().await;
                Ok(Value::Int(1))
            }
        })
        .build()
        .unwrap();

    let log = Arc::new(Mutex::new(Vec::new()));
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { slow }").instrumentation(Arc::new(
            RecordingExtension::new("A", Arc::clone(&log), false),
        )),
    )
    .await
    .unwrap();

    // Poll once so the first event begins executing and awaits `gate`.
    {
        use std::future::Future;
        use std::task::{Context, Waker};
        let next_fut = std::pin::pin!(stream.next());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(next_fut.poll(&mut cx).is_pending());
    }

    // Now drop the stream: in-flight event cancels BEFORE request cancels.
    drop(stream);
    let events = log.lock().unwrap().clone();
    let tail = &events[events.len() - 2..];
    assert_eq!(tail, ["A:exec:cancelled", "A:req:cancelled"]);
}

// ===========================================================================
// 9. Incremental Delivery (`@defer` and `@stream`)
// ===========================================================================

#[tokio::test]
async fn incremental_delivery_runs_wrapping_hooks_per_unit_and_shares_request_state() {
    let schema = simple_schema();
    let query = "{ hello ... @defer(label: \"d\") { asyncGreeting } items @stream(initialCount: 1, label: \"s\") { label } }";
    let cache = Arc::new(DocumentCache::new(true));
    let tracer = Arc::new(SpanRecorder);

    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new(query)
            .data(TraceHeader {
                include_trace: true,
            })
            .instrumentation(tracer.clone())
            .instrumentation(cache.clone())
            .instrumentation(Arc::new(FieldGuardAndTransform)),
    )
    .await
    .expect("incremental stream");

    let mut payloads = Vec::new();
    while let Some(p) = stream.next().await {
        payloads.push(p);
    }
    assert!(
        payloads.len() >= 2,
        "expected initial + incremental payloads, got {}",
        payloads.len()
    );

    // Initial payload has field-wrapped `hello` ("HELLO, WORLD!") and first item ("ONE").
    let initial = &payloads[0];
    let data = initial.data.as_ref().unwrap().as_object().unwrap();
    assert_eq!(data.get("hello"), Some(&Value::from("HELLO, WORLD!")));
    assert_eq!(
        data.get("items"),
        Some(&Value::List(vec![Value::object([(
            "label",
            Value::from("ONE"),
        )])]))
    );

    // Subsequent payloads carry field-wrapped deferred `asyncGreeting` and streamed item `TWO`.
    let combined_json: String = payloads
        .iter()
        .skip(1)
        .map(ExecutionResponse::to_json_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        combined_json.contains("[async:async-hi]"),
        "deferred field should be field-wrapped: {combined_json}"
    );
    assert!(
        combined_json.contains("TWO"),
        "streamed item field should be field-wrapped: {combined_json}"
    );

    // DocumentCache cached the validated document on the first incremental request,
    // so a second request hits the cache and skips parse + validate!
    let mut stream2 = execute_incremental(
        &schema,
        ExecutionRequest::new(query).instrumentation(cache.clone()),
    )
    .await
    .expect("second incremental stream");
    while stream2.next().await.is_some() {}
    assert_eq!(cache.hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn incremental_delivery_tracks_request_end_and_early_drop_cancellation() {
    let gate = Arc::new(Notify::new());
    let g = Arc::clone(&gate);
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! slow: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("now")))
        .async_resolver("Query", "slow", move |_| {
            let g = Arc::clone(&g);
            async move {
                g.notified().await;
                Ok(Value::from("later"))
            }
        })
        .build()
        .unwrap();

    let query = "{ fast ... @defer { slow } }";

    // 1. Dropping unpolled incremental stream cancels request immediately.
    let log = Arc::new(Mutex::new(Vec::new()));
    let stream = execute_incremental(
        &schema,
        ExecutionRequest::new(query).instrumentation(Arc::new(RecordingExtension::new(
            "A",
            Arc::clone(&log),
            false,
        ))),
    )
    .await
    .unwrap();
    drop(stream);
    let events = log.lock().unwrap().clone();
    assert_eq!(events.iter().filter(|e| *e == "A:req:cancelled").count(), 1);
    assert_eq!(events.iter().filter(|e| *e == "A:req:end").count(), 0);

    // 2. Dropping after initial payload while deferred fragment is awaiting cancels
    //    both the deferred execution and the request (inner-to-outer).
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new(query).instrumentation(Arc::new(RecordingExtension::new(
            "A",
            Arc::clone(&log),
            false,
        ))),
    )
    .await
    .unwrap();
    let initial = stream.next().await.expect("initial payload");
    assert_eq!(
        initial.data,
        Some(Value::object([("fast", Value::from("now"))]))
    );
    // Poll next (starts deferred fragment, blocks on `gate`).
    {
        use std::future::Future;
        use std::task::{Context, Waker};
        let next_fut = std::pin::pin!(stream.next());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(next_fut.poll(&mut cx).is_pending());
    }
    drop(stream);
    let events = log.lock().unwrap().clone();
    assert_eq!(events.iter().filter(|e| *e == "A:exec:start").count(), 2);
    assert_eq!(events.iter().filter(|e| *e == "A:exec:end").count(), 1);
    assert_eq!(
        events.iter().filter(|e| *e == "A:exec:cancelled").count(),
        1
    );
    assert_eq!(events.iter().filter(|e| *e == "A:req:cancelled").count(), 1);
    assert_eq!(events.iter().filter(|e| *e == "A:req:end").count(), 0);
    let tail = &events[events.len() - 2..];
    assert_eq!(tail, ["A:exec:cancelled", "A:req:cancelled"]);

    // 3. Completing every payload finishes with `on_request_end`.
    let log = Arc::new(Mutex::new(Vec::new()));
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new(query).instrumentation(Arc::new(RecordingExtension::new(
            "A",
            Arc::clone(&log),
            false,
        ))),
    )
    .await
    .unwrap();
    let _ = stream.next().await.unwrap();
    gate.notify_one();
    let _ = stream.next().await.unwrap();
    assert!(stream.next().await.is_none());
    let events = log.lock().unwrap().clone();
    assert_eq!(events.iter().filter(|e| *e == "A:exec:start").count(), 2);
    assert_eq!(events.iter().filter(|e| *e == "A:exec:end").count(), 2);
    assert_eq!(events.iter().filter(|e| *e == "A:req:end").count(), 1);
    assert_eq!(events.iter().filter(|e| *e == "A:req:cancelled").count(), 0);
}

#[test]
fn mutations_support_all_wrapping_hooks_and_resolver_panic_cancels_hooks() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let schema = simple_schema();
    let tracer = Arc::new(SpanRecorder);
    let resp = rt.block_on(execute(
        &schema,
        ExecutionRequest::new("mutation { bump(n: 41) }")
            .data(TraceHeader {
                include_trace: true,
            })
            .instrumentation(tracer),
    ));
    assert_eq!(resp.data, Some(Value::object([("bump", Value::Int(42))])));
    assert!(resp.extensions.get("ftv1").is_some());

    // A panicking resolver cancels both execute and request hooks in inner-to-outer order.
    let panic_schema = SchemaBuilder::new()
        .add_sdl("type Query { boom: Int }")
        .sync_resolver("Query", "boom", |_| panic!("resolver panic"))
        .build()
        .unwrap();
    let log = Arc::new(Mutex::new(Vec::new()));
    let a = Arc::new(RecordingExtension::new("A", Arc::clone(&log), false));
    let b = Arc::new(RecordingExtension::new("B", Arc::clone(&log), false));
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(execute(
            &panic_schema,
            ExecutionRequest::new("{ boom }")
                .instrumentation(a)
                .instrumentation(b),
        ))
    }));
    assert!(res.is_err());
    let events = log.lock().unwrap().clone();
    let tail = &events[events.len() - 4..];
    assert_eq!(
        tail,
        [
            "B:exec:cancelled",
            "A:exec:cancelled",
            "B:req:cancelled",
            "A:req:cancelled",
        ]
    );
}

#[tokio::test]
async fn subscription_source_error_passes_error_response_to_on_request_end() {
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { a: Int } type Subscription { fail: Int }")
        .sync_subscription("Subscription", "fail", |_| {
            Ok(subscription::event_stream(subscription::iter([Err(
                FieldError::new("source broke"),
            )])))
        })
        .build()
        .unwrap();

    let tracer = Arc::new(SpanRecorder);
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { fail }")
            .data(TraceHeader {
                include_trace: true,
            })
            .instrumentation(tracer),
    )
    .await
    .unwrap();

    let err_resp = stream.next().await.expect("source error response");
    assert_eq!(err_resp.errors[0].message, "source broke");
    assert!(
        err_resp.extensions.get("ftv1").is_some(),
        "on_request_end should attach extensions on source error"
    );
    assert!(stream.next().await.is_none());
}

// ===========================================================================
// 9. Per-request `RequestAction::Skip`, `observes_fields`, `wraps_field`
// ===========================================================================

#[tokio::test]
async fn request_action_skip_bypasses_all_subsequent_hooks_for_that_instrumentation() {
    struct ConditionalSkip {
        hooks_called: AtomicUsize,
    }

    impl Instrumentation for ConditionalSkip {
        fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
            if ctx
                .data()
                .get::<TraceHeader>()
                .is_some_and(|h| h.include_trace)
            {
                RequestAction::Continue
            } else {
                RequestAction::Skip
            }
        }

        fn on_parse_start(&self, _source: &str) {
            self.hooks_called.fetch_add(1, Ordering::SeqCst);
        }

        fn on_validate_start(&self, _schema: &Schema, _document: &ast::Document) {
            self.hooks_called.fetch_add(1, Ordering::SeqCst);
        }

        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.hooks_called.fetch_add(1, Ordering::SeqCst);
        }

        fn on_field_start(
            &self,
            _ctx: &FieldInstrumentationContext<'_>,
        ) -> Option<Box<dyn std::any::Any + Send>> {
            self.hooks_called.fetch_add(1, Ordering::SeqCst);
            None
        }

        fn on_request_end(
            &self,
            _ctx: &RequestEndContext<'_>,
            _response: Option<&mut ExecutionResponse>,
        ) {
            self.hooks_called.fetch_add(1, Ordering::SeqCst);
        }
    }

    let schema = simple_schema();
    let skipper = Arc::new(ConditionalSkip {
        hooks_called: AtomicUsize::new(0),
    });

    // When skipped alone, zero subsequent hooks run.
    let r = execute(
        &schema,
        ExecutionRequest::new("{ items { id label } }")
            .shared_instrumentations(Arc::from([skipper.clone() as Arc<dyn Instrumentation>])),
    )
    .await;
    assert!(r.is_ok());
    assert_eq!(skipper.hooks_called.load(Ordering::SeqCst), 0);

    // When paired with another active instrumentation, only the active one runs.
    let counter = Arc::new(PhaseCounter::default());
    let r2 = execute(
        &schema,
        ExecutionRequest::new("{ hello }")
            .instrumentation(skipper.clone())
            .instrumentation(counter.clone()),
    )
    .await;
    assert!(r2.is_ok());
    assert_eq!(skipper.hooks_called.load(Ordering::SeqCst), 0);
    assert_eq!(counter.parse.load(Ordering::SeqCst), 1);
    assert_eq!(counter.execute.load(Ordering::SeqCst), 1);

    // When header is present, ConditionalSkip runs normally.
    let r3 = execute(
        &schema,
        ExecutionRequest::new("{ hello }")
            .data(TraceHeader {
                include_trace: true,
            })
            .instrumentation(skipper.clone()),
    )
    .await;
    assert!(r3.is_ok());
    assert!(skipper.hooks_called.load(Ordering::SeqCst) >= 5);
}

#[tokio::test]
async fn field_wrapper_filter_skips_trivial_fields() {
    struct CustomOnlyWrapper {
        wrapped: Mutex<Vec<(String, bool)>>,
    }

    impl FieldWrapper for CustomOnlyWrapper {
        fn wraps_field(
            &self,
            _parent_type: &artemis_core::ObjectType,
            _field_def: &artemis_core::FieldDef,
            has_custom_resolver: bool,
            _depth: usize,
        ) -> bool {
            has_custom_resolver
        }

        fn wrap_field<'a>(
            &'a self,
            ctx: FieldWrapContext<'a>,
            next: NextField<'a>,
        ) -> ResolveFuture<'a> {
            self.wrapped.lock().unwrap().push((
                format!(
                    "{}.{}",
                    ctx.resolve.parent_type.name, ctx.resolve.field_def.name
                ),
                ctx.has_custom_resolver,
            ));
            next.resolve(ctx)
        }
    }

    impl Instrumentation for CustomOnlyWrapper {
        fn phases(&self) -> artemis_core::InstrumentationPhases {
            artemis_core::InstrumentationPhases::FIELD
        }

        fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
            Some(self)
        }
    }

    let schema = simple_schema();
    let wrapper = Arc::new(CustomOnlyWrapper {
        wrapped: Mutex::new(Vec::new()),
    });

    // `items` has a custom resolver; `Item.id` and `Item.label` use default lookup.
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ items { id label } }").instrumentation(wrapper.clone()),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(
        *wrapper.wrapped.lock().unwrap(),
        vec![("Query.items".to_owned(), true)]
    );
}

// ===========================================================================
// 9. Optimization Edge-Case Regression Tests
// ===========================================================================

#[tokio::test]
async fn more_than_64_instrumentations_preserve_onion_order_and_states() {
    struct NoOpEmpty;
    impl Instrumentation for NoOpEmpty {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::NONE
        }
    }

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { items: [Item!]! } type Item { a: String! b: Int! }")
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![Value::object([
                ("a", Value::from("x")),
                ("b", Value::Int(7)),
            ])]))
        })
        .build()
        .unwrap();

    let log = Arc::new(Mutex::new(Vec::new()));
    let mut req = ExecutionRequest::new("{ items { a b } }");
    // Slot 0: observer across all phases (no field wrapper)
    req = req.instrumentation(Arc::new(RecordingExtension::new(
        "S0",
        Arc::clone(&log),
        false,
    )));
    // Slots 1..63: 62 empty-phase no-ops
    for _ in 1..63 {
        req = req.instrumentation(Arc::new(NoOpEmpty));
    }
    // Slot 63 (last bit of u64): observer
    req = req.instrumentation(Arc::new(RecordingExtension::new(
        "S63",
        Arc::clone(&log),
        false,
    )));
    // Slot 64 (overflows u64 mask): observer
    req = req.instrumentation(Arc::new(RecordingExtension::new(
        "S64",
        Arc::clone(&log),
        false,
    )));
    // Slot 65 (overflows u64 mask): field wrapper
    req = req.instrumentation(Arc::new(RecordingExtension::new(
        "S65",
        Arc::clone(&log),
        true,
    )));
    assert_eq!(req.instrumentations.len(), 66);

    let resp = execute(&schema, req).await;
    assert!(resp.is_ok(), "unexpected errors: {:?}", resp.errors);
    assert_eq!(
        resp.data,
        Some(Value::object([(
            "items",
            Value::List(vec![Value::object([
                ("a", Value::from("x")),
                ("b", Value::Int(7)),
            ])])
        )]))
    );

    let events = log.lock().unwrap().clone();
    assert_eq!(
        &events[0..4],
        [
            "S0:req:start",
            "S63:req:start",
            "S64:req:start",
            "S65:req:start"
        ]
    );
    assert_eq!(
        &events[events.len() - 4..],
        ["S65:req:end", "S64:req:end", "S63:req:end", "S0:req:end"]
    );
    assert!(events.contains(&"S65:field_wrap:before".to_owned()));
    assert!(events.contains(&"S65:field_wrap:after".to_owned()));
    assert!(events.contains(&"S64:field:end".to_owned()));
    assert!(events.contains(&"S0:field:end".to_owned()));
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn wrapped_fields_mixed_sync_async_concurrency_null_bubble_and_onion_order() {
    struct FieldObserver {
        name: &'static str,
        log: Arc<Mutex<Vec<String>>>,
    }
    impl Instrumentation for FieldObserver {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::FIELD
        }
        fn on_field_start(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
        ) -> Option<Box<dyn std::any::Any + Send>> {
            self.log
                .lock()
                .unwrap()
                .push(format!("{}:{}:start", self.name, ctx.response_name));
            Some(Box::new(self.name))
        }
        fn on_field_end(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
            state: Option<Box<dyn std::any::Any + Send>>,
            res: Result<&Value, &GraphQLError>,
        ) {
            let tag = *state.unwrap().downcast::<&'static str>().unwrap();
            assert_eq!(tag, self.name);
            let status = if res.is_ok() { "ok" } else { "err" };
            self.log
                .lock()
                .unwrap()
                .push(format!("{}:{}:end:{status}", self.name, ctx.response_name));
        }
    }

    struct AsyncWrap {
        name: &'static str,
        log: Arc<Mutex<Vec<String>>>,
    }
    impl Instrumentation for AsyncWrap {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::FIELD
        }
        fn on_field_start(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
        ) -> Option<Box<dyn std::any::Any + Send>> {
            self.log
                .lock()
                .unwrap()
                .push(format!("{}:{}:start", self.name, ctx.response_name));
            Some(Box::new(self.name))
        }
        fn on_field_end(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
            state: Option<Box<dyn std::any::Any + Send>>,
            _res: Result<&Value, &GraphQLError>,
        ) {
            let tag = *state.unwrap().downcast::<&'static str>().unwrap();
            assert_eq!(tag, self.name);
            self.log
                .lock()
                .unwrap()
                .push(format!("{}:{}:end", self.name, ctx.response_name));
        }
        fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
            Some(self)
        }
    }
    impl FieldWrapper for AsyncWrap {
        fn wrap_field<'a>(
            &'a self,
            ctx: FieldWrapContext<'a>,
            next: NextField<'a>,
        ) -> ResolveFuture<'a> {
            let resp = ctx.response_name;
            let log = Arc::clone(&self.log);
            let name = self.name;
            ResolveFuture::Pending(Box::pin(async move {
                log.lock().unwrap().push(format!("{name}:{resp}:before"));
                let res = next.resolve(ctx).await;
                log.lock().unwrap().push(format!("{name}:{resp}:after"));
                res
            }))
        }
    }

    struct SyncWrap {
        name: &'static str,
        log: Arc<Mutex<Vec<String>>>,
    }
    impl Instrumentation for SyncWrap {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::FIELD
        }
        fn on_field_start(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
        ) -> Option<Box<dyn std::any::Any + Send>> {
            self.log
                .lock()
                .unwrap()
                .push(format!("{}:{}:start", self.name, ctx.response_name));
            None
        }
        fn on_field_end(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
            _state: Option<Box<dyn std::any::Any + Send>>,
            _res: Result<&Value, &GraphQLError>,
        ) {
            self.log
                .lock()
                .unwrap()
                .push(format!("{}:{}:end", self.name, ctx.response_name));
        }
        fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
            Some(self)
        }
    }
    impl FieldWrapper for SyncWrap {
        fn wrap_field<'a>(
            &'a self,
            ctx: FieldWrapContext<'a>,
            next: NextField<'a>,
        ) -> ResolveFuture<'a> {
            let resp = ctx.response_name;
            self.log
                .lock()
                .unwrap()
                .push(format!("{}:{resp}:before", self.name));
            let res = next.resolve(ctx);
            let log = Arc::clone(&self.log);
            let name = self.name;
            res.map(move |r| {
                log.lock().unwrap().push(format!("{name}:{resp}:after"));
                r
            })
        }
    }

    // 1. Onion order with [ObserverA, AsyncWrapB, ObserverC, SyncWrapD, ObserverE]
    let log = Arc::new(Mutex::new(Vec::new()));
    let schema = SchemaBuilder::new()
        .add_sdl("type Query { x: String! }")
        .sync_resolver("Query", "x", |_| Ok(Value::from("ok")))
        .build()
        .unwrap();
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ x }")
            .instrumentation(Arc::new(FieldObserver {
                name: "A",
                log: Arc::clone(&log),
            }))
            .instrumentation(Arc::new(AsyncWrap {
                name: "B",
                log: Arc::clone(&log),
            }))
            .instrumentation(Arc::new(FieldObserver {
                name: "C",
                log: Arc::clone(&log),
            }))
            .instrumentation(Arc::new(SyncWrap {
                name: "D",
                log: Arc::clone(&log),
            }))
            .instrumentation(Arc::new(FieldObserver {
                name: "E",
                log: Arc::clone(&log),
            })),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(
        *log.lock().unwrap(),
        [
            "A:x:start",
            "B:x:start",
            "B:x:before",
            "C:x:start",
            "D:x:start",
            "D:x:before",
            "E:x:start",
            "E:x:end:ok",
            "D:x:after",
            "D:x:end",
            "C:x:end:ok",
            "B:x:after",
            "B:x:end",
            "A:x:end:ok",
        ]
    );

    // 2. Concurrent sibling execution + null bubbling + argument error in
    // `execute_compiled_fields_wrapped`.
    let arrived = Arc::new(AtomicUsize::new(0));
    let both_arrived = Arc::new(Notify::new());
    let a1 = Arc::clone(&arrived);
    let n1 = Arc::clone(&both_arrived);
    let a2 = Arc::clone(&arrived);
    let n2 = Arc::clone(&both_arrived);

    let conc_schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                pair: Pair
                bad: BadObj
            }
            type Pair {
                first: String!
                second: String!
                syncVal: Int!
                argField(n: Int!): Int
            }
            type BadObj {
                ok: String!
                boom: String!
            }
            ",
        )
        .sync_resolver("Query", "pair", |_| {
            Ok(Value::object([("syncVal", Value::Int(9))]))
        })
        .async_resolver("Pair", "first", move |_| {
            let a = Arc::clone(&a1);
            let n = Arc::clone(&n1);
            async move {
                if a.fetch_add(1, Ordering::SeqCst) == 1 {
                    n.notify_waiters();
                } else {
                    n.notified().await;
                }
                Ok(Value::from("one"))
            }
        })
        .async_resolver("Pair", "second", move |_| {
            let a = Arc::clone(&a2);
            let n = Arc::clone(&n2);
            async move {
                if a.fetch_add(1, Ordering::SeqCst) == 1 {
                    n.notify_waiters();
                } else {
                    n.notified().await;
                }
                Ok(Value::from("two"))
            }
        })
        .sync_resolver("Pair", "argField", |ctx| {
            Ok(ctx.arguments.get("n").cloned().unwrap_or(Value::Null))
        })
        .sync_resolver("Query", "bad", |_| {
            Ok(Value::object([("ok", Value::from("fine"))]))
        })
        .sync_resolver("BadObj", "boom", |_| Err(FieldError::new("exploded")))
        .build()
        .unwrap();

    let log2 = Arc::new(Mutex::new(Vec::new()));
    let resp = tokio::time::timeout(
        Duration::from_secs(2),
        execute(
            &conc_schema,
            ExecutionRequest::new(
                "query($n: Int!) { pair { first second syncVal argField(n: $n) } bad { ok boom } }",
            )
            .variable("n", Value::Int(12))
            .instrumentation(Arc::new(SyncWrap {
                name: "W",
                log: Arc::clone(&log2),
            })),
        ),
    )
    .await
    .expect("concurrent wrapped siblings must not deadlock");

    assert_eq!(resp.errors.len(), 1);
    assert_eq!(resp.errors[0].message, "exploded");
    assert_eq!(
        resp.data,
        Some(Value::object([
            (
                "pair",
                Value::object([
                    ("first", Value::from("one")),
                    ("second", Value::from("two")),
                    ("syncVal", Value::Int(9)),
                    ("argField", Value::Int(12)),
                ])
            ),
            ("bad", Value::Null),
        ]))
    );
}

#[tokio::test]
async fn incremental_execute_only_and_field_only_phase_isolation() {
    struct CountPhase {
        phase: InstrumentationPhases,
        exec_starts: Arc<AtomicUsize>,
        exec_ends: Arc<AtomicUsize>,
        field_starts: Arc<AtomicUsize>,
        field_ends: Arc<AtomicUsize>,
    }
    impl Instrumentation for CountPhase {
        fn phases(&self) -> InstrumentationPhases {
            self.phase
        }
        fn on_execute_start(&self, _info: &ExecutionInfo<'_>) {
            self.exec_starts.fetch_add(1, Ordering::SeqCst);
        }
        fn on_execute_end(&self, _info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
            self.exec_ends.fetch_add(1, Ordering::SeqCst);
        }
        fn on_field_start(
            &self,
            _ctx: &FieldInstrumentationContext<'_>,
        ) -> Option<Box<dyn std::any::Any + Send>> {
            self.field_starts.fetch_add(1, Ordering::SeqCst);
            None
        }
        fn on_field_end(
            &self,
            _ctx: &FieldInstrumentationContext<'_>,
            _state: Option<Box<dyn std::any::Any + Send>>,
            _result: Result<&Value, &GraphQLError>,
        ) {
            self.field_ends.fetch_add(1, Ordering::SeqCst);
        }
    }

    let schema = SchemaBuilder::new()
        .add_sdl("type Query { fast: String! slow: String! }")
        .incremental_delivery(true)
        .sync_resolver("Query", "fast", |_| Ok(Value::from("a")))
        .sync_resolver("Query", "slow", |_| Ok(Value::from("b")))
        .build()
        .unwrap();

    let exec_hook_starts = Arc::new(AtomicUsize::new(0));
    let exec_hook_ends = Arc::new(AtomicUsize::new(0));
    let exec_hook_field_starts = Arc::new(AtomicUsize::new(0));
    let exec_hook_field_ends = Arc::new(AtomicUsize::new(0));
    let field_hook_exec_starts = Arc::new(AtomicUsize::new(0));
    let field_hook_exec_ends = Arc::new(AtomicUsize::new(0));
    let field_hook_starts = Arc::new(AtomicUsize::new(0));
    let field_hook_ends = Arc::new(AtomicUsize::new(0));

    let req = ExecutionRequest::new("{ fast ... @defer { slow } }")
        .instrumentation(Arc::new(CountPhase {
            phase: InstrumentationPhases::EXECUTE,
            exec_starts: Arc::clone(&exec_hook_starts),
            exec_ends: Arc::clone(&exec_hook_ends),
            field_starts: Arc::clone(&exec_hook_field_starts),
            field_ends: Arc::clone(&exec_hook_field_ends),
        }))
        .instrumentation(Arc::new(CountPhase {
            phase: InstrumentationPhases::FIELD,
            exec_starts: Arc::clone(&field_hook_exec_starts),
            exec_ends: Arc::clone(&field_hook_exec_ends),
            field_starts: Arc::clone(&field_hook_starts),
            field_ends: Arc::clone(&field_hook_ends),
        }));

    let mut stream = execute_incremental(&schema, req).await.unwrap();
    let mut payloads = 0;
    while let Some(_resp) = stream.next().await {
        payloads += 1;
    }
    assert!(payloads >= 2);
    assert_eq!(exec_hook_starts.load(Ordering::SeqCst), 2);
    assert_eq!(exec_hook_ends.load(Ordering::SeqCst), 2);
    assert_eq!(exec_hook_field_starts.load(Ordering::SeqCst), 0);
    assert_eq!(exec_hook_field_ends.load(Ordering::SeqCst), 0);
    assert_eq!(field_hook_exec_starts.load(Ordering::SeqCst), 0);
    assert_eq!(field_hook_exec_ends.load(Ordering::SeqCst), 0);
    assert_eq!(field_hook_starts.load(Ordering::SeqCst), 2);
    assert_eq!(field_hook_ends.load(Ordering::SeqCst), 2);
}

type FieldPathRecord = (String, String, Vec<PathSegment>);
type FieldPathEvent = (&'static str, FieldPathRecord);

struct ListFieldPathObserver {
    events: Arc<Mutex<Vec<FieldPathEvent>>>,
}
impl Instrumentation for ListFieldPathObserver {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::FIELD
    }
    fn on_field_start(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        self.events.lock().unwrap().push((
            "start",
            (
                ctx.field_def.name.clone(),
                ctx.response_name.to_owned(),
                ctx.path.to_vec(),
            ),
        ));
        None
    }
    fn on_field_end(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
        _state: Option<Box<dyn std::any::Any + Send>>,
        _result: Result<&Value, &GraphQLError>,
    ) {
        self.events.lock().unwrap().push((
            "end",
            (
                ctx.field_def.name.clone(),
                ctx.response_name.to_owned(),
                ctx.path.to_vec(),
            ),
        ));
    }
}

struct PassThroughPathWrapper {
    wrapped: Arc<Mutex<Vec<FieldPathRecord>>>,
}
impl Instrumentation for PassThroughPathWrapper {
    fn field_wrapper(&self) -> Option<&dyn FieldWrapper> {
        Some(self)
    }
}
impl FieldWrapper for PassThroughPathWrapper {
    fn wrap_field<'a>(
        &'a self,
        ctx: FieldWrapContext<'a>,
        next: NextField<'a>,
    ) -> ResolveFuture<'a> {
        self.wrapped.lock().unwrap().push((
            ctx.resolve.field_def.name.clone(),
            ctx.response_name.to_owned(),
            ctx.resolve.path.to_vec(),
        ));
        next.resolve(ctx)
    }
}

fn build_wrapped_list_unknown_field_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl("type Query { items: [Item!]! } type Item { a: String b: String }")
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::object([("a", Value::from("A0")), ("b", Value::from("B0"))]),
                Value::object([("a", Value::from("A1")), ("b", Value::from("B1"))]),
            ]))
        })
        .async_resolver("Item", "a", |ctx| {
            let raw = match ctx.parent {
                Value::Object(map) => match map.get("a") {
                    Some(Value::String(s)) => s.clone(),
                    _ => String::new(),
                },
                _ => String::new(),
            };
            async move {
                tokio::task::yield_now().await;
                Ok(Value::from(format!("async-{raw}")))
            }
        })
        .build()
        .unwrap()
}

#[tokio::test]
async fn wrapped_list_pending_unknown_field_keeps_paths_and_bases_aligned() {
    let item_path = |idx: usize, name: &str| -> FieldPathRecord {
        (
            name.to_owned(),
            name.to_owned(),
            vec![
                PathSegment::Field("items".into()),
                PathSegment::Index(idx),
                PathSegment::Field(name.into()),
            ],
        )
    };
    let schema = build_wrapped_list_unknown_field_schema();

    let expected_data = Some(Value::object([(
        "items",
        Value::List(vec![
            Value::object([("a", Value::from("async-A0")), ("b", Value::from("B0"))]),
            Value::object([("a", Value::from("async-A1")), ("b", Value::from("B1"))]),
        ]),
    )]));
    let expected_item_paths = vec![
        item_path(0, "a"),
        item_path(0, "b"),
        item_path(1, "a"),
        item_path(1, "b"),
    ];

    // 1. Field callbacks + FieldWrapper: unknown field `bogus` has `field_def == None`
    //    and `bypass_default == false`.
    let events = Arc::new(Mutex::new(Vec::new()));
    let wrapped = Arc::new(Mutex::new(Vec::new()));
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ items { a bogus b } }")
            .validate(false)
            .instrumentation(Arc::new(ListFieldPathObserver {
                events: Arc::clone(&events),
            }))
            .instrumentation(Arc::new(PassThroughPathWrapper {
                wrapped: Arc::clone(&wrapped),
            })),
    )
    .await;

    assert!(
        resp.errors.is_empty(),
        "unexpected errors: {:?}",
        resp.errors
    );
    assert_eq!(resp.data, expected_data);
    let wrapped_items: Vec<_> = wrapped
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, _, path)| path.len() == 3)
        .cloned()
        .collect();
    assert_eq!(wrapped_items, expected_item_paths);
    {
        let recorded = events.lock().unwrap();
        let starts: Vec<_> = recorded
            .iter()
            .filter(|(kind, (_, _, path))| *kind == "start" && path.len() == 3)
            .map(|(_, rec)| rec.clone())
            .collect();
        assert_eq!(starts, expected_item_paths);

        let mut ends: Vec<_> = recorded
            .iter()
            .filter(|(kind, (_, _, path))| *kind == "end" && path.len() == 3)
            .map(|(_, rec)| rec.clone())
            .collect();
        ends.sort_by(|a, b| format!("{:?}", a.2).cmp(&format!("{:?}", b.2)));
        let mut expected_ends = expected_item_paths.clone();
        expected_ends.sort_by(|a, b| format!("{:?}", a.2).cmp(&format!("{:?}", b.2)));
        assert_eq!(ends, expected_ends);
    }

    // 2. FieldWrapper without field callbacks: unknown field `bogus` has `field_def == None`
    //    and `bypass_default == true`.
    let wrapped_only = Arc::new(Mutex::new(Vec::new()));
    let resp_only = execute(
        &schema,
        ExecutionRequest::new("{ items { a bogus b } }")
            .validate(false)
            .instrumentation(Arc::new(PassThroughPathWrapper {
                wrapped: Arc::clone(&wrapped_only),
            })),
    )
    .await;

    assert!(
        resp_only.errors.is_empty(),
        "unexpected errors: {:?}",
        resp_only.errors
    );
    assert_eq!(resp_only.data, expected_data);
    let wrapped_only_items: Vec<_> = wrapped_only
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, _, path)| path.len() == 3)
        .cloned()
        .collect();
    assert_eq!(wrapped_only_items, expected_item_paths);
}

#[derive(Debug, PartialEq, Eq)]
struct DirectCfg(u32);

#[derive(Debug, PartialEq, Eq)]
struct WrappedSvc(&'static str);

/// Asserts `data_opt` / `data_arc` on every context type that carries request
/// data, recording which hooks ran.
struct DataInspector {
    expected_svc: Arc<WrappedSvc>,
    seen: Mutex<Vec<&'static str>>,
}

macro_rules! inspect_data {
    ($self:ident, $ctx:expr, $hook:literal) => {{
        assert_eq!($ctx.data_opt::<DirectCfg>(), Some(&DirectCfg(7)), $hook);
        assert_eq!($ctx.data_arc::<DirectCfg>().as_deref(), Some(&DirectCfg(7)));
        assert_eq!($ctx.data_opt::<WrappedSvc>(), Some(&WrappedSvc("svc")));
        let svc = $ctx.data_arc::<WrappedSvc>().expect("wrapped arc");
        assert!(Arc::ptr_eq(&svc, &$self.expected_svc), $hook);
        $self.seen.lock().unwrap().push($hook);
    }};
}

impl Instrumentation for DataInspector {
    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        inspect_data!(self, ctx, "request_start");
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        inspect_data!(self, ctx, "request_end");
    }

    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        inspect_data!(self, ctx, "parse");
        next.run(ctx)
    }

    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        inspect_data!(self, ctx, "validate");
        next.run(ctx)
    }

    fn wrap_subscribe<'a>(
        &'a self,
        ctx: SubscribeContext<'a>,
        next: NextSubscribe<'a>,
    ) -> BoxFuture<'a, Result<subscription::EventStream, ExecutionResponse>> {
        inspect_data!(self, ctx, "subscribe");
        Box::pin(next.run(ctx))
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        inspect_data!(self, ctx, "execute");
        ExecuteAction::Continue(ctx, next)
    }

    fn on_execute_start(&self, info: &ExecutionInfo<'_>) {
        inspect_data!(self, info, "execute_start");
    }

    fn on_field_start(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        inspect_data!(self, ctx, "field_start");
        assert_eq!(ctx.local::<WrappedSvc>(), Some(&WrappedSvc("svc")));
        let local = ctx.local_arc::<WrappedSvc>().expect("local arc");
        assert!(Arc::ptr_eq(&local, &self.expected_svc));
        None
    }
}

#[tokio::test]
async fn instrumentation_contexts_expose_data_opt_and_data_arc() {
    let svc = Arc::new(WrappedSvc("svc"));
    let inst = Arc::new(DataInspector {
        expected_svc: Arc::clone(&svc),
        seen: Mutex::new(Vec::new()),
    });
    let schema = simple_schema();
    let request = |query: &str| {
        ExecutionRequest::new(query)
            .data(DirectCfg(7))
            .data(Arc::clone(&svc))
            .local(Arc::clone(&svc))
            .instrumentation(Arc::clone(&inst) as Arc<dyn Instrumentation>)
    };

    let resp = execute(&schema, request("{ hello }")).await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    let stream = subscribe(&schema, request("subscription { ticks(count: 1) }"))
        .await
        .expect("subscribed");
    drop(stream);

    let seen = inst.seen.lock().unwrap();
    for hook in [
        "request_start",
        "request_end",
        "parse",
        "validate",
        "subscribe",
        "execute",
        "execute_start",
        "field_start",
    ] {
        assert!(seen.contains(&hook), "{hook} never ran: {seen:?}");
    }
}
