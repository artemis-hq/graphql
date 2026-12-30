//! Tests for `RequestEndContext::document_cache_hit()`,
//! `ExecutionInfo::document_cache_hit()`, and
//! `ExecuteContext::document_cache_hit()` across all entry points and edge
//! cases (including cancellations, early short-circuits, APQ hits, stacked
//! caches, and empty source text).

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use artemis_core::{
    ApqConfig, DocumentCache, ExecuteAction, ExecuteContext, ExecutionInfo, ExecutionRequest,
    ExecutionResponse, FieldError, GraphQLError, Instrumentation, InstrumentationPhases,
    NextExecute, NextParse, NextValidate, OrderedMap, ParseContext, ParseResult,
    PersistedOperations, RequestAction, RequestContext, RequestEndContext, RequestOutcome, Schema,
    SchemaBuilder, ValidateContext, ValidateResult, ValidationCacheability, Value, execute,
    execute_document, execute_incremental, sha256_hex, subscribe, subscription,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordedOutcome {
    ShortCircuited,
    ParseFailed,
    ValidationFailed,
    Cancelled,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedRequestEnd {
    outcome: RecordedOutcome,
    cache_hit: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedExec {
    hook: &'static str,
    cache_hit: Option<bool>,
}

#[derive(Default)]
struct CacheHitRecorder {
    ends: Mutex<Vec<RecordedRequestEnd>>,
    execs: Mutex<Vec<RecordedExec>>,
}

impl CacheHitRecorder {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn take_ends(&self) -> Vec<RecordedRequestEnd> {
        std::mem::take(&mut *self.ends.lock().unwrap())
    }

    fn take_execs(&self) -> Vec<RecordedExec> {
        std::mem::take(&mut *self.execs.lock().unwrap())
    }

    /// Exactly `units` executions ran (start, wrap, end), all reporting `expected`.
    #[track_caller]
    fn assert_execs(&self, units: usize, expected: Option<bool>) {
        let execs = self.take_execs();
        assert_eq!(execs.len(), units * 3, "{execs:?}");
        assert!(execs.iter().all(|e| e.cache_hit == expected), "{execs:?}");
    }
}

impl Instrumentation for CacheHitRecorder {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST | InstrumentationPhases::EXECUTE
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        let outcome = match ctx.outcome() {
            RequestOutcome::ShortCircuited => RecordedOutcome::ShortCircuited,
            RequestOutcome::ParseFailed => RecordedOutcome::ParseFailed,
            RequestOutcome::ValidationFailed => RecordedOutcome::ValidationFailed,
            RequestOutcome::Cancelled => RecordedOutcome::Cancelled,
            RequestOutcome::PreparationFailed
            | RequestOutcome::Executed { .. }
            | RequestOutcome::Subscribed { .. } => RecordedOutcome::Other,
        };
        self.ends.lock().unwrap().push(RecordedRequestEnd {
            outcome,
            cache_hit: ctx.document_cache_hit(),
        });
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        self.ends.lock().unwrap().push(RecordedRequestEnd {
            outcome: RecordedOutcome::Cancelled,
            cache_hit: ctx.document_cache_hit(),
        });
    }

    fn on_execute_start(&self, info: &ExecutionInfo<'_>) {
        self.execs.lock().unwrap().push(RecordedExec {
            hook: "start",
            cache_hit: info.document_cache_hit(),
        });
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        self.execs.lock().unwrap().push(RecordedExec {
            hook: "wrap",
            cache_hit: ctx.document_cache_hit(),
        });
        ExecuteAction::Continue(ctx, next)
    }

    fn on_execute_end(&self, info: &ExecutionInfo<'_>, _response: &mut ExecutionResponse) {
        self.execs.lock().unwrap().push(RecordedExec {
            hook: "end",
            cache_hit: info.document_cache_hit(),
        });
    }

    fn on_execute_cancelled(&self, info: &ExecutionInfo<'_>) {
        self.execs.lock().unwrap().push(RecordedExec {
            hook: "cancelled",
            cache_hit: info.document_cache_hit(),
        });
    }
}

#[derive(Default)]
struct RequestOnlyRecorder {
    ends: Mutex<Vec<(bool, Option<bool>)>>,
}

impl RequestOnlyRecorder {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn take(&self) -> Vec<(bool, Option<bool>)> {
        std::mem::take(&mut *self.ends.lock().unwrap())
    }
}

impl Instrumentation for RequestOnlyRecorder {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        self.ends
            .lock()
            .unwrap()
            .push((false, ctx.document_cache_hit()));
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        self.ends
            .lock()
            .unwrap()
            .push((true, ctx.document_cache_hit()));
    }
}

fn test_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                user: String!
                slow: String!
                forever: String!
                nested: Nested!
            }
            type Nested {
                leaf: String!
            }
            type Subscription {
                ticks: Int!
                dynTick: Int!
                hangStream: Int!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "user", |_| Ok(Value::from("alice")))
        .async_resolver("Query", "slow", |_| async {
            tokio::task::yield_now().await;
            Ok(Value::from("later"))
        })
        .async_resolver("Query", "forever", |_| async {
            std::future::pending::<()>().await;
            Ok(Value::Null)
        })
        .sync_resolver("Query", "nested", |_| {
            Ok(Value::object([("leaf", Value::from("ok"))]))
        })
        .sync_subscription("Subscription", "ticks", |_| {
            Ok(subscription::event_stream(subscription::iter([
                Ok(Value::Int(1)),
                Ok(Value::Int(2)),
            ])))
        })
        .sync_subscription("Subscription", "dynTick", |_| {
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::Int(7),
            )])))
        })
        .sync_subscription("Subscription", "hangStream", |_| {
            struct PendingStream;
            impl subscription::Stream for PendingStream {
                type Item = Result<Value, FieldError>;
                fn poll_next(
                    self: std::pin::Pin<&mut Self>,
                    _cx: &mut Context<'_>,
                ) -> Poll<Option<Self::Item>> {
                    Poll::Pending
                }
            }
            Ok(subscription::event_stream(PendingStream))
        })
        .build()
        .expect("valid schema")
}

fn apq_extensions(query: &str) -> OrderedMap<String, Value> {
    let mut pq = OrderedMap::new();
    pq.insert("version".to_owned(), Value::Int(1));
    pq.insert(
        "sha256Hash".to_owned(),
        Value::from(sha256_hex(query.as_bytes())),
    );
    let mut exts = OrderedMap::new();
    exts.insert("persistedQuery".to_owned(), Value::Object(pq));
    exts
}

#[tokio::test]
async fn no_document_cache_reports_none_across_all_entry_points() {
    let schema = test_schema();
    let doc = artemis_parser::parse("{ user }").into_result().unwrap();

    // 1. execute
    let rec = CacheHitRecorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ user }").instrumentation(rec.clone()),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(rec.take_ends()[0].cache_hit, None);
    rec.assert_execs(1, None);

    // 2. execute_document
    let rec = CacheHitRecorder::new();
    let resp = execute_document(
        &schema,
        &doc,
        &ExecutionRequest::new("").instrumentation(rec.clone()),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(rec.take_ends()[0].cache_hit, None);
    rec.assert_execs(1, None);

    // 3. execute_incremental (initial + deferred follow-up)
    let rec = CacheHitRecorder::new();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new("{ user ... @defer { slow } }").instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert_eq!(rec.take_ends()[0].cache_hit, None);
    let execs = rec.take_execs();
    assert_eq!(execs.len(), 6, "expected 2 units * (start, wrap, end)");
    for e in execs {
        assert_eq!(e.cache_hit, None);
    }

    // 4. subscribe (compiled plan: REQUEST-only)
    let req_only = RequestOnlyRecorder::new();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { ticks }").instrumentation(req_only.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert_eq!(req_only.take(), vec![(false, None)]);

    // 5. subscribe (dynamic plan: REQUEST | EXECUTE)
    let rec = CacheHitRecorder::new();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { ticks }").instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert_eq!(rec.take_ends()[0].cache_hit, None);
    rec.assert_execs(2, None);
}

#[tokio::test]
async fn outer_and_inner_hooks_observe_miss_then_hit_across_execute() {
    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let outer = CacheHitRecorder::new();
    let inner = CacheHitRecorder::new();

    let query = "{ user }";

    // First request: miss -> Some(false) on both outer and inner across all contexts.
    let resp1 = execute(
        &schema,
        ExecutionRequest::new(query)
            .instrumentation(outer.clone())
            .instrumentation(cache.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert!(resp1.is_ok());

    for (name, rec) in [("outer", &outer), ("inner", &inner)] {
        let ends = rec.take_ends();
        assert_eq!(ends.len(), 1, "{name}");
        assert_eq!(ends[0].cache_hit, Some(false), "{name}");
        let execs = rec.take_execs();
        assert_eq!(execs.len(), 3, "{name}");
        assert!(
            execs.iter().all(|e| e.cache_hit == Some(false)),
            "{name}: {execs:?}"
        );
    }

    // Second request: hit -> Some(true) on both outer and inner across all contexts.
    let resp2 = execute(
        &schema,
        ExecutionRequest::new(query)
            .instrumentation(outer.clone())
            .instrumentation(cache.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert!(resp2.is_ok());

    for (name, rec) in [("outer", &outer), ("inner", &inner)] {
        let ends = rec.take_ends();
        assert_eq!(ends.len(), 1, "{name}");
        assert_eq!(ends[0].cache_hit, Some(true), "{name}");
        let execs = rec.take_execs();
        assert_eq!(execs.len(), 3, "{name}");
        assert!(
            execs.iter().all(|e| e.cache_hit == Some(true)),
            "{name}: {execs:?}"
        );
    }
}

#[tokio::test]
async fn execute_incremental_reports_miss_then_hit_for_all_units() {
    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let rec = CacheHitRecorder::new();
    let query = "{ user ... @defer { slow } }";

    // Miss
    let mut s1 = execute_incremental(
        &schema,
        ExecutionRequest::new(query)
            .instrumentation(rec.clone())
            .instrumentation(cache.clone()),
    )
    .await
    .unwrap();
    while s1.next().await.is_some() {}
    assert_eq!(rec.take_ends()[0].cache_hit, Some(false));
    let execs1 = rec.take_execs();
    assert_eq!(execs1.len(), 6);
    assert!(execs1.iter().all(|e| e.cache_hit == Some(false)));

    // Hit
    let mut s2 = execute_incremental(
        &schema,
        ExecutionRequest::new(query)
            .instrumentation(rec.clone())
            .instrumentation(cache.clone()),
    )
    .await
    .unwrap();
    while s2.next().await.is_some() {}
    assert_eq!(rec.take_ends()[0].cache_hit, Some(true));
    let execs2 = rec.take_execs();
    assert_eq!(execs2.len(), 6);
    assert!(execs2.iter().all(|e| e.cache_hit == Some(true)));
}

#[tokio::test]
async fn subscribe_compiled_and_dynamic_report_miss_then_hit() {
    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let req_only = RequestOnlyRecorder::new();
    let query = "subscription { ticks }";

    // Compiled plan (REQUEST-only): miss then hit
    let mut s1 = subscribe(
        &schema,
        ExecutionRequest::new(query)
            .instrumentation(req_only.clone())
            .instrumentation(cache.clone()),
    )
    .await
    .unwrap();
    while s1.next().await.is_some() {}
    assert_eq!(req_only.take(), vec![(false, Some(false))]);

    let mut s2 = subscribe(
        &schema,
        ExecutionRequest::new(query)
            .instrumentation(req_only.clone())
            .instrumentation(cache.clone()),
    )
    .await
    .unwrap();
    while s2.next().await.is_some() {}
    assert_eq!(req_only.take(), vec![(false, Some(true))]);

    // Dynamic plan (REQUEST | EXECUTE): miss then hit
    let dyn_cache = Arc::new(DocumentCache::new());
    let rec = CacheHitRecorder::new();
    let mut d1 = subscribe(
        &schema,
        ExecutionRequest::new("subscription { dynTick }")
            .instrumentation(rec.clone())
            .instrumentation(dyn_cache.clone()),
    )
    .await
    .unwrap();
    while d1.next().await.is_some() {}
    assert_eq!(rec.take_ends()[0].cache_hit, Some(false));
    rec.assert_execs(1, Some(false));

    let mut d2 = subscribe(
        &schema,
        ExecutionRequest::new("subscription { dynTick }")
            .instrumentation(rec.clone())
            .instrumentation(dyn_cache.clone()),
    )
    .await
    .unwrap();
    while d2.next().await.is_some() {}
    assert_eq!(rec.take_ends()[0].cache_hit, Some(true));
    rec.assert_execs(1, Some(true));
}

#[tokio::test]
async fn execute_document_with_document_cache_attached_reports_none() {
    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let rec = CacheHitRecorder::new();
    let doc = artemis_parser::parse("{ user }").into_result().unwrap();

    let resp = execute_document(
        &schema,
        &doc,
        &ExecutionRequest::new("{ user }")
            .instrumentation(rec.clone())
            .instrumentation(cache),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(rec.take_ends()[0].cache_hit, None);
    rec.assert_execs(1, None);
}

#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn hostile_and_edge_sequences_report_exact_document_cache_status() {
    struct ShortCircuitStart;
    impl Instrumentation for ShortCircuitStart {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::REQUEST
        }
        fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
            RequestAction::Respond(ExecutionResponse::from_errors(vec![GraphQLError::new(
                "blocked",
            )]))
        }
    }

    struct PerRequestValidateReject;
    impl Instrumentation for PerRequestValidateReject {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::VALIDATE
        }
        fn validation_cacheability(&self) -> ValidationCacheability {
            ValidationCacheability::PerRequest
        }
        fn wrap_validate<'a>(
            &'a self,
            _ctx: ValidateContext<'a>,
            _next: NextValidate<'a>,
        ) -> ValidateResult {
            ValidateResult::errors(vec![GraphQLError::new("denied")])
        }
    }

    struct CustomValidatedParse(Arc<artemis_parser::Document>);
    impl Instrumentation for CustomValidatedParse {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn wrap_parse<'a>(&'a self, _ctx: ParseContext<'a>, _next: NextParse<'a>) -> ParseResult {
            ParseResult::Validated(Arc::clone(&self.0))
        }
    }

    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());

    // 1. Short-circuit in on_request_start -> None.
    let rec = CacheHitRecorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ user }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(ShortCircuitStart))
            .instrumentation(cache.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    let end = rec.take_ends().pop().unwrap();
    assert_eq!(end.outcome, RecordedOutcome::ShortCircuited);
    assert_eq!(end.cache_hit, None);

    // 2. Parse syntax error with DocumentCache -> ParseFailed + Some(false).
    let rec = CacheHitRecorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ broken(")
            .instrumentation(rec.clone())
            .instrumentation(cache.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    let end = rec.take_ends().pop().unwrap();
    assert_eq!(end.outcome, RecordedOutcome::ParseFailed);
    assert_eq!(end.cache_hit, Some(false));

    // 3. Validation failure on a cache hit (PerRequest validator, max_depth, introspection).
    let query = "{ nested { leaf } }";
    let ok = execute(
        &schema,
        ExecutionRequest::new(query).instrumentation(cache.clone()),
    )
    .await;
    assert!(ok.is_ok());

    let rec = CacheHitRecorder::new();
    let denied = execute(
        &schema,
        ExecutionRequest::new(query)
            .instrumentation(rec.clone())
            .instrumentation(cache.clone())
            .instrumentation(Arc::new(PerRequestValidateReject)),
    )
    .await;
    assert!(!denied.is_ok());
    let end = rec.take_ends().pop().unwrap();
    assert_eq!(end.outcome, RecordedOutcome::ValidationFailed);
    assert_eq!(end.cache_hit, Some(true));

    let rec = CacheHitRecorder::new();
    let too_deep = execute(
        &schema,
        ExecutionRequest::new(query)
            .max_depth(Some(1))
            .instrumentation(rec.clone())
            .instrumentation(cache.clone()),
    )
    .await;
    assert!(!too_deep.is_ok());
    let end = rec.take_ends().pop().unwrap();
    assert_eq!(end.outcome, RecordedOutcome::ValidationFailed);
    assert_eq!(end.cache_hit, Some(true));

    let intro_query = "{ __schema { queryType { name } } }";
    assert!(
        execute(
            &schema,
            ExecutionRequest::new(intro_query).instrumentation(cache.clone()),
        )
        .await
        .is_ok()
    );
    let rec = CacheHitRecorder::new();
    let intro_blocked = execute(
        &schema,
        ExecutionRequest::new(intro_query)
            .introspection(false)
            .instrumentation(rec.clone())
            .instrumentation(cache.clone()),
    )
    .await;
    assert!(!intro_blocked.is_ok());
    let end = rec.take_ends().pop().unwrap();
    assert_eq!(end.outcome, RecordedOutcome::ValidationFailed);
    assert_eq!(end.cache_hit, Some(true));

    // 4. PersistedOperations APQ hit outer to DocumentCache -> None (not conflated).
    let apq = Arc::new(PersistedOperations::apq(ApqConfig::new()));
    let apq_query = "{ user }";
    let reg = execute(
        &schema,
        ExecutionRequest::new(apq_query)
            .extensions(apq_extensions(apq_query))
            .instrumentation(apq.clone())
            .instrumentation(cache.clone()),
    )
    .await;
    assert!(reg.is_ok());
    let rec = CacheHitRecorder::new();
    let hit = execute(
        &schema,
        ExecutionRequest::new("")
            .extensions(apq_extensions(apq_query))
            .instrumentation(rec.clone())
            .instrumentation(apq)
            .instrumentation(cache.clone()),
    )
    .await;
    assert!(hit.is_ok());
    assert_eq!(rec.take_ends()[0].cache_hit, None);
    rec.assert_execs(1, None);

    // 5. Custom wrap_parse returning ParseResult::Validated without DocumentCache -> None.
    let rec = CacheHitRecorder::new();
    let custom_doc = Arc::new(artemis_parser::parse("{ user }").into_result().unwrap());
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ user }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(CustomValidatedParse(custom_doc))),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(rec.take_ends()[0].cache_hit, None);
    rec.assert_execs(1, None);

    // 6. Stacked DocumentCaches: outer misses, inner hits -> Some(true).
    let outer_cache = Arc::new(DocumentCache::new());
    let inner_cache = Arc::new(DocumentCache::new());
    let inner_query = "{ nested { leaf } }";
    // Prime only inner_cache.
    assert!(
        execute(
            &schema,
            ExecutionRequest::new(inner_query).instrumentation(inner_cache.clone()),
        )
        .await
        .is_ok()
    );
    let rec = CacheHitRecorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new(inner_query)
            .instrumentation(rec.clone())
            .instrumentation(outer_cache)
            .instrumentation(inner_cache),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(rec.take_ends()[0].cache_hit, Some(true));
    rec.assert_execs(1, Some(true));

    // 7. Empty query string with DocumentCache -> no lookup -> None.
    let rec = CacheHitRecorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("")
            .instrumentation(rec.clone())
            .instrumentation(cache),
    )
    .await;
    assert!(!resp.is_ok());
    let end = rec.take_ends().pop().unwrap();
    assert_eq!(end.outcome, RecordedOutcome::ParseFailed);
    assert_eq!(end.cache_hit, None);
}

#[tokio::test]
async fn cancellation_preserves_document_cache_hit_status() {
    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // 1. Pre-parse timeout cancellation -> None.
    let rec = CacheHitRecorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ forever }")
            .timeout(Some(Duration::ZERO))
            .instrumentation(rec.clone())
            .instrumentation(cache.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.take_ends(), []);

    // 2. Drop mid-execution after cache MISS -> cancelled with Some(false).
    let rec = CacheHitRecorder::new();
    {
        let mut fut = pin!(execute(
            &schema,
            ExecutionRequest::new("{ forever }")
                .instrumentation(rec.clone())
                .instrumentation(cache.clone()),
        ));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
    }
    let end = rec.take_ends().pop().unwrap();
    assert_eq!(end.outcome, RecordedOutcome::Cancelled);
    assert_eq!(end.cache_hit, Some(false));
    let execs = rec.take_execs();
    let cancelled_exec = execs.iter().find(|e| e.hook == "cancelled").unwrap();
    assert_eq!(cancelled_exec.cache_hit, Some(false));

    // Dropping mid-execution happened after validation succeeded, so the cache
    // now holds "{ forever }".
    assert_eq!(cache.len(), 1);

    // 3. Drop mid-execution after cache HIT -> cancelled with Some(true).
    let rec = CacheHitRecorder::new();
    {
        let mut fut = pin!(execute(
            &schema,
            ExecutionRequest::new("{ forever }")
                .instrumentation(rec.clone())
                .instrumentation(cache.clone()),
        ));
        assert!(fut.as_mut().poll(&mut cx).is_pending());
    }
    let end = rec.take_ends().pop().unwrap();
    assert_eq!(end.outcome, RecordedOutcome::Cancelled);
    assert_eq!(end.cache_hit, Some(true));
    let execs = rec.take_execs();
    let cancelled_exec = execs.iter().find(|e| e.hook == "cancelled").unwrap();
    assert_eq!(cancelled_exec.cache_hit, Some(true));

    // 4. Drop subscription stream early after miss then hit.
    let sub_cache = Arc::new(DocumentCache::new());
    let rec = RequestOnlyRecorder::new();
    let s1 = subscribe(
        &schema,
        ExecutionRequest::new("subscription { hangStream }")
            .instrumentation(rec.clone())
            .instrumentation(sub_cache.clone()),
    )
    .await
    .unwrap();
    drop(s1);
    assert_eq!(rec.take(), vec![(true, Some(false))]);

    let s2 = subscribe(
        &schema,
        ExecutionRequest::new("subscription { hangStream }")
            .instrumentation(rec.clone())
            .instrumentation(sub_cache),
    )
    .await
    .unwrap();
    drop(s2);
    assert_eq!(rec.take(), vec![(true, Some(true))]);
}

#[test]
fn parse_hook_panic_after_lookup_preserves_document_cache_hit_status() {
    /// Panics once the parse layers inside it have returned.
    struct PanicOnParseEnd;
    impl Instrumentation for PanicOnParseEnd {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn on_parse_end(&self, _errors: &[GraphQLError]) {
            panic!("parse end");
        }
    }

    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let query = "{ user }";
    let mut cx = Context::from_waker(Waker::noop());

    for expected in [Some(false), Some(true)] {
        let request = |rec: &Arc<RequestOnlyRecorder>| {
            ExecutionRequest::new(query)
                .instrumentation(rec.clone())
                .instrumentation(Arc::new(PanicOnParseEnd))
                .instrumentation(cache.clone())
        };

        let rec = RequestOnlyRecorder::new();
        let mut fut = Box::pin(execute(&schema, request(&rec)));
        let unwound = catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(&mut cx).is_ready()));
        assert!(unwound.is_err());
        assert_eq!(rec.take(), vec![(true, expected)], "execute");

        let rec = RequestOnlyRecorder::new();
        let mut fut = Box::pin(execute_incremental(&schema, request(&rec)));
        let unwound = catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(&mut cx).is_ready()));
        assert!(unwound.is_err());
        assert_eq!(rec.take(), vec![(true, expected)], "execute_incremental");

        // Prime the cache for the hit pass.
        let mut fut = pin!(execute(
            &schema,
            ExecutionRequest::new(query).instrumentation(cache.clone()),
        ));
        assert!(fut.as_mut().poll(&mut cx).is_ready());
    }
}
