//! Tests for `ExecutionRequest::introspection` (`codes::INTROSPECTION_DISABLED`),
//! covering cold parses, warm `DocumentCache` hits, `RequestOutcome::ValidationFailed`,
//! fragment cycles, aliases, inline & named fragments, and all four execution
//! entry points (`execute`, `execute_document`, `execute_incremental`, `subscribe`).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use artemis_core::{
    DocumentCache, ExecutionRequest, ExecutionResponse, Instrumentation, InstrumentationPhases,
    OrderedMap, RequestEndContext, RequestOutcome, Schema, SchemaBuilder, SourceLocation, Value,
    codes, execute, execute_document, execute_incremental, subscribe, subscription,
};

use crate::common::block_on;

fn test_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                hello: String!
                selfQuery: Query
            }
            type Mutation {
                ping: String!
                asQuery: Query
            }
            type Subscription {
                ticks: Int!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "hello", |_| Ok(Value::from("world")))
        .sync_resolver("Query", "selfQuery", |_| {
            Ok(Value::Object(OrderedMap::new()))
        })
        .sync_resolver("Mutation", "ping", |_| Ok(Value::from("pong")))
        .sync_resolver("Mutation", "asQuery", |_| {
            Ok(Value::Object(OrderedMap::new()))
        })
        .sync_subscription("Subscription", "ticks", |_| {
            Ok(subscription::event_stream(subscription::iter([Ok(
                Value::Int(1),
            )])))
        })
        .build()
        .expect("valid schema")
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordedOutcome {
    Executed,
    Subscribed,
    ParseFailed,
    ValidationFailed,
    PreparationFailed,
    ShortCircuited,
    Cancelled,
}

#[derive(Default)]
struct OutcomeRecorder {
    outcomes: Mutex<Vec<RecordedOutcome>>,
}

impl OutcomeRecorder {
    fn take(&self) -> Vec<RecordedOutcome> {
        std::mem::take(&mut *self.outcomes.lock().unwrap())
    }
}

impl Instrumentation for OutcomeRecorder {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        let recorded = match ctx.outcome() {
            RequestOutcome::Executed { .. } => RecordedOutcome::Executed,
            RequestOutcome::Subscribed { .. } => RecordedOutcome::Subscribed,
            RequestOutcome::ParseFailed => RecordedOutcome::ParseFailed,
            RequestOutcome::ValidationFailed => RecordedOutcome::ValidationFailed,
            RequestOutcome::PreparationFailed => RecordedOutcome::PreparationFailed,
            RequestOutcome::ShortCircuited => RecordedOutcome::ShortCircuited,
            RequestOutcome::Cancelled => RecordedOutcome::Cancelled,
        };
        self.outcomes.lock().unwrap().push(recorded);
    }
}

#[track_caller]
fn assert_introspection_disabled(
    response: &ExecutionResponse,
    expected_loc: Option<(usize, usize)>,
) {
    assert!(response.data.is_none(), "{}", response.to_json_string());
    assert!(
        !response.errors.is_empty(),
        "expected error, got {}",
        response.to_json_string()
    );
    let err = &response.errors[0];
    assert_eq!(
        err.extensions.get("code").and_then(Value::as_str),
        Some(codes::INTROSPECTION_DISABLED),
        "unexpected error: {}",
        response.to_json_string()
    );
    if let Some((line, column)) = expected_loc {
        assert_eq!(
            err.locations,
            vec![SourceLocation { line, column }],
            "unexpected location in {}",
            response.to_json_string()
        );
    }
}

#[test]
fn introspection_enabled_by_default() {
    let schema = test_schema();
    let req = ExecutionRequest::new("{ __schema { queryType { name } } }");
    assert!(req.introspection);
    let resp = block_on(execute(&schema, req));
    assert!(resp.is_ok(), "{}", resp.to_json_string());
    assert_eq!(
        resp.data.as_ref().unwrap().to_json_string(),
        r#"{"__schema":{"queryType":{"name":"Query"}}}"#
    );

    let type_resp = block_on(execute(
        &schema,
        ExecutionRequest::new(r#"{ __type(name: "Query") { name } }"#),
    ));
    assert!(type_resp.is_ok(), "{}", type_resp.to_json_string());
    assert_eq!(
        type_resp.data.as_ref().unwrap().to_json_string(),
        r#"{"__type":{"name":"Query"}}"#
    );
}

#[test]
fn introspection_disabled_allows_typename_and_normal_fields() {
    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let query = "{ __typename hello }";

    for expected_hits in [0, 1] {
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(query)
                .introspection(false)
                .instrumentation(Arc::clone(&cache) as Arc<dyn Instrumentation>),
        ));
        assert!(resp.is_ok(), "{}", resp.to_json_string());
        assert_eq!(
            resp.data.as_ref().unwrap().to_json_string(),
            r#"{"__typename":"Query","hello":"world"}"#
        );
        assert_eq!(cache.stats().hits, expected_hits);
    }
}

#[test]
fn introspection_disabled_blocks_all_selection_forms_cold_and_warm() {
    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let recorder = Arc::new(OutcomeRecorder::default());

    let cases: &[(&str, (usize, usize))] = &[
        ("{ __schema { types { name } } }", (1, 3)),
        ("{\n  s: __schema { types { name } }\n}", (2, 3)),
        (r#"{ __type(name: "Query") { name } }"#, (1, 3)),
        (
            "{ ... on Query {\n  __schema { types { name } }\n} }",
            (2, 3),
        ),
        (r#"{ ... { __type(name: "Query") { name } } }"#, (1, 9)),
        (
            "query { ...F }\nfragment F on Query {\n  __schema { types { name } }\n}",
            (3, 3),
        ),
        (
            "query { ...A }\nfragment A on Query { ...B }\nfragment B on Query { t: __type(name: \"Query\") { name } }",
            (3, 23),
        ),
        ("{ selfQuery { __schema { types { name } } } }", (1, 15)),
        (
            "mutation { asQuery { __type(name: \"Query\") { name } } }",
            (1, 22),
        ),
    ];

    for (idx, &(query, expected_loc)) in cases.iter().enumerate() {
        let expected_count = u64::try_from(idx + 1).unwrap();
        // Cold parse (cache miss)
        let cold = block_on(execute(
            &schema,
            ExecutionRequest::new(query)
                .introspection(false)
                .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>)
                .instrumentation(Arc::clone(&cache) as Arc<dyn Instrumentation>),
        ));
        assert_introspection_disabled(&cold, Some(expected_loc));
        assert_eq!(cache.stats().misses, expected_count);
        assert_eq!(recorder.take(), vec![RecordedOutcome::ValidationFailed]);

        // Warm cache hit
        let warm = block_on(execute(
            &schema,
            ExecutionRequest::new(query)
                .introspection(false)
                .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>)
                .instrumentation(Arc::clone(&cache) as Arc<dyn Instrumentation>),
        ));
        assert_introspection_disabled(&warm, Some(expected_loc));
        assert_eq!(cache.stats().hits, expected_count);
        assert_eq!(recorder.take(), vec![RecordedOutcome::ValidationFailed]);
    }
}

#[test]
fn shared_document_cache_warmed_with_introspection_still_blocks_when_disabled() {
    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let recorder = Arc::new(OutcomeRecorder::default());
    let query = "{ __schema { queryType { name } } }";

    // Request 1: introspection enabled -> warms cache and succeeds.
    let ok = block_on(execute(
        &schema,
        ExecutionRequest::new(query)
            .introspection(true)
            .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>)
            .instrumentation(Arc::clone(&cache) as Arc<dyn Instrumentation>),
    ));
    assert!(ok.is_ok(), "{}", ok.to_json_string());
    assert_eq!(cache.stats().misses, 1);
    assert_eq!(cache.stats().hits, 0);
    assert_eq!(recorder.take(), vec![RecordedOutcome::Executed]);

    // Request 2: introspection disabled on the same warm cache -> must fail!
    let denied = block_on(execute(
        &schema,
        ExecutionRequest::new(query)
            .introspection(false)
            .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>)
            .instrumentation(Arc::clone(&cache) as Arc<dyn Instrumentation>),
    ));
    assert_introspection_disabled(&denied, Some((1, 3)));
    assert_eq!(cache.stats().hits, 1);
    assert_eq!(recorder.take(), vec![RecordedOutcome::ValidationFailed]);
}

#[test]
fn introspection_disabled_checked_per_selected_operation() {
    let schema = test_schema();
    let doc = r"
        query Normal { hello __typename }
        query Introspect { __schema { types { name } } }
    ";

    let ok = block_on(execute(
        &schema,
        ExecutionRequest::new(doc)
            .operation_name("Normal")
            .introspection(false),
    ));
    assert!(ok.is_ok(), "{}", ok.to_json_string());

    let denied = block_on(execute(
        &schema,
        ExecutionRequest::new(doc)
            .operation_name("Introspect")
            .introspection(false),
    ));
    assert_introspection_disabled(&denied, Some((3, 28)));
}

#[test]
fn introspection_disabled_handles_fragment_cycles_without_recursion() {
    let schema = test_schema();

    // Unvalidated fragment cycle containing __schema must terminate and reject.
    let cyclic_bad = r"
        query { ...A }
        fragment A on Query { ...B }
        fragment B on Query { ...A __schema { types { name } } }
    ";
    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new(cyclic_bad)
            .validate(false)
            .introspection(false),
    ));
    assert_introspection_disabled(&resp, Some((4, 36)));

    // Unvalidated fragment cycle with only __typename must terminate and succeed.
    let cyclic_ok = r"
        query { ...A }
        fragment A on Query { ...B }
        fragment B on Query { ...A __typename }
    ";
    let ok = block_on(execute(
        &schema,
        ExecutionRequest::new(cyclic_ok)
            .validate(false)
            .introspection(false),
    ));
    assert!(ok.is_ok(), "{}", ok.to_json_string());
    assert_eq!(
        ok.data.as_ref().unwrap().to_json_string(),
        r#"{"__typename":"Query"}"#
    );
}

#[test]
fn introspection_disabled_enforced_across_all_entry_points() {
    let schema = test_schema();
    let cache = Arc::new(DocumentCache::new());
    let recorder = Arc::new(OutcomeRecorder::default());
    let query = "{ __schema { queryType { name } } }";
    let parsed = artemis_parser::parse_executable(query)
        .into_result()
        .expect("valid query");

    // 1. execute_document (plain + timed)
    let doc_req = ExecutionRequest::new("")
        .introspection(false)
        .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>);
    let doc_resp = block_on(execute_document(&schema, &parsed, &doc_req));
    assert_introspection_disabled(&doc_resp, None);
    assert_eq!(recorder.take(), vec![RecordedOutcome::ValidationFailed]);

    let doc_timed_req = ExecutionRequest::new("")
        .introspection(false)
        .timeout(Some(Duration::from_secs(5)))
        .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>);
    let doc_timed_resp = block_on(execute_document(&schema, &parsed, &doc_timed_req));
    assert_introspection_disabled(&doc_timed_resp, None);
    assert_eq!(recorder.take(), vec![RecordedOutcome::ValidationFailed]);

    // 2. execute (timed)
    let timed_resp = block_on(execute(
        &schema,
        ExecutionRequest::new(query)
            .introspection(false)
            .timeout(Some(Duration::from_secs(5)))
            .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>),
    ));
    assert_introspection_disabled(&timed_resp, Some((1, 3)));
    assert_eq!(recorder.take(), vec![RecordedOutcome::ValidationFailed]);

    // 3. execute_incremental (cold + warm DocumentCache hit)
    for expected_hits in [0, 1] {
        let res = block_on(execute_incremental(
            &schema,
            ExecutionRequest::new(query)
                .introspection(false)
                .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>)
                .instrumentation(Arc::clone(&cache) as Arc<dyn Instrumentation>),
        ));
        let Err(resp) = res else {
            panic!("expected introspection error from execute_incremental");
        };
        assert_introspection_disabled(&resp, Some((1, 3)));
        assert_eq!(cache.stats().hits, expected_hits);
        assert_eq!(recorder.take(), vec![RecordedOutcome::ValidationFailed]);
    }

    // 4. subscribe (warm DocumentCache hit for query selecting __schema)
    let sub_err = block_on(subscribe(
        &schema,
        ExecutionRequest::new(query)
            .introspection(false)
            .instrumentation(Arc::clone(&recorder) as Arc<dyn Instrumentation>)
            .instrumentation(Arc::clone(&cache) as Arc<dyn Instrumentation>),
    ));
    let Err(resp) = sub_err else {
        panic!("expected introspection error from subscribe");
    };
    assert_introspection_disabled(&resp, Some((1, 3)));
    assert_eq!(cache.stats().hits, 2);
    assert_eq!(recorder.take(), vec![RecordedOutcome::ValidationFailed]);

    // Normal subscription succeeds with introspection disabled.
    let mut stream = block_on(subscribe(
        &schema,
        ExecutionRequest::new("subscription { ticks }").introspection(false),
    ))
    .expect("subscription succeeds");
    let first = block_on(stream.next()).expect("first event");
    assert_eq!(first.to_json_string(), r#"{"data":{"ticks":1}}"#);
}

#[test]
fn introspection_disabled_allows_typename_in_every_position() {
    let schema = test_schema();
    let query = r"
        { selfQuery { __typename t: __typename ...F ... on Query { __typename } } }
        fragment F on Query { __typename selfQuery { __typename } }
    ";
    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new(query).introspection(false),
    ));
    assert!(resp.is_ok(), "{}", resp.to_json_string());
    assert_eq!(
        resp.data.as_ref().unwrap().to_json_string(),
        r#"{"selfQuery":{"__typename":"Query","t":"Query","selfQuery":{"__typename":"Query"}}}"#
    );
}

#[test]
fn introspection_disabled_rejects_directive_guarded_selections() {
    // The guard is static: a `__schema` / `__type` selection is refused even
    // when `@skip` / `@include` would drop it at execution.
    let schema = test_schema();
    for (query, loc) in [
        (
            "{ hello __schema @skip(if: true) { types { name } } }",
            (1, 9),
        ),
        (
            r#"{ hello __type(name: "Query") @include(if: false) { name } }"#,
            (1, 9),
        ),
    ] {
        let resp = block_on(execute(
            &schema,
            ExecutionRequest::new(query).introspection(false),
        ));
        assert_introspection_disabled(&resp, Some(loc));
    }
}

#[test]
fn introspection_disabled_reports_every_offending_selection() {
    let schema = test_schema();
    let query = "{\n  __schema { types { name } }\n  __type(name: \"Query\") { name }\n}";
    let resp = block_on(execute(
        &schema,
        ExecutionRequest::new(query).introspection(false),
    ));
    assert_introspection_disabled(&resp, Some((2, 3)));
    assert_eq!(resp.errors.len(), 2, "{}", resp.to_json_string());
    assert_eq!(
        resp.errors[1].locations,
        vec![SourceLocation { line: 3, column: 3 }]
    );
}

#[test]
fn introspection_disabled_enforced_on_uninstrumented_entry_points() {
    let schema = test_schema();
    let query = "{ __schema { queryType { name } } }";
    let parsed = artemis_parser::parse_executable(query)
        .into_result()
        .expect("valid query");

    let doc_resp = block_on(execute_document(
        &schema,
        &parsed,
        &ExecutionRequest::new("").introspection(false),
    ));
    assert_introspection_disabled(&doc_resp, None);

    let doc_unvalidated = block_on(execute_document(
        &schema,
        &parsed,
        &ExecutionRequest::new("")
            .validate(false)
            .introspection(false),
    ));
    assert_introspection_disabled(&doc_unvalidated, None);

    let Err(inc) = block_on(execute_incremental(
        &schema,
        ExecutionRequest::new(query).introspection(false),
    )) else {
        panic!("expected introspection error from execute_incremental");
    };
    assert_introspection_disabled(&inc, Some((1, 3)));

    let Err(sub) = block_on(subscribe(
        &schema,
        ExecutionRequest::new(query).introspection(false),
    )) else {
        panic!("expected introspection error from subscribe");
    };
    assert_introspection_disabled(&sub, Some((1, 3)));

    // Without the toggle the same document still introspects.
    let open = block_on(execute_document(
        &schema,
        &parsed,
        &ExecutionRequest::new(""),
    ));
    assert!(open.is_ok(), "{}", open.to_json_string());
}
