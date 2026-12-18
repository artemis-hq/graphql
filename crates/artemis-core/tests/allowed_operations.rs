//! `ExecutionRequest::allowed_operations`: an operation of a type the request
//! does not allow is refused after it is selected and before anything runs,
//! on every entry point and whatever supplied the document.
//!
//! Each test runs a restricted request (no mutations, what `artemis-axum`
//! asks for over GET) down one route and checks that the mutation's
//! resolver never ran and the response is the refusal
//! (`codes::OPERATION_NOT_ALLOWED`, no `data`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{
    ApqConfig, DocumentCache, ExecutionRequest, ExecutionResponse, Instrumentation,
    InstrumentationPhases, NextParse, OperationTypes, ParseContext, ParseResult,
    PersistedOperations, RequestAction, RequestContext, Schema, SchemaBuilder, Value, codes,
    execute, execute_document, execute_incremental, sha256_hex, subscribe, subscription,
};

const BUMP: &str = "mutation { bump }";
const NO_MUTATIONS: OperationTypes = OperationTypes::ALL.without(OperationTypes::MUTATION);

fn block_on<F: std::future::Future>(fut: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("tokio runtime")
        .block_on(fut)
}

/// A schema whose only mutation counts how often it ran.
fn schema(bumps: &Arc<AtomicUsize>) -> Schema {
    let bumps = Arc::clone(bumps);
    SchemaBuilder::new()
        .add_sdl(
            "type Query { hello: String! } type Mutation { bump: Int! } \
             type Subscription { ticks: Int! }",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "hello", |_| Ok(Value::from("hi")))
        .sync_resolver("Mutation", "bump", move |_| {
            let n = bumps.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(Value::Int(i64::try_from(n).unwrap()))
        })
        .sync_subscription("Subscription", "ticks", |_| {
            Ok(subscription::event_stream(subscription::iter([
                Ok(Value::Int(0)),
                Ok(Value::Int(1)),
            ])))
        })
        .build()
        .expect("valid schema")
}

fn restricted(query: &str) -> ExecutionRequest {
    ExecutionRequest::new(query).allowed_operations(NO_MUTATIONS)
}

#[track_caller]
fn assert_refused(response: &ExecutionResponse) {
    assert!(response.data.is_none(), "{}", response.to_json_string());
    assert_eq!(response.errors.len(), 1, "{}", response.to_json_string());
    assert_eq!(
        response.errors[0]
            .extensions
            .get("code")
            .and_then(Value::as_str),
        Some(codes::OPERATION_NOT_ALLOWED),
        "{}",
        response.to_json_string()
    );
    assert_eq!(
        response.errors[0].message,
        "This request may not run a mutation operation."
    );
}

#[track_caller]
fn assert_ran(response: &ExecutionResponse) {
    assert!(
        response.errors.is_empty() && response.data.is_some(),
        "{}",
        response.to_json_string()
    );
}

#[test]
fn the_default_allows_every_operation_type() {
    assert_eq!(
        ExecutionRequest::new("").allowed_operations,
        OperationTypes::ALL
    );
    assert_eq!(OperationTypes::default(), OperationTypes::ALL);
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    assert_ran(&block_on(execute(&schema, ExecutionRequest::new(BUMP))));
    assert_eq!(bumps.load(Ordering::SeqCst), 1);
}

/// `execute` on the uninstrumented path, with validation on and off.
#[test]
fn execute_refuses_a_mutation_validated_or_not() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    assert_refused(&block_on(execute(&schema, restricted(BUMP))));
    assert_refused(&block_on(execute(
        &schema,
        restricted(BUMP).validate(false),
    )));
    assert_refused(&block_on(execute(
        &schema,
        restricted(BUMP).validate(false).max_depth(None),
    )));
    assert_ran(&block_on(execute(&schema, restricted("{ hello }"))));
    assert_eq!(bumps.load(Ordering::SeqCst), 0);
}

/// The operation is the one selection picks: by `operationName`, or the
/// only one. A document that selects nothing fails selection (after
/// validation), and nothing runs either way.
#[test]
fn the_selected_operation_is_the_one_checked() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    let doc = "query Q { hello } mutation M { bump }";
    assert_ran(&block_on(execute(
        &schema,
        restricted(doc).operation_name("Q"),
    )));
    assert_refused(&block_on(execute(
        &schema,
        restricted(doc).operation_name("M"),
    )));
    let ambiguous = block_on(execute(&schema, restricted(doc)));
    assert!(ambiguous.data.is_none());
    assert_ne!(
        ambiguous.errors[0]
            .extensions
            .get("code")
            .and_then(Value::as_str),
        Some(codes::OPERATION_NOT_ALLOWED)
    );
    let unknown = block_on(execute(&schema, restricted(doc).operation_name("X")));
    assert!(unknown.data.is_none());
    assert_eq!(bumps.load(Ordering::SeqCst), 0);
}

/// The refusal comes before validation: an invalid mutation is refused,
/// not reported as invalid (the transport's own GET check does not
/// validate either).
#[test]
fn the_refusal_comes_before_validation() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    assert_refused(&block_on(execute(&schema, restricted("mutation { nope }"))));
}

/// A parse cache: the document cached (and validated) by an unrestricted
/// request is refused when a restricted one hits it (`ParseValidateOnly`
/// with `validated_by`).
#[test]
fn a_document_cache_hit_is_refused() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    let cache: Arc<dyn Instrumentation> = Arc::new(DocumentCache::new());
    let with_cache = |r: ExecutionRequest| r.instrumentation(Arc::clone(&cache));
    assert_ran(&block_on(execute(
        &schema,
        with_cache(ExecutionRequest::new(BUMP)),
    )));
    assert_refused(&block_on(execute(&schema, with_cache(restricted(BUMP)))));
    assert_refused(&block_on(execute(
        &schema,
        with_cache(restricted(BUMP).validate(false)),
    )));
    assert_eq!(bumps.load(Ordering::SeqCst), 1);
}

/// A `REQUEST` hook that resolves the document itself (`set_query`), the
/// shape of a custom persisted-operation resolver (O-2 in
/// `crates/artemis-axum/spec/README.md`).
struct Resolver;
impl Instrumentation for Resolver {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }
    fn on_request_start(&self, ctx: &mut RequestContext<'_>) -> RequestAction {
        if ctx.document_id() == Some("bump-op") {
            ctx.set_query(BUMP);
        }
        RequestAction::Continue
    }
}

#[test]
fn a_document_a_request_hook_substitutes_is_refused() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    let request = |allowed| {
        ExecutionRequest::new("")
            .document_id("bump-op")
            .allowed_operations(allowed)
            .instrumentation(Arc::new(Resolver))
    };
    assert_refused(&block_on(execute(&schema, request(NO_MUTATIONS))));
    assert_ran(&block_on(execute(&schema, request(OperationTypes::ALL))));
    assert_eq!(bumps.load(Ordering::SeqCst), 1);
}

/// A parse hook that supplies a pre-validated document whatever the
/// source says.
struct Supplier(Arc<artemis_parser::Document>);
impl Instrumentation for Supplier {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE
    }
    fn wrap_parse<'a>(&'a self, _ctx: ParseContext<'a>, _next: NextParse<'a>) -> ParseResult {
        ParseResult::validated(Arc::clone(&self.0))
    }
}

#[test]
fn a_pre_validated_document_a_parse_hook_supplies_is_refused() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    let doc = Arc::new(artemis_parser::parse(BUMP).into_result().expect("parses"));
    let supplier: Arc<dyn Instrumentation> = Arc::new(Supplier(doc));
    for validate in [true, false] {
        let request = restricted("{ hello }")
            .validate(validate)
            .instrumentation(Arc::clone(&supplier));
        assert_refused(&block_on(execute(&schema, request)));
    }
    assert_eq!(bumps.load(Ordering::SeqCst), 0);
}

/// `execute_document`, uninstrumented and with a hook in each of its
/// branches (a `REQUEST` hook that stays: `Instrumented`; a `PARSE`-only
/// hook: no request hooks).
#[test]
fn execute_document_refuses_a_mutation_on_every_branch() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    let doc = artemis_parser::parse(BUMP).into_result().expect("parses");
    let requests = [
        restricted(""),
        restricted("").validate(false),
        restricted("").instrumentation(Arc::new(Resolver)),
        restricted("").instrumentation(Arc::new(DocumentCache::new())),
    ];
    for request in &requests {
        assert_refused(&block_on(execute_document(&schema, &doc, request)));
    }
    assert_ran(&block_on(execute_document(
        &schema,
        &doc,
        &ExecutionRequest::new(""),
    )));
    assert_eq!(bumps.load(Ordering::SeqCst), 1);
}

/// `subscribe` refuses the mutation (a request error, no stream) and still
/// runs a subscription: a restricted request without mutations is what a
/// GET over SSE sends.
#[test]
fn subscribe_refuses_a_mutation_and_runs_a_subscription() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    let Err(response) = block_on(subscribe(&schema, restricted(BUMP))) else {
        panic!("a refused mutation is a request error");
    };
    assert_refused(&response);
    let Err(response) = block_on(subscribe(
        &schema,
        restricted(BUMP).instrumentation(Arc::new(Resolver)),
    )) else {
        panic!("a refused mutation is a request error");
    };
    assert_refused(&response);
    let events = block_on(async {
        let mut stream = subscribe(&schema, restricted("subscription { ticks }"))
            .await
            .expect("a subscription is allowed");
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event.to_json_string());
        }
        events
    });
    assert_eq!(
        events,
        [r#"{"data":{"ticks":0}}"#, r#"{"data":{"ticks":1}}"#]
    );
    // A query-only request refuses the subscription too.
    let Err(response) = block_on(subscribe(
        &schema,
        ExecutionRequest::new("subscription { ticks }").allowed_operations(OperationTypes::QUERY),
    )) else {
        panic!("a refused subscription is a request error");
    };
    assert_eq!(
        response.errors[0].message,
        "This request may not run a subscription operation."
    );
    assert_eq!(bumps.load(Ordering::SeqCst), 0);
}

#[test]
fn execute_incremental_refuses_a_mutation() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    for request in [
        restricted(BUMP),
        restricted("mutation { ... @defer { bump } }"),
        restricted(BUMP).instrumentation(Arc::new(Resolver)),
    ] {
        let Err(response) = block_on(execute_incremental(&schema, request)) else {
            panic!("a refused mutation is a request error");
        };
        assert_refused(&response);
    }
    assert!(block_on(execute_incremental(&schema, restricted("{ hello }"))).is_ok());
    assert_eq!(bumps.load(Ordering::SeqCst), 0);
}

/// An APQ registration of a refused mutation does not happen: the refusal
/// comes before validation, and `PersistedOperations` registers in its
/// validate hook. A later hash-only request does not find the hash.
#[test]
fn a_refused_request_registers_nothing() {
    let bumps = Arc::new(AtomicUsize::new(0));
    let schema = schema(&bumps);
    let persisted: Arc<dyn Instrumentation> =
        Arc::new(PersistedOperations::apq(ApqConfig::default()));
    let hash = sha256_hex(BUMP.as_bytes());
    let ext = |r: ExecutionRequest| {
        r.extension(
            "persistedQuery",
            Value::object([
                ("version", Value::Int(1)),
                ("sha256Hash", Value::from(hash.as_str())),
            ]),
        )
        .instrumentation(Arc::clone(&persisted))
    };
    assert_refused(&block_on(execute(&schema, ext(restricted(BUMP)))));
    let lookup = block_on(execute(&schema, ext(ExecutionRequest::new(""))));
    assert_eq!(
        lookup.errors[0]
            .extensions
            .get("code")
            .and_then(Value::as_str),
        Some(artemis_core::codes::PERSISTED_QUERY_NOT_FOUND),
        "{}",
        lookup.to_json_string()
    );
    // Registered by an unrestricted request, a hash-only restricted one is
    // refused on the APQ hit.
    assert_ran(&block_on(execute(
        &schema,
        ext(ExecutionRequest::new(BUMP)),
    )));
    assert_refused(&block_on(execute(&schema, ext(restricted("")))));
    assert_eq!(bumps.load(Ordering::SeqCst), 1);
}
