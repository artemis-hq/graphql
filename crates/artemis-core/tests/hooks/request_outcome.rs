//! Tests for `ExecutionInfo::resolved_operation_name()` and
//! `RequestEndContext::outcome()` / `operation_name()` / `operation_type()`
//! across `execute`, `execute_document`, `execute_incremental`, and `subscribe`.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use artemis_core::{
    ExecuteAction, ExecuteContext, ExecutionInfo, ExecutionRequest, ExecutionResponse, FieldError,
    GraphQLError, Instrumentation, InstrumentationPhases, MaxDepthInstrumentation, NextExecute,
    NextParse, NextSubscribe, NextValidate, OperationTypes, ParseContext, ParseOptions,
    ParseResult, RequestAction, RequestContext, RequestEndContext, RequestOutcome, Schema,
    SchemaBuilder, SubscribeContext, ValidateContext, ValidateResult, Value, execute,
    execute_document, execute_incremental, subscribe, subscription,
};
use artemis_parser::OperationType;

#[derive(Debug, Clone, PartialEq, Eq)]
enum OwnedOutcome {
    ShortCircuited,
    ParseFailed,
    ValidationFailed,
    PreparationFailed,
    Executed {
        operation_name: Option<String>,
        operation_type: OperationType,
    },
    Subscribed {
        operation_name: Option<String>,
    },
    Cancelled,
}

impl OwnedOutcome {
    fn from_outcome(outcome: RequestOutcome<'_>) -> Self {
        match outcome {
            RequestOutcome::ShortCircuited => Self::ShortCircuited,
            RequestOutcome::ParseFailed => Self::ParseFailed,
            RequestOutcome::ValidationFailed => Self::ValidationFailed,
            RequestOutcome::PreparationFailed => Self::PreparationFailed,
            RequestOutcome::Executed {
                operation_name,
                operation_type,
            } => Self::Executed {
                operation_name: operation_name.map(str::to_owned),
                operation_type,
            },
            RequestOutcome::Subscribed { operation_name } => Self::Subscribed {
                operation_name: operation_name.map(str::to_owned),
            },
            RequestOutcome::Cancelled => Self::Cancelled,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedEnd {
    hook: &'static str,
    outcome: OwnedOutcome,
    helper_name: Option<String>,
    helper_type: Option<OperationType>,
    had_response: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecordedExec {
    raw_name: Option<String>,
    resolved_name: Option<String>,
    op_type: OperationType,
}

#[derive(Default)]
struct Recorder {
    ends: Mutex<Vec<RecordedEnd>>,
    execs: Mutex<Vec<RecordedExec>>,
}

impl Recorder {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn ends(&self) -> Vec<RecordedEnd> {
        self.ends.lock().unwrap().clone()
    }

    fn execs(&self) -> Vec<RecordedExec> {
        self.execs.lock().unwrap().clone()
    }

    fn single_end(&self) -> RecordedEnd {
        let ends = self.ends();
        assert_eq!(ends.len(), 1, "expected exactly 1 request end: {ends:?}");
        ends.into_iter().next().unwrap()
    }
}

impl Instrumentation for Recorder {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST | InstrumentationPhases::EXECUTE
    }

    fn on_request_end(
        &self,
        ctx: &RequestEndContext<'_>,
        response: Option<&mut ExecutionResponse>,
    ) {
        self.ends.lock().unwrap().push(RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::from_outcome(ctx.outcome()),
            helper_name: ctx.operation_name().map(str::to_owned),
            helper_type: ctx.operation_type(),
            had_response: response.is_some(),
        });
    }

    fn on_request_cancelled(&self, ctx: &RequestEndContext<'_>) {
        self.ends.lock().unwrap().push(RecordedEnd {
            hook: "cancelled",
            outcome: OwnedOutcome::from_outcome(ctx.outcome()),
            helper_name: ctx.operation_name().map(str::to_owned),
            helper_type: ctx.operation_type(),
            had_response: false,
        });
    }

    fn on_execute_start(&self, info: &ExecutionInfo<'_>) {
        self.execs.lock().unwrap().push(RecordedExec {
            raw_name: info.operation_name.map(str::to_owned),
            resolved_name: info.resolved_operation_name().map(str::to_owned),
            op_type: info.operation_type,
        });
    }
}

fn test_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                user: String!
                withArg(id: ID!): String!
                nested: Nested!
                boom: String
                slow: String!
                items: [Int!]!
                forever: String!
            }
            type Nested {
                leaf: String!
                child: Nested
            }
            type Mutation {
                save: String!
            }
            type Subscription {
                ticks: Int!
                errStream: Int!
                failSetup: Int!
                hangSetup: Int!
                hangStream: Int!
            }
            ",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "user", |_| Ok(Value::from("alice")))
        .sync_resolver("Query", "withArg", |ctx| {
            let id = ctx.arg_value("id").and_then(Value::as_str).unwrap_or("");
            Ok(Value::from(format!("item:{id}")))
        })
        .sync_resolver("Query", "nested", |_| {
            Ok(Value::object([("leaf", Value::from("ok"))]))
        })
        .sync_resolver("Query", "boom", |_| Err(FieldError::new("resolver boom")))
        .async_resolver("Query", "slow", |_| async {
            tokio::task::yield_now().await;
            Ok(Value::from("later"))
        })
        .sync_resolver("Query", "items", |_| {
            Ok(Value::List(vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(3),
            ]))
        })
        .async_resolver("Query", "forever", |_| async {
            std::future::pending::<()>().await;
            Ok(Value::Null)
        })
        .sync_resolver("Mutation", "save", |_| Ok(Value::from("saved")))
        .sync_subscription("Subscription", "ticks", |_| {
            Ok(subscription::event_stream(subscription::iter([
                Ok(Value::Int(1)),
                Ok(Value::Int(2)),
            ])))
        })
        .sync_subscription("Subscription", "errStream", |_| {
            Ok(subscription::event_stream(subscription::iter([
                Ok(Value::Int(1)),
                Err(FieldError::new("source failure")),
            ])))
        })
        .sync_subscription("Subscription", "failSetup", |_| {
            Err(FieldError::new("subscribe setup boom"))
        })
        .async_subscription("Subscription", "hangSetup", |_| async {
            std::future::pending::<()>().await;
            Err(FieldError::new("unreachable"))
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

// ---------------------------------------------------------------------------
// 1. ExecutionInfo::resolved_operation_name() — all 3 cases across entry points
// ---------------------------------------------------------------------------

#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn resolved_operation_name_covers_all_three_cases_across_entry_points() {
    let schema = test_schema();

    // Case 1: single named operation, request.operation_name is None
    {
        let query = "query GetUser { user }";
        let doc = artemis_parser::parse(query).into_result().unwrap();

        let rec = Recorder::new();
        let resp = execute(
            &schema,
            ExecutionRequest::new(query).instrumentation(rec.clone()),
        )
        .await;
        assert!(resp.is_ok());
        assert_eq!(
            rec.execs(),
            vec![RecordedExec {
                raw_name: None,
                resolved_name: Some("GetUser".into()),
                op_type: OperationType::Query,
            }]
        );

        let rec = Recorder::new();
        let resp = execute_document(
            &schema,
            &doc,
            &ExecutionRequest::new("").instrumentation(rec.clone()),
        )
        .await;
        assert!(resp.is_ok());
        assert_eq!(
            rec.execs(),
            vec![RecordedExec {
                raw_name: None,
                resolved_name: Some("GetUser".into()),
                op_type: OperationType::Query,
            }]
        );

        // Incremental (both initial unit and deferred followup unit)
        let rec = Recorder::new();
        let mut stream = execute_incremental(
            &schema,
            ExecutionRequest::new("query GetUser { user ... @defer { slow } }")
                .instrumentation(rec.clone()),
        )
        .await
        .unwrap();
        while stream.next().await.is_some() {}
        assert_eq!(
            rec.execs(),
            vec![
                RecordedExec {
                    raw_name: None,
                    resolved_name: Some("GetUser".into()),
                    op_type: OperationType::Query,
                },
                RecordedExec {
                    raw_name: None,
                    resolved_name: Some("GetUser".into()),
                    op_type: OperationType::Query,
                },
            ]
        );

        // Subscription per-event execution
        let rec = Recorder::new();
        let mut stream = subscribe(
            &schema,
            ExecutionRequest::new("subscription WatchTicks { ticks }").instrumentation(rec.clone()),
        )
        .await
        .unwrap();
        while stream.next().await.is_some() {}
        assert_eq!(rec.execs().len(), 2);
        for exec in rec.execs() {
            assert_eq!(exec.raw_name, None);
            assert_eq!(exec.resolved_name.as_deref(), Some("WatchTicks"));
            assert_eq!(exec.op_type, OperationType::Subscription);
        }
    }

    // Case 2: anonymous operation `{ user }` -> None
    {
        let query = "{ user }";
        let doc = artemis_parser::parse(query).into_result().unwrap();

        let rec = Recorder::new();
        let resp = execute(
            &schema,
            ExecutionRequest::new(query).instrumentation(rec.clone()),
        )
        .await;
        assert!(resp.is_ok());
        assert_eq!(
            rec.execs(),
            vec![RecordedExec {
                raw_name: None,
                resolved_name: None,
                op_type: OperationType::Query,
            }]
        );

        let rec = Recorder::new();
        let resp = execute_document(
            &schema,
            &doc,
            &ExecutionRequest::new("").instrumentation(rec.clone()),
        )
        .await;
        assert!(resp.is_ok());
        assert_eq!(
            rec.execs(),
            vec![RecordedExec {
                raw_name: None,
                resolved_name: None,
                op_type: OperationType::Query,
            }]
        );
    }

    // Case 3: multi-operation document selecting "B"
    {
        let query = "query A { user } query B { user }";
        let doc = artemis_parser::parse(query).into_result().unwrap();

        let rec = Recorder::new();
        let resp = execute(
            &schema,
            ExecutionRequest::new(query)
                .operation_name("B")
                .instrumentation(rec.clone()),
        )
        .await;
        assert!(resp.is_ok());
        assert_eq!(
            rec.execs(),
            vec![RecordedExec {
                raw_name: Some("B".into()),
                resolved_name: Some("B".into()),
                op_type: OperationType::Query,
            }]
        );

        let rec = Recorder::new();
        let resp = execute_document(
            &schema,
            &doc,
            &ExecutionRequest::new("")
                .operation_name("B")
                .instrumentation(rec.clone()),
        )
        .await;
        assert!(resp.is_ok());
        assert_eq!(
            rec.execs(),
            vec![RecordedExec {
                raw_name: Some("B".into()),
                resolved_name: Some("B".into()),
                op_type: OperationType::Query,
            }]
        );
    }
}

// ---------------------------------------------------------------------------
// 2. RequestOutcome::ShortCircuited
// ---------------------------------------------------------------------------

struct ShortCircuitHook;

impl Instrumentation for ShortCircuitHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        RequestAction::Respond(ExecutionResponse::from_errors(vec![GraphQLError::new(
            "short-circuited",
        )]))
    }
}

#[tokio::test]
async fn outcome_short_circuited_across_all_entry_points() {
    let schema = test_schema();
    let doc = artemis_parser::parse("{ user }").into_result().unwrap();

    // execute
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ user }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(ShortCircuitHook)),
    )
    .await;
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::ShortCircuited,
            helper_name: None,
            helper_type: None,
            had_response: true,
        }
    );

    // execute_document
    let rec = Recorder::new();
    let resp = execute_document(
        &schema,
        &doc,
        &ExecutionRequest::new("")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(ShortCircuitHook)),
    )
    .await;
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(rec.single_end().outcome, OwnedOutcome::ShortCircuited);

    // execute_incremental
    let rec = Recorder::new();
    let res = execute_incremental(
        &schema,
        ExecutionRequest::new("{ user }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(ShortCircuitHook)),
    )
    .await;
    assert!(res.is_err());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::ShortCircuited);

    // subscribe
    let rec = Recorder::new();
    let res = subscribe(
        &schema,
        ExecutionRequest::new("subscription { ticks }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(ShortCircuitHook)),
    )
    .await;
    assert!(res.is_err());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::ShortCircuited);
}

// ---------------------------------------------------------------------------
// 3. RequestOutcome::ParseFailed
// ---------------------------------------------------------------------------

struct FailingParseHook;

impl Instrumentation for FailingParseHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE
    }

    fn wrap_parse<'a>(&'a self, _ctx: ParseContext<'a>, _next: NextParse<'a>) -> ParseResult {
        ParseResult::errors(vec![GraphQLError::new("custom parse failure")])
    }
}

#[tokio::test]
async fn outcome_parse_failed_on_syntax_limit_and_hook_errors() {
    let schema = test_schema();

    // Syntax error across execute, execute_incremental, subscribe
    for entry in ["execute", "execute_incremental", "subscribe"] {
        let rec = Recorder::new();
        let req = ExecutionRequest::new("query Broken { user(").instrumentation(rec.clone());
        match entry {
            "execute" => {
                let resp = execute(&schema, req).await;
                assert!(!resp.is_ok());
            }
            "execute_incremental" => {
                assert!(execute_incremental(&schema, req).await.is_err());
            }
            "subscribe" => {
                assert!(subscribe(&schema, req).await.is_err());
            }
            _ => unreachable!(),
        }
        assert_eq!(
            rec.single_end(),
            RecordedEnd {
                hook: "end",
                outcome: OwnedOutcome::ParseFailed,
                helper_name: None,
                helper_type: None,
                had_response: true,
            },
            "entry={entry}"
        );
    }

    // Token limit exceeded
    let rec = Recorder::new();
    let opts = ParseOptions {
        max_tokens: Some(1),
        ..Default::default()
    };
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ user }")
            .parse_options(opts)
            .instrumentation(rec.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::ParseFailed);

    // Custom wrap_parse error
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ user }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(FailingParseHook)),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::ParseFailed);
}

// ---------------------------------------------------------------------------
// 4. RequestOutcome::ValidationFailed
// ---------------------------------------------------------------------------

struct FailingValidateHook;

impl Instrumentation for FailingValidateHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::VALIDATE
    }

    fn wrap_validate<'a>(
        &'a self,
        _ctx: ValidateContext<'a>,
        _next: NextValidate<'a>,
    ) -> ValidateResult {
        ValidateResult::errors(vec![GraphQLError::new("custom validate failure")])
    }
}

#[tokio::test]
async fn outcome_validation_failed_on_invalid_field_depth_hook_and_cycle() {
    let schema = test_schema();

    // Invalid field across all 4 entry points
    let invalid_query = "query Bad { doesNotExist }";
    let invalid_doc = artemis_parser::parse(invalid_query).into_result().unwrap();
    for entry in [
        "execute",
        "execute_document",
        "execute_incremental",
        "subscribe",
    ] {
        let rec = Recorder::new();
        let req = ExecutionRequest::new(invalid_query).instrumentation(rec.clone());
        match entry {
            "execute" => {
                assert!(!execute(&schema, req).await.is_ok());
            }
            "execute_document" => {
                assert!(!execute_document(&schema, &invalid_doc, &req).await.is_ok());
            }
            "execute_incremental" => {
                assert!(execute_incremental(&schema, req).await.is_err());
            }
            "subscribe" => {
                assert!(subscribe(&schema, req).await.is_err());
            }
            _ => unreachable!(),
        }
        assert_eq!(
            rec.single_end(),
            RecordedEnd {
                hook: "end",
                outcome: OwnedOutcome::ValidationFailed,
                helper_name: None,
                helper_type: None,
                had_response: true,
            },
            "entry={entry}"
        );
    }

    // MaxDepthInstrumentation violation
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("query Deep { nested { leaf } }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(MaxDepthInstrumentation::new(1))),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::ValidationFailed);

    // Built-in ExecutionRequest::max_depth violation
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("query Deep { nested { leaf } }")
            .max_depth(Some(1))
            .instrumentation(rec.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::ValidationFailed);

    // Custom wrap_validate rejection
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ user }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(FailingValidateHook)),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::ValidationFailed);

    // Unvalidated fragment cycle guard (cycle through a field)
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new(
            "query Cyc { nested { ...A } } fragment A on Nested { child { ...A } }",
        )
        .validate(false)
        .instrumentation(rec.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::ValidationFailed);
}

// ---------------------------------------------------------------------------
// 5. RequestOutcome::PreparationFailed
// ---------------------------------------------------------------------------

#[tokio::test]
async fn outcome_preparation_failed_on_selection_guard_variables_and_entry_mismatch() {
    let schema = test_schema();

    // Unknown operationName
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("query A { user }")
            .operation_name("Missing")
            .instrumentation(rec.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::PreparationFailed,
            helper_name: None,
            helper_type: None,
            had_response: true,
        }
    );

    // Ambiguous multi-operation without operationName
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("query A { user } query B { user }").instrumentation(rec.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::PreparationFailed);

    // Disallowed operation type (`allowed_operations`)
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("mutation Save { save }")
            .allowed_operations(OperationTypes::QUERY)
            .instrumentation(rec.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::PreparationFailed);

    // Missing required variable
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("query WithId($id: ID!) { withArg(id: $id) }")
            .instrumentation(rec.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::PreparationFailed);

    // Subscription sent to execute, execute_document, and execute_incremental
    let sub_query = "subscription S { ticks }";
    let sub_doc = artemis_parser::parse(sub_query).into_result().unwrap();

    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new(sub_query).instrumentation(rec.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::PreparationFailed);

    let rec = Recorder::new();
    let resp = execute_document(
        &schema,
        &sub_doc,
        &ExecutionRequest::new("").instrumentation(rec.clone()),
    )
    .await;
    assert!(!resp.is_ok());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::PreparationFailed);

    let rec = Recorder::new();
    let res = execute_incremental(
        &schema,
        ExecutionRequest::new(sub_query).instrumentation(rec.clone()),
    )
    .await;
    assert!(res.is_err());
    assert_eq!(rec.single_end().outcome, OwnedOutcome::PreparationFailed);
}

// ---------------------------------------------------------------------------
// 6. RequestOutcome::Executed (single, incremental, mutation, errors, wrap)
// ---------------------------------------------------------------------------

struct ShortCircuitExecuteHook;

impl Instrumentation for ShortCircuitExecuteHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::EXECUTE
    }

    fn wrap_execute<'a>(
        &'a self,
        _ctx: ExecuteContext<'a>,
        _next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        ExecuteAction::Respond(ExecutionResponse::from_errors(vec![GraphQLError::new(
            "execute short-circuit",
        )]))
    }
}

#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn outcome_executed_for_single_mutation_errors_and_incremental() {
    let schema = test_schema();

    // Named query without request operation_name -> resolved name reported
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("query GetUser { user }").instrumentation(rec.clone()),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Executed {
                operation_name: Some("GetUser".into()),
                operation_type: OperationType::Query,
            },
            helper_name: Some("GetUser".into()),
            helper_type: Some(OperationType::Query),
            had_response: true,
        }
    );

    // Anonymous query on execute_document
    let doc = artemis_parser::parse("{ user }").into_result().unwrap();
    let rec = Recorder::new();
    let resp = execute_document(
        &schema,
        &doc,
        &ExecutionRequest::new("").instrumentation(rec.clone()),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Executed {
                operation_name: None,
                operation_type: OperationType::Query,
            },
            helper_name: None,
            helper_type: Some(OperationType::Query),
            had_response: true,
        }
    );

    // Named mutation
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("mutation SaveIt { save }").instrumentation(rec.clone()),
    )
    .await;
    assert!(resp.is_ok());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Executed {
                operation_name: Some("SaveIt".into()),
                operation_type: OperationType::Mutation,
            },
            helper_name: Some("SaveIt".into()),
            helper_type: Some(OperationType::Mutation),
            had_response: true,
        }
    );

    // Resolver error still reports Executed
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("query Failing { boom }").instrumentation(rec.clone()),
    )
    .await;
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Executed {
                operation_name: Some("Failing".into()),
                operation_type: OperationType::Query,
            },
            helper_name: Some("Failing".into()),
            helper_type: Some(OperationType::Query),
            had_response: true,
        }
    );

    // wrap_execute short-circuit still reports Executed
    let rec = Recorder::new();
    let resp = execute(
        &schema,
        ExecutionRequest::new("query ShortExec { user }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(ShortCircuitExecuteHook)),
    )
    .await;
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(
        rec.single_end().outcome,
        OwnedOutcome::Executed {
            operation_name: Some("ShortExec".into()),
            operation_type: OperationType::Query,
        }
    );

    // Single-response query via execute_incremental (no active @defer/@stream)
    let rec = Recorder::new();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new("query PlainInc { user }").instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    assert!(stream.next().await.is_some());
    assert!(stream.next().await.is_none());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Executed {
                operation_name: Some("PlainInc".into()),
                operation_type: OperationType::Query,
            },
            helper_name: Some("PlainInc".into()),
            helper_type: Some(OperationType::Query),
            had_response: true,
        }
    );

    // Active @defer incremental query (OwnedRequestHooks)
    let rec = Recorder::new();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new("query DeferOp { user ... @defer { slow } }")
            .instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    let mut payloads = 0;
    while stream.next().await.is_some() {
        payloads += 1;
    }
    assert!(payloads >= 2);
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Executed {
                operation_name: Some("DeferOp".into()),
                operation_type: OperationType::Query,
            },
            helper_name: Some("DeferOp".into()),
            helper_type: Some(OperationType::Query),
            had_response: false,
        }
    );

    // Active @stream incremental query
    let rec = Recorder::new();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new("query StreamOp { items @stream(initialCount: 1) }")
            .instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Executed {
                operation_name: Some("StreamOp".into()),
                operation_type: OperationType::Query,
            },
            helper_name: Some("StreamOp".into()),
            helper_type: Some(OperationType::Query),
            had_response: false,
        }
    );

    // Active @defer with resolver error inside deferred fragment
    let rec = Recorder::new();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new("query DeferErr { user ... @defer { boom } }")
            .instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert_eq!(
        rec.single_end().outcome,
        OwnedOutcome::Executed {
            operation_name: Some("DeferErr".into()),
            operation_type: OperationType::Query,
        }
    );

    // Single query and incremental query routed through `subscribe`
    let rec = Recorder::new();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("query QueryViaSub { user }").instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert_eq!(
        rec.single_end().outcome,
        OwnedOutcome::Executed {
            operation_name: Some("QueryViaSub".into()),
            operation_type: OperationType::Query,
        }
    );

    let rec = Recorder::new();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("query DeferViaSub { user ... @defer { slow } }")
            .instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert_eq!(
        rec.single_end().outcome,
        OwnedOutcome::Executed {
            operation_name: Some("DeferViaSub".into()),
            operation_type: OperationType::Query,
        }
    );
}

// ---------------------------------------------------------------------------
// 7. RequestOutcome::Subscribed
// ---------------------------------------------------------------------------

struct FailingWrapSubscribeHook;

impl Instrumentation for FailingWrapSubscribeHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::SUBSCRIBE
    }

    fn wrap_subscribe<'a>(
        &'a self,
        _ctx: SubscribeContext<'a>,
        _next: NextSubscribe<'a>,
    ) -> artemis_core::BoxFuture<'a, Result<artemis_core::EventStream, ExecutionResponse>> {
        Box::pin(async {
            Err(ExecutionResponse::from_errors(vec![GraphQLError::new(
                "wrap_subscribe rejected",
            )]))
        })
    }
}

#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn outcome_subscribed_for_completed_errored_and_failed_setup() {
    let schema = test_schema();

    // Named subscription (request.operation_name = None) completing normally
    let rec = Recorder::new();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription OnTicks { ticks }").instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    let mut count = 0;
    while stream.next().await.is_some() {
        count += 1;
    }
    assert_eq!(count, 2);
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Subscribed {
                operation_name: Some("OnTicks".into()),
            },
            helper_name: Some("OnTicks".into()),
            helper_type: Some(OperationType::Subscription),
            had_response: false,
        }
    );

    // Anonymous subscription completing normally
    let rec = Recorder::new();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription { ticks }").instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Subscribed {
                operation_name: None,
            },
            helper_name: None,
            helper_type: Some(OperationType::Subscription),
            had_response: false,
        }
    );

    // Multi-op subscription selecting "SubB"
    let rec = Recorder::new();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription SubA { ticks } subscription SubB { ticks }")
            .operation_name("SubB")
            .instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert_eq!(
        rec.single_end().outcome,
        OwnedOutcome::Subscribed {
            operation_name: Some("SubB".into()),
        }
    );

    // Subscription ending with a source error
    let rec = Recorder::new();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription ErrSub { errStream }").instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    let first = stream.next().await.unwrap();
    assert!(first.is_ok());
    let second = stream.next().await.unwrap();
    assert!(!second.is_ok());
    assert!(stream.next().await.is_none());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Subscribed {
                operation_name: Some("ErrSub".into()),
            },
            helper_name: Some("ErrSub".into()),
            helper_type: Some(OperationType::Subscription),
            had_response: true,
        }
    );

    // Subscription failing in subscribe resolver setup
    let rec = Recorder::new();
    let res = subscribe(
        &schema,
        ExecutionRequest::new("subscription FailSetup { failSetup }").instrumentation(rec.clone()),
    )
    .await;
    assert!(res.is_err());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Subscribed {
                operation_name: Some("FailSetup".into()),
            },
            helper_name: Some("FailSetup".into()),
            helper_type: Some(OperationType::Subscription),
            had_response: true,
        }
    );

    // Subscription failing in wrap_subscribe
    let rec = Recorder::new();
    let res = subscribe(
        &schema,
        ExecutionRequest::new("subscription WrapSubErr { ticks }")
            .instrumentation(rec.clone())
            .instrumentation(Arc::new(FailingWrapSubscribeHook)),
    )
    .await;
    assert!(res.is_err());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "end",
            outcome: OwnedOutcome::Subscribed {
                operation_name: Some("WrapSubErr".into()),
            },
            helper_name: Some("WrapSubErr".into()),
            helper_type: Some(OperationType::Subscription),
            had_response: true,
        }
    );
}

// ---------------------------------------------------------------------------
// 8. RequestOutcome::Cancelled & hostile sequences
// ---------------------------------------------------------------------------

#[tokio::test]
#[expect(clippy::too_many_lines)]
async fn outcome_cancelled_on_drop_mid_await_stream_close_and_timeout() {
    let schema = test_schema();
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Drop `execute` future mid-.await
    {
        let rec = Recorder::new();
        {
            let mut fut = pin!(execute(
                &schema,
                ExecutionRequest::new("query Hanging { forever }").instrumentation(rec.clone()),
            ));
            assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        }
        assert_eq!(
            rec.single_end(),
            RecordedEnd {
                hook: "cancelled",
                outcome: OwnedOutcome::Cancelled,
                helper_name: None,
                helper_type: None,
                had_response: false,
            }
        );
    }

    // Drop `execute_document` future mid-.await
    {
        let doc = artemis_parser::parse("query HangingDoc { forever }")
            .into_result()
            .unwrap();
        let rec = Recorder::new();
        let req = ExecutionRequest::new("").instrumentation(rec.clone());
        {
            let mut fut = pin!(execute_document(&schema, &doc, &req));
            assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        }
        assert_eq!(rec.single_end().hook, "cancelled");
        assert_eq!(rec.single_end().outcome, OwnedOutcome::Cancelled);
    }

    // Drop incremental `ResponseStream` before first poll
    {
        let rec = Recorder::new();
        let stream = execute_incremental(
            &schema,
            ExecutionRequest::new("query EarlyDrop { user ... @defer { slow } }")
                .instrumentation(rec.clone()),
        )
        .await
        .unwrap();
        drop(stream);
        assert_eq!(rec.single_end().hook, "cancelled");
        assert_eq!(rec.single_end().outcome, OwnedOutcome::Cancelled);
    }

    // Drop incremental `ResponseStream` after initial payload (mid-stream)
    {
        let rec = Recorder::new();
        let mut stream = execute_incremental(
            &schema,
            ExecutionRequest::new("query MidDrop { user ... @defer { forever } }")
                .instrumentation(rec.clone()),
        )
        .await
        .unwrap();
        let initial = stream.next().await.expect("initial payload");
        assert!(initial.data.is_some());
        drop(stream);
        assert_eq!(rec.single_end().hook, "cancelled");
        assert_eq!(rec.single_end().outcome, OwnedOutcome::Cancelled);
    }

    // Drop `subscribe` setup future mid-.await
    {
        let rec = Recorder::new();
        {
            let mut fut = pin!(subscribe(
                &schema,
                ExecutionRequest::new("subscription HangSetup { hangSetup }")
                    .instrumentation(rec.clone()),
            ));
            assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
        }
        assert_eq!(rec.single_end().hook, "cancelled");
        assert_eq!(rec.single_end().outcome, OwnedOutcome::Cancelled);
    }

    // Close / drop active subscription `ResponseStream` before completion
    {
        let rec = Recorder::new();
        let mut stream = subscribe(
            &schema,
            ExecutionRequest::new("subscription HangStream { hangStream }")
                .instrumentation(rec.clone()),
        )
        .await
        .unwrap();
        stream.close();
        assert_eq!(rec.single_end().hook, "cancelled");
        assert_eq!(rec.single_end().outcome, OwnedOutcome::Cancelled);
        // Dropping after close must not double-close.
        drop(stream);
        assert_eq!(rec.ends().len(), 1);
    }

    // Request timeout triggers on_request_cancelled with Cancelled
    {
        let rec = Recorder::new();
        let resp = execute(
            &schema,
            ExecutionRequest::new("query TimedOut { forever }")
                .timeout(Some(Duration::from_millis(20)))
                .instrumentation(rec.clone()),
        )
        .await;
        assert!(!resp.is_ok());
        assert_eq!(rec.single_end().hook, "cancelled");
        assert_eq!(rec.single_end().outcome, OwnedOutcome::Cancelled);
    }
}

struct PanickingRequestHook {
    panic_on_start: bool,
    panic_on_end: bool,
}

impl Instrumentation for PanickingRequestHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::REQUEST
    }

    fn on_request_start(&self, _ctx: &mut RequestContext<'_>) -> RequestAction {
        assert!(!self.panic_on_start, "boom in on_request_start");
        RequestAction::Continue
    }

    fn on_request_end(
        &self,
        _ctx: &RequestEndContext<'_>,
        _response: Option<&mut ExecutionResponse>,
    ) {
        assert!(!self.panic_on_end, "boom in on_request_end");
    }
}

#[test]
fn hostile_panicking_inner_hook_cancels_outer_with_cancelled_outcome() {
    let schema = test_schema();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    // Inner panics in on_request_end: outer receives on_request_cancelled with Cancelled
    let rec = Recorder::new();
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(execute(
            &schema,
            ExecutionRequest::new("query BoomEnd { user }")
                .instrumentation(rec.clone())
                .instrumentation(Arc::new(PanickingRequestHook {
                    panic_on_start: false,
                    panic_on_end: true,
                })),
        ))
    }));
    assert!(res.is_err());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "cancelled",
            outcome: OwnedOutcome::Cancelled,
            helper_name: None,
            helper_type: None,
            had_response: false,
        }
    );

    // Inner panics in on_request_start: outer receives on_request_cancelled with Cancelled
    let rec = Recorder::new();
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(execute(
            &schema,
            ExecutionRequest::new("query BoomStart { user }")
                .instrumentation(rec.clone())
                .instrumentation(Arc::new(PanickingRequestHook {
                    panic_on_start: true,
                    panic_on_end: false,
                })),
        ))
    }));
    assert!(res.is_err());
    assert_eq!(
        rec.single_end(),
        RecordedEnd {
            hook: "cancelled",
            outcome: OwnedOutcome::Cancelled,
            helper_name: None,
            helper_type: None,
            had_response: false,
        }
    );
}

/// Streaming responses close their request hooks from an owned guard
/// (`OwnedRequestHooks` for incremental delivery, the subscription's
/// `SubInstrumentation`): an inner `on_request_end` panic still cancels the
/// outer hook exactly once, and the stream's later drop (during unwind) must
/// not close it again.
#[test]
fn hostile_panicking_inner_hook_on_streaming_close_cancels_outer_once() {
    let schema = test_schema();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let panicking = || {
        Arc::new(PanickingRequestHook {
            panic_on_start: false,
            panic_on_end: true,
        })
    };
    let cancelled_once = |rec: &Recorder| {
        assert_eq!(
            rec.ends(),
            vec![RecordedEnd {
                hook: "cancelled",
                outcome: OwnedOutcome::Cancelled,
                helper_name: None,
                helper_type: None,
                had_response: false,
            }]
        );
    };

    // Incremental (`@defer`) stream completing normally.
    let rec = Recorder::new();
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(async {
            let mut stream = execute_incremental(
                &schema,
                ExecutionRequest::new("query BoomDefer { user ... @defer { slow } }")
                    .instrumentation(rec.clone())
                    .instrumentation(panicking()),
            )
            .await
            .unwrap();
            while stream.next().await.is_some() {}
        });
    }));
    assert!(res.is_err());
    cancelled_once(&rec);

    // Subscription whose source stream completes.
    let rec = Recorder::new();
    let res = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(async {
            let mut stream = subscribe(
                &schema,
                ExecutionRequest::new("subscription BoomTicks { ticks }")
                    .instrumentation(rec.clone())
                    .instrumentation(panicking()),
            )
            .await
            .unwrap();
            while stream.next().await.is_some() {}
        });
    }));
    assert!(res.is_err());
    cancelled_once(&rec);
}

/// A streaming response that already finished (`on_request_end` ran) must
/// not run `on_request_cancelled` when it is dropped or closed afterwards.
#[tokio::test]
async fn hostile_finish_then_drop_streaming_response_closes_once() {
    let schema = test_schema();

    let rec = Recorder::new();
    let mut stream = execute_incremental(
        &schema,
        ExecutionRequest::new("query DoneDefer { user ... @defer { slow } }")
            .instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    assert!(stream.next().await.is_none());
    drop(stream);
    assert_eq!(
        rec.single_end().outcome,
        OwnedOutcome::Executed {
            operation_name: Some("DoneDefer".to_owned()),
            operation_type: OperationType::Query,
        }
    );

    let rec = Recorder::new();
    let mut stream = subscribe(
        &schema,
        ExecutionRequest::new("subscription DoneTicks { ticks }").instrumentation(rec.clone()),
    )
    .await
    .unwrap();
    while stream.next().await.is_some() {}
    stream.close();
    drop(stream);
    assert_eq!(
        rec.single_end().outcome,
        OwnedOutcome::Subscribed {
            operation_name: Some("DoneTicks".to_owned()),
        }
    );
}
