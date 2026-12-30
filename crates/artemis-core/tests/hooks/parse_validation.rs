//! Regression tests for parse-chain `validated` / `validated_by` attribution
//! (`spec/ParseValidation.tla`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use artemis_core::{
    ExecutionRequest, GraphQLError, Instrumentation, InstrumentationPhases, NextParse,
    NextValidate, ParseContext, ParseResult, Schema, SchemaBuilder, ValidateContext,
    ValidateResult, ValidationCacheability, Value, execute, execute_incremental, subscribe,
};

fn parse_doc(src: &str) -> Arc<artemis_parser::Document> {
    let out = artemis_parser::parse(src);
    assert!(out.is_ok(), "{:?}", out.errors);
    Arc::new(out.document)
}

struct InnerValidated(Arc<artemis_parser::Document>);

impl Instrumentation for InnerValidated {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE
    }
    fn wrap_parse<'a>(&'a self, _ctx: ParseContext<'a>, _next: NextParse<'a>) -> ParseResult {
        ParseResult::Validated(Arc::clone(&self.0))
    }
}

fn test_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                a: String!
                b: String!
                o: O
            }
            type O {
                x: String!
                kid: O
            }
            ",
        )
        .sync_resolver("Query", "a", |_| Ok(Value::from("ok-a")))
        .sync_resolver("Query", "b", |_| Ok(Value::from("ok-b")))
        .sync_resolver("Query", "o", |_| Ok(Value::Null))
        .build()
        .expect("valid schema")
}

/// Trace (`spec/ParseValidation.tla`, `UnvalidatedRunsBuiltInValidation`):
/// Hook 0 delegates to hook 1 which returns `ParseResult::Validated(doc_a)`
/// (latching `validated_by = Some(1)`), and hook 0 then downgrades or
/// replaces it with `ParseResult::Parsed(invalid_doc)`.
/// Built-in validation must still run and reject `invalid_doc`.
#[tokio::test]
async fn outer_downgrade_to_parsed_runs_builtin_validation() {
    struct OuterDowngrade {
        replacement: Option<Arc<artemis_parser::Document>>,
    }
    impl Instrumentation for OuterDowngrade {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            let res = next.run(ctx);
            if let Some(doc) = &self.replacement {
                ParseResult::Parsed(Arc::clone(doc))
            } else {
                match res {
                    ParseResult::Validated(doc) => ParseResult::Parsed(doc),
                    other @ (ParseResult::Parsed(_) | ParseResult::Errors(_)) => other,
                }
            }
        }
    }

    let schema = test_schema();
    let valid_doc = parse_doc("{ a }");
    let invalid_doc = parse_doc("{ doesNotExist }");

    // Case 1: outer replaces inner's validated doc with an unvalidated invalid doc.
    let req = ExecutionRequest::new("{ a }")
        .instrumentation(Arc::new(OuterDowngrade {
            replacement: Some(Arc::clone(&invalid_doc)),
        }))
        .instrumentation(Arc::new(InnerValidated(Arc::clone(&valid_doc))));
    let resp = execute(&schema, req).await;
    assert!(
        !resp.errors.is_empty() && resp.data.is_none(),
        "downgraded replacement doc must fail built-in validation, got {resp:?}"
    );

    // Case 2: outer downgrades `ParseResult::Validated` to `ParseResult::Parsed`
    // on the same Arc returned by inner.
    let req_same = ExecutionRequest::new("{ doesNotExist }")
        .instrumentation(Arc::new(OuterDowngrade { replacement: None }))
        .instrumentation(Arc::new(InnerValidated(Arc::clone(&invalid_doc))));
    let resp_same = execute(&schema, req_same).await;
    assert!(
        !resp_same.errors.is_empty() && resp_same.data.is_none(),
        "same-doc downgrade (`Validated -> Parsed`) must run built-in validation, got {resp_same:?}"
    );

    // Also check `execute_incremental` and `subscribe` entry points.
    let req_inc = ExecutionRequest::new("{ a }")
        .instrumentation(Arc::new(OuterDowngrade {
            replacement: Some(Arc::clone(&invalid_doc)),
        }))
        .instrumentation(Arc::new(InnerValidated(Arc::clone(&valid_doc))));
    let inc_res = execute_incremental(&schema, req_inc).await;
    assert!(
        inc_res.is_err(),
        "execute_incremental must reject downgraded invalid doc"
    );

    let req_sub = ExecutionRequest::new("{ a }")
        .instrumentation(Arc::new(OuterDowngrade {
            replacement: Some(Arc::clone(&invalid_doc)),
        }))
        .instrumentation(Arc::new(InnerValidated(Arc::clone(&valid_doc))));
    let sub_res = subscribe(&schema, req_sub).await;
    assert!(
        sub_res.is_err(),
        "subscribe must reject downgraded invalid doc"
    );
}

/// Trace (`spec/ParseValidation.tla`, `UnvalidatedRunsCycleGuard`):
/// Under `request.validate(false)`, an outer hook downgrades inner's
/// `ParseResult::Validated(valid_doc)` to `ParseResult::Parsed(cyclic_doc)`.
/// `fragment_cycles::cycle_through_field` must NOT be skipped.
#[tokio::test]
async fn outer_downgrade_to_parsed_runs_fragment_cycle_guard_when_unvalidated() {
    struct OuterDowngrade(Arc<artemis_parser::Document>);
    impl Instrumentation for OuterDowngrade {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            let _ = next.run(ctx);
            ParseResult::Parsed(Arc::clone(&self.0))
        }
    }

    let schema = test_schema();
    let valid_doc = parse_doc("{ a }");
    let cyclic_doc = parse_doc("query { o { ...F } } fragment F on O { x kid { ...F } }");

    let req = ExecutionRequest::new("{ a }")
        .validate(false)
        .instrumentation(Arc::new(OuterDowngrade(cyclic_doc)))
        .instrumentation(Arc::new(InnerValidated(valid_doc)));
    let resp = execute(&schema, req).await;
    assert!(
        !resp.errors.is_empty() && resp.data.is_none(),
        "downgraded cyclic fragment under validate(false) must be rejected by cycle guard, got {resp:?}"
    );
}

/// Trace (`spec/ParseValidation.tla`, `AttributedValidatorExact` /
/// `ValidationHookDispatchExact`):
/// Hook 0 delegates to hook 1 (`PerRequest` validate), which returns
/// `ParseResult::Validated(doc_a)`. Hook 0 then swaps it for
/// `ParseResult::Validated(doc_b)`. Attribution must update to hook 0 so
/// hook 0 skips its own `wrap_validate` and hook 1's `PerRequest`
/// `wrap_validate` runs on `doc_b`.
#[tokio::test]
async fn outer_swap_validated_doc_reattributes_validator_and_runs_inner_per_request_validate() {
    struct OuterSwap {
        doc_b: Arc<artemis_parser::Document>,
        validate_calls: AtomicUsize,
    }
    impl Instrumentation for OuterSwap {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            let _inner = next.run(ctx);
            ParseResult::Validated(Arc::clone(&self.doc_b))
        }
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.validate_calls.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    let schema = test_schema();
    let outer = Arc::new(OuterSwap {
        doc_b: parse_doc("{ b }"),
        validate_calls: AtomicUsize::new(0),
    });
    let inner = Arc::new(InnerPerReq {
        doc: parse_doc("{ a }"),
        validate_calls: AtomicUsize::new(0),
    });

    let req = ExecutionRequest::new("{ a }")
        .instrumentation(outer.clone())
        .instrumentation(inner.clone());
    let resp = execute(&schema, req).await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        outer.validate_calls.load(Ordering::SeqCst),
        0,
        "outer supplied doc_b and must be skipped on its own hit"
    );
    assert_eq!(
        inner.validate_calls.load(Ordering::SeqCst),
        1,
        "inner is PerRequest and did NOT supply doc_b, so its wrap_validate must run"
    );
}

/// Trace (`spec/ParseValidation.tla`, `AttributedValidatorExact`):
/// Three-layer chain: hook 2 returns `Validated(doc_a)`, hook 1 downgrades
/// to `Parsed(doc_a)`, hook 0 upgrades back to `Validated(doc_a)`.
/// Attribution must be hook 0, not hook 2.
#[tokio::test]
async fn three_layer_downgrade_then_upgrade_attributes_outer_validator() {
    struct OuterUpgrade {
        validate_calls: AtomicUsize,
    }
    impl Instrumentation for OuterUpgrade {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            match next.run(ctx) {
                ParseResult::Parsed(doc) => ParseResult::Validated(doc),
                other @ (ParseResult::Validated(_) | ParseResult::Errors(_)) => other,
            }
        }
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.validate_calls.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    struct MiddleDowngrade;
    impl Instrumentation for MiddleDowngrade {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            match next.run(ctx) {
                ParseResult::Validated(doc) => ParseResult::Parsed(doc),
                other @ (ParseResult::Parsed(_) | ParseResult::Errors(_)) => other,
            }
        }
    }

    let schema = test_schema();
    let outer = Arc::new(OuterUpgrade {
        validate_calls: AtomicUsize::new(0),
    });
    let inner = Arc::new(InnerPerReq {
        doc: parse_doc("{ a }"),
        validate_calls: AtomicUsize::new(0),
    });

    let req = ExecutionRequest::new("{ a }")
        .instrumentation(outer.clone())
        .instrumentation(Arc::new(MiddleDowngrade))
        .instrumentation(inner.clone());
    let resp = execute(&schema, req).await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        outer.validate_calls.load(Ordering::SeqCst),
        0,
        "outer re-validated after middle downgrade; must skip its own wrap_validate"
    );
    assert_eq!(
        inner.validate_calls.load(Ordering::SeqCst),
        1,
        "inner's earlier attribution was cleared by middle downgrade; its PerRequest validate must run"
    );
}

struct OuterRecover {
    doc: Arc<artemis_parser::Document>,
    mark_validated: bool,
    validate_calls: AtomicUsize,
}
impl Instrumentation for OuterRecover {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
    }
    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        let res = next.run(ctx);
        assert!(res.is_err());
        if self.mark_validated {
            ParseResult::Validated(Arc::clone(&self.doc))
        } else {
            ParseResult::Parsed(Arc::clone(&self.doc))
        }
    }
    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        self.validate_calls.fetch_add(1, Ordering::SeqCst);
        next.run(ctx)
    }
}

struct InnerPerReq {
    doc: Arc<artemis_parser::Document>,
    validate_calls: AtomicUsize,
}
impl Instrumentation for InnerPerReq {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
    }
    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::PerRequest
    }
    fn wrap_parse<'a>(&'a self, _ctx: ParseContext<'a>, _next: NextParse<'a>) -> ParseResult {
        ParseResult::Validated(Arc::clone(&self.doc))
    }
    fn wrap_validate<'a>(
        &'a self,
        ctx: ValidateContext<'a>,
        next: NextValidate<'a>,
    ) -> ValidateResult {
        self.validate_calls.fetch_add(1, Ordering::SeqCst);
        next.run(ctx)
    }
}

/// Trace (`spec/ParseValidation.tla`, `ErrorNeverLatchesValidated`):
/// Inner returns `ParseResult::Errors(...)` (with `ParseResult` as a 3-variant
/// enum, pairing parse errors with `validated: true` is now unrepresentable at
/// compile time), and outer recovers by returning
/// `ParseResult::Parsed(invalid_doc)` (or `ParseResult::Validated(valid_doc)`).
/// The error must NEVER latch `validated_by`.
#[tokio::test]
async fn error_does_not_latch_validation_for_outer_fallback() {
    struct InnerErr {
        validate_calls: AtomicUsize,
    }
    impl Instrumentation for InnerErr {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
        }
        fn validation_cacheability(&self) -> ValidationCacheability {
            ValidationCacheability::PerRequest
        }
        fn wrap_parse<'a>(&'a self, _ctx: ParseContext<'a>, _next: NextParse<'a>) -> ParseResult {
            ParseResult::Errors(vec![GraphQLError::new("boom")])
        }
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.validate_calls.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    let schema = test_schema();

    // Case 1: outer recovers with unvalidated invalid doc -> built-in validation must reject it.
    let inner1 = Arc::new(InnerErr {
        validate_calls: AtomicUsize::new(0),
    });
    let outer1 = Arc::new(OuterRecover {
        doc: parse_doc("{ doesNotExist }"),
        mark_validated: false,
        validate_calls: AtomicUsize::new(0),
    });
    let resp1 = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(outer1.clone())
            .instrumentation(inner1.clone()),
    )
    .await;
    assert!(
        !resp1.errors.is_empty() && resp1.data.is_none(),
        "fallback parsed doc after ParseResult::Errors must fail built-in validation, got {resp1:?}"
    );

    // Case 2: outer recovers with validated valid doc -> attribution must be outer (0), not inner (1).
    let inner2 = Arc::new(InnerErr {
        validate_calls: AtomicUsize::new(0),
    });
    let outer2 = Arc::new(OuterRecover {
        doc: parse_doc("{ a }"),
        mark_validated: true,
        validate_calls: AtomicUsize::new(0),
    });
    let resp2 = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(outer2.clone())
            .instrumentation(inner2.clone()),
    )
    .await;
    assert!(resp2.errors.is_empty(), "{:?}", resp2.errors);
    assert_eq!(
        outer2.validate_calls.load(Ordering::SeqCst),
        0,
        "outer supplied the validated fallback doc and must skip its own wrap_validate"
    );
    assert_eq!(
        inner2.validate_calls.load(Ordering::SeqCst),
        1,
        "inner returned Errors and must NOT be treated as validated_by; its PerRequest validate must run"
    );
}

/// Pass-through invariant (`PersistedApq.tla`): an outer pass-through parse
/// hook returning inner's `ParseResult::Validated(doc)` unchanged MUST
/// preserve `validated_by = Some(inner_idx)` so any `DocumentOnly` validator
/// between outer and inner still runs.
#[tokio::test]
async fn pass_through_preserves_inner_validator_attribution() {
    struct PassThroughParse;
    impl Instrumentation for PassThroughParse {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            next.run(ctx)
        }
    }

    struct MiddleDocOnlyValidator {
        calls: AtomicUsize,
    }
    impl Instrumentation for MiddleDocOnlyValidator {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::VALIDATE
        }
        fn validation_cacheability(&self) -> ValidationCacheability {
            ValidationCacheability::DocumentOnly
        }
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.calls.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    let schema = test_schema();
    let middle = Arc::new(MiddleDocOnlyValidator {
        calls: AtomicUsize::new(0),
    });
    let req = ExecutionRequest::new("{ a }")
        .instrumentation(Arc::new(PassThroughParse))
        .instrumentation(middle.clone())
        .instrumentation(Arc::new(InnerValidated(parse_doc("{ a }"))));
    let resp = execute(&schema, req).await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(
        middle.calls.load(Ordering::SeqCst),
        1,
        "DocumentOnly validator outer to InnerValidated (index 1 < 2) must still run on pass-through"
    );
}

/// Three-layer chain: hook 2 returns `Validated(doc_a)`, hook 1 converts
/// it into `ParseResult::Errors(...)`, and hook 0 recovers with either
/// `ParseResult::Parsed(invalid_doc)` or `ParseResult::Validated(doc_a)`.
/// Hook 1's `Err` must clear hook 2's attribution even when hook 0 recovers
/// with the exact same `Arc<Document>`.
#[tokio::test]
async fn three_layer_error_then_recover_clears_inner_attribution() {
    struct MiddleErr;
    impl Instrumentation for MiddleErr {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            let _ = next.run(ctx);
            ParseResult::Errors(vec![GraphQLError::new("middle failed")])
        }
    }

    let schema = test_schema();
    let doc_a = parse_doc("{ a }");

    // Case 1: outer recovers with unvalidated invalid doc -> built-in validation must reject it.
    let inner1 = Arc::new(InnerPerReq {
        doc: Arc::clone(&doc_a),
        validate_calls: AtomicUsize::new(0),
    });
    let outer1 = Arc::new(OuterRecover {
        doc: parse_doc("{ doesNotExist }"),
        mark_validated: false,
        validate_calls: AtomicUsize::new(0),
    });
    let resp1 = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(outer1.clone())
            .instrumentation(Arc::new(MiddleErr))
            .instrumentation(inner1.clone()),
    )
    .await;
    assert!(
        !resp1.errors.is_empty() && resp1.data.is_none(),
        "recovery to parsed invalid doc after middle Err must fail validation, got {resp1:?}"
    );

    // Case 2: outer recovers with validated `Arc::clone(&doc_a)` -> must attribute to outer (0), not inner (2).
    let inner2 = Arc::new(InnerPerReq {
        doc: Arc::clone(&doc_a),
        validate_calls: AtomicUsize::new(0),
    });
    let outer2 = Arc::new(OuterRecover {
        doc: Arc::clone(&doc_a),
        mark_validated: true,
        validate_calls: AtomicUsize::new(0),
    });
    let resp2 = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(outer2.clone())
            .instrumentation(Arc::new(MiddleErr))
            .instrumentation(inner2.clone()),
    )
    .await;
    assert!(resp2.errors.is_empty(), "{:?}", resp2.errors);
    assert_eq!(outer2.validate_calls.load(Ordering::SeqCst), 0);
    assert_eq!(inner2.validate_calls.load(Ordering::SeqCst), 1);
}

/// Even if an inner hook returned a unique `Arc<Document>` (`strong_count == 1`)
/// and an outer hook mutates it via `Arc::make_mut` while keeping the
/// `ParseResult::Validated` variant, `ParseValidationState`'s `Weak` anchor
/// forces a new `Arc` allocation and re-attributes `validated_by` to the outer
/// hook.
#[tokio::test]
async fn outer_arc_make_mut_on_unique_validated_doc_reattributes_to_outer() {
    struct OuterMutate {
        validate_calls: AtomicUsize,
    }
    impl Instrumentation for OuterMutate {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            let mut res = next.run(ctx);
            if let ParseResult::Validated(doc_arc) = &mut res {
                let doc = Arc::make_mut(doc_arc);
                *doc = artemis_parser::parse("{ b }").document;
            }
            res
        }
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.validate_calls.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    struct InnerUniquePerReq {
        validate_calls: AtomicUsize,
    }
    impl Instrumentation for InnerUniquePerReq {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE.union(InstrumentationPhases::VALIDATE)
        }
        fn validation_cacheability(&self) -> ValidationCacheability {
            ValidationCacheability::PerRequest
        }
        fn wrap_parse<'a>(&'a self, _ctx: ParseContext<'a>, _next: NextParse<'a>) -> ParseResult {
            ParseResult::Validated(Arc::new(artemis_parser::parse("{ a }").document))
        }
        fn wrap_validate<'a>(
            &'a self,
            ctx: ValidateContext<'a>,
            next: NextValidate<'a>,
        ) -> ValidateResult {
            self.validate_calls.fetch_add(1, Ordering::SeqCst);
            next.run(ctx)
        }
    }

    let schema = test_schema();
    let outer = Arc::new(OuterMutate {
        validate_calls: AtomicUsize::new(0),
    });
    let inner = Arc::new(InnerUniquePerReq {
        validate_calls: AtomicUsize::new(0),
    });
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(outer.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(outer.validate_calls.load(Ordering::SeqCst), 0);
    assert_eq!(inner.validate_calls.load(Ordering::SeqCst), 1);
}

/// Trace (`spec/ParseValidation.tla`, `ProbeErrorRecovered` via
/// `DefaultParseErr`): the default parser (not a hook) fails, and the outer
/// hook recovers. A `Parsed` recovery must be validated; a `Validated` one must
/// be attributed to the recovering hook.
#[tokio::test]
async fn outer_recovers_from_default_parser_error() {
    let schema = test_schema();

    // Case 1: recovery with an unvalidated invalid doc -> built-in validation must reject it.
    let outer1 = Arc::new(OuterRecover {
        doc: parse_doc("{ doesNotExist }"),
        mark_validated: false,
        validate_calls: AtomicUsize::new(0),
    });
    let resp1 = execute(
        &schema,
        ExecutionRequest::new("{ syntax error").instrumentation(outer1.clone()),
    )
    .await;
    assert!(
        !resp1.errors.is_empty() && resp1.data.is_none(),
        "parsed recovery from a syntax error must fail built-in validation, got {resp1:?}"
    );
    assert_eq!(outer1.validate_calls.load(Ordering::SeqCst), 1);

    // Case 2: recovery with a validated doc -> attributed to outer, which skips its own hook.
    let outer2 = Arc::new(OuterRecover {
        doc: parse_doc("{ a }"),
        mark_validated: true,
        validate_calls: AtomicUsize::new(0),
    });
    let resp2 = execute(
        &schema,
        ExecutionRequest::new("{ syntax error").instrumentation(outer2.clone()),
    )
    .await;
    assert!(resp2.errors.is_empty(), "{:?}", resp2.errors);
    assert_eq!(outer2.validate_calls.load(Ordering::SeqCst), 0);
}

/// `on_parse_end` sees the errors of the result its own layer returned: the
/// parse errors for `Errors`, and none for `Parsed` or `Validated`, even when
/// an inner layer failed and this one recovered.
#[tokio::test]
async fn on_parse_end_observes_errors_of_own_layer_result() {
    enum Override {
        PassThrough,
        Return(ParseResult),
    }
    struct Observer {
        result: Override,
        seen: std::sync::Mutex<Vec<Vec<String>>>,
    }
    impl Observer {
        fn new(result: Override) -> Arc<Self> {
            Arc::new(Self {
                result,
                seen: std::sync::Mutex::new(Vec::new()),
            })
        }
        fn seen(&self) -> Vec<Vec<String>> {
            self.seen.lock().unwrap().clone()
        }
    }
    impl Instrumentation for Observer {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            let inner = next.run(ctx);
            match &self.result {
                Override::PassThrough => inner,
                Override::Return(result) => result.clone(),
            }
        }
        fn on_parse_end(&self, errors: &[GraphQLError]) {
            self.seen
                .lock()
                .unwrap()
                .push(errors.iter().map(|e| e.message.clone()).collect());
        }
    }

    let schema = test_schema();
    let boom = || ParseResult::Errors(vec![GraphQLError::new("boom")]);

    for recovered in [
        ParseResult::Parsed(parse_doc("{ a }")),
        ParseResult::Validated(parse_doc("{ a }")),
    ] {
        let outer = Observer::new(Override::Return(recovered));
        let middle = Observer::new(Override::PassThrough);
        let inner = Observer::new(Override::Return(boom()));
        let resp = execute(
            &schema,
            ExecutionRequest::new("{ a }")
                .instrumentation(outer.clone())
                .instrumentation(middle.clone())
                .instrumentation(inner.clone()),
        )
        .await;
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(inner.seen(), [["boom"]]);
        assert_eq!(middle.seen(), [["boom"]]);
        assert_eq!(outer.seen(), [Vec::<String>::new()]);
    }
}

struct EmptyErrHook {
    delegate: bool,
    parse_end_seen: std::sync::Mutex<Vec<Vec<String>>>,
}
impl EmptyErrHook {
    fn new(delegate: bool) -> Arc<Self> {
        Arc::new(Self {
            delegate,
            parse_end_seen: std::sync::Mutex::new(Vec::new()),
        })
    }
    fn seen(&self) -> Vec<Vec<String>> {
        self.parse_end_seen.lock().unwrap().clone()
    }
}
impl Instrumentation for EmptyErrHook {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::PARSE
    }
    fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
        if self.delegate {
            let _ = next.run(ctx);
        }
        ParseResult::Errors(Vec::new())
    }
    fn on_parse_end(&self, errors: &[GraphQLError]) {
        self.parse_end_seen
            .lock()
            .unwrap()
            .push(errors.iter().map(|e| e.message.clone()).collect());
    }
}

/// Trace (`spec/ParseValidation.tla`, `ErrorResultAlwaysNonEmpty` /
/// `ProbeEmptyErrorsNormalized`):
/// A hostile `wrap_parse` hook returning `ParseResult::Errors(vec![])` must be
/// normalized by `NextParse::run` before `on_parse_end`, enclosing hooks, and
/// `parse_request` observe it, across `execute`, `execute_incremental`, and
/// `subscribe`.
#[tokio::test]
async fn empty_parse_errors_are_normalized_across_entry_points() {
    struct OuterObserver {
        observed_from_next: std::sync::Mutex<Vec<Vec<String>>>,
        parse_end_seen: std::sync::Mutex<Vec<Vec<String>>>,
    }
    impl OuterObserver {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                observed_from_next: std::sync::Mutex::new(Vec::new()),
                parse_end_seen: std::sync::Mutex::new(Vec::new()),
            })
        }
    }
    impl Instrumentation for OuterObserver {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::PARSE
        }
        fn wrap_parse<'a>(&'a self, ctx: ParseContext<'a>, next: NextParse<'a>) -> ParseResult {
            let res = next.run(ctx);
            self.observed_from_next
                .lock()
                .unwrap()
                .push(res.errors().iter().map(|e| e.message.clone()).collect());
            res
        }
        fn on_parse_end(&self, errors: &[GraphQLError]) {
            self.parse_end_seen
                .lock()
                .unwrap()
                .push(errors.iter().map(|e| e.message.clone()).collect());
        }
    }

    let schema = test_schema();
    let outer = OuterObserver::new();
    let inner = EmptyErrHook::new(false);
    let resp = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(outer.clone())
            .instrumentation(inner.clone()),
    )
    .await;
    assert!(resp.data.is_none());
    assert_eq!(resp.errors.len(), 1);
    assert_eq!(resp.errors[0].message, "parse failed");
    assert_eq!(inner.seen(), [["parse failed"]]);
    assert_eq!(
        *outer.observed_from_next.lock().unwrap(),
        vec![vec!["parse failed".to_owned()]]
    );
    assert_eq!(
        *outer.parse_end_seen.lock().unwrap(),
        vec![vec!["parse failed".to_owned()]]
    );

    let Err(inc_err) = execute_incremental(
        &schema,
        ExecutionRequest::new("{ a }").instrumentation(EmptyErrHook::new(false)),
    )
    .await
    else {
        panic!("execute_incremental must fail on empty ParseResult::Errors");
    };
    assert!(inc_err.data.is_none());
    assert_eq!(inc_err.errors.len(), 1);
    assert_eq!(inc_err.errors[0].message, "parse failed");

    let Err(sub_err) = subscribe(
        &schema,
        ExecutionRequest::new("{ a }").instrumentation(EmptyErrHook::new(false)),
    )
    .await
    else {
        panic!("subscribe must fail on empty ParseResult::Errors");
    };
    assert!(sub_err.data.is_none());
    assert_eq!(sub_err.errors.len(), 1);
    assert_eq!(sub_err.errors[0].message, "parse failed");
}

/// Trace (`spec/ParseValidation.tla`, `ProbeEmptyErrorsRecovered`):
/// Inner returns `Validated(doc_a)`, middle turns it into
/// `ParseResult::Errors(vec![])`, and outer recovers with `Validated(doc_a)`.
/// Middle's normalized error must clear inner's attribution so attribution
/// moves to outer (0), not inner (2).
#[tokio::test]
async fn empty_parse_errors_clear_inner_attribution_before_outer_recovery() {
    let schema = test_schema();
    let doc_a = parse_doc("{ a }");
    let inner_val = Arc::new(InnerPerReq {
        doc: Arc::clone(&doc_a),
        validate_calls: AtomicUsize::new(0),
    });
    let middle_empty = EmptyErrHook::new(true);
    let outer_recover = Arc::new(OuterRecover {
        doc: Arc::clone(&doc_a),
        mark_validated: true,
        validate_calls: AtomicUsize::new(0),
    });
    let resp_rec = execute(
        &schema,
        ExecutionRequest::new("{ a }")
            .instrumentation(outer_recover.clone())
            .instrumentation(middle_empty.clone())
            .instrumentation(inner_val.clone()),
    )
    .await;
    assert!(resp_rec.errors.is_empty(), "{:?}", resp_rec.errors);
    assert_eq!(middle_empty.seen(), [["parse failed"]]);
    assert_eq!(outer_recover.validate_calls.load(Ordering::SeqCst), 0);
    assert_eq!(inner_val.validate_calls.load(Ordering::SeqCst), 1);
}
