//! Tests for public `ComplexityConfig`, `compute_query_complexity`, and
//! `compute_document_complexity` (static parity, variable resolution,
//! saturation, fragments/cycles, and non-blocking `wrap_execute` warnings).

use std::fmt::Write as _;
use std::time::Duration;

use artemis_core::{
    ComplexityConfig, ExecuteAction, ExecuteContext, ExecutionRequest, Instrumentation,
    InstrumentationPhases, MaxComplexityInstrumentation, NextExecute, OrderedMap, Schema,
    SchemaBuilder, Value, compute_document_complexity, compute_query_complexity, execute,
};
use artemis_parser as ast;

fn parse(src: &str) -> ast::Document {
    let out = ast::parse(src);
    assert!(out.is_ok(), "{:?}", out.errors);
    out.document
}

fn first_operation(doc: &ast::Document) -> &ast::OperationDefinition {
    doc.definitions
        .iter()
        .find_map(|def| match def {
            ast::Definition::Operation(op) => Some(op),
            _ => None,
        })
        .expect("document must contain at least one operation")
}

fn named_operation<'a>(doc: &'a ast::Document, name: &str) -> &'a ast::OperationDefinition {
    doc.definitions
        .iter()
        .find_map(|def| match def {
            ast::Definition::Operation(op)
                if op.name.as_ref().is_some_and(|n| n.as_str() == name) =>
            {
                Some(op)
            }
            _ => None,
        })
        .expect("named operation must exist")
}

fn test_schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(
            r"
            interface Node {
                id: ID!
            }

            union SearchResult = User | Post

            type Query {
                ping: String!
                user: User
                users(first: Int, last: Int, limit: Int): [User!]!
                node: Node
                search: [SearchResult!]!
            }

            type User implements Node {
                id: ID!
                name: String!
                a: User
                b: User
                profile: Profile
                friends(first: Int, last: Int, limit: Int): [User!]!
                posts(first: Int, last: Int, limit: Int): [Post!]!
            }

            type Profile {
                bio: String!
                avatarUrl: String
            }

            type Post {
                id: ID!
                title: String!
                tags: [String!]!
            }
            ",
        )
        .sync_resolver("Query", "ping", |_| Ok(Value::from("pong")))
        .sync_resolver("Query", "users", |ctx| {
            let count = ctx
                .arg_value("first")
                .and_then(Value::as_i64)
                .unwrap_or(2)
                .max(0);
            let mut items = Vec::new();
            for i in 0..count {
                items.push(Value::object([
                    ("id", Value::from(format!("u{i}"))),
                    ("name", Value::from(format!("User {i}"))),
                    ("friends", Value::List(Vec::new())),
                ]));
            }
            Ok(Value::List(items))
        })
        .build()
        .expect("valid schema")
}

fn vars_map<const N: usize>(entries: [(&str, Value); N]) -> OrderedMap<String, Value> {
    let mut map = OrderedMap::with_capacity(N);
    for (k, v) in entries {
        map.insert(k.to_owned(), v);
    }
    map
}

// ===========================================================================
// 1. Static validation parity (`variables: None`)
// ===========================================================================

#[test]
fn static_mode_matches_max_complexity_instrumentation() {
    let schema = test_schema();
    let cfg = ComplexityConfig::default();
    let inst = MaxComplexityInstrumentation::new(usize::MAX);

    let cases = [
        "{ ping }",
        "{ user { id name profile { bio avatarUrl } } }",
        "{ users { id name } }",
        "{ users(first: 4) { id name } }",
        "{ users(last: 3) { id posts(limit: 2) { id title } } }",
        "{ users(first: 0) { id name } }",
        "{ users(first: -5) { id name } }",
        "{ users(first: $n) { id } }",
        "query($n: Int = 5) { users(first: $n) { friends(last: $n) { id } } }",
        "query($n: Int) { users(limit: $n) { id } }",
        "query($skipIt: Boolean = true, $incIt: Boolean = false) { ping @skip(if: true) user @include(if: false) { id } users(first: 2) @skip(if: $skipIt) { id @include(if: $incIt) } }",
    ];

    for query in cases {
        let doc = parse(query);
        let op = first_operation(&doc);
        let expected = inst.measure_document(&schema, &doc);
        let actual_op = compute_query_complexity(&schema, &doc, op, None, &cfg);
        let actual_doc = compute_document_complexity(&schema, &doc, &cfg);
        assert_eq!(actual_op, expected, "query mismatch: {query}");
        assert_eq!(actual_doc, expected, "doc mismatch: {query}");
    }

    // Spot-check exact values for static rules.
    assert_eq!(
        compute_query_complexity(
            &schema,
            &parse("query($n: Int = 5) { users(first: $n) { id } }"),
            first_operation(&parse("query($n: Int = 5) { users(first: $n) { id } }")),
            None,
            &cfg,
        ),
        1 + 100
    );
    // Static mode ignores @skip(if: true) / @include(if: false), matching MaxComplexityInstrumentation.
    let skipped_doc = parse("{ ping @skip(if: true) user @include(if: false) { id } }");
    assert_eq!(
        compute_query_complexity(
            &schema,
            &skipped_doc,
            first_operation(&skipped_doc),
            None,
            &cfg
        ),
        1 + 1 + 1
    );
    assert_eq!(inst.measure_document(&schema, &skipped_doc), 3);
}

#[test]
fn custom_complexity_config_matches_instrumentation_and_floors_variable_multiplier() {
    let schema = test_schema();
    let cfg = ComplexityConfig::new()
        .default_field_cost(3)
        .default_list_multiplier(5)
        .variable_list_multiplier(20);
    let inst = MaxComplexityInstrumentation::new(usize::MAX).with_config(cfg);

    // users has no limit arg -> default_list_multiplier (5):
    // users(3) + 5 * (id(3) + posts(3, no arg -> 5) + 5*5 * title(3))
    // Wait: posts child_mult = 5 * 5 = 25 -> title costs 25 * 3 = 75.
    let doc = parse("{ users { id posts { title } } }");
    let expected = 3 + 5 * (3 + 3 + 5 * 3);
    assert_eq!(inst.measure_document(&schema, &doc), expected);
    assert_eq!(
        compute_query_complexity(&schema, &doc, first_operation(&doc), None, &cfg),
        expected
    );

    // When default_list_multiplier > variable_list_multiplier, unresolved variable uses max(var, default).
    let floored_cfg = ComplexityConfig::new()
        .default_list_multiplier(12)
        .variable_list_multiplier(4);
    let floored_inst = MaxComplexityInstrumentation::new(usize::MAX)
        .list_multiplier(12)
        .with_variable_list_multiplier(4);
    let var_doc = parse("query($n: Int) { users(first: $n) { id } }");
    assert_eq!(floored_inst.measure_document(&schema, &var_doc), 1 + 12);
    assert_eq!(
        compute_query_complexity(
            &schema,
            &var_doc,
            first_operation(&var_doc),
            None,
            &floored_cfg
        ),
        1 + 12
    );
}

#[test]
fn multi_operation_document_complexity_takes_max_across_operations() {
    let schema = test_schema();
    let cfg = ComplexityConfig::default();
    let inst = MaxComplexityInstrumentation::new(usize::MAX);

    let doc = parse(
        r"
        query Cheap { ping }
        query Medium($n: Int = 4) { users(first: $n) { id } }
        query Expensive { users(first: 150) { id name } }
        ",
    );

    let cheap = named_operation(&doc, "Cheap");
    let medium = named_operation(&doc, "Medium");
    let expensive = named_operation(&doc, "Expensive");

    assert_eq!(
        compute_query_complexity(&schema, &doc, cheap, None, &cfg),
        1
    );
    assert_eq!(
        compute_query_complexity(&schema, &doc, medium, None, &cfg),
        101
    );
    assert_eq!(
        compute_query_complexity(&schema, &doc, expensive, None, &cfg),
        301
    );
    assert_eq!(compute_document_complexity(&schema, &doc, &cfg), 301);
    assert_eq!(inst.measure_document(&schema, &doc), 301);
}

// ===========================================================================
// 2. Variable resolution, fallbacks, overflow saturation, and @include/@skip
// ===========================================================================

#[test]
fn runtime_variables_resolve_limit_arguments_and_defaults() {
    let schema = test_schema();
    let cfg = ComplexityConfig::default();

    let doc = parse(
        r"
        query($first: Int, $last: Int = 7, $limit: Int = 0) {
            users(first: $first) {
                friends(last: $last) {
                    posts(limit: $limit) {
                        id
                    }
                }
            }
        }
        ",
    );
    let op = first_operation(&doc);

    // Explicit positive variables: first=3, last=4, limit=2
    // users(1) + 3 * (friends(1) + 4 * (posts(1) + 2 * id(1))) = 1 + 3*(1 + 4*(1 + 2)) = 40
    let vars = vars_map([
        ("first", Value::Int(3)),
        ("last", Value::Int(4)),
        ("limit", Value::Int(2)),
    ]);
    assert_eq!(
        compute_query_complexity(&schema, &doc, op, Some(&vars), &cfg),
        40
    );

    // Absent `$last` falls back to its positive default (7); `$limit` default is 0 (non-positive),
    // so it falls back to `variable_list_multiplier` (100); `$first` has no default -> 100.
    let empty = OrderedMap::new();
    let expected_fallback = 1 + 100 * (1 + 7 * (1 + 100));
    assert_eq!(
        compute_query_complexity(&schema, &doc, op, Some(&empty), &cfg),
        expected_fallback
    );

    // Non-positive, null, and non-integer runtime values fall back to `variable_list_multiplier`
    // and do NOT fall back to variable default if key is explicitly present in `vars`.
    for bad_val in [
        Value::Int(0),
        Value::Int(-3),
        Value::Null,
        Value::String("5".to_owned()),
        Value::Float(5.0),
    ] {
        let single_doc = parse("query($n: Int = 7) { users(first: $n) { id } }");
        let single_op = first_operation(&single_doc);
        let bad_vars = vars_map([("n", bad_val.clone())]);
        assert_eq!(
            compute_query_complexity(&schema, &single_doc, single_op, Some(&bad_vars), &cfg),
            101,
            "expected fallback for {bad_val:?}"
        );
    }

    // Explicit variable overrides positive default.
    let override_doc = parse("query($n: Int = 7) { users(first: $n) { id } }");
    let override_vars = vars_map([("n", Value::Int(2))]);
    assert_eq!(
        compute_query_complexity(
            &schema,
            &override_doc,
            first_operation(&override_doc),
            Some(&override_vars),
            &cfg
        ),
        3
    );
}

#[test]
fn saturating_arithmetic_prevents_overflow_on_huge_limits() {
    let schema = test_schema();
    let cfg = ComplexityConfig::default();

    let doc = parse("query($n: Int) { users(first: $n) { friends(first: $n) { id } } }");
    let op = first_operation(&doc);
    let huge = vars_map([("n", Value::Int(i64::MAX))]);
    assert_eq!(
        compute_query_complexity(&schema, &doc, op, Some(&huge), &cfg),
        usize::MAX
    );

    // Huge integer literal also saturates cleanly.
    let literal_doc =
        parse("{ users(first: 99999999999999999999999999999) { friends(first: 2) { id } } }");
    assert_eq!(
        compute_query_complexity(
            &schema,
            &literal_doc,
            first_operation(&literal_doc),
            Some(&OrderedMap::new()),
            &cfg
        ),
        usize::MAX
    );

    // Huge integer default value on variable definition saturates cleanly.
    let default_doc = parse(
        "query($n: Int = 99999999999999999999999999999) { users(first: $n) { friends(first: 2) { id } } }",
    );
    assert_eq!(
        compute_query_complexity(
            &schema,
            &default_doc,
            first_operation(&default_doc),
            Some(&OrderedMap::new()),
            &cfg
        ),
        usize::MAX
    );
}

#[test]
fn runtime_variables_evaluate_include_and_skip_directives() {
    let schema = test_schema();
    let cfg = ComplexityConfig::default();

    let doc = parse(
        r"
        query($withUsers: Boolean = false, $skipProfile: Boolean!, $n: Int = 5) {
            ping
            users(first: $n) @include(if: $withUsers) {
                id
                profile @skip(if: $skipProfile) {
                    bio
                    avatarUrl
                }
            }
            ... on Query @skip(if: $skipProfile) {
                user {
                    name
                }
            }
        }
        ",
    );
    let op = first_operation(&doc);

    // Default $withUsers = false, $skipProfile = true -> only `ping` (1).
    let v1 = vars_map([("skipProfile", Value::Boolean(true))]);
    assert_eq!(
        compute_query_complexity(&schema, &doc, op, Some(&v1), &cfg),
        1
    );

    // $withUsers = true, $skipProfile = true, $n = 3 -> ping(1) + users(1) + 3*id(3) = 5.
    let v2 = vars_map([
        ("withUsers", Value::Boolean(true)),
        ("skipProfile", Value::Boolean(true)),
        ("n", Value::Int(3)),
    ]);
    assert_eq!(
        compute_query_complexity(&schema, &doc, op, Some(&v2), &cfg),
        5
    );

    // $withUsers = true, $skipProfile = false, $n = 2:
    // ping(1) + users(1) + 2*(id(1) + profile(1) + bio(1) + avatarUrl(1)) + user(1) + name(1)
    // = 1 + 1 + 2*4 + 2 = 12
    let v3 = vars_map([
        ("withUsers", Value::Boolean(true)),
        ("skipProfile", Value::Boolean(false)),
        ("n", Value::Int(2)),
    ]);
    assert_eq!(
        compute_query_complexity(&schema, &doc, op, Some(&v3), &cfg),
        12
    );

    // Combined @include and @skip on the same field + missing/null boolean variable (conservative include).
    let combo_doc = parse(
        r"
        query($a: Boolean, $b: Boolean = true) {
            ping @include(if: true) @skip(if: false)
            a: ping @include(if: true) @skip(if: true)
            b: ping @include(if: false) @skip(if: false)
            c: ping @include(if: $a)
            d: ping @skip(if: $a)
            e: ping @include(if: $b)
        }
        ",
    );
    let combo_op = first_operation(&combo_doc);
    let empty = OrderedMap::new();
    // ping(1) + c(1, $a missing -> included) + d(1, $a missing -> included) + e(1, $b default true -> included) = 4
    assert_eq!(
        compute_query_complexity(&schema, &combo_doc, combo_op, Some(&empty), &cfg),
        4
    );

    // Explicit null for $b does NOT fall back to default `true`; conservatively included.
    let null_b = vars_map([("b", Value::Null)]);
    assert_eq!(
        compute_query_complexity(&schema, &combo_doc, combo_op, Some(&null_b), &cfg),
        4
    );
}

// ===========================================================================
// 3. Fragments, inline fragments, and cyclic fragments
// ===========================================================================

#[test]
fn fragments_inline_fragments_and_spreads_with_variables() {
    let schema = test_schema();
    let cfg = ComplexityConfig::default();

    let doc = parse(
        r"
        query($n: Int, $includePosts: Boolean = true, $includeTags: Boolean = false) {
            users(first: $n) {
                ...UserFields
                ... @include(if: $includePosts) {
                    posts(first: 2) {
                        title
                        tags @include(if: $includeTags)
                    }
                }
            }
            node {
                id
                ... on User {
                    name
                }
            }
            search {
                ... on User { id }
                ... on Post { title }
            }
            ...MissingFragment
        }

        fragment UserFields on User {
            id
            ...ProfilePart
        }

        fragment ProfilePart on User {
            profile {
                bio
            }
        }
        ",
    );
    let op = first_operation(&doc);

    // $n=3, $includePosts=true, $includeTags=false:
    // UserFields = id(1) + profile(1) + bio(1) = 3
    // posts(first:2) = 1 + 2*(title(1)) = 3 (tags skipped)
    // users = 1 + 3*(3 + 3) = 19
    // node = 1 + id(1) + name(1) = 3
    // search = 1 + 1*(id(1) + title(1)) = 3
    // total = 19 + 3 + 3 = 25
    let vars = vars_map([("n", Value::Int(3))]);
    assert_eq!(
        compute_query_complexity(&schema, &doc, op, Some(&vars), &cfg),
        25
    );

    // Skipping ...UserFields spread via directive on the spread itself.
    let spread_dir_doc = parse(
        r"
        query($skipFrag: Boolean!, $n: Int) {
            users(first: $n) {
                id
                ...Extra @skip(if: $skipFrag)
            }
        }
        fragment Extra on User {
            name
            profile { bio }
        }
        ",
    );
    let spread_op = first_operation(&spread_dir_doc);
    let skipped = vars_map([("skipFrag", Value::Boolean(true)), ("n", Value::Int(4))]);
    let kept = vars_map([("skipFrag", Value::Boolean(false)), ("n", Value::Int(4))]);
    assert_eq!(
        compute_query_complexity(&schema, &spread_dir_doc, spread_op, Some(&skipped), &cfg),
        1 + 4
    );
    assert_eq!(
        compute_query_complexity(&schema, &spread_dir_doc, spread_op, Some(&kept), &cfg),
        1 + 4 * (1 + 3)
    );
}

#[test]
fn cyclic_fragments_handle_positive_zero_and_broken_cycles_safely() {
    let schema = test_schema();
    let cfg = ComplexityConfig::default();

    // 1. Self-cycle with positive cost -> saturates to usize::MAX.
    let self_cycle = parse(
        r"
        query { ...Self }
        fragment Self on Query { ping ...Self }
        ",
    );
    let self_op = first_operation(&self_cycle);
    assert_eq!(
        compute_query_complexity(&schema, &self_cycle, self_op, None, &cfg),
        usize::MAX
    );
    assert_eq!(
        compute_query_complexity(
            &schema,
            &self_cycle,
            self_op,
            Some(&OrderedMap::new()),
            &cfg
        ),
        usize::MAX
    );

    // 2. Mutual cycle is order-independent.
    let ab = parse(
        r"
        query { ...A ...B }
        fragment A on Query { users(first: 5) { id } ...B }
        fragment B on Query { ...A }
        ",
    );
    let ba = parse(
        r"
        query { ...B ...A }
        fragment A on Query { users(first: 5) { id } ...B }
        fragment B on Query { ...A }
        ",
    );
    assert_eq!(
        compute_query_complexity(&schema, &ab, first_operation(&ab), None, &cfg),
        usize::MAX
    );
    assert_eq!(
        compute_query_complexity(&schema, &ba, first_operation(&ba), None, &cfg),
        usize::MAX
    );

    // 3. Zero-cost cycle -> 0 (does not panic or overflow).
    let zero_cycle = parse(
        r"
        query { ...A }
        fragment A on Query { ...B }
        fragment B on Query { ...A }
        ",
    );
    assert_eq!(
        compute_query_complexity(
            &schema,
            &zero_cycle,
            first_operation(&zero_cycle),
            None,
            &cfg
        ),
        0
    );

    // 4. Cycle broken at runtime via @skip(if: $breakCycle).
    let conditional_cycle = parse(
        r"
        query($breakCycle: Boolean!) { ...A }
        fragment A on Query { ping ...B }
        fragment B on Query { ...A @skip(if: $breakCycle) }
        ",
    );
    let cond_op = first_operation(&conditional_cycle);
    assert_eq!(
        compute_query_complexity(
            &schema,
            &conditional_cycle,
            cond_op,
            Some(&vars_map([("breakCycle", Value::Boolean(true))])),
            &cfg
        ),
        1
    );
    assert_eq!(
        compute_query_complexity(
            &schema,
            &conditional_cycle,
            cond_op,
            Some(&vars_map([("breakCycle", Value::Boolean(false))])),
            &cfg
        ),
        usize::MAX
    );
}

#[test]
fn deep_cyclic_diamond_fragments_complete_in_linear_time() {
    let mut src = String::from("{ user { ...F0 } }\n");
    for i in 0..40 {
        let next = i + 1;
        if next < 40 {
            writeln!(
                src,
                "fragment F{i} on User {{ a {{ ...F{next} }} b {{ ...F{next} }} }}"
            )
            .unwrap();
        } else {
            writeln!(src, "fragment F{i} on User {{ id ...F0 }}").unwrap();
        }
    }

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let schema = test_schema();
        let doc = parse(&src);
        let op = first_operation(&doc);
        let cost = compute_query_complexity(
            &schema,
            &doc,
            op,
            Some(&OrderedMap::new()),
            &ComplexityConfig::default(),
        );
        let _ = tx.send(cost);
    });

    let cost = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("cyclic diamond must finish quickly");
    assert_eq!(cost, usize::MAX);
}

// ===========================================================================
// 4. Non-blocking `wrap_execute` warning extension example
// ===========================================================================

struct WarningComplexityInstrumentation {
    soft_limit: usize,
    config: ComplexityConfig,
}

impl WarningComplexityInstrumentation {
    const fn new(soft_limit: usize) -> Self {
        Self {
            soft_limit,
            config: ComplexityConfig::new(),
        }
    }
}

impl Instrumentation for WarningComplexityInstrumentation {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::EXECUTE
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        let complexity = compute_query_complexity(
            ctx.info.schema,
            ctx.info.document,
            ctx.info.operation,
            Some(ctx.variables),
            &self.config,
        );
        if complexity <= self.soft_limit {
            return ExecuteAction::Continue(ctx, next);
        }

        let limit = self.soft_limit;
        ExecuteAction::future(async move {
            let mut resp = next.run(ctx).await;
            let warning = Value::object([
                ("code", Value::from("QUERY_COMPLEXITY_WARNING")),
                (
                    "message",
                    Value::from(format!(
                        "Query complexity {complexity} exceeds soft limit of {limit}."
                    )),
                ),
                (
                    "complexity",
                    Value::Int(i64::try_from(complexity).unwrap_or(i64::MAX)),
                ),
                (
                    "limit",
                    Value::Int(i64::try_from(limit).unwrap_or(i64::MAX)),
                ),
            ]);
            match resp.extensions.get_mut("warnings") {
                Some(Value::List(existing)) => existing.push(warning),
                _ => {
                    resp.extensions
                        .insert("warnings".to_owned(), Value::List(vec![warning]));
                }
            }
            resp
        })
    }
}

#[tokio::test]
async fn non_blocking_wrap_execute_attaches_warning_extension_above_soft_limit() {
    let schema = test_schema();
    let inst = std::sync::Arc::new(WarningComplexityInstrumentation::new(10));

    let query = r"
        query GetUsers($n: Int!, $skipDetails: Boolean = false) {
            users(first: $n) {
                id
                name @skip(if: $skipDetails)
            }
        }
    ";

    // Below soft limit: $n = 3, $skipDetails = false -> 1 + 3 * 2 = 7 <= 10.
    // Execution succeeds with no warnings extension attached.
    let low_resp = execute(
        &schema,
        ExecutionRequest::new(query)
            .variable("n", Value::Int(3))
            .instrumentation(std::sync::Arc::clone(&inst) as std::sync::Arc<dyn Instrumentation>),
    )
    .await;
    assert!(low_resp.is_ok(), "{:?}", low_resp.errors);
    assert_eq!(low_resp.errors, []);
    assert!(!low_resp.extensions.contains_key("warnings"));

    // Above soft limit: $n = 6, $skipDetails = false -> 1 + 6 * 2 = 13 > 10.
    // Execution STILL succeeds (non-blocking) and attaches a warning to `extensions.warnings`.
    let high_resp = execute(
        &schema,
        ExecutionRequest::new(query)
            .variable("n", Value::Int(6))
            .instrumentation(std::sync::Arc::clone(&inst) as std::sync::Arc<dyn Instrumentation>),
    )
    .await;
    assert!(high_resp.is_ok(), "{:?}", high_resp.errors);
    assert_eq!(high_resp.errors, []);
    assert_eq!(
        high_resp
            .data
            .as_ref()
            .and_then(|d| d.field("users"))
            .and_then(|f| match f {
                artemis_core::ObjectField::Value(Value::List(l)) => Some(l.len()),
                _ => None,
            }),
        Some(6)
    );
    let warnings = high_resp
        .extensions
        .get("warnings")
        .and_then(Value::as_list)
        .expect("warnings extension must be attached");
    assert_eq!(warnings.len(), 1);
    assert_eq!(
        warnings[0].as_object().and_then(|o| o.get("complexity")),
        Some(&Value::Int(13))
    );
    assert_eq!(
        warnings[0].as_object().and_then(|o| o.get("limit")),
        Some(&Value::Int(10))
    );

    // Same $n = 6, but $skipDetails = true lowers complexity to 1 + 6 * 1 = 7 <= 10 -> no warning.
    let skipped_resp = execute(
        &schema,
        ExecutionRequest::new(query)
            .variable("n", Value::Int(6))
            .variable("skipDetails", Value::Boolean(true))
            .instrumentation(std::sync::Arc::clone(&inst) as std::sync::Arc<dyn Instrumentation>),
    )
    .await;
    assert!(skipped_resp.is_ok(), "{:?}", skipped_resp.errors);
    assert!(!skipped_resp.extensions.contains_key("warnings"));

    // Multi-operation document selects the requested operation for complexity evaluation.
    let multi_op = r"
        query Cheap { ping }
        query Pricey($n: Int = 8) { users(first: $n) { id name } }
    ";
    let cheap_resp = execute(
        &schema,
        ExecutionRequest::new(multi_op)
            .operation_name("Cheap")
            .instrumentation(std::sync::Arc::clone(&inst) as std::sync::Arc<dyn Instrumentation>),
    )
    .await;
    assert!(cheap_resp.is_ok(), "{:?}", cheap_resp.errors);
    assert!(!cheap_resp.extensions.contains_key("warnings"));

    let pricey_resp = execute(
        &schema,
        ExecutionRequest::new(multi_op)
            .operation_name("Pricey")
            .instrumentation(inst),
    )
    .await;
    assert!(pricey_resp.is_ok(), "{:?}", pricey_resp.errors);
    let pricey_warnings = pricey_resp
        .extensions
        .get("warnings")
        .and_then(Value::as_list)
        .expect("Pricey operation must trigger warning");
    assert_eq!(
        pricey_warnings[0]
            .as_object()
            .and_then(|o| o.get("complexity")),
        Some(&Value::Int(17))
    );
}

/// Records the operation name the executor hands to `wrap_execute` through
/// `ExecutionInfo::operation`, along with its complexity under the coerced
/// variables.
#[derive(Default)]
struct OperationRecorder {
    seen: std::sync::Mutex<Vec<(Option<String>, usize)>>,
}

impl Instrumentation for OperationRecorder {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::EXECUTE
    }

    fn wrap_execute<'a>(
        &'a self,
        ctx: ExecuteContext<'a>,
        next: NextExecute<'a>,
    ) -> ExecuteAction<'a> {
        let complexity = compute_query_complexity(
            ctx.info.schema,
            ctx.info.document,
            ctx.info.operation,
            Some(ctx.variables),
            &ComplexityConfig::new(),
        );
        self.seen.lock().unwrap().push((
            ctx.info
                .operation
                .name
                .as_ref()
                .map(|n| n.as_str().to_owned()),
            complexity,
        ));
        ExecuteAction::Continue(ctx, next)
    }
}

#[tokio::test]
async fn execution_info_operation_is_selected_operation_on_incremental_path() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query { ping: String! users(first: Int): [User!]! }
            type User { id: ID! name: String! }
            ",
        )
        .incremental_delivery(true)
        .sync_resolver("Query", "ping", |_| Ok(Value::from("pong")))
        .sync_resolver("Query", "users", |_| {
            Ok(Value::List(vec![Value::object([
                ("id", Value::from("u0")),
                ("name", Value::from("User 0")),
            ])]))
        })
        .build()
        .expect("valid schema");
    let recorder = std::sync::Arc::new(OperationRecorder::default());

    let query = r"
        query First { ping }
        query Second($n: Int!) { ping ... @defer { users(first: $n) { id name } } }
    ";
    let mut stream = artemis_core::execute_incremental(
        &schema,
        ExecutionRequest::new(query)
            .operation_name("Second")
            .variable("n", Value::Int(4))
            .instrumentation(
                std::sync::Arc::clone(&recorder) as std::sync::Arc<dyn Instrumentation>
            ),
    )
    .await
    .expect("incremental stream");
    let drained = tokio::time::timeout(Duration::from_secs(5), async {
        let mut count = 0usize;
        while let Some(payload) = stream.next().await {
            assert_eq!(payload.errors, []);
            count += 1;
        }
        count
    })
    .await
    .expect("incremental stream must finish");
    assert!(drained >= 2, "expected initial + deferred payloads");

    let seen = recorder.seen.lock().unwrap().clone();
    assert!(!seen.is_empty(), "wrap_execute must run");
    // ping (1) + users (1) + 4 * (id + name) = 10, for every execution unit.
    for (name, complexity) in seen {
        assert_eq!(name.as_deref(), Some("Second"));
        assert_eq!(complexity, 10);
    }
}
