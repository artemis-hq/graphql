//! Differential tests: the compiled subscription plan (`sub_plan.rs`) against
//! the general executor.
//!
//! `subscribe` runs a "resolver-free" subscription selection through a
//! `CompiledSubPlan` that completes each event inline, beside the executor's
//! own value completion. These tests run the same request through both paths
//! (the test-support `SubscriptionPlanProbe` forces the executor for the
//! second run, and reports which path the first run took) and require
//! identical responses for every event: `data`, every error's message,
//! locations, path and extensions, response extensions, key order, and the
//! exact `Value` variants (`Int` vs `Float`, `String` vs `Enum`).
//!
//! Three sources of cases:
//! - the eligible subscriptions of `tests/subscription.rs` and the graphql-js
//!   `subscribe-test` ports in `tests/graphql_subscription.rs`, re-expressed
//!   as (schema, query, events);
//! - a hand-written matrix of what value completion must get right;
//! - a seeded random generator of schemas, selections and (often malformed)
//!   events. `ARTEMIS_SUB_DIFF_SEED` and `ARTEMIS_SUB_DIFF_CASES` override the
//!   seed and case count; a mismatch prints the case seed (rerun it alone
//!   with `ARTEMIS_SUB_DIFF_SEED=<seed> ARTEMIS_SUB_DIFF_CASES=1`) and a
//!   reproduction shrunk to one event.

const FORCE_EXECUTOR: bool = false;

mod support;

use std::fmt::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;

use artemis_core::subscription::__private::SubscriptionPlanProbe;
use artemis_core::{
    EventContext, EventScope, ExecutionInfo, ExecutionRequest, ExecutionResponse, FieldError,
    FieldInstrumentationContext, Instrumentation, OrderedMap, RequestData, ScalarCoercer, Schema,
    SchemaBuilder, Value, subscribe, subscription,
};

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

/// An event that the source yields as an error instead (ending the stream).
const SOURCE_ERROR: &str = "<source error>";

/// The events the subscribe resolver of every root field emits, carried in
/// the request's data so one schema serves every run.
struct Events(Vec<Value>);

/// `scalar Upper`: serializes strings upper-cased, rejects everything else
/// with an error carrying extensions.
struct UpperCoercer;

impl ScalarCoercer for UpperCoercer {
    fn serialize(&self, value: &Value) -> Result<Value, FieldError> {
        match value {
            Value::String(s) => Ok(Value::String(s.to_uppercase())),
            other => Err(FieldError::new(format!("Upper cannot represent {other}"))
                .with_extension("code", Value::from("BAD_UPPER"))),
        }
    }

    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        Ok(value.clone())
    }
}

const INCREMENTAL_MARKER: &str = "# incremental delivery";

fn build_schema(sdl: &str) -> Schema {
    // A schema whose SDL carries this marker enables `@defer` / `@stream`.
    let incremental = sdl.contains(INCREMENTAL_MARKER);
    let names: Vec<String> = SchemaBuilder::new()
        .add_sdl(sdl)
        .incremental_delivery(incremental)
        .build()
        .unwrap_or_else(|e| panic!("invalid test schema: {e:?}\n{sdl}"))
        .subscription_type()
        .map(|t| t.fields.keys().cloned().collect())
        .unwrap_or_default();
    let mut builder = SchemaBuilder::new()
        .add_sdl(sdl)
        .incremental_delivery(incremental);
    if sdl.contains("scalar Upper") {
        builder = builder.scalar_coercer("Upper", UpperCoercer);
    }
    for name in names {
        builder = builder.sync_subscription("Subscription", name, |ctx| {
            let events = ctx
                .data
                .get::<Events>()
                .map(|e| e.0.clone())
                .unwrap_or_default();
            Ok(subscription::event_stream(subscription::iter(
                events.into_iter().map(|e| match e {
                    Value::String(s) if s == SOURCE_ERROR => Err(FieldError::new("source failed")
                        .with_extension("code", Value::from("SOURCE"))),
                    e => Ok(e),
                }),
            )))
        });
    }
    builder.build().expect("schema with resolvers")
}

fn render(r: &ExecutionResponse) -> String {
    format!(
        "{}\n    data={:?}\n    errors={:?}\n    extensions={:?}",
        r.to_json_string(),
        r.data,
        r.errors,
        r.extensions
    )
}

#[derive(Debug, PartialEq)]
struct Outcome {
    /// `Some(true)`: the compiled plan ran the events.
    compiled: Option<bool>,
    /// Rendered responses, or the rendered request error.
    responses: Result<Vec<String>, String>,
}

async fn run_request(
    schema: &Schema,
    query: &str,
    variables: &OrderedMap<String, Value>,
    events: &[Value],
    force_dynamic: bool,
    validate: bool,
) -> Outcome {
    let probe = Arc::new(if force_dynamic {
        SubscriptionPlanProbe::force_dynamic()
    } else {
        SubscriptionPlanProbe::observe()
    });
    let mut request = ExecutionRequest::new(query).variables(variables.clone());
    request.validate = validate;
    request.data.insert(Events(events.to_vec()));
    request.data.insert_arc(Arc::clone(&probe));
    let responses = match subscribe(schema, request).await {
        Ok(mut stream) => {
            let mut out = Vec::new();
            while let Some(response) = stream.next().await {
                out.push(render(&response));
            }
            Ok(out)
        }
        Err(response) => Err(render(&response)),
    };
    Outcome {
        compiled: probe.compiled(),
        responses,
    }
}

/// Run both paths; `Err` describes the first difference.
async fn differential(
    schema: &Schema,
    query: &str,
    variables: &OrderedMap<String, Value>,
    events: &[Value],
) -> Result<bool, String> {
    differential_with(schema, query, variables, events, true).await
}

async fn differential_with(
    schema: &Schema,
    query: &str,
    variables: &OrderedMap<String, Value>,
    events: &[Value],
    validate: bool,
) -> Result<bool, String> {
    let fast = run_request(schema, query, variables, events, false, validate).await;
    let slow = run_request(schema, query, variables, events, true, validate).await;
    if slow.compiled == Some(true) {
        return Err("the forced run used the compiled plan".into());
    }
    match (&fast.responses, &slow.responses) {
        (Ok(a), Ok(b)) => {
            if a.len() != b.len() {
                return Err(format!(
                    "{} responses (compiled={:?}) vs {} (executor)",
                    a.len(),
                    fast.compiled,
                    b.len()
                ));
            }
            for (i, (x, y)) in a.iter().zip(b).enumerate() {
                if x != y {
                    return Err(format!(
                        "event #{i} differs (compiled={:?})\n  event:    {}\n  plan:     {x}\n  executor: {y}",
                        fast.compiled,
                        events.get(i).map_or_else(String::new, |e| format!("{e:?}")),
                    ));
                }
            }
        }
        (a, b) if a != b => {
            return Err(format!(
                "subscribe outcome differs (compiled={:?})\n  plan:     {a:?}\n  executor: {b:?}",
                fast.compiled
            ));
        }
        _ => {}
    }
    Ok(fast.compiled == Some(true))
}

fn vars(pairs: &[(&str, Value)]) -> OrderedMap<String, Value> {
    let mut m = OrderedMap::new();
    for (k, v) in pairs {
        m.insert((*k).to_owned(), v.clone());
    }
    m
}

fn json(s: &str) -> Value {
    Value::from_json(s).unwrap_or_else(|e| panic!("bad test JSON {s}: {e:?}"))
}

/// Assert both paths agree and that `subscribe` chose the compiled plan
/// exactly when `expect_compiled` says so.
async fn check_with(
    sdl: &str,
    query: &str,
    variables: &OrderedMap<String, Value>,
    events: &[Value],
    expect_compiled: bool,
) {
    let schema = build_schema(sdl);
    match differential(&schema, query, variables, events).await {
        Ok(compiled) => assert_eq!(
            compiled, expect_compiled,
            "path choice for {query}: compiled={compiled}"
        ),
        Err(diff) => panic!("{query}\n{diff}"),
    }
}

async fn check(sdl: &str, query: &str, events: &[&str]) {
    let events: Vec<Value> = events.iter().map(|e| json(e)).collect();
    check_with(sdl, query, &OrderedMap::new(), &events, true).await;
}

// ---------------------------------------------------------------------------
// (a) Eligible cases of the existing subscription suites
// ---------------------------------------------------------------------------

/// `tests/subscription.rs` cases whose selections are resolver-free
/// (`Tick.label` has a resolver there; selections using it are the dynamic
/// path's business and are not re-run here).
#[tokio::test]
async fn existing_core_subscription_cases() {
    const SDL: &str = r##"
        type Query { hello: String }
        type Tick { n: Int! label(prefix: String = "#"): String doubled: Int }
        type Subscription {
            tick(from: Int = 0, step: Int!): Tick!
            maybeTick: Tick
            count: Int!
        }
    "##;
    // null_propagation_is_per_event
    check(
        SDL,
        "subscription { tick(step: 1) { n } }",
        &[r#"{"n":null}"#, r#"{"n":2}"#, "null", r#"{"n":4}"#],
    )
    .await;
    // nullable root field
    check(
        SDL,
        "subscription { maybeTick { n } }",
        &[r#"{"n":null}"#, "null", r#"{"n":3}"#],
    )
    .await;
    // leaf root field, including result coercion errors
    check(
        SDL,
        "subscription { count }",
        &["1", "null", r#""x""#, "4294967296", "2.0", "2.5"],
    )
    .await;
    // variables, fragments, aliases
    check_with(
        SDL,
        "subscription S($s: Int!, $with: Boolean!) { t: tick(step: $s) { ...F m: n n @include(if: $with) } } fragment F on Tick { doubled }",
        &vars(&[("s", Value::Int(2)), ("with", Value::Boolean(false))]),
        &[json(r#"{"n":1,"doubled":2}"#), json(r#"{"n":null}"#)],
        true,
    )
    .await;
    check_with(
        SDL,
        "subscription S($s: Int!, $with: Boolean = true) { t: tick(step: $s) { ... on Tick { doubled } m: n n @include(if: $with) } }",
        &vars(&[("s", Value::Int(2))]),
        &[json(r#"{"n":1,"doubled":2}"#), json(r#"{"n":null}"#)],
        true,
    )
    .await;
    // `Tick.label` takes arguments: the executor runs it (it would read the
    // property from the event here, as no resolver is registered).
    check_with(
        SDL,
        "subscription { tick(step: 1) { n label doubled } }",
        &OrderedMap::new(),
        &[json(r##"{"n":1,"label":"#1","doubled":2}"##)],
        false,
    )
    .await;
    check(
        SDL,
        "subscription { tick(step: 1) { n doubled } }",
        &[r##"{"n":1,"label":"#1","doubled":2}"##],
    )
    .await;
}

/// The graphql-js `subscribe-test` email schema
/// (`tests/graphql_subscription.rs`).
#[tokio::test]
async fn graphql_js_subscribe_test_cases() {
    const SDL: &str = r"
        type Email { from: String subject: String message: String unread: Boolean }
        type Inbox { total: Int unread: Int emails: [Email] }
        type Query { inbox: Inbox }
        type EmailEvent { email: Email inbox: Inbox }
        type Subscription {
            importantEmail(priority: Int): EmailEvent
            notImportantEmail: EmailEvent
            foo: String
            bar: String
            newMessage: String!
        }
    ";
    const EVENT: &str = r#"{"email":{"from":"yuzhi@graphql.org","subject":"Alright","message":"Tests are good","unread":true},"inbox":{"emails":[{"from":"joe@graphql.org","subject":"Hello","message":"Hello World","unread":false},{"from":"yuzhi@graphql.org","subject":"Alright","message":"Tests are good","unread":true}],"total":2,"unread":1}}"#;
    let email_query = "subscription ($priority: Int = 0) { importantEmail(priority: $priority) { email { from subject } inbox { unread total } } }";
    check(SDL, email_query, &[EVENT, EVENT, "null"]).await;
    check(
        SDL,
        "subscription { importantEmail { email { from subject message unread } inbox { emails { from subject } total unread } } }",
        &[EVENT],
    )
    .await;
    // "resolves to an error if variables were wrong type": request error on
    // both paths, before the plan is considered.
    let schema = build_schema(SDL);
    let outcome = differential(
        &schema,
        email_query,
        &vars(&[("priority", Value::from("meow"))]),
        &[],
    )
    .await;
    assert_eq!(outcome, Ok(false));
    check(SDL, "subscription { foo }", &[r#""FooValue""#]).await;
    check(SDL, "subscription { newMessage }", &[r#""Hello""#, "null"]).await;
    check(SDL, "subscription { aliased: foo }", &[r#""x""#]).await;
}

// ---------------------------------------------------------------------------
// (b) Hand-written value-completion matrix
// ---------------------------------------------------------------------------

const MATRIX_SDL: &str = r#"
    type Query { q: Int }
    enum Color { RED GREEN BLUE }
    scalar Upper
    scalar Json
    interface Thing { tag: String }
    type Leaf implements Thing { tag: String i: Int f: Float s: String b: Boolean id: ID c: Color u: Upper j: Json old: Int @deprecated(reason: "no") }
    type NN implements Thing { tag: String i: Int! s: String! leaf: Leaf! }
    type Box implements Thing {
        tag: String
        leaf: Leaf
        nn: NN
        nnReq: NN!
        ints: [Int]
        intsNN: [Int!]
        intsReq: [Int]!
        intsAll: [Int!]!
        leaves: [Leaf]
        leavesNN: [Leaf!]
        leavesReq: [Leaf!]!
        nns: [NN]
        nested: [[Int]]
        colors: [Color!]
        thing: Thing
        any: Any
    }
    union Any = Leaf | NN | Box
    type Subscription {
        box: Box
        boxReq: Box!
        leaf: Leaf
        int: Int
        intReq: Int!
        ints: [Int!]
        leaves: [Leaf!]!
        color: Color
        upper: Upper
    }
"#;

async fn m(query: &str, events: &[&str]) {
    check(MATRIX_SDL, query, events).await;
}

#[tokio::test]
async fn matrix_null_and_non_null_propagation() {
    // Nullable / non-null leaves, missing values, propagation to the
    // nearest nullable parent and all the way to `data`.
    m(
        "subscription { box { nn { i s } nnReq { i s } } }",
        &[
            r#"{"nn":{"i":1,"s":"a"},"nnReq":{"i":2,"s":"b"}}"#,
            r#"{"nn":{"i":null,"s":"a"},"nnReq":{"i":2,"s":"b"}}"#,
            r#"{"nn":{"s":"a"},"nnReq":{"i":2,"s":"b"}}"#,
            r#"{"nn":{"i":1,"s":"a"},"nnReq":{"i":null,"s":"b"}}"#,
            r#"{"nn":{"i":1,"s":"a"},"nnReq":null}"#,
            r#"{"nn":{"i":1,"s":"a"}}"#,
            r"{}",
            "null",
        ],
    )
    .await;
    m(
        "subscription { boxReq { nnReq { leaf { i } i } } }",
        &[
            r#"{"nnReq":{"leaf":{"i":1},"i":1}}"#,
            r#"{"nnReq":{"leaf":null,"i":1}}"#,
            r#"{"nnReq":{"i":null}}"#,
            r#"{"nnReq":null}"#,
            "null",
        ],
    )
    .await;
    m("subscription { intReq }", &["1", "null", r#""1""#]).await;
    m("subscription { int }", &["1", "null", r#""1""#]).await;
}

#[tokio::test]
async fn matrix_lists() {
    m(
        "subscription { box { ints intsNN intsReq intsAll } }",
        &[
            r#"{"ints":[1,null,3],"intsNN":[1,2],"intsReq":[],"intsAll":[4]}"#,
            r#"{"ints":[],"intsNN":[1,null],"intsReq":[null],"intsAll":[4]}"#,
            r#"{"ints":null,"intsNN":null,"intsReq":[1],"intsAll":[null]}"#,
            r#"{"intsReq":null,"intsAll":[1]}"#,
            r#"{"intsReq":[1],"intsAll":null}"#,
            r#"{"ints":[1,"x",true,1.5,4294967296],"intsNN":[1,"x"],"intsReq":[1],"intsAll":[1,"y"]}"#,
        ],
    )
    .await;
    m(
        "subscription { box { leaves { i } leavesNN { i } leavesReq { i } nns { i } } }",
        &[
            r#"{"leaves":[{"i":1},null],"leavesNN":[{"i":1}],"leavesReq":[{"i":2}],"nns":[{"i":1},{"i":null},null]}"#,
            r#"{"leaves":[],"leavesNN":[null],"leavesReq":[{"i":2}],"nns":[]}"#,
            r#"{"leavesReq":[null]}"#,
            r#"{"leavesReq":[]}"#,
        ],
    )
    .await;
    m(
        "subscription { ints }",
        &["[1,2]", "[1,null]", "[]", "null", "1", r#"{"a":1}"#],
    )
    .await;
    m(
        "subscription { leaves { i s } }",
        &[
            r#"[{"i":1,"s":"a"}]"#,
            r"[null]",
            r"[]",
            "null",
            r#"{"i":1}"#,
            r#""leaves""#,
        ],
    )
    .await;
    m(
        "subscription { box { colors } }",
        &[
            r#"{"colors":["RED","GREEN"]}"#,
            r#"{"colors":["RED","PURPLE"]}"#,
            r#"{"colors":[null]}"#,
        ],
    )
    .await;
}

#[tokio::test]
async fn matrix_nested_lists_fall_back() {
    // `[[T]]` is not compiled: the executor runs it.
    let events = [json(r#"{"nested":[[1,null],null,[],[2,"x"]]}"#)];
    check_with(
        MATRIX_SDL,
        "subscription { box { nested } }",
        &OrderedMap::new(),
        &events,
        false,
    )
    .await;
}

#[tokio::test]
async fn matrix_wrong_shapes() {
    m(
        "subscription { box { leaf { i } ints leaves { i } } }",
        &[
            r#"{"leaf":"a string","ints":{"a":1},"leaves":5}"#,
            r#"{"leaf":[{"i":1}],"ints":"123","leaves":{"i":1}}"#,
            r#"{"leaf":42,"ints":true,"leaves":"abc"}"#,
            r#"{"leaf":{"i":{"nested":1}},"ints":[[1]],"leaves":[[{"i":1}]]}"#,
            r#""not an object""#,
            "[1,2]",
            "7",
        ],
    )
    .await;
    m(
        "subscription { boxReq { nnReq { i } } }",
        &[r#"{"nnReq":"str"}"#, r#""str""#, "[]"],
    )
    .await;
}

#[tokio::test]
async fn matrix_scalars() {
    let q = "subscription { leaf { i f s b id c u j } }";
    m(
        q,
        &[
            r#"{"i":1,"f":1.5,"s":"s","b":true,"id":"x","c":"RED","u":"up","j":{"any":[1]}}"#,
            r#"{"i":2147483647,"f":1,"s":1,"b":1,"id":7,"c":"PURPLE","u":5,"j":"x"}"#,
            r#"{"i":2147483648,"f":"1.5","s":true,"b":0,"id":1.5,"c":1,"u":null,"j":null}"#,
            r#"{"i":-2147483649,"f":true,"s":1.25,"b":"true","id":true,"c":true,"u":["a"],"j":1}"#,
            r#"{"i":1.0,"f":false,"s":[1],"b":1.0,"id":null,"c":"red","u":{"a":1},"j":[]}"#,
            r#"{"i":1.5,"f":null,"s":{"a":1},"b":null,"id":[1],"c":null}"#,
            r#"{"i":true,"f":[1.5],"s":null,"b":[true],"id":{"a":"b"},"c":["RED"]}"#,
            r#"{"i":"1","f":{"a":1}}"#,
        ],
    )
    .await;
    // Values a JSON event cannot carry: non-finite floats, `Value::Enum`.
    let schema = build_schema(MATRIX_SDL);
    let events = [
        Value::object([
            ("i", Value::Float(f64::NAN)),
            ("f", Value::Float(f64::INFINITY)),
            ("s", Value::Float(f64::NEG_INFINITY)),
            ("id", Value::Enum("E".into())),
            ("c", Value::Enum("GREEN".into())),
            ("u", Value::Enum("e".into())),
        ]),
        Value::object([
            ("i", Value::Int(i64::MAX)),
            ("f", Value::Int(i64::MIN)),
            ("s", Value::Enum("S".into())),
            ("b", Value::Enum("true".into())),
            ("c", Value::Enum("PURPLE".into())),
        ]),
    ];
    assert_eq!(
        differential(&schema, q, &OrderedMap::new(), &events).await,
        Ok(true)
    );
    m("subscription { color }", &[r#""BLUE""#, r#""NOPE""#, "1"]).await;
    m("subscription { upper }", &[r#""abc""#, "1", "null"]).await;
    m(
        "subscription { leaf { old } }",
        &[r#"{"old":1}"#, r#"{"old":"x"}"#],
    )
    .await;
}

#[tokio::test]
async fn matrix_aliases_duplicates_and_merging() {
    m(
        "subscription { box { a: leaf { x: i } b: leaf { i } leaf { s } leaf { i } } }",
        &[
            r#"{"leaf":{"i":1,"s":"a"}}"#,
            r#"{"leaf":{"i":"bad","s":"a"}}"#,
            r#"{"leaf":null}"#,
        ],
    )
    .await;
    m(
        "subscription { leaf { i i first: i i: i s } }",
        &[r#"{"i":1,"s":"a"}"#, r#"{"s":"a","i":"x"}"#],
    )
    .await;
    m(
        "subscription { leaf { s i } }",
        &[
            r#"{"i":1,"s":"a"}"#,
            r#"{"s":"a","i":1}"#,
            r#"{"s":"a","i":1,"extra":{"secret":true}}"#,
            r#"{"extra":1,"s":"a","i":1}"#,
            r#"{"s":"a"}"#,
            r"{}",
        ],
    )
    .await;
    m(
        "subscription { renamed: leaf { s } }",
        &[r#"{"s":"a"}"#, "null"],
    )
    .await;
    m(
        "subscription { box { nn { leaf { i } } nn { leaf { s } i } } }",
        &[
            r#"{"nn":{"i":1,"s":"x","leaf":{"i":2,"s":"y"}}}"#,
            r#"{"nn":{"i":null,"leaf":{"i":2,"s":"y"}}}"#,
        ],
    )
    .await;
}

#[tokio::test]
async fn matrix_typename_and_fragments() {
    m(
        "subscription { box { __typename t: __typename leaf { __typename i } leaves { __typename } } }",
        &[
            r#"{"__typename":"Box","leaf":{"i":1,"__typename":"Wrong"},"leaves":[{},null]}"#,
            r#"{"__typename":1,"leaf":{"__typename":"Leaf"}}"#,
            r"{}",
        ],
    )
    .await;
    m(
        "subscription { leaf { __typename i } }",
        &[
            r#"{"__typename":"Leaf","i":1}"#,
            r#"{"__typename":"Other","i":1}"#,
            r#"{"__typename":null,"i":"x"}"#,
            r#"{"i":1,"__typename":"Leaf"}"#,
        ],
    )
    .await;
    m(
        "subscription { box { ...B ... on Box { leaf { ...L } } ... { ints } } } fragment B on Box { leaf { s } } fragment L on Leaf { i ... on Leaf { b } }",
        &[
            r#"{"leaf":{"i":1,"s":"a","b":true},"ints":[1]}"#,
            r#"{"leaf":{"i":"x"}}"#,
        ],
    )
    .await;
}

#[tokio::test]
async fn matrix_directives_and_variables() {
    let events = [json(r#"{"leaf":{"i":1,"s":"a","b":true}}"#)];
    for (v, w) in [
        (true, None),
        (false, None),
        (true, Some(false)),
        (false, Some(true)),
    ] {
        let mut pairs = vec![("v", Value::Boolean(v))];
        if let Some(w) = w {
            pairs.push(("w", Value::Boolean(w)));
        }
        check_with(
            MATRIX_SDL,
            "subscription S($v: Boolean!, $w: Boolean = true) { box { leaf { i @skip(if: $v) s @include(if: $v) b @include(if: $w) ... @skip(if: $w) { x: i } ...F @include(if: $v) } } } fragment F on Leaf { f: s }",
            &vars(&pairs),
            &events,
            true,
        )
        .await;
    }
    m(
        "subscription { box { leaf { i @skip(if: true) s @include(if: false) b @skip(if: false) } } }",
        &[r#"{"leaf":{"i":1,"s":"a","b":true}}"#],
    )
    .await;
    // Everything skipped: an empty object.
    m(
        "subscription { box { leaf { i @skip(if: true) } } }",
        &[r#"{"leaf":{"i":1}}"#, r#"{"leaf":{}}"#],
    )
    .await;
    // A fragment around the root field takes the general root-field
    // collection (`@skip`/`@include` are not allowed there).
    m(
        "subscription { ... on Subscription { leaf { i } } }",
        &[r#"{"i":1}"#],
    )
    .await;
    m(
        "subscription { ...R } fragment R on Subscription { r: leaf { i } }",
        &[r#"{"i":1}"#],
    )
    .await;
}

/// `@defer` / `@stream` never take effect in a subscription (validation
/// only lets them in disableable): every event is the merged result, on the
/// compiled plan (whose field collection, like the executor's, honours only
/// `@skip` / `@include`) and on the executor alike, so such selections stay
/// eligible.
#[tokio::test]
async fn matrix_incremental_directives_are_merged() {
    let sdl = format!("{MATRIX_SDL}\n{INCREMENTAL_MARKER}\n");
    let events = [
        json(r#"{"leaf":{"i":1,"s":"a","b":true},"ints":[1,2,3],"leaves":[{"i":1},{"i":2}]}"#),
        json(r#"{"leaf":null,"ints":null,"leaves":[]}"#),
    ];
    for on in [true, false] {
        for query in [
            "subscription S($on: Boolean!) { box { leaf { i ... @defer(if: $on) { s } } } }",
            "subscription S($on: Boolean!) { box { leaf { ...F @defer(if: $on, label: \"f\") b } } } fragment F on Leaf { s b }",
            "subscription S($on: Boolean!) { box { ints @stream(if: $on, initialCount: 1) leaves @stream(if: $on) { i } } }",
            "subscription S($on: Boolean!) { box { leaf { ... @defer(if: $on) { ... @defer(if: $on) { i } } } ints @stream(if: $on) } }",
            "subscription { box { leaf { ... @defer(if: false) { s } } ints @stream(if: false, initialCount: 0) } }",
        ] {
            check_with(
                &sdl,
                query,
                &vars(&[("on", Value::Boolean(on))]),
                &events,
                true,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn matrix_abstract_types_fall_back() {
    let events = [
        json(
            r#"{"thing":{"__typename":"Leaf","tag":"t","i":1},"any":{"__typename":"NN","i":null}}"#,
        ),
        json(r#"{"thing":{"__typename":"Nope","tag":"t"},"any":{"i":1}}"#),
        json(r#"{"thing":{"tag":"t"},"any":{"__typename":"Box","tag":"b"}}"#),
    ];
    check_with(
        MATRIX_SDL,
        "subscription { box { thing { __typename tag ... on Leaf { i } } any { __typename ... on NN { i } ... on Box { tag } } } }",
        &OrderedMap::new(),
        &events,
        false,
    )
    .await;
}

#[tokio::test]
async fn matrix_deep_nesting_and_error_order() {
    const DEEP: &str = r"
        type Query { q: Int }
        type N { v: Int! s: String next: N nexts: [N!] }
        type Subscription { n: N }
    ";
    let mut ev = String::from(r#"{"v":"bad","s":1}"#);
    for depth in 0..14 {
        ev = format!(
            r#"{{"v":{depth},"s":"d{depth}","next":{ev},"nexts":[{{"v":null}},{{"v":1,"s":2.5}}]}}"#
        );
    }
    let mut sel = String::from("v s");
    for _ in 0..14 {
        sel = format!("v s next {{ {sel} }} nexts {{ v s }}");
    }
    check(DEEP, &format!("subscription {{ n {{ {sel} }} }}"), &[&ev]).await;
    // Several failing fields in one event: errors in field order.
    m(
        "subscription { box { leaf { i f s } nn { i s } nnReq { i } ints } }",
        &[r#"{"leaf":{"i":"a","f":"b","s":{}},"nn":{"i":null,"s":null},"nnReq":{"i":"x"},"ints":[1,"z",3,"w"]}"#],
    )
    .await;
}

#[tokio::test]
async fn matrix_source_errors() {
    // The error response of a failing source: root path (aliased or not),
    // root location (after line terminators and comments), extensions.
    for query in [
        "subscription { box { tag } }",
        "subscription { b: box { tag } }",
        "\u{feff}# comment é\r\nsubscription\r\n{\r\n\t b: box { tag } }",
        "fragment R on Subscription { box { tag } }\nsubscription { ...R }",
        "subscription { ... on Subscription { boxReq { tag } } }",
        "subscription { int }",
    ] {
        m(
            query,
            &[r#"{"tag":"a"}"#, &format!("{SOURCE_ERROR:?}"), "1"],
        )
        .await;
    }
}

#[tokio::test]
async fn matrix_root_operation_types_as_fields() {
    // Query and Subscription object types selected below the root.
    const SDL: &str = r"
        type Query { q: Int nested: Query }
        type Subscription { query: Query sub: Subscription n: Int }
    ";
    check(
        SDL,
        "subscription { query { q __typename nested { q } } }",
        &[r#"{"q":1,"nested":{"q":"x"}}"#, r#"{"q":null}"#],
    )
    .await;
    check(
        SDL,
        "subscription { sub { n __typename sub { n } } }",
        &[r#"{"n":1,"sub":{"n":2}}"#, r#"{"n":"bad"}"#],
    )
    .await;
}

#[tokio::test]
async fn matrix_beyond_the_compile_depth_falls_back() {
    const DEEP: &str = r"
        type Query { q: Int }
        type N { v: Int next: N }
        type Subscription { n: N }
    ";
    let mut sel = String::from("v");
    let mut ev = String::from(r#"{"v":"bad"}"#);
    for depth in 0..20 {
        sel = format!("v next {{ {sel} }}");
        ev = format!(r#"{{"v":{depth},"next":{ev}}}"#);
    }
    check_with(
        DEEP,
        &format!("subscription {{ n {{ {sel} }} }}"),
        &OrderedMap::new(),
        &[json(&ev)],
        false,
    )
    .await;
}

#[tokio::test]
async fn matrix_root_shapes() {
    m(
        "subscription { box { tag } }",
        &["{}", "null", "[]", r#""x""#],
    )
    .await;
    m(
        "subscription { boxReq { tag } }",
        &["{}", "null", "[]", r#""x""#],
    )
    .await;
    m("subscription { leaves { i } }", &["[]", "null", "{}"]).await;
}

// ---------------------------------------------------------------------------
// (c) Randomised differential
// ---------------------------------------------------------------------------

/// xorshift64* seeded through splitmix64.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        Self((z ^ (z >> 31)) | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    #[allow(clippy::cast_possible_truncation)] // the result is below `n`
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    /// `true` with probability `percent`%.
    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

#[derive(Clone, Debug)]
enum Named {
    Scalar(&'static str),
    Enum,
    Object(usize),
    Interface,
    Union,
}

#[derive(Clone, Debug)]
enum Ty {
    Named(Named),
    List(Box<Ty>),
    NonNull(Box<Ty>),
}

impl Ty {
    fn sdl(&self, schema: &GenSchema) -> String {
        match self {
            Self::Named(Named::Scalar(s)) => (*s).to_owned(),
            Self::Named(Named::Enum) => "Color".into(),
            Self::Named(Named::Object(i)) => schema.objects[*i].name.clone(),
            Self::Named(Named::Interface) => "Thing".into(),
            Self::Named(Named::Union) => "Any".into(),
            Self::List(inner) => format!("[{}]", inner.sdl(schema)),
            Self::NonNull(inner) => format!("{}!", inner.sdl(schema)),
        }
    }
    fn named(&self) -> &Named {
        match self {
            Self::Named(n) => n,
            Self::List(inner) | Self::NonNull(inner) => inner.named(),
        }
    }
}

struct GenField {
    name: String,
    ty: Ty,
    deprecated: bool,
    has_arg: bool,
}

struct GenObject {
    name: String,
    fields: Vec<GenField>,
}

struct GenSchema {
    objects: Vec<GenObject>,
    root: Ty,
}

const SCALARS: [&str; 7] = ["Int", "Float", "String", "Boolean", "ID", "Upper", "Json"];

impl GenSchema {
    fn generate(rng: &mut Rng) -> Self {
        let count = 1 + rng.below(4);
        let mut objects: Vec<GenObject> = Vec::with_capacity(count);
        // Build from the last object backwards so object `i` only refers
        // to objects `> i` (finite values, no cycles).
        for i in (0..count).rev() {
            let n = 1 + rng.below(5);
            let mut fields = vec![GenField {
                name: "tag".into(),
                ty: Ty::Named(Named::Scalar("String")),
                deprecated: false,
                has_arg: false,
            }];
            for f in 0..n {
                let ty = Self::gen_type(rng, i, count, 2);
                fields.push(GenField {
                    name: format!("f{f}"),
                    ty,
                    deprecated: rng.chance(10),
                    has_arg: rng.chance(4),
                });
            }
            objects.push(GenObject {
                name: format!("O{i}"),
                fields,
            });
        }
        objects.reverse();
        let root = Self::gen_type(rng, usize::MAX, count, 2);
        let root = if rng.chance(70) {
            // Mostly object roots: that is where completion has work to do.
            let obj = Ty::Named(Named::Object(0));
            let obj = if rng.chance(25) {
                Ty::List(Box::new(Self::maybe_non_null(rng, obj)))
            } else {
                obj
            };
            Self::maybe_non_null(rng, obj)
        } else {
            root
        };
        Self { objects, root }
    }

    fn maybe_non_null(rng: &mut Rng, ty: Ty) -> Ty {
        if rng.chance(35) {
            Ty::NonNull(Box::new(ty))
        } else {
            ty
        }
    }

    fn gen_type(rng: &mut Rng, owner: usize, count: usize, list_budget: usize) -> Ty {
        let roll = rng.below(100);
        let next_obj = owner.wrapping_add(1);
        let ty = if roll < 14 && list_budget > 0 {
            let inner = Self::gen_type(rng, owner, count, list_budget - 1);
            Ty::List(Box::new(inner))
        } else if roll < 40 && next_obj < count {
            Ty::Named(Named::Object(next_obj + rng.below(count - next_obj)))
        } else if roll < 43 {
            Ty::Named(Named::Interface)
        } else if roll < 45 {
            Ty::Named(Named::Union)
        } else if roll < 53 {
            Ty::Named(Named::Enum)
        } else {
            Ty::Named(Named::Scalar(rng.pick::<&str>(&SCALARS)))
        };
        Self::maybe_non_null(rng, ty)
    }

    fn sdl(&self) -> String {
        let mut out = String::from(
            "type Query { q: Int }\nenum Color { RED GREEN BLUE }\nscalar Upper\nscalar Json\ninterface Thing { tag: String }\n",
        );
        let names: Vec<&str> = self.objects.iter().map(|o| o.name.as_str()).collect();
        let _ = writeln!(out, "union Any = {}", names.join(" | "));
        for obj in &self.objects {
            let _ = write!(out, "type {} implements Thing {{", obj.name);
            for f in &obj.fields {
                let arg = if f.has_arg { "(x: Int)" } else { "" };
                let dep = if f.deprecated { " @deprecated" } else { "" };
                let _ = write!(out, " {}{arg}: {}{dep}", f.name, f.ty.sdl(self));
            }
            out.push_str(" }\n");
        }
        let _ = writeln!(out, "type Subscription {{ root: {} }}", self.root.sdl(self));
        out
    }
}

/// Selection generation state: fragment definitions and the variables used.
#[derive(Default)]
struct QueryGen {
    /// Emit documents validation would reject (for `validate = false`).
    invalid: bool,
    fragments: Vec<String>,
    uses_v: bool,
    uses_w: bool,
    aliases: usize,
}

impl QueryGen {
    fn directive(&mut self, rng: &mut Rng) -> String {
        if !rng.chance(15) {
            return String::new();
        }
        let name = if rng.chance(50) { "skip" } else { "include" };
        let arg = match rng.below(4) {
            0 => "true".to_owned(),
            1 => "false".to_owned(),
            2 => {
                self.uses_v = true;
                "$v".to_owned()
            }
            _ => {
                self.uses_w = true;
                "$w".to_owned()
            }
        };
        format!(" @{name}(if: {arg})")
    }

    fn selection(
        &mut self,
        rng: &mut Rng,
        schema: &GenSchema,
        named: &Named,
        depth: usize,
    ) -> String {
        match named {
            Named::Scalar(_) | Named::Enum => String::new(),
            Named::Object(i) => format!(" {{{} }}", self.object_items(rng, schema, *i, depth)),
            Named::Interface | Named::Union => {
                let mut s = String::from(" {");
                if rng.chance(70) {
                    s.push_str(" __typename");
                }
                if matches!(named, Named::Interface) || rng.chance(50) {
                    if matches!(named, Named::Interface) {
                        s.push_str(" tag");
                    } else {
                        s.push_str(" ... on Thing { tag }");
                    }
                }
                let i = rng.below(schema.objects.len());
                let _ = write!(
                    s,
                    " ... on {} {{{} }}",
                    schema.objects[i].name,
                    self.object_items(rng, schema, i, depth)
                );
                s.push_str(" }");
                s
            }
        }
    }

    #[allow(clippy::many_single_char_names)]
    fn object_items(
        &mut self,
        rng: &mut Rng,
        schema: &GenSchema,
        i: usize,
        depth: usize,
    ) -> String {
        let obj = &schema.objects[i];
        let mut s = String::new();
        let n = 1 + rng.below(4);
        for _ in 0..n {
            if self.invalid && rng.chance(25) {
                s.push_str(&self.invalid_item(rng, schema, i));
                continue;
            }
            match rng.below(100) {
                0..=7 => {
                    let alias = if rng.chance(30) {
                        self.aliases += 1;
                        format!("tn{}: ", self.aliases)
                    } else {
                        String::new()
                    };
                    let _ = write!(s, " {alias}__typename{}", self.directive(rng));
                }
                8..=13 if depth > 0 => {
                    let cond = if rng.chance(50) {
                        format!(" on {}", obj.name)
                    } else {
                        String::new()
                    };
                    let d = self.directive(rng);
                    let inner = self.object_items(rng, schema, i, depth - 1);
                    let _ = write!(s, " ...{cond}{d} {{{inner} }}");
                }
                14..=18 if depth > 0 => {
                    let name = format!("F{}", self.fragments.len());
                    self.fragments.push(String::new());
                    let inner = self.object_items(rng, schema, i, depth - 1);
                    let idx = name[1..].parse::<usize>().unwrap();
                    self.fragments[idx] = format!("fragment {name} on {} {{{inner} }}", obj.name);
                    let d = self.directive(rng);
                    let _ = write!(s, " ...{name}{d}");
                }
                _ => {
                    let f = rng.pick(&obj.fields);
                    let alias = if rng.chance(20) {
                        self.aliases += 1;
                        format!("a{}: ", self.aliases)
                    } else {
                        String::new()
                    };
                    let arg = if f.has_arg { "(x: 1)" } else { "" };
                    let d = self.directive(rng);
                    let sub = if depth > 0 {
                        self.selection(rng, schema, f.ty.named(), depth - 1)
                    } else if matches!(f.ty.named(), Named::Scalar(_) | Named::Enum) {
                        String::new()
                    } else {
                        " { __typename }".to_owned()
                    };
                    let _ = write!(s, " {alias}{}{arg}{d}{sub}", f.name);
                    // Select the same field again (merging), sometimes.
                    if rng.chance(10) {
                        let sub = if depth > 0 {
                            self.selection(rng, schema, f.ty.named(), depth - 1)
                        } else if matches!(f.ty.named(), Named::Scalar(_) | Named::Enum) {
                            String::new()
                        } else {
                            " { __typename }".to_owned()
                        };
                        let _ = write!(s, " {alias}{}{arg}{sub}", f.name);
                    }
                }
            }
        }
        s
    }
}

impl QueryGen {
    /// A selection validation would reject.
    fn invalid_item(&mut self, rng: &mut Rng, schema: &GenSchema, i: usize) -> String {
        let obj = &schema.objects[i];
        let f = rng.pick(&obj.fields);
        let g = rng.pick(&obj.fields);
        let other = rng.below(schema.objects.len());
        match rng.below(10) {
            // One response name for two different fields.
            0 => format!(" dup: {} dup: {}", f.name, g.name),
            1 => " unknownField".to_owned(),
            2 => format!(" ... on {} {{ tag }}", schema.objects[other].name),
            3 => format!(" {} {{ tag }}", f.name),
            4 => format!(" {}", f.name),
            5 => format!(" {} @skip(if: $undefined)", f.name),
            6 => {
                let name = format!("C{}", self.fragments.len());
                self.fragments.push(format!(
                    "fragment {name} on {} {{ tag ...{name} }}",
                    obj.name
                ));
                format!(" ...{name}")
            }
            7 => format!(" {} @include(if: 1)", f.name),
            8 => " ...Missing".to_owned(),
            _ => format!(" __typename: {} tag: __typename", f.name),
        }
    }
}

#[allow(clippy::cast_possible_wrap, clippy::cast_precision_loss)] // small values
fn gen_scalar(rng: &mut Rng, name: &str) -> Value {
    match name {
        "Int" => Value::Int(rng.below(200) as i64 - 100),
        "Float" => Value::Float((rng.below(1000) as f64) / 8.0 - 50.0),
        "String" | "Upper" => Value::String(format!("s{}", rng.below(50))),
        "Boolean" => Value::Boolean(rng.chance(50)),
        "ID" => {
            if rng.chance(50) {
                Value::String(format!("id{}", rng.below(50)))
            } else {
                Value::Int(rng.below(1000) as i64)
            }
        }
        _ => Value::object([("k", Value::Int(1))]),
    }
}

fn malformed(rng: &mut Rng) -> Value {
    match rng.below(14) {
        0 | 1 => Value::Null,
        2 => Value::String("oops".into()),
        3 => Value::Int(i64::from(i32::MAX) + 1),
        4 => Value::Int(i64::MIN),
        5 => Value::Float(f64::NAN),
        6 => Value::Float(f64::INFINITY),
        7 => Value::Float(2.5),
        8 => Value::Boolean(true),
        9 => Value::Enum("RED".into()),
        10 => Value::List(vec![Value::Int(1), Value::Null]),
        11 => Value::object([("x", Value::Int(1))]),
        12 => Value::Float(3.0),
        _ => Value::List(Vec::new()),
    }
}

fn gen_value(rng: &mut Rng, schema: &GenSchema, ty: &Ty, depth: usize) -> Value {
    if rng.chance(7) {
        return malformed(rng);
    }
    match ty {
        Ty::NonNull(inner) => gen_value(rng, schema, inner, depth),
        Ty::List(inner) => {
            let n = rng.below(4);
            Value::List(
                (0..n)
                    .map(|_| gen_value(rng, schema, inner, depth))
                    .collect(),
            )
        }
        Ty::Named(Named::Scalar(s)) => gen_scalar(rng, s),
        Ty::Named(Named::Enum) => match rng.below(5) {
            0 => Value::String("PURPLE".into()),
            1 => Value::Enum("BLUE".into()),
            _ => Value::String((*rng.pick(&["RED", "GREEN", "BLUE"])).into()),
        },
        Ty::Named(Named::Object(i)) => gen_object(rng, schema, *i, depth),
        Ty::Named(Named::Interface | Named::Union) => {
            let i = rng.below(schema.objects.len());
            let mut v = gen_object(rng, schema, i, depth);
            if let Value::Object(map) = &mut v {
                let tn = match rng.below(6) {
                    0 => None,
                    1 => Some(Value::String("Unknown".into())),
                    2 => Some(Value::Int(3)),
                    _ => Some(Value::String(schema.objects[i].name.clone())),
                };
                if let Some(tn) = tn {
                    map.insert("__typename".into(), tn);
                }
            }
            v
        }
    }
}

fn gen_object(rng: &mut Rng, schema: &GenSchema, i: usize, depth: usize) -> Value {
    let obj = &schema.objects[i];
    let mut entries: Vec<(String, Value)> = Vec::new();
    for f in &obj.fields {
        if rng.chance(8) {
            continue; // missing key
        }
        let v = if depth == 0 {
            Value::Null
        } else {
            gen_value(rng, schema, &f.ty, depth - 1)
        };
        entries.push((f.name.clone(), v));
    }
    if rng.chance(15) {
        entries.push(("extra".into(), Value::String("leak?".into())));
    }
    if rng.chance(10) {
        entries.insert(0, ("__typename".into(), Value::String(obj.name.clone())));
    }
    if rng.chance(25) {
        // Shuffle key order.
        for k in (1..entries.len()).rev() {
            let j = rng.below(k + 1);
            entries.swap(k, j);
        }
    }
    Value::object(entries)
}

struct RandomCase {
    sdl: String,
    query: String,
    validate: bool,
    variables: OrderedMap<String, Value>,
    events: Vec<Value>,
}

fn random_case(seed: u64) -> RandomCase {
    let mut rng = Rng::new(seed);
    let schema = GenSchema::generate(&mut rng);
    let validate = !rng.chance(15);
    let mut q = QueryGen {
        invalid: !validate && rng.chance(70),
        ..QueryGen::default()
    };
    let root_sel = q.selection(&mut rng, &schema, schema.root.named(), 3);
    let root_alias = if rng.chance(20) { "r: " } else { "" };

    let mut defs = Vec::new();
    let mut variables = OrderedMap::new();
    if q.uses_v {
        defs.push("$v: Boolean!".to_owned());
        variables.insert("v".to_owned(), Value::Boolean(rng.chance(50)));
    }
    if q.uses_w {
        let default = if rng.chance(50) { "true" } else { "false" };
        defs.push(format!("$w: Boolean = {default}"));
        if rng.chance(50) {
            variables.insert("w".to_owned(), Value::Boolean(rng.chance(50)));
        }
    }
    let defs = if defs.is_empty() {
        String::new()
    } else {
        format!("({})", defs.join(", "))
    };
    let root = format!("{root_alias}root{root_sel}");
    let root = if rng.chance(10) {
        format!("... on Subscription {{ {root} }}")
    } else {
        root
    };
    let operation = format!("subscription S{defs} {{ {root} }}");
    let mut parts = vec![operation];
    for f in &q.fragments {
        // Fragments before the operation exercise out-of-order locations.
        if rng.chance(30) {
            parts.insert(0, f.clone());
        } else {
            parts.push(f.clone());
        }
    }
    let query = scramble_whitespace(&mut rng, &parts.join("\n"));
    let mut events: Vec<Value> = (0..=rng.below(3))
        .map(|_| gen_value(&mut rng, &schema, &schema.root, 4))
        .collect();
    if rng.chance(10) {
        events.push(Value::from(SOURCE_ERROR));
        if rng.chance(50) {
            // Never yielded: the error ends the stream.
            events.push(Value::Null);
        }
    }
    RandomCase {
        sdl: schema.sdl(),
        query,
        validate,
        variables,
        events,
    }
}

/// Replace some single spaces of `query` with other ignored tokens: line
/// terminators (`\r\n`, `\r`, `\n`), tabs, commas, comments with non-ASCII
/// text, and a byte-order mark: error locations must be computed the same
/// way on both paths.
fn scramble_whitespace(rng: &mut Rng, query: &str) -> String {
    if rng.chance(40) {
        return query.to_owned();
    }
    let mut out = String::with_capacity(query.len() * 2);
    if rng.chance(10) {
        out.push('\u{feff}');
    }
    for ch in query.chars() {
        if ch == ' ' && rng.chance(25) {
            out.push_str(rng.pick::<&str>(&[
                "\r\n",
                "\r",
                "\n",
                "\t",
                " , ",
                "\n\n  ",
                " # é ünïcode 😀\n",
                "\r\n\r\n",
                "\n\r",
            ]));
        } else {
            out.push(ch);
        }
    }
    out
}

/// One-step reductions of `v`: drop a key or item, null a subtree, or
/// reduce a child.
fn reductions(v: &Value) -> Vec<Value> {
    let mut out = Vec::new();
    match v {
        Value::Object(map) => {
            let entries: Vec<(String, Value)> =
                map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            for i in 0..entries.len() {
                let mut e = entries.clone();
                e.remove(i);
                out.push(Value::object(e));
            }
            for i in 0..entries.len() {
                for r in reductions(&entries[i].1) {
                    let mut e = entries.clone();
                    e[i].1 = r;
                    out.push(Value::object(e));
                }
            }
        }
        Value::List(items) => {
            for i in 0..items.len() {
                let mut e = items.clone();
                e.remove(i);
                out.push(Value::List(e));
            }
            for i in 0..items.len() {
                for r in reductions(&items[i]) {
                    let mut e = items.clone();
                    e[i] = r;
                    out.push(Value::List(e));
                }
            }
        }
        Value::Null => {}
        _ => out.push(Value::Null),
    }
    out
}

fn env_u64(name: &str) -> Option<u64> {
    let raw = std::env::var(name).ok()?;
    let raw = raw.trim();
    raw.strip_prefix("0x")
        .map_or_else(|| raw.parse().ok(), |hex| u64::from_str_radix(hex, 16).ok())
}

#[test]
#[allow(clippy::too_many_lines)]
fn randomised_differential() {
    let base = env_u64("ARTEMIS_SUB_DIFF_SEED").unwrap_or(0x5EED_A27E_0000_0025);
    let cases = env_u64("ARTEMIS_SUB_DIFF_CASES").unwrap_or(300);
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut compiled = 0u64;
    let mut request_errors = 0u64;
    let mut unvalidated = 0u64;
    let mut unvalidated_compiled = 0u64;
    let mut events_run = 0u64;
    for i in 0..cases {
        let seed = base.wrapping_add(i);
        let case = random_case(seed);
        let schema = build_schema(&case.sdl);
        let result = rt.block_on(differential_with(
            &schema,
            &case.query,
            &case.variables,
            &case.events,
            case.validate,
        ));
        if !case.validate {
            unvalidated += 1;
        }
        match result {
            Ok(true) => {
                compiled += 1;
                if !case.validate {
                    unvalidated_compiled += 1;
                }
                events_run += case.events.len() as u64;
            }
            Ok(false) => {
                let probe = rt.block_on(run_request(
                    &schema,
                    &case.query,
                    &case.variables,
                    &[],
                    false,
                    case.validate,
                ));
                if let Err(e) = &probe.responses {
                    request_errors += 1;
                    if std::env::var_os("ARTEMIS_SUB_DIFF_VERBOSE").is_some() {
                        eprintln!("request error for seed {seed:#x}: {e}\n{}", case.query);
                    }
                }
            }
            Err(diff) => {
                // Shrink to the first differing event, then reduce it.
                let mut event = None;
                for e in &case.events {
                    if rt
                        .block_on(differential_with(
                            &schema,
                            &case.query,
                            &case.variables,
                            std::slice::from_ref(e),
                            case.validate,
                        ))
                        .is_err()
                    {
                        event = Some(e.clone());
                        break;
                    }
                }
                let minimal = event.map(|mut e| {
                    let mut budget = 400;
                    'outer: while budget > 0 {
                        for r in reductions(&e) {
                            budget -= 1;
                            if rt
                                .block_on(differential_with(
                                    &schema,
                                    &case.query,
                                    &case.variables,
                                    std::slice::from_ref(&r),
                                    case.validate,
                                ))
                                .is_err()
                            {
                                e = r;
                                continue 'outer;
                            }
                            if budget == 0 {
                                break 'outer;
                            }
                        }
                        break;
                    }
                    let d = rt.block_on(differential_with(
                        &schema,
                        &case.query,
                        &case.variables,
                        std::slice::from_ref(&e),
                        case.validate,
                    ));
                    format!("{}\n{}", e.to_json_string(), d.err().unwrap_or_default())
                });
                panic!(
                    "compiled plan and executor differ: case seed {seed:#x} (rerun: ARTEMIS_SUB_DIFF_SEED={seed:#x} ARTEMIS_SUB_DIFF_CASES=1)\n--- schema\n{}--- query (validate: {})\n{:?}\n--- variables\n{:?}\n--- difference\n{diff}\n--- minimal event\n{}",
                    case.sdl,
                    case.validate,
                    case.query,
                    case.variables,
                    minimal.unwrap_or_else(|| "(no single event reproduces it)".into()),
                );
            }
        }
    }
    eprintln!(
        "randomised_differential: seed {base:#x}, {cases} cases, {compiled} compiled ({events_run} events compared on the compiled path), {} executor-only ({request_errors} request errors); {unvalidated} unvalidated ({unvalidated_compiled} compiled)",
        cases - compiled
    );
    // The generator must keep exercising the compiled plan, not only the
    // fallback.
    assert!(
        cases < 50 || compiled * 4 >= cases,
        "only {compiled} of {cases} random cases were compiled"
    );
}

// ---------------------------------------------------------------------------
// Beyond the response: the stream lifecycle, event scopes, instrumentation
// ---------------------------------------------------------------------------

/// `scalar Boom`: its `serialize` panics.
struct Boom;

impl ScalarCoercer for Boom {
    fn serialize(&self, _: &Value) -> Result<Value, FieldError> {
        panic!("serialize panicked")
    }
    fn parse_value(&self, value: &Value) -> Result<Value, FieldError> {
        Ok(value.clone())
    }
}

/// S-2 (`PollAfterPanicIsNone`, `UnwoundOwnsNothing`) on both paths: a
/// panic inside the compiled plan's inline completion (here a custom
/// scalar's `serialize`) unwinds out of `poll_next` like an executor
/// event's panic, and leaves the stream finished with its source dropped.
#[test]
fn a_panic_inside_inline_completion_leaves_the_stream_finished() {
    for force_dynamic in [false, true] {
        let (tx, rx) = support::channel();
        let rx = Mutex::new(Some(rx));
        let schema = SchemaBuilder::new()
            .add_sdl("scalar Boom type Query { a: Int } type Subscription { boom: Boom }")
            .scalar_coercer("Boom", Boom)
            .sync_subscription("Subscription", "boom", move |_| {
                Ok(subscription::event_stream(
                    rx.lock().unwrap().take().unwrap(),
                ))
            })
            .build()
            .unwrap();
        let probe = Arc::new(if force_dynamic {
            SubscriptionPlanProbe::force_dynamic()
        } else {
            SubscriptionPlanProbe::observe()
        });
        let mut request = ExecutionRequest::new("subscription { boom }");
        request.data.insert_arc(Arc::clone(&probe));
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut stream = rt.block_on(subscribe(&schema, request)).unwrap();
        assert_eq!(probe.compiled(), Some(!force_dynamic));
        tx.send(Value::Int(1));
        tx.send(Value::Int(2));
        let first = catch_unwind(AssertUnwindSafe(|| support::poll_once(&mut stream)));
        assert!(first.is_err(), "the panic propagates");
        assert!(tx.receiver_dropped(), "the unwind releases the source");
        let again = catch_unwind(AssertUnwindSafe(|| support::poll_once(&mut stream)));
        assert!(matches!(again, Ok(Poll::Ready(None))));
        assert!(stream.is_finished());
    }
}

/// Counts `event_context` calls and the drops of the contexts' data.
struct CountingScope {
    resolver_only: bool,
    calls: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}

struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl EventScope for CountingScope {
    fn event_context(&self, subscription_data: &RequestData) -> EventContext {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut data = subscription_data.clone();
        data.insert(DropCounter(Arc::clone(&self.dropped)));
        EventContext {
            data,
            dispatcher: None,
        }
    }
    fn resolver_only(&self) -> bool {
        self.resolver_only
    }
}

async fn scope_counts(resolver_only: bool, force_dynamic: bool) -> (Option<bool>, usize, usize) {
    let schema = build_schema(MATRIX_SDL);
    let calls = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicUsize::new(0));
    let probe = Arc::new(if force_dynamic {
        SubscriptionPlanProbe::force_dynamic()
    } else {
        SubscriptionPlanProbe::observe()
    });
    let mut request = ExecutionRequest::new("subscription { leaf { i } }");
    request.data.insert(Events(vec![
        json(r#"{"i":1}"#),
        json(r#"{"i":2}"#),
        json(r#"{"i":"x"}"#),
    ]));
    request.data.insert_arc(Arc::clone(&probe));
    request.event_scope = Some(Arc::new(CountingScope {
        resolver_only,
        calls: Arc::clone(&calls),
        dropped: Arc::clone(&dropped),
    }));
    let mut stream = subscribe(&schema, request).await.unwrap();
    let mut n = 0;
    while let Some(_response) = stream.next().await {
        n += 1;
        // Each event's context is gone once its response is out.
        assert_eq!(dropped.load(Ordering::SeqCst), calls.load(Ordering::SeqCst));
    }
    assert_eq!(n, 3);
    (
        probe.compiled(),
        calls.load(Ordering::SeqCst),
        dropped.load(Ordering::SeqCst),
    )
}

/// A custom `EventScope` runs once per event on both paths, its context
/// dropped after the event. A `resolver_only` scope (the server's per-event
/// dataloaders) is skipped by the compiled plan, which runs no resolver:
/// the one intended difference, pinned here.
#[tokio::test]
async fn event_scopes_run_once_per_event_on_both_paths() {
    assert_eq!(scope_counts(false, false).await, (Some(true), 3, 3));
    assert_eq!(scope_counts(false, true).await, (Some(false), 3, 3));
    assert_eq!(scope_counts(true, false).await, (Some(true), 0, 0));
    assert_eq!(scope_counts(true, true).await, (Some(false), 3, 3));
}

/// Counts execute- and field-level hooks.
#[derive(Default)]
struct Hooks {
    log: Mutex<Vec<String>>,
}

impl Instrumentation for Hooks {
    fn on_execute_start(&self, _: &ExecutionInfo<'_>) {
        self.log.lock().unwrap().push("start".into());
    }
    fn on_execute_end(&self, _: &ExecutionInfo<'_>, _: &mut ExecutionResponse) {
        self.log.lock().unwrap().push("end".into());
    }
    fn on_execute_cancelled(&self, _: &ExecutionInfo<'_>) {
        self.log.lock().unwrap().push("cancelled".into());
    }
    fn on_field_start(
        &self,
        ctx: &FieldInstrumentationContext<'_>,
    ) -> Option<Box<dyn std::any::Any + Send>> {
        self.log
            .lock()
            .unwrap()
            .push(format!("field {}", ctx.response_name));
        None
    }
}

/// An installed instrumentation (field timing, depth and complexity limits
/// included) makes every event go through the executor, so hooks open and
/// close once per event exactly as PR #33 pinned, field hooks included,
/// and the responses are the compiled plan's.
#[tokio::test]
async fn instrumentation_forces_the_executor_with_identical_responses() {
    let schema = build_schema(MATRIX_SDL);
    let events = vec![json(r#"{"i":1,"s":"a"}"#), json(r#"{"i":"x"}"#)];
    let query = "subscription { leaf { i s } }";
    let mut plain = Vec::new();
    {
        let mut request = ExecutionRequest::new(query);
        request.data.insert(Events(events.clone()));
        let mut stream = subscribe(&schema, request).await.unwrap();
        while let Some(r) = stream.next().await {
            plain.push(render(&r));
        }
    }
    for limits in [false, true] {
        let hooks = Arc::new(Hooks::default());
        let probe = Arc::new(SubscriptionPlanProbe::observe());
        let mut request = ExecutionRequest::new(query).instrumentation(hooks.clone());
        if limits {
            request = request
                .instrumentation(Arc::new(artemis_core::MaxDepthInstrumentation::new(10)))
                .instrumentation(Arc::new(artemis_core::MaxComplexityInstrumentation::new(
                    100,
                )));
        }
        request.data.insert(Events(events.clone()));
        request.data.insert_arc(Arc::clone(&probe));
        let mut stream = subscribe(&schema, request).await.unwrap();
        let mut got = Vec::new();
        while let Some(r) = stream.next().await {
            got.push(render(&r));
        }
        assert_eq!(probe.compiled(), Some(false));
        assert_eq!(got, plain);
        let log = hooks.log.lock().unwrap().join(", ");
        assert_eq!(
            log,
            "start, field leaf, field i, field s, end, start, field leaf, field i, field s, end"
        );
    }
}

/// Depth and complexity limits reject at subscribe time, before any plan.
#[tokio::test]
async fn limits_are_enforced_at_subscribe_time() {
    let schema = build_schema(MATRIX_SDL);
    for inst in [
        Arc::new(artemis_core::MaxDepthInstrumentation::new(1)) as Arc<dyn Instrumentation>,
        Arc::new(artemis_core::MaxComplexityInstrumentation::new(1)),
    ] {
        let probe = Arc::new(SubscriptionPlanProbe::observe());
        let mut request =
            ExecutionRequest::new("subscription { box { leaf { i } } }").instrumentation(inst);
        request.data.insert(Events(vec![json("{}")]));
        request.data.insert_arc(Arc::clone(&probe));
        let error = subscribe(&schema, request).await.unwrap_err();
        assert!(error.data.is_none() && !error.errors.is_empty());
        assert_eq!(
            probe.compiled(),
            None,
            "rejected before CreateSourceEventStream"
        );
    }
}
