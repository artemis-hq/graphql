//! Validation of `@defer` / `@stream`, ported from the graphql-js 17 rule
//! tests (`DeferStreamDirectiveOnRootFieldRule`,
//! `DeferStreamDirectiveOnValidOperationsRule`,
//! `DeferStreamDirectiveLabelRule`, `StreamDirectiveOnListFieldRule` and the
//! stream cases of `OverlappingFieldsCanBeMergedRule`), first written from
//! memory of those files, since checked against graphql-js's `17.x.x`
//! branch (`src/validation/__tests__/DeferStreamDirective*-test.ts`): the
//! messages match; the `@skip` / `@include` exemption in subscriptions was
//! missing and is now tested. Artemis adds one rule: a literal negative
//! `initialCount` is rejected (graphql-js reports it at execution).

use artemis_core::{Schema, SchemaBuilder, validate, validate_with_source};

const SDL: &str = r"
type Message { body: String sender: String }
type Friend { id: ID name: String }
type Query {
  message: Message
  messages: [Message]
  friends: [Friend]
  scalarList: [String]
  name: String
}
type Mutation { mutationField: Message mutationListField: [Message] }
type Subscription { subscriptionField: Message subscriptionListField: [Message] }
";

fn schema() -> Schema {
    SchemaBuilder::new()
        .add_sdl(SDL)
        .incremental_delivery(true)
        .build()
        .expect("schema")
}

fn errors(query: &str) -> Vec<String> {
    let document = artemis_parser::parse(query)
        .into_result()
        .expect("valid syntax");
    validate_with_source(&schema(), &document, Some(query))
        .into_iter()
        .map(|e| {
            let locations: Vec<String> = e
                .locations
                .iter()
                .map(|l| format!("{}:{}", l.line, l.column))
                .collect();
            format!("{} @ {}", e.message, locations.join(","))
        })
        .collect()
}

fn ok(query: &str) {
    assert_eq!(errors(query), Vec::<String>::new(), "{query}");
}

// -- DeferStreamDirectiveOnRootFieldRule -------------------------------------

#[test]
fn defer_fragment_spread_on_root_query_field_is_allowed() {
    ok("{ ...rootQueryFragment @defer } fragment rootQueryFragment on Query { message { body } }");
}

#[test]
fn defer_inline_fragment_on_root_query_field_is_allowed() {
    ok("{ ... @defer { name } }");
}

#[test]
fn defer_on_root_mutation_field_is_rejected() {
    assert_eq!(
        errors(
            "mutation { ...rootFragment @defer } fragment rootFragment on Mutation { mutationField { body } }"
        ),
        [r#"Defer directive cannot be used on root mutation type "Mutation". @ 1:28"#]
    );
}

#[test]
fn defer_on_nested_mutation_field_is_allowed() {
    ok("mutation { mutationField { ... @defer { body } } }");
}

#[test]
fn defer_on_root_subscription_field_is_rejected() {
    let errs = errors(
        "subscription { ...rootFragment @defer } fragment rootFragment on Subscription { subscriptionField { body } }",
    );
    assert!(
        errs.contains(
            &r#"Defer directive cannot be used on root subscription type "Subscription". @ 1:32"#
                .to_owned()
        ),
        "{errs:#?}"
    );
}

#[test]
fn stream_on_root_mutation_and_subscription_fields_is_rejected() {
    assert_eq!(
        errors("mutation { mutationListField @stream { body } }"),
        [r#"Stream directive cannot be used on root mutation type "Mutation". @ 1:30"#]
    );
    let errs = errors("subscription { subscriptionListField @stream { body } }");
    assert!(
        errs.contains(
            &r#"Stream directive cannot be used on root subscription type "Subscription". @ 1:38"#
                .to_owned()
        ),
        "{errs:#?}"
    );
}

#[test]
fn stream_on_nested_mutation_field_is_allowed() {
    ok(
        "mutation M { mutationField { ... @defer { body } } } query Q { messages @stream { body } }",
    );
}

// -- DeferStreamDirectiveOnValidOperationsRule --------------------------------

#[test]
fn defer_in_subscription_is_rejected_unless_disableable() {
    assert_eq!(
        errors("subscription { subscriptionField { ... @defer { body } } }"),
        [
            "Defer directive not supported on subscription operations. Disable `@defer` by setting the `if` argument to `false`. @ 1:40"
        ]
    );
    ok("subscription { subscriptionField { ... @defer(if: false) { body } } }");
    ok("subscription ($d: Boolean!) { subscriptionField { ... @defer(if: $d) { body } } }");
}

#[test]
fn defer_in_fragment_used_by_a_subscription_is_rejected() {
    assert_eq!(
        errors(
            "subscription { subscriptionField { ...F } } fragment F on Message { ... @defer { body } }"
        ),
        [
            "Defer directive not supported on subscription operations. Disable `@defer` by setting the `if` argument to `false`. @ 1:73"
        ]
    );
    // The same fragment used only by a query is fine.
    ok("query { message { ...F } } fragment F on Message { ... @defer { body } }");
}

/// graphql-js 17 (`DeferStreamDirectiveOnValidOperationsRule-test.ts`,
/// "Defer fragment spread with @skip..." / "...@include..." and "Defer in
/// fragment spread nested under ..."): a selection that can be skipped
/// exempts itself and everything under it, fragments included.
#[test]
fn defer_in_subscription_under_a_skippable_selection_is_allowed() {
    let reject = |q: &str| {
        let errs = errors(q);
        assert!(
            errs.iter()
                .any(|e| e.contains("not supported on subscription operations")),
            "{q}: {errs:#?}"
        );
    };
    let frag = "fragment F on Message { body }";
    let outer = "fragment O on Message { ...F @defer } fragment F on Message { body }";
    // On the selection itself.
    ok(&format!(
        "subscription {{ subscriptionField {{ ...F @skip(if: true) @defer }} }} {frag}"
    ));
    ok(&format!(
        "subscription ($v: Boolean!) {{ subscriptionField {{ ...F @skip(if: $v) @defer }} }} {frag}"
    ));
    reject(&format!(
        "subscription {{ subscriptionField {{ ...F @skip(if: false) @defer }} }} {frag}"
    ));
    ok(&format!(
        "subscription {{ subscriptionField {{ ...F @include(if: false) @defer }} }} {frag}"
    ));
    ok(&format!(
        "subscription ($v: Boolean!) {{ subscriptionField {{ ...F @include(if: $v) @defer }} }} {frag}"
    ));
    reject(&format!(
        "subscription {{ subscriptionField {{ ...F @include(if: true) @defer }} }} {frag}"
    ));
    // On an enclosing fragment spread.
    ok(&format!(
        "subscription ($v: Boolean!) {{ subscriptionField {{ ...O @skip(if: $v) }} }} {outer}"
    ));
    ok(&format!(
        "subscription ($v: Boolean!) {{ subscriptionField {{ ...O @include(if: $v) }} }} {outer}"
    ));
    reject(&format!(
        "subscription {{ subscriptionField {{ ...O @skip(if: false) }} }} {outer}"
    ));
    reject(&format!(
        "subscription {{ subscriptionField {{ ...O @include(if: true) }} }} {outer}"
    ));
    // On an enclosing inline fragment (a skippable root field is another
    // rule's error).
    ok(
        "subscription ($v: Boolean!) { subscriptionField { ... @skip(if: $v) { ... @defer { body } } } }",
    );
    ok(
        "subscription ($v: Boolean!) { subscriptionField { ... @include(if: $v) { ... @defer { body } } } }",
    );
    // A fragment also reached without a skippable selection is checked.
    reject(&format!(
        "subscription ($v: Boolean!) {{ subscriptionField {{ ...O @skip(if: $v) ...O }} }} {outer}"
    ));
}

#[test]
fn stream_in_subscription_is_rejected_unless_disableable() {
    assert_eq!(
        errors("subscription { subscriptionListField @stream { body } }")[1],
        "Stream directive not supported on subscription operations. Disable `@stream` by setting the `if` argument to `false`. @ 1:38"
    );
    ok("subscription { subscriptionField { ... @defer(if: false) { body } } }");
    let errs = errors(
        "subscription { subscriptionField { body } } fragment G on Query { messages @stream { body } }",
    );
    // `G` is unused (another rule reports it) but has no subscription use.
    assert!(
        errs.iter().all(|e| !e.contains("subscription operations")),
        "{errs:#?}"
    );
}

// -- DeferStreamDirectiveLabelRule -----------------------------------------------

#[test]
fn labels_must_be_unique() {
    assert_eq!(
        errors(
            r#"{ ... @defer(label: "a") { name } ... @defer(label: "a") { message { body } } }"#
        ),
        [
            r#"Value for arguments "defer(label:)" and "stream(label:)" must be unique across all Defer/Stream directive usages. @ 1:7,1:39"#
        ]
    );
    assert_eq!(
        errors(r#"{ ... @defer(label: "a") { name } scalarList @stream(label: "a") }"#),
        [
            r#"Value for arguments "defer(label:)" and "stream(label:)" must be unique across all Defer/Stream directive usages. @ 1:7,1:46"#
        ]
    );
    ok(r#"{ ... @defer(label: "a") { name } ... @defer(label: "b") { message { body } } }"#);
}

#[test]
fn labels_must_be_static() {
    assert_eq!(
        errors(r"query ($l: String) { ... @defer(label: $l) { name } }"),
        [r#"Argument "@defer(label:)" must be a static string. @ 1:26"#]
    );
}

// -- StreamDirectiveOnListFieldRule ----------------------------------------------

#[test]
fn stream_must_be_on_a_list_field() {
    assert_eq!(
        errors("{ name @stream }"),
        [r#"Directive "@stream" cannot be used on non-list field "Query.name". @ 1:8"#]
    );
    ok("{ scalarList @stream(initialCount: 1) friends @stream { id } }");
}

#[test]
fn literal_negative_initial_count_is_rejected() {
    assert_eq!(
        errors("{ scalarList @stream(initialCount: -1) }"),
        [r#"Argument "@stream(initialCount:)" must be a non-negative integer. @ 1:36"#]
    );
}

// -- OverlappingFieldsCanBeMergedRule ----------------------------------------------

#[test]
fn differing_stream_directives_conflict() {
    let message = r#"Fields "scalarList" conflict because they have differing stream directives. Use different aliases on the fields to fetch both if this was intentional."#;
    for query in [
        "{ scalarList @stream(initialCount: 1) scalarList }",
        "{ scalarList @stream(initialCount: 1) scalarList @stream(initialCount: 2) }",
        r#"{ scalarList @stream(label: "a") scalarList @stream(label: "b") }"#,
    ] {
        let errs = errors(query);
        assert_eq!(errs.len(), 1, "{query}: {errs:#?}");
        assert!(errs[0].starts_with(message), "{query}: {errs:#?}");
    }
    ok("{ scalarList @stream(initialCount: 1) scalarList @stream(initialCount: 1) }");
    ok("{ a: scalarList @stream(initialCount: 1) b: scalarList }");
}

/// Without the schema option the directives are unknown.
#[test]
fn directives_need_the_schema_option() {
    let plain = SchemaBuilder::new().add_sdl(SDL).build().unwrap();
    let document = artemis_parser::parse("{ scalarList @stream ... @defer { name } }")
        .into_result()
        .unwrap();
    let messages: Vec<String> = validate(&plain, &document)
        .into_iter()
        .map(|e| e.message)
        .collect();
    assert_eq!(
        messages,
        [
            r#"Unknown directive "@stream"."#,
            r#"Unknown directive "@defer"."#
        ]
    );
}
