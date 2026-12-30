//! Regression tests for `SchemaIndex` root-operation resolution and type/extension
//! kind handling (`spec/SdlIndex.tla`).

use artemis_server::{DiagnosticCode as C, Request, Server};

use crate::common::{build_err, data, problems};

/// `ImplicitQueryPreserved`: `extend schema { mutation: CustomMutation }`
/// without an explicit `schema { ... }` block must keep the implicit default
/// `type Query` root rather than suppressing it.
#[test]
fn extend_schema_mutation_preserves_implicit_query_root() {
    let server = Server::builder()
        .sdl(
            r"
            type Query { hello: String! }
            type CustomMutation { set: String! }
            extend schema { mutation: CustomMutation }
            ",
        )
        .query("hello", |_| Ok("world"))
        .mutation("set", |_| Ok("done"))
        .build()
        .expect("extend schema should preserve implicit Query root");

    assert_eq!(
        data(&server, Request::new("{ hello }")),
        r#"{"hello":"world"}"#
    );
    assert_eq!(
        data(&server, Request::new("mutation { set }")),
        r#"{"set":"done"}"#
    );
}

/// `ImplicitQueryPreserved` + `SchemaExtensionRootPreserved`: when both
/// `type Mutation` and `extend schema { mutation: CustomMutation }` exist
/// without `schema { ... }`, `Query` resolves to implicit `Query`, `Mutation`
/// operation resolves to `CustomMutation`, and ordinary `type Mutation` is not
/// treated as a root type.
#[test]
fn extend_schema_overrides_default_mutation_without_suppressing_query() {
    let server = Server::builder()
        .sdl(
            r"
            type Query { hello: String! }
            type Mutation { plainField: String! }
            type CustomMutation { set: String! }
            extend schema { mutation: CustomMutation }
            ",
        )
        .query("hello", |_| Ok("hi"))
        .mutation("set", |_| Ok("ok"))
        .build()
        .expect("ordinary Mutation type should not require root resolvers");

    assert_eq!(
        data(&server, Request::new("{ hello }")),
        r#"{"hello":"hi"}"#
    );
    assert_eq!(
        data(&server, Request::new("mutation { set }")),
        r#"{"set":"ok"}"#
    );
}

/// `NoMissingRoot`: a missing explicit query root must not be treated as a valid
/// query root by federation reserved-field verification.
#[test]
fn missing_query_root_is_not_treated_as_valid_federation_query_root() {
    let err = build_err(
        Server::builder()
            .sdl(
                r#"
                extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
                schema { query: MissingQ }
                type User @key(fields: "id") { id: ID! }
                "#,
            )
            .resolver("MissingQ", "_service", |_| Ok("nope")),
    );

    assert!(
        err.diagnostics.iter().all(|d| d.code != C::ReservedField),
        "missing query root must not trigger ReservedField: {err}"
    );
    assert!(
        err.diagnostics.iter().any(|d| {
            d.code == C::UnknownType && d.coordinate.as_deref() == Some("MissingQ._service")
        }),
        "expected UnknownType on MissingQ._service: {err}"
    );
}

/// `ResolvedRootIsObject`: a non-Object explicit query root must not be treated
/// as a valid query root by federation reserved-field verification.
#[test]
fn non_object_query_root_is_not_treated_as_valid_federation_query_root() {
    let err = build_err(
        Server::builder()
            .sdl(
                r#"
                extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
                schema { query: BadScalar }
                scalar BadScalar
                type User @key(fields: "id") { id: ID! }
                "#,
            )
            .resolver("BadScalar", "_service", |_| Ok("nope")),
    );

    assert!(
        err.diagnostics.iter().all(|d| d.code != C::ReservedField),
        "non-Object query root must not trigger ReservedField: {err}"
    );
    assert!(
        err.diagnostics.iter().any(|d| {
            d.code == C::NotAnObjectType && d.coordinate.as_deref() == Some("BadScalar._service")
        }),
        "expected NotAnObjectType on BadScalar._service: {err}"
    );
}

/// `NoMismatchedExtensionLeak`: a mismatched `extend type` on an interface must
/// not pollute `implementers()` hints in `NotAnObjectType` diagnostics.
#[test]
fn mismatched_extension_does_not_leak_interface_into_implementers_hint() {
    let err = build_err(
        Server::builder()
            .sdl("extend type Node implements Marker { ghost: String }")
            .sdl("type Query { ok: String! } interface Node { id: ID! } interface Marker { id: ID! }")
            .query("ok", |_| Ok("ok"))
            .resolver("Marker", "id", |_| Ok("1")),
    );

    let diag = err
        .diagnostics
        .iter()
        .find(|d| d.code == C::NotAnObjectType && d.coordinate.as_deref() == Some("Marker.id"))
        .expect("expected NotAnObjectType on Marker.id");
    assert!(
        !diag.message.contains("Node"),
        "interface Node must not be suggested as an implementing object type: {}",
        diag.message
    );
}

/// `NoMismatchedExtensionLeak`: a mismatched `extend interface Query` must not
/// attach phantom fields onto `type Query` and trigger spurious `MissingResolver`.
#[test]
fn mismatched_extension_does_not_leak_phantom_fields_into_verification() {
    let err = build_err(
        Server::builder()
            .sdl("type Query { ok: String! }")
            .sdl("extend interface Query { ghost: String! }")
            .query("ok", |_| Ok("ok")),
    );

    assert_eq!(
        problems(&err),
        [(C::InvalidSchema, None)],
        "mismatched extension must not emit MissingResolver for Query.ghost: {err}"
    );
}

/// `ExplicitSchemaIgnoresDefaults`: an explicit `schema { query: CustomQ }`
/// suppresses implicit `Mutation` / `Subscription` defaults, so ordinary types
/// with those names do not require root resolvers.
#[test]
fn explicit_schema_suppresses_implicit_default_roots() {
    let server = Server::builder()
        .sdl(
            r"
            schema { query: CustomQ }
            type CustomQ { ok: String! }
            type Mutation { ordinary: String! }
            type Subscription { alsoOrdinary: String! }
            ",
        )
        .query("ok", |_| Ok("yes"))
        .build()
        .expect("default-named types must not be treated as roots under explicit schema");

    assert_eq!(data(&server, Request::new("{ ok }")), r#"{"ok":"yes"}"#);
}

/// `SharedRootRecognizedForBothOps`: a single object type bound to both
/// `query` and `mutation` via `schema` + `extend schema` is recognized by
/// `SchemaIndex` for both operations without spurious registration errors
/// (leaving only GraphQL §3.3.1's unique-root-types schema error).
#[test]
fn shared_root_for_query_and_mutation_recognized_for_both_ops() {
    let err = build_err(
        Server::builder()
            .sdl(
                r"
                schema { query: Root }
                extend schema { mutation: Root }
                type Root { ping: String! flip: String! }
                ",
            )
            .query("ping", |_| Ok("pong"))
            .mutation("flip", |_| Ok("flop")),
    );

    assert_eq!(
        problems(&err),
        [(C::InvalidSchema, None)],
        "both query and mutation registrations on shared Root should verify cleanly: {err}"
    );
}

/// `MissingDeclaredRootClassified` & `NonObjectDeclaredRootClassified`:
/// registering a root resolver via `.query(...)` / `.mutation(...)` when the
/// declared root is missing or non-Object reports the specific root diagnostic
/// (with `did_you_mean` hints restricted to Object types).
#[test]
fn root_resolver_diagnostics_explain_missing_and_non_object_roots() {
    let missing_err = build_err(
        Server::builder()
            .sdl(
                r"
                schema { query: Roo }
                type Root { ok: String! }
                scalar Roop
                ",
            )
            .query("ok", |_| Ok("x")),
    );
    let diag = missing_err
        .diagnostics
        .iter()
        .find(|d| d.code == C::UnknownType && d.coordinate.as_deref() == Some("Roo.ok"))
        .expect("expected UnknownType for missing declared root");
    assert!(
        diag.message
            .contains("query root type \"Roo\" is not defined")
            && diag.message.contains("Did you mean \"Root\"?"),
        "unexpected missing-root message: {}",
        diag.message
    );

    let bad_kind_err = build_err(
        Server::builder()
            .sdl(
                r"
                schema { query: BadScalar }
                scalar BadScalar
                ",
            )
            .query("ok", |_| Ok("x")),
    );
    let diag = bad_kind_err
        .diagnostics
        .iter()
        .find(|d| d.code == C::NotAnObjectType && d.coordinate.as_deref() == Some("BadScalar.ok"))
        .expect("expected NotAnObjectType for non-Object declared root");
    assert!(
        diag.message
            .contains("\"BadScalar\" is a scalar; query root type must be an object type"),
        "unexpected non-object root message: {}",
        diag.message
    );
}

/// A declared root whose type is missing or non-Object still names its fields,
/// so registering one twice reports the root problem once plus the duplicate.
#[test]
fn duplicate_registrations_on_unusable_roots_are_still_reported() {
    for (sdl, code, coordinate) in [
        ("schema { query: Gone }", C::UnknownType, "Gone.a"),
        (
            "schema { query: Bad } scalar Bad",
            C::NotAnObjectType,
            "Bad.a",
        ),
        (
            "schema { query: String } type String { a: Int }",
            C::NotAnObjectType,
            "String.a",
        ),
    ] {
        let err = build_err(
            Server::builder()
                .sdl(sdl)
                .query("a", |_| Ok(1))
                .query("a", |_| Ok(2)),
        );
        let on_field: Vec<_> = err
            .diagnostics
            .iter()
            .filter(|d| d.coordinate.as_deref() == Some(coordinate))
            .map(|d| d.code)
            .collect();
        assert_eq!(on_field, [code, C::DuplicateResolver], "{sdl}: {err}");
    }
}

/// When the source defining a declared root does not parse, the root is not
/// reported as missing, but duplicates registered on it still are.
#[test]
fn duplicate_registrations_on_a_root_in_an_unparsed_source_are_still_reported() {
    let err = build_err(
        Server::builder()
            .sdl("schema { query: Q }")
            .sdl("type Q { a: Int")
            .query("a", |_| Ok(1))
            .query("a", |_| Ok(2)),
    );
    let codes: Vec<_> = problems(&err).into_iter().map(|(code, _)| code).collect();
    assert_eq!(codes, [C::SdlSyntax, C::DuplicateResolver], "{err}");
}

/// Duplicate root operation bindings (`schema { query: A } extend schema { query: B }`
/// in either order, inside one `schema` block, or across `extend schema` blocks)
/// keep first-wins (matching `artemis-core`, with `schema` taking precedence
/// over `extend schema`) so verification checks resolvers against the winning
/// root rather than emitting bogus errors for the losing duplicate root.
#[test]
fn duplicate_root_bindings_keep_first_wins_in_verification() {
    for (label, sources) in [
        (
            "schema then extend schema",
            vec![
                "schema { query: A } type A { ok: String! } type B { other: String! }",
                "extend schema { query: B }",
            ],
        ),
        (
            "extend schema then schema",
            vec![
                "extend schema { query: B }",
                "schema { query: A } type A { ok: String! } type B { other: String! }",
            ],
        ),
        (
            "duplicate inside one schema block",
            vec!["schema { query: A, query: B } type A { ok: String! } type B { other: String! }"],
        ),
    ] {
        let mut builder = Server::builder();
        for sdl in sources {
            builder = builder.sdl(sdl);
        }
        let err = build_err(builder.query("ok", |_| Ok("hi")));
        assert_eq!(
            problems(&err),
            [(C::InvalidSchema, None)],
            "{label}: expected only InvalidSchema (no bogus UnknownField/MissingResolver on B): {err}"
        );
        assert!(
            err.diagnostics[0]
                .message
                .contains("Must provide only one query type in schema."),
            "{label}: {err}"
        );
    }

    // Duplicate across two `extend schema` blocks preserves implicit `Query`
    // and keeps the first `extend schema` mutation root (`M1`).
    let err = build_err(
        Server::builder()
            .sdl(
                r"
                type Query { ok: String! }
                type M1 { set: String! }
                type M2 { other: String! }
                extend schema { mutation: M1 }
                extend schema { mutation: M2 }
                ",
            )
            .query("ok", |_| Ok("hi"))
            .mutation("set", |_| Ok("done")),
    );
    assert_eq!(
        problems(&err),
        [(C::InvalidSchema, None)],
        "expected only InvalidSchema for duplicate extend schema mutation: {err}"
    );
    assert!(
        err.diagnostics[0]
            .message
            .contains("Must provide only one mutation type in schema."),
        "{err}"
    );
}

/// When the first-wins root in a duplicate binding is missing or non-Object and
/// the losing duplicate is a valid Object, verification reports the root
/// problem on the first-wins binding and does not treat the losing duplicate as
/// a valid root.
#[test]
fn duplicate_root_with_unusable_first_does_not_promote_second() {
    let missing_first = build_err(
        Server::builder()
            .sdl(
                r"
                schema { query: MissingA }
                extend schema { query: ValidB }
                type ValidB { ok: String! }
                ",
            )
            .query("ok", |_| Ok("hi")),
    );
    assert!(
        missing_first.diagnostics.iter().any(|d| {
            d.code == C::UnknownType
                && d.coordinate.as_deref() == Some("MissingA.ok")
                && d.message
                    .contains("query root type \"MissingA\" is not defined")
        }),
        "expected UnknownType on MissingA.ok: {missing_first}"
    );
    assert!(
        missing_first
            .diagnostics
            .iter()
            .all(|d| d.coordinate.as_deref() != Some("ValidB.ok")),
        "losing duplicate ValidB must not be verified as the query root: {missing_first}"
    );

    let non_object_first = build_err(
        Server::builder()
            .sdl(
                r"
                schema { query: BadScalar }
                extend schema { query: ValidB }
                scalar BadScalar
                type ValidB { ok: String! }
                ",
            )
            .query("ok", |_| Ok("hi")),
    );
    assert!(
        non_object_first.diagnostics.iter().any(|d| {
            d.code == C::NotAnObjectType
                && d.coordinate.as_deref() == Some("BadScalar.ok")
                && d.message.contains("\"BadScalar\" is a scalar")
        }),
        "expected NotAnObjectType on BadScalar.ok: {non_object_first}"
    );
}

/// Duplicate subscription roots keep the first-wins subscription root for
/// `ResolverOnSubscriptionField` and ordinary field verification.
#[test]
fn duplicate_subscription_root_keeps_first_wins() {
    let err = build_err(
        Server::builder()
            .sdl(
                r"
                type Query { ok: String! }
                type SubA { tick: Int! }
                type SubB { tock: Int! }
                extend schema { subscription: SubA }
                extend schema { subscription: SubB }
                ",
            )
            .query("ok", |_| Ok("hi"))
            .resolver("SubA", "tick", |_| Ok(1))
            .resolver("SubB", "tock", |_| Ok(2)),
    );
    assert!(
        err.diagnostics.iter().any(|d| {
            d.code == C::ResolverOnSubscriptionField && d.coordinate.as_deref() == Some("SubA.tick")
        }),
        "expected ResolverOnSubscriptionField on first-wins SubA.tick: {err}"
    );
    assert!(
        err.diagnostics.iter().all(|d| {
            !(d.code == C::ResolverOnSubscriptionField
                && d.coordinate.as_deref() == Some("SubB.tock"))
        }),
        "losing duplicate SubB must not be treated as the subscription root: {err}"
    );
}

/// `artemis-core` ignores a repeated `schema { ... }` definition entirely, so
/// its bindings must neither displace an `extend schema` root nor turn an
/// otherwise unbound operation into a root.
#[test]
fn repeated_schema_definition_does_not_bind_roots() {
    const TYPES: &str =
        "type Q { ok: String! } type M1 { set: String! } type M2 { other: String! }";
    for sources in [
        [
            "schema { query: Q }",
            "schema { mutation: M2 }",
            "extend schema { mutation: M1 }",
        ],
        [
            "extend schema { mutation: M1 }",
            "schema { query: Q }",
            "schema { mutation: M2 }",
        ],
    ] {
        let mut builder = Server::builder().sdl(TYPES);
        for sdl in sources {
            builder = builder.sdl(sdl);
        }
        let err = build_err(
            builder
                .query("ok", |_| Ok("hi"))
                .mutation("set", |_| Ok("done")),
        );
        assert_eq!(
            problems(&err),
            [(C::InvalidSchema, None)],
            "{sources:?}: {err}"
        );
        assert!(
            err.diagnostics[0]
                .message
                .contains("Must provide only one schema definition."),
            "{sources:?}: {err}"
        );
    }
}
