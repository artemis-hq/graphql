//! Regression tests for implicit-state bugs in [`TypeRegistry`].
//!
//! Each test reproduces a counterexample trace found by the as-is TLA+ models
//! in `spec/asis/TypeRegistrationAsIs.tla` and `spec/asis/SchemaEmissionAsIs.tla`.

use artemis_code_first::{
    DirectiveMeta, EnumMeta, EnumValueMeta, FederationVersion, FieldMeta, ObjectMeta, Schema,
    TypeRef, TypeRegistry,
};
use artemis_parser::{self as ast, parse_type_system};
use artemis_server::Server;
use artemis_test::Tester;

/// R-1 (`HasTypeMatchesDefined`): registering a type directly via
/// `register_object` / `register_enum` / `add_definition` must mark it as seen
/// so `has_type` returns `true` and a subsequent `begin_type` returns `false`.
#[test]
fn r1_direct_registration_marks_type_as_seen() {
    let mut reg = TypeRegistry::new();
    reg.register_object(ObjectMeta::new("Book").field(FieldMeta::new(
        "id",
        TypeRef::non_null(TypeRef::named("ID")),
    )));
    assert!(
        reg.has_type("Book"),
        "has_type must be true after register_object"
    );
    assert!(
        !reg.begin_type("Book"),
        "begin_type must return false for an already-registered object"
    );

    reg.register_enum(EnumMeta::new("Role").value(EnumValueMeta::new("ADMIN")));
    assert!(
        reg.has_type("Role"),
        "has_type must be true after register_enum"
    );
    assert!(
        !reg.begin_type("Role"),
        "begin_type must return false for an already-registered enum"
    );
}

/// R-2 (`AtMostOneTypeDef`): duplicate registrations of the same type name
/// (whether same kind or conflicting kind, or mixed with `add_definition`)
/// must never emit duplicate `TypeDefinition` nodes for the same name.
#[test]
fn r2_duplicate_type_registrations_do_not_emit_duplicate_definitions() {
    let schema = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.register_enum(EnumMeta::new("Status").value(EnumValueMeta::new("OPEN")));
            // Duplicate enum registration with the same name:
            reg.register_enum(EnumMeta::new("Status").value(EnumValueMeta::new("CLOSED")));

            // Object followed by a conflicting non-object registration under the same name:
            reg.register_object(ObjectMeta::new("Thing").field(FieldMeta::new(
                "id",
                TypeRef::non_null(TypeRef::named("ID")),
            )));
            reg.register_enum(EnumMeta::new("Thing").value(EnumValueMeta::new("A")));

            // Raw AST definition followed by register_object with the same name:
            let raw_doc = parse_type_system("type RawObj { id: ID! }")
                .into_result()
                .expect("valid SDL");
            for def in raw_doc.definitions {
                reg.add_definition(def);
            }
            reg.register_object(ObjectMeta::new("RawObj").field(FieldMeta::new(
                "extra",
                TypeRef::non_null(TypeRef::named("String")),
            )));

            reg.register_object(
                ObjectMeta::new("Query")
                    .field(FieldMeta::new("status", TypeRef::named("Status")))
                    .field(FieldMeta::new("thing", TypeRef::named("Thing")))
                    .field(FieldMeta::new("raw", TypeRef::named("RawObj"))),
            );
            reg.add_registration(|b: artemis_server::ServerBuilder| {
                b.query("status", |_| Ok(artemis_server::Value::Null))
                    .query("thing", |_| Ok(artemis_server::Value::Null))
                    .query("raw", |_| Ok(artemis_server::Value::Null))
            });
        })
        .build();

    let count_named = |target: &str| {
        schema
            .document()
            .definitions
            .iter()
            .filter(|d| matches!(d, ast::Definition::Type(td) if td.name().as_str() == target))
            .count()
    };

    assert_eq!(
        count_named("Status"),
        1,
        "Status must be defined once:\n{}",
        schema.to_sdl()
    );
    assert_eq!(
        count_named("Thing"),
        1,
        "Thing must be defined once:\n{}",
        schema.to_sdl()
    );
    assert_eq!(
        count_named("RawObj"),
        1,
        "RawObj must be defined once:\n{}",
        schema.to_sdl()
    );

    // Schema must build cleanly without "There can be only one type named ..." errors.
    schema
        .into_server_builder()
        .build()
        .expect("schema must not contain duplicate type definitions");
}

/// R-3a (`AugmentationsNeverOverwritten`): calling `register_object` a second
/// time for an already-registered object must NOT overwrite `definitions[idx]`
/// and wipe out previously applied `augment_object` / `add_interface_impl`
/// fields, directives, and interfaces.
#[test]
fn r3a_reregistering_object_preserves_applied_augmentations() {
    let schema = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.begin_type("Book");
            reg.register_object(ObjectMeta::new("Book").field(FieldMeta::new(
                "id",
                TypeRef::non_null(TypeRef::named("ID")),
            )));
            reg.augment_object(
                "Book",
                vec![FieldMeta::new(
                    "computed",
                    TypeRef::non_null(TypeRef::named("String")),
                )],
                vec![DirectiveMeta::shareable()],
                vec!["Node".to_owned()],
            );
            // Second register_object for the same type name:
            reg.register_object(ObjectMeta::new("Book").field(FieldMeta::new(
                "id",
                TypeRef::non_null(TypeRef::named("ID")),
            )));
            reg.register_object(
                ObjectMeta::new("Query").field(FieldMeta::new("book", TypeRef::named("Book"))),
            );
        })
        .build();

    let sdl = schema.to_sdl();
    assert!(
        sdl.contains("computed: String!"),
        "augmented field was wiped by second register_object:\n{sdl}"
    );
    assert!(
        sdl.contains("implements Node"),
        "augmented interface was wiped by second register_object:\n{sdl}"
    );
    assert!(
        sdl.contains("@shareable"),
        "augmented directive was wiped by second register_object:\n{sdl}"
    );
}

/// R-3b (`AugmentationsPreserved`): augmentations queued for an external /
/// SDL-defined object (never registered via `register_object`) or for an object
/// added via `add_definition` must not be silently dropped at `into_parts()`.
#[test]
fn r3b_pending_augmentations_are_not_dropped_on_finalize() {
    // Case 1: External SDL-defined object augmented via `add_interface_impl` / `augment_object`
    // (for example a hybrid subgraph where a code-first `#[derive(Interface)]` lists
    // an `External<LegacyUser>` variant).
    let code_first = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.register_interface(artemis_code_first::InterfaceMeta::new("Node").field(
                FieldMeta::new("id", TypeRef::non_null(TypeRef::named("ID"))),
            ));
            reg.add_interface_impl("LegacyUser", "Node");
            reg.augment_object(
                "LegacyUser",
                vec![FieldMeta::new(
                    "badge",
                    TypeRef::non_null(TypeRef::named("String")),
                )],
                vec![],
                vec![],
            );
        })
        .build();

    let sdl = code_first.to_sdl();
    assert!(
        sdl.contains("extend type LegacyUser implements Node"),
        "pending augmentation for external type was dropped:\n{sdl}"
    );
    assert!(
        sdl.contains("badge: String!"),
        "pending augmented field for external type was dropped:\n{sdl}"
    );

    // Hybrid server with SDL-defined LegacyUser must build and validate `implements Node`.
    let server = Server::builder()
        .sdl("type Query { user: LegacyUser } type LegacyUser { id: ID! }")
        .query("user", |_| Ok(artemis_server::Value::Null))
        .register(code_first)
        .build()
        .expect("hybrid schema with augmented external object builds cleanly");
    Tester::new(server)
        .execute_blocking("{ user { id } }")
        .assert_ok();

    // Case 2: Raw AST object added via `add_definition` before/after `augment_object`.
    let raw_augmented = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.augment_object(
                "RawBefore",
                vec![FieldMeta::new(
                    "augBefore",
                    TypeRef::non_null(TypeRef::named("String")),
                )],
                vec![],
                vec![],
            );
            let doc = parse_type_system(
                "type RawBefore { id: ID! } type RawAfter { id: ID! } type Query { ok: Boolean! }",
            )
            .into_result()
            .expect("valid SDL");
            for def in doc.definitions {
                reg.add_definition(def);
            }
            reg.augment_object(
                "RawAfter",
                vec![FieldMeta::new(
                    "augAfter",
                    TypeRef::non_null(TypeRef::named("String")),
                )],
                vec![],
                vec![],
            );
        })
        .build();

    let raw_sdl = raw_augmented.to_sdl();
    assert!(
        raw_sdl.contains("augBefore: String!"),
        "pending augmentation before add_definition was dropped:\n{raw_sdl}"
    );
    assert!(
        raw_sdl.contains("augAfter: String!"),
        "augmentation after add_definition was dropped:\n{raw_sdl}"
    );
}

/// R-4 (`NoPhantomFederationImport`): a federation directive on an augmentation
/// must not produce a phantom `extend schema @link(import: [...])` when the
/// target type is a non-object (so the augmentation cannot be emitted) or when
/// an object is re-registered.
#[test]
fn r4_no_phantom_federation_import_from_unemitted_augmentation() {
    let schema = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            // Augment with a federation directive, then register the same name as an enum
            // (a non-object type that cannot be augmented as an object).
            reg.augment_object(
                "Status",
                vec![FieldMeta::new("x", TypeRef::named("String"))],
                vec![DirectiveMeta::shareable()],
                vec![],
            );
            reg.register_enum(EnumMeta::new("Status").value(EnumValueMeta::new("ACTIVE")));
            reg.register_object(
                ObjectMeta::new("Query").field(FieldMeta::new("status", TypeRef::named("Status"))),
            );
        })
        .build();

    let sdl = schema.to_sdl();
    assert!(
        !sdl.contains("@link"),
        "phantom @link import for unemitted @shareable directive:\n{sdl}"
    );
}

/// S-1 (`ExplicitFederationHonored`): calling `set_federation(v)` after
/// `disable_federation_link()` must honor the explicit enable instead of
/// leaving the stale `suppress_federation_link` flag set.
#[test]
fn s1_set_federation_after_disable_re_enables_link() {
    let schema = Schema::builder()
        .disable_federation_link()
        .federation(FederationVersion::V2_7)
        .configure(|reg: &mut TypeRegistry| {
            reg.register_object(ObjectMeta::new("Query").field(FieldMeta::new(
                "ok",
                TypeRef::non_null(TypeRef::named("Boolean")),
            )));
        })
        .build();

    let sdl = schema.to_sdl();
    assert!(
        sdl.contains("extend schema @link(url: \"https://specs.apollo.dev/federation/v2.7\")"),
        "explicit federation(V2_7) after disable_federation_link was silently ignored:\n{sdl}"
    );
}

/// S-2 (`SchemaDefPreservesRegisteredRoots`): when a custom root name triggers
/// an explicit `schema { ... }` block, any default-named root objects (`Query`,
/// `Mutation`, `Subscription`) registered via `register_object` must be
/// included so GraphQL does not drop them.
#[test]
fn s2_custom_root_schema_def_preserves_registered_default_roots() {
    let schema = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.register_object(ObjectMeta::new("Query").field(FieldMeta::new(
                "ok",
                TypeRef::non_null(TypeRef::named("Boolean")),
            )));
            reg.set_mutation_type("AppMutation");
            reg.register_object(ObjectMeta::new("AppMutation").field(FieldMeta::new(
                "ping",
                TypeRef::non_null(TypeRef::named("Boolean")),
            )));
            reg.add_registration(|b: artemis_server::ServerBuilder| {
                b.query("ok", |_| Ok(true))
                    .resolver("AppMutation", "ping", |_| Ok(true))
            });
        })
        .build();

    let sdl = schema.to_sdl();
    assert!(
        sdl.contains("query: Query"),
        "explicit schema block omitted registered Query root:\n{sdl}"
    );
    assert!(
        sdl.contains("mutation: AppMutation"),
        "explicit schema block missing AppMutation root:\n{sdl}"
    );

    let server = schema
        .into_server_builder()
        .build()
        .expect("schema with registered Query and custom AppMutation must build cleanly");
    Tester::new(server)
        .execute_blocking("{ ok }")
        .assert_ok()
        .assert_data(r#"{"ok":true}"#);
}

/// Queueing an augmentation before `begin_type` must leave `has_type` false so
/// a subsequent macro `GraphQLType::register` still passes `begin_type` and
/// drains the pending augmentation into the object definition.
#[test]
fn pending_augmentation_before_begin_type_does_not_block_registration() {
    let schema = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.add_interface_impl("Book", "Node");
            assert!(
                !reg.has_type("Book"),
                "pending augmentation alone must not mark Book as seen"
            );
            assert!(
                reg.begin_type("Book"),
                "begin_type must still succeed after pending augmentation"
            );
            assert!(
                !reg.begin_type("Book"),
                "second begin_type must return false"
            );
            reg.register_object(ObjectMeta::new("Book").field(FieldMeta::new(
                "id",
                TypeRef::non_null(TypeRef::named("ID")),
            )));
            reg.register_object(
                ObjectMeta::new("Query").field(FieldMeta::new("book", TypeRef::named("Book"))),
            );
        })
        .build();

    let sdl = schema.to_sdl();
    assert!(sdl.contains("type Book implements Node"), "{sdl}");
    assert!(!sdl.contains("extend type Book"), "{sdl}");
}

/// Empty `augment_object` calls (such as `#[object(complex)]` containing only
/// an `#[entity]` resolver) must not queue a pending entry or emit an empty
/// `extend type` on finalization.
#[test]
fn empty_augmentation_is_a_noop() {
    let schema = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.augment_object("Ghost", vec![], vec![], vec![]);
            reg.register_object(ObjectMeta::new("Query").field(FieldMeta::new(
                "ok",
                TypeRef::non_null(TypeRef::named("Boolean")),
            )));
        })
        .build();

    let sdl = schema.to_sdl();
    assert!(!sdl.contains("Ghost"), "empty augmentation emitted:\n{sdl}");
}

/// Flushed pending augmentations carrying federation directives must record
/// their federation imports before `@link` emission so the emitted `@link`
/// matches the emitted `extend type`.
#[test]
fn flushed_pending_augmentation_emits_matching_federation_import() {
    let schema = Schema::builder()
        .configure(|reg: &mut TypeRegistry| {
            reg.augment_object(
                "ExternalProduct",
                vec![
                    FieldMeta::new("badge", TypeRef::non_null(TypeRef::named("String")))
                        .directive(DirectiveMeta::shareable()),
                ],
                vec![],
                vec![],
            );
        })
        .build();

    let sdl = schema.to_sdl();
    assert!(
        sdl.contains("extend schema @link(url: \"https://specs.apollo.dev/federation/v2.3\", import: [\"@shareable\"])"),
        "missing @link import for flushed pending augmentation:\n{sdl}"
    );
    assert!(
        sdl.contains("extend type ExternalProduct"),
        "missing extend type for flushed pending augmentation:\n{sdl}"
    );
    assert!(
        sdl.contains("badge: String! @shareable"),
        "missing augmented field:\n{sdl}"
    );
}
