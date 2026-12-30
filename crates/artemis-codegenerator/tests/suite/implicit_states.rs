//! Regression tests for the bugs the models in `spec/` found (see
//! `spec/README.md`). Each fails on PR #26's code.

use std::path::{Path, PathBuf};

use artemis_codegenerator::{CodegenError, Config, Generator};

const SDL: &str = "type Query { apple: Apple banana: Banana }\n\
                   type Apple { x: Int }\n\
                   type Banana { y: Int }\n";

fn render(config: Config) -> Result<String, CodegenError> {
    Generator::new()
        .schema_str("s.graphql", SDL)
        .config(config)
        .render()
}

fn messages(err: &CodegenError) -> Vec<String> {
    err.diagnostics.iter().map(|d| d.message.clone()).collect()
}

fn scratch(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("implicit_states")
        .join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

// ---------------------------------------------------------------------------
// Naming (spec/Naming.tla)
// ---------------------------------------------------------------------------

/// `OrderIndependent`, `NoSilentSuffixFromRename`: renaming `Apple` to
/// `Banana` silently renamed the schema's `Banana` to `Banana2`, while
/// renaming `Banana` to `Apple` was an error — only because `Apple` sorts
/// before `Banana`. Both are errors now.
#[test]
fn a_rename_onto_another_types_name_is_an_error_in_either_direction() {
    for (from, to) in [("Apple", "Banana"), ("Banana", "Apple")] {
        let err = render(Config::new().rename_type(from, to)).unwrap_err();
        assert_eq!(
            messages(&err),
            [format!(
                "rename_type(\"{from}\", \"{to}\"): `{to}` is the generated name of type `{to}`"
            )],
            "{from} -> {to}"
        );
        assert_eq!(
            err.diagnostics[0].help.as_deref(),
            Some(format!("choose another name, or rename `{to}` too").as_str())
        );
    }
    // Renaming both is fine, in either order.
    let code = render(
        Config::new()
            .rename_type("Apple", "Banana")
            .rename_type("Banana", "Cherry"),
    )
    .unwrap();
    let after = |item: &str| &code[code.find(item).unwrap()..];
    assert!(after("pub struct Banana {").contains("pub x: Option<i32>,"));
    assert!(after("pub struct Cherry {").contains("pub y: Option<i32>,"));
    assert!(code.contains("/// The GraphQL object type `Apple`.\n    #[derive(Debug, Clone, PartialEq)]\n    pub struct Banana {"));
    assert!(!code.contains("Banana2"));
}

/// `Distinct`: two renames to one name.
#[test]
fn two_renames_to_one_name_are_an_error() {
    let err = render(
        Config::new()
            .rename_type("Apple", "Fruit")
            .rename_type("Banana", "Fruit"),
    )
    .unwrap_err();
    assert_eq!(
        messages(&err),
        [
            "rename_type(\"Apple\", \"Fruit\"): `rename_type(\"Banana\", \"Fruit\")` gives another type the same name",
            "rename_type(\"Banana\", \"Fruit\"): `rename_type(\"Apple\", \"Fruit\")` gives another type the same name",
        ]
    );
}

/// `ValidIdent`: a keyword was accepted and generated `pub struct type`.
#[test]
fn a_rename_to_a_keyword_is_an_error() {
    for keyword in ["type", "Self", "crate"] {
        let err = render(Config::new().rename_type("Apple", keyword)).unwrap_err();
        assert_eq!(
            messages(&err),
            [format!(
                "rename_type(\"Apple\", \"{keyword}\"): `{keyword}` is a Rust keyword"
            )]
        );
    }
}

// ---------------------------------------------------------------------------
// Options (spec/Options.tla)
// ---------------------------------------------------------------------------

/// `NoOptionIgnored`: `type_attribute` was never validated, so a typo or a
/// type without a generated item dropped the attribute silently.
#[test]
fn a_type_attribute_that_cannot_apply_is_an_error() {
    let err = render(Config::new().type_attribute("Aple", "#[derive(Hash)]")).unwrap_err();
    assert_eq!(
        messages(&err),
        ["type_attribute(\"Aple\"): the schema has no type `Aple`"]
    );
    assert_eq!(
        err.diagnostics[0].help.as_deref(),
        Some("did you mean `Apple`?")
    );
    let err = render(Config::new().type_attribute("Int", "#[x]")).unwrap_err();
    assert_eq!(
        messages(&err),
        [
            "type_attribute(\"Int\"): `Int` has no generated type to put an attribute on: it is a scalar"
        ]
    );
    let err = render(
        Config::new()
            .map_type("Apple", "crate::Apple")
            .type_attribute("Apple", "#[x]"),
    )
    .unwrap_err();
    assert_eq!(
        messages(&err),
        [
            "type_attribute(\"Apple\"): `Apple` has no generated type to put an attribute on: it is mapped to `crate::Apple`"
        ]
    );
    // `Query` has only resolver methods: no struct.
    let err = render(Config::new().type_attribute("Query", "#[x]")).unwrap_err();
    assert_eq!(
        messages(&err),
        [
            "type_attribute(\"Query\"): `Query` has no generated type to put an attribute on: every field is a resolver method"
        ]
    );
    // Where it applies, it still does.
    let code = render(Config::new().type_attribute("Apple", "#[non_exhaustive]")).unwrap();
    assert!(
        code.contains("#[non_exhaustive]\n    pub struct Apple {"),
        "{code}"
    );
}

// ---------------------------------------------------------------------------
// Output (spec/Output.tla)
// ---------------------------------------------------------------------------

/// `ReadersSeeWhole`, `WholeAtRest`: the file was rewritten in place
/// (truncate, then write), so a reader (another build's rustc) could see it
/// empty or half written, and a killed or failing write left it so. It is
/// now replaced by renaming a complete temporary file over it: a reader
/// holding the old file still reads the whole old content.
#[cfg(unix)]
#[test]
fn the_output_is_replaced_not_rewritten_in_place() {
    use std::io::Read;

    let dir = scratch("replace");
    let out = dir.join("schema.rs");
    std::fs::write(&out, "// the previous output\n").unwrap();
    let mut reader = std::fs::File::open(&out).unwrap();
    let generated = Generator::new()
        .schema_str("s.graphql", SDL)
        .write_to(&out)
        .generate()
        .unwrap();
    assert!(generated.written);
    let mut old = String::new();
    reader.read_to_string(&mut old).unwrap();
    assert_eq!(old, "// the previous output\n");
    assert_eq!(std::fs::read_to_string(&out).unwrap(), generated.code);
    // No temporary file is left behind.
    let names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names, ["schema.rs"]);
}

// ---------------------------------------------------------------------------
// The emitter's indentation
// ---------------------------------------------------------------------------

/// The module wrapper re-indented every line of the body, including the
/// lines of the embedded SDL string literal, so the SDL the server read
/// (and served) was not the schema: `  a: Int` became `      a: Int` and
/// a trailing `    ` line was added.
#[test]
fn embedded_sdl_is_the_source_text_inside_a_module() {
    let sdl = "type Query {\n  a: Int\n}\n";
    let code = Generator::new()
        .schema_str("s.graphql", sdl)
        .module("schema")
        .render()
        .unwrap();
    assert!(
        code.contains(&format!("r\"{sdl}\"")),
        "the SDL literal is not the source:\n{code}"
    );
}

// ---------------------------------------------------------------------------
// ModelBuild (spec/ModelBuild.tla)
// ---------------------------------------------------------------------------

/// `FederationTypesAlwaysSkipped`: in a Federation v1 schema (no `@link`),
/// `Builder::entry` checked `self.model.federated` before `note_federation`
/// saw later `@key`/`@extends` directives. Putting `scalar _Any`,
/// `type _Service`, or `union _Entity` before the first `@key` left them in
/// the model and failed with an unmapped custom scalar `_Any`.
#[test]
fn federation_v1_builtin_types_before_key_are_skipped() {
    let before = r#"
        scalar _Any
        type _Service { sdl: String }
        union _Entity = Product
        type Query {
            _service: _Service!
            _entities(representations: [_Any!]!): [_Entity]!
            product: Product
        }
        type Product @key(fields: "id") {
            id: ID!
            name: String!
        }
    "#;
    let after = r#"
        type Product @key(fields: "id") {
            id: ID!
            name: String!
        }
        scalar _Any
        type _Service { sdl: String }
        union _Entity = Product
        type Query {
            _service: _Service!
            _entities(representations: [_Any!]!): [_Entity]!
            product: Product
        }
    "#;
    let code_before = Generator::new()
        .schema_str("s.graphql", before)
        .config(Config::new().embed_sdl(false))
        .render()
        .expect("federation v1 built-in types before @key must be skipped");
    let code_after = Generator::new()
        .schema_str("s.graphql", after)
        .config(Config::new().embed_sdl(false))
        .render()
        .expect("federation v1 built-in types after @key must be skipped");
    assert!(!code_before.contains("_Any"), "{code_before}");
    assert!(!code_before.contains("_Service"), "{code_before}");
    assert!(!code_before.contains("_Entity"), "{code_before}");
    assert!(
        code_before.contains("pub trait ProductEntity"),
        "{code_before}"
    );
    assert_eq!(code_before, code_after);
}

/// `ImplicitQueryPreserved` & `SchemaExtensionRootPreserved`:
/// `extend schema { mutation: CustomMutation }` set `explicit_roots = true`,
/// dropping the implicit `Query` root when no `schema { ... }` block existed.
/// Meanwhile, an explicit `extend schema { mutation: CustomMutation }` must
/// not be overwritten by a `type Mutation` in the schema.
#[test]
fn schema_extension_with_mutation_preserves_implicit_query_root() {
    let sdl = r"
        extend schema {
            mutation: CustomMutation
        }
        type Query {
            ok: Boolean!
        }
        type CustomMutation {
            setOk(value: Boolean!): Boolean!
        }
        type Mutation {
            unused: Int
        }
    ";
    let code = Generator::new()
        .schema_str("s.graphql", sdl)
        .render()
        .unwrap();
    assert!(
        code.contains("pub trait QueryResolvers"),
        "implicit Query root must get QueryResolvers:\n{code}"
    );
    assert!(
        !code.contains("pub struct Query {"),
        "bare Query root must not emit a struct:\n{code}"
    );
    assert!(
        code.contains("pub trait CustomMutationResolvers"),
        "extended mutation root must get CustomMutationResolvers:\n{code}"
    );
    assert!(
        code.contains("pub struct Mutation {"),
        "non-root `Mutation` object must stay a regular struct:\n{code}"
    );
    assert!(
        !code.contains("pub trait MutationResolvers"),
        "non-root `Mutation` object must not steal the mutation root:\n{code}"
    );
}

/// `RootOpAgreesWithRoots`: when one object type serves more than one root
/// operation (`schema { query: Root mutation: Root }`), `Model::root_operation`
/// returned `Query` while `TypeDef::root_op` held `Mutation`, so `plan.rs`
/// recorded `root_referenced[0] = true` but checked `root_referenced[1]`,
/// omitting `pub struct Root` even though another type referenced it.
#[test]
fn shared_root_type_referenced_as_field_emits_struct() {
    let sdl = r"
        schema {
            query: Root
            mutation: Root
        }
        type Root {
            ok: Boolean!
            other: Other
        }
        type Other {
            root: Root
        }
    ";
    let code = Generator::new()
        .schema_str("s.graphql", sdl)
        .render()
        .unwrap();
    assert!(
        code.contains("pub struct Root {}"),
        "referenced shared root type must emit its struct:\n{code}"
    );
    assert!(
        code.contains("pub trait RootResolvers"),
        "shared root type must emit its resolver trait:\n{code}"
    );
}

/// `DuplicateRootReportedAndFirstWins`: duplicate root operation bindings
/// (`schema { query: A } extend schema { query: B }` in either order, inside
/// one block, or across `extend schema` blocks) must emit
/// `"Must provide only one {} type in schema."` instead of silently applying
/// last-write-wins.
#[test]
fn duplicate_root_operation_bindings_are_rejected_with_diagnostics() {
    for (label, sdl, expected) in [
        (
            "schema then extend schema",
            r"
            schema { query: A }
            extend schema { query: B }
            type A { a: Int }
            type B { b: Int }
            ",
            "Must provide only one query type in schema.",
        ),
        (
            "extend schema then schema",
            r"
            extend schema { query: B }
            schema { query: A }
            type A { a: Int }
            type B { b: Int }
            ",
            "Must provide only one query type in schema.",
        ),
        (
            "duplicate inside one schema block",
            r"
            schema { query: A, query: B }
            type A { a: Int }
            type B { b: Int }
            ",
            "Must provide only one query type in schema.",
        ),
        (
            "duplicate across two extend schema blocks",
            r"
            type Query { q: Int }
            type M1 { a: Int }
            type M2 { b: Int }
            extend schema { mutation: M1 }
            extend schema { mutation: M2 }
            ",
            "Must provide only one mutation type in schema.",
        ),
        (
            "repeated schema definition",
            r"
            schema { query: A }
            schema { query: B, mutation: B }
            type A { a: Int }
            type B { b: Int }
            ",
            "Must provide only one schema definition.",
        ),
    ] {
        let err = Generator::new()
            .schema_str("s.graphql", sdl)
            .render()
            .expect_err(label);
        assert_eq!(messages(&err), [expected], "{label}");
    }
}

/// An explicit root naming a missing or non-object type is a diagnostic, not
/// an empty output or a panic. A federated subgraph may leave its query root
/// undefined: the federation transform adds it.
#[test]
fn unusable_explicit_roots_are_rejected_with_diagnostics() {
    for (sdl, expected) in [
        (
            "schema { query: Missing } type Query { a: Int }",
            "the schema's query root type `Missing` is not defined",
        ),
        (
            "type Query { a: Int } extend schema { mutation: S } scalar S",
            "the schema's mutation root type `S` is a scalar, not an object type",
        ),
    ] {
        let err = Generator::new()
            .schema_str("s.graphql", sdl)
            .render()
            .expect_err(sdl);
        assert_eq!(messages(&err), [expected], "{sdl}");
    }

    Generator::new()
        .schema_str(
            "s.graphql",
            r#"schema { query: Query } type User @key(fields: "id") { id: ID! }"#,
        )
        .render()
        .expect("the federation transform defines the query root");
}

// ---------------------------------------------------------------------------
// Plan (typed_default + union dedup)
// ---------------------------------------------------------------------------

/// `typed_default` recursed into nested `InputObject` values without checking
/// `Config::field_types`, emitting a `String` literal for a field whose Rust
/// type was overridden (e.g. `artemis_server::Id`).
#[test]
fn typed_default_respects_field_type_on_nested_input_object() {
    let sdl = r#"
        type Query {
            search(outer: Outer): String
        }
        input Inner {
            tag: String = "a"
        }
        input Outer {
            inner: Inner = { tag: "b" }
        }
    "#;
    let code = Generator::new()
        .schema_str("s.graphql", sdl)
        .config(Config::new().field_type("Inner.tag", "artemis_server::Id"))
        .render()
        .unwrap();
    assert!(
        code.contains("pub tag: Option<artemis_server::Id>,"),
        "{code}"
    );
    assert!(
        !code.contains(r#"tag: Some("b".to_owned())"#),
        "nested input default must not emit a String literal for an overridden field:\n{code}"
    );
    assert!(
        code.contains(r#"input_field_or_default(object, "Outer", "inner","#),
        "nested input default with an overridden field must fall back to FromValue:\n{code}"
    );
}

/// Union member deduplication only compared adjacent entries (`prev != Some`),
/// so non-adjacent duplicate members (`union Search = A | B` + `extend union
/// Search = A`) emitted duplicate enum variants.
#[test]
fn union_deduplicates_non_adjacent_duplicate_members() {
    let sdl = r"
        type Query {
            item: Search
        }
        type A { x: Int }
        type B { y: Int }
        union Search = A | B
        extend union Search = A
    ";
    let code = Generator::new()
        .schema_str("s.graphql", sdl)
        .render()
        .unwrap();
    assert_eq!(
        code.matches("A(A),").count(),
        1,
        "duplicate union member variant A(A) emitted:\n{code}"
    );
    assert_eq!(
        code.matches("B(B),").count(),
        1,
        "union member variant B(B) missing:\n{code}"
    );
}

// ---------------------------------------------------------------------------
// Options conformance (spec/Options.tla)
// ---------------------------------------------------------------------------

/// Table-driven conformance test pinning every `(option, target, twice,
/// propertyArg)` row of `spec/Options.tla` (188 rows) to the real generator:
/// every `"error"` row is rejected, every `"effect"` row changes the rendered
/// output (`NoOptionIgnored`), and every `twice` row matches giving only the
/// second setting (`LaterReplacesEarlier`).
#[test]
#[allow(clippy::too_many_lines)]
fn options_agree_with_the_model() {
    use artemis_codegenerator::ScalarType;

    const FULL_SDL: &str = r"
        scalar Custom
        enum Status { OK }
        input Filter { limit: Int }
        input MappedFilter { limit: Int }
        interface Node { id: ID! }
        union Search = Obj | MappedObj
        type Obj implements Node {
            id: ID!
            val: Int
            items: [Int!]!
            lookup(n: Int): Int
            mutRoot: Mutation
        }
        type MappedObj implements Node {
            id: ID!
            val: Int
            items: [Int!]!
            lookup(n: Int): Int
        }
        type Query {
            val: Int
            items: [Int!]!
            lookup(n: Int): Int
            custom: Custom
            status: Status
            search: Search
            node: Node
            filter(f: Filter, mf: MappedFilter): Obj
            mapped: MappedObj
        }
        type Mutation {
            val: Int
            items: [Int!]!
            lookup(n: Int): Int
        }
        type Subscription {
            val: Int
            items: [Int!]!
            lookup(n: Int): Int
        }
    ";

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Target {
        Missing,
        Builtin,
        Scalar,
        Enum,
        Input,
        MappedInput,
        Interface,
        Union,
        Object,
        Mapped,
        MappedResolved,
        RootBare,
        RootStruct,
        Subscription,
    }

    impl Target {
        const ALL: [Self; 14] = [
            Self::Missing,
            Self::Builtin,
            Self::Scalar,
            Self::Enum,
            Self::Input,
            Self::MappedInput,
            Self::Interface,
            Self::Union,
            Self::Object,
            Self::Mapped,
            Self::MappedResolved,
            Self::RootBare,
            Self::RootStruct,
            Self::Subscription,
        ];

        fn name(self) -> &'static str {
            match self {
                Self::Missing => "Missing",
                Self::Builtin => "Int",
                Self::Scalar => "Custom",
                Self::Enum => "Status",
                Self::Input => "Filter",
                Self::MappedInput => "MappedFilter",
                Self::Interface => "Node",
                Self::Union => "Search",
                Self::Object => "Obj",
                Self::Mapped | Self::MappedResolved => "MappedObj",
                Self::RootBare => "Query",
                Self::RootStruct => "Mutation",
                Self::Subscription => "Subscription",
            }
        }

        fn field(self) -> &'static str {
            match self {
                Self::Input | Self::MappedInput => "limit",
                _ => "val",
            }
        }

        fn is_object(self) -> bool {
            matches!(
                self,
                Self::Object
                    | Self::Mapped
                    | Self::MappedResolved
                    | Self::RootBare
                    | Self::RootStruct
                    | Self::Subscription
            )
        }

        fn base_config(self, property_arg: bool) -> Config {
            let mut c = Config::new()
                .scalar("Custom", ScalarType::new("crate::Custom"))
                .map_type("MappedFilter", "crate::MappedFilter")
                .map_type("MappedObj", "crate::MappedObj");
            if self == Self::MappedResolved {
                c = c.resolver("MappedObj.val");
            }
            if property_arg {
                c = c.property(format!("{}.lookup", self.name()));
            }
            c
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Opt {
        Scalar,
        MapType,
        RenameType,
        Resolver,
        ExtraField,
        TypeAttribute,
        SubscriptionEvent,
        ListStream,
        FieldType,
        ArgType,
    }

    impl Opt {
        const ALL: [Self; 10] = [
            Self::Scalar,
            Self::MapType,
            Self::RenameType,
            Self::Resolver,
            Self::ExtraField,
            Self::TypeAttribute,
            Self::SubscriptionEvent,
            Self::ListStream,
            Self::FieldType,
            Self::ArgType,
        ];

        fn expected_effect(self, t: Target, property_arg: bool) -> bool {
            if t == Target::Missing {
                return false;
            }
            match self {
                Self::Scalar => matches!(t, Target::Builtin | Target::Scalar),
                Self::MapType => !matches!(t, Target::Builtin | Target::Scalar),
                Self::RenameType => t != Target::Builtin,
                Self::Resolver => t.is_object(),
                Self::ExtraField => {
                    t.is_object() && !matches!(t, Target::Mapped | Target::MappedResolved)
                }
                Self::TypeAttribute => matches!(
                    t,
                    Target::Enum
                        | Target::Input
                        | Target::Interface
                        | Target::Union
                        | Target::Object
                        | Target::RootStruct
                ),
                Self::SubscriptionEvent => t == Target::Subscription,
                Self::ListStream => t.is_object() && t != Target::Subscription,
                Self::FieldType => matches!(
                    t,
                    Target::Input
                        | Target::Object
                        | Target::MappedResolved
                        | Target::RootBare
                        | Target::RootStruct
                        | Target::Subscription
                ),
                Self::ArgType => t.is_object() && !property_arg,
            }
        }

        fn apply(self, c: Config, t: Target, second: bool) -> Config {
            let name = t.name();
            let field = t.field();
            match self {
                Self::Scalar => c.scalar(name, ScalarType::new("crate::AltScalar")),
                Self::MapType => c.map_type(name, "crate::AltMapped"),
                Self::RenameType => c.rename_type(name, "AltName"),
                Self::Resolver => c.resolver_async(format!("{name}.lookup")),
                Self::ExtraField => {
                    let ty = if second { "u16" } else { "u8" };
                    c.extra_field(name, "added", ty)
                }
                Self::TypeAttribute => c.type_attribute(name, "#[non_exhaustive]"),
                Self::SubscriptionEvent => {
                    c.subscription_event(format!("{name}.{field}"), "crate::Evt")
                }
                Self::ListStream => c.list_stream(format!("{name}.items")),
                Self::FieldType => {
                    let ty = if second { "u64" } else { "i64" };
                    c.field_type(format!("{name}.{field}"), ty)
                }
                Self::ArgType => {
                    let ty = if second { "u64" } else { "usize" };
                    c.arg_type(format!("{name}.lookup"), "n", ty)
                }
            }
        }
    }

    let render_full = |cfg: Config| {
        Generator::new()
            .schema_str("full.graphql", FULL_SDL)
            .config(cfg)
            .render()
    };

    let mut base_cache: std::collections::HashMap<(bool, Option<&'static str>), String> =
        std::collections::HashMap::new();
    let mut rows = 0usize;
    for opt in Opt::ALL {
        for target in Target::ALL {
            let twice_values: &[bool] = match opt {
                Opt::ExtraField | Opt::FieldType | Opt::ArgType => &[false, true],
                _ => &[false],
            };
            let prop_arg_values: &[bool] = match (opt, target) {
                (Opt::ArgType, Target::Object | Target::Mapped | Target::MappedResolved) => {
                    &[false, true]
                }
                _ => &[false],
            };
            for &twice in twice_values {
                for &property_arg in prop_arg_values {
                    rows += 1;
                    let base_key = (
                        target == Target::MappedResolved,
                        property_arg.then(|| target.name()),
                    );
                    let base = base_cache
                        .entry(base_key)
                        .or_insert_with(|| render_full(target.base_config(property_arg)).unwrap())
                        .as_str();
                    let cfg = if twice {
                        let c = opt.apply(target.base_config(property_arg), target, false);
                        opt.apply(c, target, true)
                    } else {
                        opt.apply(target.base_config(property_arg), target, false)
                    };
                    let res = render_full(cfg);
                    let expect_effect = opt.expected_effect(target, property_arg);
                    if expect_effect {
                        let code = res.unwrap_or_else(|e| {
                            panic!(
                                "expected effect for ({opt:?}, {target:?}, twice={twice}, prop_arg={property_arg}), got error: {e}"
                            )
                        });
                        assert_ne!(
                            code.as_str(),
                            base,
                            "NoOptionIgnored violated for ({opt:?}, {target:?}, twice={twice}, prop_arg={property_arg})"
                        );
                        if twice {
                            let single_second = render_full(opt.apply(
                                target.base_config(property_arg),
                                target,
                                true,
                            ))
                            .unwrap();
                            assert_eq!(
                                code, single_second,
                                "LaterReplacesEarlier violated for ({opt:?}, {target:?}, prop_arg={property_arg})"
                            );
                        }
                    } else {
                        assert!(
                            res.is_err(),
                            "expected error for ({opt:?}, {target:?}, twice={twice}, prop_arg={property_arg}), but succeeded"
                        );
                    }
                }
            }
        }
    }
    assert_eq!(
        rows, 188,
        "row count must match Section 1 (`ConfigOptions`) distinct states in Options.tla"
    );
}

// ---------------------------------------------------------------------------
// Generator OutputTarget (spec/Options.tla Section 2)
// ---------------------------------------------------------------------------

/// `OutputTargetMatchesHistory`, `OutputTargetBothIsAbsorbing`,
/// `OutputTargetLaterReplacesEarlier`: calling both `out_file` and `write_to`
/// in any order — even followed by another `out_file` or `write_to` call —
/// stays in `Both` and emits the expected configuration diagnostic without
/// writing any file. Repeating `write_to` writes only to the later path.
#[test]
fn output_target_conflict_is_order_independent_and_absorbing() {
    let dir = scratch("output_target_conflict");
    let p1 = dir.join("first.rs");
    let p2 = dir.join("second.rs");
    let expected = "`Generator::out_file` and `Generator::write_to` cannot both be set";

    let conflicts = [
        Generator::new()
            .schema_str("s.graphql", SDL)
            .out_file("a.rs")
            .write_to(&p1),
        Generator::new()
            .schema_str("s.graphql", SDL)
            .write_to(&p1)
            .out_file("a.rs"),
        // 3rd call must NOT clear `Both`:
        Generator::new()
            .schema_str("s.graphql", SDL)
            .out_file("a.rs")
            .write_to(&p1)
            .out_file("b.rs"),
        Generator::new()
            .schema_str("s.graphql", SDL)
            .out_file("a.rs")
            .write_to(&p1)
            .write_to(&p2),
        Generator::new()
            .schema_str("s.graphql", SDL)
            .write_to(&p1)
            .out_file("a.rs")
            .out_file("b.rs"),
        Generator::new()
            .schema_str("s.graphql", SDL)
            .write_to(&p1)
            .out_file("a.rs")
            .write_to(&p2),
    ];

    for (idx, generator) in conflicts.into_iter().enumerate() {
        let render_err = generator.render().unwrap_err();
        assert_eq!(messages(&render_err), [expected], "render case {idx}");
        let gen_err = generator.generate().unwrap_err();
        assert_eq!(messages(&gen_err), [expected], "generate case {idx}");
    }
    assert!(!p1.exists(), "conflicting generator must not write {p1:?}");
    assert!(!p2.exists(), "conflicting generator must not write {p2:?}");

    // Repeated `write_to`: later replaces earlier.
    let generated = Generator::new()
        .schema_str("s.graphql", SDL)
        .write_to(&p1)
        .write_to(&p2)
        .generate()
        .unwrap();
    assert!(generated.written);
    assert_eq!(generated.path, p2);
    assert!(!p1.exists(), "earlier write_to path must not be created");
    assert!(p2.is_file(), "later write_to path must be written");
    // Module-file style (no wrapping `pub mod schema`) is preserved.
    assert!(!generated.code.contains("pub mod schema"));
}

/// The output-target conflict is one problem among the others: it is reported
/// once, between the missing schema and the invalid module name.
#[test]
fn output_target_conflict_is_reported_with_other_problems() {
    let err = Generator::new()
        .out_file("a.rs")
        .write_to("b.rs")
        .module("1bad")
        .render()
        .unwrap_err();
    assert_eq!(
        messages(&err),
        [
            "no schema was added",
            "`Generator::out_file` and `Generator::write_to` cannot both be set",
            "module(\"1bad\"): `1bad` is not a Rust identifier",
        ]
    );
}

/// Repeated `out_file`: later replaces earlier and writes only the later file
/// inside `OUT_DIR` wrapped in `pub mod schema`.
#[test]
fn output_target_repeated_out_file_replaces_earlier() {
    use std::process::Command;

    const CHILD_ENV: &str = "ARTEMIS_TEST_REPEATED_OUT_FILE_CHILD";
    if std::env::var_os(CHILD_ENV).is_some() {
        let out_dir = PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
        let generated = Generator::new()
            .schema_str("s.graphql", SDL)
            .out_file("first.rs")
            .out_file("second.rs")
            .generate()
            .unwrap();
        assert!(generated.written);
        assert_eq!(generated.path, out_dir.join("second.rs"));
        assert!(generated.code.contains("pub mod schema {"));
        assert!(!out_dir.join("first.rs").exists());
        assert!(out_dir.join("second.rs").is_file());
        return;
    }

    let dir = scratch("repeated_out_file");
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "implicit_states::output_target_repeated_out_file_replaces_earlier",
            "--nocapture",
        ])
        .env("OUT_DIR", &dir)
        .env(CHILD_ENV, "1")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "child failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!dir.join("first.rs").exists());
    assert!(dir.join("second.rs").is_file());
}
