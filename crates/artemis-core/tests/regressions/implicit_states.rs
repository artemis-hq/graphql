//! Regression tests reproducing implicit-state bugs found by auditing and
//! model-checking `crates/artemis-core`.

use std::fmt::Write as _;
use std::time::Duration;

use artemis_core::{
    FieldDef, InputValueDef, MaxComplexityInstrumentation, MaxDepthInstrumentation, ObjectType,
    OrderedMap, Schema, SchemaBuilder, TypeDef, TypeRef, Value, validate,
};

use crate::common::parse;

// ---------------------------------------------------------------------------
// Bug 1: Fragment measurement memo poisoning on cyclic fragments
// ---------------------------------------------------------------------------

#[test]
fn depth_measurement_is_order_independent_and_unpoisoned_on_cyclic_fragments() {
    // Fragment A has depth 3 and spreads B; B has field x (depth 1) spreading A.
    // Starting from B, simple path B -> x -> A -> f1.f2.f3 has depth 4.
    let doc_ab = parse(
        r"
        query { ...A ...B }
        fragment A on Query { f1 { f2 { f3 } } ...B }
        fragment B on Query { x { ...A } }
        ",
    );
    let doc_ba = parse(
        r"
        query { ...B ...A }
        fragment A on Query { f1 { f2 { f3 } } ...B }
        fragment B on Query { x { ...A } }
        ",
    );

    let limiter = MaxDepthInstrumentation::new(100);
    let depth_ab = limiter.measure_document(&doc_ab);
    let depth_ba = limiter.measure_document(&doc_ba);

    assert_eq!(
        depth_ab, depth_ba,
        "depth must not depend on spread order: AB={depth_ab}, BA={depth_ba}"
    );
    assert!(
        depth_ab >= 4,
        "cyclic spread ...B must not be poisoned to depth 1 (got {depth_ab})"
    );
}

#[test]
fn complexity_measurement_is_order_independent_and_unpoisoned_on_cyclic_fragments() {
    let schema = SchemaBuilder::new()
        .add_sdl(
            r"
            type Query {
                users(first: Int): [User!]!
            }
            type User { id: ID! }
            ",
        )
        .build()
        .unwrap();

    let doc_ab = parse(
        r"
        query { ...A ...B }
        fragment A on Query { users(first: 100) { id } ...B }
        fragment B on Query { ...A }
        ",
    );
    let doc_ba = parse(
        r"
        query { ...B ...A }
        fragment A on Query { users(first: 100) { id } ...B }
        fragment B on Query { ...A }
        ",
    );

    let limiter = MaxComplexityInstrumentation::new(10_000);
    let cost_ab = limiter.measure_document(&schema, &doc_ab);
    let cost_ba = limiter.measure_document(&schema, &doc_ba);

    assert_eq!(
        cost_ab, cost_ba,
        "complexity must not depend on spread order: AB={cost_ab}, BA={cost_ba}"
    );
    assert!(
        cost_ab >= 202,
        "cyclic spread ...B must not be poisoned to cost 0 (got {cost_ab})"
    );
}

#[test]
fn cyclic_diamond_fragments_stay_linear_in_depth_and_complexity() {
    // 40-level diamond WITH a back-edge ...F0 at the bottom: must still run in
    // linear time without exponential blowup.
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
        let schema = SchemaBuilder::new()
            .add_sdl("type Query { user: User } type User { id: ID! a: User b: User }")
            .build()
            .unwrap();
        let doc = parse(&src);
        let depth = MaxDepthInstrumentation::new(100).measure_document(&doc);
        let complexity = MaxComplexityInstrumentation::new(100).measure_document(&schema, &doc);
        let _ = tx.send((depth, complexity));
    });

    let (depth, complexity) = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("cyclic diamond must finish in linear time");
    assert!(depth >= 41, "expected depth >= 41, got {depth}");
    assert!(
        complexity > 100,
        "expected complexity > 100, got {complexity}"
    );
}

// ---------------------------------------------------------------------------
// Bug 2: Schema default coercion circular-default blowup & arbitrary nesting
// ---------------------------------------------------------------------------

#[test]
fn circular_input_object_default_is_rejected_without_exponential_blowup() {
    // Self-referential nullable input object with `{}` default on two fields plus
    // 14 unrelated input objects. The old fixed-point loop built 2^17 objects and
    // cloned the whole schema 16 times!
    let mut sdl = String::from(
        r"
        input Tree {
            left: Tree = {}
            right: Tree = {}
        }
        type Query { test(t: Tree): String }
        ",
    );
    for i in 0..14 {
        writeln!(sdl, "input Unrelated{i} {{ x: Int }}").unwrap();
    }

    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let res = Schema::from_sdl(&sdl);
        let _ = tx.send(res.map(|_| ()).map_err(|e| e.to_string()));
    });

    let result = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("circular default coercion must not blow up");
    let err = result.expect_err("circular default value must be rejected as a SchemaError");
    assert!(
        err.to_lowercase().contains("circular"),
        "expected circular default diagnostic, got: {err}"
    );
}

#[test]
fn non_circular_self_referential_input_defaults_remain_valid() {
    // `child: Node = null` and `child: Node = { child: null }` terminate finitely.
    let s1 = Schema::from_sdl(
        r"
        input Node { child: Node = null, f: Float = 1 }
        type Query { test(n: Node = {}): String }
        ",
    );
    assert!(s1.is_ok(), "{:?}", s1.err());

    let s2 = Schema::from_sdl(
        r"
        input Node { child: Node = { child: null }, f: Float = 1 }
        type Query { test(n: Node = {}): String }
        ",
    );
    assert!(s2.is_ok(), "{:?}", s2.err());
}

// ---------------------------------------------------------------------------
// Bug 3: Programmatic defaults & reserved `__` names in extensions / builder
// ---------------------------------------------------------------------------

#[test]
fn type_extensions_reject_reserved_dunder_names() {
    let err = Schema::from_sdl(
        r"
        type Query { a: String }
        extend type Query { __evil: String }
        ",
    )
    .expect_err("extend type must reject fields beginning with __");
    assert!(err.to_string().contains("__evil"), "{err}");

    let err_enum = Schema::from_sdl(
        r"
        enum Status { OK }
        extend enum Status { __BAD }
        type Query { s: Status }
        ",
    )
    .expect_err("extend enum must reject values beginning with __");
    assert!(err_enum.to_string().contains("__BAD"), "{err_enum}");

    let err_input = Schema::from_sdl(
        r"
        input Filter { q: String }
        extend input Filter { __secret: String }
        type Query { f(filter: Filter): String }
        ",
    )
    .expect_err("extend input must reject fields beginning with __");
    assert!(err_input.to_string().contains("__secret"), "{err_input}");
}

#[test]
fn programmatic_schema_validates_defaults_and_reserved_names() {
    // Programmatic invalid default (String default for Int argument) must be caught.
    let mut args = OrderedMap::new();
    args.insert(
        "n".to_owned(),
        InputValueDef {
            name: "n".to_owned(),
            description: None,
            ty: TypeRef::named("Int"),
            default_value: Some(Value::String("not-an-int".to_owned())),
            default_value_ast: None,
            deprecation: None,
            directives: Vec::new(),
        },
    );
    let mut fields = OrderedMap::new();
    fields.insert(
        "f".to_owned(),
        FieldDef {
            name: "f".to_owned(),
            description: None,
            arguments: args,
            ty: TypeRef::named("String"),
            deprecation: None,
            directives: Vec::new(),
        },
    );
    let err = SchemaBuilder::new()
        .add_type(TypeDef::Object(ObjectType {
            name: "Query".to_owned(),
            description: None,
            interfaces: Vec::new(),
            fields,
            directives: Vec::new(),
        }))
        .build()
        .expect_err("programmatic invalid default_value must fail schema validation");
    assert!(err.to_string().contains("Invalid default value"), "{err}");

    // Programmatic reserved __ type name must be rejected rather than silently overwritten.
    let mut dummy_fields = OrderedMap::new();
    dummy_fields.insert(
        "x".to_owned(),
        FieldDef {
            name: "x".to_owned(),
            description: None,
            arguments: OrderedMap::new(),
            ty: TypeRef::named("String"),
            deprecation: None,
            directives: Vec::new(),
        },
    );
    let err_dunder = SchemaBuilder::new()
        .add_sdl("type Query { ok: String }")
        .add_type(TypeDef::Object(ObjectType {
            name: "__Type".to_owned(),
            description: None,
            interfaces: Vec::new(),
            fields: dummy_fields,
            directives: Vec::new(),
        }))
        .build()
        .expect_err("programmatic type starting with __ must be rejected");
    assert!(err_dunder.to_string().contains("__Type"), "{err_dunder}");
}

// ---------------------------------------------------------------------------
// Bug 4: MergeValidator global pair-cache poisoning & inline-fragment dupes
// ---------------------------------------------------------------------------

#[test]
fn merge_validator_does_not_silence_fragment_conflict_after_earlier_sub_conflict() {
    let schema = Schema::from_sdl(
        r"
        type Query { a: Obj b: Obj }
        type Obj { x: String y: Int z: String }
        ",
    )
    .unwrap();

    // `a` has direct sub-conflict on `k` AND spreads F1/F2 (which conflict on `m`).
    // `b` independently spreads F1 and F2 and MUST also report the `m` conflict!
    let doc = parse(
        r"
        query {
            a { k: x ...F1 }
            a { k: y ...F2 }
            b { ...F1 ...F2 }
        }
        fragment F1 on Obj { m: x }
        fragment F2 on Obj { m: z }
        ",
    );

    let errors = validate(&schema, &doc);
    let msgs: Vec<&str> = errors.iter().map(|e| e.message.as_str()).collect();
    assert!(
        msgs.iter().any(|m| m.contains("\"m\"")),
        "conflict on \"m\" between F1 and F2 in `b` was silenced! errors: {msgs:?}"
    );
}

#[test]
fn merge_validator_does_not_duplicate_errors_inside_inline_fragments() {
    let schema = Schema::from_sdl("type Query { x: String y: String }").unwrap();
    let doc = parse(
        r"
        query {
            ... on Query {
                a: x
                a: y
            }
        }
        ",
    );

    let errors = validate(&schema, &doc);
    assert_eq!(
        errors.len(),
        1,
        "conflict inside inline fragment must be reported once, got: {errors:?}"
    );
}

#[test]
fn circular_mutual_input_object_defaults_are_rejected() {
    let err = Schema::from_sdl(
        r"
        input A { b: B = {} }
        input B { a: A = {} }
        type Query { test(a: A): String }
        ",
    )
    .expect_err("mutual circular defaults must be rejected");
    assert!(
        err.to_string().to_lowercase().contains("circular"),
        "expected circular default diagnostic, got: {err}"
    );
}

#[test]
fn merge_validator_upgrades_pair_cache_from_mutually_exclusive_to_always() {
    let schema = Schema::from_sdl(
        r"
        interface Pet { name: String }
        type Dog implements Pet { name: String, a: String, b: String }
        type Cat implements Pet { name: String, a: String, b: String }
        type Query { pet: Pet, dog: Dog }
        ",
    )
    .unwrap();

    // F1 and F2 select different fields (`a` vs `b`) aliased to `x`, both returning String.
    // Under mutually exclusive parent branches (`Dog` vs `Cat`), they are ALLOWED.
    // Under a non-mutually-exclusive branch (`dog: Dog`), they MUST conflict even though
    // `(F1, F2)` was already compared under `MutuallyExclusiveOnly`!
    let doc = parse(
        r"
        query {
            pet {
                ... on Dog { ...F1 }
                ... on Cat { ...F2 }
            }
            dog {
                ...F1
                ...F2
            }
        }
        fragment F1 on Pet { x: a }
        fragment F2 on Pet { x: b }
        ",
    );

    let errors = validate(&schema, &doc);
    assert!(
        errors
            .iter()
            .any(|e| e.message.contains("\"x\"") && e.message.contains("different fields")),
        "expected conflict when upgrading pair cache from MutuallyExclusiveOnly to Always: {errors:?}"
    );
}
