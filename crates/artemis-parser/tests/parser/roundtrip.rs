//! Printer round-trip and idempotency tests for `artemis-parser`.

use artemis_parser::{
    Argument, Definition, Directive, DirectiveDefinition, Document, EnumTypeDefinition,
    EnumTypeExtension, EnumValueDefinition, Field, FieldDefinition, FragmentDefinition,
    FragmentSpread, InlineFragment, InputObjectTypeDefinition, InputObjectTypeExtension,
    InputValueDefinition, InterfaceTypeDefinition, InterfaceTypeExtension, Name, ObjectField,
    ObjectTypeDefinition, ObjectTypeExtension, OperationDefinition, RootOperationTypeDefinition,
    ScalarTypeDefinition, ScalarTypeExtension, SchemaDefinition, SchemaExtension, Selection,
    SelectionSet, Span, StringValue, Type, TypeDefinition, TypeExtension, UnionTypeDefinition,
    UnionTypeExtension, Value, ValueKind, VariableDefinition, parse, print_document,
    print_document_compact,
};

const ZERO_SPAN: Span = Span::empty(0);

/// Normalize all source spans (and optionally block-string representation flag
/// when testing compact printing, which prints block strings as single-line strings)
/// so two ASTs can be compared structurally.
fn normalize_doc(doc: &mut Document, ignore_block_flag: bool) {
    doc.span = ZERO_SPAN;
    for def in &mut doc.definitions {
        normalize_definition(def, ignore_block_flag);
    }
}

fn normalize_definition(def: &mut Definition, ignore_block: bool) {
    match def {
        Definition::Operation(op) => normalize_operation(op, ignore_block),
        Definition::Fragment(f) => normalize_fragment(f, ignore_block),
        Definition::Schema(s) => normalize_schema(s, ignore_block),
        Definition::Type(t) => normalize_type_def(t, ignore_block),
        Definition::Directive(d) => normalize_directive_def(d, ignore_block),
        Definition::SchemaExtension(e) => normalize_schema_ext(e, ignore_block),
        Definition::TypeExtension(e) => normalize_type_ext(e, ignore_block),
        Definition::DirectiveExtension(e) => {
            e.span = ZERO_SPAN;
            normalize_name(&mut e.name);
            normalize_directives(&mut e.directives, ignore_block);
        }
    }
}

fn normalize_name(name: &mut Name) {
    name.span = ZERO_SPAN;
}

fn normalize_string(sv: &mut StringValue, ignore_block: bool) {
    sv.span = ZERO_SPAN;
    if ignore_block {
        sv.block = false;
    }
}

fn normalize_opt_string(sv: &mut Option<StringValue>, ignore_block: bool) {
    if let Some(s) = sv {
        normalize_string(s, ignore_block);
    }
}

fn normalize_operation(op: &mut OperationDefinition, ignore_block: bool) {
    op.span = ZERO_SPAN;
    normalize_opt_string(&mut op.description, ignore_block);
    if let Some(n) = &mut op.name {
        normalize_name(n);
    }
    for v in &mut op.variable_definitions {
        normalize_var_def(v, ignore_block);
    }
    normalize_directives(&mut op.directives, ignore_block);
    normalize_selection_set(&mut op.selection_set, ignore_block);
}

fn normalize_var_def(v: &mut VariableDefinition, ignore_block: bool) {
    v.span = ZERO_SPAN;
    normalize_opt_string(&mut v.description, ignore_block);
    normalize_name(&mut v.name);
    normalize_type(&mut v.ty);
    if let Some(val) = &mut v.default_value {
        normalize_value(val, ignore_block);
    }
    normalize_directives(&mut v.directives, ignore_block);
}

fn normalize_selection_set(ss: &mut SelectionSet, ignore_block: bool) {
    ss.span = ZERO_SPAN;
    for sel in &mut ss.selections {
        match sel {
            Selection::Field(f) => normalize_field(f, ignore_block),
            Selection::FragmentSpread(s) => normalize_spread(s, ignore_block),
            Selection::InlineFragment(i) => normalize_inline(i, ignore_block),
        }
    }
}

fn normalize_field(f: &mut Field, ignore_block: bool) {
    f.span = ZERO_SPAN;
    if let Some(a) = &mut f.alias {
        normalize_name(a);
    }
    normalize_name(&mut f.name);
    for arg in &mut f.arguments {
        normalize_arg(arg, ignore_block);
    }
    normalize_directives(&mut f.directives, ignore_block);
    if let Some(ss) = &mut f.selection_set {
        normalize_selection_set(ss, ignore_block);
    }
}

fn normalize_arg(arg: &mut Argument, ignore_block: bool) {
    arg.span = ZERO_SPAN;
    normalize_name(&mut arg.name);
    normalize_value(&mut arg.value, ignore_block);
}

fn normalize_spread(s: &mut FragmentSpread, ignore_block: bool) {
    s.span = ZERO_SPAN;
    normalize_name(&mut s.name);
    normalize_directives(&mut s.directives, ignore_block);
}

fn normalize_inline(i: &mut InlineFragment, ignore_block: bool) {
    i.span = ZERO_SPAN;
    if let Some(tc) = &mut i.type_condition {
        normalize_name(tc);
    }
    normalize_directives(&mut i.directives, ignore_block);
    normalize_selection_set(&mut i.selection_set, ignore_block);
}

fn normalize_fragment(f: &mut FragmentDefinition, ignore_block: bool) {
    f.span = ZERO_SPAN;
    normalize_opt_string(&mut f.description, ignore_block);
    normalize_name(&mut f.name);
    normalize_name(&mut f.type_condition);
    normalize_directives(&mut f.directives, ignore_block);
    normalize_selection_set(&mut f.selection_set, ignore_block);
}

fn normalize_value(val: &mut Value, ignore_block: bool) {
    val.span = ZERO_SPAN;
    match &mut val.kind {
        ValueKind::Variable(n) | ValueKind::Enum(n) => normalize_name(n),
        ValueKind::String(sv) => normalize_string(sv, ignore_block),
        ValueKind::List(items) => {
            for item in items {
                normalize_value(item, ignore_block);
            }
        }
        ValueKind::Object(fields) => {
            for ObjectField { name, value, span } in fields {
                *span = ZERO_SPAN;
                normalize_name(name);
                normalize_value(value, ignore_block);
            }
        }
        ValueKind::Int(_) | ValueKind::Float(_) | ValueKind::Boolean(_) | ValueKind::Null => {}
    }
}

fn normalize_type(ty: &mut Type) {
    match ty {
        Type::Named(n) => normalize_name(n),
        Type::NonNullNamed { name, span } => {
            *span = ZERO_SPAN;
            normalize_name(name);
        }
        Type::List { inner, span } | Type::NonNullList { inner, span } => {
            *span = ZERO_SPAN;
            normalize_type(inner);
        }
    }
}

fn normalize_directives(dirs: &mut [Directive], ignore_block: bool) {
    for d in dirs {
        d.span = ZERO_SPAN;
        normalize_name(&mut d.name);
        for arg in &mut d.arguments {
            normalize_arg(arg, ignore_block);
        }
    }
}

fn normalize_schema(s: &mut SchemaDefinition, ignore_block: bool) {
    s.span = ZERO_SPAN;
    normalize_opt_string(&mut s.description, ignore_block);
    normalize_directives(&mut s.directives, ignore_block);
    for RootOperationTypeDefinition {
        type_name, span, ..
    } in &mut s.root_operation_types
    {
        *span = ZERO_SPAN;
        normalize_name(type_name);
    }
}

fn normalize_type_def(t: &mut TypeDefinition, ignore_block: bool) {
    match t {
        TypeDefinition::Scalar(ScalarTypeDefinition {
            description,
            name,
            directives,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_opt_string(description, ignore_block);
            normalize_name(name);
            normalize_directives(directives, ignore_block);
        }
        TypeDefinition::Object(ObjectTypeDefinition {
            description,
            name,
            interfaces,
            directives,
            fields,
            span,
        })
        | TypeDefinition::Interface(InterfaceTypeDefinition {
            description,
            name,
            interfaces,
            directives,
            fields,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_opt_string(description, ignore_block);
            normalize_name(name);
            for i in interfaces {
                normalize_name(i);
            }
            normalize_directives(directives, ignore_block);
            for f in fields {
                normalize_field_def(f, ignore_block);
            }
        }
        TypeDefinition::Union(UnionTypeDefinition {
            description,
            name,
            directives,
            member_types,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_opt_string(description, ignore_block);
            normalize_name(name);
            normalize_directives(directives, ignore_block);
            for m in member_types {
                normalize_name(m);
            }
        }
        TypeDefinition::Enum(EnumTypeDefinition {
            description,
            name,
            directives,
            values,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_opt_string(description, ignore_block);
            normalize_name(name);
            normalize_directives(directives, ignore_block);
            for v in values {
                normalize_enum_val(v, ignore_block);
            }
        }
        TypeDefinition::InputObject(InputObjectTypeDefinition {
            description,
            name,
            directives,
            fields,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_opt_string(description, ignore_block);
            normalize_name(name);
            normalize_directives(directives, ignore_block);
            for f in fields {
                normalize_input_val(f, ignore_block);
            }
        }
    }
}

fn normalize_field_def(f: &mut FieldDefinition, ignore_block: bool) {
    f.span = ZERO_SPAN;
    normalize_opt_string(&mut f.description, ignore_block);
    normalize_name(&mut f.name);
    for a in &mut f.arguments {
        normalize_input_val(a, ignore_block);
    }
    normalize_type(&mut f.ty);
    normalize_directives(&mut f.directives, ignore_block);
}

fn normalize_input_val(v: &mut InputValueDefinition, ignore_block: bool) {
    v.span = ZERO_SPAN;
    normalize_opt_string(&mut v.description, ignore_block);
    normalize_name(&mut v.name);
    normalize_type(&mut v.ty);
    if let Some(d) = &mut v.default_value {
        normalize_value(d, ignore_block);
    }
    normalize_directives(&mut v.directives, ignore_block);
}

fn normalize_enum_val(v: &mut EnumValueDefinition, ignore_block: bool) {
    v.span = ZERO_SPAN;
    normalize_opt_string(&mut v.description, ignore_block);
    normalize_name(&mut v.name);
    normalize_directives(&mut v.directives, ignore_block);
}

fn normalize_directive_def(d: &mut DirectiveDefinition, ignore_block: bool) {
    d.span = ZERO_SPAN;
    normalize_opt_string(&mut d.description, ignore_block);
    normalize_name(&mut d.name);
    for a in &mut d.arguments {
        normalize_input_val(a, ignore_block);
    }
    normalize_directives(&mut d.directives, ignore_block);
    for loc in &mut d.locations {
        loc.span = ZERO_SPAN;
    }
}

fn normalize_schema_ext(e: &mut SchemaExtension, ignore_block: bool) {
    e.span = ZERO_SPAN;
    normalize_directives(&mut e.directives, ignore_block);
    for RootOperationTypeDefinition {
        type_name, span, ..
    } in &mut e.root_operation_types
    {
        *span = ZERO_SPAN;
        normalize_name(type_name);
    }
}

fn normalize_type_ext(e: &mut TypeExtension, ignore_block: bool) {
    match e {
        TypeExtension::Scalar(ScalarTypeExtension {
            name,
            directives,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_name(name);
            normalize_directives(directives, ignore_block);
        }
        TypeExtension::Object(ObjectTypeExtension {
            name,
            interfaces,
            directives,
            fields,
            span,
        })
        | TypeExtension::Interface(InterfaceTypeExtension {
            name,
            interfaces,
            directives,
            fields,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_name(name);
            for i in interfaces {
                normalize_name(i);
            }
            normalize_directives(directives, ignore_block);
            for f in fields {
                normalize_field_def(f, ignore_block);
            }
        }
        TypeExtension::Union(UnionTypeExtension {
            name,
            directives,
            member_types,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_name(name);
            normalize_directives(directives, ignore_block);
            for m in member_types {
                normalize_name(m);
            }
        }
        TypeExtension::Enum(EnumTypeExtension {
            name,
            directives,
            values,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_name(name);
            normalize_directives(directives, ignore_block);
            for v in values {
                normalize_enum_val(v, ignore_block);
            }
        }
        TypeExtension::InputObject(InputObjectTypeExtension {
            name,
            directives,
            fields,
            span,
        }) => {
            *span = ZERO_SPAN;
            normalize_name(name);
            normalize_directives(directives, ignore_block);
            for f in fields {
                normalize_input_val(f, ignore_block);
            }
        }
    }
}

fn assert_roundtrip(src: &str, label: &str) {
    let original = parse(src)
        .into_result()
        .unwrap_or_else(|e| panic!("failed initial parse for {label}: {e:?}"));

    // 1. Pretty round-trip & idempotency.
    let printed = print_document(&original);
    let reparsed = parse(&printed).into_result().unwrap_or_else(|e| {
        panic!("failed reparse of pretty output for {label}: {e:?}\n{printed}")
    });
    let printed_again = print_document(&reparsed);
    assert_eq!(
        printed, printed_again,
        "pretty printer not idempotent for {label}"
    );

    let mut a = original.clone();
    let mut b = reparsed;
    normalize_doc(&mut a, true);
    normalize_doc(&mut b, true);
    assert_eq!(a, b, "pretty AST round-trip mismatch for {label}");

    // 2. Compact round-trip & idempotency.
    let compact = print_document_compact(&original);
    let reparsed_compact = parse(&compact).into_result().unwrap_or_else(|e| {
        panic!("failed reparse of compact output for {label}: {e:?}\n{compact}")
    });
    let compact_again = print_document_compact(&reparsed_compact);
    assert_eq!(
        compact, compact_again,
        "compact printer not idempotent for {label}"
    );

    let mut c = reparsed_compact;
    normalize_doc(&mut c, true);
    assert_eq!(a, c, "compact AST round-trip mismatch for {label}");
}

#[test]
fn roundtrip_shared_corpora() {
    use artemis_bench::corpora::graphql;

    assert_roundtrip(graphql::SMALL_QUERY, "SMALL_QUERY");
    assert_roundtrip(graphql::FRAGMENT_HEAVY_QUERY, "FRAGMENT_HEAVY_QUERY");
    assert_roundtrip(graphql::INTROSPECTION_QUERY, "INTROSPECTION_QUERY");
    assert_roundtrip(graphql::SMALL_SDL, "SMALL_SDL");
    assert_roundtrip(&graphql::medium_sdl(), "medium_sdl");
}

#[test]
fn roundtrip_all_sdl_and_executable_constructs() {
    let full = r#"
"""
Multi-line schema description
  with indented line
and \"""triple quotes\""" inside.
"""
schema @dir(a: 1) {
  query: Query
  mutation: Mutation
  subscription: Subscription
}

"Single line scalar desc"
scalar JSON @specifiedBy(url: "https://example.com")

interface Node {
  id: ID!
}

interface Entity implements Node {
  id: ID!
  name: String!
}

type User implements Node & Entity @key(fields: "id") {
  id: ID!
  name: String!
  bio(
    "Include markdown"
    markdown: Boolean = false
  ): String
}

union Search = User

enum Status {
  ACTIVE
  INACTIVE @deprecated(reason: "Old")
}

input Filter @oneOf {
  id: ID
  name: String
}

directive @tag(name: String!) repeatable on FIELD_DEFINITION | OBJECT | VARIABLE_DEFINITION

extend schema @link(url: "https://specs.apollo.dev/federation/v2.7")
extend scalar JSON @custom
extend type User implements Timestamped @ext {
  createdAt: String!
}
extend interface Entity @ext {
  updatedAt: String
}
extend union Search = Other
extend enum Status {
  PENDING
}
extend input Filter {
  email: String
}

query Get($id: ID! = "1" @tag(name: "var")) @tag(name: "op") {
  u: user(id: $id, filter: { name: "a\"b\\c\n\t" }, list: [1, -2.5e3, true, false, null, ACTIVE]) {
    ...UserFields
    ... on User @include(if: true) {
      id
    }
    ... {
      name
    }
  }
}

mutation M { ok }

subscription S { tick }

fragment UserFields on User {
  id
  name
}

{
  shorthand
}
"#;

    assert_roundtrip(full, "full mixed document");
}

#[test]
fn roundtrip_tricky_strings_and_block_strings() {
    let tricky_values = [
        "",
        "simple",
        "  leading spaces",
        "\tleading tab",
        "trailing quote\"",
        "  leading space and trailing quote\"",
        "  leading space and trailing slash\\",
        "trailing slash\\",
        "\"leading quote",
        "contains \"\"\" triple quotes",
        "contains \\\"\"\" backslash triple quotes",
        "line 1\n  line 2\nline 3",
        "  line 1\nline 2",
        "  all\n  lines\n  indented",
        "\nleading blank line",
        "trailing blank line\n",
        "   ",
        "middle\n  \nblank with spaces",
        "middle\n\nempty line",
        "has \r carriage return",
        "controls \u{0008}\u{000C}\u{0001}\t\n",
        "unicode 🚀 日本語 café",
    ];

    for (idx, val_str) in tricky_values.iter().enumerate() {
        for block in [false, true] {
            let doc = Document {
                definitions: vec![Definition::Operation(OperationDefinition {
                    description: None,
                    operation_type: artemis_parser::OperationType::Query,
                    shorthand: true,
                    name: None,
                    variable_definitions: Vec::new(),
                    directives: Vec::new(),
                    selection_set: SelectionSet {
                        selections: vec![Selection::Field(Field {
                            alias: None,
                            name: Name::new("f", ZERO_SPAN),
                            arguments: vec![Argument {
                                name: Name::new("s", ZERO_SPAN),
                                value: Value::new(
                                    ValueKind::String(StringValue::new(
                                        (*val_str).to_owned(),
                                        block,
                                        ZERO_SPAN,
                                    )),
                                    ZERO_SPAN,
                                ),
                                span: ZERO_SPAN,
                            }],
                            directives: Vec::new(),
                            selection_set: None,
                            span: ZERO_SPAN,
                        })],
                        span: ZERO_SPAN,
                    },
                    span: ZERO_SPAN,
                })],
                span: ZERO_SPAN,
            };

            let printed = print_document(&doc);
            let reparsed = parse(&printed).into_result().unwrap_or_else(|e| {
                panic!(
                    "failed reparse for case #{idx} (block={block}) {val_str:?}: {e:?}\n{printed}"
                )
            });
            let Definition::Operation(op) = &reparsed.definitions[0] else {
                panic!("expected op");
            };
            let Selection::Field(field) = &op.selection_set.selections[0] else {
                panic!("expected field");
            };
            let ValueKind::String(sv) = &field.arguments[0].value.kind else {
                panic!("expected string value");
            };
            assert_eq!(
                sv.value, *val_str,
                "round-trip value mismatch for case #{idx} (block={block}): printed={printed:?}"
            );
        }
    }
}
