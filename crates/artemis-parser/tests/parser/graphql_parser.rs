//! Conformance tests ported from `graphql/graphql-js`:
//! - `src/language/__tests__/parser-test.ts`
//! - `src/language/__tests__/schema-parser-test.ts`
//! - `src/language/__tests__/printer-test.ts`
//! - `src/language/__tests__/schema-printer-test.ts`
//! - `src/__testUtils__/kitchenSinkQuery.ts`
//! - `src/__testUtils__/kitchenSinkSDL.ts`

use artemis_parser::{
    Definition, DirectiveLocationKind, OperationType, ParseErrorKind, ParseOptions,
    SchemaCoordinate, Selection, SourceLocation, Span, Type, TypeDefinition, TypeExtension,
    ValueKind, parse, parse_const_value, parse_executable, parse_schema_coordinate, parse_type,
    parse_type_system, parse_type_with_options, parse_value, parse_value_with_options,
    parse_with_options, print_document, print_document_compact, print_schema_coordinate,
};

/// Verbatim `kitchenSinkQuery` from `graphql/graphql-js`.
const GRAPHQL_JS_KITCHEN_SINK_QUERY: &str = r#"
"Query description"
query queryName(
  "Very complex variable"
  $foo: ComplexType,
  $site: Site = MOBILE
) @onQuery {
  whoever123is: node(id: [123, 456]) {
    id
    ... on User @onInlineFragment {
      field2 {
        id
        alias: field1(first: 10, after: $foo) @include(if: $foo) {
          id
          ...frag @onFragmentSpread
        }
      }
    }
    ... @skip(unless: $foo) {
      id
    }
    ... {
      id
    }
  }
}

mutation likeStory @onMutation {
  like(story: 123) @onField {
    story {
      id @onField
    }
  }
}

subscription StoryLikeSubscription(
  $input: StoryLikeSubscribeInput @onVariableDefinition
)
  @onSubscription {
  storyLikeSubscribe(input: $input) {
    story {
      likers {
        count
      }
      likeSentence {
        text
      }
    }
  }
}

"""
  Fragment description
"""
fragment frag on Friend @onFragmentDefinition {
  foo(
    size: $size
    bar: $b
    obj: {
      key: "value"
      block: """
      block string uses \"""
      """
    }
  )
}

{
  unnamed(truthy: true, falsy: false, nullish: null)
  query
}

query {
  __typename
}
"#;

/// Verbatim `kitchenSinkSDL` from `graphql/graphql-js`.
const GRAPHQL_JS_KITCHEN_SINK_SDL: &str = r#"
"""This is a description of the schema as a whole."""
schema {
  query: QueryType
  mutation: MutationType
}

"""
This is a description
of the `Foo` type.
"""
type Foo implements Bar & Baz & Two {
  "Description of the `one` field."
  one: Type
  """
  This is a description of the `two` field.
  """
  two(
    """
    This is a description of the `argument` argument.
    """
    argument: InputType!
  ): Type
  """This is a description of the `three` field."""
  three(argument: InputType, other: String): Int
  four(argument: String = "string"): String
  five(argument: [String] = ["string", "string"]): String
  six(argument: InputType = {key: "value"}): Type
  seven(argument: Int = null): Type
  eight(argument: OneOfInputType): Type
}

type AnnotatedObject @onObject(arg: "value") {
  annotatedField(arg: Type = "default" @onArgumentDefinition): Type @onField
}

type UndefinedType

extend type Foo {
  seven(argument: [String]): Type
}

extend type Foo @onType

interface Bar {
  one: Type
  four(argument: String = "string"): String
}

interface AnnotatedInterface @onInterface {
  annotatedField(arg: Type @onArgumentDefinition): Type @onField
}

interface UndefinedInterface

extend interface Bar implements Two {
  two(argument: InputType!): Type
}

extend interface Bar @onInterface

interface Baz implements Bar & Two {
  one: Type
  two(argument: InputType!): Type
  four(argument: String = "string"): String
}

union Feed =
  | Story
  | Article
  | Advert

union AnnotatedUnion @onUnion = A | B

union AnnotatedUnionTwo @onUnion = | A | B

union UndefinedUnion

extend union Feed = Photo | Video

extend union Feed @onUnion

scalar CustomScalar

scalar AnnotatedScalar @onScalar

extend scalar CustomScalar @onScalar

enum Site {
  """
  This is a description of the `DESKTOP` value
  """
  DESKTOP

  """This is a description of the `MOBILE` value"""
  MOBILE

  "This is a description of the `WEB` value"
  WEB
}

enum AnnotatedEnum @onEnum {
  ANNOTATED_VALUE @onEnumValue
  OTHER_VALUE
}

enum UndefinedEnum

extend enum Site {
  VR
}

extend enum Site @onEnum

input InputType {
  key: String!
  answer: Int = 42
}

input OneOfInputType @oneOf {
  string: String
  int: Int
}

input AnnotatedInput @onInputObject {
  annotatedField: Type @onInputFieldDefinition
}

input UndefinedInput

extend input InputType {
  other: Float = 1.23e4 @onInputFieldDefinition
}

extend input InputType @onInputObject

directive @onDirectiveDefinition on DIRECTIVE_DEFINITION

"""
This is a description of the `@skip` directive
"""
directive @skip(
  """This is a description of the `if` argument"""
  if: Boolean! @onArgumentDefinition
) @onDirectiveDefinition on FIELD | FRAGMENT_SPREAD | INLINE_FRAGMENT

directive @include(if: Boolean!)
  on FIELD
   | FRAGMENT_SPREAD
   | INLINE_FRAGMENT

directive @include2(if: Boolean!) on
  | FIELD
  | FRAGMENT_SPREAD
  | INLINE_FRAGMENT

directive @myRepeatableDir(name: String!) repeatable on
  | OBJECT
  | INTERFACE

extend directive @skip @onDirectiveDefinition

extend schema @onSchema

extend schema @onSchema {
  subscription: SubscriptionType
}
"#;

// =============================================================================
// parser-test.ts
// =============================================================================

#[test]
#[allow(clippy::too_many_lines)]
fn parser_limits_source_tokens_and_comments() {
    let source = "{ foo }";
    assert!(
        parse_with_options(
            source,
            ParseOptions {
                max_source_bytes: Some(source.len()),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );

    let too_long = parse_with_options(
        "{ foo } ",
        ParseOptions {
            max_source_bytes: Some(source.len()),
            ..ParseOptions::default()
        },
    );
    assert_eq!(too_long.errors[0].kind, ParseErrorKind::SourceLimitExceeded);
    assert_eq!(too_long.errors[0].location, SourceLocation::new(1, 8));

    let zero_limit = parse_with_options(
        "~",
        ParseOptions {
            max_source_bytes: Some(0),
            ..ParseOptions::default()
        },
    );
    assert_eq!(
        zero_limit.errors[0].kind,
        ParseErrorKind::SourceLimitExceeded
    );

    let unicode_val = "\"\u{1F600}\"";
    assert!(
        parse_value_with_options(
            unicode_val,
            ParseOptions {
                max_source_bytes: Some(unicode_val.len()),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );
    assert!(
        parse_value_with_options(
            unicode_val,
            ParseOptions {
                max_source_bytes: Some(unicode_val.len() - 1),
                ..ParseOptions::default()
            }
        )
        .is_err()
    );

    // Token limits & token_count
    assert_eq!(parse("{ foo }").token_count, 3);
    assert_eq!(parse("{ foo(bar: \"baz\") }").token_count, 8);
    assert_eq!(parse("# first\n# second\n{ foo }").token_count, 3);

    assert!(
        parse_with_options(
            "{ foo }",
            ParseOptions {
                max_tokens: Some(3),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );
    let over_tokens = parse_with_options(
        "{ foo }",
        ParseOptions {
            max_tokens: Some(2),
            ..ParseOptions::default()
        },
    );
    assert!(
        over_tokens
            .errors
            .iter()
            .any(|e| e.kind == ParseErrorKind::TokenLimitExceeded)
    );

    assert!(
        parse_with_options(
            "{ foo(bar: \"baz\") }",
            ParseOptions {
                max_tokens: Some(8),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );
    assert!(
        parse_with_options(
            "{ foo(bar: \"baz\") }",
            ParseOptions {
                max_tokens: Some(7),
                ..ParseOptions::default()
            }
        )
        .errors
        .iter()
        .any(|e| e.kind == ParseErrorKind::TokenLimitExceeded)
    );

    // Comment limits (including lookahead and trailing comments).
    let commented = "# first\n# second\n{ foo }";
    assert!(
        parse_with_options(
            commented,
            ParseOptions {
                max_comments: Some(2),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );
    assert!(
        parse_with_options(
            commented,
            ParseOptions {
                max_comments: Some(1),
                ..ParseOptions::default()
            }
        )
        .errors
        .iter()
        .any(|e| e.kind == ParseErrorKind::CommentLimitExceeded)
    );

    assert!(
        parse_with_options(
            " , , { foo }",
            ParseOptions {
                max_comments: Some(0),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );

    let many_comments = format!("{}{{ foo }}", "# comment\n".repeat(10));
    assert!(
        parse_with_options(
            &many_comments,
            ParseOptions {
                max_tokens: Some(3),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );
    assert!(
        parse_with_options(
            &many_comments,
            ParseOptions {
                max_comments: Some(9),
                ..ParseOptions::default()
            }
        )
        .errors
        .iter()
        .any(|e| e.kind == ParseErrorKind::CommentLimitExceeded)
    );

    let lookahead_comments = "\"description\" # before\ntype Query { foo: Int } # after";
    assert!(
        parse_with_options(
            lookahead_comments,
            ParseOptions {
                max_comments: Some(2),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );
    assert!(
        parse_with_options(
            lookahead_comments,
            ParseOptions {
                max_comments: Some(1),
                ..ParseOptions::default()
            }
        )
        .errors
        .iter()
        .any(|e| e.kind == ParseErrorKind::CommentLimitExceeded)
    );
}

#[test]
fn parser_useful_errors_and_locations() {
    let cases = [
        ("{", SourceLocation::new(1, 2)),
        (
            "\n      { ...MissingOn }\n      fragment MissingOn Type\n    ",
            SourceLocation::new(3, 26),
        ),
        ("{ field: {} }", SourceLocation::new(1, 10)),
        ("notAnOperation Foo { field }", SourceLocation::new(1, 1)),
        ("...", SourceLocation::new(1, 1)),
        ("{ \"\"", SourceLocation::new(1, 3)),
        ("query", SourceLocation::new(1, 6)),
        (
            "query Foo($x: Complex = { a: { b: [ $var ] } }) { field }",
            SourceLocation::new(1, 37),
        ),
        ("fragment on on on { on }", SourceLocation::new(1, 10)),
        ("{ ...on }", SourceLocation::new(1, 9)),
        ("enum Test { VALID, true }", SourceLocation::new(1, 20)),
        ("enum Test { VALID, false }", SourceLocation::new(1, 20)),
        ("enum Test { VALID, null }", SourceLocation::new(1, 20)),
    ];

    for (src, expected_loc) in cases {
        let out = parse(src);
        assert!(out.has_errors(), "expected error for {src:?}");
        assert_eq!(
            out.errors[0].location, expected_loc,
            "wrong location for {src:?}: {:?}",
            out.errors
        );
    }

    // Empty documents, empty arg/var lists, double non-null, and variables in const positions.
    for (src, expected_kind) in [
        ("", ParseErrorKind::UnexpectedEof),
        ("# comment only\n   ", ParseErrorKind::UnexpectedEof),
        ("{ field() }", ParseErrorKind::InvalidSyntax),
        ("query () { a }", ParseErrorKind::InvalidSyntax),
        ("query ($x: Int!!) { a }", ParseErrorKind::InvalidSyntax),
        ("query ($x: Int = $y) { a }", ParseErrorKind::InvalidSyntax),
        (
            "query ($x: [Int] = [$y]) { a }",
            ParseErrorKind::InvalidSyntax,
        ),
        (
            "query ($x: Obj = { a: $y }) { a }",
            ParseErrorKind::InvalidSyntax,
        ),
        (
            "query ($x: Int @dir(a: $y)) { a }",
            ParseErrorKind::InvalidSyntax,
        ),
        ("fragment on on User { id }", ParseErrorKind::InvalidSyntax),
        ("query { ...on }", ParseErrorKind::UnexpectedToken),
    ] {
        let out = parse(src);
        assert!(
            out.errors.iter().any(|e| e.kind == expected_kind),
            "expected {expected_kind:?} for {src:?}, got {:?}",
            out.errors
        );
    }
}

#[test]
fn parser_values_keywords_multibyte_and_operations() {
    assert!(parse("{ field(complex: { a: { b: [ $var ] } }) }").is_ok());
    assert!(parse("query Foo($x: Boolean = false @bar) { field }").is_ok());

    // Multi-byte \u0A0A in comment and string must not be treated as LF.
    let mb = "\n      # This comment has a \u{0A0A} multi-byte character.\n      { field(arg: \"Has a \u{0A0A} multi-byte character.\") }\n    ";
    let doc = parse(mb).into_result().expect("valid multi-byte query");
    let Definition::Operation(op) = &doc.definitions[0] else {
        panic!("expected op");
    };
    let Selection::Field(field) = &op.selection_set.selections[0] else {
        panic!("expected field");
    };
    let ValueKind::String(sv) = &field.arguments[0].value.kind else {
        panic!("expected string");
    };
    assert_eq!(sv.value, "Has a \u{0A0A} multi-byte character.");

    // Non-keywords anywhere a Name is allowed.
    for kw in [
        "on",
        "fragment",
        "query",
        "mutation",
        "subscription",
        "true",
        "false",
    ] {
        let frag_name = if kw == "on" { "a" } else { kw };
        let doc_src = format!(
            "query {kw} {{ ... {frag_name} ... on {kw} {{ field }} }}\nfragment {frag_name} on Type {{ {kw}({kw}: ${kw}) @{kw}({kw}: {kw}) }}"
        );
        assert!(parse(&doc_src).is_ok(), "failed for keyword {kw}");
    }

    // Anonymous and named mutations & subscriptions.
    for src in [
        "mutation { mutationField }",
        "subscription { subscriptionField }",
        "mutation Foo { mutationField }",
        "subscription Foo { subscriptionField }",
    ] {
        assert!(parse(src).is_ok(), "failed on {src}");
    }

    // Keywords as field names in a shorthand query.
    let keyword_fields = "{ unnamed(truthy: true, falsy: false, nullish: null) query mutation subscription fragment on type implements repeatable }";
    let doc = parse(keyword_fields)
        .into_result()
        .expect("keywords as field names");
    let Definition::Operation(op) = &doc.definitions[0] else {
        panic!("expected op");
    };
    assert_eq!(op.operation_type, OperationType::Query);
    assert!(op.shorthand);
    let names: Vec<_> = op
        .selection_set
        .selections
        .iter()
        .map(|selection| match selection {
            Selection::Field(field) => field.name.as_str(),
            other => panic!("expected field, got {other:?}"),
        })
        .collect();
    assert_eq!(
        names,
        [
            "unnamed",
            "query",
            "mutation",
            "subscription",
            "fragment",
            "on",
            "type",
            "implements",
            "repeatable",
        ]
    );
}

#[test]
fn parser_empty_selection_sets_and_descriptions() {
    // Empty selection sets allowed by default (current draft / graphql-js v17+).
    let doc = parse("{ node { } }")
        .into_result()
        .expect("empty nested ss");
    let Definition::Operation(op) = &doc.definitions[0] else {
        panic!("expected op");
    };
    let Selection::Field(f) = &op.selection_set.selections[0] else {
        panic!("expected field");
    };
    assert_eq!(f.selection_set.as_ref().unwrap().selections, Vec::new());

    let empty_op = parse("{ }").into_result().expect("empty op ss");
    let Definition::Operation(op) = &empty_op.definitions[0] else {
        panic!("expected op");
    };
    assert_eq!(op.selection_set.selections, Vec::new());

    let empty_frag = parse("fragment a on t { }")
        .into_result()
        .expect("empty frag ss");
    let Definition::Fragment(frag) = &empty_frag.definitions[0] else {
        panic!("expected frag");
    };
    assert_eq!(frag.selection_set.selections, Vec::new());

    // Disallowed when `allow_empty_selection_sets: false`.
    let options = ParseOptions {
        allow_empty_selection_sets: false,
        ..ParseOptions::default()
    };
    for (src, column) in [("{ node { } }", 10), ("{}", 2)] {
        let strict = parse_with_options(src, options);
        assert_eq!(strict.errors[0].kind, ParseErrorKind::InvalidSyntax);
        assert_eq!(strict.errors[0].location, SourceLocation::new(1, column));
    }

    // Operation, variable, and fragment descriptions.
    let described_src = "\"Operation description\"\nquery myQuery(\n  \"Variable a description\"\n  $a: Int,\n  \"\"\"Variable b\nmultiline description\"\"\"\n  $b: String\n) {\n  field(a: $a, b: $b)\n}";
    let doc = parse(described_src)
        .into_result()
        .expect("valid described op");
    let Definition::Operation(op) = &doc.definitions[0] else {
        panic!("expected op");
    };
    assert_eq!(
        op.description.as_ref().unwrap().value,
        "Operation description"
    );
    assert_eq!(
        op.variable_definitions[0]
            .description
            .as_ref()
            .unwrap()
            .value,
        "Variable a description"
    );
    assert_eq!(
        op.variable_definitions[1]
            .description
            .as_ref()
            .unwrap()
            .value,
        "Variable b\nmultiline description"
    );
    assert!(
        op.variable_definitions[1]
            .description
            .as_ref()
            .unwrap()
            .block
    );

    // Nameless query with description.
    let nameless = parse("\"Description\"\nquery {\n  node {\n    id\n  }\n}")
        .into_result()
        .expect("nameless query with description");
    let Definition::Operation(op) = &nameless.definitions[0] else {
        panic!("expected op");
    };
    assert_eq!(op.description.as_ref().unwrap().value, "Description");
    assert!(op.name.is_none());
    assert!(!op.shorthand);

    // Shorthand query with description MUST fail!
    let bad_shorthand = parse("\"\"\"Invalid\"\"\"\n  { __typename }");
    assert!(bad_shorthand.has_errors());
    assert_eq!(bad_shorthand.errors[0].kind, ParseErrorKind::InvalidSyntax);

    // Variable definition with description, default value, and directives.
    let var_full = parse("query (\n  \"desc\"\n  $foo: Int = 42 @dir\n) {\n  field(foo: $foo)\n}")
        .into_result()
        .expect("valid described variable with default and directive");
    let Definition::Operation(op) = &var_full.definitions[0] else {
        panic!("expected op");
    };
    let vd = &op.variable_definitions[0];
    assert_eq!(vd.description.as_ref().unwrap().value, "desc");
    assert_eq!(vd.default_value.as_ref().unwrap().to_i32(), Some(42));
    assert_eq!(vd.directives[0].name.as_str(), "dir");

    // Fragment with description.
    let frag_doc = parse("\"Fragment description\" fragment Foo on Bar { baz }")
        .into_result()
        .expect("valid described fragment");
    let Definition::Fragment(frag) = &frag_doc.definitions[0] else {
        panic!("expected frag");
    };
    assert_eq!(
        frag.description.as_ref().unwrap().value,
        "Fragment description"
    );
}

#[test]
fn parse_value_const_value_type_and_schema_coordinate() {
    assert_eq!(parse_value("null").unwrap().kind, ValueKind::Null);
    assert_eq!(parse_value("[123 \"abc\"]").unwrap().span, Span::new(0, 11));
    let block_list = parse_value("[ \"\"\"long\"\"\" \"short\" ]").unwrap();
    if let ValueKind::List(items) = block_list.kind {
        assert!(matches!(&items[0].kind, ValueKind::String(s) if s.block && s.value == "long"));
        assert!(matches!(&items[1].kind, ValueKind::String(s) if !s.block && s.value == "short"));
    } else {
        panic!("expected list");
    }

    assert!(parse_value("{ field: $var }").is_ok());
    assert_eq!(
        parse_value("$").unwrap_err()[0].location,
        SourceLocation::new(1, 2)
    );
    assert_eq!(
        parse_value(":").unwrap_err()[0].location,
        SourceLocation::new(1, 1)
    );

    assert!(parse_const_value("[123 \"abc\"]").is_ok());
    assert_eq!(
        parse_const_value("{ field: $var }").unwrap_err()[0].location,
        SourceLocation::new(1, 10)
    );
    assert_eq!(
        parse_const_value("$").unwrap_err()[0].location,
        SourceLocation::new(1, 1)
    );

    // parse_type
    assert_eq!(parse_type("String").unwrap().span(), Span::new(0, 6));
    assert_eq!(parse_type("MyType").unwrap().span(), Span::new(0, 6));
    assert!(matches!(parse_type("[MyType]").unwrap(), Type::List { .. }));
    assert!(matches!(
        parse_type("MyType!").unwrap(),
        Type::NonNullNamed { .. }
    ));
    assert_eq!(parse_type("[MyType!]").unwrap().to_string(), "[MyType!]");

    // parse_schema_coordinate (all 12 test cases from parser-test.ts + printer-test.ts)
    let valid_coords = [
        "MyType",
        "MyType.field",
        "MyType.field(arg:)",
        "@myDirective",
        "@myDirective(arg:)",
        "__Type",
        "Type.__metafield",
        "Type.__metafield(arg:)",
    ];
    for s in valid_coords {
        let coord = parse_schema_coordinate(s).unwrap_or_else(|e| panic!("failed on {s}: {e}"));
        assert_eq!(coord.span(), Span::from_usize(0, s.len()));
        assert_eq!(print_schema_coordinate(&coord), s);
    }

    assert!(matches!(
        parse_schema_coordinate("MyType.field(arg:)").unwrap(),
        SchemaCoordinate::Argument { .. }
    ));
    assert!(matches!(
        parse_schema_coordinate("@myDirective(arg:)").unwrap(),
        SchemaCoordinate::DirectiveArgument { .. }
    ));

    let invalid_coords = [
        ("MyType.field.deep", SourceLocation::new(1, 13)),
        ("MyType.field(arg: value)", SourceLocation::new(1, 18)),
        ("@myDirective.field", SourceLocation::new(1, 13)),
        ("# foo\nName", SourceLocation::new(1, 1)),
        ("\nName", SourceLocation::new(1, 1)),
        ("Name .field", SourceLocation::new(1, 5)),
    ];
    for (s, expected_loc) in invalid_coords {
        let err = parse_schema_coordinate(s).expect_err(&format!("expected error for {s:?}"));
        assert_eq!(err.location, expected_loc, "wrong loc for {s:?}: {err}");
    }
}

// =============================================================================
// schema-parser-test.ts
// =============================================================================

#[test]
#[allow(clippy::too_many_lines)]
fn schema_parser_definitions_and_extensions() {
    // Simple type + exact byte spans
    let simple = "type Hello {\n  world: String\n}";
    let doc = parse(simple).into_result().unwrap();
    assert_eq!(doc.span, Span::new(0, 30));
    let Definition::Type(TypeDefinition::Object(obj)) = &doc.definitions[0] else {
        panic!("expected object");
    };
    assert_eq!(obj.name.span, Span::new(5, 10));
    assert_eq!(obj.fields[0].name.span, Span::new(15, 20));
    assert_eq!(obj.fields[0].ty.span(), Span::new(22, 28));

    // Description with intervening comment
    let with_comment = "\"\"\"\nDescription\n\"\"\"\n# Even with comments between them\ntype Hello {\n  world: String\n}";
    let doc = parse(with_comment).into_result().unwrap();
    let Definition::Type(TypeDefinition::Object(obj)) = &doc.definitions[0] else {
        panic!("expected object");
    };
    let desc = obj.description.as_ref().unwrap();
    assert_eq!(desc.value, "Description");
    assert!(desc.block);
    assert_eq!(desc.span, Span::new(0, 19));

    // Description followed by non-definition throws at Int "1"
    let bad_desc = parse("\"Description\" 1");
    assert!(bad_desc.has_errors());
    assert_eq!(bad_desc.errors[0].location, SourceLocation::new(1, 15));

    // Consecutive extensions without fields
    let consec_obj = "\n      extend type Hello implements Greeting\n\n      extend type Hello implements SecondGreeting\n    ";
    let doc = parse(consec_obj).into_result().unwrap();
    assert_eq!(doc.definitions.len(), 2);

    let consec_iface = "\n      extend interface Hello implements Greeting\n\n      extend interface Hello implements SecondGreeting\n    ";
    let doc = parse(consec_iface).into_result().unwrap();
    assert_eq!(doc.definitions.len(), 2);

    // Extensions without anything throw, as do empty SDL blocks and variables in SDL const positions.
    for invalid_sdl in [
        "extend schema",
        "extend scalar Hello",
        "extend type Hello",
        "extend interface Hello",
        "extend union Hello",
        "extend enum Hello",
        "extend input Hello",
        "extend directive @Hello",
        "type Empty {}",
        "interface Empty {}",
        "enum Empty {}",
        "input Empty {}",
        "schema {}",
        "type Q { f(): Int }",
        "\"desc\" extend schema @d",
        "type T @d(arg: $var) { a: Int }",
        "input In { f: Int = $var }",
    ] {
        assert!(
            parse(invalid_sdl).has_errors(),
            "expected error for {invalid_sdl:?}"
        );
    }

    // Extension descriptions rejected in both positions
    for bad_ext_desc in [
        "\"Description\"\nextend type Hello { world: String }",
        "extend \"Description\" type Hello { world: String }",
        "\"Description\"\nextend interface Hello { world: String }",
        "extend \"Description\" interface Hello { world: String }",
    ] {
        assert!(
            parse(bad_ext_desc).has_errors(),
            "expected error for {bad_ext_desc:?}"
        );
    }

    // Schema extension with invalid op type
    let bad_schema_ext = parse("extend schema { unknown: SomeType }");
    assert!(bad_schema_ext.has_errors());
    assert_eq!(
        bad_schema_ext.errors[0].location,
        SourceLocation::new(1, 17)
    );

    // Union pipe error cases
    for (src, col) in [
        ("union Hello = |", 16),
        ("union Hello = || Wo | Rld", 16),
        ("union Hello = Wo || Rld", 19),
        ("union Hello = | Wo | Rld |", 27),
    ] {
        let out = parse(src);
        assert!(out.has_errors(), "expected error for {src:?}");
        assert_eq!(
            out.errors[0].location,
            SourceLocation::new(1, col),
            "for {src:?}"
        );
    }

    // Input object with args must fail at '('
    let bad_input = "\n      input Hello {\n        world(foo: Int): String\n      }\n    ";
    let out = parse(bad_input);
    assert!(out.has_errors());
    assert_eq!(out.errors[0].location, SourceLocation::new(3, 14));

    // Directive with incorrect location
    let bad_dir = parse("directive @foo on FIELD | INCORRECT_LOCATION");
    assert!(bad_dir.has_errors());
    assert_eq!(bad_dir.errors[0].location, SourceLocation::new(1, 27));

    // Directive extension (`extend directive @foo @bar`)
    let dir_ext_doc = parse("extend directive @foo @bar").into_result().unwrap();
    let Definition::DirectiveExtension(ext) = &dir_ext_doc.definitions[0] else {
        panic!("expected DirectiveExtension");
    };
    assert_eq!(ext.name.as_str(), "foo");
    assert_eq!(ext.name.span, Span::new(18, 21));
    assert_eq!(ext.directives.len(), 1);
    assert_eq!(ext.directives[0].name.as_str(), "bar");
    assert_eq!(ext.span, Span::new(0, 26));

    // Leading `&` in `implements`, on objects and interfaces.
    let leading_amp = parse("type User implements & Node & Resource { id: ID! }")
        .into_result()
        .expect("leading & in implements");
    let Definition::Type(TypeDefinition::Object(obj)) = &leading_amp.definitions[0] else {
        panic!("expected object");
    };
    assert_eq!(obj.interfaces.len(), 2);
    assert_eq!(obj.interfaces[0].as_str(), "Node");
    assert_eq!(obj.interfaces[1].as_str(), "Resource");
    let leading_amp = parse("interface Resource implements & Node { id: ID! }")
        .into_result()
        .expect("leading & in interface implements");
    let Definition::Type(TypeDefinition::Interface(iface)) = &leading_amp.definitions[0] else {
        panic!("expected interface");
    };
    assert_eq!(iface.interfaces.len(), 1);
    assert_eq!(iface.interfaces[0].as_str(), "Node");
}

#[test]
fn schema_parser_directive_locations() {
    // Every location, in spec order, with a leading `|` and `repeatable`.
    let locations = [
        ("QUERY", DirectiveLocationKind::Query),
        ("MUTATION", DirectiveLocationKind::Mutation),
        ("SUBSCRIPTION", DirectiveLocationKind::Subscription),
        ("FIELD", DirectiveLocationKind::Field),
        (
            "FRAGMENT_DEFINITION",
            DirectiveLocationKind::FragmentDefinition,
        ),
        ("FRAGMENT_SPREAD", DirectiveLocationKind::FragmentSpread),
        ("INLINE_FRAGMENT", DirectiveLocationKind::InlineFragment),
        (
            "VARIABLE_DEFINITION",
            DirectiveLocationKind::VariableDefinition,
        ),
        ("SCHEMA", DirectiveLocationKind::Schema),
        ("SCALAR", DirectiveLocationKind::Scalar),
        ("OBJECT", DirectiveLocationKind::Object),
        ("FIELD_DEFINITION", DirectiveLocationKind::FieldDefinition),
        (
            "ARGUMENT_DEFINITION",
            DirectiveLocationKind::ArgumentDefinition,
        ),
        ("INTERFACE", DirectiveLocationKind::Interface),
        ("UNION", DirectiveLocationKind::Union),
        ("ENUM", DirectiveLocationKind::Enum),
        ("ENUM_VALUE", DirectiveLocationKind::EnumValue),
        ("INPUT_OBJECT", DirectiveLocationKind::InputObject),
        (
            "INPUT_FIELD_DEFINITION",
            DirectiveLocationKind::InputFieldDefinition,
        ),
        (
            "DIRECTIVE_DEFINITION",
            DirectiveLocationKind::DirectiveDefinition,
        ),
    ];
    let names: Vec<_> = locations.iter().map(|(name, _)| *name).collect();
    let src = format!(
        "directive @everything(flag: Boolean = true) repeatable on | {}",
        names.join(" | ")
    );
    let doc = parse(&src).into_result().expect("every directive location");
    let Definition::Directive(def) = &doc.definitions[0] else {
        panic!("expected directive definition");
    };
    assert!(def.repeatable);
    let parsed: Vec<_> = def.locations.iter().map(|l| l.kind).collect();
    let expected: Vec<_> = locations.iter().map(|(_, kind)| *kind).collect();
    assert_eq!(parsed, expected);
}

#[test]
fn schema_parser_extensions_with_directives_and_body() {
    // Each extension kind with its directives and its body together; the
    // kitchen sink only has one or the other.
    let doc = parse_type_system(
        "extend schema @d { mutation: M }\n\
         extend scalar S @d\n\
         extend type T implements N @d { a: Int }\n\
         extend interface I implements N @d { a: Int }\n\
         extend union U @d = A | B\n\
         extend enum E @d { X }\n\
         extend input In @d { a: Int }",
    )
    .into_result()
    .expect("extensions with directives and a body");

    // (kind, directives, interfaces, members)
    let parsed: Vec<_> = doc
        .definitions
        .iter()
        .map(|def| match def {
            Definition::SchemaExtension(e) => (
                "schema",
                e.directives.len(),
                0,
                e.root_operation_types.len(),
            ),
            Definition::TypeExtension(ext) => match ext {
                TypeExtension::Scalar(e) => ("scalar", e.directives.len(), 0, 0),
                TypeExtension::Object(e) => (
                    "type",
                    e.directives.len(),
                    e.interfaces.len(),
                    e.fields.len(),
                ),
                TypeExtension::Interface(e) => (
                    "interface",
                    e.directives.len(),
                    e.interfaces.len(),
                    e.fields.len(),
                ),
                TypeExtension::Union(e) => ("union", e.directives.len(), 0, e.member_types.len()),
                TypeExtension::Enum(e) => ("enum", e.directives.len(), 0, e.values.len()),
                TypeExtension::InputObject(e) => ("input", e.directives.len(), 0, e.fields.len()),
            },
            other => panic!("expected an extension, got {other:?}"),
        })
        .collect();
    assert_eq!(
        parsed,
        [
            ("schema", 1, 0, 1),
            ("scalar", 1, 0, 0),
            ("type", 1, 1, 1),
            ("interface", 1, 1, 1),
            ("union", 1, 0, 2),
            ("enum", 1, 0, 1),
            ("input", 1, 0, 1),
        ]
    );
}

// =============================================================================
// Official kitchenSinkQuery & kitchenSinkSDL parse + print round-trip
// =============================================================================

#[test]
fn kitchen_sink_query_parses_and_roundtrips() {
    let doc = parse(GRAPHQL_JS_KITCHEN_SINK_QUERY)
        .into_result()
        .expect("official graphql-js kitchenSinkQuery must parse with zero errors");
    assert_eq!(doc.definitions.len(), 6);
    assert_eq!(
        parse_executable(GRAPHQL_JS_KITCHEN_SINK_QUERY)
            .into_result()
            .expect("kitchenSinkQuery is an executable document"),
        doc
    );

    // Operation 0: described named query with described variable
    let Definition::Operation(op0) = &doc.definitions[0] else {
        panic!("expected op0");
    };
    assert_eq!(op0.operation_type, OperationType::Query);
    assert_eq!(op0.description.as_ref().unwrap().value, "Query description");
    assert_eq!(
        op0.variable_definitions[0]
            .description
            .as_ref()
            .unwrap()
            .value,
        "Very complex variable"
    );

    // Fragment 3: described fragment with block string
    let Definition::Fragment(frag) = &doc.definitions[3] else {
        panic!("expected fragment");
    };
    assert_eq!(
        frag.description.as_ref().unwrap().value,
        "Fragment description"
    );

    // Pretty & compact round-trip + idempotency
    let pretty1 = print_document(&doc);
    let reparsed1 = parse(&pretty1)
        .into_result()
        .unwrap_or_else(|e| panic!("failed reparse of pretty kitchenSinkQuery: {e:?}\n{pretty1}"));
    let pretty2 = print_document(&reparsed1);
    assert_eq!(pretty1, pretty2, "pretty printer not idempotent");

    let compact1 = print_document_compact(&doc);
    let reparsed2 = parse(&compact1).into_result().unwrap_or_else(|e| {
        panic!("failed reparse of compact kitchenSinkQuery: {e:?}\n{compact1}")
    });
    let compact2 = print_document_compact(&reparsed2);
    assert_eq!(compact1, compact2, "compact printer not idempotent");
}

#[test]
fn kitchen_sink_sdl_parses_and_roundtrips() {
    let doc = parse(GRAPHQL_JS_KITCHEN_SINK_SDL)
        .into_result()
        .expect("official graphql-js kitchenSinkSDL must parse with zero errors");
    assert_eq!(
        parse_type_system(GRAPHQL_JS_KITCHEN_SINK_SDL)
            .into_result()
            .expect("kitchenSinkSDL is a type system document"),
        doc
    );

    let one_of = doc
        .definitions
        .iter()
        .find_map(|d| match d {
            Definition::Type(TypeDefinition::InputObject(i))
                if i.name.as_str() == "OneOfInputType" =>
            {
                Some(i)
            }
            _ => None,
        })
        .expect("input OneOfInputType");
    assert_eq!(one_of.directives[0].name.as_str(), "oneOf");

    // Verify DIRECTIVE_DEFINITION location, directive on directive definition, and extend directive
    let on_dir_def = doc
        .definitions
        .iter()
        .find_map(|d| match d {
            Definition::Directive(dd) if dd.name.as_str() == "onDirectiveDefinition" => Some(dd),
            _ => None,
        })
        .expect("directive @onDirectiveDefinition");
    assert_eq!(
        on_dir_def.locations[0].kind,
        DirectiveLocationKind::DirectiveDefinition
    );

    let skip_dir = doc
        .definitions
        .iter()
        .find_map(|d| match d {
            Definition::Directive(dd) if dd.name.as_str() == "skip" => Some(dd),
            _ => None,
        })
        .expect("directive @skip");
    assert_eq!(skip_dir.directives.len(), 1);
    assert_eq!(
        skip_dir.directives[0].name.as_str(),
        "onDirectiveDefinition"
    );

    assert!(doc.definitions.iter().any(|d| matches!(
        d,
        Definition::DirectiveExtension(ext) if ext.name.as_str() == "skip"
    )));

    assert!(doc.definitions.iter().any(|d| matches!(
        d,
        Definition::TypeExtension(TypeExtension::InputObject(ext)) if ext.name.as_str() == "InputType"
    )));

    // Pretty & compact round-trip + idempotency
    let pretty1 = print_document(&doc);
    let reparsed1 = parse(&pretty1)
        .into_result()
        .unwrap_or_else(|e| panic!("failed reparse of pretty kitchenSinkSDL: {e:?}\n{pretty1}"));
    let pretty2 = print_document(&reparsed1);
    assert_eq!(pretty1, pretty2, "pretty SDL printer not idempotent");

    let compact1 = print_document_compact(&doc);
    let reparsed2 = parse(&compact1)
        .into_result()
        .unwrap_or_else(|e| panic!("failed reparse of compact kitchenSinkSDL: {e:?}\n{compact1}"));
    let compact2 = print_document_compact(&reparsed2);
    assert_eq!(compact1, compact2, "compact SDL printer not idempotent");
}

#[test]
fn printer_empty_selection_sets() {
    let ast = parse("{ foo { } bar { ... on Baz { } } }")
        .into_result()
        .unwrap();
    assert_eq!(
        print_document(&ast),
        "{\n  foo {}\n  bar {\n    ... on Baz {}\n  }\n}\n"
    );

    let empty_op = parse("{ }").into_result().unwrap();
    assert_eq!(print_document(&empty_op), "{}\n");
}

#[test]
fn parse_type_with_options_enforces_source_token_and_comment_limits() {
    let source = "[User!]!";
    assert!(
        parse_type_with_options(
            source,
            ParseOptions {
                max_source_bytes: Some(source.len()),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );

    let too_long = parse_type_with_options(
        "[User!]! ",
        ParseOptions {
            max_source_bytes: Some(source.len()),
            ..ParseOptions::default()
        },
    )
    .expect_err("source exceeding max_source_bytes must fail");
    assert_eq!(too_long.len(), 1);
    assert_eq!(too_long[0].kind, ParseErrorKind::SourceLimitExceeded);
    assert_eq!(too_long[0].location, SourceLocation::new(1, 9));

    let zero_limit = parse_type_with_options(
        "User",
        ParseOptions {
            max_source_bytes: Some(0),
            ..ParseOptions::default()
        },
    )
    .expect_err("max_source_bytes = 0 must reject non-empty type");
    assert_eq!(zero_limit.len(), 1);
    assert_eq!(zero_limit[0].kind, ParseErrorKind::SourceLimitExceeded);

    // Token limit: `[` `User` `!` `]` `!` = 5 tokens.
    assert!(
        parse_type_with_options(
            source,
            ParseOptions {
                max_tokens: Some(5),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );
    let too_many_tokens = parse_type_with_options(
        source,
        ParseOptions {
            max_tokens: Some(4),
            ..ParseOptions::default()
        },
    )
    .expect_err("type exceeding max_tokens must fail");
    assert!(
        too_many_tokens
            .iter()
            .any(|e| e.kind == ParseErrorKind::TokenLimitExceeded),
        "expected TokenLimitExceeded, got {too_many_tokens:?}"
    );

    // Comment limit.
    let commented = "# one\n# two\nUser";
    assert!(
        parse_type_with_options(
            commented,
            ParseOptions {
                max_comments: Some(2),
                ..ParseOptions::default()
            }
        )
        .is_ok()
    );
    let too_many_comments = parse_type_with_options(
        commented,
        ParseOptions {
            max_comments: Some(1),
            ..ParseOptions::default()
        },
    )
    .expect_err("type exceeding max_comments must fail");
    assert!(
        too_many_comments
            .iter()
            .any(|e| e.kind == ParseErrorKind::CommentLimitExceeded),
        "expected CommentLimitExceeded, got {too_many_comments:?}"
    );
}

#[test]
fn parse_type_enforces_default_and_custom_depth_limits() {
    // Default nesting depth limit (256) applies through `parse_type`.
    let at_default_depth = format!("{}User{}", "[".repeat(256), "]".repeat(256));
    assert!(parse_type(&at_default_depth).is_ok());
    let over_default_depth = format!("{}User{}", "[".repeat(257), "]".repeat(257));
    let depth_errs =
        parse_type(&over_default_depth).expect_err("type exceeding default max_depth must fail");
    assert!(
        depth_errs
            .iter()
            .any(|e| e.kind == ParseErrorKind::NestingLimitExceeded),
        "expected NestingLimitExceeded, got {depth_errs:?}"
    );

    // Custom depth limit and max_errors = 0 still report aborts as errors.
    let custom_depth_errs = parse_type_with_options(
        "[[User]]",
        ParseOptions {
            max_nesting_depth: 1,
            max_errors: 0,
            ..ParseOptions::default()
        },
    )
    .expect_err("type exceeding custom max_depth must fail");
    assert!(
        custom_depth_errs
            .iter()
            .any(|e| e.kind == ParseErrorKind::NestingLimitExceeded),
        "expected NestingLimitExceeded, got {custom_depth_errs:?}"
    );
}
