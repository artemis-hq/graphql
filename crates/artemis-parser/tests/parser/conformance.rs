//! GraphQL specification conformance, span/location, and error-recovery tests
//! for `artemis-parser`.

use artemis_parser::{
    Definition, DirectiveLocationKind, Lexer, OperationType, ParseErrorKind, ParseOptions,
    Selection, SourceLocation, Span, TokenKind, TypeDefinition, TypeExtension, ValueKind, parse,
    parse_const_value, parse_executable, parse_type, parse_type_system, parse_value,
    parse_with_options,
};

fn lex_all(src: &str) -> Result<Vec<(TokenKind, String)>, artemis_parser::ParseError> {
    let mut lexer = Lexer::new(src);
    let mut out = Vec::new();
    loop {
        let tok = lexer.next_token()?;
        if tok.kind == TokenKind::Eof {
            break;
        }
        out.push((tok.kind, tok.text.to_owned()));
    }
    Ok(out)
}

// =============================================================================
// Lexer Conformance
// =============================================================================

#[test]
fn lex_ignored_tokens_bom_whitespace_commas_comments() {
    let src = "\u{FEFF}  \t , , \r\n # comment 1\r# comment 2\n foo , bar # trailing";
    let tokens = lex_all(src).expect("should lex ignored tokens");
    assert_eq!(
        tokens,
        vec![
            (TokenKind::Name, "foo".to_owned()),
            (TokenKind::Name, "bar".to_owned()),
        ]
    );
}

#[test]
fn lex_all_punctuators() {
    let src = "! $ & ( ) ... : = @ [ ] { | }";
    let tokens = lex_all(src).expect("should lex all punctuators");
    let kinds: Vec<_> = tokens.into_iter().map(|(k, _)| k).collect();
    assert_eq!(
        kinds,
        vec![
            TokenKind::Bang,
            TokenKind::Dollar,
            TokenKind::Amp,
            TokenKind::ParenL,
            TokenKind::ParenR,
            TokenKind::Spread,
            TokenKind::Colon,
            TokenKind::Equals,
            TokenKind::At,
            TokenKind::BracketL,
            TokenKind::BracketR,
            TokenKind::BraceL,
            TokenKind::Pipe,
            TokenKind::BraceR,
        ]
    );

    assert_eq!(
        lex_all(".").unwrap_err().kind,
        ParseErrorKind::UnexpectedCharacter
    );
    assert_eq!(
        lex_all("..").unwrap_err().kind,
        ParseErrorKind::UnexpectedCharacter
    );
}

#[test]
fn lex_numbers_valid_and_invalid() {
    let valid_ints = ["0", "-0", "4", "9", "4123", "-4", "-9", "-4123"];
    for s in valid_ints {
        let tokens = lex_all(s).unwrap_or_else(|e| panic!("failed on {s}: {e}"));
        assert_eq!(tokens, vec![(TokenKind::Int, s.to_owned())]);
    }

    let valid_floats = [
        "0.0",
        "-0.0",
        "4.123",
        "-4.123",
        "0.123",
        "123e4",
        "123E4",
        "123e-4",
        "123e+4",
        "-1.123e4",
        "-1.123E4",
        "-1.123e-4",
        "-1.123e+4",
        "-1.123e4567",
    ];
    for s in valid_floats {
        let tokens = lex_all(s).unwrap_or_else(|e| panic!("failed on {s}: {e}"));
        assert_eq!(tokens, vec![(TokenKind::Float, s.to_owned())]);
    }

    let invalid_numbers = [
        "-", "00", "01", "-01", "01.23", "1.", ".123", "1.A", "1.e2", "1e", "1e+", "1e-", "1.2e",
        "1.2e+", "123abc", "123_4", "1.2.3", "1.2e3abc", "-A",
    ];
    for s in invalid_numbers {
        let err = lex_all(s).expect_err(&format!("expected invalid number for {s:?}"));
        assert_eq!(
            err.kind,
            ParseErrorKind::InvalidNumber,
            "wrong error for {s:?}"
        );
    }
}

#[test]
fn lex_single_line_strings_and_escapes() {
    let cases = [
        (r#""""#, ""),
        (r#""simple""#, "simple"),
        (r#"" white space ""#, " white space "),
        (r#""quote \"""#, "quote \""),
        (r#""escaped \n\r\b\t\f""#, "escaped \n\r\u{0008}\t\u{000C}"),
        (r#""slashes \\ \/""#, "slashes \\ /"),
        (
            r#""unicode \u1234\u5678\u90AB\uCDEF""#,
            "unicode \u{1234}\u{5678}\u{90AB}\u{CDEF}",
        ),
        // Draft spec variable-width Unicode escapes:
        (r#""var \u{41}\u{1F600}\u{000001F680}""#, "var A😀🚀"),
        // UTF-16 surrogate pair escape:
        (r#""surrogate \uD83D\uDE00""#, "surrogate 😀"),
        // Raw UTF-8:
        (r#""héllo 日本語 🎉""#, "héllo 日本語 🎉"),
    ];

    for (src, expected) in cases {
        let val = parse_const_value(src).unwrap_or_else(|e| panic!("failed on {src}: {e:?}"));
        match val.kind {
            ValueKind::String(sv) => {
                assert!(!sv.block);
                assert_eq!(sv.value, expected, "mismatch for {src}");
            }
            other => panic!("expected String for {src}, got {other:?}"),
        }
    }
}

#[test]
fn lex_invalid_strings() {
    let invalid = [
        ("\"", ParseErrorKind::UnterminatedString),
        ("\"no end quote", ParseErrorKind::UnterminatedString),
        ("\"multi\nline\"", ParseErrorKind::UnterminatedString),
        ("\"multi\rline\"", ParseErrorKind::UnterminatedString),
        ("\"bad \\x escape\"", ParseErrorKind::InvalidEscape),
        ("\"bad \\u123\"", ParseErrorKind::InvalidEscape),
        ("\"bad \\uZZZZ\"", ParseErrorKind::InvalidEscape),
        ("\"bad \\u{}\"", ParseErrorKind::InvalidEscape),
        ("\"bad \\u{110000}\"", ParseErrorKind::InvalidEscape),
        ("\"bad \\u{D800}\"", ParseErrorKind::InvalidEscape),
        ("\"bad \\u{1F600\"", ParseErrorKind::InvalidEscape),
        ("\"unpaired high \\uD83D\"", ParseErrorKind::InvalidEscape),
        (
            "\"high + non-low \\uD83D\\u0041\"",
            ParseErrorKind::InvalidEscape,
        ),
        ("\"unpaired low \\uDE00\"", ParseErrorKind::InvalidEscape),
    ];

    for (src, expected_kind) in invalid {
        let err = lex_all(src).expect_err(&format!("expected error for {src:?}"));
        assert_eq!(
            err.kind, expected_kind,
            "wrong error kind for {src:?}: {err}"
        );
    }
}

fn parse_string_const(src: &str) -> artemis_parser::StringValue {
    let val = parse_const_value(src).unwrap_or_else(|e| panic!("failed on {src:?}: {e:?}"));
    match val.kind {
        ValueKind::String(sv) => sv,
        other => panic!("expected String for {src:?}, got {other:?}"),
    }
}

#[test]
fn lex_and_parse_september_2025_source_characters() {
    // §2.1 SourceCharacter is any Unicode scalar value. Control characters
    // U+0000..=U+001F (other than LineTerminator in comments and single-line
    // strings), U+007F, C1 controls, and supplementary code points are accepted
    // inside comments, single-line strings, and block strings.
    let mut non_newline_controls: Vec<char> = (0x00u32..=0x1F)
        .filter(|&cp| cp != 0x0A && cp != 0x0D)
        .map(|cp| char::from_u32(cp).unwrap())
        .collect();
    non_newline_controls.extend([
        '\u{007F}',
        '\u{0085}',
        '\u{009F}',
        '\u{2028}',
        '\u{2029}',
        '\u{10FFFF}',
    ]);

    for ch in non_newline_controls {
        let code = u32::from(ch);
        // Inside comments (terminated by LF, CR, CRLF, and EOF).
        for term in ["\n", "\r", "\r\n"] {
            let doc_src = format!("{{a #{ch}{term}b}}");
            assert!(
                parse_executable(&doc_src).is_ok(),
                "comment with U+{code:04X} before {term:?} should parse",
            );
        }
        assert!(
            parse_executable(&format!("{{a}} #{ch}")).is_ok(),
            "trailing comment with U+{code:04X} at EOF should parse",
        );

        // Inside single-line strings (short, >8-byte SWAR handoff, and combined with escapes).
        let short = parse_string_const(&format!("\"{ch}\""));
        assert!(!short.block);
        assert_eq!(short.value.as_str(), ch.to_string());

        let long = parse_string_const(&format!("\"0123456789{ch}abcdefgh\""));
        assert_eq!(long.value.as_str(), format!("0123456789{ch}abcdefgh"));

        let mixed = parse_string_const(&format!("\"prefix{ch}\\n{ch}suffix\""));
        assert_eq!(mixed.value.as_str(), format!("prefix{ch}\n{ch}suffix"));

        // Inside block strings (single-line and multiline).
        let block = parse_string_const(&format!("\"\"\"{ch}\"\"\""));
        assert!(block.block);
        let expected_single = if ch == '\t' {
            String::new()
        } else {
            ch.to_string()
        };
        assert_eq!(block.value.as_str(), expected_single);

        let multiline = parse_string_const(&format!("\"\"\"\n  {ch}line1\n  \\\"\"\"{ch}\n\"\"\""));
        assert!(multiline.block);
        assert_eq!(multiline.value.as_str(), format!("{ch}line1\n\"\"\"{ch}"));
    }

    // Round-trip a document containing raw control characters in string and block string literals.
    let doc_with_raw_controls = "{ a(s: \"\u{0000}\u{0001}\u{0008}\u{000B}\u{000C}\u{001F}\", b: \"\"\"\u{0000}\u{000B}\u{000C}\u{001F}\"\"\") }";
    let parsed = parse_executable(doc_with_raw_controls)
        .into_result()
        .expect("document with raw control chars in strings should parse");
    let printed = artemis_parser::print_document(&parsed);
    let reparsed = parse_executable(&printed)
        .into_result()
        .expect("printed document should reparse cleanly");
    assert_eq!(parsed.definitions.len(), reparsed.definitions.len());

    // Control characters inside comments do NOT act as line terminators.
    let loc_src = "#\u{000B}\u{000C}x\n{ a(b: @) }";
    let loc_out = parse_executable(loc_src);
    assert_eq!(loc_out.errors.len(), 1);
    assert_eq!(loc_out.errors[0].location, SourceLocation::new(2, 8));
}

#[test]
fn reject_control_characters_outside_comments_and_strings() {
    // Control characters (other than Whitespace U+0009/U+0020 and
    // LineTerminator U+000A/U+000D) remain rejected outside comments and strings.
    for ch in [
        '\u{0000}', '\u{0001}', '\u{0008}', '\u{000B}', '\u{000C}', '\u{001F}', '\u{007F}',
        '\u{0085}', '\u{00A0}', '\u{2028}', '\u{2029}',
    ] {
        let code = u32::from(ch);
        for src in [
            format!("{ch}{{ a }}"),
            format!("{{ a{ch}b }}"),
            format!("{{ a(x: {ch}) }}"),
        ] {
            let out = parse_executable(&src);
            assert!(
                out.has_errors(),
                "control char U+{code:04X} outside comment/string must fail: {src:?}",
            );
            assert!(
                out.errors
                    .iter()
                    .any(|e| e.kind == ParseErrorKind::UnexpectedCharacter),
                "expected UnexpectedCharacter for U+{code:04X} in {src:?}, got {:?}",
                out.errors
            );
        }
    }

    // Neighbouring invalid string cases that must remain rejected:
    // - unescaped line terminators after a raw control character
    // - backslash followed by a raw control character (not a valid EscapedCharacter)
    // - unterminated strings / block strings containing raw control characters
    // - invalid escapes combined with raw control characters
    let invalid_cases = [
        ("\"a\u{0000}\nb\"", ParseErrorKind::UnterminatedString),
        ("\"a\u{0000}\rb\"", ParseErrorKind::UnterminatedString),
        ("\"a\u{0000}\r\nb\"", ParseErrorKind::UnterminatedString),
        ("\"\\\u{0000}\"", ParseErrorKind::InvalidEscape),
        ("\"\\\u{000B}\"", ParseErrorKind::InvalidEscape),
        ("\"\\\u{000C}\"", ParseErrorKind::InvalidEscape),
        ("\"\\\u{001F}\"", ParseErrorKind::InvalidEscape),
        ("\"\u{0000}\\q\"", ParseErrorKind::InvalidEscape),
        ("\"\\q\u{0000}\"", ParseErrorKind::InvalidEscape),
        ("\"a\u{0000}", ParseErrorKind::UnterminatedString),
        ("\"\"\"a\u{0000}", ParseErrorKind::UnterminatedString),
        (
            "\"\"\"a\u{0000}\\\"\"\"",
            ParseErrorKind::UnterminatedString,
        ),
    ];
    for (src, expected_kind) in invalid_cases {
        let err = lex_all(src).expect_err(&format!("expected error for {src:?}"));
        assert_eq!(
            err.kind, expected_kind,
            "wrong error kind for {src:?}: {err}"
        );
    }

    // Comment limits still apply to comments containing raw control characters.
    let limited = parse_with_options(
        "#\u{0000}\n#\u{0001}\n{ a }",
        ParseOptions {
            max_comments: Some(1),
            ..ParseOptions::default()
        },
    );
    assert!(
        limited
            .errors
            .iter()
            .any(|e| e.kind == ParseErrorKind::CommentLimitExceeded),
        "expected CommentLimitExceeded, got {:?}",
        limited.errors
    );
}

#[test]
fn lex_block_strings_spec_indentation_and_escapes() {
    // Spec example: common indent removal, blank leading/trailing line stripping.
    let spec_example = "\"\"\"\n    Hello,\n      World!\n\n    Yours,\n      GraphQL.\n  \"\"\"";
    let val = parse_const_value(spec_example).expect("valid block string");
    match val.kind {
        ValueKind::String(sv) => {
            assert!(sv.block);
            assert_eq!(sv.value, "Hello,\n  World!\n\nYours,\n  GraphQL.");
        }
        other => panic!("expected String, got {other:?}"),
    }

    // First line indent is NOT part of common indent calculation.
    let first_line = "\"\"\"  first\n    second\n      third\n\"\"\"";
    let val = parse_const_value(first_line).expect("valid block string");
    match val.kind {
        ValueKind::String(sv) => assert_eq!(sv.value, "  first\nsecond\n  third"),
        other => panic!("expected String, got {other:?}"),
    }

    // Escaped triple quote and preserved backslashes.
    let escaped = "\"\"\"\n  contains \\\"\"\" and \\n verbatim\n\"\"\"";
    let val = parse_const_value(escaped).expect("valid block string");
    match val.kind {
        ValueKind::String(sv) => assert_eq!(sv.value, "contains \"\"\" and \\n verbatim"),
        other => panic!("expected String, got {other:?}"),
    }

    // CRLF and CR normalization.
    let crlf = "\"\"\"\r\n  line1\r\n  line2\r  line3\r\n\"\"\"";
    let val = parse_const_value(crlf).expect("valid block string");
    match val.kind {
        ValueKind::String(sv) => assert_eq!(sv.value, "line1\nline2\nline3"),
        other => panic!("expected String, got {other:?}"),
    }

    // Empty and whitespace-only block strings.
    for empty in ["\"\"\"\"\"\"", "\"\"\"   \n\t\n  \"\"\""] {
        let val = parse_const_value(empty).expect("valid empty block string");
        match val.kind {
            ValueKind::String(sv) => assert_eq!(sv.value, ""),
            other => panic!("expected String, got {other:?}"),
        }
    }

    // Unterminated block string.
    assert_eq!(
        lex_all("\"\"\"unterminated").unwrap_err().kind,
        ParseErrorKind::UnterminatedString
    );
    assert_eq!(
        lex_all("\"\"\"escaped end \\\"\"\"").unwrap_err().kind,
        ParseErrorKind::UnterminatedString
    );
}

// =============================================================================
// Executable Document Conformance
// =============================================================================

#[test]
fn parse_kitchen_sink_executable_document() {
    let kitchen_sink = r#"
query queryName($foo: ComplexType, $site: Site = MOBILE @varDir(a: 1)) @onQuery {
  whoever123is: node(id: [123, 456]) {
    id
    ... on User @defer {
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
  like(story: 123) @defer {
    story {
      id
    }
  }
}

subscription StoryLikeSubscription(
  $input: StoryLikeSubscribeInput = { clientSubscriptionId: "abc", nested: [1, 2.5, true, false, null, ENUM_VAL] }
) @onSubscription {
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

fragment frag on Friend @onFragmentDefinition {
  foo(size: $size, bar: $b, obj: { key: "value", block: """
    block string uses \"""
  """ })
}

{
  unnamed(truthy: true, falsy: false, nullish: null)
  query
  mutation
  subscription
  fragment
  on
  type
  implements
  repeatable
}
"#;

    let doc = parse_executable(kitchen_sink)
        .into_result()
        .expect("kitchen sink executable document should parse cleanly");
    assert_eq!(doc.definitions.len(), 5);

    match &doc.definitions[0] {
        Definition::Operation(op) => {
            assert_eq!(op.operation_type, OperationType::Query);
            assert!(!op.shorthand);
            assert_eq!(op.name.as_ref().unwrap().as_str(), "queryName");
            assert_eq!(op.variable_definitions.len(), 2);
            assert_eq!(op.variable_definitions[1].directives.len(), 1);
            assert_eq!(
                op.variable_definitions[1].directives[0].name.as_str(),
                "varDir"
            );
        }
        other => panic!("expected Query operation, got {other:?}"),
    }

    match &doc.definitions[4] {
        Definition::Operation(op) => {
            assert_eq!(op.operation_type, OperationType::Query);
            assert!(op.shorthand);
            assert_eq!(op.selection_set.selections.len(), 9);
        }
        other => panic!("expected shorthand Query, got {other:?}"),
    }
}

#[test]
fn reject_invalid_executable_syntax() {
    let cases = [
        ("", ParseErrorKind::UnexpectedEof),
        ("# comment only\n   ", ParseErrorKind::UnexpectedEof),
        ("{ field() }", ParseErrorKind::InvalidSyntax),
        ("query () { a }", ParseErrorKind::InvalidSyntax),
        ("fragment on on User { id }", ParseErrorKind::InvalidSyntax),
        ("query { ...on }", ParseErrorKind::UnexpectedToken),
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
        ("\"desc\" { a }", ParseErrorKind::InvalidSyntax),
    ];

    for (src, expected) in cases {
        let out = parse(src);
        assert!(
            out.has_errors(),
            "expected error for {src:?}, but parsed cleanly"
        );
        assert!(
            out.errors.iter().any(|e| e.kind == expected),
            "expected {expected:?} for {src:?}, got {:?}",
            out.errors
        );
    }

    // Strict mode rejects empty selection sets.
    let strict_empty = parse_with_options(
        "{}",
        ParseOptions {
            allow_empty_selection_sets: false,
            ..ParseOptions::default()
        },
    );
    assert!(
        strict_empty
            .errors
            .iter()
            .any(|e| e.kind == ParseErrorKind::InvalidSyntax)
    );
}

// =============================================================================
// SDL & Draft Spec Conformance
// =============================================================================

#[test]
#[allow(clippy::too_many_lines)]
fn parse_kitchen_sink_sdl_and_extensions() {
    let sdl = r#"
"""Schema description."""
schema @schemaDir(arg: "val") {
  query: Query
  mutation: Mutation
  subscription: Subscription
}

"Custom scalar description"
scalar UUID @specifiedBy(url: "https://tools.ietf.org/html/rfc4122")

interface Node {
  id: ID!
}

interface Resource implements & Node {
  id: ID!
  url: String!
}

"""Object implementing multiple interfaces with leading ampersand."""
type User implements & Node & Resource @dir(a: [1, 2], b: { k: "v" }) {
  id: ID!
  url: String!
  "Field description"
  posts(
    "Arg description"
    first: Int = 10 @argDir
    filter: PostFilter = {}
  ): [Post!]! @fieldDir
}

type Post implements Node {
  id: ID!
  title: String!
}

union SearchResult @unionDir = | User | Post

enum Role @enumDir {
  "Administrator"
  ADMIN @deprecated(reason: "Use SUPER_ADMIN")
  MEMBER
}

input PostFilter @oneOf {
  byAuthor: ID
  byTag: String
}

"""Repeatable directive covering all 19 specification locations."""
directive @everything(flag: Boolean = true) repeatable on
  | QUERY
  | MUTATION
  | SUBSCRIPTION
  | FIELD
  | FRAGMENT_DEFINITION
  | FRAGMENT_SPREAD
  | INLINE_FRAGMENT
  | VARIABLE_DEFINITION
  | SCHEMA
  | SCALAR
  | OBJECT
  | FIELD_DEFINITION
  | ARGUMENT_DEFINITION
  | INTERFACE
  | UNION
  | ENUM
  | ENUM_VALUE
  | INPUT_OBJECT
  | INPUT_FIELD_DEFINITION

extend schema @extDir {
  mutation: Mutation
}

extend schema @onlyDir

extend scalar UUID @extScalar

extend type User implements Named @extObj {
  email: String!
}

extend interface Resource implements Timestamped @extIface {
  createdAt: String!
}

extend union SearchResult @extUnion = Comment

extend enum Role @extEnum {
  SUPER_ADMIN
}

extend input PostFilter @extInput {
  byDate: String
}
"#;

    let doc = parse_type_system(sdl)
        .into_result()
        .expect("kitchen sink SDL should parse cleanly");

    // Verify directive definition parsed all 19 locations and `repeatable`.
    let dir_def = doc
        .definitions
        .iter()
        .find_map(|d| match d {
            Definition::Directive(dd) if dd.name.as_str() == "everything" => Some(dd),
            _ => None,
        })
        .expect("directive @everything");
    assert!(dir_def.repeatable);
    assert_eq!(dir_def.locations.len(), 19);
    assert_eq!(
        dir_def.locations[7].kind,
        DirectiveLocationKind::VariableDefinition
    );
    assert_eq!(
        dir_def.locations[18].kind,
        DirectiveLocationKind::InputFieldDefinition
    );

    // Verify @oneOf on input object.
    let input_def = doc
        .definitions
        .iter()
        .find_map(|d| match d {
            Definition::Type(TypeDefinition::InputObject(i)) if i.name.as_str() == "PostFilter" => {
                Some(i)
            }
            _ => None,
        })
        .expect("input PostFilter");
    assert_eq!(input_def.directives[0].name.as_str(), "oneOf");

    // Verify all 7 extension kinds present.
    let mut saw_schema_ext = 0;
    let mut saw_type_exts = 0;
    for def in &doc.definitions {
        match def {
            Definition::SchemaExtension(_) => saw_schema_ext += 1,
            Definition::TypeExtension(
                TypeExtension::Scalar(_)
                | TypeExtension::Object(_)
                | TypeExtension::Interface(_)
                | TypeExtension::Union(_)
                | TypeExtension::Enum(_)
                | TypeExtension::InputObject(_),
            ) => saw_type_exts += 1,
            _ => {}
        }
    }
    assert_eq!(saw_schema_ext, 2);
    assert_eq!(saw_type_exts, 6);
}

#[test]
fn reject_invalid_sdl_syntax() {
    let cases = [
        "type Empty {}",
        "interface Empty {}",
        "enum Empty {}",
        "input Empty {}",
        "schema {}",
        "type Q { f(): Int }",
        "enum Bad { true }",
        "enum Bad { false }",
        "enum Bad { null }",
        "directive @d on INVALID_LOCATION",
        "extend schema",
        "extend scalar S",
        "extend type T",
        "extend interface I",
        "extend union U",
        "extend enum E",
        "extend input In",
        "\"desc\" extend type T { a: Int }",
        "\"desc\" extend schema @d",
        "type T @d(arg: $var) { a: Int }",
        "input In { f: Int = $var }",
    ];

    for src in cases {
        let out = parse(src);
        assert!(
            out.has_errors(),
            "expected syntax error for {src:?}, but parsed cleanly"
        );
    }
}

#[test]
fn mode_enforcement_executable_vs_type_system() {
    let mixed = "type Query { ok: Boolean } query { ok }";
    assert!(parse(mixed).is_ok());

    let exec_out = parse_executable(mixed);
    assert_eq!(exec_out.errors.len(), 1);
    assert_eq!(exec_out.errors[0].kind, ParseErrorKind::InvalidSyntax);
    assert_eq!(exec_out.document.definitions.len(), 1);

    let sdl_out = parse_type_system(mixed);
    assert_eq!(sdl_out.errors.len(), 1);
    assert_eq!(sdl_out.errors[0].kind, ParseErrorKind::InvalidSyntax);
    assert_eq!(sdl_out.document.definitions.len(), 1);
}

#[test]
fn parse_standalone_type_and_value_helpers() {
    let ty = parse_type("[[String!]!]!").expect("valid nested type");
    assert_eq!(ty.to_string(), "[[String!]!]!");
    assert!(ty.is_non_null());
    assert!(
        ty.list_item()
            .is_some_and(|inner| inner.is_non_null() && inner.is_list())
    );
    assert_eq!(ty.type_name().as_str(), "String");
    assert!(parse_type("String! extra").is_err());

    // Double non-null diagnostics keep exact order and spans for both named and list types.
    let err_named = parse_type("Int!!").unwrap_err();
    assert_eq!(err_named.len(), 1);
    assert_eq!(err_named[0].kind, ParseErrorKind::InvalidSyntax);
    assert_eq!(err_named[0].span, Span::new(4, 5));

    let err_list = parse_type("[Int]!!").unwrap_err();
    assert_eq!(err_list.len(), 1);
    assert_eq!(err_list[0].kind, ParseErrorKind::InvalidSyntax);
    assert_eq!(err_list[0].span, Span::new(6, 7));

    let v = parse_value("{ a: $x, b: [1, 2.5, true, null, FOO] }").expect("valid value");
    assert_eq!(v.to_string(), "{ a: $x, b: [1, 2.5, true, null, FOO] }");
    assert!(parse_const_value("{ a: $x }").is_err());
    assert!(parse_const_value("42 extra").is_err());
}

// =============================================================================
// Spans, Locations, Error Recovery & Resilience
// =============================================================================

#[test]
fn spans_slice_original_source_accurately() {
    let src = "query GetUser($id: ID!) {\n  me: user(id: $id) {\n    name\n  }\n}\n";
    let doc = parse(src).into_result().expect("valid query");
    let Definition::Operation(op) = &doc.definitions[0] else {
        panic!("expected operation");
    };
    assert_eq!(op.span.slice(src), Some(src.trim_end()));
    assert_eq!(op.name.as_ref().unwrap().span.slice(src), Some("GetUser"));
    assert_eq!(op.variable_definitions[0].span.slice(src), Some("$id: ID!"));
    assert_eq!(op.variable_definitions[0].name.span.slice(src), Some("id"));
    assert_eq!(op.variable_definitions[0].ty.span().slice(src), Some("ID!"));

    let Selection::Field(field) = &op.selection_set.selections[0] else {
        panic!("expected field");
    };
    assert_eq!(field.alias.as_ref().unwrap().span.slice(src), Some("me"));
    assert_eq!(field.name.span.slice(src), Some("user"));
    assert_eq!(field.arguments[0].span.slice(src), Some("id: $id"));
    assert_eq!(field.arguments[0].value.span.slice(src), Some("$id"));
}

#[test]
fn error_locations_handle_lf_crlf_cr_and_utf8() {
    // Line 1: "query {\n"
    // Line 2: "  # café\r\n"
    // Line 3: "  foo(a: @)\r"
    // Line 4: "  bar(b: !)"
    let src = "query {\n  # café\r\n  foo(a: @)\r  bar(b: !)";
    let out = parse(src);
    assert!(
        out.errors.len() >= 2,
        "expected >= 2 recovered errors, got {:?}",
        out.errors
    );
    assert_eq!(out.errors[0].location, SourceLocation::new(3, 10));
    assert_eq!(out.errors[1].location, SourceLocation::new(4, 10));

    // UTF-8 column count on the same line: "héllo" is 5 chars, 6 bytes.
    let utf8_src = "{ a(s: \"héllo\", b: @) }";
    let utf8_out = parse(utf8_src);
    assert_eq!(utf8_out.errors.len(), 1);
    // Position of '@' is char index 19 -> 1-based column 20.
    assert_eq!(utf8_out.errors[0].location, SourceLocation::new(1, 20));
}

#[test]
fn error_recovery_reports_multiple_errors_and_recovers_valid_nodes() {
    let out = parse(artemis_bench::corpora::graphql::ERROR_RECOVERY_DOCUMENT);
    assert!(
        out.errors.len() >= 4,
        "expected at least 4 distinct errors, got {}: {:?}",
        out.errors.len(),
        out.errors
    );

    // First and last valid definitions must both be recovered!
    let type_names: Vec<&str> = out
        .document
        .definitions
        .iter()
        .filter_map(|d| match d {
            Definition::Type(t) => Some(t.name().as_str()),
            _ => None,
        })
        .collect();
    assert!(
        type_names.contains(&"ValidFirst"),
        "expected ValidFirst to be recovered, got {type_names:?}"
    );
    assert!(
        type_names.contains(&"ValidLast"),
        "expected ValidLast to be recovered, got {type_names:?}"
    );
}

#[test]
fn recursion_limit_prevents_stack_overflow() {
    let deep_query = "{ a ".repeat(300) + &"}".repeat(300);
    let out = parse_with_options(
        &deep_query,
        ParseOptions {
            max_nesting_depth: 64,
            max_errors: 20,
            ..ParseOptions::default()
        },
    );
    assert!(
        out.errors
            .iter()
            .any(|e| e.kind == ParseErrorKind::NestingLimitExceeded),
        "expected NestingLimitExceeded, got {:?}",
        out.errors
    );

    let deep_list = format!("query {{ f(a: {}{}) }}", "[".repeat(120), "]".repeat(120));
    let out = parse_with_options(
        &deep_list,
        ParseOptions {
            max_nesting_depth: 64,
            max_errors: 20,
            ..ParseOptions::default()
        },
    );
    assert!(
        out.errors
            .iter()
            .any(|e| e.kind == ParseErrorKind::NestingLimitExceeded),
        "expected NestingLimitExceeded on nested list, got {:?}",
        out.errors
    );
}

#[test]
fn truncated_prefixes_never_panic_or_hang() {
    for sample in [
        artemis_bench::corpora::graphql::SMALL_SDL,
        artemis_bench::corpora::graphql::FRAGMENT_HEAVY_QUERY,
        artemis_bench::corpora::graphql::ERROR_RECOVERY_DOCUMENT,
    ] {
        for (idx, _) in sample.char_indices() {
            let prefix = &sample[..idx];
            let _ = parse(prefix);
        }
    }
}

#[test]
fn from_str_and_conversion_helpers() {
    use artemis_parser::{ParseDirectiveLocationKindError, ParseOperationTypeError};

    for op in [
        OperationType::Query,
        OperationType::Mutation,
        OperationType::Subscription,
    ] {
        assert_eq!(op.as_str().parse::<OperationType>(), Ok(op));
    }
    assert_eq!(
        "QUERY".parse::<OperationType>(),
        Err(ParseOperationTypeError)
    );
    assert_eq!(
        "other".parse::<OperationType>(),
        Err(ParseOperationTypeError)
    );

    for loc in [
        DirectiveLocationKind::Query,
        DirectiveLocationKind::Mutation,
        DirectiveLocationKind::Subscription,
        DirectiveLocationKind::Field,
        DirectiveLocationKind::FragmentDefinition,
        DirectiveLocationKind::FragmentSpread,
        DirectiveLocationKind::InlineFragment,
        DirectiveLocationKind::VariableDefinition,
        DirectiveLocationKind::Schema,
        DirectiveLocationKind::Scalar,
        DirectiveLocationKind::Object,
        DirectiveLocationKind::FieldDefinition,
        DirectiveLocationKind::ArgumentDefinition,
        DirectiveLocationKind::Interface,
        DirectiveLocationKind::Union,
        DirectiveLocationKind::Enum,
        DirectiveLocationKind::EnumValue,
        DirectiveLocationKind::InputObject,
        DirectiveLocationKind::InputFieldDefinition,
        DirectiveLocationKind::DirectiveDefinition,
    ] {
        assert_eq!(loc.as_str().parse::<DirectiveLocationKind>(), Ok(loc));
    }
    assert_eq!(
        "query".parse::<DirectiveLocationKind>(),
        Err(ParseDirectiveLocationKindError)
    );

    let mut lexer = Lexer::new("# one\n# two\nfoo").max_comments(1);
    let err = lexer.next_token().unwrap_err();
    assert_eq!(err.kind, ParseErrorKind::CommentLimitExceeded);

    let span = Span::new(2, 5);
    assert_eq!(span.to_range(), 2..5);
    assert_eq!(
        SourceLocation::from_span("a\nbc", Span::new(2, 4)),
        SourceLocation::new(2, 1)
    );
    assert_eq!(TokenKind::Spread.as_str(), "'...'");

    let int_val = parse_value("42").unwrap();
    assert_eq!(int_val.to_i32(), Some(42));
    assert_eq!(int_val.to_i64(), Some(42));
    assert_eq!(int_val.to_f64(), Some(42.0));
}
