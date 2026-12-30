//! GraphQL specification conformance, span/location, and error-recovery tests
//! for `artemis-parser`.

use artemis_parser::{
    Definition, DirectiveLocationKind, Lexer, OperationType, ParseErrorKind, ParseOptions,
    Selection, SourceLocation, Span, TokenKind, ValueKind, parse, parse_const_value,
    parse_executable, parse_type, parse_type_system, parse_value, parse_with_options,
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

fn parse_string_const(src: &str) -> artemis_parser::StringValue {
    let val = parse_const_value(src).unwrap_or_else(|e| panic!("failed on {src:?}: {e:?}"));
    match val.kind {
        ValueKind::String(sv) => sv,
        other => panic!("expected String for {src:?}, got {other:?}"),
    }
}

// =============================================================================
// September 2025 SourceCharacter Conformance
// =============================================================================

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

// =============================================================================
// Document Modes & Standalone Helpers
// =============================================================================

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
