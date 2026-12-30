//! Conformance tests ported from `graphql/graphql-js`:
//! - `src/language/__tests__/lexer-test.ts`
//! - `src/language/__tests__/location-test.ts`
//! - `src/language/__tests__/blockString-test.ts`
//! - `src/language/__tests__/printString-test.ts`

use artemis_parser::{
    Lexer, ParseError, ParseErrorKind, SourceLocation, Token, TokenKind, dedent_block_string_lines,
    is_printable_as_block_string, print_string,
};

fn lex_one(src: &str) -> Token<'_> {
    let mut lexer = Lexer::new(src);
    lexer
        .next_token()
        .unwrap_or_else(|e| panic!("unexpected lex error for {src:?}: {e}"))
}

fn lex_second(src: &str) -> Token<'_> {
    let mut lexer = Lexer::new(src);
    let _ = lexer
        .next_token()
        .unwrap_or_else(|e| panic!("unexpected first lex error for {src:?}: {e}"));
    lexer
        .next_token()
        .unwrap_or_else(|e| panic!("unexpected second lex error for {src:?}: {e}"))
}

fn lex_err(src: &str) -> ParseError {
    let mut lexer = Lexer::new(src);
    loop {
        match lexer.next_token() {
            Ok(tok) if tok.kind == TokenKind::Eof => {
                panic!("expected lex error for {src:?}, but reached EOF cleanly");
            }
            Ok(_) => {}
            Err(err) => return err,
        }
    }
}

fn tok_loc(src: &str, tok: Token<'_>) -> SourceLocation {
    SourceLocation::from_offset(src, tok.span.start_usize())
}

// =============================================================================
// lexer-test.ts
// =============================================================================

#[test]
fn lexer_ignores_bom_header() {
    let src = "\u{FEFF} foo";
    let tok = lex_one(src);
    assert_eq!(tok.kind, TokenKind::Name);
    assert_eq!(tok.text, "foo");
    // UTF-8 BOM is 3 bytes + 1 space = byte offset 4; column 3 in scalar values.
    assert_eq!(tok.span.slice(src), Some("foo"));
}

#[test]
fn lexer_tracks_line_breaks() {
    let cases = [
        ("foo", SourceLocation::new(1, 1)),
        ("\nfoo", SourceLocation::new(2, 1)),
        ("\rfoo", SourceLocation::new(2, 1)),
        ("\r\nfoo", SourceLocation::new(2, 1)),
        ("\n\rfoo", SourceLocation::new(3, 1)),
        ("\r\r\n\nfoo", SourceLocation::new(4, 1)),
        ("\n\n\r\rfoo", SourceLocation::new(5, 1)),
    ];
    for (src, expected_loc) in cases {
        let tok = lex_one(src);
        assert_eq!(tok.kind, TokenKind::Name);
        assert_eq!(tok.text, "foo");
        assert_eq!(tok_loc(src, tok), expected_loc, "failed for {src:?}");
    }
}

#[test]
fn lexer_records_line_and_column() {
    let src = "\n \r\n \r  foo\n";
    let tok = lex_one(src);
    assert_eq!(tok.kind, TokenKind::Name);
    assert_eq!(tok.span.start, 8);
    assert_eq!(tok.span.end, 11);
    assert_eq!(tok_loc(src, tok), SourceLocation::new(4, 3));
    assert_eq!(tok.text, "foo");
}

#[test]
fn lexer_skips_whitespace_and_comments() {
    let s1 = "\n\n    foo\n\n\n";
    let t1 = lex_one(s1);
    assert_eq!(
        (t1.kind, t1.span.start, t1.span.end, t1.text),
        (TokenKind::Name, 6, 9, "foo")
    );

    let s2 = "\t\tfoo\t\t";
    let t2 = lex_one(s2);
    assert_eq!(
        (t2.kind, t2.span.start, t2.span.end, t2.text),
        (TokenKind::Name, 2, 5, "foo")
    );

    let s3 = "\n    #comment\n    foo#comment\n";
    let t3 = lex_one(s3);
    assert_eq!(
        (t3.kind, t3.span.start, t3.span.end, t3.text),
        (TokenKind::Name, 18, 21, "foo")
    );

    let s4 = ",,,foo,,,";
    let t4 = lex_one(s4);
    assert_eq!(
        (t4.kind, t4.span.start, t4.span.end, t4.text),
        (TokenKind::Name, 3, 6, "foo")
    );

    // Every ignored token kind at once: BOM, spaces, tabs, commas, CRLF, and
    // comments ended by a lone CR, by LF, and by the end of input.
    let mixed = "\u{FEFF}  \t , , \r\n # comment 1\r# comment 2\n foo , bar # trailing";
    let mut lexer = Lexer::new(mixed);
    let texts: Vec<_> = std::iter::from_fn(|| {
        let tok = lexer.next_token().expect("valid ignored tokens");
        (tok.kind != TokenKind::Eof).then_some((tok.kind, tok.text))
    })
    .collect();
    assert_eq!(texts, [(TokenKind::Name, "foo"), (TokenKind::Name, "bar")]);
}

#[test]
fn lexer_errors_respect_whitespace() {
    let err = lex_err(".");
    assert_eq!(err.kind, ParseErrorKind::UnexpectedCharacter);
    assert_eq!(err.location, SourceLocation::new(1, 1));

    let err = lex_err("\n\n ~\n");
    assert_eq!(err.kind, ParseErrorKind::UnexpectedCharacter);
    assert_eq!(err.location, SourceLocation::new(3, 2));
}

#[test]
fn lexer_strings() {
    let cases = [
        ("\"\"", ""),
        ("\"simple\"", "simple"),
        ("\" white space \"", " white space "),
        ("\"quote \\\"\"", "quote \""),
        (
            "\"escaped \\n\\r\\b\\t\\f\"",
            "escaped \n\r\u{0008}\t\u{000C}",
        ),
        ("\"slashes \\\\ \\/\"", "slashes \\ /"),
        (
            "\"unescaped unicode outside BMP \u{1F600}\"",
            "unescaped unicode outside BMP \u{1F600}",
        ),
        (
            "\"unescaped maximal unicode outside BMP \u{10FFFF}\"",
            "unescaped maximal unicode outside BMP \u{10FFFF}",
        ),
        (
            "\"unicode \\u1234\\u5678\\u90AB\\uCDEF\"",
            "unicode \u{1234}\u{5678}\u{90AB}\u{CDEF}",
        ),
        (
            "\"unicode \\u{1234}\\u{5678}\\u{90AB}\\u{CDEF}\"",
            "unicode \u{1234}\u{5678}\u{90AB}\u{CDEF}",
        ),
        (
            "\"string with unicode escape outside BMP \\u{1F600}\"",
            "string with unicode escape outside BMP \u{1F600}",
        ),
        (
            "\"string with minimal unicode escape \\u{0}\"",
            "string with minimal unicode escape \0",
        ),
        (
            "\"string with maximal unicode escape \\u{10FFFF}\"",
            "string with maximal unicode escape \u{10FFFF}",
        ),
        ("\"\\u{000000000}\"", "\0"),
        ("\"\\u{000000041}!\"", "A!"),
        ("\"\\u{0000010FFFF}\"", "\u{10FFFF}"),
        // Adjacent escapes of different widths.
        (
            "\"var \\u{41}\\u{1F600}\\u{000001F680}\"",
            "var A\u{1F600}\u{1F680}",
        ),
        (
            "\"string with unicode surrogate pair escape \\uD83D\\uDE00\"",
            "string with unicode surrogate pair escape \u{1F600}",
        ),
        (
            "\"string with minimal surrogate pair escape \\uD800\\uDC00\"",
            "string with minimal surrogate pair escape \u{10000}",
        ),
        (
            "\"string with maximal surrogate pair escape \\uDBFF\\uDFFF\"",
            "string with maximal surrogate pair escape \u{10FFFF}",
        ),
    ];

    for (src, expected) in cases {
        let tok = lex_one(src);
        assert_eq!(tok.kind, TokenKind::String, "wrong token kind for {src}");
        assert_eq!(tok.span.start, 0);
        assert_eq!(tok.span.end_usize(), src.len());
        let decoded = tok.decode_string(src).expect("valid string decode");
        assert_eq!(decoded, expected, "mismatch for {src}");
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn lexer_string_errors_and_locations() {
    let cases = [
        (
            "\"",
            ParseErrorKind::UnterminatedString,
            SourceLocation::new(1, 2),
        ),
        (
            "\"\"\"",
            ParseErrorKind::UnterminatedString,
            SourceLocation::new(1, 4),
        ),
        (
            "\"\"\"\"",
            ParseErrorKind::UnterminatedString,
            SourceLocation::new(1, 5),
        ),
        (
            "\"no end quote",
            ParseErrorKind::UnterminatedString,
            SourceLocation::new(1, 14),
        ),
        (
            "'single quotes'",
            ParseErrorKind::UnexpectedCharacter,
            SourceLocation::new(1, 1),
        ),
        (
            "\"multi\nline\"",
            ParseErrorKind::UnterminatedString,
            SourceLocation::new(1, 7),
        ),
        (
            "\"multi\rline\"",
            ParseErrorKind::UnterminatedString,
            SourceLocation::new(1, 7),
        ),
        (
            "\"bad \\z esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\x esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\u1 esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\u0XX1 esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\uXXXX esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\uFXXX esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\uXXXF esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\u{} esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\u{FXXX} esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\u{FFFF esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\u{FFFF\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"too high \\u{110000} esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 11),
        ),
        (
            "\"way too high \\u{12345678} esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 15),
        ),
        (
            "\"bad \\u{100000041}\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\u{00000D800}\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad \\u{0000",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"bad surrogate \\uDEAD esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 16),
        ),
        (
            "\"bad surrogate \\u{DEAD} esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 16),
        ),
        (
            "\"cannot use braces for surrogate pair \\u{D83D}\\u{DE00} esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 39),
        ),
        (
            "\"bad high surrogate pair \\uDEAD\\uDEAD esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 26),
        ),
        (
            "\"bad low surrogate pair \\uD800\\uD800 esc\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 25),
        ),
        (
            "\"bad \\uD83D\\not an escape\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 6),
        ),
        (
            "\"unpaired high \\uD83D\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 16),
        ),
        (
            "\"high + non-low \\uD83D\\u0041\"",
            ParseErrorKind::InvalidEscape,
            SourceLocation::new(1, 17),
        ),
    ];

    for (src, expected_kind, expected_loc) in cases {
        let err = lex_err(src);
        assert_eq!(err.kind, expected_kind, "wrong kind for {src:?}: {err}");
        assert_eq!(
            err.location, expected_loc,
            "wrong location for {src:?}: {err}"
        );
    }
}

#[test]
fn lexer_block_strings_and_line_advancement() {
    let cases = [
        ("\"\"\"\"\"\"", ""),
        ("\"\"\"simple\"\"\"", "simple"),
        ("\"\"\" white space \"\"\"", " white space "),
        ("\"\"\"contains \" quote\"\"\"", "contains \" quote"),
        (
            "\"\"\"contains \\\"\"\" triple quote\"\"\"",
            "contains \"\"\" triple quote",
        ),
        ("\"\"\"multi\nline\"\"\"", "multi\nline"),
        (
            "\"\"\"multi\rline\r\nnormalized\"\"\"",
            "multi\nline\nnormalized",
        ),
        (
            "\"\"\"unescaped \\n\\r\\b\\t\\f\\u1234\"\"\"",
            "unescaped \\n\\r\\b\\t\\f\\u1234",
        ),
        (
            "\"\"\"unescaped unicode outside BMP \u{1F600}\"\"\"",
            "unescaped unicode outside BMP \u{1F600}",
        ),
        ("\"\"\"slashes \\\\ \\/\"\"\"", "slashes \\\\ \\/"),
        (
            "\"\"\"\n\n        spans\n          multiple\n            lines\n\n        \"\"\"",
            "spans\n  multiple\n    lines",
        ),
        // Spec example: the common indent goes, relative indent and interior
        // blank lines stay.
        (
            "\"\"\"\n    Hello,\n      World!\n\n    Yours,\n      GraphQL.\n  \"\"\"",
            "Hello,\n  World!\n\nYours,\n  GraphQL.",
        ),
        // The first line's indent is kept and is not part of the common indent.
        (
            "\"\"\"  first\n    second\n      third\n\"\"\"",
            "  first\nsecond\n  third",
        ),
        // Only whitespace-only lines.
        ("\"\"\"   \n\t\n  \"\"\"", ""),
    ];

    for (src, expected) in cases {
        let tok = lex_one(src);
        assert_eq!(tok.kind, TokenKind::BlockString);
        assert_eq!(tok.decode_string(src).unwrap(), expected);
    }

    // Advance line after lexing multiline block string.
    let s1 = "\"\"\"\n\n        spans\n          multiple\n            lines\n\n        \n \"\"\" second_token";
    let t1 = lex_second(s1);
    assert_eq!(t1.kind, TokenKind::Name);
    assert_eq!(t1.text, "second_token");
    assert_eq!(tok_loc(s1, t1), SourceLocation::new(8, 6));

    let s2 = "\"\"\" \nspans \r\nmultiple \n\rlines \n\n\"\"\"\n second_token";
    let t2 = lex_second(s2);
    assert_eq!(t2.kind, TokenKind::Name);
    assert_eq!(t2.text, "second_token");
    assert_eq!(tok_loc(s2, t2), SourceLocation::new(8, 2));

    let err = lex_err("\"\"\"no end quote");
    assert_eq!(err.kind, ParseErrorKind::UnterminatedString);
    assert_eq!(err.location, SourceLocation::new(1, 16));

    let err = lex_err("\"\"\"escaped end \\\"\"\"");
    assert_eq!(err.kind, ParseErrorKind::UnterminatedString);
}

#[test]
#[allow(clippy::too_many_lines)]
fn lexer_numbers_and_number_errors() {
    let valid = [
        ("4", TokenKind::Int),
        ("4.123", TokenKind::Float),
        ("-4", TokenKind::Int),
        ("9", TokenKind::Int),
        ("0", TokenKind::Int),
        ("-0", TokenKind::Int),
        ("0.0", TokenKind::Float),
        ("-0.0", TokenKind::Float),
        ("-4.123", TokenKind::Float),
        ("0.123", TokenKind::Float),
        ("123e4", TokenKind::Float),
        ("123E4", TokenKind::Float),
        ("123e-4", TokenKind::Float),
        ("123e+4", TokenKind::Float),
        ("-1.123e4", TokenKind::Float),
        ("-1.123E4", TokenKind::Float),
        ("-1.123e-4", TokenKind::Float),
        ("-1.123e+4", TokenKind::Float),
        ("-1.123e4567", TokenKind::Float),
    ];
    for (src, expected_kind) in valid {
        let tok = lex_one(src);
        assert_eq!(tok.kind, expected_kind);
        assert_eq!(tok.text, src);
    }

    let errors = [
        (
            "00",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 2),
        ),
        (
            "01",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 2),
        ),
        (
            "01.23",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 2),
        ),
        (
            "+1",
            ParseErrorKind::UnexpectedCharacter,
            SourceLocation::new(1, 1),
        ),
        (
            "1.",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 3),
        ),
        (
            "1e",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 3),
        ),
        (
            "1E",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 3),
        ),
        (
            "1.e1",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 3),
        ),
        (
            ".123",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 1),
        ),
        (
            "1.A",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 3),
        ),
        (
            "-A",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 2),
        ),
        (
            "1.0e",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 5),
        ),
        (
            "1.0eA",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 5),
        ),
        (
            "1.0e\"",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 5),
        ),
        (
            "1.2e3e",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 6),
        ),
        (
            "1.2e3.4",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 6),
        ),
        (
            "1.23.4",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 5),
        ),
        (
            "0xF1",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 2),
        ),
        (
            "0b10",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 2),
        ),
        (
            "123abc",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 4),
        ),
        (
            "1_234",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 2),
        ),
        (
            "1\u{00DF}",
            ParseErrorKind::UnexpectedCharacter,
            SourceLocation::new(1, 2),
        ),
        (
            "1.23f",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 5),
        ),
        (
            "1.234_5",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 6),
        ),
        (
            "-",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 2),
        ),
        (
            "-01",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 3),
        ),
        (
            "1e+",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 4),
        ),
        (
            "1e-",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 4),
        ),
        (
            "1.2e+",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 6),
        ),
        (
            "1.2e3abc",
            ParseErrorKind::InvalidNumber,
            SourceLocation::new(1, 6),
        ),
    ];

    for (src, expected_kind, expected_loc) in errors {
        let err = lex_err(src);
        assert_eq!(err.kind, expected_kind, "wrong kind for {src:?}: {err}");
        assert_eq!(err.location, expected_loc, "wrong loc for {src:?}: {err}");
    }
}

#[test]
fn lexer_unknown_chars_dashes_comments_and_is_punctuator() {
    let unknown = [
        "..",
        "~",
        "\u{0000}",
        "\u{0008}",
        "\u{00AA}",
        "\u{0AAA}",
        "\u{203B}",
        "\u{1F600}",
        "\u{10000}",
        "\u{10FFFF}",
    ];
    for src in unknown {
        let err = lex_err(src);
        assert_eq!(err.kind, ParseErrorKind::UnexpectedCharacter, "for {src:?}");
        assert_eq!(err.location, SourceLocation::new(1, 1), "for {src:?}");
    }

    // Dashes in names: `a-b` lexes `a`, then fails at column 3 (`b`).
    let mut lexer = Lexer::new("a-b");
    let first = lexer.next_token().unwrap();
    assert_eq!(first.kind, TokenKind::Name);
    assert_eq!(first.text, "a");
    let err = lexer.next_token().unwrap_err();
    assert_eq!(err.kind, ParseErrorKind::InvalidNumber);
    assert_eq!(err.location, SourceLocation::new(1, 3));

    // Comments with UTF-8.
    assert_eq!(lex_one("# Comment").kind, TokenKind::Eof);
    assert_eq!(lex_one("# Comment\nAnother").text, "Another");
    assert_eq!(lex_one("# Comment\r\nAnother").text, "Another");
    assert_eq!(lex_one("# Comment \u{1F600}").kind, TokenKind::Eof);

    // All 14 punctuators map to their exact `TokenKind` and report `is_punctuator()`.
    for (p, expected_kind) in [
        ("!", TokenKind::Bang),
        ("$", TokenKind::Dollar),
        ("&", TokenKind::Amp),
        ("(", TokenKind::ParenL),
        (")", TokenKind::ParenR),
        ("...", TokenKind::Spread),
        (":", TokenKind::Colon),
        ("=", TokenKind::Equals),
        ("@", TokenKind::At),
        ("[", TokenKind::BracketL),
        ("]", TokenKind::BracketR),
        ("{", TokenKind::BraceL),
        ("|", TokenKind::Pipe),
        ("}", TokenKind::BraceR),
    ] {
        let tok = lex_one(p);
        assert_eq!(tok.kind, expected_kind, "wrong kind for punctuator: {p}");
        assert!(tok.kind.is_punctuator(), "expected punctuator: {p}");
    }
    for non_p in ["", "name", "1", "3.14", "\"str\"", "\"\"\"str\"\"\""] {
        assert!(
            !lex_one(non_p).kind.is_punctuator(),
            "expected non-punctuator: {non_p}"
        );
    }
}

// =============================================================================
// location-test.ts
// =============================================================================

#[test]
fn location_all_line_endings_and_unicode() {
    assert_eq!(
        SourceLocation::from_offset("", 0),
        SourceLocation::new(1, 1)
    );
    assert_eq!(
        SourceLocation::from_offset("abc", 0),
        SourceLocation::new(1, 1)
    );
    assert_eq!(
        SourceLocation::from_offset("abc", 2),
        SourceLocation::new(1, 3)
    );
    assert_eq!(
        SourceLocation::from_offset("abc", 3),
        SourceLocation::new(1, 4)
    );

    // 'a\nb\rc\r\nd'
    let src = "a\nb\rc\r\nd";
    let locs: Vec<_> = (0..=src.len())
        .map(|pos| SourceLocation::from_offset(src, pos))
        .collect();
    assert_eq!(
        locs,
        vec![
            SourceLocation::new(1, 1),
            SourceLocation::new(1, 2),
            SourceLocation::new(2, 1),
            SourceLocation::new(2, 2),
            SourceLocation::new(3, 1),
            SourceLocation::new(3, 2),
            SourceLocation::new(3, 3),
            SourceLocation::new(4, 1),
            SourceLocation::new(4, 2),
        ]
    );

    // '\n\r\r\n'
    let src2 = "\n\r\r\n";
    let locs2: Vec<_> = (0..=src2.len())
        .map(|pos| SourceLocation::from_offset(src2, pos))
        .collect();
    assert_eq!(
        locs2,
        vec![
            SourceLocation::new(1, 1),
            SourceLocation::new(2, 1),
            SourceLocation::new(3, 1),
            SourceLocation::new(3, 2),
            SourceLocation::new(4, 1),
        ]
    );

    // Unicode U+2028 / U+2029 are NOT GraphQL line terminators.
    let uni = "a\u{2028}b\u{2029}c";
    let b_offset = uni.find('b').unwrap();
    let c_offset = uni.find('c').unwrap();
    assert_eq!(
        SourceLocation::from_offset(uni, b_offset),
        SourceLocation::new(1, 3)
    );
    assert_eq!(
        SourceLocation::from_offset(uni, c_offset),
        SourceLocation::new(1, 5)
    );
}

// =============================================================================
// blockString-test.ts
// =============================================================================

#[test]
fn block_string_dedent_lines() {
    assert_eq!(dedent_block_string_lines(&[""]), Vec::<&str>::new());
    assert_eq!(dedent_block_string_lines(&["  a"]), vec!["  a"]);
    assert_eq!(dedent_block_string_lines(&[" a", "  b"]), vec![" a", "b"]);
    assert_eq!(
        dedent_block_string_lines(&["", " a", "  b"]),
        vec!["a", " b"]
    );
    assert_eq!(
        dedent_block_string_lines(&["", "  a", " b"]),
        vec![" a", "b"]
    );
    assert_eq!(
        dedent_block_string_lines(&["", "  a", " b", "c"]),
        vec!["  a", " b", "c"]
    );
    assert_eq!(
        dedent_block_string_lines(&["", "\ta", "          b"]),
        vec!["a", "         b"]
    );
    assert_eq!(
        dedent_block_string_lines(&["", "\t a", "          b"]),
        vec!["a", "        b"]
    );
    assert_eq!(
        dedent_block_string_lines(&["", " \t a", "          b"]),
        vec!["a", "       b"]
    );
    assert_eq!(
        dedent_block_string_lines(&["a", "", " b"]),
        vec!["a", "", "b"]
    );
    assert_eq!(
        dedent_block_string_lines(&["a", " ", "  b"]),
        vec!["a", "", "b"]
    );
    assert_eq!(
        dedent_block_string_lines(&[
            "  ",
            "        ",
            "    Hello,",
            "      World!",
            "",
            "    Yours,",
            "      GraphQL.",
            "        ",
            "  ",
        ]),
        vec!["Hello,", "  World!", "", "Yours,", "  GraphQL."]
    );
    assert_eq!(
        dedent_block_string_lines(&[
            "    Hello,",
            "      World!",
            "",
            "    Yours,",
            "      GraphQL.",
        ]),
        vec!["    Hello,", "  World!", "", "Yours,", "  GraphQL."]
    );
    assert_eq!(
        dedent_block_string_lines(&[
            "               ",
            "    Hello,     ",
            "      World!   ",
            "               ",
            "    Yours,     ",
            "      GraphQL. ",
            "               ",
        ]),
        vec![
            "Hello,     ",
            "  World!   ",
            "           ",
            "Yours,     ",
            "  GraphQL. ",
        ]
    );
}

#[test]
fn block_string_is_printable() {
    assert!(is_printable_as_block_string(""));
    assert!(is_printable_as_block_string(" a"));
    assert!(is_printable_as_block_string("\t\"\n\""));
    assert!(!is_printable_as_block_string("\t\"\n \n\t\""));

    for non_printable in [
        " ",
        "\t",
        "\t ",
        " \t",
        "\0",
        "a\0b",
        "\n",
        "\n\n",
        "\n\n\n",
        " \n  \n",
        "\t\n\t\t\n",
        "\r",
        "\n\r",
        "\r\n",
        "a\rb",
        "\na",
        " \na",
        "\t\na",
        "\n\na",
        "a\n",
        "a\n ",
        "a\n\t",
        "a\n\n",
    ] {
        assert!(
            !is_printable_as_block_string(non_printable),
            "expected non-printable: {non_printable:?}"
        );
    }
}

// =============================================================================
// printString-test.ts
// =============================================================================

#[test]
fn print_string_escaping() {
    assert_eq!(print_string("hello world"), "\"hello world\"");
    assert_eq!(print_string("\"hello world\""), "\"\\\"hello world\\\"\"");
    assert_eq!(print_string("who's test"), "\"who's test\"");
    assert_eq!(print_string("escape: \\"), "\"escape: \\\\\"");
    assert_eq!(
        print_string("\u{0008}\u{000C}\n\r\t"),
        "\"\\b\\f\\n\\r\\t\""
    );
    assert_eq!(print_string("\0"), "\"\\u0000\"");
    assert_eq!(print_string(" "), "\" \"");
    assert_eq!(print_string("\u{21BB}"), "\"\u{21BB}\"");
    assert_eq!(print_string("\u{1F600}"), "\"\u{1F600}\"");

    // Exhaustive U+0000..=U+009F table from printString-test.ts.
    let all_chars: String = (0u32..=0x9F).filter_map(char::from_u32).collect();
    let expected = concat!(
        "\"\\u0000\\u0001\\u0002\\u0003\\u0004\\u0005\\u0006\\u0007",
        "\\b\\t\\n\\u000B\\f\\r\\u000E\\u000F",
        "\\u0010\\u0011\\u0012\\u0013\\u0014\\u0015\\u0016\\u0017",
        "\\u0018\\u0019\\u001A\\u001B\\u001C\\u001D\\u001E\\u001F",
        " !\\\"#$%&'()*+,-./0123456789:;<=>?",
        "@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\\\]^_",
        "`abcdefghijklmnopqrstuvwxyz{|}~\\u007F",
        "\\u0080\\u0081\\u0082\\u0083\\u0084\\u0085\\u0086\\u0087",
        "\\u0088\\u0089\\u008A\\u008B\\u008C\\u008D\\u008E\\u008F",
        "\\u0090\\u0091\\u0092\\u0093\\u0094\\u0095\\u0096\\u0097",
        "\\u0098\\u0099\\u009A\\u009B\\u009C\\u009D\\u009E\\u009F\"",
    );
    assert_eq!(print_string(&all_chars), expected);
}
