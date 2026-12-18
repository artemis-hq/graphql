//! Regression tests for the implicit state machines found by the TLA+ models in
//! `spec/` (see `spec/README.md`). Each test failed before its fix.

use artemis_parser::{
    ParseErrorKind, ParseOptions, parse_value_with_options, parse_with_options, print_value,
};

fn no_room(options: ParseOptions) -> ParseOptions {
    ParseOptions {
        max_errors: 0,
        ..options
    }
}

/// D-1 (`spec/Diagnostics.tla`, `FailureIsVisible`): with `max_errors: 0` the
/// error list could never leave the Clean phase, so invalid input came back as
/// a successful parse.
#[test]
fn a_failed_parse_is_never_reported_as_success() {
    for src in ["", "{", "query {", "{ a(x: ) }", "'"] {
        let out = parse_with_options(src, no_room(ParseOptions::default()));
        assert!(!out.is_ok(), "{src:?} parsed as ok");
        assert_eq!(out.errors.len(), 1, "{src:?}: {:?}", out.errors);
    }
    let err = parse_value_with_options("[1", no_room(ParseOptions::default()))
        .expect_err("an unterminated list is not a value");
    assert_eq!(err.len(), 1);
    assert_eq!(err[0].kind, ParseErrorKind::UnexpectedEof);
}

/// D-2 (`spec/Diagnostics.tla`, `AbortIsVisible`): a token- or comment-limit
/// abort returns a truncated document. With no room for the limit error it was
/// reported as a success, so a caller could execute `{ a }` for `{ a b c d }`.
#[test]
fn a_limit_abort_is_never_reported_as_success() {
    let tokens = no_room(ParseOptions {
        max_tokens: Some(2),
        ..ParseOptions::default()
    });
    let out = parse_with_options("{ a b c d }", tokens);
    assert!(!out.is_ok());
    assert_eq!(out.errors[0].kind, ParseErrorKind::TokenLimitExceeded);

    let comments = no_room(ParseOptions {
        max_comments: Some(1),
        ..ParseOptions::default()
    });
    let out = parse_with_options("# one\n# two\n{ a }", comments);
    assert!(!out.is_ok());
    assert_eq!(out.errors[0].kind, ParseErrorKind::CommentLimitExceeded);

    let value = no_room(ParseOptions {
        max_tokens: Some(3),
        ..ParseOptions::default()
    });
    let result = parse_value_with_options("[1, 2, 3]", value);
    assert!(
        result.is_err(),
        "truncated value accepted: {:?}",
        result.map(|v| print_value(&v))
    );
}

/// The first error is always kept, and the cap still holds above it.
#[test]
fn the_error_cap_still_bounds_the_list() {
    let src = "'".repeat(50);
    for max_errors in [1, 2, 7] {
        let out = parse_with_options(
            &src,
            ParseOptions {
                max_errors,
                ..ParseOptions::default()
            },
        );
        assert_eq!(out.errors.len(), max_errors);
        assert!(
            out.errors
                .iter()
                .all(|e| e.kind == ParseErrorKind::UnexpectedCharacter)
        );
        let starts: Vec<u32> = out.errors.iter().map(|e| e.span.start).collect();
        assert_eq!(starts, (0..).take(max_errors).collect::<Vec<u32>>());
    }
}
