//! Tests for `parse_field_set`, `parse_field_set_with_options`, and `ast::Directive` helpers.

use artemis_parser::{
    Definition, Name, ParseErrorKind, ParseOptions, Selection, Span, TypeDefinition,
    parse_field_set, parse_field_set_with_options, parse_type_system,
};

#[test]
fn parse_field_set_single_and_multiple_fields_with_spans() {
    let single = parse_field_set("id").expect("single field");
    assert_eq!(single.selections.len(), 1);
    assert_eq!(single.span, Span::new(0, 2));
    match &single.selections[0] {
        Selection::Field(f) => {
            assert_eq!(f.name.as_str(), "id");
            assert_eq!(f.name.span, Span::new(0, 2));
            assert_eq!(f.span, Span::new(0, 2));
            assert!(f.alias.is_none());
            assert!(f.selection_set.is_none());
        }
        other => panic!("expected field selection, got {other:?}"),
    }

    let source = "  id, sku  upc\nname, email  ";
    let multi = parse_field_set(source).expect("multiple fields");
    let names: Vec<_> = multi
        .selections
        .iter()
        .map(|s| match s {
            Selection::Field(f) => (
                f.name.as_str(),
                &source[f.span.start_usize()..f.span.end_usize()],
            ),
            other => panic!("expected field selection, got {other:?}"),
        })
        .collect();
    assert_eq!(
        names,
        vec![
            ("id", "id"),
            ("sku", "sku"),
            ("upc", "upc"),
            ("name", "name"),
            ("email", "email"),
        ]
    );
    assert_eq!(
        &source[multi.span.start_usize()..multi.span.end_usize()],
        "id, sku  upc\nname, email"
    );
}

#[test]
fn parse_field_set_nested_paths_fragments_aliases_and_directives() {
    let nested_src = "id profile { profileId address { city zip } }";
    let nested = parse_field_set(nested_src).expect("nested field set");
    assert_eq!(nested.selections.len(), 2);
    assert_eq!(nested.span, Span::from_usize(0, nested_src.len()));

    let Selection::Field(profile) = &nested.selections[1] else {
        panic!("expected profile field");
    };
    assert_eq!(profile.name.as_str(), "profile");
    assert_eq!(
        &nested_src[profile.span.start_usize()..profile.span.end_usize()],
        "profile { profileId address { city zip } }"
    );
    let profile_ss = profile
        .selection_set
        .as_ref()
        .expect("profile selection set");
    assert_eq!(profile_ss.selections.len(), 2);
    let Selection::Field(profile_id) = &profile_ss.selections[0] else {
        panic!("expected profileId field");
    };
    assert_eq!(profile_id.name.as_str(), "profileId");
    assert_eq!(
        &nested_src[profile_id.span.start_usize()..profile_id.span.end_usize()],
        "profileId"
    );
    let Selection::Field(address) = &profile_ss.selections[1] else {
        panic!("expected address field");
    };
    let address_ss = address
        .selection_set
        .as_ref()
        .expect("address selection set");
    assert_eq!(address_ss.selections.len(), 2);

    let frag_src = "id ... on User { name } ... { __typename } ...ExtraFields a: b @flag";
    let frag = parse_field_set(frag_src).expect("fragments and directives");
    assert_eq!(frag.selections.len(), 5);
    assert!(matches!(
        &frag.selections[1],
        Selection::InlineFragment(f)
            if f.type_condition.as_ref().map(Name::as_str) == Some("User")
                && &frag_src[f.span.start_usize()..f.span.end_usize()] == "... on User { name }"
    ));
    assert!(matches!(
        &frag.selections[2],
        Selection::InlineFragment(f) if f.type_condition.is_none()
    ));
    assert!(matches!(
        &frag.selections[3],
        Selection::FragmentSpread(s) if s.name.as_str() == "ExtraFields"
    ));
    assert!(matches!(
        &frag.selections[4],
        Selection::Field(f)
            if f.alias.as_ref().map(Name::as_str) == Some("a")
                && f.name.as_str() == "b"
                && f.directives.len() == 1
                && f.directives[0].name.as_str() == "flag"
    ));
}

#[test]
fn parse_field_set_rejects_empty_braces_stray_close_and_invalid_syntax() {
    for empty in ["", "   \n\t ", "# just a comment\n", ", ,"] {
        let errs = parse_field_set(empty).expect_err("empty field set must fail");
        assert!(!errs.is_empty(), "expected error for {empty:?}");
        assert_eq!(errs[0].kind, ParseErrorKind::UnexpectedEof);
    }

    for bad in [
        "{ id }",
        "id }",
        "}",
        "id } name",
        "id { name",
        "123",
        "@foo",
    ] {
        let errs = parse_field_set(bad).expect_err("invalid field set must fail");
        assert!(!errs.is_empty(), "expected error for {bad:?}");
    }

    let outer = parse_field_set("{ id }").expect_err("outer braces must fail");
    assert!(
        outer
            .iter()
            .any(|e| e.kind == ParseErrorKind::UnexpectedToken)
    );

    // A lexical error that leaves no tokens is reported alone, without a
    // second "found <EOF>" error.
    let lexical = parse_field_set("?").expect_err("lexical error must fail");
    assert_eq!(lexical.len(), 1);
    assert_eq!(lexical[0].kind, ParseErrorKind::UnexpectedCharacter);

    let stray = parse_field_set("id }").expect_err("stray closing brace must fail");
    assert_eq!(stray.len(), 1);
    assert_eq!(stray[0].kind, ParseErrorKind::UnexpectedToken);
    assert!(
        stray[0].message.contains("end of input"),
        "unexpected error message: {}",
        stray[0].message
    );
}

#[test]
fn parse_field_set_with_options_enforces_limits() {
    let nested = "a { b { c } }";
    let ok = parse_field_set_with_options(
        nested,
        ParseOptions {
            max_nesting_depth: 2,
            ..ParseOptions::default()
        },
    );
    assert!(ok.is_ok());

    let too_deep = parse_field_set_with_options(
        nested,
        ParseOptions {
            max_nesting_depth: 1,
            ..ParseOptions::default()
        },
    )
    .expect_err("depth 2 exceeds max_nesting_depth 1");
    assert!(
        too_deep
            .iter()
            .any(|e| e.kind == ParseErrorKind::NestingLimitExceeded)
    );

    let zero_tokens = parse_field_set_with_options(
        "id",
        ParseOptions {
            max_tokens: Some(0),
            ..ParseOptions::default()
        },
    )
    .expect_err("max_tokens 0 must fail");
    assert_eq!(zero_tokens.len(), 1);
    assert_eq!(zero_tokens[0].kind, ParseErrorKind::TokenLimitExceeded);

    let two_tokens_err = parse_field_set_with_options(
        "id name email",
        ParseOptions {
            max_tokens: Some(2),
            ..ParseOptions::default()
        },
    )
    .expect_err("3 tokens exceed max_tokens 2");
    assert!(
        two_tokens_err
            .iter()
            .any(|e| e.kind == ParseErrorKind::TokenLimitExceeded)
    );

    let zero_comments = parse_field_set_with_options(
        "# note\nid",
        ParseOptions {
            max_comments: Some(0),
            ..ParseOptions::default()
        },
    )
    .expect_err("max_comments 0 must fail");
    assert_eq!(zero_comments.len(), 1);
    assert_eq!(zero_comments[0].kind, ParseErrorKind::CommentLimitExceeded);

    let source_too_big = parse_field_set_with_options(
        "id name",
        ParseOptions {
            max_source_bytes: Some(4),
            ..ParseOptions::default()
        },
    )
    .expect_err("max_source_bytes 4 must fail");
    assert_eq!(source_too_big[0].kind, ParseErrorKind::SourceLimitExceeded);

    let empty_inner_allowed = parse_field_set_with_options(
        "a { }",
        ParseOptions {
            allow_empty_selection_sets: true,
            ..ParseOptions::default()
        },
    );
    assert!(empty_inner_allowed.is_ok());

    let empty_inner_denied = parse_field_set_with_options(
        "a { }",
        ParseOptions {
            allow_empty_selection_sets: false,
            ..ParseOptions::default()
        },
    )
    .expect_err("empty inner selection set disallowed");
    assert!(
        empty_inner_denied
            .iter()
            .any(|e| e.kind == ParseErrorKind::InvalidSyntax)
    );
}

#[test]
fn ast_directive_argument_helpers() {
    let doc = parse_type_system(
        r#"
        type Widget @meta(
            s: "hello"
            block: """world"""
            bTrue: true
            bFalse: false
            pos: 42
            neg: -7
            huge: 999999999999999999999999999
            f: 2.5
            inf: 1e500
            e: ACTIVE
            n: null
        ) {
            id: ID!
        }
        "#,
    )
    .into_result()
    .expect("valid SDL");

    let Definition::Type(TypeDefinition::Object(obj)) = &doc.definitions[0] else {
        panic!("expected object type definition");
    };
    let dir = &obj.directives[0];

    assert!(dir.arg("s").is_some());
    assert!(dir.arg("missing").is_none());

    assert_eq!(dir.arg_str("s"), Some("hello"));
    assert_eq!(dir.arg_str("block"), Some("world"));
    assert_eq!(dir.arg_str("e"), None);
    assert_eq!(dir.arg_str("pos"), None);
    assert_eq!(dir.arg_str("n"), None);
    assert_eq!(dir.arg_str("missing"), None);

    assert_eq!(dir.arg_bool("bTrue"), Some(true));
    assert_eq!(dir.arg_bool("bFalse"), Some(false));
    assert_eq!(dir.arg_bool("s"), None);
    assert_eq!(dir.arg_bool("pos"), None);
    assert_eq!(dir.arg_bool("missing"), None);

    assert_eq!(dir.arg_int("pos"), Some(42));
    assert_eq!(dir.arg_int("neg"), Some(-7));
    assert_eq!(dir.arg_int("huge"), None);
    assert_eq!(dir.arg_int("f"), None);
    assert_eq!(dir.arg_int("s"), None);
    assert_eq!(dir.arg_int("missing"), None);

    assert_eq!(
        dir.arg_float("f").map(f64::to_bits),
        Some(2.5_f64.to_bits())
    );
    assert_eq!(
        dir.arg_float("pos").map(f64::to_bits),
        Some(42.0_f64.to_bits())
    );
    assert_eq!(
        dir.arg_float("neg").map(f64::to_bits),
        Some((-7.0_f64).to_bits())
    );
    assert_eq!(dir.arg_float("inf"), None);
    assert_eq!(dir.arg_float("s"), None);
    assert_eq!(dir.arg_float("bTrue"), None);
    assert_eq!(dir.arg_float("missing"), None);

    assert_eq!(dir.arg_enum("e"), Some("ACTIVE"));
    assert_eq!(dir.arg_enum("s"), None);
    assert_eq!(dir.arg_enum("bTrue"), None);
    assert_eq!(dir.arg_enum("n"), None);
    assert_eq!(dir.arg_enum("missing"), None);
}
