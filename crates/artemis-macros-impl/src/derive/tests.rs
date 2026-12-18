use proc_macro2::{Span, TokenStream, TokenTree};
use quote::quote;

use super::{input_object, interface, scalar, simple_object, union};

/// Extract all `compile_error! { "..." }` messages (and their macro-bang spans)
/// emitted in an expanded token stream.
fn collect_compile_errors(ts: TokenStream) -> Vec<(String, Span)> {
    let tokens: Vec<TokenTree> = ts.into_iter().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        if let TokenTree::Ident(id) = &tokens[i]
            && id == "compile_error"
            && matches!(tokens.get(i + 1), Some(TokenTree::Punct(p)) if p.as_char() == '!')
            && let Some(TokenTree::Group(g)) = tokens.get(i + 2)
        {
            let msg = g
                .stream()
                .into_iter()
                .find_map(|tt| match tt {
                    TokenTree::Literal(lit) => syn::parse_str::<syn::LitStr>(&lit.to_string())
                        .ok()
                        .map(|s| s.value()),
                    _ => None,
                })
                .unwrap_or_default();
            out.push((msg, id.span()));
            i += 3;
            continue;
        }
        if let TokenTree::Group(g) = &tokens[i] {
            out.extend(collect_compile_errors(g.stream()));
        }
        i += 1;
    }
    out
}

fn find_ident_span(ts: TokenStream, target: &str) -> Option<Span> {
    for tt in ts {
        match tt {
            TokenTree::Ident(id) if id == target => return Some(id.span()),
            TokenTree::Group(g) => {
                if let Some(s) = find_ident_span(g.stream(), target) {
                    return Some(s);
                }
            }
            _ => {}
        }
    }
    None
}

// ---------------------------------------------------------------------------
// Machine 1: `InputObject` field defaults & `skip` span
// ---------------------------------------------------------------------------

#[test]
fn input_object_rejects_default_expr_with_default_sdl() {
    for input in [
        quote! {
            struct Filter {
                #[graphql(default = 1, default_sdl = "2")]
                limit: i64,
            }
        },
        quote! {
            struct Filter {
                #[graphql(default_sdl = "2", default = 1)]
                limit: i64,
            }
        },
    ] {
        let errs = collect_compile_errors(input_object(input));
        assert!(
            errs.iter().any(|(m, _)| m.contains("cannot be combined")),
            "expected mutual-exclusion error for default = <expr> + default_sdl, got: {errs:?}"
        );
    }
}

#[test]
fn input_object_rejects_default_trait_with_default_sdl() {
    for input in [
        quote! {
            struct Filter {
                #[graphql(default, default_sdl = "0")]
                limit: i64,
            }
        },
        quote! {
            struct Filter {
                #[graphql(default_sdl = "0", default)]
                limit: i64,
            }
        },
    ] {
        let errs = collect_compile_errors(input_object(input));
        assert!(
            errs.iter().any(|(m, _)| m.contains("cannot be combined")),
            "expected mutual-exclusion error for default + default_sdl, got: {errs:?}"
        );
    }
}

#[test]
fn input_object_skip_default_error_spans_on_default_key() {
    let src = r#"
        struct Filter {
            #[graphql(skip, name = "foo", default = 1)]
            limit: i64,
        }
    "#;
    let ts: TokenStream = src.parse().expect("valid tokens");
    let default_span = find_ident_span(ts.clone(), "default").expect("default ident");
    let errs = collect_compile_errors(input_object(ts));
    let (_, err_span) = errs
        .iter()
        .find(|(m, _)| m.contains("remove `default`"))
        .expect("expected skip+default error");
    assert_eq!(
        format!("{err_span:?}"),
        format!("{default_span:?}"),
        "skip+default error must be spanned on `default`, not on field ident or `name`"
    );
}

// ---------------------------------------------------------------------------
// Machine 2: Unified derive error-recovery, `Scalar`, `Interface`, `fallback`,
// and `unchecked`
// ---------------------------------------------------------------------------

#[test]
fn scalar_rejects_builtin_names_without_coercer_or_schema() {
    for builtin in ["Int", "Float", "String", "Boolean", "ID"] {
        // Without schema and without serialize/parse:
        let out = scalar(quote! {
            #[graphql(name = #builtin)]
            struct Custom(i32);
        });
        let errs = collect_compile_errors(out);
        assert!(
            errs.iter().any(|(m, _)| m.contains("built-in scalar")),
            "expected built-in scalar rejection for `{builtin}` without coercer/schema, got: {errs:?}"
        );

        // With schema and without serialize/parse:
        let out_with_schema = scalar(quote! {
            #[graphql(name = #builtin, schema = "../artemis-schema-first/tests/fixtures/library.graphql")]
            struct Custom(i32);
        });
        let errs_with_schema = collect_compile_errors(out_with_schema);
        assert!(
            errs_with_schema
                .iter()
                .any(|(m, _)| m.contains("built-in scalar")),
            "expected built-in scalar rejection for `{builtin}` with schema and no coercer, got: {errs_with_schema:?}"
        );
    }
}

#[test]
fn scalar_bad_shape_still_reports_coercer_builtin_and_schema_errors() {
    let out = scalar(quote! {
        #[graphql(name = "Int", serialize = ser, schema = "does/not/exist.graphql")]
        struct BadScalar;
    });
    let errs = collect_compile_errors(out);
    assert!(
        errs.iter().any(|(m, _)| m.contains("wraps exactly one")),
        "expected field-count error, got: {errs:?}"
    );
    assert!(
        errs.iter().any(|(m, _)| m.contains("needs `parse` too")),
        "expected serialize/parse pairing error alongside bad shape, got: {errs:?}"
    );
    assert!(
        errs.iter().any(|(m, _)| m.contains("built-in scalar")),
        "expected built-in scalar error alongside bad shape, got: {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|(m, _)| m.contains("does/not/exist.graphql") || m.contains("cannot read")),
        "expected schema load error alongside bad shape, got: {errs:?}"
    );
}

#[test]
fn simple_object_non_named_fields_still_reports_schema_and_container_sdl_errors() {
    let out_missing_schema = simple_object(quote! {
        #[graphql(schema = "does/not/exist.graphql")]
        struct TupleObj(i32);
    });
    let errs = collect_compile_errors(out_missing_schema);
    assert!(
        errs.iter().any(|(m, _)| m.contains("needs named fields")),
        "expected named-fields error, got: {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|(m, _)| m.contains("does/not/exist.graphql") || m.contains("cannot read")),
        "expected schema error alongside non-named fields, got: {errs:?}"
    );

    let out_bad_type = simple_object(quote! {
        #[graphql(name = "NoSuchType", schema = "../artemis-schema-first/tests/fixtures/library.graphql")]
        struct TupleObj(i32);
    });
    let errs_sdl = collect_compile_errors(out_bad_type);
    assert!(
        errs_sdl
            .iter()
            .any(|(m, _)| m.contains("needs named fields")),
        "expected named-fields error, got: {errs_sdl:?}"
    );
    assert!(
        errs_sdl
            .iter()
            .any(|(m, _)| m.contains("has no type `NoSuchType`")),
        "expected container SDL error alongside non-named fields, got: {errs_sdl:?}"
    );
}

#[test]
fn input_object_non_named_fields_still_reports_schema_and_container_sdl_errors() {
    let out_missing_schema = input_object(quote! {
        #[graphql(schema = "does/not/exist.graphql")]
        struct TupleInput(i32);
    });
    let errs = collect_compile_errors(out_missing_schema);
    assert!(
        errs.iter().any(|(m, _)| m.contains("needs named fields")),
        "expected named-fields error, got: {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|(m, _)| m.contains("does/not/exist.graphql") || m.contains("cannot read")),
        "expected schema error alongside non-named fields, got: {errs:?}"
    );

    let out_bad_type = input_object(quote! {
        #[graphql(name = "NoSuchInput", schema = "../artemis-schema-first/tests/fixtures/library.graphql")]
        struct TupleInput(i32);
    });
    let errs_sdl = collect_compile_errors(out_bad_type);
    assert!(
        errs_sdl
            .iter()
            .any(|(m, _)| m.contains("needs named fields")),
        "expected named-fields error, got: {errs_sdl:?}"
    );
    assert!(
        errs_sdl
            .iter()
            .any(|(m, _)| m.contains("has no type `NoSuchInput`")),
        "expected container SDL error alongside non-named fields, got: {errs_sdl:?}"
    );
}

#[test]
fn interface_rejects_duplicate_field_and_arg_names() {
    let out = interface(quote! {
        #[graphql(
            field(
                name = "label",
                ty = "String",
                arg(name = "upper", ty = "bool"),
                arg(name = "upper", ty = "i32")
            ),
            field(name = "label", ty = "i64")
        )]
        enum Node {
            Book(Book),
        }
    });
    let errs = collect_compile_errors(out);
    assert!(
        errs.iter()
            .any(|(m, _)| m.contains("duplicate") && m.contains("upper")),
        "expected duplicate arg error, got: {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|(m, _)| m.contains("duplicate") && m.contains("label")),
        "expected duplicate field error, got: {errs:?}"
    );
}

#[test]
fn interface_nested_errors_do_not_drop_later_attrs_in_same_graphql_attr() {
    let out = interface(quote! {
        #[graphql(
            field(
                name = "f",
                ty = "i64",
                arg(name = "x", ty = "i64", default = 1, default_sdl = "2")
            ),
            schema = "does/not/exist.graphql",
            one_of
        )]
        enum BadInterface {
            Book(Book),
        }
    });
    let errs = collect_compile_errors(out);
    assert!(
        errs.iter().any(|(m, _)| m.contains("cannot be combined")),
        "expected nested arg error, got: {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|(m, _)| m.contains("does/not/exist.graphql") || m.contains("cannot read")),
        "expected later `schema` error in same #[graphql(...)], got: {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|(m, _)| m.contains("unknown attribute on `Interface`")),
        "expected later `one_of` error in same #[graphql(...)], got: {errs:?}"
    );
}

#[test]
fn fallback_emits_box_impls_matching_success_impls() {
    let in_code = input_object(quote! {
        struct BadInput {
            #[graphql(bogus)]
            x: i32,
        }
    })
    .to_string();
    assert!(
        in_code.contains("FromValue for :: std :: boxed :: Box < BadInput"),
        "InputObject fallback must emit `FromValue for Box<Self>`, got:\n{in_code}"
    );

    let obj_code = simple_object(quote! {
        struct BadObj {
            #[graphql(bogus)]
            x: i32,
        }
    })
    .to_string();
    assert!(
        obj_code.contains("IntoValue for :: std :: boxed :: Box < BadObj"),
        "SimpleObject fallback must emit `IntoValue for Box<Self>`, got:\n{obj_code}"
    );

    let union_code = union(quote! {
        #[graphql(bogus)]
        enum BadUnion {
            A(Foo),
        }
    })
    .to_string();
    assert!(
        union_code.contains("IntoValue for :: std :: boxed :: Box < BadUnion"),
        "Union fallback must emit `IntoValue for Box<Self>`, got:\n{union_code}"
    );

    let iface_code = interface(quote! {
        #[graphql(bogus)]
        enum BadIface {
            A(Foo),
        }
    })
    .to_string();
    assert!(
        iface_code.contains("IntoValue for :: std :: boxed :: Box < BadIface"),
        "Interface fallback must emit `IntoValue for Box<Self>`, got:\n{iface_code}"
    );
}

#[test]
fn union_and_interface_unchecked_variants_omit_graphql_type_requirements() {
    let union_code = union(quote! {
        enum MyUnion {
            Book(Book),
            #[graphql(unchecked)]
            Raw(RawCustom),
        }
    })
    .to_string();
    assert!(
        !union_code.contains("RawCustom as"),
        "Union unchecked variant must not require `<RawCustom as GraphQLType>`, got:\n{union_code}"
    );
    assert!(
        !union_code.contains("register_output :: < RawCustom >"),
        "Union unchecked variant must not call `register_output::<RawCustom>`, got:\n{union_code}"
    );
    assert!(
        union_code.contains("Book as"),
        "Union checked variant must still use `<Book as GraphQLType>`, got:\n{union_code}"
    );

    let iface_code = interface(quote! {
        enum MyIface {
            Book(Book),
            #[graphql(unchecked)]
            Raw(RawCustom),
        }
    })
    .to_string();
    assert!(
        !iface_code.contains("RawCustom as"),
        "Interface unchecked variant must not require `<RawCustom as GraphQLType>`, got:\n{iface_code}"
    );
    assert!(
        !iface_code.contains("register_output :: < RawCustom >"),
        "Interface unchecked variant must not call `register_output::<RawCustom>`, got:\n{iface_code}"
    );
    assert!(
        iface_code.contains("Book as"),
        "Interface checked variant must still use `<Book as GraphQLType>`, got:\n{iface_code}"
    );
}

// ---------------------------------------------------------------------------
// Table-driven pinning tests against `spec/ObjectAttrs.tla` & `spec/Expansion.tla`
// ---------------------------------------------------------------------------

/// Exhaustively pins `FieldDefault::apply`, `has_runtime_default`, and
/// `skip_conflict_message` against `spec/ObjectAttrs.tla` Table 5
/// (`InputDefaultOut`, 4 x 4 x 2 = 32 rows).
#[test]
fn input_object_field_default_table_agrees_with_model() {
    use super::input_object::{FieldDefault, FieldDefaultEvent};
    use crate::diag::Errors;
    use crate::meta::ArgDefault;

    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum Kind {
        None,
        Trait,
        Expr,
        Sdl,
    }
    const ALL: [Kind; 4] = [Kind::None, Kind::Trait, Kind::Expr, Kind::Sdl];

    let make_slot = |k: Kind| -> Option<(FieldDefault, Span)> {
        let span = Span::call_site();
        match k {
            Kind::None => None,
            Kind::Trait => Some((FieldDefault::Trait, span)),
            Kind::Expr => Some((
                FieldDefault::Explicit(ArgDefault::Expr(Box::new(syn::parse_quote!(1)))),
                span,
            )),
            Kind::Sdl => Some((
                FieldDefault::Explicit(ArgDefault::Sdl(syn::parse_quote!("1"))),
                span,
            )),
        }
    };
    let slot_kind = |slot: &Option<(FieldDefault, Span)>| -> Kind {
        match slot {
            None => Kind::None,
            Some((FieldDefault::Trait, _)) => Kind::Trait,
            Some((FieldDefault::Explicit(ArgDefault::Expr(_)), _)) => Kind::Expr,
            Some((FieldDefault::Explicit(ArgDefault::Sdl(_)), _)) => Kind::Sdl,
        }
    };

    let mut rows = 0usize;
    for cur in ALL {
        for ev in ALL {
            for skip in [false, true] {
                let mut slot = make_slot(cur);
                let mut errors = Errors::default();
                let span = Span::call_site();
                match ev {
                    Kind::None => {}
                    Kind::Trait => {
                        FieldDefault::apply(&mut slot, FieldDefaultEvent::Trait, span, &mut errors);
                    }
                    Kind::Expr => {
                        FieldDefault::apply(
                            &mut slot,
                            FieldDefaultEvent::Expr(syn::parse_quote!(2)),
                            span,
                            &mut errors,
                        );
                    }
                    Kind::Sdl => {
                        FieldDefault::apply(
                            &mut slot,
                            FieldDefaultEvent::Sdl(syn::parse_quote!("2")),
                            span,
                            &mut errors,
                        );
                    }
                }
                let want_apply_err = cur != Kind::None && ev != Kind::None;
                let want_next = if cur == Kind::None { ev } else { cur };
                assert_eq!(
                    !errors.is_empty(),
                    want_apply_err,
                    "apply error mismatch for ({cur:?}, {ev:?})"
                );
                assert_eq!(
                    slot_kind(&slot),
                    want_next,
                    "next state mismatch for ({cur:?}, {ev:?})"
                );

                // Verify runtime vs SDL default agreement and skip conflict message.
                let has_rt = slot.as_ref().is_some_and(|(d, _)| d.has_runtime_default());
                let want_rt = matches!(want_next, Kind::Trait | Kind::Expr);
                assert_eq!(has_rt, want_rt);

                if skip {
                    if let Some((def, _)) = &slot {
                        let msg = def.skip_conflict_message();
                        match want_next {
                            Kind::Trait | Kind::Expr => assert!(msg.contains("remove `default`")),
                            Kind::Sdl => assert!(msg.contains("remove `default_sdl`")),
                            Kind::None => unreachable!(),
                        }
                    } else {
                        assert_eq!(want_next, Kind::None);
                    }
                }
                rows += 1;
            }
        }
    }
    assert_eq!(rows, 32);
}

/// Exhaustively pins `decide_scalar_coercer` against `spec/Expansion.tla`
/// Table 3 (`derive_recovery` scalar coercer pairing).
#[test]
fn scalar_coercer_decision_table_agrees_with_model() {
    use super::scalar::{ScalarCoercer, decide_scalar_coercer};
    use crate::diag::Errors;

    let mut rows = 0usize;
    for has_ser in [false, true] {
        for has_parse in [false, true] {
            let ser = has_ser.then(|| (syn::parse_quote!(ser), Span::call_site()));
            let par = has_parse.then(|| (syn::parse_quote!(par), Span::call_site()));
            let mut errors = Errors::default();
            let dec = decide_scalar_coercer(ser, par, &mut errors);

            assert_eq!(!errors.is_empty(), has_ser != has_parse);
            assert_eq!(dec.emit_register_scalar_fallback, has_ser || has_parse);
            match (has_ser, has_parse) {
                (false, false) => assert!(matches!(dec.coercer, Some(ScalarCoercer::Identity))),
                (true, true) => assert!(matches!(dec.coercer, Some(ScalarCoercer::Custom { .. }))),
                _ => assert!(dec.coercer.is_none()),
            }
            rows += 1;
        }
    }
    assert_eq!(rows, 4);
}

/// Exhaustively pins `scalar(...)` end-to-end against `spec/Expansion.tla`
/// Table 3 (`derive_recovery` scalar rows: 32 combinations of shape x coercer x
/// built-in x schema error).
#[test]
fn scalar_expansion_table_agrees_with_model() {
    let mut rows = 0usize;
    for bad_shape in [false, true] {
        for has_ser in [false, true] {
            for has_parse in [false, true] {
                for is_builtin in [false, true] {
                    for schema_err in [false, true] {
                        let mut attrs = Vec::new();
                        if is_builtin {
                            attrs.push(quote!(name = "Int"));
                        }
                        if has_ser {
                            attrs.push(quote!(serialize = ser));
                        }
                        if has_parse {
                            attrs.push(quote!(parse = par));
                        }
                        if schema_err {
                            attrs.push(quote!(schema = "does/not/exist.graphql"));
                        }
                        let attr_ts = if attrs.is_empty() {
                            quote!()
                        } else {
                            quote!(#[graphql(#(#attrs),*)])
                        };
                        let item = if bad_shape {
                            quote!(#attr_ts struct S;)
                        } else {
                            quote!(#attr_ts struct S(i32);)
                        };
                        let out = scalar(item);
                        let errs = collect_compile_errors(out);
                        let has = |needle: &str| errs.iter().any(|(m, _)| m.contains(needle));

                        assert_eq!(
                            has("wraps exactly one"),
                            bad_shape,
                            "shape mismatch for ({bad_shape}, {has_ser}, {has_parse}, {is_builtin}, {schema_err}): {errs:?}"
                        );
                        assert_eq!(
                            has("both or neither"),
                            has_ser != has_parse,
                            "coercer mismatch for ({bad_shape}, {has_ser}, {has_parse}, {is_builtin}, {schema_err}): {errs:?}"
                        );
                        assert_eq!(
                            has("built-in scalar"),
                            is_builtin,
                            "builtin mismatch for ({bad_shape}, {has_ser}, {has_parse}, {is_builtin}, {schema_err}): {errs:?}"
                        );
                        assert_eq!(
                            has("does/not/exist.graphql") || has("cannot read"),
                            schema_err,
                            "schema mismatch for ({bad_shape}, {has_ser}, {has_parse}, {is_builtin}, {schema_err}): {errs:?}"
                        );
                        rows += 1;
                    }
                }
            }
        }
    }
    assert_eq!(rows, 32);
}

/// Exhaustively pins `interface(...)` nested `field(...)`/`arg(...)` recovery
/// and duplicate detection against `spec/Expansion.tla` Table 3 (16 rows).
#[test]
fn interface_meta_recovery_table_agrees_with_model() {
    let mut rows = 0usize;
    for nested_err in [false, true] {
        for later_attr_err in [false, true] {
            for dup_field in [false, true] {
                for dup_arg in [false, true] {
                    let arg1 = if nested_err {
                        quote!(arg(name = "x", ty = "i64", default = 1, default_sdl = "2"))
                    } else {
                        quote!(arg(name = "x", ty = "i64"))
                    };
                    let arg2 = if dup_arg {
                        quote!(, arg(name = "x", ty = "String"))
                    } else {
                        quote!()
                    };
                    let field2 = if dup_field {
                        quote!(, field(name = "f", ty = "String"))
                    } else {
                        quote!()
                    };
                    let later = if later_attr_err {
                        quote!(, one_of)
                    } else {
                        quote!()
                    };
                    let out = interface(quote! {
                        #[graphql(field(name = "f", ty = "i64", #arg1 #arg2) #field2 #later)]
                        enum Node {
                            Book(Book),
                        }
                    });
                    let errs = collect_compile_errors(out);
                    let has = |needle: &str| errs.iter().any(|(m, _)| m.contains(needle));

                    assert_eq!(
                        has("cannot be combined"),
                        nested_err,
                        "nested mismatch for ({nested_err}, {later_attr_err}, {dup_field}, {dup_arg}): {errs:?}"
                    );
                    assert_eq!(
                        has("unknown attribute on `Interface`"),
                        later_attr_err,
                        "later mismatch for ({nested_err}, {later_attr_err}, {dup_field}, {dup_arg}): {errs:?}"
                    );
                    assert_eq!(
                        has("duplicate field `f`"),
                        dup_field,
                        "dup_field mismatch for ({nested_err}, {later_attr_err}, {dup_field}, {dup_arg}): {errs:?}"
                    );
                    assert_eq!(
                        has("duplicate argument `x`"),
                        dup_arg,
                        "dup_arg mismatch for ({nested_err}, {later_attr_err}, {dup_field}, {dup_arg}): {errs:?}"
                    );
                    rows += 1;
                }
            }
        }
    }
    assert_eq!(rows, 16);
}
