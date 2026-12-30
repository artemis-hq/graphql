use proc_macro2::{Span, TokenStream, TokenTree};
use quote::quote;

use super::{enumeration, input_object, interface, representation, scalar, simple_object, union};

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

#[test]
fn scalar_coercer_and_output_only_state_machines() {
    // 1. `coercer = ...` emits `scalar_impl` in both `register_scalar` and `GraphQLType::register`.
    let coercer_out = scalar(quote! {
        #[graphql(name = "Int64", coercer = MyInt64Coercer)]
        struct Int64Scalar(i64);
    });
    assert!(
        collect_compile_errors(coercer_out.clone()).is_empty(),
        "unexpected errors: {:?}",
        collect_compile_errors(coercer_out)
    );
    let coercer_src = coercer_out.to_string();
    assert_eq!(
        coercer_src.matches("scalar_impl").count(),
        2,
        "expected `scalar_impl` in both `register_scalar` and `GraphQLType::register`, got:\n{coercer_src}"
    );
    assert!(
        coercer_src.contains("impl :: artemis_server :: schema :: InputType for Int64Scalar"),
        "expected InputType impl"
    );

    // 2. `coercer` is mutually exclusive with `serialize` / `parse` in all orderings,
    //    without emitting spurious `both or neither` errors.
    for input in [
        quote! { #[graphql(coercer = C, serialize = s)] struct S(String); },
        quote! { #[graphql(serialize = s, coercer = C)] struct S(String); },
        quote! { #[graphql(coercer = C, parse = p)] struct S(String); },
        quote! { #[graphql(parse = p, coercer = C)] struct S(String); },
        quote! { #[graphql(serialize = s, parse = p, coercer = C)] struct S(String); },
        quote! { #[graphql(coercer = C, serialize = s, parse = p)] struct S(String); },
    ] {
        let errs = collect_compile_errors(scalar(input));
        assert!(
            errs.iter().any(|(m, _)| m.contains("cannot be combined")),
            "expected mutual-exclusion error, got: {errs:?}"
        );
        assert!(
            !errs.iter().any(|(m, _)| m.contains("both or neither")),
            "must not emit spurious pairing error alongside conflict, got: {errs:?}"
        );
    }

    // 3. `output_only` omits `InputType` and `FromValue`, keeps `OutputType` and `IntoValue`.
    let out_only = scalar(quote! {
        #[graphql(output_only)]
        struct RichText(String);
    });
    assert!(collect_compile_errors(out_only.clone()).is_empty());
    let out_only_src = out_only.to_string();
    assert!(
        !out_only_src.contains("InputType for RichText"),
        "output_only must omit InputType:\n{out_only_src}"
    );
    assert!(
        !out_only_src.contains("FromValue for RichText"),
        "output_only must omit FromValue:\n{out_only_src}"
    );
    assert!(out_only_src.contains("OutputType for RichText"));
    assert!(out_only_src.contains("IntoValue for RichText"));
}

#[test]
fn scalar_custom_and_inline_fns_state_machines() {
    // 1. `to_value` / `from_value` pairing and interaction with `output_only`.
    let to_only_err = collect_compile_errors(scalar(quote! {
        #[graphql(to_value = to_v)]
        struct Wrapped(ThirdParty);
    }));
    assert!(
        to_only_err
            .iter()
            .any(|(m, _)| m.contains("needs `from_value` too")),
        "got: {to_only_err:?}"
    );

    let from_only_err = collect_compile_errors(scalar(quote! {
        #[graphql(from_value = from_v)]
        struct Wrapped(ThirdParty);
    }));
    assert!(
        from_only_err
            .iter()
            .any(|(m, _)| m.contains("needs `to_value` too")),
        "got: {from_only_err:?}"
    );

    let out_only_from_err = collect_compile_errors(scalar(quote! {
        #[graphql(output_only, to_value = to_v, from_value = from_v)]
        struct Wrapped(ThirdParty);
    }));
    assert!(
        out_only_from_err
            .iter()
            .any(|(m, _)| m.contains("`from_value` cannot be combined with `output_only`")),
        "got: {out_only_from_err:?}"
    );

    let out_only_to_ok = scalar(quote! {
        #[graphql(output_only, to_value = to_v, coercer = C)]
        struct Wrapped { a: i32, b: i32 }
    });
    assert!(
        collect_compile_errors(out_only_to_ok.clone()).is_empty(),
        "output_only + to_value should succeed on arbitrary structs: {:?}",
        collect_compile_errors(out_only_to_ok)
    );

    // 5. `custom` delegates to `CustomScalar`, allows any struct shape, and rejects conflicting attrs.
    let custom_ok = scalar(quote! {
        #[graphql(custom)]
        struct MultiField { a: i32, b: i32 }
    });
    assert!(collect_compile_errors(custom_ok.clone()).is_empty());
    let custom_src = custom_ok.to_string();
    assert!(custom_src.contains("CustomScalar"));
    assert!(custom_src.contains("assert_custom_scalar_name"));
    assert_eq!(custom_src.matches("scalar_impl").count(), 2);

    for bad_custom in [
        quote! { #[graphql(custom, coercer = C)] struct S(String); },
        quote! { #[graphql(coercer = C, custom)] struct S(String); },
        quote! { #[graphql(custom, serialize = s, parse = p)] struct S(String); },
        quote! { #[graphql(custom, to_value = f)] struct S(String); },
        quote! { #[graphql(custom, from_value = g)] struct S(String); },
        quote! { #[graphql(custom, custom)] struct S(String); },
    ] {
        let errs = collect_compile_errors(scalar(bad_custom));
        assert!(
            !errs.is_empty(),
            "expected error for invalid `custom` combination"
        );
    }
}

#[test]
fn scalar_custom_against_sdl_requires_explicit_name() {
    // Without `name`, the derive cannot read `CustomScalar::NAME`: it must not
    // check the Rust identifier against the SDL, and asks for `name` instead.
    let errs = collect_compile_errors(scalar(quote! {
        #[graphql(custom, schema = "../artemis-schema-first/tests/fixtures/library.graphql")]
        struct Stamp(Foreign);
    }));
    assert!(
        errs.iter()
            .any(|(m, _)| m.contains("needs `#[graphql(name")),
        "expected a request for `name`, got: {errs:?}"
    );
    assert!(
        !errs.iter().any(|(m, _)| m.contains("schema has no type")),
        "must not check the Rust identifier against the SDL, got: {errs:?}"
    );

    // With `name`, the SDL is checked and the const assertion ties it to `NAME`.
    let ok = scalar(quote! {
        #[graphql(
            custom,
            name = "DateTime",
            schema = "../artemis-schema-first/tests/fixtures/library.graphql"
        )]
        struct Stamp(Foreign);
    });
    assert!(
        collect_compile_errors(ok.clone()).is_empty(),
        "unexpected errors: {:?}",
        collect_compile_errors(ok)
    );
    assert!(ok.to_string().contains("assert_custom_scalar_name"));

    let missing = collect_compile_errors(scalar(quote! {
        #[graphql(
            custom,
            name = "Missing",
            schema = "../artemis-schema-first/tests/fixtures/library.graphql"
        )]
        struct Stamp(Foreign);
    }));
    assert!(
        missing
            .iter()
            .any(|(m, _)| m.contains("schema has no type `Missing`")),
        "got: {missing:?}"
    );

    // A built-in `name` is rejected at macro time even with `custom`.
    let builtin = collect_compile_errors(scalar(quote! {
        #[graphql(custom, name = "ID")]
        struct Stamp(Foreign);
    }));
    assert!(
        builtin.iter().any(|(m, _)| m.contains("built-in scalar")),
        "got: {builtin:?}"
    );
}

// ---------------------------------------------------------------------------
// Machine 3: 3-state `Unset | Valid | Invalid` for `schema`, `rename_all`,
// and `Interface` `field(...)` / `arg(...)` `ty`
// ---------------------------------------------------------------------------

#[test]
fn schema_attr_invalid_followed_by_valid_reports_duplicate_and_does_not_overwrite() {
    let cases: [(&str, TokenStream); 6] = [
        (
            "SimpleObject",
            simple_object(quote! {
                #[graphql(schema = 123, schema = "does/not/exist.graphql")]
                struct S { id: i32 }
            }),
        ),
        (
            "InputObject",
            input_object(quote! {
                #[graphql(schema = [], schema = "does/not/exist.graphql")]
                struct I { id: i32 }
            }),
        ),
        (
            "Enum",
            enumeration(quote! {
                #[graphql(schema = 123, schema = "does/not/exist.graphql")]
                enum E { A }
            }),
        ),
        (
            "Scalar",
            scalar(quote! {
                #[graphql(schema = 123, schema = "does/not/exist.graphql")]
                struct Sc(String);
            }),
        ),
        (
            "Union",
            union(quote! {
                #[graphql(schema = 123, schema = "does/not/exist.graphql")]
                enum U { A(Foo) }
            }),
        ),
        (
            "Interface",
            interface(quote! {
                #[graphql(schema = [], schema = "does/not/exist.graphql")]
                enum Ifc { A(Foo) }
            }),
        ),
    ];

    for (name, out) in cases {
        let errs = collect_compile_errors(out);
        assert!(
            errs.iter()
                .any(|(m, _)| m.contains("`schema` takes a path")),
            "{name}: expected invalid schema error, got: {errs:?}"
        );
        assert!(
            errs.iter()
                .any(|(m, _)| m.contains("`schema` is given twice")),
            "{name}: expected duplicate schema error after invalid first `schema`, got: {errs:?}"
        );
        assert!(
            !errs
                .iter()
                .any(|(m, _)| m.contains("does/not/exist.graphql") || m.contains("cannot read")),
            "{name}: invalid first `schema` must not be overwritten by second `schema`, got: {errs:?}"
        );
    }
}

#[test]
fn schema_attr_invalid_does_not_fallback_to_crate_schema() {
    let attr: syn::Attribute = syn::parse_quote!(#[graphql(schema = 123)]);
    let mut errors = crate::diag::Errors::default();
    let mut state = super::attrs::SchemaAttrState::Unset;
    let _ = attr.parse_nested_meta(|meta| {
        super::attrs::parse_schema_attr_into(&mut state, &meta, &mut errors);
        Ok(())
    });
    assert!(!errors.is_empty(), "expected invalid schema parse error");

    // Verify against a real temp crate directory that configures
    // `[package.metadata.artemis] schema = "app.graphql"`: `Unset` loads the
    // crate schema, whereas `Invalid` must NOT fall back to it.
    let dir = std::env::temp_dir().join(format!(
        "artemis_schema_attr_state_test_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");
    std::fs::write(
        dir.join("Cargo.toml"),
        "[package]\nname = \"tmp\"\nversion = \"0.1.0\"\n\n[package.metadata.artemis]\nschema = \"app.graphql\"\n",
    )
    .expect("write Cargo.toml");
    std::fs::write(dir.join("app.graphql"), "type Query { ok: Boolean! }\n")
        .expect("write app.graphql");

    let mut crate_errors = crate::diag::Errors::default();
    let unset_loaded = super::attrs::load_schema_source_from(
        super::attrs::SchemaAttrState::Unset,
        Span::call_site(),
        Some(&dir),
        &mut crate_errors,
    );
    assert!(
        unset_loaded.schema.is_some() && crate_errors.is_empty(),
        "sanity check: Unset must load crate metadata schema"
    );

    let loaded =
        super::attrs::load_schema_source_from(state, Span::call_site(), Some(&dir), &mut errors);
    let mut tracking = TokenStream::new();
    loaded.emit_tracking(&mut tracking);
    let _ = std::fs::remove_dir_all(&dir);

    assert!(
        tracking.is_empty() && loaded.schema.is_none(),
        "invalid explicit `schema` must not fall back to `SchemaSource::Crate` (got tracking={tracking}, schema={})",
        loaded.schema.is_some()
    );
}

#[test]
fn rename_all_invalid_followed_by_valid_reports_duplicate() {
    let cases: [(&str, TokenStream); 3] = [
        (
            "SimpleObject",
            simple_object(quote! {
                #[graphql(rename_all = "bogus", rename_all = "snake_case")]
                struct S { my_field: i32 }
            }),
        ),
        (
            "InputObject",
            input_object(quote! {
                #[graphql(rename_all = "bogus", rename_all = "snake_case")]
                struct I { my_field: i32 }
            }),
        ),
        (
            "Enum",
            enumeration(quote! {
                #[graphql(rename_all = "bogus", rename_all = "snake_case")]
                enum E { MyVariant }
            }),
        ),
    ];

    for (name, out) in cases {
        let errs = collect_compile_errors(out);
        assert!(
            errs.iter().any(|(m, _)| m.contains("unknown rename rule")),
            "{name}: expected invalid rename_all error, got: {errs:?}"
        );
        assert!(
            errs.iter()
                .any(|(m, _)| m.contains("`rename_all` is given twice")),
            "{name}: expected duplicate rename_all error after invalid first `rename_all`, got: {errs:?}"
        );
    }
}

#[test]
fn interface_invalid_ty_does_not_emit_spurious_requires_or_miss_duplicate() {
    // Field with syntactically invalid `ty = "..."`: must report the type parse
    // error, NOT a spurious `` `field(...)` requires `ty = "..."` ``.
    let bad_field_ty = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "id", ty = "123 not a type"))]
        enum Node { Book(Book) }
    }));
    assert!(!bad_field_ty.is_empty(), "expected type parse error");
    assert!(
        !bad_field_ty
            .iter()
            .any(|(m, _)| m.contains("requires `ty =")),
        "invalid `ty` on field must not emit spurious `requires ty`, got: {bad_field_ty:?}"
    );

    // Field with invalid `ty` followed by valid `ty`: must report duplicate `ty`.
    let dup_field_ty = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "id", ty = "123 not a type", ty = "String"))]
        enum Node { Book(Book) }
    }));
    assert!(
        dup_field_ty
            .iter()
            .any(|(m, _)| m.contains("`ty` cannot be specified more than once")),
        "expected duplicate `ty` error on field after invalid first `ty`, got: {dup_field_ty:?}"
    );

    // Arg with syntactically invalid `ty = "..."`: must NOT emit spurious
    // `` `arg(...)` requires `ty = "..."` ``.
    let bad_arg_ty = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "id", ty = "String", arg(name = "x", ty = "123 not a type")))]
        enum Node { Book(Book) }
    }));
    assert!(!bad_arg_ty.is_empty(), "expected arg type parse error");
    assert!(
        !bad_arg_ty.iter().any(|(m, _)| m.contains("requires `ty =")),
        "invalid `ty` on arg must not emit spurious `requires ty`, got: {bad_arg_ty:?}"
    );

    // Arg with invalid `ty` followed by valid `ty`: must report duplicate `ty`.
    let dup_arg_ty = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "id", ty = "String", arg(name = "x", ty = "123 not a type", ty = "i32")))]
        enum Node { Book(Book) }
    }));
    assert!(
        dup_arg_ty
            .iter()
            .any(|(m, _)| m.contains("`ty` cannot be specified more than once")),
        "expected duplicate `ty` error on arg after invalid first `ty`, got: {dup_arg_ty:?}"
    );
}

#[test]
fn malformed_attr_values_are_skipped_without_cascading() {
    // The rejected item is skipped whole, whatever its shape: later items on the
    // same `#[graphql(...)]` still parse (`rename_all = "bogus"` is reported) and
    // `syn` adds no "expected `,`" / "unexpected token" error of its own.
    let equals = "expected `=`";
    let unknown = "unknown argument `foo`";
    for (attr, want) in [
        (quote!(schema("app.graphql")), equals),
        (quote!(schema["app.graphql"]), equals),
        (quote!(schema "app.graphql"), equals),
        (quote!(resolvers("x")), equals),
        (quote!(foo("a")), unknown),
        (quote!(foo(a = 1, b)), unknown),
        (quote!(foo = bar(1, 2) + 1), unknown),
    ] {
        let errs = collect_compile_errors(simple_object(quote! {
            #[graphql(#attr, rename_all = "bogus")]
            struct S { id: i32 }
        }));
        assert_eq!(errs.len(), 2, "`{attr}`: {errs:?}");
        assert!(errs[0].0.starts_with(want), "`{attr}`: {errs:?}");
        assert!(
            errs[1].0.starts_with("unknown rename rule"),
            "`{attr}`: {errs:?}"
        );
    }

    // `Interface` `field(...)` entries recover through the same helper.
    let errs = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "a", ty("i64"), desc = 1))]
        enum Node { Book(Book) }
    }));
    let msgs: Vec<&str> = errs.iter().map(|(m, _)| m.as_str()).collect();
    assert_eq!(msgs, [equals, "expected string literal"]);
}

#[test]
fn rename_all_non_string_followed_by_valid_reports_duplicate() {
    let cases: [(&str, TokenStream); 3] = [
        (
            "SimpleObject",
            simple_object(quote! {
                #[graphql(rename_all = 123, rename_all = "snake_case")]
                struct S { my_field: i32 }
            }),
        ),
        (
            "InputObject",
            input_object(quote! {
                #[graphql(rename_all = 123)]
                #[graphql(rename_all = "snake_case")]
                struct I { my_field: i32 }
            }),
        ),
        (
            "Enum",
            enumeration(quote! {
                #[graphql(rename_all = 123, rename_all = "snake_case")]
                enum E { MyVariant }
            }),
        ),
    ];

    for (name, out) in cases {
        let errs = collect_compile_errors(out);
        assert!(
            errs.iter()
                .any(|(m, _)| m.contains("expected string literal")),
            "{name}: expected the value error, got: {errs:?}"
        );
        assert!(
            errs.iter()
                .any(|(m, _)| m.contains("`rename_all` is given twice")),
            "{name}: expected duplicate rename_all error, got: {errs:?}"
        );
    }
}

#[test]
fn interface_invalid_arg_is_not_also_reported_as_missing() {
    let path = std::env::temp_dir().join(format!(
        "artemis_interface_invalid_arg_{}.graphql",
        std::process::id()
    ));
    std::fs::write(
        &path,
        "type Query { node: Node }\ninterface Node { name(lang: String!): String! }\n",
    )
    .expect("write schema");
    let schema = path.to_str().expect("utf-8 temp path").to_owned();
    let expand = |field: TokenStream| {
        collect_compile_errors(interface(quote! {
            #[graphql(schema = #schema, #field)]
            enum Node { Book(Book) }
        }))
    };
    let invalid = expand(quote!(field(
        name = "name",
        ty = "String",
        arg(name = "lang", ty = "123 not a type")
    )));
    let missing = expand(quote!(field(name = "name", ty = "String")));
    let _ = std::fs::remove_file(&path);

    assert!(!invalid.is_empty(), "expected arg type parse error");
    assert!(
        !invalid
            .iter()
            .any(|(m, _)| m.contains("missing from `field(...)`")),
        "an invalid `arg(...)` must not be reported as missing too, got: {invalid:?}"
    );
    assert!(
        missing
            .iter()
            .any(|(m, _)| m.contains("missing from `field(...)`")),
        "an absent required argument must still be reported, got: {missing:?}"
    );
}

// ---------------------------------------------------------------------------
// `#[derive(Representation)]`
// ---------------------------------------------------------------------------

#[test]
fn representation_field_mode_transition_table_is_exhaustive_and_symmetric() {
    use super::representation::{
        RepFieldMode, RepFieldModeEvent, RepFieldModeOutcome, transition_field_mode,
    };
    const MODES: [RepFieldMode; 4] = [
        RepFieldMode::Regular,
        RepFieldMode::Typename,
        RepFieldMode::Skip,
        RepFieldMode::Conflict,
    ];
    const EVENTS: [RepFieldModeEvent; 2] = [RepFieldModeEvent::Typename, RepFieldModeEvent::Skip];

    let mut rows = 0usize;
    for mode in MODES {
        for event in EVENTS {
            let (next, outcome) = transition_field_mode(mode, event);
            match (mode, event) {
                (RepFieldMode::Regular, RepFieldModeEvent::Typename) => {
                    assert_eq!(next, RepFieldMode::Typename);
                    assert_eq!(outcome, RepFieldModeOutcome::Accepted);
                }
                (RepFieldMode::Regular, RepFieldModeEvent::Skip) => {
                    assert_eq!(next, RepFieldMode::Skip);
                    assert_eq!(outcome, RepFieldModeOutcome::Accepted);
                }
                (RepFieldMode::Typename, RepFieldModeEvent::Typename) => {
                    assert_eq!(next, RepFieldMode::Typename);
                    assert_eq!(outcome, RepFieldModeOutcome::DuplicateTypename);
                }
                (RepFieldMode::Typename, RepFieldModeEvent::Skip)
                | (RepFieldMode::Skip, RepFieldModeEvent::Typename) => {
                    assert_eq!(next, RepFieldMode::Conflict);
                    assert_eq!(outcome, RepFieldModeOutcome::Conflict);
                }
                (RepFieldMode::Skip, RepFieldModeEvent::Skip) => {
                    assert_eq!(next, RepFieldMode::Skip);
                    assert_eq!(outcome, RepFieldModeOutcome::DuplicateSkip);
                }
                (RepFieldMode::Conflict, _) => {
                    assert_eq!(next, RepFieldMode::Conflict);
                    assert_eq!(outcome, RepFieldModeOutcome::AlreadyConflict);
                }
            }
            rows += 1;
        }
    }
    assert_eq!(rows, 8);
}

#[test]
fn representation_derive_expands_attributes_and_reports_diagnostics() {
    let ok = representation(quote! {
        #[graphql(name = "ProductVariant", rename_all = "snake_case", crate = ::my_server, deny_unknown_fields)]
        struct VariantKey {
            #[graphql(typename)]
            kind: String,
            internal_sku: String,
            #[graphql(name = "sku")]
            external_sku: Option<String>,
            #[graphql(default)]
            tags: Vec<String>,
            #[graphql(default = 3)]
            retries: i64,
            #[graphql(skip)]
            cached: bool,
        }
    });
    assert!(collect_compile_errors(ok.clone()).is_empty());
    let src = ok.to_string();
    assert!(src.contains("impl :: my_server :: FromRepresentation for VariantKey"));
    assert!(src.contains("representation_deny_unknown_fields"));
    assert!(src.contains("\"internal_sku\""));
    assert!(src.contains("\"sku\""));
    assert!(src.contains("type_name ()"));
    assert!(src.contains("Default :: default"));
    assert!(!src.contains("GraphQLType"));

    // Invalid inputs still emit fallback `FromRepresentation` impl alongside errors.
    for input in [
        quote! { enum NotStruct { A } },
        quote! { struct Tuple(String); },
        quote! { struct Generic<T> { id: T } },
    ] {
        let out = representation(input);
        let errs = collect_compile_errors(out.clone());
        assert!(!errs.is_empty());
        assert!(out.to_string().contains("FromRepresentation for"));
    }

    let dup_and_conflicts = collect_compile_errors(representation(quote! {
        #[graphql(deny_unknown_fields = true, bogus)]
        struct BadRep {
            #[graphql(name = "same")]
            first: String,
            #[graphql(name = "same")]
            second: String,
            #[graphql(typename, name = "t", default)]
            ty: String,
            #[graphql(skip, name = "s", default = 1)]
            skipped: i64,
            #[graphql(typename, skip)]
            both: String,
        }
    }));
    let has = |needle: &str| dup_and_conflicts.iter().any(|(m, _)| m.contains(needle));
    assert!(
        has("`deny_unknown_fields` takes no value"),
        "{dup_and_conflicts:?}"
    );
    assert!(has("unknown argument `bogus`"), "{dup_and_conflicts:?}");
    assert!(has("already the GraphQL name"), "{dup_and_conflicts:?}");
    assert!(has("`typename` always binds"), "{dup_and_conflicts:?}");
    assert!(has("`typename` is always present"), "{dup_and_conflicts:?}");
    assert!(has("`skip` fields are not read"), "{dup_and_conflicts:?}");
    assert!(has("`skip` fields always use"), "{dup_and_conflicts:?}");
    assert!(
        has("`typename` and `skip` cannot be combined"),
        "{dup_and_conflicts:?}"
    );
}

#[test]
fn rep_param_expands_for_single_batch_and_entity_key_sites() {
    let single = crate::entity(
        quote!(ProductVariant),
        quote! {
            fn resolve(#[rep] key: VariantKey, raw: Representation) -> Value {
                let _ = (key, raw);
                Value::Null
            }
        },
    );
    let single_src = single.to_string();
    assert!(!single_src.contains("compile_error"), "{single_src}");
    assert!(
        single_src.contains("FromRepresentation > :: from_representation"),
        "{single_src}"
    );

    let batch = crate::entity(
        quote!(ProductVariant, batch),
        quote! {
            async fn resolve_batch(#[rep] keys: Vec<VariantKey>) -> Vec<Value> {
                let _ = keys;
                Vec::new()
            }
        },
    );
    let batch_src = batch.to_string();
    assert!(!batch_src.contains("compile_error"), "{batch_src}");
    assert!(
        batch_src.contains(". entity_batch_typed (\"ProductVariant\""),
        "{batch_src}"
    );

    let key_fn = crate::entity_key(
        quote!(ProductVariant, loader = VariantLoader),
        quote! {
            fn to_key(#[rep] key: VariantKey) -> Option<String> {
                Some(key.sku)
            }
        },
    );
    let key_src = key_fn.to_string();
    assert!(!key_src.contains("compile_error"), "{key_src}");
    assert!(key_src.contains("entity_loader_try_with_key"), "{key_src}");
    assert!(
        key_src.contains("FromRepresentation > :: from_representation"),
        "{key_src}"
    );
    assert!(key_src.contains("ok_or_else"), "{key_src}");

    // Misuse diagnostics.
    let bad_query = collect_compile_errors(crate::query(
        quote!(),
        quote! { fn q(#[rep] key: VariantKey) -> i32 { 0 } },
    ));
    assert!(
        bad_query
            .iter()
            .any(|(m, _)| m.contains("only available in #[entity]")),
        "{bad_query:?}"
    );
}
