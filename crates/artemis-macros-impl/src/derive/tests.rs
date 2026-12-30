use proc_macro2::{Span, TokenStream, TokenTree};
use quote::quote;

use super::{enumeration, input_object, interface, representation, scalar, simple_object, union};
use crate::test_util::{TempDir, collect_compile_errors, collect_compile_errors_with_spans};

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

/// Write a self-contained inline SDL fixture to a RAII temp directory and
/// return `(temp_dir, utf8_schema_path)`.
fn inline_schema(tag: &str, sdl: &str) -> (TempDir, String) {
    let dir = TempDir::new(tag);
    let path = dir.write_file("schema.graphql", sdl);
    let path_str = path.to_str().expect("utf-8 temp path").to_owned();
    (dir, path_str)
}

/// Parse an expanded `TokenStream` into a `syn::File` and return whether any
/// `impl <trait_last_seg> for <self_ty>` item exists matching `predicate`.
fn has_trait_impl(
    ts: TokenStream,
    trait_last: &str,
    self_matches: impl Fn(&syn::Type) -> bool,
) -> bool {
    let file: syn::File = syn::parse2(ts).expect("valid Rust items in expansion");
    file.items.iter().any(|item| {
        let syn::Item::Impl(imp) = item else {
            return false;
        };
        let Some((_, trait_path, _)) = &imp.trait_ else {
            return false;
        };
        trait_path
            .segments
            .last()
            .is_some_and(|seg| seg.ident == trait_last)
            && self_matches(&imp.self_ty)
    })
}

fn is_type_ident(ty: &syn::Type, name: &str) -> bool {
    matches!(ty, syn::Type::Path(p) if p.path.segments.last().is_some_and(|s| s.ident == name))
}

fn is_boxed_type_ident(ty: &syn::Type, inner_name: &str) -> bool {
    let syn::Type::Path(p) = ty else {
        return false;
    };
    let Some(last) = p.path.segments.last() else {
        return false;
    };
    if last.ident != "Box" {
        return false;
    }
    let syn::PathArguments::AngleBracketed(args) = &last.arguments else {
        return false;
    };
    args.args
        .iter()
        .any(|a| matches!(a, syn::GenericArgument::Type(t) if is_type_ident(t, inner_name)))
}

/// Walk a `TokenStream` and count occurrences of an identifier token (ignores whitespace).
fn count_ident(ts: TokenStream, target: &str) -> usize {
    let mut n = 0;
    for tt in ts {
        match tt {
            TokenTree::Ident(id) if id == target => n += 1,
            TokenTree::Group(g) => n += count_ident(g.stream(), target),
            _ => {}
        }
    }
    n
}

/// Every string literal in `ts`, unescaped.
fn string_literals(ts: TokenStream) -> Vec<String> {
    let mut out = Vec::new();
    for tt in ts {
        match tt {
            TokenTree::Literal(l) => {
                if let Ok(s) = syn::parse2::<syn::LitStr>(TokenTree::Literal(l).into()) {
                    out.push(s.value());
                }
            }
            TokenTree::Group(g) => out.extend(string_literals(g.stream())),
            TokenTree::Ident(_) | TokenTree::Punct(_) => {}
        }
    }
    out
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
            errs.iter().any(|m| m.contains("cannot be combined")),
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
            errs.iter().any(|m| m.contains("cannot be combined")),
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
    let errs = collect_compile_errors_with_spans(input_object(ts));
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
    let (_dir, schema) = inline_schema(
        "scalar-builtin",
        "scalar DateTime\ntype Query { ok: Boolean }\n",
    );
    for builtin in ["Int", "Float", "String", "Boolean", "ID"] {
        let out = scalar(quote! {
            #[graphql(name = #builtin)]
            struct Custom(i32);
        });
        let errs = collect_compile_errors(out);
        assert!(
            errs.iter().any(|m| m.contains("built-in scalar")),
            "expected built-in scalar rejection for `{builtin}` without coercer/schema, got: {errs:?}"
        );

        let out_with_schema = scalar(quote! {
            #[graphql(name = #builtin, schema = #schema)]
            struct Custom(i32);
        });
        let errs_with_schema = collect_compile_errors(out_with_schema);
        assert!(
            errs_with_schema
                .iter()
                .any(|m| m.contains("built-in scalar")),
            "expected built-in scalar rejection for `{builtin}` with schema and no coercer, got: {errs_with_schema:?}"
        );
    }
}

#[test]
fn simple_object_non_named_fields_still_reports_schema_and_container_sdl_errors() {
    let (_dir, schema) = inline_schema("simple-obj-non-named", "type Query { ok: Boolean }\n");

    let out_missing_schema = simple_object(quote! {
        #[graphql(schema = "does/not/exist.graphql")]
        struct TupleObj(i32);
    });
    let errs = collect_compile_errors(out_missing_schema);
    assert!(
        errs.iter().any(|m| m.contains("needs named fields")),
        "expected named-fields error, got: {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|m| m.contains("does/not/exist.graphql") || m.contains("cannot read")),
        "expected schema error alongside non-named fields, got: {errs:?}"
    );

    let out_bad_type = simple_object(quote! {
        #[graphql(name = "NoSuchType", schema = #schema)]
        struct TupleObj(i32);
    });
    let errs_sdl = collect_compile_errors(out_bad_type);
    assert!(
        errs_sdl.iter().any(|m| m.contains("needs named fields")),
        "expected named-fields error, got: {errs_sdl:?}"
    );
    assert!(
        errs_sdl
            .iter()
            .any(|m| m.contains("has no type `NoSuchType`")),
        "expected container SDL error alongside non-named fields, got: {errs_sdl:?}"
    );
}

#[test]
fn input_object_non_named_fields_still_reports_schema_and_container_sdl_errors() {
    let (_dir, schema) = inline_schema("input-obj-non-named", "type Query { ok: Boolean }\n");

    let out_missing_schema = input_object(quote! {
        #[graphql(schema = "does/not/exist.graphql")]
        struct TupleInput(i32);
    });
    let errs = collect_compile_errors(out_missing_schema);
    assert!(
        errs.iter().any(|m| m.contains("needs named fields")),
        "expected named-fields error, got: {errs:?}"
    );
    assert!(
        errs.iter()
            .any(|m| m.contains("does/not/exist.graphql") || m.contains("cannot read")),
        "expected schema error alongside non-named fields, got: {errs:?}"
    );

    let out_bad_type = input_object(quote! {
        #[graphql(name = "NoSuchInput", schema = #schema)]
        struct TupleInput(i32);
    });
    let errs_sdl = collect_compile_errors(out_bad_type);
    assert!(
        errs_sdl.iter().any(|m| m.contains("needs named fields")),
        "expected named-fields error, got: {errs_sdl:?}"
    );
    assert!(
        errs_sdl
            .iter()
            .any(|m| m.contains("has no type `NoSuchInput`")),
        "expected container SDL error alongside non-named fields, got: {errs_sdl:?}"
    );
}

#[test]
fn fallback_emits_box_impls_matching_success_impls() {
    let in_out = input_object(quote! {
        struct BadInput {
            #[graphql(bogus)]
            x: i32,
        }
    });
    assert!(
        has_trait_impl(in_out, "FromValue", |ty| is_boxed_type_ident(
            ty, "BadInput"
        )),
        "InputObject fallback must emit `FromValue for Box<BadInput>`"
    );

    let obj_out = simple_object(quote! {
        struct BadObj {
            #[graphql(bogus)]
            x: i32,
        }
    });
    assert!(
        has_trait_impl(obj_out, "IntoValue", |ty| is_boxed_type_ident(ty, "BadObj")),
        "SimpleObject fallback must emit `IntoValue for Box<BadObj>`"
    );

    let union_out = union(quote! {
        #[graphql(bogus)]
        enum BadUnion {
            A(Foo),
        }
    });
    assert!(
        has_trait_impl(union_out, "IntoValue", |ty| is_boxed_type_ident(
            ty, "BadUnion"
        )),
        "Union fallback must emit `IntoValue for Box<BadUnion>`"
    );

    let iface_out = interface(quote! {
        #[graphql(bogus)]
        enum BadIface {
            A(Foo),
        }
    });
    assert!(
        has_trait_impl(iface_out, "IntoValue", |ty| is_boxed_type_ident(
            ty, "BadIface"
        )),
        "Interface fallback must emit `IntoValue for Box<BadIface>`"
    );
}

#[test]
fn union_and_interface_unchecked_variants_omit_graphql_type_requirements() {
    for (label, out) in [
        (
            "Union",
            union(quote! {
                enum MyUnion {
                    Book(Book),
                    #[graphql(unchecked)]
                    Raw(RawCustom),
                }
            }),
        ),
        (
            "Interface",
            interface(quote! {
                enum MyIface {
                    Book(Book),
                    #[graphql(unchecked)]
                    Raw(RawCustom),
                }
            }),
        ),
    ] {
        // Parse as valid Rust and inspect `GraphQLType` impl structurally:
        // `RawCustom` must never appear inside `GraphQLType::register`, while
        // `Book` must.
        let file: syn::File = syn::parse2(out).expect("valid Rust items");
        let gql_impl = file
            .items
            .iter()
            .find_map(|item| match item {
                syn::Item::Impl(imp)
                    if imp.trait_.as_ref().is_some_and(|(_, p, _)| {
                        p.segments.last().is_some_and(|s| s.ident == "GraphQLType")
                    }) =>
                {
                    Some(imp)
                }
                _ => None,
            })
            .expect("GraphQLType impl");
        let gql_tokens = quote!(#gql_impl);
        assert_eq!(
            count_ident(gql_tokens.clone(), "RawCustom"),
            0,
            "{label} unchecked variant must not reference `RawCustom` in `GraphQLType`"
        );
        assert!(
            count_ident(gql_tokens, "Book") > 0,
            "{label} checked variant must still reference `Book` in `GraphQLType`"
        );
    }
}

// ---------------------------------------------------------------------------
// Table-driven pinning tests against `spec/ObjectAttrs.tla` & `spec/Expansion.tla`
// ---------------------------------------------------------------------------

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
                        let has = |needle: &str| errs.iter().any(|m| m.contains(needle));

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
                    let has = |needle: &str| errs.iter().any(|m| m.contains(needle));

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
    let coercer_out = scalar(quote! {
        #[graphql(name = "Int64", coercer = MyInt64Coercer)]
        struct Int64Scalar(i64);
    });
    assert!(
        collect_compile_errors(coercer_out.clone()).is_empty(),
        "unexpected errors: {:?}",
        collect_compile_errors(coercer_out)
    );
    assert_eq!(
        count_ident(coercer_out.clone(), "scalar_impl"),
        2,
        "expected `scalar_impl` in both `register_scalar` and `GraphQLType::register`"
    );
    assert!(
        has_trait_impl(coercer_out, "InputType", |ty| is_type_ident(
            ty,
            "Int64Scalar"
        )),
        "expected InputType impl"
    );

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
            errs.iter().any(|m| m.contains("cannot be combined")),
            "expected mutual-exclusion error, got: {errs:?}"
        );
        assert!(
            !errs.iter().any(|m| m.contains("both or neither")),
            "must not emit spurious pairing error alongside conflict, got: {errs:?}"
        );
    }

    let out_only = scalar(quote! {
        #[graphql(output_only)]
        struct RichText(String);
    });
    assert_eq!(
        collect_compile_errors(out_only.clone()),
        Vec::<String>::new()
    );
    assert!(
        !has_trait_impl(out_only.clone(), "InputType", |ty| is_type_ident(
            ty, "RichText"
        )),
        "output_only must omit InputType"
    );
    assert!(
        !has_trait_impl(out_only.clone(), "FromValue", |ty| is_type_ident(
            ty, "RichText"
        )),
        "output_only must omit FromValue"
    );
    assert!(has_trait_impl(out_only.clone(), "OutputType", |ty| {
        is_type_ident(ty, "RichText")
    }));
    assert!(has_trait_impl(out_only, "IntoValue", |ty| {
        is_type_ident(ty, "RichText")
    }));
}

#[test]
fn scalar_custom_and_inline_fns_state_machines() {
    let to_only_err = collect_compile_errors(scalar(quote! {
        #[graphql(to_value = to_v)]
        struct Wrapped(ThirdParty);
    }));
    assert!(
        to_only_err
            .iter()
            .any(|m| m.contains("needs `from_value` too")),
        "got: {to_only_err:?}"
    );

    let from_only_err = collect_compile_errors(scalar(quote! {
        #[graphql(from_value = from_v)]
        struct Wrapped(ThirdParty);
    }));
    assert!(
        from_only_err
            .iter()
            .any(|m| m.contains("needs `to_value` too")),
        "got: {from_only_err:?}"
    );

    let out_only_from_err = collect_compile_errors(scalar(quote! {
        #[graphql(output_only, to_value = to_v, from_value = from_v)]
        struct Wrapped(ThirdParty);
    }));
    assert!(
        out_only_from_err
            .iter()
            .any(|m| m.contains("`from_value` cannot be combined with `output_only`")),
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

    let custom_ok = scalar(quote! {
        #[graphql(custom)]
        struct MultiField { a: i32, b: i32 }
    });
    assert_eq!(
        collect_compile_errors(custom_ok.clone()),
        Vec::<String>::new()
    );
    assert!(count_ident(custom_ok.clone(), "CustomScalar") > 0);
    assert!(count_ident(custom_ok.clone(), "assert_custom_scalar_name") > 0);
    assert_eq!(count_ident(custom_ok, "scalar_impl"), 2);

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
    let (_dir, schema) = inline_schema(
        "scalar-custom-sdl",
        "scalar DateTime\ntype Query { now: DateTime }\n",
    );

    let errs = collect_compile_errors(scalar(quote! {
        #[graphql(custom, schema = #schema)]
        struct Stamp(Foreign);
    }));
    assert!(
        errs.iter().any(|m| m.contains("needs `#[graphql(name")),
        "expected a request for `name`, got: {errs:?}"
    );
    assert!(
        !errs.iter().any(|m| m.contains("schema has no type")),
        "must not check the Rust identifier against the SDL, got: {errs:?}"
    );

    let ok = scalar(quote! {
        #[graphql(custom, name = "DateTime", schema = #schema)]
        struct Stamp(Foreign);
    });
    assert!(
        collect_compile_errors(ok.clone()).is_empty(),
        "unexpected errors: {:?}",
        collect_compile_errors(ok)
    );
    assert!(count_ident(ok, "assert_custom_scalar_name") > 0);

    let missing = collect_compile_errors(scalar(quote! {
        #[graphql(custom, name = "Missing", schema = #schema)]
        struct Stamp(Foreign);
    }));
    assert!(
        missing
            .iter()
            .any(|m| m.contains("schema has no type `Missing`")),
        "got: {missing:?}"
    );

    let builtin = collect_compile_errors(scalar(quote! {
        #[graphql(custom, name = "ID")]
        struct Stamp(Foreign);
    }));
    assert!(
        builtin.iter().any(|m| m.contains("built-in scalar")),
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
            errs.iter().any(|m| m.contains("`schema` takes a path")),
            "{name}: expected invalid schema error, got: {errs:?}"
        );
        assert!(
            errs.iter().any(|m| m.contains("`schema` is given twice")),
            "{name}: expected duplicate schema error after invalid first `schema`, got: {errs:?}"
        );
        assert!(
            !errs
                .iter()
                .any(|m| m.contains("does/not/exist.graphql") || m.contains("cannot read")),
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

    let dir = TempDir::new("schema-attr-state");
    dir.write_file(
        "Cargo.toml",
        "[package]\nname = \"tmp\"\nversion = \"0.1.0\"\n\n[package.metadata.artemis]\nschema = \"app.graphql\"\n",
    );
    dir.write_file("app.graphql", "type Query { ok: Boolean! }\n");

    let mut crate_errors = crate::diag::Errors::default();
    let unset_loaded = super::attrs::load_schema_source_from(
        super::attrs::SchemaAttrState::Unset,
        Span::call_site(),
        Some(dir.path()),
        &mut crate_errors,
    );
    assert!(
        unset_loaded.schema.is_some() && crate_errors.is_empty(),
        "sanity check: Unset must load crate metadata schema"
    );

    let loaded = super::attrs::load_schema_source_from(
        state,
        Span::call_site(),
        Some(dir.path()),
        &mut errors,
    );
    let mut tracking = TokenStream::new();
    loaded.emit_tracking(&mut tracking);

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
            errs.iter().any(|m| m.contains("unknown rename rule")),
            "{name}: expected invalid rename_all error, got: {errs:?}"
        );
        assert!(
            errs.iter()
                .any(|m| m.contains("`rename_all` is given twice")),
            "{name}: expected duplicate rename_all error after invalid first `rename_all`, got: {errs:?}"
        );
    }
}

#[test]
fn interface_invalid_ty_does_not_emit_spurious_requires_or_miss_duplicate() {
    let bad_field_ty = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "id", ty = "123 not a type"))]
        enum Node { Book(Book) }
    }));
    assert!(!bad_field_ty.is_empty(), "expected type parse error");
    assert!(
        !bad_field_ty.iter().any(|m| m.contains("requires `ty =")),
        "invalid `ty` on field must not emit spurious `requires ty`, got: {bad_field_ty:?}"
    );

    let dup_field_ty = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "id", ty = "123 not a type", ty = "String"))]
        enum Node { Book(Book) }
    }));
    assert!(
        dup_field_ty
            .iter()
            .any(|m| m.contains("`ty` cannot be specified more than once")),
        "expected duplicate `ty` error on field after invalid first `ty`, got: {dup_field_ty:?}"
    );

    let bad_arg_ty = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "id", ty = "String", arg(name = "x", ty = "123 not a type")))]
        enum Node { Book(Book) }
    }));
    assert!(!bad_arg_ty.is_empty(), "expected arg type parse error");
    assert!(
        !bad_arg_ty.iter().any(|m| m.contains("requires `ty =")),
        "invalid `ty` on arg must not emit spurious `requires ty`, got: {bad_arg_ty:?}"
    );

    let dup_arg_ty = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "id", ty = "String", arg(name = "x", ty = "123 not a type", ty = "i32")))]
        enum Node { Book(Book) }
    }));
    assert!(
        dup_arg_ty
            .iter()
            .any(|m| m.contains("`ty` cannot be specified more than once")),
        "expected duplicate `ty` error on arg after invalid first `ty`, got: {dup_arg_ty:?}"
    );
}

#[test]
fn malformed_attr_values_are_skipped_without_cascading() {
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
        assert!(errs[0].starts_with(want), "`{attr}`: {errs:?}");
        assert!(
            errs[1].starts_with("unknown rename rule"),
            "`{attr}`: {errs:?}"
        );
    }

    let errs = collect_compile_errors(interface(quote! {
        #[graphql(field(name = "a", ty("i64"), desc = 1))]
        enum Node { Book(Book) }
    }));
    assert_eq!(errs, [equals, "expected string literal"]);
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
            errs.iter().any(|m| m.contains("expected string literal")),
            "{name}: expected the value error, got: {errs:?}"
        );
        assert!(
            errs.iter()
                .any(|m| m.contains("`rename_all` is given twice")),
            "{name}: expected duplicate rename_all error, got: {errs:?}"
        );
    }
}

#[test]
fn interface_invalid_arg_is_not_also_reported_as_missing() {
    let (_dir, schema) = inline_schema(
        "interface-invalid-arg",
        "type Query { node: Node }\ninterface Node { name(lang: String!): String! }\n",
    );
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

    assert!(!invalid.is_empty(), "expected arg type parse error");
    assert!(
        !invalid
            .iter()
            .any(|m| m.contains("missing from `field(...)`")),
        "an invalid `arg(...)` must not be reported as missing too, got: {invalid:?}"
    );
    assert!(
        missing
            .iter()
            .any(|m| m.contains("missing from `field(...)`")),
        "an absent required argument must still be reported, got: {missing:?}"
    );
}

// ---------------------------------------------------------------------------
// `#[derive(Representation)]`
// ---------------------------------------------------------------------------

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
    assert_eq!(collect_compile_errors(ok.clone()), Vec::<String>::new());
    assert!(has_trait_impl(ok.clone(), "FromRepresentation", |ty| {
        is_type_ident(ty, "VariantKey")
    }));
    assert!(!has_trait_impl(ok.clone(), "GraphQLType", |ty| {
        is_type_ident(ty, "VariantKey")
    }));
    assert!(count_ident(ok.clone(), "representation_deny_unknown_fields") > 0);
    assert!(count_ident(ok.clone(), "type_name") > 0);
    assert!(count_ident(ok.clone(), "default") > 0);
    // `rename_all = "snake_case"` and the explicit `name` pick the wire names.
    let literals = string_literals(ok.clone());
    for wire in ["internal_sku", "sku"] {
        assert!(literals.iter().any(|l| l == wire), "{wire}: {literals:?}");
    }
    assert!(
        !literals.iter().any(|l| l == "external_sku"),
        "{literals:?}"
    );
    // `crate = ::my_server` replaces every `::artemis_server` path.
    assert!(count_ident(ok.clone(), "my_server") > 0);
    assert_eq!(count_ident(ok, "artemis_server"), 0);

    // Invalid inputs still emit fallback `FromRepresentation` impl alongside errors.
    for (input, ty_name) in [
        (quote! { enum NotStruct { A } }, "NotStruct"),
        (quote! { struct Tuple(String); }, "Tuple"),
        (quote! { struct Generic<T> { id: T } }, "Generic"),
    ] {
        let out = representation(input);
        let errs = collect_compile_errors(out.clone());
        assert_ne!(errs, Vec::<String>::new());
        assert!(has_trait_impl(out, "FromRepresentation", |ty| {
            is_type_ident(ty, ty_name)
        }));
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
    let has = |needle: &str| dup_and_conflicts.iter().any(|m| m.contains(needle));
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
    assert_eq!(collect_compile_errors(single.clone()), Vec::<String>::new());
    let _: syn::File = syn::parse2(single.clone()).expect("valid Rust items");
    assert!(count_ident(single.clone(), "FromRepresentation") > 0);
    assert!(count_ident(single, "from_representation") > 0);

    let batch = crate::entity(
        quote!(ProductVariant, batch),
        quote! {
            async fn resolve_batch(#[rep] keys: Vec<VariantKey>) -> Vec<Value> {
                let _ = keys;
                Vec::new()
            }
        },
    );
    assert_eq!(collect_compile_errors(batch.clone()), Vec::<String>::new());
    let _: syn::File = syn::parse2(batch.clone()).expect("valid Rust items");
    assert!(count_ident(batch.clone(), "entity_batch_typed") > 0);
    assert!(string_literals(batch).iter().any(|l| l == "ProductVariant"));

    let key_fn = crate::entity_key(
        quote!(ProductVariant, loader = VariantLoader),
        quote! {
            fn to_key(#[rep] key: VariantKey) -> Option<String> {
                Some(key.sku)
            }
        },
    );
    assert_eq!(collect_compile_errors(key_fn.clone()), Vec::<String>::new());
    let _: syn::File = syn::parse2(key_fn.clone()).expect("valid Rust items");
    assert!(count_ident(key_fn.clone(), "entity_loader_try_with_key") > 0);
    assert!(count_ident(key_fn.clone(), "from_representation") > 0);
    assert!(count_ident(key_fn, "ok_or_else") > 0);

    let bad_query = collect_compile_errors(crate::query(
        quote!(),
        quote! { fn q(#[rep] key: VariantKey) -> i32 { 0 } },
    ));
    assert!(
        bad_query
            .iter()
            .any(|m| m.contains("only available in #[entity]")),
        "{bad_query:?}"
    );
}
