//! `#[derive(Scalar)]`.

use proc_macro2::{Delimiter, Literal, Spacing, Span, TokenStream};
use quote::{ToTokens, TokenStreamExt, quote};
use syn::spanned::Spanned;
use syn::{Expr, Fields, Ident, Item, ItemStruct, LitStr, Type};

use super::attrs::{
    Trait, check_dup, fallback, finish_errors, for_each_graphql_attr, load_schema_source,
    parse_schema_attr, reject_generics, report_unknown_attr, sdl_type, wrong_item,
};
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    DirectiveMask, Directives, MetaPath, emit_fed_imports_slice, emit_opt_str, extract_doc_comment,
    ident_name,
};
use crate::sdl::{Kind, SchemaSource};

// ---------------------------------------------------------------------------
// Explicit state machines for `#[derive(Scalar)]` attributes
// ---------------------------------------------------------------------------

/// Input accumulation state for scalar coercion attributes
/// (`serialize`, `parse`, `coercer`, `custom`).
enum CoercerInput {
    Unset,
    SerializeOnly(Box<Expr>, Span),
    ParseOnly(Box<Expr>, Span),
    SerializeAndParse {
        serialize: Box<Expr>,
        parse: Box<Expr>,
    },
    CoercerImpl(Box<Expr>),
    Custom,
    Conflict,
}

/// Attribute events fed into [`transition_coercer`].
enum CoercerEvent {
    Serialize(Box<Expr>, Span),
    Parse(Box<Expr>, Span),
    Coercer(Box<Expr>, Span),
    Custom(Span),
}

/// Pure transition function for scalar coercer attributes.
#[deny(clippy::wildcard_enum_match_arm)]
#[expect(clippy::too_many_lines)]
fn transition_coercer(
    state: CoercerInput,
    event: CoercerEvent,
    errors: &mut Errors,
) -> CoercerInput {
    match state {
        CoercerInput::Unset => match event {
            CoercerEvent::Serialize(expr, span) => CoercerInput::SerializeOnly(expr, span),
            CoercerEvent::Parse(expr, span) => CoercerInput::ParseOnly(expr, span),
            CoercerEvent::Coercer(expr, _) => CoercerInput::CoercerImpl(expr),
            CoercerEvent::Custom(_) => CoercerInput::Custom,
        },
        CoercerInput::SerializeOnly(serialize, ser_span) => match event {
            CoercerEvent::Serialize(_, span) => {
                errors.at(span, "`serialize` is given twice");
                CoercerInput::SerializeOnly(serialize, ser_span)
            }
            CoercerEvent::Parse(parse, _) => CoercerInput::SerializeAndParse { serialize, parse },
            CoercerEvent::Coercer(_, span) => {
                errors.at(
                    span,
                    "`coercer` cannot be combined with `serialize` or `parse`",
                );
                CoercerInput::Conflict
            }
            CoercerEvent::Custom(span) => {
                errors.at(
                    span,
                    "`custom` cannot be combined with `serialize` (implement `CustomScalar::coercer` instead)",
                );
                CoercerInput::Conflict
            }
        },
        CoercerInput::ParseOnly(parse, parse_span) => match event {
            CoercerEvent::Serialize(serialize, _) => {
                CoercerInput::SerializeAndParse { serialize, parse }
            }
            CoercerEvent::Parse(_, span) => {
                errors.at(span, "`parse` is given twice");
                CoercerInput::ParseOnly(parse, parse_span)
            }
            CoercerEvent::Coercer(_, span) => {
                errors.at(
                    span,
                    "`coercer` cannot be combined with `serialize` or `parse`",
                );
                CoercerInput::Conflict
            }
            CoercerEvent::Custom(span) => {
                errors.at(
                    span,
                    "`custom` cannot be combined with `parse` (implement `CustomScalar::coercer` instead)",
                );
                CoercerInput::Conflict
            }
        },
        CoercerInput::SerializeAndParse { serialize, parse } => match event {
            CoercerEvent::Serialize(_, span) => {
                errors.at(span, "`serialize` is given twice");
                CoercerInput::SerializeAndParse { serialize, parse }
            }
            CoercerEvent::Parse(_, span) => {
                errors.at(span, "`parse` is given twice");
                CoercerInput::SerializeAndParse { serialize, parse }
            }
            CoercerEvent::Coercer(_, span) => {
                errors.at(
                    span,
                    "`coercer` cannot be combined with `serialize` or `parse`",
                );
                CoercerInput::Conflict
            }
            CoercerEvent::Custom(span) => {
                errors.at(
                    span,
                    "`custom` cannot be combined with `serialize` or `parse` (implement `CustomScalar::coercer` instead)",
                );
                CoercerInput::Conflict
            }
        },
        CoercerInput::CoercerImpl(coercer) => match event {
            CoercerEvent::Serialize(_, span) => {
                errors.at(span, "`serialize` cannot be combined with `coercer`");
                CoercerInput::Conflict
            }
            CoercerEvent::Parse(_, span) => {
                errors.at(span, "`parse` cannot be combined with `coercer`");
                CoercerInput::Conflict
            }
            CoercerEvent::Coercer(_, span) => {
                errors.at(span, "`coercer` is given twice");
                CoercerInput::CoercerImpl(coercer)
            }
            CoercerEvent::Custom(span) => {
                errors.at(
                    span,
                    "`custom` cannot be combined with `coercer` (implement `CustomScalar::coercer` instead)",
                );
                CoercerInput::Conflict
            }
        },
        CoercerInput::Custom => match event {
            CoercerEvent::Serialize(_, span) => {
                errors.at(
                    span,
                    "`serialize` cannot be combined with `custom` (implement `CustomScalar::coercer` instead)",
                );
                CoercerInput::Custom
            }
            CoercerEvent::Parse(_, span) => {
                errors.at(
                    span,
                    "`parse` cannot be combined with `custom` (implement `CustomScalar::coercer` instead)",
                );
                CoercerInput::Custom
            }
            CoercerEvent::Coercer(_, span) => {
                errors.at(
                    span,
                    "`coercer` cannot be combined with `custom` (implement `CustomScalar::coercer` instead)",
                );
                CoercerInput::Custom
            }
            CoercerEvent::Custom(span) => {
                errors.at(span, "`custom` is given twice");
                CoercerInput::Custom
            }
        },
        CoercerInput::Conflict => match event {
            CoercerEvent::Serialize(_, _)
            | CoercerEvent::Parse(_, _)
            | CoercerEvent::Coercer(_, _) => CoercerInput::Conflict,
            CoercerEvent::Custom(span) => {
                errors.at(
                    span,
                    "`custom` cannot be combined with `coercer`, `serialize`, or `parse` (implement `CustomScalar::coercer` instead)",
                );
                CoercerInput::Conflict
            }
        },
    }
}

/// Resolved coercer configuration for `#[derive(Scalar)]`.
enum ScalarCoercer {
    Identity,
    Closures {
        serialize: Box<Expr>,
        parse: Box<Expr>,
    },
    CoercerImpl(Box<Expr>),
    CustomTrait,
}

/// Outcome of finalizing [`CoercerInput`].
enum CoercerOutcome {
    /// A valid coercer configuration.
    Resolved(ScalarCoercer),
    /// An invalid attribute combination, already reported to `errors`.
    Invalid,
}

impl CoercerOutcome {
    /// Whether the error fallback must still define `register_scalar` (so
    /// `.register(T::register_scalar)` call sites keep compiling): every
    /// configuration except the implicit identity coercer, and any invalid
    /// one (which names a coercion attribute).
    #[deny(clippy::wildcard_enum_match_arm)]
    fn fallback_has_register_scalar(&self) -> bool {
        match self {
            Self::Resolved(ScalarCoercer::Identity) => false,
            Self::Resolved(
                ScalarCoercer::Closures { .. }
                | ScalarCoercer::CoercerImpl(_)
                | ScalarCoercer::CustomTrait,
            )
            | Self::Invalid => true,
        }
    }
}

#[deny(clippy::wildcard_enum_match_arm)]
fn finalize_coercer(state: CoercerInput, errors: &mut Errors) -> CoercerOutcome {
    match state {
        CoercerInput::Unset => CoercerOutcome::Resolved(ScalarCoercer::Identity),
        CoercerInput::SerializeAndParse { serialize, parse } => {
            CoercerOutcome::Resolved(ScalarCoercer::Closures { serialize, parse })
        }
        CoercerInput::CoercerImpl(expr) => {
            CoercerOutcome::Resolved(ScalarCoercer::CoercerImpl(expr))
        }
        CoercerInput::Custom => CoercerOutcome::Resolved(ScalarCoercer::CustomTrait),
        CoercerInput::SerializeOnly(_, span) => {
            errors.at(span, "`serialize` needs `parse` too (both or neither)");
            CoercerOutcome::Invalid
        }
        CoercerInput::ParseOnly(_, span) => {
            errors.at(span, "`parse` needs `serialize` too (both or neither)");
            CoercerOutcome::Invalid
        }
        CoercerInput::Conflict => CoercerOutcome::Invalid,
    }
}

/// Input accumulation state for scalar value conversion attributes
/// (`to_value`, `from_value`, `custom`).
enum ValueConvInput {
    DefaultNewtype,
    ToValueOnly(Box<Expr>, Span),
    FromValueOnly(Box<Expr>, Span),
    ToAndFrom {
        to_value: Box<Expr>,
        from_value: Box<Expr>,
        from_span: Span,
    },
    Custom,
}

/// Attribute events fed into [`transition_value_conv`].
enum ValueConvEvent {
    ToValue(Box<Expr>, Span),
    FromValue(Box<Expr>, Span),
    Custom(Span),
}

/// Pure transition function for scalar value conversion attributes.
#[deny(clippy::wildcard_enum_match_arm)]
fn transition_value_conv(
    state: ValueConvInput,
    event: ValueConvEvent,
    errors: &mut Errors,
) -> ValueConvInput {
    match state {
        ValueConvInput::DefaultNewtype => match event {
            ValueConvEvent::ToValue(expr, span) => ValueConvInput::ToValueOnly(expr, span),
            ValueConvEvent::FromValue(expr, span) => ValueConvInput::FromValueOnly(expr, span),
            ValueConvEvent::Custom(_) => ValueConvInput::Custom,
        },
        ValueConvInput::ToValueOnly(to_value, to_span) => match event {
            ValueConvEvent::ToValue(_, span) => {
                errors.at(span, "`to_value` is given twice");
                ValueConvInput::ToValueOnly(to_value, to_span)
            }
            ValueConvEvent::FromValue(from_value, from_span) => ValueConvInput::ToAndFrom {
                to_value,
                from_value,
                from_span,
            },
            ValueConvEvent::Custom(span) => {
                errors.at(
                    span,
                    "`custom` cannot be combined with `to_value` (implement `CustomScalar::to_value` instead)",
                );
                ValueConvInput::Custom
            }
        },
        ValueConvInput::FromValueOnly(from_value, from_span) => match event {
            ValueConvEvent::ToValue(to_value, _) => ValueConvInput::ToAndFrom {
                to_value,
                from_value,
                from_span,
            },
            ValueConvEvent::FromValue(_, span) => {
                errors.at(span, "`from_value` is given twice");
                ValueConvInput::FromValueOnly(from_value, from_span)
            }
            ValueConvEvent::Custom(span) => {
                errors.at(
                    span,
                    "`custom` cannot be combined with `from_value` (implement `CustomScalar::from_scalar_value` instead)",
                );
                ValueConvInput::Custom
            }
        },
        ValueConvInput::ToAndFrom {
            to_value,
            from_value,
            from_span,
        } => match event {
            ValueConvEvent::ToValue(_, span) => {
                errors.at(span, "`to_value` is given twice");
                ValueConvInput::ToAndFrom {
                    to_value,
                    from_value,
                    from_span,
                }
            }
            ValueConvEvent::FromValue(_, span) => {
                errors.at(span, "`from_value` is given twice");
                ValueConvInput::ToAndFrom {
                    to_value,
                    from_value,
                    from_span,
                }
            }
            ValueConvEvent::Custom(span) => {
                errors.at(
                    span,
                    "`custom` cannot be combined with `to_value` or `from_value` (implement `CustomScalar` instead)",
                );
                ValueConvInput::Custom
            }
        },
        ValueConvInput::Custom => match event {
            ValueConvEvent::ToValue(_, span) => {
                errors.at(
                    span,
                    "`to_value` cannot be combined with `custom` (implement `CustomScalar::to_value` instead)",
                );
                ValueConvInput::Custom
            }
            ValueConvEvent::FromValue(_, span) => {
                errors.at(
                    span,
                    "`from_value` cannot be combined with `custom` (implement `CustomScalar::from_scalar_value` instead)",
                );
                ValueConvInput::Custom
            }
            // Duplicate `custom` is already reported by `transition_coercer`.
            ValueConvEvent::Custom(_) => ValueConvInput::Custom,
        },
    }
}

/// Resolved value conversion strategy for `#[derive(Scalar)]`.
enum ResolvedValueConv<'a> {
    Newtype {
        inner_ty: &'a Type,
        field_name: Option<&'a Ident>,
    },
    InlineFns {
        to_value: Box<Expr>,
        from_value: Option<Box<Expr>>,
    },
    CustomTrait,
}

#[deny(clippy::wildcard_enum_match_arm)]
fn finalize_value_conv<'a>(
    state: ValueConvInput,
    output_only: bool,
    fields: &'a Fields,
    struct_ident: &Ident,
    errors: &mut Errors,
) -> Option<ResolvedValueConv<'a>> {
    match state {
        ValueConvInput::DefaultNewtype => match fields {
            Fields::Unnamed(f) if f.unnamed.len() == 1 => Some(ResolvedValueConv::Newtype {
                inner_ty: &f.unnamed[0].ty,
                field_name: None,
            }),
            Fields::Named(f) if f.named.len() == 1 => Some(ResolvedValueConv::Newtype {
                inner_ty: &f.named[0].ty,
                field_name: f.named[0].ident.as_ref(),
            }),
            Fields::Unit => {
                errors.spanned(
                    struct_ident.to_token_stream(),
                    "`Scalar` wraps exactly one value: `struct Sku(String);` converts through `String`",
                );
                None
            }
            other @ (Fields::Unnamed(_) | Fields::Named(_)) => {
                errors.spanned(
                    other.to_token_stream(),
                    "`Scalar` wraps exactly one value: `struct Sku(String);` converts through `String`",
                );
                None
            }
        },
        ValueConvInput::ToValueOnly(to_value, to_span) => {
            if output_only {
                Some(ResolvedValueConv::InlineFns {
                    to_value,
                    from_value: None,
                })
            } else {
                errors.at(
                    to_span,
                    "`to_value` needs `from_value` too (or mark the scalar `output_only`)",
                );
                None
            }
        }
        ValueConvInput::FromValueOnly(_, from_span) => {
            if output_only {
                errors.at(
                    from_span,
                    "`from_value` cannot be combined with `output_only`",
                );
            } else {
                errors.at(from_span, "`from_value` needs `to_value` too");
            }
            None
        }
        ValueConvInput::ToAndFrom {
            to_value,
            from_value,
            from_span,
        } => {
            if output_only {
                errors.at(
                    from_span,
                    "`from_value` cannot be combined with `output_only`",
                );
                None
            } else {
                Some(ResolvedValueConv::InlineFns {
                    to_value,
                    from_value: Some(from_value),
                })
            }
        }
        ValueConvInput::Custom => Some(ResolvedValueConv::CustomTrait),
    }
}

// ---------------------------------------------------------------------------
// Scalar derive entry point
// ---------------------------------------------------------------------------

/// `#[derive(Scalar)]`.
#[expect(clippy::too_many_lines)]
pub(crate) fn scalar(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[
        Trait::FromValue,
        Trait::IntoValue,
        Trait::AsFieldValue,
        Trait::TakeFieldValue,
        Trait::GraphQLType,
        Trait::InputType,
        Trait::OutputType,
    ];
    const CONTAINER_ALLOWED: &[&str] = &[
        "name",
        "schema",
        "crate",
        "serialize",
        "parse",
        "coercer",
        "output_only",
        "custom",
        "to_value",
        "from_value",
        "specified_by",
        "inaccessible",
        "tag",
        "directive",
    ];

    let mut errors = Errors::default();
    let s: ItemStruct = match syn::parse2::<ItemStruct>(item.clone()) {
        Ok(s) => s,
        Err(_) => match syn::parse2::<Item>(item) {
            Ok(Item::Struct(s)) => s,
            Ok(other) => {
                return wrong_item(
                    &other,
                    "`Scalar` can only be derived for structs: `struct Sku(String);`",
                    FALLBACK_TRAITS,
                );
            }
            Err(e) => return e.to_compile_error(),
        },
    };
    reject_generics(&s.generics, "Scalar", &mut errors);

    let mut name_override: Option<(String, Span)> = None;
    let mut schema_source: Option<SchemaSource> = None;
    let mut crate_override: Option<Type> = None;
    let mut output_only = false;
    let mut coercer_input = CoercerInput::Unset;
    let mut value_conv_input = ValueConvInput::DefaultNewtype;
    let mut directives = Directives::default();

    for_each_graphql_attr(&s.attrs, &mut errors, |meta, errors| {
        if meta.path.is_ident("name") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(name_override.is_some(), meta.path.span(), "name", errors) {
                name_override = Some((s.value(), s.span()));
            }
        } else if meta.path.is_ident("schema") {
            let parsed = parse_schema_attr(meta, errors);
            if !check_dup(schema_source.is_some(), meta.path.span(), "schema", errors) {
                schema_source = parsed;
            }
        } else if meta.path.is_ident("crate") {
            let ty: Type = meta.value()?.parse()?;
            if !check_dup(crate_override.is_some(), meta.path.span(), "crate", errors) {
                crate_override = Some(ty);
            }
        } else if meta.path.is_ident("serialize") {
            let expr: Expr = meta.value()?.parse()?;
            let span = meta.path.span();
            let prev = std::mem::replace(&mut coercer_input, CoercerInput::Unset);
            coercer_input =
                transition_coercer(prev, CoercerEvent::Serialize(Box::new(expr), span), errors);
        } else if meta.path.is_ident("parse") {
            let expr: Expr = meta.value()?.parse()?;
            let span = meta.path.span();
            let prev = std::mem::replace(&mut coercer_input, CoercerInput::Unset);
            coercer_input =
                transition_coercer(prev, CoercerEvent::Parse(Box::new(expr), span), errors);
        } else if meta.path.is_ident("coercer") {
            let expr: Expr = meta.value()?.parse()?;
            let span = meta.path.span();
            let prev = std::mem::replace(&mut coercer_input, CoercerInput::Unset);
            coercer_input =
                transition_coercer(prev, CoercerEvent::Coercer(Box::new(expr), span), errors);
        } else if meta.path.is_ident("output_only") {
            if !check_dup(output_only, meta.path.span(), "output_only", errors) {
                output_only = true;
            }
        } else if meta.path.is_ident("custom") {
            let span = meta.path.span();
            let prev_c = std::mem::replace(&mut coercer_input, CoercerInput::Unset);
            coercer_input = transition_coercer(prev_c, CoercerEvent::Custom(span), errors);
            let prev_v = std::mem::replace(&mut value_conv_input, ValueConvInput::DefaultNewtype);
            value_conv_input = transition_value_conv(prev_v, ValueConvEvent::Custom(span), errors);
        } else if meta.path.is_ident("to_value") {
            let expr: Expr = meta.value()?.parse()?;
            let span = meta.path.span();
            let prev = std::mem::replace(&mut value_conv_input, ValueConvInput::DefaultNewtype);
            value_conv_input =
                transition_value_conv(prev, ValueConvEvent::ToValue(Box::new(expr), span), errors);
        } else if meta.path.is_ident("from_value") {
            let expr: Expr = meta.value()?.parse()?;
            let span = meta.path.span();
            let prev = std::mem::replace(&mut value_conv_input, ValueConvInput::DefaultNewtype);
            value_conv_input = transition_value_conv(
                prev,
                ValueConvEvent::FromValue(Box::new(expr), span),
                errors,
            );
        } else if directives.try_parse_meta_masked(meta, DirectiveMask::SCALAR)? {
            // handled
        } else {
            report_unknown_attr(meta, "#[graphql] on a scalar", CONTAINER_ALLOWED, errors);
        }
        Ok(())
    });

    let krate = crate_override
        .as_ref()
        .map_or(CratePath::Default, CratePath::Custom);
    let is_custom = matches!(value_conv_input, ValueConvInput::Custom);
    let attr_name_override = name_override.as_ref().map(|(n, _)| n.clone());
    let (type_name, name_span) =
        name_override.unwrap_or_else(|| (ident_name(&s.ident), s.ident.span()));
    let container_desc = extract_doc_comment(&s.attrs);

    let value_conv = finalize_value_conv(
        value_conv_input,
        output_only,
        &s.fields,
        &s.ident,
        &mut errors,
    );
    let coercer_outcome = finalize_coercer(coercer_input, &mut errors);

    // For `#[graphql(custom)]` without an explicit `name = "..."`, the scalar's
    // GraphQL name comes from `<Self as CustomScalar>::NAME` and is checked via
    // a compile-time `const` assertion.
    let name_is_known = !is_custom || attr_name_override.is_some();
    let is_builtin = name_is_known && crate::sdl::SchemaIndex::is_builtin_scalar(&type_name);
    if is_builtin {
        errors.at(
            name_span,
            format!("`{type_name}` is a built-in scalar; its coercion cannot be replaced"),
        );
    }

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    if !is_builtin && let Some(schema) = &loaded.schema {
        if name_is_known {
            sdl_type(
                schema,
                &type_name,
                name_span,
                Kind::Scalar,
                "Scalar",
                &mut errors,
            );
        } else {
            // The derive cannot read `CustomScalar::NAME`, so checking the Rust
            // identifier against the SDL would report the wrong type.
            errors.at(
                name_span,
                "a `#[graphql(custom)]` scalar checked against an SDL schema needs \
                 `#[graphql(name = \"...\")]` (matching `CustomScalar::NAME`): the derive \
                 cannot read the trait constant",
            );
        }
    }

    let emit_register_fallback = coercer_outcome.fallback_has_register_scalar();
    let error_fallback = |errors: &Errors| {
        finish_errors(
            errors,
            scalar_fallback(krate, &s, emit_register_fallback, output_only),
        )
    };
    if !errors.is_empty() {
        return error_fallback(&errors);
    }
    // `None` / `Invalid` are only produced after reporting an error, so this
    // `else` is unreachable in practice; it still recovers with the fallback.
    let (Some(value_conv), CoercerOutcome::Resolved(coercer)) = (value_conv, coercer_outcome)
    else {
        return error_fallback(&errors);
    };

    let ident = &s.ident;
    let vis = &s.vis;
    let meta = MetaPath::ServerSchema(krate);
    let mut fed_imports = Vec::new();
    directives.collect_fed_imports(&mut fed_imports);
    let tracking = lazy(|out| loaded.emit_tracking(out));

    let value_impls = lazy(|out| emit_value_impls(ident, krate, &value_conv, output_only, out));
    let graphql_type_impl = lazy(|out| {
        emit_graphql_type_impl(
            ident,
            krate,
            meta,
            &type_name,
            attr_name_override.as_deref(),
            &coercer,
            container_desc.as_deref(),
            &directives,
            &fed_imports,
            out,
        );
    });
    let register = lazy(|out| emit_register_scalar(ident, vis, krate, &type_name, &coercer, out));
    let input_type_impl = lazy(|out| {
        if !output_only {
            out.extend(quote! {
                #[automatically_derived]
                impl #meta::InputType for #ident {}
            });
        }
    });

    quote! {
        #value_impls
        #graphql_type_impl
        #input_type_impl
        #[automatically_derived]
        impl #meta::OutputType for #ident {}
        #register
        #tracking
    }
}

#[expect(clippy::too_many_lines)]
fn emit_value_impls(
    ident: &Ident,
    krate: CratePath<'_>,
    value_conv: &ResolvedValueConv<'_>,
    output_only: bool,
    out: &mut TokenStream,
) {
    match value_conv {
        ResolvedValueConv::Newtype {
            inner_ty,
            field_name,
        } => {
            let access = lazy(|out| match field_name {
                None => out.append(Literal::usize_unsuffixed(0)),
                Some(id) => id.to_tokens(out),
            });
            let wrap = lazy(|out| {
                let cs = Span::call_site();
                match field_name {
                    None => emit::ident(out, "Self", cs),
                    Some(id) => {
                        emit::punct(out, '|', Spacing::Alone, cs);
                        emit::ident(out, "__artemis_inner", cs);
                        emit::punct(out, '|', Spacing::Alone, cs);
                        emit::ident(out, "Self", cs);
                        emit::group(out, Delimiter::Brace, cs, |g| {
                            id.to_tokens(g);
                            emit::punct(g, ':', Spacing::Alone, cs);
                            emit::ident(g, "__artemis_inner", cs);
                        });
                    }
                }
            });
            let from_impl = lazy(|f| {
                if !output_only {
                    f.extend(quote! {
                        #[automatically_derived]
                        impl #krate::FromValue for #ident {
                            #[inline]
                            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                                <#inner_ty as #krate::FromValue>::from_value(__artemis_value).map(#wrap)
                            }

                            #[inline]
                            fn from_object_field(__artemis_field: #krate::ObjectField<'_>) -> ::core::result::Result<Self, #krate::Error> {
                                <#inner_ty as #krate::FromValue>::from_object_field(__artemis_field).map(#wrap)
                            }

                            #[inline]
                            fn absent() -> ::core::option::Option<Self> {
                                <#inner_ty as #krate::FromValue>::absent().map(#wrap)
                            }
                        }
                    });
                }
            });
            out.extend(quote! {
                #from_impl
                #[automatically_derived]
                impl #krate::IntoValue for #ident {
                    #[inline]
                    fn into_value(self) -> #krate::Value {
                        <#inner_ty as #krate::IntoValue>::into_value(self.#access)
                    }
                }
                #[automatically_derived]
                impl #krate::AsFieldValue for #ident {
                    #[inline]
                    fn as_field_value(&self) -> #krate::ObjectField<'_> {
                        use #krate::__private::{FieldTier1 as _, FieldTier2 as _};
                        #krate::__private::Field1::new(&self.#access).__artemis_field()
                    }
                }
                #[automatically_derived]
                impl #krate::TakeFieldValue for #ident {
                    #[inline]
                    fn take_field_value(&mut self) -> #krate::Value {
                        use #krate::__private::{TakeTier1 as _, TakeTier2 as _, TakeTier3 as _};
                        #krate::__private::Take1::new(&mut self.#access).__artemis_take()
                    }
                }
            });
        }
        ResolvedValueConv::InlineFns {
            to_value,
            from_value,
        } => {
            let from_impl = lazy(|f| {
                if let Some(from_fn) = from_value.as_ref() {
                    f.extend(quote! {
                        #[automatically_derived]
                        impl #krate::FromValue for #ident {
                            #[inline]
                            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                                (#from_fn)(__artemis_value)
                            }
                        }
                    });
                }
            });
            out.extend(quote! {
                #from_impl
                #[automatically_derived]
                impl #krate::IntoValue for #ident {
                    #[inline]
                    fn into_value(self) -> #krate::Value {
                        (#to_value)(&self)
                    }
                }
                #[automatically_derived]
                impl #krate::AsFieldValue for #ident {
                    #[inline]
                    fn as_field_value(&self) -> #krate::ObjectField<'_> {
                        #krate::ObjectField::Owned((#to_value)(self))
                    }
                }
                #[automatically_derived]
                impl #krate::TakeFieldValue for #ident {
                    #[inline]
                    fn take_field_value(&mut self) -> #krate::Value {
                        (#to_value)(self)
                    }
                }
            });
        }
        ResolvedValueConv::CustomTrait => {
            let from_impl = lazy(|f| {
                if !output_only {
                    f.extend(quote! {
                        #[automatically_derived]
                        impl #krate::FromValue for #ident {
                            #[inline]
                            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                                <Self as #krate::CustomScalar>::from_scalar_value(__artemis_value)
                            }
                        }
                    });
                }
            });
            out.extend(quote! {
                #from_impl
                #[automatically_derived]
                impl #krate::IntoValue for #ident {
                    #[inline]
                    fn into_value(self) -> #krate::Value {
                        <Self as #krate::CustomScalar>::into_value_owned(self)
                    }
                }
                #[automatically_derived]
                impl #krate::AsFieldValue for #ident {
                    #[inline]
                    fn as_field_value(&self) -> #krate::ObjectField<'_> {
                        #krate::ObjectField::Owned(<Self as #krate::CustomScalar>::to_value(self))
                    }
                }
                #[automatically_derived]
                impl #krate::TakeFieldValue for #ident {
                    #[inline]
                    fn take_field_value(&mut self) -> #krate::Value {
                        <Self as #krate::CustomScalar>::to_value(self)
                    }
                }
            });
        }
    }
}

#[expect(clippy::too_many_arguments, clippy::too_many_lines)]
#[deny(clippy::wildcard_enum_match_arm)]
fn emit_graphql_type_impl(
    ident: &Ident,
    krate: CratePath<'_>,
    meta: MetaPath<'_>,
    type_name: &str,
    attr_name_override: Option<&str>,
    coercer: &ScalarCoercer,
    container_desc: Option<&str>,
    directives: &Directives,
    fed_imports: &[&'static str],
    out: &mut TokenStream,
) {
    let is_custom = matches!(coercer, ScalarCoercer::CustomTrait);
    let name = lazy(|n| {
        let cs = Span::call_site();
        if is_custom {
            emit::punct(n, '<', Spacing::Alone, cs);
            emit::ident(n, "Self", cs);
            emit::ident(n, "as", cs);
            krate.emit(n, cs);
            emit::colon2(n, cs);
            emit::ident(n, "CustomScalar", cs);
            emit::punct(n, '>', Spacing::Alone, cs);
            emit::colon2(n, cs);
            emit::ident(n, "NAME", cs);
        } else {
            emit::str_lit(n, type_name, cs);
        }
    });
    let prelude = lazy(|p| {
        if is_custom {
            let attr_name_opt = lazy(|o| emit_opt_str(attr_name_override, o));
            p.extend(quote! {
                const _: () = #krate::__private::assert_custom_scalar_name(
                    <#ident as #krate::CustomScalar>::NAME,
                    #attr_name_opt,
                );
            });
        }
    });
    let register_scalar_call = lazy(|r| {
        let cs = Span::call_site();
        let is_plain =
            container_desc.is_none() && directives.items.is_empty() && fed_imports.is_empty();
        emit::ident(r, "__artemis_registry", cs);
        emit::punct(r, '.', Spacing::Alone, cs);
        emit::ident(
            r,
            if is_plain {
                "__register_plain_scalar_ast"
            } else {
                "__register_scalar_ast"
            },
            cs,
        );
        emit::group(r, Delimiter::Parenthesis, cs, |a| {
            name.to_tokens(a);
            if !is_plain {
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_opt_str(container_desc, a);
                emit::punct(a, ',', Spacing::Alone, cs);
                directives.emit_ast_vec(meta, a);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_fed_imports_slice(fed_imports, a);
            }
        });
        emit::punct(r, ';', Spacing::Alone, cs);
    });
    let register_coercer = lazy(|c| match coercer {
        ScalarCoercer::CustomTrait => {
            c.extend(quote! {
                __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                    __artemis_builder.scalar_impl(
                        <Self as #krate::CustomScalar>::NAME,
                        <Self as #krate::CustomScalar>::coercer(),
                    )
                });
            });
        }
        ScalarCoercer::Closures {
            serialize: ser,
            parse: par,
        } => {
            c.extend(quote! {
                __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                    __artemis_builder.scalar(#type_name, #ser, #par)
                });
            });
        }
        ScalarCoercer::CoercerImpl(expr) => {
            c.extend(quote! {
                __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                    __artemis_builder.scalar_impl(#type_name, #expr)
                });
            });
        }
        ScalarCoercer::Identity => {
            c.extend(quote! {
                __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                    __artemis_builder.scalar_impl(#type_name, #krate::__private::IdentityScalarCoercer)
                });
            });
        }
    });
    out.extend(quote! {
        #prelude
        #[automatically_derived]
        impl #meta::GraphQLType for #ident {
            const SDL_TYPE_NAME: ::core::option::Option<&'static str> =
                ::core::option::Option::Some(#name);
            const __IS_NAMED_NON_NULL: bool = true;

            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                if !__artemis_registry.begin_type(#name) {
                    return;
                }
                #register_scalar_call
                #register_coercer
            }
        }
    });
}

fn emit_register_scalar(
    ident: &Ident,
    vis: &syn::Visibility,
    krate: CratePath<'_>,
    type_name: &str,
    coercer: &ScalarCoercer,
    out: &mut TokenStream,
) {
    match coercer {
        ScalarCoercer::Identity => {}
        ScalarCoercer::Closures {
            serialize: ser,
            parse: par,
        } => {
            let name = LitStr::new(type_name, Span::call_site());
            let doc = format!(
                "Registers the `{type_name}` scalar's coercion (`serialize` / `parse`) on a `ServerBuilder`: pass it to `ServerBuilder::register`.",
            );
            out.extend(quote! {
                #[automatically_derived]
                impl #ident {
                    #[doc = #doc]
                    #vis fn register_scalar(__artemis_builder: #krate::ServerBuilder) -> #krate::ServerBuilder {
                        __artemis_builder.scalar(#name, #ser, #par)
                    }
                }
            });
        }
        ScalarCoercer::CoercerImpl(expr) => {
            let name = LitStr::new(type_name, Span::call_site());
            let doc = format!(
                "Registers the `{type_name}` scalar's `ScalarCoercer` on a `ServerBuilder`: pass it to `ServerBuilder::register`.",
            );
            out.extend(quote! {
                #[automatically_derived]
                impl #ident {
                    #[doc = #doc]
                    #vis fn register_scalar(__artemis_builder: #krate::ServerBuilder) -> #krate::ServerBuilder {
                        __artemis_builder.scalar_impl(#name, #expr)
                    }
                }
            });
        }
        ScalarCoercer::CustomTrait => {
            let doc = "Registers this `CustomScalar`'s `ScalarCoercer` on a `ServerBuilder`: pass it to `ServerBuilder::register`.";
            out.extend(quote! {
                #[automatically_derived]
                impl #ident {
                    #[doc = #doc]
                    #vis fn register_scalar(__artemis_builder: #krate::ServerBuilder) -> #krate::ServerBuilder {
                        __artemis_builder.scalar_impl(
                            <Self as #krate::CustomScalar>::NAME,
                            <Self as #krate::CustomScalar>::coercer(),
                        )
                    }
                }
            });
        }
    }
}

/// The fallback of `#[derive(Scalar)]`: the conversion & metadata traits, plus
/// `register_scalar` when a coercer attribute was given.
fn scalar_fallback(
    krate: CratePath<'_>,
    s: &ItemStruct,
    has_coercer: bool,
    output_only: bool,
) -> TokenStream {
    const ALL_TRAITS: &[Trait] = &[
        Trait::FromValue,
        Trait::IntoValue,
        Trait::AsFieldValue,
        Trait::TakeFieldValue,
        Trait::GraphQLType,
        Trait::InputType,
        Trait::OutputType,
    ];
    const OUTPUT_ONLY_TRAITS: &[Trait] = &[
        Trait::IntoValue,
        Trait::AsFieldValue,
        Trait::TakeFieldValue,
        Trait::GraphQLType,
        Trait::OutputType,
    ];
    let traits = if output_only {
        OUTPUT_ONLY_TRAITS
    } else {
        ALL_TRAITS
    };
    let ident = &s.ident;
    let impls = fallback(krate, ident, &s.generics, traits);
    if !has_coercer {
        return impls;
    }
    let vis = &s.vis;
    let (impl_generics, ty_generics, where_clause) = s.generics.split_for_impl();
    quote! {
        #impls
        #[automatically_derived]
        impl #impl_generics #ident #ty_generics #where_clause {
            #[allow(missing_docs)]
            #vis fn register_scalar(__artemis_builder: #krate::ServerBuilder) -> #krate::ServerBuilder {
                __artemis_builder
            }
        }
    }
}
