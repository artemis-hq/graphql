//! `#[derive(Scalar)]`.

use proc_macro2::{Delimiter, Literal, Spacing, Span, TokenStream};
use quote::{ToTokens, TokenStreamExt, quote};
use syn::spanned::Spanned;
use syn::{Expr, Fields, Ident, Item, ItemStruct, LitStr, Type};

use super::attrs::{
    SchemaAttrState, Trait, check_dup, fallback, finish_errors, for_each_graphql_attr,
    load_schema_source, parse_schema_attr_into, reject_generics, report_unknown_attr, sdl_type,
    wrong_item,
};
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    DirectiveMask, Directives, MetaPath, emit_opt_desc, extract_doc_comment, ident_name,
};
use crate::sdl::Kind;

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

const ERR_COERCER_SER_PARSE: &str = "`coercer` cannot be combined with `serialize` or `parse`";

fn coercer_err(errors: &mut Errors, span: Span, msg: &str, next: CoercerInput) -> CoercerInput {
    errors.at(span, msg);
    next
}

fn custom_err(errors: &mut Errors, span: Span, what: &str, next: CoercerInput) -> CoercerInput {
    errors.at(
        span,
        format!("{what} (implement `CustomScalar::coercer` instead)"),
    );
    next
}

#[deny(clippy::wildcard_enum_match_arm)]
fn transition_coercer_from_custom(event: &CoercerEvent, errors: &mut Errors) -> CoercerInput {
    match *event {
        CoercerEvent::Serialize(_, s) => custom_err(
            errors,
            s,
            "`serialize` cannot be combined with `custom`",
            CoercerInput::Custom,
        ),
        CoercerEvent::Parse(_, s) => custom_err(
            errors,
            s,
            "`parse` cannot be combined with `custom`",
            CoercerInput::Custom,
        ),
        CoercerEvent::Coercer(_, s) => custom_err(
            errors,
            s,
            "`coercer` cannot be combined with `custom`",
            CoercerInput::Custom,
        ),
        CoercerEvent::Custom(s) => {
            coercer_err(errors, s, "`custom` is given twice", CoercerInput::Custom)
        }
    }
}

/// Pure transition function for scalar coercer attributes.
#[deny(clippy::wildcard_enum_match_arm)]
fn transition_coercer(
    state: CoercerInput,
    event: CoercerEvent,
    errors: &mut Errors,
) -> CoercerInput {
    use CoercerEvent as E;
    use CoercerInput as S;
    match state {
        S::Unset => match event {
            E::Serialize(expr, span) => S::SerializeOnly(expr, span),
            E::Parse(expr, span) => S::ParseOnly(expr, span),
            E::Coercer(expr, _) => S::CoercerImpl(expr),
            E::Custom(_) => S::Custom,
        },
        S::SerializeOnly(ser, ser_span) => match event {
            E::Serialize(_, s) => coercer_err(
                errors,
                s,
                "`serialize` is given twice",
                S::SerializeOnly(ser, ser_span),
            ),
            E::Parse(parse, _) => S::SerializeAndParse {
                serialize: ser,
                parse,
            },
            E::Coercer(_, s) => coercer_err(errors, s, ERR_COERCER_SER_PARSE, S::Conflict),
            E::Custom(s) => custom_err(
                errors,
                s,
                "`custom` cannot be combined with `serialize`",
                S::Conflict,
            ),
        },
        S::ParseOnly(parse, parse_span) => match event {
            E::Serialize(serialize, _) => S::SerializeAndParse { serialize, parse },
            E::Parse(_, s) => coercer_err(
                errors,
                s,
                "`parse` is given twice",
                S::ParseOnly(parse, parse_span),
            ),
            E::Coercer(_, s) => coercer_err(errors, s, ERR_COERCER_SER_PARSE, S::Conflict),
            E::Custom(s) => custom_err(
                errors,
                s,
                "`custom` cannot be combined with `parse`",
                S::Conflict,
            ),
        },
        S::SerializeAndParse { serialize, parse } => match event {
            E::Serialize(_, s) => coercer_err(
                errors,
                s,
                "`serialize` is given twice",
                S::SerializeAndParse { serialize, parse },
            ),
            E::Parse(_, s) => coercer_err(
                errors,
                s,
                "`parse` is given twice",
                S::SerializeAndParse { serialize, parse },
            ),
            E::Coercer(_, s) => coercer_err(errors, s, ERR_COERCER_SER_PARSE, S::Conflict),
            E::Custom(s) => custom_err(
                errors,
                s,
                "`custom` cannot be combined with `serialize` or `parse`",
                S::Conflict,
            ),
        },
        S::CoercerImpl(c) => match event {
            E::Serialize(_, s) => coercer_err(
                errors,
                s,
                "`serialize` cannot be combined with `coercer`",
                S::Conflict,
            ),
            E::Parse(_, s) => coercer_err(
                errors,
                s,
                "`parse` cannot be combined with `coercer`",
                S::Conflict,
            ),
            E::Coercer(_, s) => {
                coercer_err(errors, s, "`coercer` is given twice", S::CoercerImpl(c))
            }
            E::Custom(s) => custom_err(
                errors,
                s,
                "`custom` cannot be combined with `coercer`",
                S::Conflict,
            ),
        },
        S::Custom => transition_coercer_from_custom(&event, errors),
        S::Conflict => match event {
            E::Serialize(_, _) | E::Parse(_, _) | E::Coercer(_, _) => S::Conflict,
            E::Custom(s) => custom_err(
                errors,
                s,
                "`custom` cannot be combined with `coercer`, `serialize`, or `parse`",
                S::Conflict,
            ),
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
// Attribute parsing
// ---------------------------------------------------------------------------

struct ScalarAttrs {
    name_override: Option<(String, Span)>,
    schema_source: SchemaAttrState,
    crate_override: Option<Type>,
    output_only: bool,
    coercer_input: CoercerInput,
    value_conv_input: ValueConvInput,
    directives: Directives,
}

impl ScalarAttrs {
    fn on_coercer(&mut self, event: CoercerEvent, errors: &mut Errors) {
        let prev = std::mem::replace(&mut self.coercer_input, CoercerInput::Unset);
        self.coercer_input = transition_coercer(prev, event, errors);
    }

    fn on_value_conv(&mut self, event: ValueConvEvent, errors: &mut Errors) {
        let prev = std::mem::replace(&mut self.value_conv_input, ValueConvInput::DefaultNewtype);
        self.value_conv_input = transition_value_conv(prev, event, errors);
    }
}

fn parse_scalar_attrs(attrs: &[syn::Attribute], errors: &mut Errors) -> ScalarAttrs {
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

    let mut out = ScalarAttrs {
        name_override: None,
        schema_source: SchemaAttrState::Unset,
        crate_override: None,
        output_only: false,
        coercer_input: CoercerInput::Unset,
        value_conv_input: ValueConvInput::DefaultNewtype,
        directives: Directives::default(),
    };

    for_each_graphql_attr(attrs, errors, |meta, errors| {
        let span = meta.path.span();
        if meta.path.is_ident("name") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(out.name_override.is_some(), span, "name", errors) {
                out.name_override = Some((s.value(), s.span()));
            }
        } else if meta.path.is_ident("schema") {
            parse_schema_attr_into(&mut out.schema_source, meta, errors);
        } else if meta.path.is_ident("crate") {
            let ty: Type = meta.value()?.parse()?;
            if !check_dup(out.crate_override.is_some(), span, "crate", errors) {
                out.crate_override = Some(ty);
            }
        } else if meta.path.is_ident("serialize") {
            let expr: Expr = meta.value()?.parse()?;
            out.on_coercer(CoercerEvent::Serialize(Box::new(expr), span), errors);
        } else if meta.path.is_ident("parse") {
            let expr: Expr = meta.value()?.parse()?;
            out.on_coercer(CoercerEvent::Parse(Box::new(expr), span), errors);
        } else if meta.path.is_ident("coercer") {
            let expr: Expr = meta.value()?.parse()?;
            out.on_coercer(CoercerEvent::Coercer(Box::new(expr), span), errors);
        } else if meta.path.is_ident("output_only") {
            if !check_dup(out.output_only, span, "output_only", errors) {
                out.output_only = true;
            }
        } else if meta.path.is_ident("custom") {
            out.on_coercer(CoercerEvent::Custom(span), errors);
            out.on_value_conv(ValueConvEvent::Custom(span), errors);
        } else if meta.path.is_ident("to_value") {
            let expr: Expr = meta.value()?.parse()?;
            out.on_value_conv(ValueConvEvent::ToValue(Box::new(expr), span), errors);
        } else if meta.path.is_ident("from_value") {
            let expr: Expr = meta.value()?.parse()?;
            out.on_value_conv(ValueConvEvent::FromValue(Box::new(expr), span), errors);
        } else if out
            .directives
            .try_parse_meta_masked(meta, DirectiveMask::SCALAR)?
        {
            // handled
        } else {
            report_unknown_attr(meta, "#[graphql] on a scalar", CONTAINER_ALLOWED, errors);
        }
        Ok(())
    });

    out
}

fn check_scalar_sdl(
    schema_source: SchemaAttrState,
    type_name: &str,
    name_span: Span,
    name_is_known: bool,
    errors: &mut Errors,
) -> crate::sdl::Loaded {
    let is_builtin = name_is_known && crate::sdl::SchemaIndex::is_builtin_scalar(type_name);
    if is_builtin {
        errors.at(
            name_span,
            format!("`{type_name}` is a built-in scalar; its coercion cannot be replaced"),
        );
    }
    let loaded = load_schema_source(schema_source, name_span, errors);
    if !is_builtin && let Some(schema) = &loaded.schema {
        if name_is_known {
            sdl_type(schema, type_name, name_span, Kind::Scalar, "Scalar", errors);
        } else {
            errors.at(
                name_span,
                "a `#[graphql(custom)]` scalar checked against an SDL schema needs \
                 `#[graphql(name = \"...\")]` (matching `CustomScalar::NAME`): the derive \
                 cannot read the trait constant",
            );
        }
    }
    loaded
}

// ---------------------------------------------------------------------------
// Scalar derive entry point
// ---------------------------------------------------------------------------

/// `#[derive(Scalar)]`.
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

    let mut errors = Errors::default();
    let s: ItemStruct = match syn::parse2::<Item>(item) {
        Ok(Item::Struct(s)) => s,
        Ok(other) => {
            return wrong_item(
                &other,
                "`Scalar` can only be derived for structs: `struct Sku(String);`",
                FALLBACK_TRAITS,
            );
        }
        Err(e) => return e.to_compile_error(),
    };
    reject_generics(&s.generics, "Scalar", &mut errors);

    let parsed = parse_scalar_attrs(&s.attrs, &mut errors);
    let krate = parsed
        .crate_override
        .as_ref()
        .map_or(CratePath::Default, CratePath::Custom);
    let is_custom = matches!(parsed.value_conv_input, ValueConvInput::Custom);
    let attr_name_override = parsed.name_override.as_ref().map(|(n, _)| n.clone());
    let (type_name, name_span) = parsed
        .name_override
        .unwrap_or_else(|| (ident_name(&s.ident), s.ident.span()));
    let container_desc = extract_doc_comment(&s.attrs);

    let value_conv = finalize_value_conv(
        parsed.value_conv_input,
        parsed.output_only,
        &s.fields,
        &s.ident,
        &mut errors,
    );
    let coercer_outcome = finalize_coercer(parsed.coercer_input, &mut errors);

    let name_is_known = !is_custom || attr_name_override.is_some();
    let loaded = check_scalar_sdl(
        parsed.schema_source,
        &type_name,
        name_span,
        name_is_known,
        &mut errors,
    );

    let emit_register_fallback = coercer_outcome.fallback_has_register_scalar();
    let error_fallback = |errors: &Errors| {
        finish_errors(
            errors,
            scalar_fallback(krate, &s, emit_register_fallback, parsed.output_only),
        )
    };
    if !errors.is_empty() {
        return error_fallback(&errors);
    }
    let (Some(value_conv), CoercerOutcome::Resolved(coercer)) = (value_conv, coercer_outcome)
    else {
        return error_fallback(&errors);
    };

    let ident = &s.ident;
    let meta = MetaPath::ServerSchema(krate);
    let tracking = lazy(|out| loaded.emit_tracking(out));
    let value_impls = emit_value_impls(ident, krate, &value_conv, parsed.output_only);
    let graphql_type_impl = emit_graphql_type_impl(&ScalarEmitCtx {
        ident,
        krate,
        meta,
        type_name: &type_name,
        attr_name_override: attr_name_override.as_deref(),
        coercer: &coercer,
        container_desc: container_desc.as_deref(),
        directives: &parsed.directives,
    });
    let register = emit_register_scalar(ident, &s.vis, krate, &type_name, &coercer);
    let input_type_impl = (!parsed.output_only).then(|| {
        quote! {
            #[automatically_derived]
            impl #meta::InputType for #ident {}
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

struct ValueBodies {
    from: Option<TokenStream>,
    into: TokenStream,
    as_field: TokenStream,
    take_field: TokenStream,
}

fn newtype_value_bodies(
    krate: CratePath<'_>,
    inner_ty: &Type,
    field_name: Option<&Ident>,
    output_only: bool,
) -> ValueBodies {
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
    let from = (!output_only).then(|| {
        quote! {
            #[inline]
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                <#inner_ty as #krate::FromValue>::from_value(__artemis_value).map(#wrap)
            }

            #[inline]
            fn absent() -> ::core::option::Option<Self> {
                <#inner_ty as #krate::FromValue>::absent().map(#wrap)
            }
        }
    });
    ValueBodies {
        from,
        into: quote!(<#inner_ty as #krate::IntoValue>::into_value(self.#access)),
        as_field: quote! {
            use #krate::__private::{FieldTier1 as _, FieldTier2 as _};
            #krate::__private::Field1::new(&self.#access).__artemis_field()
        },
        take_field: quote! {
            use #krate::__private::{TakeTier1 as _, TakeTier2 as _, TakeTier3 as _};
            #krate::__private::Take1::new(&mut self.#access).__artemis_take()
        },
    }
}

fn emit_value_impls(
    ident: &Ident,
    krate: CratePath<'_>,
    value_conv: &ResolvedValueConv<'_>,
    output_only: bool,
) -> TokenStream {
    let bodies = match value_conv {
        ResolvedValueConv::Newtype {
            inner_ty,
            field_name,
        } => newtype_value_bodies(krate, inner_ty, *field_name, output_only),
        ResolvedValueConv::InlineFns {
            to_value,
            from_value,
        } => ValueBodies {
            from: from_value.as_ref().map(|from_fn| {
                quote! {
                    #[inline]
                    fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                        (#from_fn)(__artemis_value)
                    }
                }
            }),
            into: quote!((#to_value)(&self)),
            as_field: quote!(#krate::ObjectField::Owned((#to_value)(self))),
            take_field: quote!((#to_value)(self)),
        },
        ResolvedValueConv::CustomTrait => ValueBodies {
            from: (!output_only).then(|| {
                quote! {
                    #[inline]
                    fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                        <Self as #krate::CustomScalar>::from_scalar_value(__artemis_value)
                    }
                }
            }),
            into: quote!(<Self as #krate::CustomScalar>::into_value_owned(self)),
            as_field: quote!(#krate::ObjectField::Owned(<Self as #krate::CustomScalar>::to_value(self))),
            take_field: quote!(<Self as #krate::CustomScalar>::to_value(self)),
        },
    };

    let from_impl = bodies.from.map(|body| {
        quote! {
            #[automatically_derived]
            impl #krate::FromValue for #ident {
                #body
            }
        }
    });
    let into_body = bodies.into;
    let as_field_body = bodies.as_field;
    let take_field_body = bodies.take_field;
    quote! {
        #from_impl
        #[automatically_derived]
        impl #krate::IntoValue for #ident {
            #[inline]
            fn into_value(self) -> #krate::Value {
                #into_body
            }
        }
        #[automatically_derived]
        impl #krate::AsFieldValue for #ident {
            #[inline]
            fn as_field_value(&self) -> #krate::ObjectField<'_> {
                #as_field_body
            }
        }
        #[automatically_derived]
        impl #krate::TakeFieldValue for #ident {
            #[inline]
            fn take_field_value(&mut self) -> #krate::Value {
                #take_field_body
            }
        }
    }
}

struct ScalarEmitCtx<'a> {
    ident: &'a Ident,
    krate: CratePath<'a>,
    meta: MetaPath<'a>,
    type_name: &'a str,
    attr_name_override: Option<&'a str>,
    coercer: &'a ScalarCoercer,
    container_desc: Option<&'a str>,
    directives: &'a Directives,
}

#[deny(clippy::wildcard_enum_match_arm)]
fn emit_graphql_type_impl(ctx: &ScalarEmitCtx<'_>) -> TokenStream {
    let ident = ctx.ident;
    let krate = ctx.krate;
    let meta = ctx.meta;
    let type_name = ctx.type_name;
    let container_desc_call = lazy(|out| emit_opt_desc(ctx.container_desc, out));
    let container_dir_calls = lazy(|out| ctx.directives.emit_calls(meta, out));

    let (name, prelude, register_coercer) = match ctx.coercer {
        ScalarCoercer::CustomTrait => {
            let attr_name_opt = if let Some(name) = ctx.attr_name_override {
                quote!(::core::option::Option::Some(#name))
            } else {
                quote!(::core::option::Option::None)
            };
            (
                quote!(<Self as #krate::CustomScalar>::NAME),
                quote! {
                    const _: () = #krate::__private::assert_custom_scalar_name(
                        <#ident as #krate::CustomScalar>::NAME,
                        #attr_name_opt,
                    );
                },
                quote! {
                    __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                        __artemis_builder.scalar_impl(
                            <Self as #krate::CustomScalar>::NAME,
                            <Self as #krate::CustomScalar>::coercer(),
                        )
                    });
                },
            )
        }
        ScalarCoercer::Closures {
            serialize: ser,
            parse: par,
        } => (
            quote!(#type_name),
            TokenStream::new(),
            quote! {
                __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                    __artemis_builder.scalar(#type_name, #ser, #par)
                });
            },
        ),
        ScalarCoercer::CoercerImpl(expr) => (
            quote!(#type_name),
            TokenStream::new(),
            quote! {
                __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                    __artemis_builder.scalar_impl(#type_name, #expr)
                });
            },
        ),
        ScalarCoercer::Identity => (
            quote!(#type_name),
            TokenStream::new(),
            quote! {
                __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                    __artemis_builder.scalar(
                        #type_name,
                        |__artemis_value: &#krate::Value| ::core::result::Result::<_, #krate::Error>::Ok(__artemis_value.clone()),
                        |__artemis_value: &#krate::Value| ::core::result::Result::<_, #krate::Error>::Ok(__artemis_value.clone()),
                    )
                });
            },
        ),
    };
    quote! {
        #prelude
        #[automatically_derived]
        impl #meta::GraphQLType for #ident {
            const SDL_TYPE_NAME: ::core::option::Option<&'static str> =
                ::core::option::Option::Some(#name);

            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                if !__artemis_registry.begin_type(#name) {
                    return;
                }
                __artemis_registry.register_scalar(
                    #meta::ScalarMeta::new(#name)
                        #container_desc_call
                        #container_dir_calls
                );
                #register_coercer
            }
        }
    }
}

fn emit_register_scalar(
    ident: &Ident,
    vis: &syn::Visibility,
    krate: CratePath<'_>,
    type_name: &str,
    coercer: &ScalarCoercer,
) -> TokenStream {
    match coercer {
        ScalarCoercer::Identity => TokenStream::new(),
        ScalarCoercer::Closures {
            serialize: ser,
            parse: par,
        } => {
            let name = LitStr::new(type_name, Span::call_site());
            let doc = format!(
                "Registers the `{type_name}` scalar's coercion (`serialize` / `parse`) on a `ServerBuilder`: pass it to `ServerBuilder::register`.",
            );
            quote! {
                #[automatically_derived]
                impl #ident {
                    #[doc = #doc]
                    #vis fn register_scalar(__artemis_builder: #krate::ServerBuilder) -> #krate::ServerBuilder {
                        __artemis_builder.scalar(#name, #ser, #par)
                    }
                }
            }
        }
        ScalarCoercer::CoercerImpl(expr) => {
            let name = LitStr::new(type_name, Span::call_site());
            let doc = format!(
                "Registers the `{type_name}` scalar's `ScalarCoercer` on a `ServerBuilder`: pass it to `ServerBuilder::register`.",
            );
            quote! {
                #[automatically_derived]
                impl #ident {
                    #[doc = #doc]
                    #vis fn register_scalar(__artemis_builder: #krate::ServerBuilder) -> #krate::ServerBuilder {
                        __artemis_builder.scalar_impl(#name, #expr)
                    }
                }
            }
        }
        ScalarCoercer::CustomTrait => {
            let doc = "Registers this `CustomScalar`'s `ScalarCoercer` on a `ServerBuilder`: pass it to `ServerBuilder::register`.";
            quote! {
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
            }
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
