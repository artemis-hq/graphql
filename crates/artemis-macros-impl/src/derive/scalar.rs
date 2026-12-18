//! `#[derive(Scalar)]`.

use proc_macro2::{Delimiter, Literal, Spacing, Span, TokenStream};
use quote::{ToTokens, TokenStreamExt, quote};
use syn::spanned::Spanned;
use syn::{Expr, Fields, Item, ItemStruct, LitStr, Type};

use super::attrs::{
    Trait, check_dup, fallback, finish_errors, for_each_graphql_attr, load_schema_source,
    parse_schema_attr, reject_generics, report_unknown_attr, sdl_type, wrong_item,
};
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    DirectiveMask, Directives, MetaPath, emit_opt_desc, extract_doc_comment, ident_name,
};
use crate::sdl::{Kind, SchemaSource};

// ---------------------------------------------------------------------------
// Scalar
// ---------------------------------------------------------------------------

/// Explicit coercer configuration for `#[derive(Scalar)]`.
pub(super) enum ScalarCoercer {
    Identity,
    Custom {
        serialize: Box<Expr>,
        parse: Box<Expr>,
    },
}

/// Outcome of validating the `serialize` / `parse` pair on `#[derive(Scalar)]`.
pub(super) struct ScalarCoercerDecision {
    pub(super) coercer: Option<ScalarCoercer>,
    pub(super) emit_register_scalar_fallback: bool,
}

/// Decide the coercer state from `(serialize, parse)` (both or neither).
pub(super) fn decide_scalar_coercer(
    serialize: Option<(Expr, Span)>,
    parse: Option<(Expr, Span)>,
    errors: &mut Errors,
) -> ScalarCoercerDecision {
    match (serialize, parse) {
        (None, None) => ScalarCoercerDecision {
            coercer: Some(ScalarCoercer::Identity),
            emit_register_scalar_fallback: false,
        },
        (Some((serialize, _)), Some((parse, _))) => ScalarCoercerDecision {
            coercer: Some(ScalarCoercer::Custom {
                serialize: Box::new(serialize),
                parse: Box::new(parse),
            }),
            emit_register_scalar_fallback: true,
        },
        (Some((_, span)), None) => {
            errors.at(span, "`serialize` needs `parse` too (both or neither)");
            ScalarCoercerDecision {
                coercer: None,
                emit_register_scalar_fallback: true,
            }
        }
        (None, Some((_, span))) => {
            errors.at(span, "`parse` needs `serialize` too (both or neither)");
            ScalarCoercerDecision {
                coercer: None,
                emit_register_scalar_fallback: true,
            }
        }
    }
}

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
        "specified_by",
        "inaccessible",
        "tag",
        "directive",
    ];

    let mut errors = Errors::default();
    let s: ItemStruct = match syn::parse2::<Item>(item) {
        Ok(Item::Struct(s)) => s,
        Ok(other) => {
            return wrong_item(
                &other,
                "`Scalar` can only be derived for newtype structs: `struct Sku(String);`",
                FALLBACK_TRAITS,
            );
        }
        Err(e) => return e.to_compile_error(),
    };
    reject_generics(&s.generics, "Scalar", &mut errors);

    let mut name_override: Option<(String, Span)> = None;
    let mut schema_source: Option<SchemaSource> = None;
    let mut crate_override: Option<Type> = None;
    let mut serialize: Option<(Expr, Span)> = None;
    let mut parse: Option<(Expr, Span)> = None;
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
            if !check_dup(serialize.is_some(), meta.path.span(), "serialize", errors) {
                serialize = Some((expr, meta.path.span()));
            }
        } else if meta.path.is_ident("parse") {
            let expr: Expr = meta.value()?.parse()?;
            if !check_dup(parse.is_some(), meta.path.span(), "parse", errors) {
                parse = Some((expr, meta.path.span()));
            }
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
    let (type_name, name_span) =
        name_override.unwrap_or_else(|| (ident_name(&s.ident), s.ident.span()));
    let container_desc = extract_doc_comment(&s.attrs);

    let inner = match &s.fields {
        Fields::Unnamed(f) if f.unnamed.len() == 1 => Some((&f.unnamed[0].ty, None)),
        Fields::Named(f) if f.named.len() == 1 => {
            let id = f.named[0].ident.as_ref().expect("named");
            Some((&f.named[0].ty, Some(id)))
        }
        other => {
            errors.spanned(
                if matches!(other, Fields::Unit) {
                    s.ident.to_token_stream()
                } else {
                    other.to_token_stream()
                },
                "`Scalar` wraps exactly one value: `struct Sku(String);` converts through `String`",
            );
            None
        }
    };

    let coercer_decision = decide_scalar_coercer(serialize, parse, &mut errors);

    let is_builtin = crate::sdl::SchemaIndex::is_builtin_scalar(&type_name);
    if is_builtin {
        errors.at(
            name_span,
            format!("`{type_name}` is a built-in scalar; its coercion cannot be replaced"),
        );
    }

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    if !is_builtin && let Some(schema) = &loaded.schema {
        sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::Scalar,
            "Scalar",
            &mut errors,
        );
    }

    if !errors.is_empty() {
        return finish_errors(
            &errors,
            scalar_fallback(krate, &s, coercer_decision.emit_register_scalar_fallback),
        );
    }
    let (inner_ty, construct) = inner.expect("errors is non-empty when inner is None");
    let coercer = coercer_decision
        .coercer
        .expect("errors is non-empty when coercer is None");

    let ident = &s.ident;
    let access = lazy(|out| match construct {
        None => out.append(Literal::usize_unsuffixed(0)),
        Some(id) => id.to_tokens(out),
    });
    let wrap = lazy(|out| {
        let cs = Span::call_site();
        match construct {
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
    let register = lazy(|out| {
        if let ScalarCoercer::Custom {
            serialize: ser,
            parse: par,
        } = &coercer
        {
            let vis = &s.vis;
            let name = LitStr::new(&type_name, Span::call_site());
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
    });

    let meta = MetaPath::ServerSchema(krate);
    let register_coercer = match &coercer {
        ScalarCoercer::Custom {
            serialize: ser,
            parse: par,
        } => {
            quote! {
                __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                    __artemis_builder.scalar(#type_name, #ser, #par)
                });
            }
        }
        ScalarCoercer::Identity => {
            quote! {
                __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                    __artemis_builder.scalar(
                        #type_name,
                        |__artemis_value: &#krate::Value| ::core::result::Result::<_, #krate::Error>::Ok(__artemis_value.clone()),
                        |__artemis_value: &#krate::Value| ::core::result::Result::<_, #krate::Error>::Ok(__artemis_value.clone()),
                    )
                });
            }
        }
    };
    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| directives.emit_calls(meta, out));
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #[automatically_derived]
        impl #krate::FromValue for #ident {
            #[inline]
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                <#inner_ty as #krate::FromValue>::from_value(__artemis_value).map(#wrap)
            }

            #[inline]
            fn absent() -> ::core::option::Option<Self> {
                <#inner_ty as #krate::FromValue>::absent().map(#wrap)
            }
        }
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
        #[automatically_derived]
        impl #meta::GraphQLType for #ident {
            const SDL_TYPE_NAME: ::core::option::Option<&'static str> =
                ::core::option::Option::Some(#type_name);

            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#type_name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                __artemis_registry.register_scalar(
                    #meta::ScalarMeta::new(#type_name)
                        #container_desc_call
                        #container_dir_calls
                );
                #register_coercer
            }
        }
        #[automatically_derived]
        impl #meta::InputType for #ident {}
        #[automatically_derived]
        impl #meta::OutputType for #ident {}
        #register
        #tracking
    }
}

/// The fallback of `#[derive(Scalar)]`: the conversion & metadata traits, plus
/// `register_scalar` when `serialize` or `parse` was given.
fn scalar_fallback(krate: CratePath<'_>, s: &ItemStruct, has_coercer: bool) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[
        Trait::FromValue,
        Trait::IntoValue,
        Trait::AsFieldValue,
        Trait::TakeFieldValue,
        Trait::GraphQLType,
        Trait::InputType,
        Trait::OutputType,
    ];
    let ident = &s.ident;
    let impls = fallback(krate, ident, &s.generics, FALLBACK_TRAITS);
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
