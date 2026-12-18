//! `#[derive(Union)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::spanned::Spanned;
use syn::{Item, ItemEnum, LitStr, Type};

use super::attrs::{
    Trait, check_dup, emit_abstract_into_value_body, fallback, finish_errors,
    for_each_graphql_attr, load_schema_source, parse_member_variants, parse_schema_attr,
    reject_generics, sdl_type, skip_meta_rest, wrong_item,
};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    DirectiveMask, Directives, MetaPath, emit_opt_desc, emit_type_fn, extract_doc_comment,
    ident_name,
};
use crate::sdl::{Kind, SchemaSource};

// ---------------------------------------------------------------------------
// Union
// ---------------------------------------------------------------------------

/// `#[derive(Union)]`.
#[expect(clippy::too_many_lines)]
pub(crate) fn union(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[
        Trait::IntoValue,
        Trait::BoxIntoValue,
        Trait::GraphQLType,
        Trait::OutputType,
    ];

    let mut errors = Errors::default();
    let e: ItemEnum = match syn::parse2::<Item>(item) {
        Ok(Item::Enum(e)) => e,
        Ok(other) => {
            return wrong_item(
                &other,
                "`Union` can only be derived for enums with single-field tuple variants",
                FALLBACK_TRAITS,
            );
        }
        Err(e) => return e.to_compile_error(),
    };
    reject_generics(&e.generics, "Union", &mut errors);

    let mut name_override: Option<(String, Span)> = None;
    let mut schema_source: Option<SchemaSource> = None;
    let mut crate_override: Option<Type> = None;
    let mut directives = Directives::default();

    for_each_graphql_attr(&e.attrs, &mut errors, |meta, errors| {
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
        } else if meta.path.is_ident("server_crate") {
            skip_meta_rest(meta);
            errors.spanned(&meta.path, "use `crate` instead of `server_crate`");
        } else if directives.try_parse_meta_masked(meta, DirectiveMask::UNION)? {
            // handled
        } else {
            skip_meta_rest(meta);
            errors.spanned(&meta.path, "unknown attribute on `Union`");
        }
        Ok(())
    });

    let krate = crate_override
        .as_ref()
        .map_or(CratePath::Default, CratePath::Custom);
    let (type_name, name_span) =
        name_override.unwrap_or_else(|| (ident_name(&e.ident), e.ident.span()));
    let container_desc = extract_doc_comment(&e.attrs);
    let members = parse_member_variants(&e, "Union", &mut errors);

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    let mut sdl_asserts = TokenStream::new();
    if let Some(schema) = &loaded.schema
        && let Some(info) = sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::Union,
            "Union",
            &mut errors,
        )
    {
        let sdl_members: Vec<&str> = info
            .members
            .iter()
            .map(artemis_parser::CompactStr::as_str)
            .collect();
        for m in &members {
            if !m.unchecked {
                check::emit_union_member_assert(
                    krate,
                    &type_name,
                    &sdl_members,
                    &m.ident.to_string(),
                    m.inner_ty,
                    &mut sdl_asserts,
                );
            }
        }
    }

    let ident = &e.ident;
    // Nested `const _: ()` items cannot name `Self` (E0401).
    let sdl_asserts = check::replace_self(sdl_asserts, ident);
    if !errors.is_empty() {
        return finish_errors(
            &errors,
            fallback(krate, ident, &e.generics, FALLBACK_TRAITS),
        );
    }

    let meta = MetaPath::ServerSchema(krate);
    let into_value_body = emit_abstract_into_value_body(&members, meta, krate);

    let register_members = lazy(|out| {
        for m in members.iter().filter(|m| !m.unchecked) {
            emit_type_fn(
                meta,
                "register_output",
                m.inner_ty,
                Some("__artemis_registry"),
                true,
                out,
            );
        }
    });

    let member_calls = lazy(|out| {
        let cs = Span::call_site();
        for m in members.iter().filter(|m| !m.unchecked) {
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "member", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::punct(a, '<', Spacing::Alone, cs);
                m.inner_ty.to_tokens(a);
                emit::ident(a, "as", cs);
                meta.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "GraphQLType", cs);
                emit::punct(a, '>', Spacing::Alone, cs);
                emit::colon2(a, cs);
                emit::ident(a, "type_name", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |_| {});
            });
        }
    });

    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| directives.emit_calls(meta, out));
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::IntoValue for #ident {
            fn into_value(self) -> #krate::Value {
                #into_value_body
            }
        }

        #[automatically_derived]
        impl #krate::IntoValue for ::std::boxed::Box<#ident> {
            #[inline]
            fn into_value(self) -> #krate::Value {
                (*self).into_value()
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
                #sdl_asserts
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                #register_members
                __artemis_registry.register_union(
                    #meta::UnionMeta::new(#type_name)
                        #container_desc_call
                        #container_dir_calls
                        #member_calls
                );
            }
        }

        #[automatically_derived]
        impl #meta::OutputType for #ident {}

        #tracking
    }
}
