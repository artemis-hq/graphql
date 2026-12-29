//! `#[derive(Union)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::quote;

use super::attrs::{fallback, finish_errors, load_schema_source, parse_member_variants, sdl_type};
use super::shared::{
    ABSTRACT_FALLBACK_TRAITS, emit_abstract_derive_impls, emit_graphql_type_name_call,
    parse_abstract_container_attrs, parse_abstract_enum,
};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, lazy};
use crate::meta::{DirectiveMask, MetaPath, emit_opt_desc, emit_type_fn, extract_doc_comment};
use crate::sdl::Kind;

// ---------------------------------------------------------------------------
// Union
// ---------------------------------------------------------------------------

/// `#[derive(Union)]`.
pub(crate) fn union(item: TokenStream) -> TokenStream {
    let mut errors = Errors::default();
    let e = match parse_abstract_enum(item, "Union", &mut errors) {
        Ok(e) => e,
        Err(ts) => return ts,
    };

    let mut container = parse_abstract_container_attrs(
        &e.attrs,
        "Union",
        DirectiveMask::UNION,
        &mut errors,
        |_, _| Ok(false),
    );
    let (type_name, name_span) = container.resolve_name(&e.ident);
    let schema_source = std::mem::take(&mut container.schema_source);
    let krate = container.krate();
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
            fallback(krate, ident, &e.generics, ABSTRACT_FALLBACK_TRAITS),
        );
    }

    let meta = MetaPath::ServerSchema(krate);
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
                emit_graphql_type_name_call(m.inner_ty, meta, a);
            });
        }
    });

    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| container.directives.emit_calls(meta, out));
    let register_body = quote! {
        #register_members
        __artemis_registry.register_union(
            #meta::UnionMeta::new(#type_name)
                #container_desc_call
                #container_dir_calls
                #member_calls
        );
    };

    emit_abstract_derive_impls(
        ident,
        &type_name,
        krate,
        meta,
        &members,
        &sdl_asserts,
        &register_body,
        &loaded,
    )
}
