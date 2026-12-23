//! `#[derive(Union)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};

use super::attrs::{fallback, finish_errors, load_schema_source, parse_member_variants, sdl_type};
use super::shared::{
    ABSTRACT_FALLBACK_TRAITS, emit_abstract_derive_impls, emit_graphql_type_name_call,
    parse_abstract_container_attrs, parse_abstract_enum,
};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, lazy};
use crate::meta::{
    DirectiveMask, MetaPath, emit_fed_imports_slice, emit_opt_str, emit_type_fn, emit_vec_or_empty,
    extract_doc_comment,
};
use crate::sdl::Kind;

// ---------------------------------------------------------------------------
// Union
// ---------------------------------------------------------------------------

/// `#[derive(Union)]`.
#[expect(clippy::too_many_lines)]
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
    let schema_source = container.schema_source.take();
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
    let mut fed_imports = Vec::new();
    container.directives.collect_fed_imports(&mut fed_imports);
    let register_body = lazy(|out| {
        let cs = Span::call_site();
        let has_members = members.iter().any(|m| !m.unchecked);
        let m = if has_members || !container.directives.items.is_empty() {
            meta.emit_use_alias("__artemis_s", out)
        } else {
            meta
        };
        for member in members.iter().filter(|m| !m.unchecked) {
            emit_type_fn(
                m,
                "register_output",
                member.inner_ty,
                Some("__artemis_registry"),
                true,
                out,
            );
        }
        let is_plain_container = container_desc.is_none()
            && container.directives.items.is_empty()
            && fed_imports.is_empty();
        emit::ident(out, "__artemis_registry", cs);
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(
            out,
            if is_plain_container {
                "__register_plain_union_ast"
            } else {
                "__register_union_ast"
            },
            cs,
        );
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            emit::str_lit(a, &type_name, cs);
            if !is_plain_container {
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_opt_str(container_desc.as_deref(), a);
                emit::punct(a, ',', Spacing::Alone, cs);
                container.directives.emit_ast_vec(m, a);
            }
            emit::punct(a, ',', Spacing::Alone, cs);
            emit_vec_or_empty(!has_members, a, |items| {
                let mut first = true;
                for member in members.iter().filter(|m| !m.unchecked) {
                    if !first {
                        emit::punct(items, ',', Spacing::Alone, cs);
                    }
                    first = false;
                    m.emit(items, cs);
                    emit::colon2(items, cs);
                    emit::ident(items, "ast_name_node", cs);
                    emit::group(items, Delimiter::Parenthesis, cs, |n| {
                        emit::punct(n, '&', Spacing::Alone, cs);
                        emit_graphql_type_name_call(member.inner_ty, m, n);
                    });
                }
            });
            if !is_plain_container {
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_fed_imports_slice(&fed_imports, a);
            }
        });
        emit::punct(out, ';', Spacing::Alone, cs);
    });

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
