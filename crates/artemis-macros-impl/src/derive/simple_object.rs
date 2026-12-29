//! `#[derive(SimpleObject)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::quote;
use syn::spanned::Spanned;
use syn::{Fields, LitStr, Type};

use super::attrs::{
    Trait, check_dup, fallback, finish_errors, for_each_graphql_attr, load_schema_source,
    parse_resolvers_attr, report_unknown_attr, sdl_type, skip_meta_rest,
};
use super::shared::{
    CommonFieldAttrs, StructContainerAttrs, check_duplicate_field_name, parse_struct_item,
};
use super::{OutputFieldRef, emit_typed_object_impls};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, lazy};
use crate::meta::{
    DirectiveMask, Directives, MetaPath, emit_implements_calls, emit_opt_desc, emit_type_fn,
    extract_doc_comment,
};
use crate::names::did_you_mean;
use crate::sdl::Kind;
use crate::types::Shape;

// ---------------------------------------------------------------------------
// SimpleObject
// ---------------------------------------------------------------------------

struct OutputField<'a> {
    ident: &'a syn::Ident,
    ty: &'a Type,
    name: String,
    span: Span,
    desc: Option<String>,
    skip: bool,
    unchecked: bool,
    directives: Directives,
}

/// `#[derive(SimpleObject)]`.
#[expect(clippy::too_many_lines)]
pub(crate) fn simple_object(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[
        Trait::TypedObject,
        Trait::IntoValue,
        Trait::BoxIntoValue,
        Trait::AsFieldValue,
        Trait::GraphQLType,
        Trait::OutputType,
    ];
    const CONTAINER_ALLOWED: &[&str] = &[
        "name",
        "rename_all",
        "schema",
        "crate",
        "resolvers",
        "complex",
        "implements",
        "key",
        "shareable",
        "inaccessible",
        "tag",
        "interface_object",
        "directive",
    ];
    const FIELD_ALLOWED: &[&str] = &[
        "name",
        "skip",
        "unchecked",
        "deprecation",
        "shareable",
        "external",
        "requires",
        "provides",
        "override_from",
        "inaccessible",
        "tag",
        "directive",
    ];

    let mut errors = Errors::default();
    let s = match parse_struct_item(item, "SimpleObject", FALLBACK_TRAITS, &mut errors) {
        Ok(s) => s,
        Err(ts) => return ts,
    };

    let mut container = StructContainerAttrs::default();
    let mut resolved_fields: Vec<(String, Span)> = Vec::new();
    let mut saw_resolvers = false;
    let mut complex = false;
    let mut implements: Vec<LitStr> = Vec::new();

    for_each_graphql_attr(&s.attrs, &mut errors, |meta, errors| {
        if meta.path.is_ident("resolvers") {
            if check_dup(saw_resolvers, meta.path.span(), "resolvers", errors) {
                skip_meta_rest(meta);
            } else {
                saw_resolvers = true;
                parse_resolvers_attr(meta, &mut resolved_fields, errors);
            }
        } else if meta.path.is_ident("complex") {
            if !check_dup(complex, meta.path.span(), "complex", errors) {
                complex = true;
            }
        } else if meta.path.is_ident("implements") {
            let s: LitStr = meta.value()?.parse()?;
            implements.push(s);
        } else if !container.try_parse_common(meta, DirectiveMask::OBJECT, errors)? {
            report_unknown_attr(
                meta,
                "#[graphql] on an output object",
                CONTAINER_ALLOWED,
                errors,
            );
        }
        Ok(())
    });

    let (type_name, name_span) = container.resolve_name(&s.ident);
    let schema_source = std::mem::take(&mut container.schema_source);
    let krate = container.krate();
    let container_desc = extract_doc_comment(&s.attrs);

    let named = if let Fields::Named(named) = &s.fields {
        Some(named)
    } else {
        errors.spanned(
            &s.fields,
            "`SimpleObject` needs named fields: each visible field is a GraphQL field of the same name (camelCased)",
        );
        None
    };

    let rule = container.rename_rule();
    let mut fields: Vec<OutputField<'_>> = Vec::with_capacity(named.map_or(0, |n| n.named.len()));
    if let Some(named) = named {
        for field in &named.named {
            let ident = field.ident.as_ref().expect("named field");
            let mut common = CommonFieldAttrs::default();

            for_each_graphql_attr(&field.attrs, &mut errors, |meta, errors| {
                if !common.try_parse_common(meta, DirectiveMask::FIELD, errors)? {
                    report_unknown_attr(
                        meta,
                        "#[graphql] on an output field",
                        FIELD_ALLOWED,
                        errors,
                    );
                }
                Ok(())
            });

            let resolved =
                common.finish(field, ident, rule, "are hidden from GraphQL", &mut errors);
            if !resolved.skip {
                check_duplicate_field_name(
                    fields
                        .iter()
                        .filter(|prev| !prev.skip)
                        .map(|prev| (prev.ident, prev.name.as_str())),
                    &resolved.name,
                    resolved.span,
                    &mut errors,
                );
            }

            fields.push(OutputField {
                ident,
                ty: &field.ty,
                name: resolved.name,
                span: resolved.span,
                desc: resolved.desc,
                skip: resolved.skip,
                unchecked: resolved.unchecked,
                directives: resolved.directives,
            });
        }

        // Check `resolvers` against visible struct fields (independent of SDL).
        for (rname, rspan) in &resolved_fields {
            if let Some(f) = fields.iter().find(|f| !f.skip && f.name == *rname) {
                errors.at(
                    *rspan,
                    format!(
                        "field `{rname}` is both a visible field on the struct (`{}`) and listed in `resolvers`; mark the struct field `#[graphql(skip)]` or remove `{rname}` from `resolvers`",
                        f.ident
                    ),
                );
            }
        }
    }

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    let mut sdl_asserts = TokenStream::new();
    if let Some(schema) = &loaded.schema
        && let Some(info) = sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::Object,
            "SimpleObject",
            &mut errors,
        )
    {
        for (rname, rspan) in &resolved_fields {
            if info.field(rname).is_none() {
                errors.at(
                    *rspan,
                    format!(
                        "object type `{type_name}` has no field `{rname}`{}",
                        did_you_mean(rname, info.fields.iter().map(|f| f.name.as_str()))
                    ),
                );
            }
        }
        if named.is_some() {
            for f in fields.iter().filter(|f| !f.skip) {
                match info.field(&f.name) {
                    None => errors.at(
                        f.span,
                        format!(
                            "object type `{type_name}` has no field `{}`{}; mark Rust-only fields with `#[graphql(skip)]`",
                            f.name,
                            did_you_mean(&f.name, info.fields.iter().map(|s| s.name.as_str()))
                        ),
                    ),
                    Some(sdl_field) => {
                        if !sdl_field.args.is_empty() {
                            errors.at(
                                f.span,
                                format!(
                                    "field `{type_name}.{}` takes arguments in the schema, so a struct field cannot serve it; mark it `#[graphql(skip)]` and register a field resolver",
                                    f.name
                                ),
                            );
                        } else if let Err(e) =
                            check::output(&schema.index, &sdl_field.ty, &Shape::of(f.ty))
                        {
                            errors.spanned(f.ty, format!("field `{type_name}.{}`: {e}", f.name));
                        } else if !f.unchecked {
                            let coord = format!("field `{type_name}.{}`", f.name);
                            check::emit_output_assert(
                                krate,
                                &schema.index,
                                sdl_field.ty.as_ast(),
                                f.ty,
                                &coord,
                                &mut sdl_asserts,
                            );
                        }
                    }
                }
            }
            for sdl_field in info
                .fields
                .iter()
                .filter(|f| f.args.is_empty() && !f.is_external)
            {
                let on_struct = fields.iter().any(|f| !f.skip && f.name == sdl_field.name);
                let declared_resolved = resolved_fields.iter().any(|(n, _)| *n == sdl_field.name);
                if !on_struct && !declared_resolved {
                    errors.at(
                        s.ident.span(),
                        format!(
                            "object type `{type_name}` has field `{}: {}` and the struct has no field for it; add the field, or declare it as resolved with `#[graphql(resolvers = \"{}\")]`",
                            sdl_field.name, sdl_field.ty, sdl_field.name
                        ),
                    );
                }
            }
        }
    }

    let ident = &s.ident;
    // Nested `const _: ()` items cannot name `Self` (E0401).
    let sdl_asserts = check::replace_self(sdl_asserts, ident);
    if !errors.is_empty() {
        return finish_errors(
            &errors,
            fallback(krate, ident, &s.generics, FALLBACK_TRAITS),
        );
    }

    let visible: Vec<OutputFieldRef<'_>> = fields
        .iter()
        .filter(|f| !f.skip)
        .map(|f| OutputFieldRef {
            ident: f.ident,
            gql_name: f.name.as_str(),
        })
        .collect();
    let typed_impls = emit_typed_object_impls(ident, &s.generics, &type_name, krate, &visible);

    let meta = MetaPath::ServerSchema(krate);
    let register_field_types = lazy(|out| {
        for f in fields.iter().filter(|f| !f.skip && !f.unchecked) {
            emit_type_fn(
                meta,
                "register_output",
                f.ty,
                Some("__artemis_registry"),
                true,
                out,
            );
        }
    });
    let field_meta_exprs = lazy(|out| {
        let cs = Span::call_site();
        for f in fields.iter().filter(|f| !f.skip && !f.unchecked) {
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "field", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                meta.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "FieldMeta", cs);
                emit::colon2(a, cs);
                emit::ident(a, "new", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |n| {
                    emit::str_lit(n, &f.name, cs);
                    emit::punct(n, ',', Spacing::Alone, cs);
                    emit_type_fn(meta, "output_type_ref", f.ty, None, false, n);
                });
                emit_opt_desc(f.desc.as_deref(), a);
                f.directives.emit_calls(meta, a);
            });
        }
    });
    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| container.directives.emit_calls(meta, out));
    let implements_calls = lazy(|out| emit_implements_calls(&implements, out));
    let complex_call = lazy(|out| {
        if complex {
            let cs = Span::call_site();
            emit::punct(out, '<', Spacing::Alone, cs);
            emit::ident(out, "Self", cs);
            emit::ident(out, "as", cs);
            meta.emit(out, cs);
            emit::colon2(out, cs);
            emit::ident(out, "ComplexObject", cs);
            emit::punct(out, '>', Spacing::Alone, cs);
            emit::colon2(out, cs);
            emit::ident(out, "register_complex", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::ident(a, "__artemis_registry", cs);
            });
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #typed_impls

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
                #register_field_types
                __artemis_registry.register_object(
                    #meta::ObjectMeta::new(#type_name)
                        #container_desc_call
                        #implements_calls
                        #container_dir_calls
                        #field_meta_exprs
                );
                #complex_call
            }
        }

        #[automatically_derived]
        impl #meta::OutputType for #ident {}

        #tracking
    }
}
