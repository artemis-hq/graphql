//! `#[derive(SimpleObject)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::quote;
use syn::spanned::Spanned;
use syn::{Fields, Item, ItemStruct, LitStr, Type};

use super::attrs::{
    Trait, check_dup, fallback, finish_errors, for_each_graphql_attr, load_schema_source,
    parse_resolvers_attr, parse_schema_attr, reject_generics, report_unknown_attr, sdl_type,
    skip_meta_rest, wrong_item,
};
use super::{OutputFieldRef, emit_typed_object_impls};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    DirectiveMask, Directives, MetaPath, emit_implements_calls, emit_opt_desc, emit_type_fn,
    extract_doc_comment, ident_name, parse_rename_rule,
};
use crate::names::{RenameRule, did_you_mean, strip_raw_owned};
use crate::sdl::{Kind, SchemaSource};
use crate::types::Shape;

// ---------------------------------------------------------------------------
// SimpleObject
// ---------------------------------------------------------------------------

/// `#[derive(SimpleObject)]`.
#[expect(clippy::too_many_lines, clippy::items_after_statements)]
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
    let s: ItemStruct = match syn::parse2::<Item>(item) {
        Ok(Item::Struct(s)) => s,
        Ok(other) => {
            return wrong_item(
                &other,
                "`SimpleObject` can only be derived for structs with named fields",
                FALLBACK_TRAITS,
            );
        }
        Err(e) => return e.to_compile_error(),
    };
    reject_generics(&s.generics, "SimpleObject", &mut errors);

    let mut name_override: Option<(String, Span)> = None;
    let mut rename_all: Option<RenameRule> = None;
    let mut schema_source: Option<SchemaSource> = None;
    let mut crate_override: Option<Type> = None;
    let mut resolved_fields: Vec<(String, Span)> = Vec::new();
    let mut saw_resolvers = false;
    let mut complex = false;
    let mut implements: Vec<LitStr> = Vec::new();
    let mut directives = Directives::default();

    for_each_graphql_attr(&s.attrs, &mut errors, |meta, errors| {
        if meta.path.is_ident("name") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(name_override.is_some(), meta.path.span(), "name", errors) {
                name_override = Some((s.value(), s.span()));
            }
        } else if meta.path.is_ident("rename_all") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(rename_all.is_some(), meta.path.span(), "rename_all", errors) {
                rename_all = parse_rename_rule(&s, errors);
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
        } else if meta.path.is_ident("resolvers") {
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
        } else if directives.try_parse_meta_masked(meta, DirectiveMask::OBJECT)? {
            // handled
        } else {
            report_unknown_attr(
                meta,
                "#[graphql] on an output object",
                CONTAINER_ALLOWED,
                errors,
            );
        }
        Ok(())
    });

    let krate = crate_override
        .as_ref()
        .map_or(CratePath::Default, CratePath::Custom);
    let (type_name, name_span) =
        name_override.unwrap_or_else(|| (ident_name(&s.ident), s.ident.span()));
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

    let rule = rename_all.unwrap_or(RenameRule::CamelCase);

    struct F<'a> {
        ident: &'a syn::Ident,
        ty: &'a Type,
        name: String,
        span: Span,
        desc: Option<String>,
        skip: bool,
        unchecked: bool,
        directives: Directives,
    }

    let mut fields = Vec::with_capacity(named.map_or(0, |n| n.named.len()));
    if let Some(named) = named {
        for field in &named.named {
            let ident = field.ident.as_ref().expect("named field");
            let mut f_name: Option<(String, Span, Span)> = None;
            let mut skip = false;
            let mut unchecked: Option<Span> = None;
            let mut f_dirs = Directives::default();

            for_each_graphql_attr(&field.attrs, &mut errors, |meta, errors| {
                if meta.path.is_ident("name") {
                    let lit: LitStr = meta.value()?.parse()?;
                    if !check_dup(f_name.is_some(), meta.path.span(), "name", errors) {
                        f_name = Some((lit.value(), lit.span(), meta.path.span()));
                    }
                } else if meta.path.is_ident("skip") {
                    if !check_dup(skip, meta.path.span(), "skip", errors) {
                        skip = true;
                    }
                } else if meta.path.is_ident("unchecked") {
                    if !check_dup(unchecked.is_some(), meta.path.span(), "unchecked", errors) {
                        unchecked = Some(meta.path.span());
                    }
                } else if !f_dirs.try_parse_meta_masked(meta, DirectiveMask::FIELD)? {
                    report_unknown_attr(
                        meta,
                        "#[graphql] on an output field",
                        FIELD_ALLOWED,
                        errors,
                    );
                }
                Ok(())
            });

            if skip {
                if let Some((_, _, key_span)) = f_name {
                    errors.at(
                        key_span,
                        "`skip` fields are hidden from GraphQL; remove `name`",
                    );
                }
                if let Some(unchecked_span) = unchecked {
                    errors.at(
                        unchecked_span,
                        "`skip` fields are hidden from GraphQL; remove `unchecked`",
                    );
                }
                if !f_dirs.items.is_empty() {
                    errors.at(
                        ident.span(),
                        "`skip` fields are hidden from GraphQL; remove field directives",
                    );
                }
            } else {
                f_dirs.add_rust_deprecated(&field.attrs);
            }

            let (name, span) = match f_name {
                Some((n, s, _)) => (n, s),
                None => (
                    rule.apply_owned(strip_raw_owned(ident.to_string())),
                    ident.span(),
                ),
            };

            if !skip
                && let Some(prev) = fields
                    .iter()
                    .find(|prev: &&F<'_>| !prev.skip && prev.name == name)
            {
                errors.at(
                    span,
                    format!(
                        "`{name}` is already the GraphQL name of field `{}`",
                        prev.ident
                    ),
                );
            }

            fields.push(F {
                ident,
                ty: &field.ty,
                name,
                span,
                desc: extract_doc_comment(&field.attrs),
                skip,
                unchecked: unchecked.is_some(),
                directives: f_dirs,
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
    let container_dir_calls = lazy(|out| directives.emit_calls(meta, out));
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
