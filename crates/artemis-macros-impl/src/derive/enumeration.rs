//! `#[derive(Enum)]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::spanned::Spanned;
use syn::{Fields, Item, ItemEnum, LitStr, Type};

use super::attrs::{
    Trait, check_dup, fallback, finish_errors, for_each_graphql_attr, load_schema_source,
    parse_schema_attr, reject_generics, report_unknown_attr, sdl_type, wrong_item,
};
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    DirectiveMask, Directives, MetaPath, emit_fed_imports_slice, emit_opt_str, emit_vec_or_empty,
    extract_doc_comment, ident_name, parse_rename_rule,
};
use crate::names::{RenameRule, did_you_mean, strip_raw_owned};
use crate::sdl::{Kind, SchemaSource};

// ---------------------------------------------------------------------------
// Enum
// ---------------------------------------------------------------------------

/// `#[derive(Enum)]`.
#[expect(clippy::too_many_lines, clippy::items_after_statements)]
pub(crate) fn enumeration(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[
        Trait::FromValue,
        Trait::IntoValue,
        Trait::AsFieldValue,
        Trait::GraphQLType,
        Trait::InputType,
        Trait::OutputType,
    ];
    const CONTAINER_ALLOWED: &[&str] = &[
        "name",
        "rename_all",
        "schema",
        "crate",
        "inaccessible",
        "tag",
        "directive",
    ];
    const VARIANT_ALLOWED: &[&str] = &["name", "deprecation", "inaccessible", "tag", "directive"];

    let mut errors = Errors::default();
    let e: ItemEnum = match syn::parse2::<ItemEnum>(item.clone()) {
        Ok(e) => e,
        Err(_) => match syn::parse2::<Item>(item) {
            Ok(Item::Enum(e)) => e,
            Ok(other) => {
                return wrong_item(
                    &other,
                    "`Enum` can only be derived for enums with unit variants",
                    FALLBACK_TRAITS,
                );
            }
            Err(e) => return e.to_compile_error(),
        },
    };
    reject_generics(&e.generics, "Enum", &mut errors);

    let mut name_override: Option<(String, Span)> = None;
    let mut rename_all: Option<RenameRule> = None;
    let mut schema_source: Option<SchemaSource> = None;
    let mut crate_override: Option<Type> = None;
    let mut directives = Directives::default();

    for_each_graphql_attr(&e.attrs, &mut errors, |meta, errors| {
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
        } else if directives.try_parse_meta_masked(meta, DirectiveMask::ENUM)? {
            // handled
        } else {
            report_unknown_attr(meta, "#[graphql] on an enum", CONTAINER_ALLOWED, errors);
        }
        Ok(())
    });

    let krate = crate_override
        .as_ref()
        .map_or(CratePath::Default, CratePath::Custom);
    let (type_name, name_span) =
        name_override.unwrap_or_else(|| (ident_name(&e.ident), e.ident.span()));
    let container_desc = extract_doc_comment(&e.attrs);
    let rule = rename_all.unwrap_or(RenameRule::ScreamingSnakeCase);

    struct V<'a> {
        ident: &'a syn::Ident,
        name: String,
        span: Span,
        desc: Option<String>,
        directives: Directives,
    }

    let mut variants = Vec::with_capacity(e.variants.len());
    for v in &e.variants {
        if !matches!(v.fields, Fields::Unit) {
            errors.spanned(
                &v.fields,
                "GraphQL enum values carry no data: `Enum` variants cannot have fields",
            );
        }
        let mut v_name: Option<(String, Span)> = None;
        let mut v_dirs = Directives::default();

        for_each_graphql_attr(&v.attrs, &mut errors, |meta, errors| {
            if meta.path.is_ident("name") {
                let s: LitStr = meta.value()?.parse()?;
                if !check_dup(v_name.is_some(), meta.path.span(), "name", errors) {
                    v_name = Some((s.value(), s.span()));
                }
            } else if !v_dirs.try_parse_meta_masked(meta, DirectiveMask::ENUM_VALUE)? {
                report_unknown_attr(
                    meta,
                    "#[graphql] on an enum variant",
                    VARIANT_ALLOWED,
                    errors,
                );
            }
            Ok(())
        });

        v_dirs.add_rust_deprecated(&v.attrs);
        let (name, span) = v_name.unwrap_or_else(|| {
            (
                rule.apply_owned(strip_raw_owned(v.ident.to_string())),
                v.ident.span(),
            )
        });
        if let Some(other) = variants.iter().find(|other: &&V<'_>| other.name == name) {
            errors.at(
                span,
                format!(
                    "`{name}` is already the GraphQL name of variant `{}`",
                    other.ident
                ),
            );
        }
        variants.push(V {
            ident: &v.ident,
            name,
            span,
            desc: extract_doc_comment(&v.attrs),
            directives: v_dirs,
        });
    }
    if variants.is_empty() {
        errors.spanned(&e.ident, "a GraphQL enum needs at least one value");
    }

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    if let Some(schema) = &loaded.schema
        && let Some(info) = sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::Enum,
            "Enum",
            &mut errors,
        )
    {
        for v in &variants {
            if !info.values.iter().any(|iv| iv == &v.name) {
                errors.at(
                    v.span,
                    format!(
                        "enum `{type_name}` has no value `{}`{}",
                        v.name,
                        did_you_mean(
                            &v.name,
                            info.values.iter().map(artemis_parser::CompactStr::as_str)
                        )
                    ),
                );
            }
        }
        let missing: Vec<&str> = info
            .values
            .iter()
            .filter(|iv| !variants.iter().any(|v| v.name == iv.as_str()))
            .map(artemis_parser::CompactStr::as_str)
            .collect();
        if !missing.is_empty() {
            errors.spanned(
                &e.ident,
                format!(
                    "enum `{type_name}` has values with no variant: {}; add them (clients can send any value of the schema)",
                    missing.join(", ")
                ),
            );
        }
    }

    let ident = &e.ident;
    if !errors.is_empty() {
        return finish_errors(
            &errors,
            fallback(krate, ident, &e.generics, FALLBACK_TRAITS),
        );
    }

    let from = lazy(|out| {
        let cs = Span::call_site();
        for v in &variants {
            emit::str_lit(out, &v.name, cs);
            emit::punct(out, '=', Spacing::Joint, cs);
            emit::punct(out, '>', Spacing::Alone, cs);
            emit::path(out, &["core", "result", "Result", "Ok"], cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::ident(a, "Self", cs);
                emit::colon2(a, cs);
                v.ident.to_tokens(a);
            });
            emit::punct(out, ',', Spacing::Alone, cs);
        }
    });
    let into = lazy(|out| {
        let cs = Span::call_site();
        for v in &variants {
            emit::ident(out, "Self", cs);
            emit::colon2(out, cs);
            v.ident.to_tokens(out);
            emit::punct(out, '=', Spacing::Joint, cs);
            emit::punct(out, '>', Spacing::Alone, cs);
            emit::str_lit(out, &v.name, cs);
            emit::punct(out, ',', Spacing::Alone, cs);
        }
    });

    let meta = MetaPath::ServerSchema(krate);
    let mut fed_imports = Vec::new();
    directives.collect_fed_imports(&mut fed_imports);
    for v in &variants {
        v.directives.collect_fed_imports(&mut fed_imports);
    }
    let register_body = lazy(|out| {
        let cs = Span::call_site();
        let m = meta.emit_use_alias("__artemis_s", out);
        let is_plain_container =
            container_desc.is_none() && directives.items.is_empty() && fed_imports.is_empty();
        emit::ident(out, "__artemis_registry", cs);
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(
            out,
            if is_plain_container {
                "__register_plain_enum_ast"
            } else {
                "__register_enum_ast"
            },
            cs,
        );
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            emit::str_lit(a, &type_name, cs);
            if !is_plain_container {
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_opt_str(container_desc.as_deref(), a);
                emit::punct(a, ',', Spacing::Alone, cs);
                directives.emit_ast_vec(m, a);
            }
            emit::punct(a, ',', Spacing::Alone, cs);
            emit_vec_or_empty(variants.is_empty(), a, |items| {
                for (i, v) in variants.iter().enumerate() {
                    if i > 0 {
                        emit::punct(items, ',', Spacing::Alone, cs);
                    }
                    m.emit(items, cs);
                    emit::colon2(items, cs);
                    if v.desc.is_none() && v.directives.items.is_empty() {
                        emit::ident(items, "ast_simple_enum_value", cs);
                        emit::group(items, Delimiter::Parenthesis, cs, |n| {
                            emit::str_lit(n, &v.name, cs);
                        });
                    } else if let Some(desc) = v.desc.as_deref()
                        && v.directives.items.is_empty()
                    {
                        emit::ident(items, "ast_desc_enum_value", cs);
                        emit::group(items, Delimiter::Parenthesis, cs, |n| {
                            emit::str_lit(n, &v.name, cs);
                            emit::punct(n, ',', Spacing::Alone, cs);
                            emit::str_lit(n, desc, cs);
                        });
                    } else {
                        emit::ident(items, "ast_enum_value", cs);
                        emit::group(items, Delimiter::Parenthesis, cs, |n| {
                            emit::str_lit(n, &v.name, cs);
                            emit::punct(n, ',', Spacing::Alone, cs);
                            emit_opt_str(v.desc.as_deref(), n);
                            emit::punct(n, ',', Spacing::Alone, cs);
                            v.directives.emit_ast_vec(m, n);
                        });
                    }
                }
            });
            if !is_plain_container {
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_fed_imports_slice(&fed_imports, a);
            }
        });
        emit::punct(out, ';', Spacing::Alone, cs);
    });
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::FromValue for #ident {
            #[inline]
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                Self::from_object_field(#krate::ObjectField::Value(__artemis_value))
            }

            fn from_object_field(__artemis_field: #krate::ObjectField<'_>) -> ::core::result::Result<Self, #krate::Error> {
                match #krate::__private::enum_object_field(&__artemis_field, #type_name)? {
                    #from
                    __artemis_other => ::core::result::Result::Err(#krate::unknown_enum_value(#type_name, __artemis_other)),
                }
            }
        }
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::IntoValue for #ident {
            #[inline]
            fn into_value(self) -> #krate::Value {
                <Self as #krate::AsFieldValue>::as_field_value(&self).into_value()
            }
        }
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::AsFieldValue for #ident {
            #[inline]
            fn as_field_value(&self) -> #krate::ObjectField<'_> {
                #krate::ObjectField::Enum(match self { #into })
            }
        }
        #[automatically_derived]
        impl #meta::GraphQLType for #ident {
            const SDL_TYPE_NAME: ::core::option::Option<&'static str> =
                ::core::option::Option::Some(#type_name);
            const __IS_NAMED_NON_NULL: bool = true;

            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#type_name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                #register_body
            }
        }
        #[automatically_derived]
        impl #meta::InputType for #ident {}
        #[automatically_derived]
        impl #meta::OutputType for #ident {}
        #tracking
    }
}
