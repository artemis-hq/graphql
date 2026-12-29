//! Shared `#[graphql(...)]` attribute parsing, fallback emission, and
//! abstract-member helpers for the unified derives.

use std::path::{Path, PathBuf};

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, TokenStreamExt, quote};
use syn::ext::IdentExt;
use syn::meta::ParseNestedMeta;
use syn::parse::ParseStream;
use syn::spanned::Spanned;
use syn::{Fields, Item, ItemEnum, LitStr, Token, Type, bracketed};

use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{AttrEvent, AttrSlot, MetaPath, push_syn_err};
use crate::names::did_you_mean;
use crate::sdl::{Kind, Loaded, Schema, SchemaSource, TypeInfo};

/// Explicit 3-state accumulator for `#[graphql(schema = ...)]`.
pub(super) type SchemaAttrState = AttrSlot<SchemaSource>;

// ---------------------------------------------------------------------------
// Shared `#[graphql(...)]` parsing helpers for the unified derives
// ---------------------------------------------------------------------------

/// Consume any remaining value (`= ...`) or parenthesized list (`(...)`) on an
/// unrecognized meta item so `parse_nested_meta` can keep scanning subsequent
/// items without emitting a cascading syntax error.
pub(super) fn skip_meta_rest(meta: &ParseNestedMeta<'_>) {
    if meta.input.peek(Token![=]) {
        if let Ok(val) = meta.value() {
            let _: Result<TokenStream, _> = parse_until_comma(val);
        }
    } else if meta.input.peek(syn::token::Paren) {
        let _ = meta.parse_nested_meta(|_| Ok(()));
    }
}

pub(super) fn parse_until_comma(input: ParseStream<'_>) -> syn::Result<TokenStream> {
    let mut out = TokenStream::new();
    while !input.is_empty() && !input.peek(Token![,]) {
        let tt: proc_macro2::TokenTree = input.parse()?;
        out.append(tt);
    }
    Ok(out)
}

pub(super) fn parse_str_or_str_list(
    input: ParseStream<'_>,
) -> syn::Result<(Vec<LitStr>, Span, bool)> {
    if input.peek(LitStr) {
        let s: LitStr = input.parse()?;
        let span = s.span();
        Ok((vec![s], span, false))
    } else if input.peek(syn::token::Bracket) {
        let content;
        let bracket = bracketed!(content in input);
        let items = content.parse_terminated(<LitStr as syn::parse::Parse>::parse, Token![,])?;
        Ok((items.into_iter().collect(), bracket.span.join(), true))
    } else {
        Err(input.error("expected a string literal or a list of string literals"))
    }
}

pub(super) fn parse_schema_attr(
    meta: &ParseNestedMeta<'_>,
    errors: &mut Errors,
) -> AttrEvent<SchemaSource> {
    let val = match meta.value() {
        Ok(v) => v,
        Err(e) => {
            push_syn_err(errors, e);
            return AttrEvent::Invalid;
        }
    };
    if let Ok((items, span, is_list)) = parse_str_or_str_list(val) {
        if items.is_empty() {
            errors.at(
                span,
                "`schema` takes a path or a list of paths (files or directories, \
                 relative to the crate's Cargo.toml), e.g. schema = \"schema/app.graphql\"",
            );
            AttrEvent::Invalid
        } else if !is_list && items.len() == 1 {
            AttrEvent::Valid(SchemaSource::ExplicitOne(items[0].value(), span))
        } else {
            AttrEvent::Valid(SchemaSource::Explicit(
                items.into_iter().map(|s| s.value()).collect(),
                span,
            ))
        }
    } else {
        let span = val.span();
        let _ = parse_until_comma(val);
        errors.at(
            span,
            "`schema` takes a path or a list of paths (files or directories, \
             relative to the crate's Cargo.toml), e.g. schema = \"schema/app.graphql\"",
        );
        AttrEvent::Invalid
    }
}

/// Parse one `schema = ...` meta item into `slot`, reporting duplicates even
/// when the first occurrence was invalid (without overwriting `Invalid` with a
/// later valid value).
pub(super) fn parse_schema_attr_into(
    slot: &mut SchemaAttrState,
    meta: &ParseNestedMeta<'_>,
    errors: &mut Errors,
) {
    if !slot.is_unset() {
        skip_meta_rest(meta);
        slot.apply(
            AttrEvent::Invalid,
            meta.path.span(),
            "`schema` is given twice",
            errors,
        );
        return;
    }
    let event = parse_schema_attr(meta, errors);
    slot.apply(event, meta.path.span(), "`schema` is given twice", errors);
}

pub(super) fn parse_resolvers_attr(
    meta: &ParseNestedMeta<'_>,
    out: &mut Vec<(String, Span)>,
    errors: &mut Errors,
) {
    let val = match meta.value() {
        Ok(v) => v,
        Err(e) => {
            push_syn_err(errors, e);
            return;
        }
    };
    if let Ok((items, span, _)) = parse_str_or_str_list(val) {
        if items.is_empty() {
            errors.at(
                span,
                "`resolvers` must name at least one field, e.g. `resolvers = \"warehouse\"` \
                 or `resolvers = [\"warehouse\", \"reviews\"]`",
            );
            return;
        }
        for lit in items {
            let name = lit.value();
            if name.is_empty() {
                errors.at(lit.span(), "`resolvers` field name cannot be empty");
                continue;
            }
            if out.iter().any(|(prev, _)| *prev == name) {
                errors.at(
                    lit.span(),
                    format!("duplicate field `{name}` in `resolvers`"),
                );
                continue;
            }
            out.push((name, lit.span()));
        }
    } else {
        let span = val.span();
        let _ = parse_until_comma(val);
        errors.at(
            span,
            "`resolvers` takes a field name (`resolvers = \"warehouse\"`) or a list of field \
             names (`resolvers = [\"warehouse\", \"reviews\"]`)",
        );
    }
}

pub(super) fn report_unknown_attr(
    meta: &ParseNestedMeta<'_>,
    what: &str,
    allowed: &[&str],
    errors: &mut Errors,
) {
    skip_meta_rest(meta);
    let Some(id) = meta.path.get_ident() else {
        errors.spanned(&meta.path, format!("unknown argument for {what}"));
        return;
    };
    let key = id.unraw().to_string();
    let span = id.span();
    match key.as_str() {
        "internal" => {
            errors.at(span, "use `skip` instead of `internal`");
            return;
        }
        "rename_fields" | "rename_items" => {
            errors.at(span, format!("use `rename_all` instead of `{key}`"));
            return;
        }
        "server_crate" => {
            errors.at(span, "use `crate` instead of `server_crate`");
            return;
        }
        _ => {}
    }
    let expected = if allowed.is_empty() {
        String::from("it takes no arguments")
    } else {
        format!(
            "expected one of: {}",
            allowed
                .iter()
                .map(|a| format!("`{a}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    errors.at(
        span,
        format!(
            "unknown argument `{key}` for {what}{}; {expected}",
            did_you_mean(&key, allowed.iter().copied())
        ),
    );
}

pub(super) fn for_each_graphql_attr(
    attrs: &[syn::Attribute],
    errors: &mut Errors,
    mut f: impl FnMut(&ParseNestedMeta<'_>, &mut Errors) -> syn::Result<()>,
) {
    for attr in attrs.iter().filter(|a| a.path().is_ident("graphql")) {
        match &attr.meta {
            syn::Meta::Path(_) => {}
            syn::Meta::List(_) => {
                if let Err(e) = attr.parse_nested_meta(|meta| f(&meta, errors)) {
                    push_syn_err(errors, e);
                }
            }
            syn::Meta::NameValue(nv) => {
                errors.spanned(nv, "use `#[graphql(...)]` instead of `=`");
            }
        }
    }
}

pub(super) fn extract_crate_override(attrs: &[syn::Attribute]) -> Option<Type> {
    let mut found = None;
    for attr in attrs.iter().filter(|a| a.path().is_ident("graphql")) {
        let _ = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("crate") {
                found = Some(meta.value()?.parse()?);
            } else {
                skip_meta_rest(&meta);
            }
            Ok(())
        });
    }
    found
}

pub(super) fn load_schema_source(
    schema_source: SchemaAttrState,
    default_span: Span,
    errors: &mut Errors,
) -> Loaded {
    let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR").map(PathBuf::from);
    load_schema_source_from(schema_source, default_span, manifest_dir.as_deref(), errors)
}

#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn load_schema_source_from(
    schema_source: SchemaAttrState,
    default_span: Span,
    manifest_dir: Option<&Path>,
    errors: &mut Errors,
) -> Loaded {
    match schema_source {
        AttrSlot::Unset => errors
            .take(SchemaSource::Crate(default_span).load_from(manifest_dir))
            .unwrap_or_default(),
        AttrSlot::Valid(source) => errors
            .take(source.load_from(manifest_dir))
            .unwrap_or_default(),
        AttrSlot::Invalid => Loaded::default(),
    }
}

/// The SDL type a derive targets, if the schema is known and it exists
/// with the right kind.
pub(super) fn sdl_type<'a>(
    schema: &'a Schema,
    name: &str,
    name_span: Span,
    kind: Kind,
    derive: &str,
    errors: &mut Errors,
) -> Option<&'a TypeInfo> {
    let index = &schema.index;
    match index.get(name) {
        None => {
            errors.at(
                name_span,
                format!(
                    "the schema has no type `{name}`{}; name the GraphQL type with #[graphql(name = \"...\")]",
                    did_you_mean(name, index.type_names())
                ),
            );
            None
        }
        Some(info) if info.kind != kind => {
            errors.at(
                name_span,
                format!(
                    "`{name}` is {} in the schema, not {} (`{derive}`)",
                    info.kind.describe(),
                    kind.describe()
                ),
            );
            None
        }
        Some(info) => Some(info),
    }
}

pub(super) fn reject_generics(generics: &syn::Generics, derive: &str, errors: &mut Errors) {
    if !generics.params.is_empty() {
        errors.spanned(
            generics,
            format!("`{derive}` does not support generic types"),
        );
    }
}

/// A trait a derive implements (used for error-recovery fallback impls).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Trait {
    FromValue,
    BoxFromValue,
    IntoValue,
    BoxIntoValue,
    TypedObject,
    AsFieldValue,
    TakeFieldValue,
    GraphQLType,
    InputType,
    OutputType,
}

/// Placeholder impls emitted next to the errors, so that the type still
/// implements what the derive promises and its uses add no errors of
/// their own (`spec/Expansion.tla`, `ImplEmitted`). They are never run:
/// the crate does not compile.
pub(super) fn fallback(
    krate: CratePath<'_>,
    ident: &syn::Ident,
    generics: &syn::Generics,
    traits: &[Trait],
) -> TokenStream {
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();
    traits
        .iter()
        .map(|t| match t {
            Trait::FromValue => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::FromValue for #ident #ty_generics #where_clause {
                    fn from_value(_: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                        ::core::unreachable!()
                    }
                }
            },
            Trait::BoxFromValue => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::FromValue for ::std::boxed::Box<#ident #ty_generics> #where_clause {
                    fn from_value(_: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                        ::core::unreachable!()
                    }
                }
            },
            Trait::IntoValue => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::IntoValue for #ident #ty_generics #where_clause {
                    fn into_value(self) -> #krate::Value {
                        ::core::unreachable!()
                    }
                }
            },
            Trait::BoxIntoValue => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::IntoValue for ::std::boxed::Box<#ident #ty_generics> #where_clause {
                    fn into_value(self) -> #krate::Value {
                        ::core::unreachable!()
                    }
                }
            },
            Trait::TypedObject if generics.params.is_empty() => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::TypedObject for #ident #ty_generics #where_clause {
                    fn type_name(&self) -> &'static str { ::core::unreachable!() }
                    fn field(&self, _: &str) -> ::core::option::Option<#krate::ObjectField<'_>> { ::core::unreachable!() }
                    fn to_value_object(&self) -> #krate::OrderedMap<::std::string::String, #krate::Value> { ::core::unreachable!() }
                    fn as_any(&self) -> &(dyn ::core::any::Any + ::core::marker::Send + ::core::marker::Sync) { ::core::unreachable!() }
                    fn into_any_arc(self: ::std::sync::Arc<Self>) -> ::std::sync::Arc<dyn ::core::any::Any + ::core::marker::Send + ::core::marker::Sync> { ::core::unreachable!() }
                }
            },
            Trait::TypedObject => TokenStream::new(),
            Trait::AsFieldValue => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::AsFieldValue for #ident #ty_generics #where_clause {
                    fn as_field_value(&self) -> #krate::ObjectField<'_> {
                        ::core::unreachable!()
                    }
                }
            },
            Trait::TakeFieldValue => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::TakeFieldValue for #ident #ty_generics #where_clause {
                    fn take_field_value(&mut self) -> #krate::Value {
                        ::core::unreachable!()
                    }
                }
            },
            Trait::GraphQLType => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::schema::GraphQLType for #ident #ty_generics #where_clause {
                    fn type_name() -> ::std::borrow::Cow<'static, str> { ::core::unreachable!() }
                    fn register(_: &mut #krate::schema::TypeRegistry) { ::core::unreachable!() }
                }
            },
            Trait::InputType => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::schema::InputType for #ident #ty_generics #where_clause {}
            },
            Trait::OutputType => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::schema::OutputType for #ident #ty_generics #where_clause {}
            },
        })
        .collect()
}

/// The errors and a fallback impl.
pub(super) fn finish_errors(errors: &Errors, mut fallback: TokenStream) -> TokenStream {
    fallback.extend(errors.to_compile_errors());
    fallback
}

fn item_keyword(item: &Item) -> TokenStream {
    match item {
        Item::Enum(e) => e.enum_token.to_token_stream(),
        Item::Struct(s) => s.struct_token.to_token_stream(),
        Item::Union(u) => u.union_token.to_token_stream(),
        other => other.to_token_stream(),
    }
}

/// The derive's errors for an item of the wrong kind, with the fallback.
pub(super) fn wrong_item(item: &Item, message: &str, traits: &[Trait]) -> TokenStream {
    let err = syn::Error::new_spanned(item_keyword(item), message).to_compile_error();
    let fallback = match item {
        Item::Struct(s) => {
            let k = extract_crate_override(&s.attrs);
            let krate = k.as_ref().map_or(CratePath::Default, CratePath::Custom);
            fallback(krate, &s.ident, &s.generics, traits)
        }
        Item::Enum(e) => {
            let k = extract_crate_override(&e.attrs);
            let krate = k.as_ref().map_or(CratePath::Default, CratePath::Custom);
            fallback(krate, &e.ident, &e.generics, traits)
        }
        Item::Union(u) => {
            let k = extract_crate_override(&u.attrs);
            let krate = k.as_ref().map_or(CratePath::Default, CratePath::Custom);
            fallback(krate, &u.ident, &u.generics, traits)
        }
        _ => TokenStream::new(),
    };
    quote!(#fallback #err)
}

pub(super) fn check_dup(set: bool, span: Span, key: &str, errors: &mut Errors) -> bool {
    if set {
        errors.at(span, format!("`{key}` is given twice"));
        true
    } else {
        false
    }
}

// ---------------------------------------------------------------------------
// Union & Interface (shared member helpers)
// ---------------------------------------------------------------------------

pub(super) struct MemberVariant<'a> {
    pub(super) ident: &'a syn::Ident,
    pub(super) inner_ty: &'a Type,
    pub(super) unchecked: bool,
}

pub(super) fn parse_member_variants<'a>(
    item: &'a ItemEnum,
    derive_name: &str,
    errors: &mut Errors,
) -> Vec<MemberVariant<'a>> {
    let mut members = Vec::with_capacity(item.variants.len());
    for v in &item.variants {
        let mut unchecked = false;
        for_each_graphql_attr(&v.attrs, errors, |meta, errors| {
            if meta.path.is_ident("unchecked") {
                if !check_dup(unchecked, meta.path.span(), "unchecked", errors) {
                    unchecked = true;
                }
            } else {
                report_unknown_attr(
                    meta,
                    &format!("#[graphql] on a `{derive_name}` variant"),
                    &["unchecked"],
                    errors,
                );
            }
            Ok(())
        });
        match &v.fields {
            Fields::Unnamed(u) if u.unnamed.len() == 1 => {
                members.push(MemberVariant {
                    ident: &v.ident,
                    inner_ty: &u.unnamed[0].ty,
                    unchecked,
                });
            }
            _ => {
                errors.spanned(
                    v,
                    format!("`{derive_name}` variants must be single-field tuple variants like `Variant(Type)`"),
                );
            }
        }
    }
    members
}

fn emit_member_into_arms(
    members: &[MemberVariant<'_>],
    meta: MetaPath<'_>,
    server: CratePath<'_>,
    any_unchecked: bool,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    for m in members {
        emit::ident(out, "Self", cs);
        emit::colon2(out, cs);
        m.ident.to_tokens(out);
        emit::group(out, Delimiter::Parenthesis, cs, |p| {
            emit::ident(p, "__artemis_inner", cs);
        });
        emit::punct(out, '=', Spacing::Joint, cs);
        emit::punct(out, '>', Spacing::Alone, cs);
        emit::group(out, Delimiter::Parenthesis, cs, |tup| {
            server.emit(tup, cs);
            emit::colon2(tup, cs);
            emit::ident(tup, "IntoValue", cs);
            emit::colon2(tup, cs);
            emit::ident(tup, "into_value", cs);
            emit::group(tup, Delimiter::Parenthesis, cs, |a| {
                emit::ident(a, "__artemis_inner", cs);
            });
            emit::punct(tup, ',', Spacing::Alone, cs);
            let emit_type_name = |dst: &mut TokenStream| {
                emit::punct(dst, '<', Spacing::Alone, cs);
                m.inner_ty.to_tokens(dst);
                emit::ident(dst, "as", cs);
                meta.emit(dst, cs);
                emit::colon2(dst, cs);
                emit::ident(dst, "GraphQLType", cs);
                emit::punct(dst, '>', Spacing::Alone, cs);
                emit::colon2(dst, cs);
                emit::ident(dst, "type_name", cs);
                emit::group(dst, Delimiter::Parenthesis, cs, |_| {});
            };
            if !any_unchecked {
                emit_type_name(tup);
            } else if m.unchecked {
                quote! {
                    ::core::option::Option::<::std::borrow::Cow<'static, str>>::None
                }
                .to_tokens(tup);
            } else {
                emit::path(tup, &["core", "option", "Option", "Some"], cs);
                emit::group(tup, Delimiter::Parenthesis, cs, emit_type_name);
            }
        });
        emit::punct(out, ',', Spacing::Alone, cs);
    }
}

pub(super) fn emit_abstract_into_value_body(
    members: &[MemberVariant<'_>],
    meta: MetaPath<'_>,
    server: CratePath<'_>,
) -> TokenStream {
    if members.is_empty() {
        quote!(match self {})
    } else if members.iter().any(|m| m.unchecked) {
        let into_arms = lazy(|out| emit_member_into_arms(members, meta, server, true, out));
        quote! {
            let (mut __artemis_value, __artemis_typename) = match self {
                #into_arms
            };
            if let ::core::option::Option::Some(__artemis_typename) = __artemis_typename {
                if let #server::Value::Object(ref mut __artemis_map) = __artemis_value {
                    __artemis_map.insert(
                        ::std::string::String::from("__typename"),
                        #server::Value::String(__artemis_typename.into_owned()),
                    );
                }
            }
            __artemis_value
        }
    } else {
        let into_arms = lazy(|out| emit_member_into_arms(members, meta, server, false, out));
        quote! {
            let (mut __artemis_value, __artemis_typename) = match self {
                #into_arms
            };
            if let #server::Value::Object(ref mut __artemis_map) = __artemis_value {
                __artemis_map.insert(
                    ::std::string::String::from("__typename"),
                    #server::Value::String(__artemis_typename.into_owned()),
                );
            }
            __artemis_value
        }
    }
}
