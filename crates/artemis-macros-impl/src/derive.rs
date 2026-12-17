//! Unified derives: `#[derive(SimpleObject)]`, `#[derive(InputObject)]`,
//! `#[derive(Enum)]`, `#[derive(Scalar)]`, `#[derive(Union)]`, and
//! `#[derive(Interface)]`.
//!
//! Each derive emits:
//! - value conversions (`TypedObject`, `IntoValue`, `FromValue`,
//!   `AsFieldValue`, `TakeFieldValue`) against `artemis-server`;
//! - schema metadata (`artemis_server::schema::GraphQLType`, `OutputType`,
//!   `InputType`) so a type derived once works in schema-first, codegen,
//!   code-first, and hybrid subgraphs without depending on `artemis-code-first`;
//! - compile-time SDL checks when `#[graphql(schema = "...")]` or
//!   `[package.metadata.artemis] schema` is configured.

use proc_macro2::{Delimiter, Literal, Spacing, Span, TokenStream};
use quote::{ToTokens, TokenStreamExt, quote};
use syn::ext::IdentExt;
use syn::meta::ParseNestedMeta;
use syn::parse::ParseStream;
use syn::spanned::Spanned;
use syn::{Expr, Fields, Item, ItemEnum, ItemStruct, LitStr, Token, Type, bracketed};

use crate::check;
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    ArgDefault, DirectiveMask, Directives, MetaPath, emit_default_expr_to_ast,
    emit_implements_calls, emit_opt_desc, emit_type_fn, extract_doc_comment, ident_name,
    parse_rename_rule, push_syn_err,
};
use crate::names::{RenameRule, did_you_mean, strip_raw_owned};
use crate::sdl::{Kind, Loaded, Schema, SchemaSource, TypeInfo};
use crate::types::Shape;

/// A visible field of a `SimpleObject` struct (`ident` and GraphQL name).
pub(crate) struct OutputFieldRef<'a> {
    pub(crate) ident: &'a syn::Ident,
    pub(crate) gql_name: &'a str,
}

/// Emit `TypedObject`, `IntoValue` (for `T` and `Box<T>`), and `AsFieldValue`
/// for a named-field output struct.
#[allow(clippy::too_many_lines)]
pub(crate) fn emit_typed_object_impls(
    ident: &syn::Ident,
    generics: &syn::Generics,
    gql_name: &str,
    server: CratePath<'_>,
    visible_fields: &[OutputFieldRef<'_>],
) -> TokenStream {
    let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();
    let visible_count = visible_fields.len();

    let field_body = if visible_fields.is_empty() {
        quote! {
            let _ = __artemis_name;
            ::core::option::Option::None
        }
    } else {
        let arms = lazy(|out| {
            for f in visible_fields {
                let f_ident = f.ident;
                let f_name = f.gql_name;
                quote! {
                    #f_name => ::core::option::Option::Some(
                        #server::__private::Field1::new(&self.#f_ident).__artemis_field()
                    ),
                }
                .to_tokens(out);
            }
        });
        quote! {
            use #server::__private::{FieldTier1 as _, FieldTier2 as _};
            match __artemis_name {
                #arms
                _ => ::core::option::Option::None,
            }
        }
    };

    let take_body = if visible_fields.is_empty() {
        quote! {
            let _ = __artemis_name;
            ::core::option::Option::None
        }
    } else {
        let arms = lazy(|out| {
            for f in visible_fields {
                let f_ident = f.ident;
                let f_name = f.gql_name;
                quote! {
                    #f_name => ::core::option::Option::Some(
                        #server::__private::Take1::new(&mut self.#f_ident).__artemis_take()
                    ),
                }
                .to_tokens(out);
            }
        });
        quote! {
            use #server::__private::{TakeTier1 as _, TakeTier2 as _, TakeTier3 as _};
            match __artemis_name {
                #arms
                _ => ::core::option::Option::None,
            }
        }
    };

    let to_value_body = if visible_fields.is_empty() {
        quote! { #server::OrderedMap::new() }
    } else {
        let inserts = lazy(|out| {
            for f in visible_fields {
                let f_ident = f.ident;
                let f_name = f.gql_name;
                quote! {
                    __artemis_map.insert(
                        ::std::string::String::from(#f_name),
                        #server::__private::Field1::new(&self.#f_ident).__artemis_field().into_value(),
                    );
                }
                .to_tokens(out);
            }
        });
        quote! {
            use #server::__private::{FieldTier1 as _, FieldTier2 as _};
            let mut __artemis_map = #server::OrderedMap::with_capacity(#visible_count);
            #inserts
            __artemis_map
        }
    };

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #impl_generics #server::TypedObject for #ident #ty_generics #where_clause {
            #[inline]
            fn type_name(&self) -> &'static str {
                #gql_name
            }

            #[inline]
            fn field(&self, __artemis_name: &str) -> ::core::option::Option<#server::ObjectField<'_>> {
                #field_body
            }

            #[inline]
            fn take_field(&mut self, __artemis_name: &str) -> ::core::option::Option<#server::Value> {
                #take_body
            }

            fn to_value_object(&self) -> #server::OrderedMap<::std::string::String, #server::Value> {
                #to_value_body
            }

            #[inline]
            fn clone_arc(&self) -> ::core::option::Option<::std::sync::Arc<dyn #server::TypedObject>> {
                use #server::__private::{CloneTier1 as _, CloneTier2 as _};
                #server::__private::Clone1::new(self).__artemis_clone_arc()
            }

            #[inline]
            fn as_any(&self) -> &(dyn ::core::any::Any + ::core::marker::Send + ::core::marker::Sync) {
                self
            }

            #[inline]
            fn into_any_arc(
                self: ::std::sync::Arc<Self>,
            ) -> ::std::sync::Arc<dyn ::core::any::Any + ::core::marker::Send + ::core::marker::Sync> {
                self
            }
        }

        #[automatically_derived]
        impl #impl_generics #server::IntoValue for #ident #ty_generics #where_clause {
            #[inline]
            fn into_value(self) -> #server::Value {
                #server::Value::Typed(::std::sync::Arc::new(self))
            }
        }

        #[automatically_derived]
        impl #impl_generics #server::IntoValue for ::std::boxed::Box<#ident #ty_generics> #where_clause {
            #[inline]
            fn into_value(self) -> #server::Value {
                (*self).into_value()
            }
        }

        #[automatically_derived]
        impl #impl_generics #server::AsFieldValue for #ident #ty_generics #where_clause {
            #[inline]
            fn as_field_value(&self) -> #server::ObjectField<'_> {
                match <Self as #server::TypedObject>::clone_arc(self) {
                    ::core::option::Option::Some(__artemis_arc) => {
                        #server::ObjectField::Owned(#server::Value::Typed(__artemis_arc))
                    }
                    ::core::option::Option::None => #server::ObjectField::Owned(
                        #server::Value::Object(<Self as #server::TypedObject>::to_value_object(self)),
                    ),
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Shared `#[graphql(...)]` parsing helpers for the unified derives
// ---------------------------------------------------------------------------

/// Consume any remaining value (`= ...`) or parenthesized list (`(...)`) on an
/// unrecognized meta item so `parse_nested_meta` can keep scanning subsequent
/// items without emitting a cascading syntax error.
fn skip_meta_rest(meta: &ParseNestedMeta<'_>) {
    if meta.input.peek(Token![=]) {
        if let Ok(val) = meta.value() {
            let _: Result<TokenStream, _> = parse_until_comma(val);
        }
    } else if meta.input.peek(syn::token::Paren) {
        let _ = meta.parse_nested_meta(|_| Ok(()));
    }
}

fn parse_until_comma(input: ParseStream<'_>) -> syn::Result<TokenStream> {
    let mut out = TokenStream::new();
    while !input.is_empty() && !input.peek(Token![,]) {
        let tt: proc_macro2::TokenTree = input.parse()?;
        out.append(tt);
    }
    Ok(out)
}

fn parse_str_or_str_list(input: ParseStream<'_>) -> syn::Result<(Vec<LitStr>, Span, bool)> {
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

fn parse_schema_attr(meta: &ParseNestedMeta<'_>, errors: &mut Errors) -> Option<SchemaSource> {
    let val = match meta.value() {
        Ok(v) => v,
        Err(e) => {
            push_syn_err(errors, e);
            return None;
        }
    };
    if let Ok((items, span, is_list)) = parse_str_or_str_list(val) {
        if items.is_empty() {
            errors.at(
                span,
                "`schema` takes a path or a list of paths (files or directories, \
                 relative to the crate's Cargo.toml), e.g. schema = \"schema/app.graphql\"",
            );
            None
        } else if !is_list && items.len() == 1 {
            Some(SchemaSource::ExplicitOne(items[0].value(), span))
        } else {
            Some(SchemaSource::Explicit(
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
        None
    }
}

fn parse_resolvers_attr(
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

fn report_unknown_attr(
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

fn for_each_graphql_attr(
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

fn extract_crate_override(attrs: &[syn::Attribute]) -> Option<Type> {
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

fn load_schema_source(
    schema_source: Option<SchemaSource>,
    default_span: Span,
    errors: &mut Errors,
) -> Loaded {
    let source = schema_source.unwrap_or(SchemaSource::Crate(default_span));
    errors.take(source.load()).unwrap_or_default()
}

/// The SDL type a derive targets, if the schema is known and it exists
/// with the right kind.
fn sdl_type<'a>(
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

fn reject_generics(generics: &syn::Generics, derive: &str, errors: &mut Errors) {
    if !generics.params.is_empty() {
        errors.spanned(
            generics,
            format!("`{derive}` does not support generic types"),
        );
    }
}

/// A trait a derive implements (used for error-recovery fallback impls).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Trait {
    FromValue,
    IntoValue,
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
fn fallback(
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
            Trait::IntoValue => quote! {
                #[automatically_derived]
                impl #impl_generics #krate::IntoValue for #ident #ty_generics #where_clause {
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
fn finish_errors(errors: &Errors, mut fallback: TokenStream) -> TokenStream {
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
fn wrong_item(item: &Item, message: &str, traits: &[Trait]) -> TokenStream {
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

fn check_dup(set: bool, span: Span, key: &str, errors: &mut Errors) -> bool {
    if set {
        errors.at(span, format!("`{key}` is given twice"));
        true
    } else {
        false
    }
}

// ---------------------------------------------------------------------------
// SimpleObject
// ---------------------------------------------------------------------------

/// `#[derive(SimpleObject)]`.
#[allow(clippy::too_many_lines, clippy::items_after_statements)]
pub(crate) fn simple_object(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[
        Trait::TypedObject,
        Trait::IntoValue,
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

    let Fields::Named(named) = &s.fields else {
        errors.spanned(
            &s.fields,
            "`SimpleObject` needs named fields: each visible field is a GraphQL field of the same name (camelCased)",
        );
        return finish_errors(
            &errors,
            fallback(krate, &s.ident, &s.generics, FALLBACK_TRAITS),
        );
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

    let mut fields = Vec::with_capacity(named.named.len());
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
                report_unknown_attr(meta, "#[graphql] on an output field", FIELD_ALLOWED, errors);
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

// ---------------------------------------------------------------------------
// InputObject
// ---------------------------------------------------------------------------

/// `#[derive(InputObject)]`.
#[allow(clippy::too_many_lines, clippy::items_after_statements)]
pub(crate) fn input_object(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[Trait::FromValue, Trait::GraphQLType, Trait::InputType];
    const CONTAINER_ALLOWED: &[&str] = &[
        "name",
        "rename_all",
        "schema",
        "crate",
        "one_of",
        "inaccessible",
        "tag",
        "directive",
    ];
    const FIELD_ALLOWED: &[&str] = &[
        "name",
        "default",
        "default_sdl",
        "skip",
        "unchecked",
        "deprecation",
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
                "`InputObject` can only be derived for structs with named fields",
                FALLBACK_TRAITS,
            );
        }
        Err(e) => return e.to_compile_error(),
    };
    reject_generics(&s.generics, "InputObject", &mut errors);

    let mut name_override: Option<(String, Span)> = None;
    let mut rename_all: Option<RenameRule> = None;
    let mut schema_source: Option<SchemaSource> = None;
    let mut crate_override: Option<Type> = None;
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
        } else if directives.try_parse_meta_masked(meta, DirectiveMask::INPUT_OBJECT)? {
            // handled
        } else {
            report_unknown_attr(
                meta,
                "#[graphql] on an input object",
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

    let Fields::Named(named) = &s.fields else {
        errors.spanned(
            &s.fields,
            "`InputObject` needs named fields: each one is an input field of the same name (camelCased)",
        );
        return finish_errors(
            &errors,
            fallback(krate, &s.ident, &s.generics, FALLBACK_TRAITS),
        );
    };

    let rule = rename_all.unwrap_or(RenameRule::CamelCase);

    enum DefaultKind {
        None,
        Trait,
        Expr(Box<Expr>),
    }
    struct F<'a> {
        ident: &'a syn::Ident,
        ty: &'a Type,
        name: String,
        span: Span,
        desc: Option<String>,
        default: DefaultKind,
        default_sdl: Option<LitStr>,
        skip: bool,
        unchecked: bool,
        directives: Directives,
    }

    let mut fields = Vec::with_capacity(named.named.len());
    for field in &named.named {
        let ident = field.ident.as_ref().expect("named field");
        let mut f_name: Option<(String, Span, Span)> = None;
        let mut default = DefaultKind::None;
        let mut default_sdl: Option<(LitStr, Span)> = None;
        let mut skip = false;
        let mut unchecked: Option<Span> = None;
        let mut f_dirs = Directives::default();

        for_each_graphql_attr(&field.attrs, &mut errors, |meta, errors| {
            if meta.path.is_ident("name") {
                let lit: LitStr = meta.value()?.parse()?;
                if !check_dup(f_name.is_some(), meta.path.span(), "name", errors) {
                    f_name = Some((lit.value(), lit.span(), meta.path.span()));
                }
            } else if meta.path.is_ident("default") {
                let was_set = !matches!(default, DefaultKind::None);
                if meta.input.peek(Token![=]) {
                    let expr: Expr = meta.value()?.parse()?;
                    if was_set {
                        errors.at(
                            meta.path.span(),
                            "`default` is given twice: keep `default` (for `Default::default()`) or `default = <expr>`",
                        );
                    } else {
                        default = DefaultKind::Expr(Box::new(expr));
                    }
                } else if was_set {
                    errors.at(
                        meta.path.span(),
                        "`default` is given twice: keep `default` (for `Default::default()`) or `default = <expr>`",
                    );
                } else {
                    default = DefaultKind::Trait;
                }
            } else if meta.path.is_ident("default_sdl") {
                let lit: LitStr = meta.value()?.parse()?;
                if !check_dup(
                    default_sdl.is_some(),
                    meta.path.span(),
                    "default_sdl",
                    errors,
                ) {
                    if let Err(e) = crate::meta::validate_const_value(&lit) {
                        push_syn_err(errors, e);
                    }
                    default_sdl = Some((lit, meta.path.span()));
                }
            } else if meta.path.is_ident("skip") {
                if !check_dup(skip, meta.path.span(), "skip", errors) {
                    skip = true;
                }
            } else if meta.path.is_ident("unchecked") {
                if !check_dup(unchecked.is_some(), meta.path.span(), "unchecked", errors) {
                    unchecked = Some(meta.path.span());
                }
            } else if !f_dirs.try_parse_meta_masked(meta, DirectiveMask::INPUT_VALUE)? {
                report_unknown_attr(meta, "#[graphql] on an input field", FIELD_ALLOWED, errors);
            }
            Ok(())
        });

        let name_key_span = f_name.as_ref().map(|(_, _, k)| *k);
        let (name, span) = match f_name {
            Some((n, s, _)) => (n, s),
            None => (
                rule.apply_owned(strip_raw_owned(ident.to_string())),
                ident.span(),
            ),
        };
        if skip {
            if !matches!(default, DefaultKind::None) {
                errors.at(
                    span,
                    "`skip` fields always use `Default::default()`; remove `default`",
                );
            }
            if let Some((_, key_span)) = &default_sdl {
                errors.at(
                    *key_span,
                    "`skip` fields are not read from the input; remove `default_sdl`",
                );
            }
            if let Some(key_span) = name_key_span {
                errors.at(
                    key_span,
                    "`skip` fields are not read from the input; remove `name`",
                );
            }
            if let Some(unchecked_span) = unchecked {
                errors.at(
                    unchecked_span,
                    "`skip` fields are not read from the input; remove `unchecked`",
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
            if let Some(prev) = fields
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
        }

        fields.push(F {
            ident,
            ty: &field.ty,
            name,
            span,
            desc: extract_doc_comment(&field.attrs),
            default,
            default_sdl: default_sdl.map(|(lit, _)| lit),
            skip,
            unchecked: unchecked.is_some(),
            directives: f_dirs,
        });
    }

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    let mut sdl_asserts = TokenStream::new();
    if let Some(schema) = &loaded.schema
        && let Some(info) = sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::InputObject,
            "InputObject",
            &mut errors,
        )
    {
        for f in fields.iter().filter(|f| !f.skip) {
            match info.input_field(&f.name) {
                None => errors.at(
                    f.span,
                    format!(
                        "input type `{type_name}` has no field `{}`{}",
                        f.name,
                        did_you_mean(&f.name, info.input_fields.iter().map(|i| i.name.as_str()))
                    ),
                ),
                Some(i) => {
                    if let Err(e) = check::input(
                        &schema.index,
                        &i.ty,
                        &Shape::of(f.ty),
                        i.has_default || !matches!(f.default, DefaultKind::None),
                    ) {
                        errors.spanned(f.ty, format!("input field `{type_name}.{}`: {e}", f.name));
                    } else if !f.unchecked {
                        let coord = format!("input field `{type_name}.{}`", f.name);
                        check::emit_input_assert(
                            krate,
                            &schema.index,
                            i.ty.as_ast(),
                            f.ty,
                            &coord,
                            &mut sdl_asserts,
                        );
                    }
                }
            }
        }
        for i in info.input_fields.iter().filter(|i| i.is_required()) {
            if !fields.iter().any(|f| !f.skip && f.name == i.name) {
                errors.at(
                    s.ident.span(),
                    format!(
                        "input type `{type_name}` has a required field `{}: {}` and the struct has no field for it",
                        i.name, i.ty
                    ),
                );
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

    let empty = TokenStream::new();
    let inits = lazy(|out| {
        let cs = Span::call_site();
        for f in &fields {
            f.ident.to_tokens(out);
            emit::punct(out, ':', Spacing::Alone, cs);
            if f.skip {
                emit::path(out, &["core", "default", "Default", "default"], cs);
                emit::empty_parens(out, &empty, cs);
            } else {
                krate.emit(out, cs);
                emit::colon2(out, cs);
                let helper = if matches!(f.default, DefaultKind::None) {
                    "input_field"
                } else {
                    "input_field_or_else"
                };
                emit::ident(out, helper, cs);
                emit::colon2(out, cs);
                emit::punct(out, '<', Spacing::Alone, cs);
                f.ty.to_tokens(out);
                emit::punct(out, '>', Spacing::Alone, cs);
                emit::group(out, Delimiter::Parenthesis, cs, |a| {
                    emit::ident(a, "__artemis_object", cs);
                    emit::punct(a, ',', Spacing::Alone, cs);
                    emit::str_lit(a, &type_name, cs);
                    emit::punct(a, ',', Spacing::Alone, cs);
                    emit::str_lit(a, &f.name, cs);
                    match &f.default {
                        DefaultKind::None => {}
                        DefaultKind::Trait => {
                            emit::punct(a, ',', Spacing::Alone, cs);
                            emit::punct(a, '|', Spacing::Joint, cs);
                            emit::punct(a, '|', Spacing::Alone, cs);
                            emit::path(a, &["core", "default", "Default", "default"], cs);
                            emit::empty_parens(a, &empty, cs);
                        }
                        DefaultKind::Expr(expr) => {
                            emit::punct(a, ',', Spacing::Alone, cs);
                            emit::punct(a, '|', Spacing::Joint, cs);
                            emit::punct(a, '|', Spacing::Alone, cs);
                            expr.to_tokens(a);
                        }
                    }
                });
                emit::punct(out, '?', Spacing::Alone, cs);
            }
            emit::punct(out, ',', Spacing::Alone, cs);
        }
    });

    let meta = MetaPath::ServerSchema(krate);
    let register_field_types = lazy(|out| {
        for f in fields.iter().filter(|f| !f.skip && !f.unchecked) {
            emit_type_fn(
                meta,
                "register_input",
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
                emit::ident(a, "InputValueMeta", cs);
                emit::colon2(a, cs);
                emit::ident(a, "new", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |n| {
                    emit::str_lit(n, &f.name, cs);
                    emit::punct(n, ',', Spacing::Alone, cs);
                    emit_type_fn(meta, "input_type_ref", f.ty, None, false, n);
                });
                emit_opt_desc(f.desc.as_deref(), a);
                if let Some(sdl) = &f.default_sdl {
                    emit::punct(a, '.', Spacing::Alone, cs);
                    emit::ident(a, "default_value", cs);
                    emit::group(a, Delimiter::Parenthesis, cs, |d| {
                        meta.emit(d, cs);
                        emit::colon2(d, cs);
                        emit::ident(d, "parse_const_value", cs);
                        emit::group(d, Delimiter::Parenthesis, cs, |s| sdl.to_tokens(s));
                    });
                } else if let DefaultKind::Expr(expr) = &f.default {
                    emit::punct(a, '.', Spacing::Alone, cs);
                    emit::ident(a, "default_value", cs);
                    emit::group(a, Delimiter::Parenthesis, cs, |d| {
                        emit_default_expr_to_ast(expr, meta, krate, d);
                    });
                }
                f.directives.emit_calls(meta, a);
            });
        }
    });
    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| directives.emit_calls(meta, out));
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::FromValue for #ident {
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                let __artemis_object = #krate::input_object(__artemis_value, #type_name)?;
                ::core::result::Result::Ok(Self { #inits })
            }
        }

        #[automatically_derived]
        impl #krate::FromValue for ::std::boxed::Box<#ident> {
            #[inline]
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                <#ident as #krate::FromValue>::from_value(__artemis_value)
                    .map(::std::boxed::Box::new)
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
                #register_field_types
                __artemis_registry.register_input_object(
                    #meta::InputObjectMeta::new(#type_name)
                        #container_desc_call
                        #container_dir_calls
                        #field_meta_exprs
                );
            }
        }

        #[automatically_derived]
        impl #meta::InputType for #ident {}

        #tracking
    }
}

// ---------------------------------------------------------------------------
// Enum
// ---------------------------------------------------------------------------

/// `#[derive(Enum)]`.
#[allow(clippy::too_many_lines, clippy::items_after_statements)]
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
    let e: ItemEnum = match syn::parse2::<Item>(item) {
        Ok(Item::Enum(e)) => e,
        Ok(other) => {
            return wrong_item(
                &other,
                "`Enum` can only be derived for enums with unit variants",
                FALLBACK_TRAITS,
            );
        }
        Err(e) => return e.to_compile_error(),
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
    let value_meta_exprs = lazy(|out| {
        let cs = Span::call_site();
        for v in &variants {
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "value", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                meta.emit(a, cs);
                emit::colon2(a, cs);
                emit::ident(a, "EnumValueMeta", cs);
                emit::colon2(a, cs);
                emit::ident(a, "new", cs);
                emit::group(a, Delimiter::Parenthesis, cs, |n| {
                    emit::str_lit(n, &v.name, cs);
                });
                emit_opt_desc(v.desc.as_deref(), a);
                v.directives.emit_calls(meta, a);
            });
        }
    });
    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| directives.emit_calls(meta, out));
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::FromValue for #ident {
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                match #krate::enum_value(__artemis_value, #type_name)? {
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
                #krate::Value::Enum(::std::string::String::from(match self { #into }))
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

            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#type_name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                __artemis_registry.register_enum(
                    #meta::EnumMeta::new(#type_name)
                        #container_desc_call
                        #container_dir_calls
                        #value_meta_exprs
                );
            }
        }
        #[automatically_derived]
        impl #meta::InputType for #ident {}
        #[automatically_derived]
        impl #meta::OutputType for #ident {}
        #tracking
    }
}

// ---------------------------------------------------------------------------
// Scalar
// ---------------------------------------------------------------------------

/// `#[derive(Scalar)]`.
#[allow(clippy::too_many_lines)]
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
    let has_coercer_attr = serialize.is_some() || parse.is_some();

    let (inner_ty, construct) = match &s.fields {
        Fields::Unnamed(f) if f.unnamed.len() == 1 => (&f.unnamed[0].ty, None),
        Fields::Named(f) if f.named.len() == 1 => {
            let id = f.named[0].ident.as_ref().expect("named");
            (&f.named[0].ty, Some(id))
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
            return finish_errors(&errors, scalar_fallback(krate, &s, has_coercer_attr));
        }
    };

    match (&serialize, &parse) {
        (Some((_, span)), None) => {
            errors.at(*span, "`serialize` needs `parse` too (both or neither)");
        }
        (None, Some((_, span))) => {
            errors.at(*span, "`parse` needs `serialize` too (both or neither)");
        }
        _ => {}
    }

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    if let Some(schema) = &loaded.schema
        && sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::Scalar,
            "Scalar",
            &mut errors,
        )
        .is_some()
        && crate::sdl::SchemaIndex::is_builtin_scalar(&type_name)
        && serialize.is_some()
    {
        errors.at(
            name_span,
            format!("`{type_name}` is a built-in scalar; its coercion cannot be replaced"),
        );
    }

    if !errors.is_empty() {
        return finish_errors(&errors, scalar_fallback(krate, &s, has_coercer_attr));
    }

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
        if let (Some((ser, _)), Some((par, _))) = (&serialize, &parse) {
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
    let register_coercer = if let (Some((ser, _)), Some((par, _))) = (&serialize, &parse) {
        quote! {
            __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                __artemis_builder.scalar(#type_name, #ser, #par)
            });
        }
    } else {
        quote! {
            __artemis_registry.add_registration(|__artemis_builder: #krate::ServerBuilder| {
                __artemis_builder.scalar(
                    #type_name,
                    |__artemis_value: &#krate::Value| ::core::result::Result::<_, #krate::Error>::Ok(__artemis_value.clone()),
                    |__artemis_value: &#krate::Value| ::core::result::Result::<_, #krate::Error>::Ok(__artemis_value.clone()),
                )
            });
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

// ---------------------------------------------------------------------------
// Union & Interface (shared member helpers)
// ---------------------------------------------------------------------------

struct MemberVariant<'a> {
    ident: &'a syn::Ident,
    inner_ty: &'a Type,
    unchecked: bool,
}

fn parse_member_variants<'a>(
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
            emit::punct(tup, '<', Spacing::Alone, cs);
            m.inner_ty.to_tokens(tup);
            emit::ident(tup, "as", cs);
            meta.emit(tup, cs);
            emit::colon2(tup, cs);
            emit::ident(tup, "GraphQLType", cs);
            emit::punct(tup, '>', Spacing::Alone, cs);
            emit::colon2(tup, cs);
            emit::ident(tup, "type_name", cs);
            emit::group(tup, Delimiter::Parenthesis, cs, |_| {});
        });
        emit::punct(out, ',', Spacing::Alone, cs);
    }
}

fn emit_abstract_into_value_body(
    members: &[MemberVariant<'_>],
    meta: MetaPath<'_>,
    server: CratePath<'_>,
) -> TokenStream {
    if members.is_empty() {
        quote!(match self {})
    } else {
        let into_arms = lazy(|out| emit_member_into_arms(members, meta, server, out));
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

// ---------------------------------------------------------------------------
// Union
// ---------------------------------------------------------------------------

/// `#[derive(Union)]`.
#[allow(clippy::too_many_lines)]
pub(crate) fn union(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[Trait::IntoValue, Trait::GraphQLType, Trait::OutputType];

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
        for m in &members {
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
        for m in &members {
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

// ---------------------------------------------------------------------------
// Interface
// ---------------------------------------------------------------------------

struct InterfaceArg {
    name: String,
    name_span: Span,
    ty: Type,
    desc: Option<String>,
    default: Option<ArgDefault>,
    directives: Directives,
}

struct InterfaceField {
    name: String,
    name_span: Span,
    ty: Type,
    desc: Option<String>,
    args: Vec<InterfaceArg>,
    directives: Directives,
}

/// `#[derive(Interface)]`.
#[allow(clippy::too_many_lines)]
pub(crate) fn interface(item: TokenStream) -> TokenStream {
    const FALLBACK_TRAITS: &[Trait] = &[Trait::IntoValue, Trait::GraphQLType, Trait::OutputType];

    let mut errors = Errors::default();
    let e: ItemEnum = match syn::parse2::<Item>(item) {
        Ok(Item::Enum(e)) => e,
        Ok(other) => {
            return wrong_item(
                &other,
                "`Interface` can only be derived for enums with single-field tuple variants",
                FALLBACK_TRAITS,
            );
        }
        Err(e) => return e.to_compile_error(),
    };
    reject_generics(&e.generics, "Interface", &mut errors);

    let mut name_override: Option<(String, Span)> = None;
    let mut schema_source: Option<SchemaSource> = None;
    let mut crate_override: Option<Type> = None;
    let mut directives = Directives::default();
    let mut implements: Vec<LitStr> = Vec::new();
    let mut iface_fields: Vec<InterfaceField> = Vec::new();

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
        } else if meta.path.is_ident("implements") {
            let s: LitStr = meta.value()?.parse()?;
            implements.push(s);
        } else if meta.path.is_ident("crate") {
            let ty: Type = meta.value()?.parse()?;
            if !check_dup(crate_override.is_some(), meta.path.span(), "crate", errors) {
                crate_override = Some(ty);
            }
        } else if meta.path.is_ident("server_crate") {
            skip_meta_rest(meta);
            errors.spanned(&meta.path, "use `crate` instead of `server_crate`");
        } else if meta.path.is_ident("field") {
            let mut f_name: Option<LitStr> = None;
            let mut f_ty: Option<Type> = None;
            let mut f_desc: Option<String> = None;
            let mut f_args: Vec<InterfaceArg> = Vec::new();
            let mut f_dirs = Directives::default();

            meta.parse_nested_meta(|nested| {
                if nested.path.is_ident("name") {
                    let s: LitStr = nested.value()?.parse()?;
                    if f_name.is_some() {
                        return Err(nested.error("`name` cannot be specified more than once"));
                    }
                    f_name = Some(s);
                    Ok(())
                } else if nested.path.is_ident("ty") {
                    let s: LitStr = nested.value()?.parse()?;
                    if f_ty.is_some() {
                        return Err(nested.error("`ty` cannot be specified more than once"));
                    }
                    f_ty = Some(s.parse()?);
                    Ok(())
                } else if nested.path.is_ident("desc") {
                    let s: LitStr = nested.value()?.parse()?;
                    if f_desc.is_some() {
                        return Err(nested.error("`desc` cannot be specified more than once"));
                    }
                    f_desc = Some(s.value());
                    Ok(())
                } else if nested.path.is_ident("arg") {
                    let mut a_name: Option<LitStr> = None;
                    let mut a_ty: Option<Type> = None;
                    let mut a_desc: Option<String> = None;
                    let mut a_default: Option<ArgDefault> = None;
                    let mut a_dirs = Directives::default();

                    nested.parse_nested_meta(|am| {
                        if am.path.is_ident("name") {
                            let s: LitStr = am.value()?.parse()?;
                            if a_name.is_some() {
                                return Err(am.error("`name` cannot be specified more than once"));
                            }
                            a_name = Some(s);
                            Ok(())
                        } else if am.path.is_ident("ty") {
                            let s: LitStr = am.value()?.parse()?;
                            if a_ty.is_some() {
                                return Err(am.error("`ty` cannot be specified more than once"));
                            }
                            a_ty = Some(s.parse()?);
                            Ok(())
                        } else if am.path.is_ident("desc") {
                            let s: LitStr = am.value()?.parse()?;
                            if a_desc.is_some() {
                                return Err(am.error("`desc` cannot be specified more than once"));
                            }
                            a_desc = Some(s.value());
                            Ok(())
                        } else if am.path.is_ident("default") {
                            let expr: Expr = am.value()?.parse()?;
                            ArgDefault::set_expr(&mut a_default, expr, am.path.span())
                        } else if am.path.is_ident("default_sdl") {
                            let lit: LitStr = am.value()?.parse()?;
                            ArgDefault::set_sdl(&mut a_default, lit, am.path.span())
                        } else if a_dirs.try_parse_meta_masked(&am, DirectiveMask::INPUT_VALUE)? {
                            Ok(())
                        } else {
                            Err(am.error("unknown attribute inside `arg(...)`"))
                        }
                    })?;

                    let a_name = a_name
                        .ok_or_else(|| nested.error("`arg(...)` requires `name = \"...\"`"))?;
                    let a_ty =
                        a_ty.ok_or_else(|| nested.error("`arg(...)` requires `ty = \"...\"`"))?;
                    f_args.push(InterfaceArg {
                        name_span: a_name.span(),
                        name: a_name.value(),
                        ty: a_ty,
                        desc: a_desc,
                        default: a_default,
                        directives: a_dirs,
                    });
                    Ok(())
                } else if f_dirs.try_parse_meta_masked(&nested, DirectiveMask::FIELD)? {
                    Ok(())
                } else {
                    Err(nested.error("unknown attribute inside `field(...)`"))
                }
            })?;

            let f_name =
                f_name.ok_or_else(|| meta.error("`field(...)` requires `name = \"...\"`"))?;
            let f_ty = f_ty.ok_or_else(|| meta.error("`field(...)` requires `ty = \"...\"`"))?;
            iface_fields.push(InterfaceField {
                name_span: f_name.span(),
                name: f_name.value(),
                ty: f_ty,
                desc: f_desc,
                args: f_args,
                directives: f_dirs,
            });
        } else if directives.try_parse_meta_masked(meta, DirectiveMask::INTERFACE)? {
            // handled
        } else {
            skip_meta_rest(meta);
            errors.spanned(&meta.path, "unknown attribute on `Interface`");
        }
        Ok(())
    });

    let krate = crate_override
        .as_ref()
        .map_or(CratePath::Default, CratePath::Custom);
    let (type_name, name_span) =
        name_override.unwrap_or_else(|| (ident_name(&e.ident), e.ident.span()));
    let container_desc = extract_doc_comment(&e.attrs);
    let members = parse_member_variants(&e, "Interface", &mut errors);

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
    let mut sdl_asserts = TokenStream::new();
    if let Some(schema) = &loaded.schema
        && let Some(info) = sdl_type(
            schema,
            &type_name,
            name_span,
            Kind::Interface,
            "Interface",
            &mut errors,
        )
    {
        let implementors = schema.index.interface_implementors(&type_name);
        for m in &members {
            if !m.unchecked {
                check::emit_interface_member_assert(
                    krate,
                    &type_name,
                    &implementors,
                    &m.ident.to_string(),
                    m.inner_ty,
                    &mut sdl_asserts,
                );
            }
        }
        for imp_lit in &implements {
            let parent = imp_lit.value();
            if !info.interfaces.iter().any(|i| i == &parent) {
                errors.at(
                    imp_lit.span(),
                    format!("interface `{type_name}` does not implement `{parent}` in the schema"),
                );
            }
        }
        for f in &iface_fields {
            match info.field(&f.name) {
                None => errors.at(
                    f.name_span,
                    format!(
                        "interface `{type_name}` has no field `{}`{}",
                        f.name,
                        did_you_mean(&f.name, info.fields.iter().map(|s| s.name.as_str()))
                    ),
                ),
                Some(sdl_field) => {
                    if let Err(err) = check::output(&schema.index, &sdl_field.ty, &Shape::of(&f.ty))
                    {
                        errors.spanned(
                            &f.ty,
                            format!("interface field `{type_name}.{}`: {err}", f.name),
                        );
                    } else {
                        let coord = format!("interface field `{type_name}.{}`", f.name);
                        check::emit_output_assert(
                            krate,
                            &schema.index,
                            sdl_field.ty.as_ast(),
                            &f.ty,
                            &coord,
                            &mut sdl_asserts,
                        );
                    }
                    for arg in &f.args {
                        match sdl_field.args.iter().find(|a| a.name == arg.name) {
                            None => errors.at(
                                arg.name_span,
                                format!(
                                    "interface field `{type_name}.{}` has no argument `{}`{}",
                                    f.name,
                                    arg.name,
                                    did_you_mean(
                                        &arg.name,
                                        sdl_field.args.iter().map(|a| a.name.as_str()),
                                    )
                                ),
                            ),
                            Some(sdl_arg) => {
                                if let Err(err) = check::input(
                                    &schema.index,
                                    &sdl_arg.ty,
                                    &Shape::of(&arg.ty),
                                    sdl_arg.has_default || arg.default.is_some(),
                                ) {
                                    errors.spanned(
                                        &arg.ty,
                                        format!(
                                            "argument `{}` of interface field `{type_name}.{}`: {err}",
                                            arg.name, f.name
                                        ),
                                    );
                                } else {
                                    let coord = format!(
                                        "argument `{}` of interface field `{type_name}.{}`",
                                        arg.name, f.name
                                    );
                                    check::emit_input_assert(
                                        krate,
                                        &schema.index,
                                        sdl_arg.ty.as_ast(),
                                        &arg.ty,
                                        &coord,
                                        &mut sdl_asserts,
                                    );
                                }
                            }
                        }
                    }
                    for sdl_arg in sdl_field.args.iter().filter(|a| a.is_required()) {
                        if !f.args.iter().any(|a| a.name == sdl_arg.name) {
                            errors.at(
                                f.name_span,
                                format!(
                                    "interface field `{type_name}.{}` has a required argument `{}: {}` missing from `field(...)`",
                                    f.name, sdl_arg.name, sdl_arg.ty
                                ),
                            );
                        }
                    }
                }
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
        let cs = Span::call_site();
        for m in &members {
            emit_type_fn(
                meta,
                "register_output",
                m.inner_ty,
                Some("__artemis_registry"),
                true,
                out,
            );
            emit::ident(out, "__artemis_registry", cs);
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "add_interface_impl", cs);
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
                emit::punct(a, ',', Spacing::Alone, cs);
                emit::str_lit(a, &type_name, cs);
            });
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });

    let register_field_types = lazy(|out| {
        for f in &iface_fields {
            emit_type_fn(
                meta,
                "register_output",
                &f.ty,
                Some("__artemis_registry"),
                true,
                out,
            );
            for a in &f.args {
                emit_type_fn(
                    meta,
                    "register_input",
                    &a.ty,
                    Some("__artemis_registry"),
                    true,
                    out,
                );
            }
        }
    });

    let field_meta_exprs = lazy(|out| {
        let cs = Span::call_site();
        for f in &iface_fields {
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
                    emit_type_fn(meta, "output_type_ref", &f.ty, None, false, n);
                });
                emit_opt_desc(f.desc.as_deref(), a);
                for arg in &f.args {
                    emit::punct(a, '.', Spacing::Alone, cs);
                    emit::ident(a, "arg", cs);
                    emit::group(a, Delimiter::Parenthesis, cs, |aa| {
                        meta.emit(aa, cs);
                        emit::colon2(aa, cs);
                        emit::ident(aa, "InputValueMeta", cs);
                        emit::colon2(aa, cs);
                        emit::ident(aa, "new", cs);
                        emit::group(aa, Delimiter::Parenthesis, cs, |an| {
                            emit::str_lit(an, &arg.name, cs);
                            emit::punct(an, ',', Spacing::Alone, cs);
                            emit_type_fn(meta, "input_type_ref", &arg.ty, None, false, an);
                        });
                        emit_opt_desc(arg.desc.as_deref(), aa);
                        if let Some(def) = &arg.default {
                            def.emit_call(meta, krate, aa);
                        }
                        arg.directives.emit_calls(meta, aa);
                    });
                }
                f.directives.emit_calls(meta, a);
            });
        }
    });

    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let container_dir_calls = lazy(|out| directives.emit_calls(meta, out));
    let implements_calls = lazy(|out| emit_implements_calls(&implements, out));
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
                #register_field_types
                __artemis_registry.register_interface(
                    #meta::InterfaceMeta::new(#type_name)
                        #container_desc_call
                        #implements_calls
                        #container_dir_calls
                        #field_meta_exprs
                );
                #register_members
            }
        }

        #[automatically_derived]
        impl #meta::OutputType for #ident {}

        #tracking
    }
}
