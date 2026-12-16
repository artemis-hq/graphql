//! Unified derives: `#[derive(SimpleObject)]`, `#[derive(InputObject)]`,
//! `#[derive(Enum)]`, and `#[derive(Scalar)]`.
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
    DirectiveMask, Directives, MetaPath, emit_default_expr_to_ast, emit_opt_str,
    emit_static_str_slice, emit_str_slice, emit_type_fn, extract_doc_comment, ident_name,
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
    let empty = TokenStream::new();

    let field_body = lazy(|out| {
        let cs = Span::call_site();
        if visible_fields.is_empty() {
            emit::ident(out, "let", cs);
            emit::ident(out, "_", cs);
            emit::punct(out, '=', Spacing::Alone, cs);
            emit::ident(out, "__artemis_name", cs);
            emit::punct(out, ';', Spacing::Alone, cs);
            emit::path(out, &["core", "option", "Option", "None"], cs);
            return;
        }
        emit::ident(out, "use", cs);
        server.emit(out, cs);
        emit::colon2(out, cs);
        emit::ident(out, "__private", cs);
        emit::colon2(out, cs);
        emit::group(out, Delimiter::Brace, cs, |u| {
            emit::ident(u, "Field1", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "__artemis_f", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, "FieldTier1", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, "FieldTier2", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
        });
        emit::punct(out, ';', Spacing::Alone, cs);
        emit::path(out, &["core", "option", "Option", "Some"], cs);
        emit::group(out, Delimiter::Parenthesis, cs, |some| {
            emit::ident(some, "match", cs);
            emit::ident(some, "__artemis_name", cs);
            emit::group(some, Delimiter::Brace, cs, |arms| {
                for f in visible_fields {
                    emit::str_lit(arms, f.gql_name, cs);
                    emit::punct(arms, '=', Spacing::Joint, cs);
                    emit::punct(arms, '>', Spacing::Alone, cs);
                    emit::ident(arms, "__artemis_f", cs);
                    emit::colon2(arms, cs);
                    emit::ident(arms, "new", cs);
                    emit::group(arms, Delimiter::Parenthesis, cs, |a| {
                        emit::punct(a, '&', Spacing::Alone, cs);
                        emit::ident(a, "self", cs);
                        emit::punct(a, '.', Spacing::Alone, cs);
                        f.ident.to_tokens(a);
                    });
                    emit::punct(arms, '.', Spacing::Alone, cs);
                    emit::ident(arms, "__artemis_field", cs);
                    emit::empty_parens(arms, &empty, cs);
                    emit::punct(arms, ',', Spacing::Alone, cs);
                }
                emit::ident(arms, "_", cs);
                emit::punct(arms, '=', Spacing::Joint, cs);
                emit::punct(arms, '>', Spacing::Alone, cs);
                emit::ident(arms, "return", cs);
                emit::path(arms, &["core", "option", "Option", "None"], cs);
                emit::punct(arms, ',', Spacing::Alone, cs);
            });
        });
    });

    let take_body = lazy(|out| {
        let cs = Span::call_site();
        if visible_fields.is_empty() {
            emit::ident(out, "let", cs);
            emit::ident(out, "_", cs);
            emit::punct(out, '=', Spacing::Alone, cs);
            emit::ident(out, "__artemis_name", cs);
            emit::punct(out, ';', Spacing::Alone, cs);
            emit::path(out, &["core", "option", "Option", "None"], cs);
            return;
        }
        emit::ident(out, "use", cs);
        server.emit(out, cs);
        emit::colon2(out, cs);
        emit::ident(out, "__private", cs);
        emit::colon2(out, cs);
        emit::group(out, Delimiter::Brace, cs, |u| {
            emit::ident(u, "Take1", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "__artemis_t", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, "TakeTier1", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, "TakeTier2", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, "TakeTier3", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, "TakeTier4", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
        });
        emit::punct(out, ';', Spacing::Alone, cs);
        emit::path(out, &["core", "option", "Option", "Some"], cs);
        emit::group(out, Delimiter::Parenthesis, cs, |some| {
            emit::ident(some, "match", cs);
            emit::ident(some, "__artemis_name", cs);
            emit::group(some, Delimiter::Brace, cs, |arms| {
                for f in visible_fields {
                    emit::str_lit(arms, f.gql_name, cs);
                    emit::punct(arms, '=', Spacing::Joint, cs);
                    emit::punct(arms, '>', Spacing::Alone, cs);
                    emit::ident(arms, "__artemis_t", cs);
                    emit::colon2(arms, cs);
                    emit::ident(arms, "new", cs);
                    emit::group(arms, Delimiter::Parenthesis, cs, |a| {
                        emit::punct(a, '&', Spacing::Alone, cs);
                        emit::ident(a, "mut", cs);
                        emit::ident(a, "self", cs);
                        emit::punct(a, '.', Spacing::Alone, cs);
                        f.ident.to_tokens(a);
                    });
                    emit::punct(arms, '.', Spacing::Alone, cs);
                    emit::ident(arms, "__artemis_take", cs);
                    emit::empty_parens(arms, &empty, cs);
                    emit::punct(arms, ',', Spacing::Alone, cs);
                }
                emit::ident(arms, "_", cs);
                emit::punct(arms, '=', Spacing::Joint, cs);
                emit::punct(arms, '>', Spacing::Alone, cs);
                emit::ident(arms, "return", cs);
                emit::path(arms, &["core", "option", "Option", "None"], cs);
                emit::punct(arms, ',', Spacing::Alone, cs);
            });
        });
    });

    let to_value_body = lazy(|out| {
        let cs = Span::call_site();
        if visible_fields.is_empty() {
            server.emit(out, cs);
            emit::colon2(out, cs);
            emit::ident(out, "OrderedMap", cs);
            emit::colon2(out, cs);
            emit::ident(out, "new", cs);
            emit::empty_parens(out, &empty, cs);
            return;
        }
        emit::ident(out, "use", cs);
        server.emit(out, cs);
        emit::colon2(out, cs);
        emit::ident(out, "__private", cs);
        emit::colon2(out, cs);
        emit::group(out, Delimiter::Brace, cs, |u| {
            emit::ident(u, "Field1", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "__artemis_f", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, "FieldTier1", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, "FieldTier2", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "_", cs);
            emit::punct(u, ',', Spacing::Alone, cs);
            emit::ident(u, "object_map", cs);
            emit::ident(u, "as", cs);
            emit::ident(u, "__artemis_om", cs);
        });
        emit::punct(out, ';', Spacing::Alone, cs);
        emit::ident(out, "__artemis_om", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |call| {
            emit::group(call, Delimiter::Bracket, cs, |arr| {
                for (i, f) in visible_fields.iter().enumerate() {
                    if i > 0 {
                        emit::punct(arr, ',', Spacing::Alone, cs);
                    }
                    emit::group(arr, Delimiter::Parenthesis, cs, |pair| {
                        emit::str_lit(pair, f.gql_name, cs);
                        emit::punct(pair, ',', Spacing::Alone, cs);
                        emit::ident(pair, "__artemis_f", cs);
                        emit::colon2(pair, cs);
                        emit::ident(pair, "new", cs);
                        emit::group(pair, Delimiter::Parenthesis, cs, |a| {
                            emit::punct(a, '&', Spacing::Alone, cs);
                            emit::ident(a, "self", cs);
                            emit::punct(a, '.', Spacing::Alone, cs);
                            f.ident.to_tokens(a);
                        });
                        emit::punct(pair, '.', Spacing::Alone, cs);
                        emit::ident(pair, "__artemis_field", cs);
                        emit::empty_parens(pair, &empty, cs);
                    });
                }
            });
        });
    });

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
        directives: Directives,
    }

    let mut fields = Vec::with_capacity(named.named.len());
    for field in &named.named {
        let ident = field.ident.as_ref().expect("named field");
        let mut f_name: Option<(String, Span, Span)> = None;
        let mut skip = false;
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
    let m_alias = MetaPath::Alias("__artemis_m");
    let has_visible = !visible.is_empty();
    let needs_alias = has_visible || !directives.items.is_empty();
    let alias_stmt = lazy(|out| {
        if needs_alias {
            let cs = Span::call_site();
            emit::ident(out, "use", cs);
            meta.emit(out, cs);
            emit::ident(out, "as", cs);
            emit::ident(out, "__artemis_m", cs);
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });
    let fields_expr = lazy(|out| {
        let cs = Span::call_site();
        if !has_visible {
            emit::path(out, &["std", "vec", "Vec", "new"], cs);
            emit::group(out, Delimiter::Parenthesis, cs, |_| {});
            return;
        }
        emit::path(out, &["std", "vec"], cs);
        emit::punct(out, '!', Spacing::Alone, cs);
        emit::group(out, Delimiter::Bracket, cs, |items| {
            let mut first = true;
            for f in fields.iter().filter(|f| !f.skip) {
                if !first {
                    emit::punct(items, ',', Spacing::Alone, cs);
                }
                first = false;
                if f.desc.is_none() && f.directives.items.is_empty() {
                    m_alias.emit(items, cs);
                    emit::colon2(items, cs);
                    emit::ident(items, "ast_simple_field", cs);
                    emit::group(items, Delimiter::Parenthesis, cs, |a| {
                        emit::str_lit(a, &f.name, cs);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit_type_fn(
                            m_alias,
                            "reg_output",
                            f.ty,
                            Some("__artemis_registry"),
                            false,
                            a,
                        );
                    });
                } else {
                    m_alias.emit(items, cs);
                    emit::colon2(items, cs);
                    emit::ident(items, "ast_field", cs);
                    emit::group(items, Delimiter::Parenthesis, cs, |a| {
                        emit::str_lit(a, &f.name, cs);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit::path(a, &["std", "vec", "Vec", "new"], cs);
                        emit::group(a, Delimiter::Parenthesis, cs, |_| {});
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit_type_fn(
                            m_alias,
                            "reg_output",
                            f.ty,
                            Some("__artemis_registry"),
                            false,
                            a,
                        );
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit_opt_str(f.desc.as_deref(), a);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        f.directives.emit_ast_vec(m_alias, a);
                    });
                }
            }
        });
    });
    let mut fed_imports: Vec<&'static str> = Vec::new();
    directives.collect_fed_imports(&mut fed_imports);
    for f in fields.iter().filter(|f| !f.skip) {
        f.directives.collect_fed_imports(&mut fed_imports);
    }
    let simple_container = container_desc.is_none()
        && implements.is_empty()
        && directives.items.is_empty()
        && fed_imports.is_empty();
    let register_call = lazy(|out| {
        let cs = Span::call_site();
        emit::ident(out, "__artemis_registry", cs);
        emit::punct(out, '.', Spacing::Alone, cs);
        if simple_container {
            emit::ident(out, "__register_simple_object", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::str_lit(a, &type_name, cs);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit::ident(a, "__artemis_fields", cs);
            });
        } else {
            emit::ident(out, "__register_object", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::str_lit(a, &type_name, cs);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_opt_str(container_desc.as_deref(), a);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_str_slice(&implements, a);
                emit::punct(a, ',', Spacing::Alone, cs);
                directives.emit_ast_vec(m_alias, a);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit::ident(a, "__artemis_fields", cs);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_static_str_slice(&fed_imports, a);
            });
        }
        emit::punct(out, ';', Spacing::Alone, cs);
    });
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
            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#type_name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                #alias_stmt
                let __artemis_fields = #fields_expr;
                #register_call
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
        directives: Directives,
    }

    let mut fields = Vec::with_capacity(named.named.len());
    for field in &named.named {
        let ident = field.ident.as_ref().expect("named field");
        let mut f_name: Option<(String, Span, Span)> = None;
        let mut default = DefaultKind::None;
        let mut default_sdl: Option<(LitStr, Span)> = None;
        let mut skip = false;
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
            directives: f_dirs,
        });
    }

    let loaded = load_schema_source(schema_source, name_span, &mut errors);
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
    let m_alias = MetaPath::Alias("__artemis_m");
    let has_visible = fields.iter().any(|f| !f.skip);
    let needs_alias = has_visible || !directives.items.is_empty();
    let alias_stmt = lazy(|out| {
        if needs_alias {
            let cs = Span::call_site();
            emit::ident(out, "use", cs);
            meta.emit(out, cs);
            emit::ident(out, "as", cs);
            emit::ident(out, "__artemis_m", cs);
            emit::punct(out, ';', Spacing::Alone, cs);
        }
    });
    let fields_expr = lazy(|out| {
        let cs = Span::call_site();
        if !has_visible {
            emit::path(out, &["std", "vec", "Vec", "new"], cs);
            emit::group(out, Delimiter::Parenthesis, cs, |_| {});
            return;
        }
        emit::path(out, &["std", "vec"], cs);
        emit::punct(out, '!', Spacing::Alone, cs);
        emit::group(out, Delimiter::Bracket, cs, |items| {
            let mut first = true;
            for f in fields.iter().filter(|f| !f.skip) {
                if !first {
                    emit::punct(items, ',', Spacing::Alone, cs);
                }
                first = false;
                if f.desc.is_none()
                    && f.default_sdl.is_none()
                    && !matches!(f.default, DefaultKind::Expr(_))
                    && f.directives.items.is_empty()
                {
                    m_alias.emit(items, cs);
                    emit::colon2(items, cs);
                    emit::ident(items, "ast_simple_input", cs);
                    emit::group(items, Delimiter::Parenthesis, cs, |a| {
                        emit::str_lit(a, &f.name, cs);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit_type_fn(
                            m_alias,
                            "reg_input",
                            f.ty,
                            Some("__artemis_registry"),
                            false,
                            a,
                        );
                    });
                } else {
                    m_alias.emit(items, cs);
                    emit::colon2(items, cs);
                    emit::ident(items, "ast_input_value", cs);
                    emit::group(items, Delimiter::Parenthesis, cs, |a| {
                        emit::str_lit(a, &f.name, cs);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit_type_fn(
                            m_alias,
                            "reg_input",
                            f.ty,
                            Some("__artemis_registry"),
                            false,
                            a,
                        );
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit_opt_str(f.desc.as_deref(), a);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        if let Some(sdl) = &f.default_sdl {
                            emit::path(a, &["core", "option", "Option", "Some"], cs);
                            emit::group(a, Delimiter::Parenthesis, cs, |d| {
                                m_alias.emit(d, cs);
                                emit::colon2(d, cs);
                                emit::ident(d, "parse_const_value", cs);
                                emit::group(d, Delimiter::Parenthesis, cs, |s| sdl.to_tokens(s));
                            });
                        } else if let DefaultKind::Expr(expr) = &f.default {
                            emit::path(a, &["core", "option", "Option", "Some"], cs);
                            emit::group(a, Delimiter::Parenthesis, cs, |d| {
                                emit_default_expr_to_ast(expr, m_alias, krate, d);
                            });
                        } else {
                            emit::path(a, &["core", "option", "Option", "None"], cs);
                        }
                        emit::punct(a, ',', Spacing::Alone, cs);
                        f.directives.emit_ast_vec(m_alias, a);
                    });
                }
            }
        });
    });
    let mut fed_imports: Vec<&'static str> = Vec::new();
    directives.collect_fed_imports(&mut fed_imports);
    for f in fields.iter().filter(|f| !f.skip) {
        f.directives.collect_fed_imports(&mut fed_imports);
    }
    let simple_container =
        container_desc.is_none() && directives.items.is_empty() && fed_imports.is_empty();
    let register_call = lazy(|out| {
        let cs = Span::call_site();
        emit::ident(out, "__artemis_registry", cs);
        emit::punct(out, '.', Spacing::Alone, cs);
        if simple_container {
            emit::ident(out, "__register_simple_input_object", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::str_lit(a, &type_name, cs);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit::ident(a, "__artemis_fields", cs);
            });
        } else {
            emit::ident(out, "__register_input_object", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::str_lit(a, &type_name, cs);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_opt_str(container_desc.as_deref(), a);
                emit::punct(a, ',', Spacing::Alone, cs);
                directives.emit_ast_vec(m_alias, a);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit::ident(a, "__artemis_fields", cs);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_static_str_slice(&fed_imports, a);
            });
        }
        emit::punct(out, ';', Spacing::Alone, cs);
    });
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
            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#type_name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                #alias_stmt
                let __artemis_fields = #fields_expr;
                #register_call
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
    let m_alias = MetaPath::Alias("__artemis_m");
    let values_expr = lazy(|out| {
        let cs = Span::call_site();
        emit::path(out, &["std", "vec"], cs);
        emit::punct(out, '!', Spacing::Alone, cs);
        emit::group(out, Delimiter::Bracket, cs, |items| {
            for (i, v) in variants.iter().enumerate() {
                if i > 0 {
                    emit::punct(items, ',', Spacing::Alone, cs);
                }
                if v.desc.is_none() && v.directives.items.is_empty() {
                    m_alias.emit(items, cs);
                    emit::colon2(items, cs);
                    emit::ident(items, "ast_simple_enum_value", cs);
                    emit::group(items, Delimiter::Parenthesis, cs, |a| {
                        emit::str_lit(a, &v.name, cs);
                    });
                } else {
                    m_alias.emit(items, cs);
                    emit::colon2(items, cs);
                    emit::ident(items, "ast_enum_value", cs);
                    emit::group(items, Delimiter::Parenthesis, cs, |a| {
                        emit::str_lit(a, &v.name, cs);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        emit_opt_str(v.desc.as_deref(), a);
                        emit::punct(a, ',', Spacing::Alone, cs);
                        v.directives.emit_ast_vec(m_alias, a);
                    });
                }
            }
        });
    });
    let mut fed_imports: Vec<&'static str> = Vec::new();
    directives.collect_fed_imports(&mut fed_imports);
    for v in &variants {
        v.directives.collect_fed_imports(&mut fed_imports);
    }
    let simple_container =
        container_desc.is_none() && directives.items.is_empty() && fed_imports.is_empty();
    let register_call = lazy(|out| {
        let cs = Span::call_site();
        emit::ident(out, "__artemis_registry", cs);
        emit::punct(out, '.', Spacing::Alone, cs);
        if simple_container {
            emit::ident(out, "__register_simple_enum", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::str_lit(a, &type_name, cs);
                emit::punct(a, ',', Spacing::Alone, cs);
                values_expr.to_tokens(a);
            });
        } else {
            emit::ident(out, "__register_enum", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::str_lit(a, &type_name, cs);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_opt_str(container_desc.as_deref(), a);
                emit::punct(a, ',', Spacing::Alone, cs);
                directives.emit_ast_vec(m_alias, a);
                emit::punct(a, ',', Spacing::Alone, cs);
                values_expr.to_tokens(a);
                emit::punct(a, ',', Spacing::Alone, cs);
                emit_static_str_slice(&fed_imports, a);
            });
        }
        emit::punct(out, ';', Spacing::Alone, cs);
    });
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #[automatically_derived]
        #[allow(deprecated)]
        impl #krate::FromValue for #ident {
            #[inline]
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                <Self as #krate::FromValue>::from_object_field(#krate::ObjectField::Value(__artemis_value))
            }

            fn from_object_field(__artemis_field: #krate::ObjectField<'_>) -> ::core::result::Result<Self, #krate::Error> {
                match #krate::enum_object_field(&__artemis_field, #type_name)? {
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
            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#type_name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                use #meta as __artemis_m;
                #register_call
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
    let mut fed_imports: Vec<&'static str> = Vec::new();
    directives.collect_fed_imports(&mut fed_imports);
    let fed_imports_expr = lazy(|out| emit_static_str_slice(&fed_imports, out));
    let container_desc_expr = lazy(|out| emit_opt_str(container_desc.as_deref(), out));
    let container_dir_expr = lazy(|out| directives.emit_ast_vec(meta, out));
    let tracking = lazy(|out| loaded.emit_tracking(out));

    quote! {
        #[automatically_derived]
        impl #krate::FromValue for #ident {
            #[inline]
            fn from_value(__artemis_value: &#krate::Value) -> ::core::result::Result<Self, #krate::Error> {
                <#inner_ty as #krate::FromValue>::from_value(__artemis_value).map(#wrap)
            }

            #[inline]
            fn from_object_field(__artemis_field: #krate::ObjectField<'_>) -> ::core::result::Result<Self, #krate::Error> {
                <#inner_ty as #krate::FromValue>::from_object_field(__artemis_field).map(#wrap)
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
                use #krate::__private::{TakeTier1 as _, TakeTier2 as _, TakeTier3 as _, TakeTier4 as _};
                #krate::__private::Take1::new(&mut self.#access).__artemis_take()
            }
        }
        #[automatically_derived]
        impl #meta::GraphQLType for #ident {
            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#type_name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                __artemis_registry.__register_scalar(
                    #type_name,
                    #container_desc_expr,
                    #container_dir_expr,
                    #fed_imports_expr,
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
