//! Shared attribute-parsing and trait-emission helpers factored out of
//! `interface.rs`, `union.rs`, `input_object.rs`, and `simple_object.rs`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::meta::ParseNestedMeta;
use syn::spanned::Spanned;
use syn::{Field, Ident, Item, ItemEnum, ItemStruct, LitStr, Type};

use super::attrs::{
    MemberVariant, Trait, check_dup, emit_abstract_into_value_body, for_each_graphql_attr,
    parse_schema_attr, reject_generics, skip_meta_rest, wrong_item,
};
use crate::diag::Errors;
use crate::emit::{self, CratePath, lazy};
use crate::meta::{
    DirectiveMask, Directives, MetaPath, extract_doc_comment, ident_name, parse_rename_rule,
};
use crate::names::{RenameRule, strip_raw_owned};
use crate::sdl::{Loaded, SchemaSource};

// ---------------------------------------------------------------------------
// Shared abstract-enum (`Union` / `Interface`) helpers
// ---------------------------------------------------------------------------

pub(super) const ABSTRACT_FALLBACK_TRAITS: &[Trait] = &[
    Trait::IntoValue,
    Trait::BoxIntoValue,
    Trait::GraphQLType,
    Trait::OutputType,
];

/// Common container attributes shared by `#[derive(Union)]` and
/// `#[derive(Interface)]`.
#[derive(Default)]
pub(super) struct AbstractContainerAttrs {
    pub(super) name_override: Option<(String, Span)>,
    pub(super) schema_source: Option<SchemaSource>,
    pub(super) crate_override: Option<Type>,
    pub(super) directives: Directives,
}

impl AbstractContainerAttrs {
    pub(super) fn krate(&self) -> CratePath<'_> {
        self.crate_override
            .as_ref()
            .map_or(CratePath::Default, CratePath::Custom)
    }

    pub(super) fn resolve_name(&self, ident: &Ident) -> (String, Span) {
        self.name_override
            .clone()
            .unwrap_or_else(|| (ident_name(ident), ident.span()))
    }
}

/// Parse an `ItemEnum` for `Union` or `Interface` and reject generic parameters.
pub(super) fn parse_abstract_enum(
    item: TokenStream,
    derive_name: &str,
    errors: &mut Errors,
) -> Result<ItemEnum, TokenStream> {
    let e = match syn::parse2::<ItemEnum>(item.clone()) {
        Ok(e) => e,
        Err(_) => match syn::parse2::<Item>(item) {
            Ok(Item::Enum(e)) => e,
            Ok(other) => {
                return Err(wrong_item(
                    &other,
                    &format!(
                        "`{derive_name}` can only be derived for enums with single-field tuple variants"
                    ),
                    ABSTRACT_FALLBACK_TRAITS,
                ));
            }
            Err(e) => return Err(e.to_compile_error()),
        },
    };
    reject_generics(&e.generics, derive_name, errors);
    Ok(e)
}

/// Parse common `#[graphql(...)]` container attributes on an abstract enum
/// (`name`, `schema`, `crate`, `server_crate`, and `directives`), delegating
/// derive-specific attributes to `on_extra`.
pub(super) fn parse_abstract_container_attrs(
    attrs: &[syn::Attribute],
    derive_name: &str,
    dir_mask: DirectiveMask,
    errors: &mut Errors,
    mut on_extra: impl FnMut(&ParseNestedMeta<'_>, &mut Errors) -> syn::Result<bool>,
) -> AbstractContainerAttrs {
    let mut out = AbstractContainerAttrs::default();
    for_each_graphql_attr(attrs, errors, |meta, errors| {
        if meta.path.is_ident("name") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(
                out.name_override.is_some(),
                meta.path.span(),
                "name",
                errors,
            ) {
                out.name_override = Some((s.value(), s.span()));
            }
        } else if meta.path.is_ident("schema") {
            let parsed = parse_schema_attr(meta, errors);
            if !check_dup(
                out.schema_source.is_some(),
                meta.path.span(),
                "schema",
                errors,
            ) {
                out.schema_source = parsed;
            }
        } else if meta.path.is_ident("crate") {
            let ty: Type = meta.value()?.parse()?;
            if !check_dup(
                out.crate_override.is_some(),
                meta.path.span(),
                "crate",
                errors,
            ) {
                out.crate_override = Some(ty);
            }
        } else if meta.path.is_ident("server_crate") {
            skip_meta_rest(meta);
            errors.spanned(&meta.path, "use `crate` instead of `server_crate`");
        } else if on_extra(meta, errors)? {
            // handled by derive-specific callback
        } else if out.directives.try_parse_meta_masked(meta, dir_mask)? {
            // handled
        } else {
            skip_meta_rest(meta);
            errors.spanned(&meta.path, format!("unknown attribute on `{derive_name}`"));
        }
        Ok(())
    });
    out
}

/// Emit `<#ty as #meta::GraphQLType>::type_name()`.
pub(super) fn emit_graphql_type_name_call(ty: &Type, meta: MetaPath<'_>, out: &mut TokenStream) {
    let cs = Span::call_site();
    emit::punct(out, '<', Spacing::Alone, cs);
    ty.to_tokens(out);
    emit::ident(out, "as", cs);
    meta.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "GraphQLType", cs);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::colon2(out, cs);
    emit::ident(out, "type_name", cs);
    emit::group(out, Delimiter::Parenthesis, cs, |_| {});
}

/// Emit `IntoValue` (for `T` and `Box<T>`), `GraphQLType`, `OutputType`, and
/// schema tracking for `Union` and `Interface`.
#[allow(clippy::too_many_arguments)]
pub(super) fn emit_abstract_derive_impls<R: ToTokens>(
    ident: &Ident,
    type_name: &str,
    krate: CratePath<'_>,
    meta: MetaPath<'_>,
    members: &[MemberVariant<'_>],
    sdl_asserts: &TokenStream,
    register_body: &R,
    loaded: &Loaded,
) -> TokenStream {
    let into_value_body = emit_abstract_into_value_body(members, meta, krate);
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
            const __IS_NAMED_NON_NULL: bool = true;

            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#type_name)
            }

            fn register(__artemis_registry: &mut #meta::TypeRegistry) {
                #sdl_asserts
                if !__artemis_registry.begin_type(#type_name) {
                    return;
                }
                #register_body
            }
        }

        #[automatically_derived]
        impl #meta::OutputType for #ident {}

        #tracking
    }
}

// ---------------------------------------------------------------------------
// Shared named-struct (`InputObject` / `SimpleObject`) helpers
// ---------------------------------------------------------------------------

/// Parse an `ItemStruct` for `InputObject` or `SimpleObject` and reject generics.
pub(super) fn parse_struct_item(
    item: TokenStream,
    derive_name: &str,
    fallback_traits: &[Trait],
    errors: &mut Errors,
) -> Result<ItemStruct, TokenStream> {
    let s = match syn::parse2::<ItemStruct>(item.clone()) {
        Ok(s) => s,
        Err(_) => match syn::parse2::<Item>(item) {
            Ok(Item::Struct(s)) => s,
            Ok(other) => {
                return Err(wrong_item(
                    &other,
                    &format!("`{derive_name}` can only be derived for structs with named fields"),
                    fallback_traits,
                ));
            }
            Err(e) => return Err(e.to_compile_error()),
        },
    };
    reject_generics(&s.generics, derive_name, errors);
    Ok(s)
}

/// Common container attributes shared by `#[derive(InputObject)]` and
/// `#[derive(SimpleObject)]`.
#[derive(Default)]
pub(super) struct StructContainerAttrs {
    pub(super) name_override: Option<(String, Span)>,
    pub(super) rename_all: Option<RenameRule>,
    pub(super) schema_source: Option<SchemaSource>,
    pub(super) crate_override: Option<Type>,
    pub(super) directives: Directives,
}

impl StructContainerAttrs {
    /// Parse one `name`, `rename_all`, `schema`, `crate`, or directive attribute.
    /// Returns `Ok(true)` if handled.
    pub(super) fn try_parse_common(
        &mut self,
        meta: &ParseNestedMeta<'_>,
        dir_mask: DirectiveMask,
        errors: &mut Errors,
    ) -> syn::Result<bool> {
        if meta.path.is_ident("name") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(
                self.name_override.is_some(),
                meta.path.span(),
                "name",
                errors,
            ) {
                self.name_override = Some((s.value(), s.span()));
            }
            Ok(true)
        } else if meta.path.is_ident("rename_all") {
            let s: LitStr = meta.value()?.parse()?;
            if !check_dup(
                self.rename_all.is_some(),
                meta.path.span(),
                "rename_all",
                errors,
            ) {
                self.rename_all = parse_rename_rule(&s, errors);
            }
            Ok(true)
        } else if meta.path.is_ident("schema") {
            let parsed = parse_schema_attr(meta, errors);
            if !check_dup(
                self.schema_source.is_some(),
                meta.path.span(),
                "schema",
                errors,
            ) {
                self.schema_source = parsed;
            }
            Ok(true)
        } else if meta.path.is_ident("crate") {
            let ty: Type = meta.value()?.parse()?;
            if !check_dup(
                self.crate_override.is_some(),
                meta.path.span(),
                "crate",
                errors,
            ) {
                self.crate_override = Some(ty);
            }
            Ok(true)
        } else {
            self.directives.try_parse_meta_masked(meta, dir_mask)
        }
    }

    pub(super) fn krate(&self) -> CratePath<'_> {
        self.crate_override
            .as_ref()
            .map_or(CratePath::Default, CratePath::Custom)
    }

    pub(super) fn resolve_name(&self, ident: &Ident) -> (String, Span) {
        self.name_override
            .clone()
            .unwrap_or_else(|| (ident_name(ident), ident.span()))
    }

    pub(super) fn rename_rule(&self) -> RenameRule {
        self.rename_all.unwrap_or(RenameRule::CamelCase)
    }
}

/// Common per-field attributes shared by `InputObject` and `SimpleObject`.
#[derive(Default)]
pub(super) struct CommonFieldAttrs {
    pub(super) name: Option<(String, Span, Span)>,
    pub(super) skip: bool,
    pub(super) unchecked: Option<Span>,
    pub(super) directives: Directives,
}

pub(super) struct ResolvedFieldAttrs {
    pub(super) name: String,
    pub(super) span: Span,
    pub(super) desc: Option<String>,
    pub(super) skip: bool,
    pub(super) unchecked: bool,
    pub(super) directives: Directives,
}

impl CommonFieldAttrs {
    /// Parse `name`, `skip`, `unchecked`, or directive attributes.
    /// Returns `Ok(true)` if handled.
    pub(super) fn try_parse_common(
        &mut self,
        meta: &ParseNestedMeta<'_>,
        dir_mask: DirectiveMask,
        errors: &mut Errors,
    ) -> syn::Result<bool> {
        if meta.path.is_ident("name") {
            let lit: LitStr = meta.value()?.parse()?;
            if !check_dup(self.name.is_some(), meta.path.span(), "name", errors) {
                self.name = Some((lit.value(), lit.span(), meta.path.span()));
            }
            Ok(true)
        } else if meta.path.is_ident("skip") {
            if !check_dup(self.skip, meta.path.span(), "skip", errors) {
                self.skip = true;
            }
            Ok(true)
        } else if meta.path.is_ident("unchecked") {
            if !check_dup(
                self.unchecked.is_some(),
                meta.path.span(),
                "unchecked",
                errors,
            ) {
                self.unchecked = Some(meta.path.span());
            }
            Ok(true)
        } else {
            self.directives.try_parse_meta_masked(meta, dir_mask)
        }
    }

    /// Resolve field GraphQL name, validate `skip` conflicts against `name` /
    /// `unchecked` / `directives`, and propagate Rust `#[deprecated]` when not
    /// skipped.
    pub(super) fn finish(
        mut self,
        field: &Field,
        ident: &Ident,
        rule: RenameRule,
        skip_reason: &str,
        errors: &mut Errors,
    ) -> ResolvedFieldAttrs {
        let name_key_span = self.name.as_ref().map(|(_, _, k)| *k);
        let (name, span) = match self.name {
            Some((n, s, _)) => (n, s),
            None => (
                rule.apply_owned(strip_raw_owned(ident.to_string())),
                ident.span(),
            ),
        };
        if self.skip {
            if let Some(key_span) = name_key_span {
                errors.at(
                    key_span,
                    format!("`skip` fields {skip_reason}; remove `name`"),
                );
            }
            if let Some(unchecked_span) = self.unchecked {
                errors.at(
                    unchecked_span,
                    format!("`skip` fields {skip_reason}; remove `unchecked`"),
                );
            }
            if !self.directives.items.is_empty() {
                errors.at(
                    ident.span(),
                    "`skip` fields are hidden from GraphQL; remove field directives",
                );
            }
        } else {
            self.directives.add_rust_deprecated(&field.attrs);
        }
        ResolvedFieldAttrs {
            name,
            span,
            desc: extract_doc_comment(&field.attrs),
            skip: self.skip,
            unchecked: self.unchecked.is_some(),
            directives: self.directives,
        }
    }
}

/// Report a duplicate GraphQL field name if an earlier visible field already
/// claimed `name`.
pub(super) fn check_duplicate_field_name<'a>(
    prev_visible: impl Iterator<Item = (&'a Ident, &'a str)>,
    name: &str,
    span: Span,
    errors: &mut Errors,
) {
    if let Some((prev_ident, _)) = prev_visible.into_iter().find(|(_, prev)| *prev == name) {
        errors.at(
            span,
            format!("`{name}` is already the GraphQL name of field `{prev_ident}`"),
        );
    }
}
