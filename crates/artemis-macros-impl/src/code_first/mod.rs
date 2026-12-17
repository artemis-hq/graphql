//! Expansion logic for `artemis-code-first-macros` (`#[object]`).
//!
//! All six data-type derives (`SimpleObject`, `InputObject`, `Enum`, `Scalar`,
//! `Union`, `Interface`) live in `crate::derive` and are exported canonically
//! by `artemis-schema-first` and re-exported by `artemis-code-first`.

mod object;

use proc_macro2::{Span, TokenStream};
use quote::ToTokens;
use syn::Type;
use syn::meta::ParseNestedMeta;

use crate::emit::{self, CratePath};
use crate::meta::MetaPath;

/// `#[object]` on an inherent `impl` block.
pub fn object(attr: TokenStream, item: TokenStream) -> TokenStream {
    object::expand(attr, item)
}

/// `#[derive(Union)]` (same expansion as [`crate::derive_union`]).
pub fn derive_union(item: TokenStream) -> TokenStream {
    crate::derive::union(item)
}

/// `#[derive(Interface)]` (same expansion as [`crate::derive_interface`]).
pub fn derive_interface(item: TokenStream) -> TokenStream {
    crate::derive::interface(item)
}

/// Path to `artemis_code_first` (`::artemis_code_first` or custom `crate = ...`).
#[derive(Clone)]
pub(crate) struct CfCrate(Option<Type>);

impl CfCrate {
    pub(crate) const fn default_path() -> Self {
        Self(None)
    }

    pub(crate) fn set(&mut self, ty: Type) {
        self.0 = Some(ty);
    }

    pub(crate) fn meta_path(&self) -> MetaPath<'_> {
        MetaPath::CodeFirst(self.0.as_ref())
    }

    pub(crate) fn emit(&self, out: &mut TokenStream, span: Span) {
        if let Some(ty) = &self.0 {
            ty.to_tokens(out);
        } else {
            emit::colon2(out, span);
            emit::ident(out, "artemis_code_first", span);
        }
    }

    /// Path to `artemis_server` via `artemis_code_first::__private::artemis_server`
    /// unless overridden by `server_crate = ...`.
    pub(crate) fn server<'a>(&'a self, server_override: Option<&'a Type>) -> CratePath<'a> {
        match server_override {
            Some(ty) => CratePath::Custom(ty),
            None => CratePath::CodeFirst(self.0.as_ref()),
        }
    }
}

impl ToTokens for CfCrate {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        self.emit(tokens, Span::call_site());
    }
}

/// Parse a `crate = ...` or `server_crate = ...` type from a nested meta value.
pub(crate) fn parse_crate_type(meta: &ParseNestedMeta<'_>) -> syn::Result<Type> {
    meta.value()?.parse()
}
