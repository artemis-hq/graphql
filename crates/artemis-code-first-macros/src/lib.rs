//! Code-first proc macro for `artemis-code-first`: `#[object]`.
//!
//! All six shared data-type derives (`SimpleObject`, `InputObject`, `Enum`,
//! `Scalar`, `Union`, `Interface`) are exported canonically by
//! `artemis-schema-first` and re-exported alongside `#[object]` by
//! `artemis-code-first`. Depend on `artemis-code-first` instead of this crate
//! directly.

use proc_macro::TokenStream;

/// Define a GraphQL object type, complex object augmentation, object
/// extension, or subscription root on an inherent `impl` block.
#[proc_macro_attribute]
pub fn object(attr: TokenStream, item: TokenStream) -> TokenStream {
    artemis_macros_impl::code_first::object(attr.into(), item.into()).into()
}

/// Derive a GraphQL union type (`IntoValue`, `GraphQLType`, `OutputType`) from
/// an enum of single-field tuple variants (unified with `artemis-schema-first`).
#[proc_macro_derive(Union, attributes(graphql))]
pub fn derive_union(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_union(item.into()).into()
}

/// Derive a GraphQL interface type (`IntoValue`, `GraphQLType`, `OutputType`)
/// from an enum of single-field tuple variants implementing the interface
/// (unified with `artemis-schema-first`).
#[proc_macro_derive(Interface, attributes(graphql))]
pub fn derive_interface(item: TokenStream) -> TokenStream {
    artemis_macros_impl::derive_interface(item.into()).into()
}
