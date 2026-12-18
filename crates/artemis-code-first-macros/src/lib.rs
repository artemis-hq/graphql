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
