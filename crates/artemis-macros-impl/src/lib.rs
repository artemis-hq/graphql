//! Shared `proc_macro2` expansion logic for Artemis proc-macro crates
//! ([`artemis-schema-first`] and `artemis-code-first-macros`).
//!
//! A proc-macro crate can only export macros, so the expansion logic lives
//! here, where unit tests and the expansion benchmarks
//! (`crates/artemis-schema-first/benches/expand.rs`) can call it directly.
//! This crate is a lockstep implementation detail: use the macros through
//! `artemis-schema-first` or `artemis-code-first`.
//!
//! Every entry point takes the attribute arguments and/or the annotated
//! item and returns the expanded tokens; problems are reported as
//! `compile_error!` invocations spanned on the offending tokens, next to
//! the item itself so that the user sees only the macro's diagnostics.
//!
//! ```
//! use quote::quote;
//!
//! let expanded = artemis_macros_impl::query(
//!     quote!(),
//!     quote! { fn hello(name: String) -> String { format!("Hello, {name}!") } },
//! );
//! let code = expanded.to_string();
//! assert!(code.contains("fn register_hello"));
//! assert!(code.contains(". query (\"hello\""));
//! ```
//!
//! [`artemis-schema-first`]: https://docs.rs/artemis-schema-first

mod args;
mod check;
pub mod code_first;
mod derive;
mod diag;
mod emit;
mod forms;
mod func;
mod item;
mod meta;
pub mod names;
pub mod sdl;
#[cfg(test)]
mod test_util;
mod types;

use proc_macro2::TokenStream;

pub use item::Marker;

/// `#[resolvers]` on an inherent `impl` block.
pub fn resolvers(attr: TokenStream, item: TokenStream) -> TokenStream {
    item::resolvers(attr, item)
}

/// `#[query]` on a function.
pub fn query(attr: TokenStream, item: TokenStream) -> TokenStream {
    item::function(Marker::Query, attr, item)
}

/// `#[mutation]` on a function.
pub fn mutation(attr: TokenStream, item: TokenStream) -> TokenStream {
    item::function(Marker::Mutation, attr, item)
}

/// `#[subscription]` on a function.
pub fn subscription(attr: TokenStream, item: TokenStream) -> TokenStream {
    item::function(Marker::Subscription, attr, item)
}

/// `#[resolver]` on a function.
pub fn resolver(attr: TokenStream, item: TokenStream) -> TokenStream {
    item::function(Marker::Resolver, attr, item)
}

/// `#[entity]` on a function or unit struct.
pub fn entity(attr: TokenStream, item: TokenStream) -> TokenStream {
    item::entity(attr, item)
}

/// `#[entity_key]` on a key-projection function for a dataloader-backed entity.
pub fn entity_key(attr: TokenStream, item: TokenStream) -> TokenStream {
    item::entity_key(attr, item)
}

/// `#[derive(SimpleObject)]`.
pub fn derive_simple_object(item: TokenStream) -> TokenStream {
    derive::simple_object(item)
}

/// `#[derive(InputObject)]`.
pub fn derive_input_object(item: TokenStream) -> TokenStream {
    derive::input_object(item)
}

/// `#[derive(Representation)]`.
pub fn derive_representation(item: TokenStream) -> TokenStream {
    derive::representation(item)
}

/// `#[derive(Enum)]`.
pub fn derive_enum(item: TokenStream) -> TokenStream {
    derive::enumeration(item)
}

/// `#[derive(Scalar)]`.
pub fn derive_scalar(item: TokenStream) -> TokenStream {
    derive::scalar(item)
}

/// `#[derive(Union)]`.
pub fn derive_union(item: TokenStream) -> TokenStream {
    derive::union(item)
}

/// `#[derive(Interface)]`.
pub fn derive_interface(item: TokenStream) -> TokenStream {
    derive::interface(item)
}
