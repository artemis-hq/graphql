//! Unified derives: `#[derive(SimpleObject)]`, `#[derive(InputObject)]`,
//! `#[derive(Representation)]`, `#[derive(Enum)]`, `#[derive(Scalar)]`,
//! `#[derive(Union)]`, and `#[derive(Interface)]`.
//!
//! Each derive emits:
//! - value conversions (`TypedObject`, `IntoValue`, `FromValue`,
//!   `AsFieldValue`, `TakeFieldValue`) against `artemis-server`;
//! - schema metadata (`artemis_server::schema::GraphQLType`, `OutputType`,
//!   `InputType`) so a type derived once works in schema-first, codegen,
//!   code-first, and hybrid subgraphs without depending on `artemis-code-first`;
//! - compile-time SDL checks when `#[graphql(schema = "...")]` or
//!   `[package.metadata.artemis] schema` is configured.

mod attrs;
mod enumeration;
mod input_object;
mod interface;
mod representation;
mod scalar;
mod shared;
mod simple_object;
#[cfg(test)]
mod tests;
mod union;

use proc_macro2::TokenStream;
use quote::{ToTokens, quote};

use crate::emit::{CratePath, lazy};

pub(crate) use enumeration::enumeration;
pub(crate) use input_object::input_object;
pub(crate) use interface::interface;
pub(crate) use representation::representation;
pub(crate) use scalar::scalar;
pub(crate) use simple_object::simple_object;
pub(crate) use union::union;

/// A visible field of a `SimpleObject` struct (`ident` and GraphQL name).
pub(crate) struct OutputFieldRef<'a> {
    pub(crate) ident: &'a syn::Ident,
    pub(crate) gql_name: &'a str,
}

/// Emit `TypedObject`, `IntoValue` (for `T` and `Box<T>`), and `AsFieldValue`
/// for a named-field output struct.
#[expect(clippy::too_many_lines)]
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
