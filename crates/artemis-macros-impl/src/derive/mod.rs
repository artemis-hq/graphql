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

mod attrs;
mod enumeration;
mod input_object;
mod interface;
mod scalar;
mod shared;
mod simple_object;
#[cfg(test)]
mod tests;
mod union;

use proc_macro2::{Delimiter, Spacing, Span};
use quote::{ToTokens, quote};

use crate::emit::{self, CratePath, lazy};

pub(crate) use enumeration::enumeration;
pub(crate) use input_object::input_object;
pub(crate) use interface::interface;
pub(crate) use scalar::scalar;
pub(crate) use simple_object::simple_object;
pub(crate) use union::union;

/// A visible field of a `SimpleObject` struct (`ident` and GraphQL name).
pub(crate) struct OutputFieldRef<'a> {
    pub(crate) ident: &'a syn::Ident,
    pub(crate) gql_name: &'a str,
}

/// Emit `TypedObject`, `IntoValue` (for `T` and `Box<T>`), and `AsFieldValue`
/// for a named-field output struct directly without intermediate per-field
/// `quote!` streams.
#[expect(clippy::too_many_lines)]
pub(crate) fn emit_typed_object_impls<'a>(
    ident: &'a syn::Ident,
    generics: &'a syn::Generics,
    gql_name: &'a str,
    server: CratePath<'a>,
    visible_fields: &'a [OutputFieldRef<'a>],
) -> impl ToTokens + 'a {
    lazy(move |out| {
        let cs = Span::call_site();
        let (impl_generics, ty_generics, where_clause) = generics.split_for_impl();
        let visible_count = visible_fields.len();
        let use_alias = visible_fields.len() >= 2 && matches!(server, CratePath::Default);

        let field_body = lazy(|b| {
            if visible_fields.is_empty() {
                emit::ident(b, "let", cs);
                emit::ident(b, "_", cs);
                emit::punct(b, '=', Spacing::Alone, cs);
                emit::ident(b, "__artemis_name", cs);
                emit::punct(b, ';', Spacing::Alone, cs);
                emit::path(b, &["core", "option", "Option", "None"], cs);
                return;
            }
            emit::ident(b, "use", cs);
            server.emit(b, cs);
            emit::colon2(b, cs);
            emit::ident(b, "__private", cs);
            emit::colon2(b, cs);
            emit::group(b, Delimiter::Brace, cs, |u| {
                if use_alias {
                    emit::ident(u, "Field1", cs);
                    emit::ident(u, "as", cs);
                    emit::ident(u, "__artemis_f1", cs);
                    emit::punct(u, ',', Spacing::Alone, cs);
                }
                emit::ident(u, "FieldTier1", cs);
                emit::ident(u, "as", cs);
                emit::ident(u, "_", cs);
                emit::punct(u, ',', Spacing::Alone, cs);
                emit::ident(u, "FieldTier2", cs);
                emit::ident(u, "as", cs);
                emit::ident(u, "_", cs);
            });
            emit::punct(b, ';', Spacing::Alone, cs);
            emit::ident(b, "match", cs);
            emit::ident(b, "__artemis_name", cs);
            emit::group(b, Delimiter::Brace, cs, |m| {
                for f in visible_fields {
                    emit::str_lit(m, f.gql_name, cs);
                    emit::punct(m, '=', Spacing::Joint, cs);
                    emit::punct(m, '>', Spacing::Alone, cs);
                    emit::path(m, &["core", "option", "Option", "Some"], cs);
                    emit::group(m, Delimiter::Parenthesis, cs, |a| {
                        if use_alias {
                            emit::ident(a, "__artemis_f1", cs);
                        } else {
                            server.emit(a, cs);
                            emit::colon2(a, cs);
                            emit::ident(a, "__private", cs);
                            emit::colon2(a, cs);
                            emit::ident(a, "Field1", cs);
                        }
                        emit::colon2(a, cs);
                        emit::ident(a, "new", cs);
                        emit::group(a, Delimiter::Parenthesis, cs, |n| {
                            emit::punct(n, '&', Spacing::Alone, cs);
                            emit::ident(n, "self", cs);
                            emit::punct(n, '.', Spacing::Alone, cs);
                            f.ident.to_tokens(n);
                        });
                        emit::punct(a, '.', Spacing::Alone, cs);
                        emit::ident(a, "__artemis_field", cs);
                        emit::group(a, Delimiter::Parenthesis, cs, |_| {});
                    });
                    emit::punct(m, ',', Spacing::Alone, cs);
                }
                emit::ident(m, "_", cs);
                emit::punct(m, '=', Spacing::Joint, cs);
                emit::punct(m, '>', Spacing::Alone, cs);
                emit::path(m, &["core", "option", "Option", "None"], cs);
                emit::punct(m, ',', Spacing::Alone, cs);
            });
        });

        let take_body = lazy(|b| {
            if visible_fields.is_empty() {
                emit::ident(b, "let", cs);
                emit::ident(b, "_", cs);
                emit::punct(b, '=', Spacing::Alone, cs);
                emit::ident(b, "__artemis_name", cs);
                emit::punct(b, ';', Spacing::Alone, cs);
                emit::path(b, &["core", "option", "Option", "None"], cs);
                return;
            }
            emit::ident(b, "use", cs);
            server.emit(b, cs);
            emit::colon2(b, cs);
            emit::ident(b, "__private", cs);
            emit::colon2(b, cs);
            emit::group(b, Delimiter::Brace, cs, |u| {
                if use_alias {
                    emit::ident(u, "Take1", cs);
                    emit::ident(u, "as", cs);
                    emit::ident(u, "__artemis_t1", cs);
                    emit::punct(u, ',', Spacing::Alone, cs);
                }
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
            });
            emit::punct(b, ';', Spacing::Alone, cs);
            emit::ident(b, "match", cs);
            emit::ident(b, "__artemis_name", cs);
            emit::group(b, Delimiter::Brace, cs, |m| {
                for f in visible_fields {
                    emit::str_lit(m, f.gql_name, cs);
                    emit::punct(m, '=', Spacing::Joint, cs);
                    emit::punct(m, '>', Spacing::Alone, cs);
                    emit::path(m, &["core", "option", "Option", "Some"], cs);
                    emit::group(m, Delimiter::Parenthesis, cs, |a| {
                        if use_alias {
                            emit::ident(a, "__artemis_t1", cs);
                        } else {
                            server.emit(a, cs);
                            emit::colon2(a, cs);
                            emit::ident(a, "__private", cs);
                            emit::colon2(a, cs);
                            emit::ident(a, "Take1", cs);
                        }
                        emit::colon2(a, cs);
                        emit::ident(a, "new", cs);
                        emit::group(a, Delimiter::Parenthesis, cs, |n| {
                            emit::punct(n, '&', Spacing::Alone, cs);
                            emit::ident(n, "mut", cs);
                            emit::ident(n, "self", cs);
                            emit::punct(n, '.', Spacing::Alone, cs);
                            f.ident.to_tokens(n);
                        });
                        emit::punct(a, '.', Spacing::Alone, cs);
                        emit::ident(a, "__artemis_take", cs);
                        emit::group(a, Delimiter::Parenthesis, cs, |_| {});
                    });
                    emit::punct(m, ',', Spacing::Alone, cs);
                }
                emit::ident(m, "_", cs);
                emit::punct(m, '=', Spacing::Joint, cs);
                emit::punct(m, '>', Spacing::Alone, cs);
                emit::path(m, &["core", "option", "Option", "None"], cs);
                emit::punct(m, ',', Spacing::Alone, cs);
            });
        });

        let to_value_body = lazy(|b| {
            if visible_fields.is_empty() {
                server.emit(b, cs);
                emit::colon2(b, cs);
                emit::ident(b, "OrderedMap", cs);
                emit::colon2(b, cs);
                emit::ident(b, "new", cs);
                emit::group(b, Delimiter::Parenthesis, cs, |_| {});
                return;
            }
            emit::ident(b, "use", cs);
            server.emit(b, cs);
            emit::colon2(b, cs);
            emit::ident(b, "__private", cs);
            emit::colon2(b, cs);
            emit::group(b, Delimiter::Brace, cs, |u| {
                if use_alias {
                    emit::ident(u, "Field1", cs);
                    emit::ident(u, "as", cs);
                    emit::ident(u, "__artemis_f1", cs);
                    emit::punct(u, ',', Spacing::Alone, cs);
                }
                emit::ident(u, "FieldTier1", cs);
                emit::ident(u, "as", cs);
                emit::ident(u, "_", cs);
                emit::punct(u, ',', Spacing::Alone, cs);
                emit::ident(u, "FieldTier2", cs);
                emit::ident(u, "as", cs);
                emit::ident(u, "_", cs);
            });
            emit::punct(b, ';', Spacing::Alone, cs);
            emit::ident(b, "let", cs);
            emit::ident(b, "mut", cs);
            emit::ident(b, "__artemis_map", cs);
            emit::punct(b, '=', Spacing::Alone, cs);
            server.emit(b, cs);
            emit::colon2(b, cs);
            emit::ident(b, "OrderedMap", cs);
            emit::colon2(b, cs);
            emit::ident(b, "with_capacity", cs);
            emit::group(b, Delimiter::Parenthesis, cs, |a| {
                visible_count.to_tokens(a);
            });
            emit::punct(b, ';', Spacing::Alone, cs);
            for f in visible_fields {
                emit::ident(b, "__artemis_map", cs);
                emit::punct(b, '.', Spacing::Alone, cs);
                emit::ident(b, "insert", cs);
                emit::group(b, Delimiter::Parenthesis, cs, |a| {
                    emit::path(a, &["std", "string", "String", "from"], cs);
                    emit::group(a, Delimiter::Parenthesis, cs, |s| {
                        emit::str_lit(s, f.gql_name, cs);
                    });
                    emit::punct(a, ',', Spacing::Alone, cs);
                    if use_alias {
                        emit::ident(a, "__artemis_f1", cs);
                    } else {
                        server.emit(a, cs);
                        emit::colon2(a, cs);
                        emit::ident(a, "__private", cs);
                        emit::colon2(a, cs);
                        emit::ident(a, "Field1", cs);
                    }
                    emit::colon2(a, cs);
                    emit::ident(a, "new", cs);
                    emit::group(a, Delimiter::Parenthesis, cs, |n| {
                        emit::punct(n, '&', Spacing::Alone, cs);
                        emit::ident(n, "self", cs);
                        emit::punct(n, '.', Spacing::Alone, cs);
                        f.ident.to_tokens(n);
                    });
                    emit::punct(a, '.', Spacing::Alone, cs);
                    emit::ident(a, "__artemis_field", cs);
                    emit::group(a, Delimiter::Parenthesis, cs, |_| {});
                    emit::punct(a, '.', Spacing::Alone, cs);
                    emit::ident(a, "into_value", cs);
                    emit::group(a, Delimiter::Parenthesis, cs, |_| {});
                });
                emit::punct(b, ';', Spacing::Alone, cs);
            }
            emit::ident(b, "__artemis_map", cs);
        });

        out.extend(quote! {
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
        });
    })
}
