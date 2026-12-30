//! Trait implementation and registration code generation for `#[object]`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::{LitStr, Type};

use crate::emit::{self, Callee, CratePath, lazy};
use crate::func::{self, Func, Gen, Output, Role, Site};
use crate::item::{EntityMode, RawItemImpl, emit_declared_entity_chain};
use crate::meta::{Directives, emit_opt_desc};
use crate::types::{unwrap_first_arg, unwrap_named};

use super::super::CfCrate;
use super::{EntityEntry, FieldEntry, ObjectMode};

pub(super) struct ObjectEmitCtx<'a> {
    pub(super) mode: ObjectMode,
    pub(super) cf: &'a CfCrate,
    pub(super) server_override: Option<&'a Type>,
    pub(super) item: &'a RawItemImpl,
    pub(super) gql_name: &'a str,
    pub(super) container_desc: Option<&'a str>,
    pub(super) directives: &'a Directives,
    pub(super) implements: &'a [LitStr],
    pub(super) fields: &'a [FieldEntry<'a>],
    pub(super) entities: &'a [EntityEntry<'a>],
    pub(super) item_entities: &'a [EntityMode],
}

fn emit_graphql_type_impl(
    ctx: &ObjectEmitCtx<'_>,
    register_type_stmts: &impl ToTokens,
    container_desc_call: &impl ToTokens,
    container_dir_calls: &impl ToTokens,
    field_meta_calls: &impl ToTokens,
) -> TokenStream {
    let cf = ctx.cf;
    let self_ty = &ctx.item.self_ty;
    let (impl_generics, _, where_clause) = ctx.item.generics.split_for_impl();
    let gql_name = ctx.gql_name;
    let implements_lits = ctx.implements;
    quote! {
        impl #impl_generics #cf::GraphQLType for #self_ty #where_clause {
            const SDL_TYPE_NAME: ::core::option::Option<&'static str> =
                ::core::option::Option::Some(#gql_name);

            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::std::borrow::Cow::Borrowed(#gql_name)
            }

            fn register(__artemis_registry: &mut #cf::TypeRegistry) {
                if !__artemis_registry.begin_type(#gql_name) {
                    return;
                }
                #register_type_stmts
                __artemis_registry.register_object(
                    #cf::ObjectMeta::new(#gql_name)
                        #container_desc_call
                        #(.implements(#implements_lits))*
                        #container_dir_calls
                        #field_meta_calls
                );
            }
        }
    }
}

fn emit_registration_step(
    ctx: &ObjectEmitCtx<'_>,
    server: CratePath<'_>,
    needs_arc_this: bool,
    empty: &TokenStream,
    out: &mut TokenStream,
) {
    if ctx.fields.is_empty() && ctx.entities.is_empty() && ctx.item_entities.is_empty() {
        return;
    }
    let cs = Span::call_site();
    let gql_name = ctx.gql_name;
    if needs_arc_this {
        emit::ident(out, "let", cs);
        emit::ident(out, "__artemis_this", cs);
        emit::punct(out, '=', Spacing::Alone, cs);
        emit::path(out, &["std", "sync", "Arc", "new"], cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            emit::ident(a, "self", cs);
        });
        emit::punct(out, ';', Spacing::Alone, cs);
    }
    emit::ident(out, "__artemis_registry", cs);
    emit::punct(out, '.', Spacing::Alone, cs);
    emit::ident(out, "add_registration", cs);
    emit::group(out, Delimiter::Parenthesis, cs, |a| {
        emit::ident(a, "move", cs);
        emit::punct(a, '|', Spacing::Alone, cs);
        emit::ident(a, "__artemis_builder", cs);
        emit::punct(a, ':', Spacing::Alone, cs);
        server.emit(a, cs);
        emit::colon2(a, cs);
        emit::ident(a, "ServerBuilder", cs);
        emit::punct(a, '|', Spacing::Alone, cs);
        emit::group(a, Delimiter::Brace, cs, |blk| {
            emit::ident(blk, "__artemis_builder", cs);
            for f in ctx.fields {
                let g = Gen {
                    krate: server,
                    callee: Callee::Method(f.func.ident),
                    type_name: gql_name,
                    site: f.site,
                    empty,
                };
                emit_field_registration_chain(&g, &f.func, gql_name, &f.gql_name, blk);
            }
            for ent in ctx.item_entities {
                emit_declared_entity_chain(server, gql_name, ent, empty, blk);
            }
            for ent in ctx.entities {
                let g = Gen {
                    krate: server,
                    callee: Callee::Method(ent.func.ident),
                    type_name: gql_name,
                    site: ent.mode.site(),
                    empty,
                };
                emit_entity_registration_chain(&g, &ent.func, gql_name, &ent.mode, blk);
            }
        });
    });
    emit::punct(out, ';', Spacing::Alone, cs);
}

fn emit_augment_body(
    ctx: &ObjectEmitCtx<'_>,
    register_type_stmts: &impl ToTokens,
    field_meta_vec_items: &impl ToTokens,
    container_dir_vec: &impl ToTokens,
    reg_step: &impl ToTokens,
) -> TokenStream {
    let gql_name = ctx.gql_name;
    let implements_lits = ctx.implements;
    quote! {
        #register_type_stmts
        __artemis_registry.augment_object(
            #gql_name,
            ::std::vec![#field_meta_vec_items],
            ::std::vec![#container_dir_vec],
            ::std::vec![#(::std::string::String::from(#implements_lits)),*],
        );
        #reg_step
    }
}

fn emit_register_type_stmts(ctx: &ObjectEmitCtx<'_>, server: CratePath<'_>, out: &mut TokenStream) {
    for f in ctx.fields {
        for p in &f.func.params {
            if matches!(p.role, Role::Input { .. }) {
                emit_register_fn(ctx.cf, "register_input", p.ty, out);
            }
        }
        emit_field_output_register(f, ctx.cf, server, out);
    }
}

fn emit_field_meta_calls(ctx: &ObjectEmitCtx<'_>, server: CratePath<'_>, out: &mut TokenStream) {
    let cs = Span::call_site();
    for f in ctx.fields {
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(out, "field", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            emit_field_meta(f, ctx.cf, server, a);
        });
    }
}

fn emit_field_meta_vec_items(
    ctx: &ObjectEmitCtx<'_>,
    server: CratePath<'_>,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    for (i, f) in ctx.fields.iter().enumerate() {
        if i > 0 {
            emit::punct(out, ',', Spacing::Alone, cs);
        }
        emit_field_meta(f, ctx.cf, server, out);
    }
}

pub(super) fn emit_object_impls(ctx: &ObjectEmitCtx<'_>) -> TokenStream {
    let cf = ctx.cf;
    let self_ty = &ctx.item.self_ty;
    let (impl_generics, _, where_clause) = ctx.item.generics.split_for_impl();
    let server = cf.server(ctx.server_override);
    let empty = TokenStream::new();

    let needs_arc_this = ctx.fields.iter().any(|f| f.func.is_self_arc())
        || ctx.entities.iter().any(|e| e.func.is_self_arc());
    debug_assert!(!(ctx.mode == ObjectMode::Complex && needs_arc_this));

    let register_type_stmts = lazy(|out| emit_register_type_stmts(ctx, server, out));
    let field_meta_calls = lazy(|out| emit_field_meta_calls(ctx, server, out));
    let field_meta_vec_items = lazy(|out| emit_field_meta_vec_items(ctx, server, out));
    let container_desc_call = lazy(|out| emit_opt_desc(ctx.container_desc, out));
    let meta = cf.meta_path();
    let container_dir_calls = lazy(|out| ctx.directives.emit_calls(meta, out));
    let container_dir_vec = lazy(|out| ctx.directives.emit_vec_items(meta, out));
    let gql_name = ctx.gql_name;
    let reg_step = lazy(|out| emit_registration_step(ctx, server, needs_arc_this, &empty, out));

    match ctx.mode {
        ObjectMode::Object => {
            let gql_type_impl = emit_graphql_type_impl(
                ctx,
                &register_type_stmts,
                &container_desc_call,
                &container_dir_calls,
                &field_meta_calls,
            );
            quote! {
                #gql_type_impl
                impl #impl_generics #cf::ObjectType for #self_ty #where_clause {
                    #[allow(unused_variables, deprecated)]
                    fn register_resolvers(self, __artemis_registry: &mut #cf::TypeRegistry) {
                        <Self as #cf::GraphQLType>::register(__artemis_registry);
                        #reg_step
                    }
                }
            }
        }
        ObjectMode::Subscription => {
            let gql_type_impl = emit_graphql_type_impl(
                ctx,
                &register_type_stmts,
                &container_desc_call,
                &container_dir_calls,
                &field_meta_calls,
            );
            quote! {
                #gql_type_impl
                impl #impl_generics #cf::SubscriptionType for #self_ty #where_clause {
                    #[allow(unused_variables, deprecated)]
                    fn register_subscription(self, __artemis_registry: &mut #cf::TypeRegistry) {
                        <Self as #cf::GraphQLType>::register(__artemis_registry);
                        #reg_step
                    }
                }
            }
        }
        ObjectMode::Complex => {
            let body = emit_augment_body(
                ctx,
                &register_type_stmts,
                &field_meta_vec_items,
                &container_dir_vec,
                &reg_step,
            );
            quote! {
                impl #impl_generics #cf::ComplexObject for #self_ty #where_clause {
                    #[allow(deprecated)]
                    fn register_complex(__artemis_registry: &mut #cf::TypeRegistry) {
                        #body
                    }
                }
            }
        }
        ObjectMode::Extends => {
            let body = emit_augment_body(
                ctx,
                &register_type_stmts,
                &field_meta_vec_items,
                &container_dir_vec,
                &reg_step,
            );
            quote! {
                impl #impl_generics #cf::ObjectExtension for #self_ty #where_clause {
                    fn target_type_name() -> ::std::borrow::Cow<'static, str> {
                        ::std::borrow::Cow::Borrowed(#gql_name)
                    }

                    #[allow(unused_variables, deprecated)]
                    fn register_extension(self, __artemis_registry: &mut #cf::TypeRegistry) {
                        #body
                    }
                }
            }
        }
    }
}

fn emit_graphql_type_fallback(cf: &CfCrate, item: &RawItemImpl) -> TokenStream {
    let self_ty = &item.self_ty;
    let (impl_generics, _, where_clause) = item.generics.split_for_impl();
    quote! {
        #[automatically_derived]
        impl #impl_generics #cf::GraphQLType for #self_ty #where_clause {
            fn type_name() -> ::std::borrow::Cow<'static, str> {
                ::core::unreachable!()
            }
            fn register(_: &mut #cf::TypeRegistry) {
                ::core::unreachable!()
            }
        }
    }
}

/// Placeholder trait impls emitted alongside compile errors so downstream
/// `Schema::build(...)` or `#[derive(SimpleObject)] #[graphql(complex)]`
/// call sites do not add cascading `E0277` errors (`spec/Expansion.tla`,
/// `ObjectMethodOutcome::implEmitted`).
#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn emit_object_fallback(
    mode: ObjectMode,
    cf: &CfCrate,
    item: &RawItemImpl,
) -> TokenStream {
    let self_ty = &item.self_ty;
    let (impl_generics, _, where_clause) = item.generics.split_for_impl();
    match mode {
        ObjectMode::Object => {
            let gql = emit_graphql_type_fallback(cf, item);
            quote! {
                #gql

                #[automatically_derived]
                impl #impl_generics #cf::ObjectType for #self_ty #where_clause {
                    fn register_resolvers(self, _: &mut #cf::TypeRegistry) {
                        ::core::unreachable!()
                    }
                }
            }
        }
        ObjectMode::Subscription => {
            let gql = emit_graphql_type_fallback(cf, item);
            quote! {
                #gql

                #[automatically_derived]
                impl #impl_generics #cf::SubscriptionType for #self_ty #where_clause {
                    fn register_subscription(self, _: &mut #cf::TypeRegistry) {
                        ::core::unreachable!()
                    }
                }
            }
        }
        ObjectMode::Complex => quote! {
            #[automatically_derived]
            impl #impl_generics #cf::ComplexObject for #self_ty #where_clause {
                fn register_complex(_: &mut #cf::TypeRegistry) {
                    ::core::unreachable!()
                }
            }
        },
        ObjectMode::Extends => quote! {
            #[automatically_derived]
            impl #impl_generics #cf::ObjectExtension for #self_ty #where_clause {
                fn target_type_name() -> ::std::borrow::Cow<'static, str> {
                    ::core::unreachable!()
                }
                fn register_extension(self, _: &mut #cf::TypeRegistry) {
                    ::core::unreachable!()
                }
            }
        },
    }
}

fn emit_register_fn(cf: &CfCrate, fn_name: &str, ty: &Type, out: &mut TokenStream) {
    let cs = Span::call_site();
    cf.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, fn_name, cs);
    emit::colon2(out, cs);
    emit::punct(out, '<', Spacing::Alone, cs);
    ty.to_tokens(out);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::group(out, Delimiter::Parenthesis, cs, |a| {
        emit::ident(a, "__artemis_registry", cs);
    });
    emit::punct(out, ';', Spacing::Alone, cs);
}

fn emit_type_ref_fn(cf: &CfCrate, fn_name: &str, ty: &Type, out: &mut TokenStream) {
    let cs = Span::call_site();
    cf.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, fn_name, cs);
    emit::colon2(out, cs);
    emit::punct(out, '<', Spacing::Alone, cs);
    ty.to_tokens(out);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::group(out, Delimiter::Parenthesis, cs, |_| {});
}

fn emit_stream_item_assoc(
    ret_ty: &Type,
    cf: &CfCrate,
    server: CratePath<'_>,
    method: &str,
    arg: Option<&str>,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    emit::punct(out, '<', Spacing::Alone, cs);
    emit::punct(out, '<', Spacing::Alone, cs);
    ret_ty.to_tokens(out);
    emit::ident(out, "as", cs);
    server.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "stream", cs);
    emit::colon2(out, cs);
    emit::ident(out, "Stream", cs);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::colon2(out, cs);
    emit::ident(out, "Item", cs);
    emit::ident(out, "as", cs);
    cf.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "StreamItemOutput", cs);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::colon2(out, cs);
    emit::ident(out, method, cs);
    emit::group(out, Delimiter::Parenthesis, cs, |a| {
        if let Some(arg_name) = arg {
            emit::ident(a, arg_name, cs);
        }
    });
}

fn emit_field_output_register(
    f: &FieldEntry<'_>,
    cf: &CfCrate,
    server: CratePath<'_>,
    out: &mut TokenStream,
) {
    if let Some(ov) = &f.ty_override {
        emit_register_fn(cf, "register_output", ov, out);
        return;
    }
    let ret_ty = match f.func.output {
        Output::Plain(ty) | Output::Result(ty) => ty,
        Output::Unit => return,
    };
    match f.site {
        Site::Resolver => emit_register_fn(cf, "register_resolver_output", ret_ty, out),
        Site::Subscription | Site::ListStream => {
            if let Some(item_ty) = func::stream_item(ret_ty) {
                let inner = unwrap_first_arg(item_ty, "Result").unwrap_or(item_ty);
                emit_register_fn(cf, "register_resolver_output", inner, out);
            } else {
                emit_stream_item_assoc(
                    ret_ty,
                    cf,
                    server,
                    "register_item",
                    Some("__artemis_registry"),
                    out,
                );
                emit::punct(out, ';', Spacing::Alone, Span::call_site());
            }
        }
        Site::EntitySingle | Site::EntityBatch | Site::EntityKey => {
            unreachable!("entities are not field entries")
        }
    }
}

fn emit_field_output_type_ref(
    f: &FieldEntry<'_>,
    cf: &CfCrate,
    server: CratePath<'_>,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    if let Some(ov) = &f.ty_override {
        emit_type_ref_fn(cf, "output_type_ref", ov, out);
        return;
    }
    let ret_ty = match f.func.output {
        Output::Plain(ty) | Output::Result(ty) => ty,
        Output::Unit => {
            unreachable!("unit return without `ty` is rejected during field validation")
        }
    };
    match f.site {
        Site::Resolver => emit_type_ref_fn(cf, "resolver_output_type_ref", ret_ty, out),
        Site::Subscription => {
            if let Some(item_ty) = func::stream_item(ret_ty) {
                let inner = unwrap_first_arg(item_ty, "Result").unwrap_or(item_ty);
                emit_type_ref_fn(cf, "resolver_output_type_ref", inner, out);
            } else {
                emit_stream_item_assoc(ret_ty, cf, server, "item_type_ref", None, out);
            }
        }
        Site::ListStream => {
            cf.emit(out, cs);
            emit::colon2(out, cs);
            emit::ident(out, "TypeRef", cs);
            emit::colon2(out, cs);
            emit::ident(out, "non_null", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |nn| {
                cf.emit(nn, cs);
                emit::colon2(nn, cs);
                emit::ident(nn, "TypeRef", cs);
                emit::colon2(nn, cs);
                emit::ident(nn, "list", cs);
                emit::group(nn, Delimiter::Parenthesis, cs, |lst| {
                    if let Some(item_ty) = func::stream_item(ret_ty) {
                        let inner = unwrap_first_arg(item_ty, "Result").unwrap_or(item_ty);
                        emit_type_ref_fn(cf, "resolver_output_type_ref", inner, lst);
                    } else {
                        emit_stream_item_assoc(ret_ty, cf, server, "item_type_ref", None, lst);
                    }
                });
            });
        }
        Site::EntitySingle | Site::EntityBatch | Site::EntityKey => {
            unreachable!("entities are not field entries")
        }
    }
}

fn emit_field_meta(f: &FieldEntry<'_>, cf: &CfCrate, server: CratePath<'_>, out: &mut TokenStream) {
    let meta = cf.meta_path();
    let cs = Span::call_site();
    cf.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "FieldMeta", cs);
    emit::colon2(out, cs);
    emit::ident(out, "new", cs);
    emit::group(out, Delimiter::Parenthesis, cs, |a| {
        emit::str_lit(a, &f.gql_name, cs);
        emit::punct(a, ',', Spacing::Alone, cs);
        emit_field_output_type_ref(f, cf, server, a);
    });
    emit_opt_desc(f.desc.as_deref(), out);
    for p in &f.func.params {
        let Role::Input { name: arg_name, .. } = &p.role else {
            continue;
        };
        let p_meta = f.param_metas.get(p);
        emit::punct(out, '.', Spacing::Alone, cs);
        emit::ident(out, "arg", cs);
        emit::group(out, Delimiter::Parenthesis, cs, |a| {
            cf.emit(a, cs);
            emit::colon2(a, cs);
            emit::ident(a, "InputValueMeta", cs);
            emit::colon2(a, cs);
            emit::ident(a, "new", cs);
            emit::group(a, Delimiter::Parenthesis, cs, |n| {
                emit::str_lit(n, arg_name, cs);
                emit::punct(n, ',', Spacing::Alone, cs);
                emit_type_ref_fn(cf, "input_type_ref", p.ty, n);
            });
            if let Some(m) = p_meta {
                emit_opt_desc(m.desc.as_deref(), a);
                if let Some(def) = &m.default {
                    def.emit_call(meta, server, a);
                }
                m.directives.emit_calls(meta, a);
            }
        });
    }
    f.directives.emit_calls(meta, out);
}

fn emit_closure_arg(
    receiver: bool,
    args: &mut TokenStream,
    emit_inner: impl FnOnce(&mut TokenStream),
) {
    let cs = Span::call_site();
    if receiver {
        emit::group(args, Delimiter::Brace, cs, |blk| {
            emit::ident(blk, "let", cs);
            emit::ident(blk, "__artemis_this", cs);
            emit::punct(blk, '=', Spacing::Alone, cs);
            emit::path(blk, &["std", "sync", "Arc", "clone"], cs);
            emit::group(blk, Delimiter::Parenthesis, cs, |a| {
                emit::punct(a, '&', Spacing::Alone, cs);
                emit::ident(a, "__artemis_this", cs);
            });
            emit::punct(blk, ';', Spacing::Alone, cs);
            emit_inner(blk);
        });
    } else {
        emit_inner(args);
    }
}

fn emit_field_registration_chain(
    g: &Gen<'_>,
    f: &Func<'_>,
    type_name: &str,
    field_name: &str,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    emit::punct(out, '.', Spacing::Alone, cs);
    match g.site {
        Site::Subscription => {
            emit::ident(out, "subscription", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, field_name, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                emit_closure_arg(f.is_self_arc(), args, |a| {
                    func::emit_resolver_closure(g, f, a);
                });
            });
        }
        Site::ListStream | Site::Resolver => {
            emit::ident(out, "resolver", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, type_name, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                emit::str_lit(args, field_name, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                emit_closure_arg(f.is_self_arc(), args, |a| {
                    func::emit_resolver_closure(g, f, a);
                });
            });
        }
        Site::EntitySingle | Site::EntityBatch | Site::EntityKey => {
            unreachable!("entities handled separately")
        }
    }
}

fn emit_entity_registration_chain(
    g: &Gen<'_>,
    f: &Func<'_>,
    type_name: &str,
    mode: &EntityMode,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    emit::punct(out, '.', Spacing::Alone, cs);
    match mode {
        EntityMode::Single => {
            emit::ident(out, "entity", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, type_name, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                emit_closure_arg(f.is_self_arc(), args, |a| {
                    func::emit_entity_single_closure(g, f, a);
                });
            });
        }
        EntityMode::Batch => {
            let shape = func::batch_output(f).unwrap_or(func::BatchOutput {
                outer_result: false,
                item_result: false,
            });
            emit::ident(
                out,
                if f.typed_reps_elem().is_some() {
                    "entity_batch_typed"
                } else {
                    "entity_batch"
                },
                cs,
            );
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, type_name, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                emit_closure_arg(f.is_self_arc(), args, |a| {
                    func::emit_entity_batch_closure(g, f, shape, a);
                });
            });
        }
        EntityMode::LoaderKey { loader, name } => {
            let returns_option = f
                .output
                .value_type()
                .is_some_and(|t| unwrap_named(t, "Option").is_some());
            let has_typed_rep = f.has_typed_rep();
            let method = match (name.is_some(), has_typed_rep) {
                (false, false) => "entity_loader_with_key",
                (true, false) => "entity_loader_named_with_key",
                (false, true) => "entity_loader_try_with_key",
                (true, true) => "entity_loader_named_try_with_key",
            };
            emit::ident(out, method, cs);
            emit::colon2(out, cs);
            emit::punct(out, '<', Spacing::Alone, cs);
            loader.to_tokens(out);
            emit::punct(out, '>', Spacing::Alone, cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, type_name, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                if let Some(loader_name) = name {
                    loader_name.to_tokens(args);
                    emit::punct(args, ',', Spacing::Alone, cs);
                }
                emit_closure_arg(f.is_self_arc(), args, |a| {
                    if has_typed_rep {
                        func::emit_entity_key_try_closure(g, f, returns_option, a);
                    } else {
                        func::emit_entity_key_closure(g, f, returns_option, a);
                    }
                });
            });
        }
        EntityMode::LoaderDirect { .. } | EntityMode::FromRepresentation => {
            unreachable!("declarative entity handled separately")
        }
    }
}
