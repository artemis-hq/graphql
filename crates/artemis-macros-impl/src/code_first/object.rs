//! `#[object]` on inherent `impl` blocks:
//!
//! - `#[object]` — standalone object type (`Query`, `Mutation`, or any object),
//!   implementing `GraphQLType` and `ObjectType`.
//! - `#[object(complex)]` — computed fields and/or federation entity resolvers
//!   for a `#[derive(SimpleObject)]` type, implementing `ComplexObject`.
//!   `&self` reads the typed parent object via `ctx.parent::<Self>()` (or
//!   `ctx.parent_arc::<Self>()` in `async fn`).
//! - `#[object(extends)]` — `extend type Name { ... }` for hybrid subgraphs,
//!   implementing `ObjectExtension`.
//! - `#[object(subscription)]` — `Subscription` root object type, implementing
//!   `GraphQLType` and `SubscriptionType`.

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{ToTokens, quote};
use syn::spanned::Spanned;
use syn::{Expr, FnArg, LitStr, Type};

use crate::args::{Args, Positional};
use crate::diag::Errors;
use crate::emit::{self, Callee, CratePath, lazy};
use crate::forms::{
    EntityAttrSite, EntityFlags, EntityFnKind, EntityItemKind, EntitySym, decide_entity_fn,
    decide_entity_item, decide_entity_key,
};
use crate::func::{self, Func, Gen, Output, ReceiverMode, Role, Site, StrippedHelper};
use crate::item::{EntityMode, RawImplFn, RawImplItem, RawItemImpl, emit_declared_entity_chain};
use crate::meta::{
    ArgDefault, DirectiveMask, Directives, emit_opt_desc, extract_doc_comment, parse_rename_rule,
    push_syn_err,
};
use crate::names::{RenameRule, strip_raw_owned};
use crate::types::{last_path_segment, unwrap_first_arg, unwrap_named};

use super::{CfCrate, parse_crate_type};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ObjectMode {
    Object,
    Complex,
    Extends,
    Subscription,
}

/// Abstract inputs to the `#[object]` container validation table
/// (`spec/ObjectAttrs.tla`).
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct ContainerSummary {
    pub(crate) mode: ObjectMode,
    pub(crate) mode_count: usize,
    pub(crate) has_desc: bool,
    pub(crate) has_implements: bool,
    pub(crate) has_item_entity: bool,
    pub(crate) has_sub_disallowed_directive: bool,
}

/// Validation errors decided for an `#[object]` container (`spec/ObjectAttrs.tla`).
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) struct ContainerErrors {
    pub(crate) multiple_modes: bool,
    pub(crate) desc_on_augment: bool,
    pub(crate) implements_on_subscription: bool,
    pub(crate) entity_on_subscription: bool,
    pub(crate) directive_on_subscription: bool,
}

/// Pure decision function for `#[object]` container rules (`spec/ObjectAttrs.tla`).
pub(crate) const fn decide_container(s: ContainerSummary) -> ContainerErrors {
    let is_sub = matches!(s.mode, ObjectMode::Subscription);
    let is_augment = matches!(s.mode, ObjectMode::Complex | ObjectMode::Extends);
    ContainerErrors {
        multiple_modes: s.mode_count > 1,
        desc_on_augment: s.has_desc && is_augment,
        implements_on_subscription: s.has_implements && is_sub,
        entity_on_subscription: s.has_item_entity && is_sub,
        directive_on_subscription: s.has_sub_disallowed_directive && is_sub,
    }
}

/// Abstract inputs to the `#[object]` method classification table
/// (`spec/ObjectAttrs.tla`).
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct MethodSummary {
    pub(crate) object_mode: ObjectMode,
    pub(crate) entity_count: usize,
    pub(crate) has_subscription_attr: bool,
    pub(crate) has_skip: bool,
    pub(crate) has_stream: bool,
    pub(crate) has_other_graphql_opts: bool,
}

/// Explicit classification of a method inside `#[object]` (`spec/ObjectAttrs.tla`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum MethodKind {
    Skip,
    Entity,
    Field(Site),
}

/// Result of classifying one method's attributes (`spec/ObjectAttrs.tla`).
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct MethodClassification {
    pub(crate) kind: MethodKind,
    pub(crate) skip_with_entity: bool,
    pub(crate) skip_with_graphql_opts: bool,
    pub(crate) entity_on_subscription: bool,
    pub(crate) multiple_entities: bool,
    pub(crate) entity_with_subscription_attr: bool,
    pub(crate) entity_with_graphql_opts: bool,
    pub(crate) subscription_attr_on_method: bool,
    pub(crate) stream_on_subscription: bool,
}

/// Pure decision function for `#[object]` method classification
/// (`spec/ObjectAttrs.tla`).
pub(crate) const fn decide_method(s: MethodSummary) -> MethodClassification {
    let is_sub_mode = matches!(s.object_mode, ObjectMode::Subscription);
    if s.has_skip {
        return MethodClassification {
            kind: MethodKind::Skip,
            skip_with_entity: s.entity_count > 0,
            skip_with_graphql_opts: s.has_stream || s.has_other_graphql_opts,
            entity_on_subscription: false,
            multiple_entities: false,
            entity_with_subscription_attr: false,
            entity_with_graphql_opts: false,
            subscription_attr_on_method: s.has_subscription_attr,
            stream_on_subscription: false,
        };
    }
    if s.entity_count > 0 {
        return MethodClassification {
            kind: MethodKind::Entity,
            skip_with_entity: false,
            skip_with_graphql_opts: false,
            entity_on_subscription: is_sub_mode,
            multiple_entities: s.entity_count > 1,
            entity_with_subscription_attr: s.has_subscription_attr,
            entity_with_graphql_opts: s.has_stream || s.has_other_graphql_opts,
            subscription_attr_on_method: false,
            stream_on_subscription: false,
        };
    }
    let is_sub = is_sub_mode || s.has_subscription_attr;
    let site = if is_sub {
        Site::Subscription
    } else if s.has_stream {
        Site::ListStream
    } else {
        Site::Resolver
    };
    MethodClassification {
        kind: MethodKind::Field(site),
        skip_with_entity: false,
        skip_with_graphql_opts: false,
        entity_on_subscription: false,
        multiple_entities: false,
        entity_with_subscription_attr: false,
        entity_with_graphql_opts: false,
        subscription_attr_on_method: s.has_subscription_attr,
        stream_on_subscription: is_sub && s.has_stream,
    }
}

#[derive(Default)]
struct ParamMeta {
    attr_span: Option<Span>,
    desc: Option<String>,
    default: Option<ArgDefault>,
    directives: Directives,
}

struct FieldEntry<'a> {
    gql_name: String,
    desc: Option<String>,
    directives: Directives,
    site: Site,
    func: Func<'a>,
    param_metas: Vec<ParamMeta>,
    ty_override: Option<Box<Type>>,
}

struct EntityEntry<'a> {
    mode: EntityMode,
    func: Func<'a>,
}

enum PreparedMethod {
    Entity {
        item_idx: usize,
        mode: EntityMode,
        site: Site,
        helpers: Vec<StrippedHelper>,
    },
    Field {
        item_idx: usize,
        gql_name: String,
        desc: Option<String>,
        directives: Directives,
        site: Site,
        param_metas: Vec<ParamMeta>,
        ty_override: Option<Box<Type>>,
        helpers: Vec<StrippedHelper>,
    },
}

#[allow(clippy::too_many_lines)]
pub(super) fn expand(attr: TokenStream, input: TokenStream) -> TokenStream {
    let mut item: RawItemImpl = match syn::parse2(input) {
        Ok(i) => i,
        Err(e) => return e.to_compile_error(),
    };
    let mut errors = Errors::default();

    if let Some((_, trait_path, _)) = &item.trait_ {
        errors.spanned(
            trait_path,
            "`#[object]` can only be placed on an inherent `impl` block, not a trait impl",
        );
        return errors.to_compile_errors();
    }

    let mut name_override: Option<String> = None;
    let mut mode = ObjectMode::Object;
    let mut mode_count = 0usize;
    let mut rename_fields: Option<RenameRule> = None;
    let mut cf = CfCrate::default_path();
    let mut has_crate = false;
    let mut server_override: Option<Type> = None;
    let mut directives = Directives::default();
    let mut sub_disallowed_dir_span: Option<Span> = None;
    let mut implements: Vec<LitStr> = Vec::new();
    let mut desc_override: Option<(String, Span)> = None;

    if !attr.is_empty() {
        let parser = syn::meta::parser(|meta| {
            if meta.path.is_ident("name") {
                let s: LitStr = meta.value()?.parse()?;
                if name_override.is_some() {
                    errors.at(
                        meta.path.span(),
                        "`name` cannot be specified more than once",
                    );
                } else {
                    name_override = Some(s.value());
                }
                Ok(())
            } else if meta.path.is_ident("desc") {
                let s: LitStr = meta.value()?.parse()?;
                if desc_override.is_some() {
                    errors.at(
                        meta.path.span(),
                        "`desc` cannot be specified more than once",
                    );
                } else {
                    desc_override = Some((s.value(), meta.path.span()));
                }
                Ok(())
            } else if meta.path.is_ident("rename_all") {
                let s: LitStr = meta.value()?.parse()?;
                if rename_fields.is_some() {
                    errors.at(
                        meta.path.span(),
                        "`rename_all` cannot be specified more than once",
                    );
                } else if let Some(r) = parse_rename_rule(&s, &mut errors) {
                    rename_fields = Some(r);
                }
                Ok(())
            } else if meta.path.is_ident("rename_fields") || meta.path.is_ident("rename_items") {
                let bad = meta
                    .path
                    .get_ident()
                    .map_or_else(String::new, ToString::to_string);
                Err(meta.error(format!("use `rename_all` instead of `{bad}`")))
            } else if meta.path.is_ident("complex") {
                mode = ObjectMode::Complex;
                mode_count += 1;
                Ok(())
            } else if meta.path.is_ident("extends") {
                mode = ObjectMode::Extends;
                mode_count += 1;
                Ok(())
            } else if meta.path.is_ident("subscription") {
                mode = ObjectMode::Subscription;
                mode_count += 1;
                Ok(())
            } else if meta.path.is_ident("implements") {
                let s: LitStr = meta.value()?.parse()?;
                implements.push(s);
                Ok(())
            } else if meta.path.is_ident("crate") {
                let ty = parse_crate_type(&meta)?;
                if has_crate {
                    errors.at(
                        meta.path.span(),
                        "`crate` cannot be specified more than once",
                    );
                } else {
                    has_crate = true;
                    cf.set(ty);
                }
                Ok(())
            } else if meta.path.is_ident("server_crate") {
                let ty = parse_crate_type(&meta)?;
                if server_override.is_some() {
                    errors.at(
                        meta.path.span(),
                        "`server_crate` cannot be specified more than once",
                    );
                } else {
                    server_override = Some(ty);
                }
                Ok(())
            } else if directives.try_parse_meta_masked(&meta, DirectiveMask::OBJECT)? {
                if let Some(last) = directives.items.last()
                    && !DirectiveMask::SUBSCRIPTION.allows(last)
                {
                    sub_disallowed_dir_span.get_or_insert_with(|| meta.path.span());
                }
                Ok(())
            } else {
                Err(meta.error("unknown attribute on `#[object]`"))
            }
        });
        if let Err(e) = syn::parse::Parser::parse2(parser, attr) {
            push_syn_err(&mut errors, e);
        }
    }

    let rename_fields = rename_fields.unwrap_or(RenameRule::CamelCase);

    let gql_name = if let Some(seg) = last_path_segment(&item.self_ty) {
        name_override.unwrap_or_else(|| strip_raw_owned(seg.ident.to_string()))
    } else {
        errors.spanned(
            &item.self_ty,
            "`#[object]` requires a named type (or pass `name = \"...\"`)",
        );
        name_override.unwrap_or_default()
    };

    // Collect and strip impl-level `#[entity(...)]` attributes (e.g.
    // `#[entity(key = "sku", loader = ProductLoader)]` or `#[entity(from_representation)]`).
    let mut item_entities: Vec<EntityMode> = Vec::new();
    let mut first_item_entity_span: Option<Span> = None;
    if !item.attrs.is_empty() {
        let mut i = 0;
        while i < item.attrs.len() {
            if item.attrs[i].path().is_ident("entity") {
                let entity_attr = item.attrs.remove(i);
                first_item_entity_span.get_or_insert_with(|| entity_attr.span());
                if mode != ObjectMode::Subscription
                    && let Some(ent) = parse_item_entity_attr(&entity_attr, &gql_name, &mut errors)
                {
                    if item_entities.is_empty() {
                        item_entities.push(ent);
                    } else {
                        errors.spanned(
                            &entity_attr,
                            format!("entity `{gql_name}` is already registered on this impl block"),
                        );
                    }
                }
            } else if item.attrs[i].path().is_ident("entity_key") {
                let attr = item.attrs.remove(i);
                first_item_entity_span.get_or_insert_with(|| attr.span());
                if mode != ObjectMode::Subscription {
                    errors.spanned(
                        &attr,
                        "`#[entity_key]` goes on a method that computes a loader key; for a direct \
                         key field with no method, put `#[entity(key = \"...\", loader = L)]` on \
                         the `#[object]` impl block",
                    );
                }
            } else {
                i += 1;
            }
        }
    }

    let container_errs = decide_container(ContainerSummary {
        mode,
        mode_count,
        has_desc: desc_override.is_some(),
        has_implements: !implements.is_empty(),
        has_item_entity: first_item_entity_span.is_some(),
        has_sub_disallowed_directive: sub_disallowed_dir_span.is_some(),
    });
    if container_errs.multiple_modes {
        errors.at(
            Span::call_site(),
            "`#[object]` accepts at most one of `complex`, `extends`, or `subscription`",
        );
    }
    if container_errs.desc_on_augment
        && let Some((_, span)) = &desc_override
    {
        errors.at(
            *span,
            "`desc` is only supported on `#[object]` and `#[object(subscription)]`; \
             `#[object(complex)]` and `#[object(extends)]` augment an existing type",
        );
    }
    if container_errs.implements_on_subscription
        && let Some(first) = implements.first()
    {
        errors.spanned(
            first,
            "`implements` is not supported on `#[object(subscription)]`",
        );
    }
    if container_errs.entity_on_subscription
        && let Some(span) = first_item_entity_span
    {
        errors.at(
            span,
            "`#[entity]` / `#[entity_key]` is not supported on `#[object(subscription)]`",
        );
    }
    if container_errs.directive_on_subscription
        && let Some(span) = sub_disallowed_dir_span
    {
        errors.at(
            span,
            "this federation directive is not supported on `#[object(subscription)]`",
        );
    }

    let container_desc = desc_override
        .map(|(s, _)| s)
        .or_else(|| extract_doc_comment(&item.attrs));

    let receiver_mode = if mode == ObjectMode::Complex {
        ReceiverMode::Parent
    } else {
        ReceiverMode::SelfArc
    };

    let mut prepared = Vec::with_capacity(item.items.len());

    for (item_idx, impl_item) in item.items.iter_mut().enumerate() {
        let RawImplItem::Fn(method) = impl_item else {
            continue;
        };
        if let Some(prep) = prepare_method(
            item_idx,
            method,
            mode,
            rename_fields,
            &gql_name,
            receiver_mode,
            &mut errors,
        ) {
            prepared.push(prep);
        }
    }

    let mut fields: Vec<FieldEntry<'_>> = Vec::with_capacity(prepared.len());
    let mut entities = Vec::new();
    for prep in prepared {
        match prep {
            PreparedMethod::Entity {
                item_idx,
                mode: ent_mode,
                site,
                helpers,
            } => {
                let RawImplItem::Fn(method) = &item.items[item_idx] else {
                    unreachable!("prepared index points to a method");
                };
                if !item_entities.is_empty() || !entities.is_empty() {
                    errors.at(
                        method.sig.ident.span(),
                        format!("entity `{gql_name}` is already registered on this impl block"),
                    );
                }
                let parsed = func::parse(&method.sig, &helpers, site, receiver_mode, &mut errors);
                let ret_span = match &method.sig.output {
                    syn::ReturnType::Default => method.sig.ident.span(),
                    syn::ReturnType::Type(_, t) => t.span(),
                };
                match &ent_mode {
                    EntityMode::Single => {}
                    EntityMode::Batch => {
                        let inputs = parsed
                            .params
                            .iter()
                            .filter(|p| {
                                matches!(p.role, Role::Input { .. } | Role::Representations)
                            })
                            .count();
                        if inputs != 1 {
                            errors.at(
                                method.sig.ident.span(),
                                "a batch #[entity] function takes exactly one keys parameter (`Vec<K>` or `Vec<Representation>`)",
                            );
                        } else if func::batch_output(&parsed).is_none() {
                            errors.at(
                                ret_span,
                                "a batch #[entity] function returns one value per key, in order: `Vec<T>` or `Result<Vec<T>, E>`",
                            );
                        }
                    }
                    EntityMode::LoaderKey { .. } => {
                        if parsed.is_async {
                            errors.at(
                                method.sig.ident.span(),
                                "an #[entity_key] function projects key fields to a loader key \
                                 synchronously; remove `async`",
                            );
                        }
                        if !matches!(parsed.output, Output::Plain(_)) {
                            errors.at(
                                ret_span,
                                "an #[entity_key] function returns the loader key `K` (or `Option<K>` \
                                 to reject a representation with `BAD_USER_INPUT`)",
                            );
                        }
                    }
                    EntityMode::LoaderDirect { .. } | EntityMode::FromRepresentation => {
                        unreachable!("declarative entity is not a method")
                    }
                }
                entities.push(EntityEntry {
                    mode: ent_mode,
                    func: parsed,
                });
            }
            PreparedMethod::Field {
                item_idx,
                gql_name: field_gql_name,
                desc,
                directives,
                site,
                param_metas,
                ty_override,
                helpers,
            } => {
                let RawImplItem::Fn(method) = &item.items[item_idx] else {
                    unreachable!("prepared index points to a method");
                };
                if fields.iter().any(|prev| prev.gql_name == field_gql_name) {
                    errors.at(
                        method.sig.ident.span(),
                        format!("field `{field_gql_name}` is already defined on `{gql_name}`"),
                    );
                }
                let parsed = func::parse(&method.sig, &helpers, site, receiver_mode, &mut errors);
                let ret_span = match &method.sig.output {
                    syn::ReturnType::Default => method.sig.ident.span(),
                    syn::ReturnType::Type(_, t) => t.span(),
                };
                match site {
                    Site::Subscription if matches!(parsed.output, Output::Unit) => {
                        errors.at(
                            ret_span,
                            "a subscription method returns the subscription's source stream: \
                             `impl Stream<Item = T>` (or `Result<impl Stream<Item = T>, E>`), \
                             whose items are the events (`T`, or `Result<T, E>` to end with an error)",
                        );
                    }
                    Site::ListStream if matches!(parsed.output, Output::Unit) => {
                        errors.at(
                            ret_span,
                            "a list-stream resolver (`#[graphql(stream)]`) returns a stream of \
                             the list's items: `impl Stream<Item = T>` (or `Result<impl Stream<Item = T>, E>`)",
                        );
                    }
                    Site::Resolver => {
                        if ty_override.is_none() {
                            match parsed.output {
                                Output::Unit => {
                                    errors.at(
                                        ret_span,
                                        "a resolver method must declare a return type (or specify \
                                         `#[graphql(ty = \"...\")]`)",
                                    );
                                }
                                Output::Plain(ty) | Output::Result(ty) if matches!(ty, Type::Tuple(t) if t.elems.is_empty()) =>
                                {
                                    errors.spanned(
                                        ty,
                                        "a resolver method returning `()` has no GraphQL output \
                                         type; return a GraphQL type or specify \
                                         `#[graphql(ty = \"...\")]`",
                                    );
                                }
                                _ => {}
                            }
                        }
                        if let Some(stream_ty) = parsed.misplaced_stream() {
                            errors.spanned(
                                stream_ty,
                                "a field resolver returns one value, not a stream: add \
                                 `#[graphql(stream)]` for a list stream, or use \
                                 `#[object(subscription)]` for a subscription root",
                            );
                        }
                    }
                    _ => {}
                }
                for (param_idx, p) in parsed.params.iter().enumerate() {
                    if !matches!(p.role, Role::Input { .. })
                        && let Some(span) = param_metas.get(param_idx).and_then(|m| m.attr_span)
                    {
                        errors.at(
                            span,
                            "`#[graphql(...)]` on a parameter only applies to GraphQL arguments",
                        );
                    }
                }
                fields.push(FieldEntry {
                    gql_name: field_gql_name,
                    desc,
                    directives,
                    site,
                    func: parsed,
                    param_metas,
                    ty_override,
                });
            }
        }
    }

    if !errors.is_empty() {
        let errs = lazy(|out| errors.emit(out));
        return quote! {
            #item
            #errs
        };
    }

    let self_ty = &item.self_ty;
    let (impl_generics, _, where_clause) = item.generics.split_for_impl();
    let server = cf.server(server_override.as_ref());
    let empty = TokenStream::new();

    let needs_arc_this = fields.iter().any(|f| f.func.is_self_arc())
        || entities.iter().any(|e| e.func.is_self_arc());
    debug_assert!(!(mode == ObjectMode::Complex && needs_arc_this));

    let register_type_stmts = lazy(|out| {
        for f in &fields {
            for p in &f.func.params {
                if matches!(p.role, Role::Input { .. }) {
                    emit_register_input(&cf, p.ty, out);
                }
            }
            emit_field_output_register(f, &cf, server, out);
        }
    });

    let field_meta_calls = lazy(|out| {
        let cs = Span::call_site();
        for f in &fields {
            emit::punct(out, '.', Spacing::Alone, cs);
            emit::ident(out, "field", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit_field_meta(f, &cf, server, a);
            });
        }
    });

    let field_meta_vec_items = lazy(|out| {
        let cs = Span::call_site();
        for (i, f) in fields.iter().enumerate() {
            if i > 0 {
                emit::punct(out, ',', Spacing::Alone, cs);
            }
            emit_field_meta(f, &cf, server, out);
        }
    });

    let container_desc_call = lazy(|out| emit_opt_desc(container_desc.as_deref(), out));
    let meta = cf.meta_path();
    let container_dir_calls = lazy(|out| directives.emit_calls(meta, out));
    let container_dir_vec = lazy(|out| directives.emit_vec_items(meta, out));
    let implements_lits = &implements;

    let reg_step = lazy(|out| {
        if fields.is_empty() && entities.is_empty() && item_entities.is_empty() {
            return;
        }
        let cs = Span::call_site();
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
                for f in &fields {
                    let g = Gen {
                        krate: server,
                        callee: Callee::Method(f.func.ident),
                        type_name: &gql_name,
                        site: f.site,
                        empty: &empty,
                    };
                    emit_field_registration_chain(&g, &f.func, &gql_name, &f.gql_name, blk);
                }
                for ent in &item_entities {
                    emit_declared_entity_chain(server, &gql_name, ent, &empty, blk);
                }
                for ent in &entities {
                    let g = Gen {
                        krate: server,
                        callee: Callee::Method(ent.func.ident),
                        type_name: &gql_name,
                        site: ent.mode.site(),
                        empty: &empty,
                    };
                    emit_entity_registration_chain(&g, &ent.func, &gql_name, &ent.mode, blk);
                }
            });
        });
        emit::punct(out, ';', Spacing::Alone, cs);
    });

    let trait_impls = match mode {
        ObjectMode::Object => {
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

                impl #impl_generics #cf::ObjectType for #self_ty #where_clause {
                    #[allow(unused_variables, deprecated)]
                    fn register_resolvers(self, __artemis_registry: &mut #cf::TypeRegistry) {
                        <Self as #cf::GraphQLType>::register(__artemis_registry);
                        #reg_step
                    }
                }
            }
        }
        ObjectMode::Complex => {
            quote! {
                impl #impl_generics #cf::ComplexObject for #self_ty #where_clause {
                    #[allow(deprecated)]
                    fn register_complex(__artemis_registry: &mut #cf::TypeRegistry) {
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
            }
        }
        ObjectMode::Extends => {
            quote! {
                impl #impl_generics #cf::ObjectExtension for #self_ty #where_clause {
                    fn target_type_name() -> ::std::borrow::Cow<'static, str> {
                        ::std::borrow::Cow::Borrowed(#gql_name)
                    }

                    #[allow(unused_variables, deprecated)]
                    fn register_extension(self, __artemis_registry: &mut #cf::TypeRegistry) {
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
            }
        }
        ObjectMode::Subscription => {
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

                impl #impl_generics #cf::SubscriptionType for #self_ty #where_clause {
                    #[allow(unused_variables, deprecated)]
                    fn register_subscription(self, __artemis_registry: &mut #cf::TypeRegistry) {
                        <Self as #cf::GraphQLType>::register(__artemis_registry);
                        #reg_step
                    }
                }
            }
        }
    };

    quote! {
        #item
        #trait_impls
    }
}

fn strip_attr_in_place(attrs: &mut Vec<syn::Attribute>, name: &str) {
    let mut i = 0;
    while i < attrs.len() {
        if attrs[i].path().is_ident(name) {
            attrs.remove(i);
        } else {
            i += 1;
        }
    }
}

/// Strip all `#[graphql]` attributes from `method.sig.inputs`, returning their
/// first span if any were present.
fn strip_param_graphql_attrs(sig: &mut syn::Signature) -> Option<Span> {
    let mut first_span = None;
    for input in &mut sig.inputs {
        let FnArg::Typed(pt) = input else {
            continue;
        };
        for attr in &pt.attrs {
            if attr.path().is_ident("graphql") {
                first_span.get_or_insert_with(|| attr.span());
            }
        }
        strip_attr_in_place(&mut pt.attrs, "graphql");
    }
    first_span
}

fn parse_item_entity_attr(
    entity_attr: &syn::Attribute,
    gql_name: &str,
    errors: &mut Errors,
) -> Option<EntityMode> {
    let args = match Args::from_attr(entity_attr) {
        Ok(a) => a,
        Err(e) => {
            push_syn_err(errors, e);
            return None;
        }
    };
    if let Err(e) = args.check("#[entity]", &["loader", "loader_name", "key"], 2) {
        push_syn_err(errors, e);
        return None;
    }
    let loader = args.ty("loader").cloned().map(Box::new);
    let loader_name = match args.str("loader_name") {
        Ok(s) => s,
        Err(e) => {
            push_syn_err(errors, e);
            return None;
        }
    };
    let keys = match args.key_spec() {
        Ok(k) => k,
        Err(e) => {
            push_syn_err(errors, e);
            return None;
        }
    };
    let (sym_buf, sym_len) = EntitySym::collect::<2>(&args.positional);
    let syms = &sym_buf[..sym_len];
    if let Some(Positional::Ident(ty_ident)) = args.positional.first()
        && EntitySym::of(&args.positional[0]) == EntitySym::Ident
        && *ty_ident != gql_name
    {
        errors.spanned(
            ty_ident,
            format!("`#[entity]` on `#[object]` for `{gql_name}` cannot target `{ty_ident}`"),
        );
        return None;
    }
    match decide_entity_item(
        syms,
        EntityFlags {
            loader: loader.is_some(),
            loader_name: loader_name.is_some(),
            key: keys.is_some(),
            default_type: true,
        },
    ) {
        Ok((_, EntityItemKind::Loader)) => Some(EntityMode::LoaderDirect {
            loader: loader.expect("decided from `loader`"),
            name: loader_name,
            keys: keys.expect("decided from `key`"),
        }),
        Ok((_, EntityItemKind::FromRepresentation)) => Some(EntityMode::FromRepresentation),
        Err(err) => {
            errors.spanned(
                entity_attr,
                err.message(EntityAttrSite::Object, syms.is_empty()),
            );
            None
        }
    }
}

#[allow(clippy::too_many_lines)]
fn parse_entity_method_attr(
    entity_attr: &syn::Attribute,
    is_entity_key: bool,
    gql_name: &str,
    errors: &mut Errors,
) -> Option<(EntityMode, Site)> {
    let args = match Args::from_attr(entity_attr) {
        Ok(a) => a,
        Err(e) => {
            push_syn_err(errors, e);
            return None;
        }
    };
    let mode = if is_entity_key {
        if let Err(e) = args.check("#[entity_key]", &["loader", "loader_name"], 1) {
            push_syn_err(errors, e);
            return None;
        }
        let loader = args.ty("loader").cloned().map(Box::new);
        let loader_name = match args.str("loader_name") {
            Ok(s) => s,
            Err(e) => {
                push_syn_err(errors, e);
                return None;
            }
        };
        let (sym_buf, sym_len) = EntitySym::collect::<1>(&args.positional);
        let syms = &sym_buf[..sym_len];
        if let Some(Positional::Ident(ty_ident)) = args.positional.first()
            && EntitySym::of(&args.positional[0]) == EntitySym::Ident
            && *ty_ident != gql_name
        {
            errors.spanned(
                ty_ident,
                format!(
                    "`#[entity_key]` on `#[object]` for `{gql_name}` cannot target `{ty_ident}`"
                ),
            );
            return None;
        }
        match decide_entity_key(syms, loader.is_some(), true) {
            Ok(_) => EntityMode::LoaderKey {
                loader: loader.expect("decided from `loader`"),
                name: loader_name,
            },
            Err(err) => {
                errors.spanned(entity_attr, err.message(EntityAttrSite::Object));
                return None;
            }
        }
    } else {
        if let Err(e) = args.check("#[entity]", &["loader", "loader_name", "key"], 2) {
            push_syn_err(errors, e);
            return None;
        }
        let loader = args.get("loader").is_some();
        let loader_name = args.get("loader_name").is_some();
        let key = args.get("key").is_some();
        let (sym_buf, sym_len) = EntitySym::collect::<2>(&args.positional);
        let syms = &sym_buf[..sym_len];
        if let Some(Positional::Ident(ty_ident)) = args.positional.first()
            && EntitySym::of(&args.positional[0]) == EntitySym::Ident
            && *ty_ident != gql_name
        {
            errors.spanned(
                ty_ident,
                format!("`#[entity]` on `#[object]` for `{gql_name}` cannot target `{ty_ident}`"),
            );
            return None;
        }
        match decide_entity_fn(
            syms,
            EntityFlags {
                loader,
                loader_name,
                key,
                default_type: true,
            },
        ) {
            Ok((_, EntityFnKind::Single)) => EntityMode::Single,
            Ok((_, EntityFnKind::Batch)) => EntityMode::Batch,
            Err(err) => {
                errors.spanned(
                    entity_attr,
                    err.message(EntityAttrSite::Object, syms.is_empty()),
                );
                return None;
            }
        }
    };

    let site = mode.site();
    Some((mode, site))
}

/// Strip all macro-owned attributes from `method`, classify it via
/// [`decide_method`], and prepare either an entity, field, or skipped entry.
///
/// Guarantees that every `#[entity]`, `#[entity_key]`, `#[subscription]`,
/// `#[graphql]`, and parameter attribute is stripped on every path
/// (including error paths), satisfying `spec/Expansion.tla::HelpersStripped`.
#[allow(clippy::too_many_lines)]
fn prepare_method(
    item_idx: usize,
    method: &mut RawImplFn,
    mode: ObjectMode,
    rename_fields: RenameRule,
    gql_type_name: &str,
    receiver_mode: ReceiverMode,
    errors: &mut Errors,
) -> Option<PreparedMethod> {
    // 1. Drain all macro-owned method attributes up front so none can ever
    //    leak to rustc on an error or early return.
    let mut entity_attrs: Vec<(syn::Attribute, bool)> = Vec::new();
    let mut sub_attrs: Vec<syn::Attribute> = Vec::new();
    let mut graphql_attrs: Vec<syn::Attribute> = Vec::new();
    let mut i = 0;
    while i < method.attrs.len() {
        let path = method.attrs[i].path();
        if path.is_ident("entity") {
            entity_attrs.push((method.attrs.remove(i), false));
        } else if path.is_ident("entity_key") {
            entity_attrs.push((method.attrs.remove(i), true));
        } else if path.is_ident("subscription") {
            sub_attrs.push(method.attrs.remove(i));
        } else if path.is_ident("graphql") {
            graphql_attrs.push(method.attrs.remove(i));
        } else {
            i += 1;
        }
    }

    // 2. Parse all `#[graphql(...)]` options, collecting every error (never
    //    dropped even if `skip` is present).
    let mut name_override: Option<String> = None;
    let mut is_skip = false;
    let mut skip_span: Option<Span> = None;
    let mut is_stream = false;
    let mut stream_span: Option<Span> = None;
    let mut desc_override: Option<String> = None;
    let mut ty_override: Option<Box<Type>> = None;
    let mut directives = Directives::default();
    let mut other_opt_span: Option<Span> = None;

    for attr in &graphql_attrs {
        if let Err(e) = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("skip") {
                if is_skip {
                    errors.at(
                        meta.path.span(),
                        "`skip` cannot be specified more than once",
                    );
                } else {
                    is_skip = true;
                    skip_span = Some(meta.path.span());
                }
                Ok(())
            } else if meta.path.is_ident("name") {
                let s: LitStr = meta.value()?.parse()?;
                other_opt_span.get_or_insert_with(|| meta.path.span());
                if name_override.is_some() {
                    errors.at(
                        meta.path.span(),
                        "`name` cannot be specified more than once",
                    );
                } else {
                    name_override = Some(s.value());
                }
                Ok(())
            } else if meta.path.is_ident("desc") {
                let s: LitStr = meta.value()?.parse()?;
                other_opt_span.get_or_insert_with(|| meta.path.span());
                if desc_override.is_some() {
                    errors.at(
                        meta.path.span(),
                        "`desc` cannot be specified more than once",
                    );
                } else {
                    desc_override = Some(s.value());
                }
                Ok(())
            } else if meta.path.is_ident("stream") {
                if is_stream {
                    errors.at(
                        meta.path.span(),
                        "`stream` cannot be specified more than once",
                    );
                } else {
                    is_stream = true;
                    stream_span = Some(meta.path.span());
                }
                Ok(())
            } else if meta.path.is_ident("ty") {
                let s: LitStr = meta.value()?.parse()?;
                other_opt_span.get_or_insert_with(|| meta.path.span());
                if ty_override.is_some() {
                    errors.at(meta.path.span(), "`ty` cannot be specified more than once");
                } else {
                    ty_override = Some(Box::new(s.parse()?));
                }
                Ok(())
            } else if directives.try_parse_meta_masked(&meta, DirectiveMask::FIELD)? {
                other_opt_span.get_or_insert_with(|| meta.path.span());
                Ok(())
            } else {
                Err(meta.error("unknown attribute on `#[object]` method"))
            }
        }) {
            push_syn_err(errors, e);
        }
    }

    // 3. Classify the method through the single explicit decision function.
    let has_other_graphql_opts = name_override.is_some()
        || desc_override.is_some()
        || ty_override.is_some()
        || !directives.items.is_empty();
    let cls = decide_method(MethodSummary {
        object_mode: mode,
        entity_count: entity_attrs.len(),
        has_subscription_attr: !sub_attrs.is_empty(),
        has_skip: is_skip,
        has_stream: is_stream,
        has_other_graphql_opts,
    });

    if cls.skip_with_entity {
        let span = skip_span.unwrap_or_else(|| entity_attrs[0].0.span());
        errors.at(
            span,
            "`#[graphql(skip)]` cannot be combined with `#[entity]` / `#[entity_key]`",
        );
    }
    if cls.skip_with_graphql_opts {
        let span = stream_span
            .or(other_opt_span)
            .or(skip_span)
            .unwrap_or_else(|| method.sig.ident.span());
        errors.at(
            span,
            "`#[graphql(skip)]` hides this method from GraphQL; remove other `#[graphql(...)]` options",
        );
    }
    if cls.entity_on_subscription {
        errors.spanned(
            &entity_attrs[0].0,
            "`#[entity]` / `#[entity_key]` is not supported on `#[object(subscription)]`",
        );
    }
    if cls.multiple_entities {
        for (extra, _) in &entity_attrs[1..] {
            errors.spanned(
                extra,
                "a method takes at most one `#[entity]` or `#[entity_key]` attribute",
            );
        }
    }
    if cls.entity_with_subscription_attr {
        for sub in &sub_attrs {
            errors.spanned(
                sub,
                "`#[subscription]` cannot be combined with `#[entity]` / `#[entity_key]`",
            );
        }
    }
    if cls.entity_with_graphql_opts {
        let span = stream_span
            .or(other_opt_span)
            .unwrap_or_else(|| method.sig.ident.span());
        errors.at(
            span,
            "`#[graphql(...)]` field options do not apply to `#[entity]` / `#[entity_key]` methods",
        );
    }
    if cls.subscription_attr_on_method {
        for sub in &sub_attrs {
            errors.spanned(
                sub,
                "use `#[object(subscription)]` on the impl block instead of `#[subscription]` on a method",
            );
        }
    }
    if cls.stream_on_subscription {
        let span = stream_span.unwrap_or_else(|| method.sig.ident.span());
        errors.at(
            span,
            "`#[graphql(stream)]` is for list-stream fields on `#[object]`, not `#[object(subscription)]` methods",
        );
    }

    match cls.kind {
        MethodKind::Skip => {
            // Strip any stray parameter / `#[graphql]` attributes so
            // rustc never adds cascading "cannot find attribute" errors.
            let _ = strip_param_graphql_attrs(&mut method.sig);
            let _ = func::strip_helpers(&mut method.sig, errors);
            None
        }
        MethodKind::Entity => {
            method.add_allow_lint = true;
            if let Some(span) = strip_param_graphql_attrs(&mut method.sig) {
                errors.at(
                    span,
                    "`#[graphql(...)]` on a parameter only applies to GraphQL field arguments",
                );
            }
            let helpers = func::strip_helpers(&mut method.sig, errors);
            let (entity_attr, is_entity_key) = &entity_attrs[0];
            if let Some((ent_mode, site)) =
                parse_entity_method_attr(entity_attr, *is_entity_key, gql_type_name, errors)
            {
                Some(PreparedMethod::Entity {
                    item_idx,
                    mode: ent_mode,
                    site,
                    helpers,
                })
            } else {
                // Still parse parameters with a fallback site so parameter errors
                // are reported in the same build (`spec/Expansion.tla`).
                let fallback = if *is_entity_key {
                    Site::EntityKey
                } else {
                    Site::EntitySingle
                };
                let _ = func::parse(&method.sig, &helpers, fallback, receiver_mode, errors);
                None
            }
        }
        MethodKind::Field(site) => {
            let gql_name = name_override.unwrap_or_else(|| {
                rename_fields.apply_owned(strip_raw_owned(method.sig.ident.to_string()))
            });

            directives.add_rust_deprecated(&method.attrs);
            let desc = desc_override.or_else(|| extract_doc_comment(&method.attrs));
            method.add_allow_lint = true;

            // Extract and strip `#[graphql(...)]` from method parameters before `func::parse`.
            let mut param_metas = Vec::with_capacity(method.sig.inputs.len());
            for input in &mut method.sig.inputs {
                let FnArg::Typed(pt) = input else {
                    continue;
                };
                let mut pm = ParamMeta::default();
                if !pt.attrs.is_empty() {
                    for attr in &pt.attrs {
                        if !attr.path().is_ident("graphql") {
                            continue;
                        }
                        pm.attr_span.get_or_insert_with(|| attr.span());
                        if let Err(e) = attr.parse_nested_meta(|meta| {
                            if meta.path.is_ident("name") {
                                Err(meta.error(
                                    "use `#[arg(\"...\")]` instead of `#[graphql(name = \"...\")]` to rename a parameter",
                                ))
                            } else if meta.path.is_ident("desc") {
                                let s: LitStr = meta.value()?.parse()?;
                                if pm.desc.is_some() {
                                    return Err(meta.error("`desc` cannot be specified more than once"));
                                }
                                pm.desc = Some(s.value());
                                Ok(())
                            } else if meta.path.is_ident("default") {
                                let expr: Expr = meta.value()?.parse()?;
                                ArgDefault::set_expr(&mut pm.default, expr, meta.path.span())
                            } else if meta.path.is_ident("default_sdl") {
                                let lit: LitStr = meta.value()?.parse()?;
                                ArgDefault::set_sdl(&mut pm.default, lit, meta.path.span())
                            } else if pm
                                .directives
                                .try_parse_meta_masked(&meta, DirectiveMask::INPUT_VALUE)?
                            {
                                Ok(())
                            } else {
                                Err(meta.error("unknown attribute on parameter `#[graphql(...)]`"))
                            }
                        }) {
                            push_syn_err(errors, e);
                        }
                    }
                    pm.directives.add_rust_deprecated(&pt.attrs);
                    strip_attr_in_place(&mut pt.attrs, "graphql");
                }
                param_metas.push(pm);
            }

            let helpers = func::strip_helpers(&mut method.sig, errors);

            Some(PreparedMethod::Field {
                item_idx,
                gql_name,
                desc,
                directives,
                site,
                param_metas,
                ty_override,
                helpers,
            })
        }
    }
}

fn emit_register_input(cf: &CfCrate, ty: &Type, out: &mut TokenStream) {
    let cs = Span::call_site();
    cf.emit(out, cs);
    emit::colon2(out, cs);
    emit::ident(out, "register_input", cs);
    emit::colon2(out, cs);
    emit::punct(out, '<', Spacing::Alone, cs);
    ty.to_tokens(out);
    emit::punct(out, '>', Spacing::Alone, cs);
    emit::group(out, Delimiter::Parenthesis, cs, |a| {
        emit::ident(a, "__artemis_registry", cs);
    });
    emit::punct(out, ';', Spacing::Alone, cs);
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
    for (param_meta_idx, p) in f.func.params.iter().enumerate() {
        let Role::Input { name: arg_name, .. } = &p.role else {
            continue;
        };
        let p_meta = f.param_metas.get(param_meta_idx);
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
            emit::ident(out, "entity_batch", cs);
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
            emit::ident(
                out,
                if name.is_some() {
                    "entity_loader_named_with_key"
                } else {
                    "entity_loader_with_key"
                },
                cs,
            );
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
                    func::emit_entity_key_closure(g, f, returns_option, a);
                });
            });
        }
        EntityMode::LoaderDirect { .. } | EntityMode::FromRepresentation => {
            unreachable!("declarative entity handled separately")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MODES: [ObjectMode; 4] = [
        ObjectMode::Object,
        ObjectMode::Complex,
        ObjectMode::Extends,
        ObjectMode::Subscription,
    ];

    /// Exhaustively pins `decide_container` against `spec/ObjectAttrs.tla`
    /// (`ContainerErr`).
    #[test]
    fn container_decision_table_agrees_with_model() {
        let mut rows = 0usize;
        for mode in MODES {
            for mode_count in 0..=2 {
                for has_desc in [false, true] {
                    for has_implements in [false, true] {
                        for has_item_entity in [false, true] {
                            for has_sub_disallowed_directive in [false, true] {
                                let got = decide_container(ContainerSummary {
                                    mode,
                                    mode_count,
                                    has_desc,
                                    has_implements,
                                    has_item_entity,
                                    has_sub_disallowed_directive,
                                });
                                let is_sub = mode == ObjectMode::Subscription;
                                let is_aug =
                                    matches!(mode, ObjectMode::Complex | ObjectMode::Extends);
                                assert_eq!(got.multiple_modes, mode_count > 1);
                                assert_eq!(got.desc_on_augment, has_desc && is_aug);
                                assert_eq!(
                                    got.implements_on_subscription,
                                    has_implements && is_sub
                                );
                                assert_eq!(got.entity_on_subscription, has_item_entity && is_sub);
                                assert_eq!(
                                    got.directive_on_subscription,
                                    has_sub_disallowed_directive && is_sub
                                );
                                rows += 1;
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(rows, 4 * 3 * 16);
    }

    /// Exhaustively pins `decide_method` against `spec/ObjectAttrs.tla`
    /// (`MethodOut`).
    #[test]
    fn method_decision_table_agrees_with_model() {
        let mut rows = 0usize;
        for object_mode in MODES {
            for entity_count in 0..=2 {
                for has_subscription_attr in [false, true] {
                    for has_skip in [false, true] {
                        for has_stream in [false, true] {
                            for has_other_graphql_opts in [false, true] {
                                let got = decide_method(MethodSummary {
                                    object_mode,
                                    entity_count,
                                    has_subscription_attr,
                                    has_skip,
                                    has_stream,
                                    has_other_graphql_opts,
                                });
                                let is_sub_mode = object_mode == ObjectMode::Subscription;
                                let has_opts = has_stream || has_other_graphql_opts;
                                if has_skip {
                                    assert_eq!(got.kind, MethodKind::Skip);
                                    assert_eq!(got.skip_with_entity, entity_count > 0);
                                    assert_eq!(got.skip_with_graphql_opts, has_opts);
                                    assert_eq!(
                                        got.subscription_attr_on_method,
                                        has_subscription_attr
                                    );
                                    assert!(!got.stream_on_subscription);
                                } else if entity_count > 0 {
                                    assert_eq!(got.kind, MethodKind::Entity);
                                    assert_eq!(got.entity_on_subscription, is_sub_mode);
                                    assert_eq!(got.multiple_entities, entity_count > 1);
                                    assert_eq!(
                                        got.entity_with_subscription_attr,
                                        has_subscription_attr
                                    );
                                    assert_eq!(got.entity_with_graphql_opts, has_opts);
                                    assert!(!got.stream_on_subscription);
                                } else {
                                    let is_sub = is_sub_mode || has_subscription_attr;
                                    let want_site = if is_sub {
                                        Site::Subscription
                                    } else if has_stream {
                                        Site::ListStream
                                    } else {
                                        Site::Resolver
                                    };
                                    assert_eq!(got.kind, MethodKind::Field(want_site));
                                    assert_eq!(
                                        got.subscription_attr_on_method,
                                        has_subscription_attr
                                    );
                                    assert_eq!(got.stream_on_subscription, is_sub && has_stream);
                                    // StreamNotSilentlyDropped: if accepted with stream, site is ListStream.
                                    let any_err = got.subscription_attr_on_method
                                        || got.stream_on_subscription;
                                    if has_stream && !any_err {
                                        assert_eq!(got.kind, MethodKind::Field(Site::ListStream));
                                    }
                                }
                                rows += 1;
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(rows, 4 * 3 * 16);
    }
}
