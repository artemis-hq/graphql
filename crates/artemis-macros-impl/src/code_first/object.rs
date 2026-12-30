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
    ArgDefault, AttrSlot, DirectiveMask, Directives, emit_opt_desc, extract_doc_comment,
    parse_lit_type, parse_rename_rule, push_syn_err,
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

/// An explicit mode flag on `#[object(...)]` (`complex`, `extends`, or
/// `subscription`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum ModeFlag {
    Complex,
    Extends,
    Subscription,
}

impl ModeFlag {
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn into_object_mode(self) -> ObjectMode {
        match self {
            Self::Complex => ObjectMode::Complex,
            Self::Extends => ObjectMode::Extends,
            Self::Subscription => ObjectMode::Subscription,
        }
    }
}

/// Explicit state machine for `#[object(...)]` container mode selection
/// (`spec/ObjectAttrs.tla`).
///
/// Replaces `(mode: ObjectMode, mode_count: usize)` so conflicting flags
/// transition to a single order-independent `Conflict` state rather than
/// letting the last flag overwrite `mode`.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub(crate) enum ContainerMode {
    #[default]
    Default,
    Single(ModeFlag),
    Conflict,
}

impl ContainerMode {
    /// Pure transition function over `(ContainerMode, ModeFlag)`
    /// (`spec/ObjectAttrs.tla`).
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn apply(self, flag: ModeFlag) -> Self {
        match self {
            Self::Default => match flag {
                ModeFlag::Complex => Self::Single(ModeFlag::Complex),
                ModeFlag::Extends => Self::Single(ModeFlag::Extends),
                ModeFlag::Subscription => Self::Single(ModeFlag::Subscription),
            },
            Self::Single(_) => match flag {
                ModeFlag::Complex | ModeFlag::Extends | ModeFlag::Subscription => Self::Conflict,
            },
            Self::Conflict => match flag {
                ModeFlag::Complex | ModeFlag::Extends | ModeFlag::Subscription => Self::Conflict,
            },
        }
    }

    /// Resolve an unambiguous mode (`Default` or `Single`), or `None` on `Conflict`.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub(crate) const fn resolve(self) -> Option<ObjectMode> {
        match self {
            Self::Default => Some(ObjectMode::Object),
            Self::Single(flag) => Some(flag.into_object_mode()),
            Self::Conflict => None,
        }
    }
}

/// Abstract inputs to the `#[object]` container validation table
/// (`spec/ObjectAttrs.tla`).
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct ContainerSummary {
    pub(crate) mode: ContainerMode,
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
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn decide_container(s: ContainerSummary) -> ContainerErrors {
    match s.mode {
        ContainerMode::Default => ContainerErrors {
            multiple_modes: false,
            desc_on_augment: false,
            implements_on_subscription: false,
            entity_on_subscription: false,
            directive_on_subscription: false,
        },
        ContainerMode::Single(flag) => match flag {
            ModeFlag::Complex | ModeFlag::Extends => ContainerErrors {
                multiple_modes: false,
                desc_on_augment: s.has_desc,
                implements_on_subscription: false,
                entity_on_subscription: false,
                directive_on_subscription: false,
            },
            ModeFlag::Subscription => ContainerErrors {
                multiple_modes: false,
                desc_on_augment: false,
                implements_on_subscription: s.has_implements,
                entity_on_subscription: s.has_item_entity,
                directive_on_subscription: s.has_sub_disallowed_directive,
            },
        },
        ContainerMode::Conflict => ContainerErrors {
            multiple_modes: true,
            desc_on_augment: false,
            implements_on_subscription: false,
            entity_on_subscription: false,
            directive_on_subscription: false,
        },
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

/// Parameter metadata table indexed by `sig.inputs` position (`Param::input_idx`),
/// so dropped invalid parameters or leading `&self` receivers can never shift
/// `#[graphql(...)]` metadata onto the wrong parameter.
struct ParamMetaTable(Vec<Option<ParamMeta>>);

impl ParamMetaTable {
    fn get(&self, param: &func::Param<'_>) -> Option<&ParamMeta> {
        self.0.get(param.input_idx).and_then(Option::as_ref)
    }
}

struct FieldEntry<'a> {
    gql_name: String,
    desc: Option<String>,
    directives: Directives,
    site: Site,
    func: Func<'a>,
    param_metas: ParamMetaTable,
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
        param_metas: ParamMetaTable,
        ty_override: AttrSlot<Box<Type>>,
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
    let mut container_mode = ContainerMode::Default;
    let mut rename_fields: AttrSlot<RenameRule> = AttrSlot::Unset;
    let mut cf = CfCrate::default_path();
    let mut server_override: Option<Type> = None;
    let mut directives = Directives::default();
    let mut sub_disallowed_dir_span: Option<Span> = None;
    let mut implements: Vec<LitStr> = Vec::new();
    let mut desc_override: Option<(String, Span)> = None;

    let mut attr_parsed_ok = true;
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
                rename_fields.parse_lit(
                    &meta,
                    "`rename_all` cannot be specified more than once",
                    &mut errors,
                    |s, errors| parse_rename_rule(&s, errors),
                );
                Ok(())
            } else if meta.path.is_ident("rename_fields") || meta.path.is_ident("rename_items") {
                let bad = meta
                    .path
                    .get_ident()
                    .map_or_else(String::new, ToString::to_string);
                Err(meta.error(format!("use `rename_all` instead of `{bad}`")))
            } else if meta.path.is_ident("complex") {
                container_mode = container_mode.apply(ModeFlag::Complex);
                Ok(())
            } else if meta.path.is_ident("extends") {
                container_mode = container_mode.apply(ModeFlag::Extends);
                Ok(())
            } else if meta.path.is_ident("subscription") {
                container_mode = container_mode.apply(ModeFlag::Subscription);
                Ok(())
            } else if meta.path.is_ident("implements") {
                let s: LitStr = meta.value()?.parse()?;
                implements.push(s);
                Ok(())
            } else if meta.path.is_ident("crate") {
                let ty = parse_crate_type(&meta)?;
                if cf.is_custom() {
                    errors.at(
                        meta.path.span(),
                        "`crate` cannot be specified more than once",
                    );
                } else {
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
            attr_parsed_ok = false;
            push_syn_err(&mut errors, e);
        }
    }

    let rename_fields = rename_fields.take_valid().unwrap_or(RenameRule::CamelCase);

    let (gql_name, has_named_self_ty) = if let Some(seg) = last_path_segment(&item.self_ty) {
        (
            name_override.unwrap_or_else(|| strip_raw_owned(seg.ident.to_string())),
            true,
        )
    } else {
        errors.spanned(
            &item.self_ty,
            "`#[object]` requires a named type (or pass `name = \"...\"`)",
        );
        (name_override.unwrap_or_default(), false)
    };

    let fallback_mode = if attr_parsed_ok && has_named_self_ty {
        container_mode.resolve()
    } else {
        None
    };

    // Collect and strip impl-level `#[entity(...)]` attributes (e.g.
    // `#[entity(key = "sku", loader = ProductLoader)]` or `#[entity(from_representation)]`).
    let is_subscription_container = matches!(
        container_mode,
        ContainerMode::Single(ModeFlag::Subscription)
    );
    let mut item_entities: Vec<EntityMode> = Vec::new();
    let mut first_item_entity_span: Option<Span> = None;
    if !item.attrs.is_empty() {
        let mut i = 0;
        while i < item.attrs.len() {
            if item.attrs[i].path().is_ident("entity") {
                let entity_attr = item.attrs.remove(i);
                first_item_entity_span.get_or_insert_with(|| entity_attr.span());
                if !is_subscription_container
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
                if !is_subscription_container {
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
        mode: container_mode,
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

    // When container flags conflict, use `ObjectMode::Object` so method-level
    // validation is order-independent and emits no mode-specific secondary errors.
    let effective_mode = container_mode.resolve().unwrap_or(ObjectMode::Object);
    let receiver_mode = if effective_mode == ObjectMode::Complex {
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
            effective_mode,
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
                        let inputs = parsed.batch_keys_count();
                        if inputs != 1 {
                            errors.at(
                                method.sig.ident.span(),
                                "a batch #[entity] function takes exactly one keys parameter (`Vec<K>`, `#[rep] Vec<K>`, or `Vec<Representation>`)",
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
                        if ty_override.is_unset() {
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
                        // With conflicting modes the block may be meant as a
                        // subscription root, where a stream is right.
                        if container_mode != ContainerMode::Conflict
                            && let Some(stream_ty) = parsed.misplaced_stream()
                        {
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
                for p in &parsed.params {
                    if !matches!(p.role, Role::Input { .. })
                        && let Some(span) = param_metas.get(p).and_then(|m| m.attr_span)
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
                    ty_override: ty_override.take_valid(),
                });
            }
        }
    }

    // `Conflict` resolves to `None` and always reported an error above.
    let Some(mode) = container_mode.resolve().filter(|_| errors.is_empty()) else {
        let errs = lazy(|out| errors.emit(out));
        let fallback = fallback_mode
            .map(|resolved_mode| emit_object_fallback(resolved_mode, &cf, &item))
            .unwrap_or_default();
        return quote! {
            #item
            #fallback
            #errs
        };
    };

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

/// Placeholder trait impls emitted alongside compile errors so downstream
/// `Schema::build(...)` or `#[derive(SimpleObject)] #[graphql(complex)]`
/// call sites do not add cascading `E0277` errors (`spec/Expansion.tla`,
/// `ObjectMethodOutcome::implEmitted`).
#[deny(clippy::wildcard_enum_match_arm)]
fn emit_object_fallback(mode: ObjectMode, cf: &CfCrate, item: &RawItemImpl) -> TokenStream {
    let self_ty = &item.self_ty;
    let (impl_generics, _, where_clause) = item.generics.split_for_impl();
    match mode {
        ObjectMode::Object => quote! {
            #[automatically_derived]
            impl #impl_generics #cf::GraphQLType for #self_ty #where_clause {
                fn type_name() -> ::std::borrow::Cow<'static, str> {
                    ::core::unreachable!()
                }
                fn register(_: &mut #cf::TypeRegistry) {
                    ::core::unreachable!()
                }
            }

            #[automatically_derived]
            impl #impl_generics #cf::ObjectType for #self_ty #where_clause {
                fn register_resolvers(self, _: &mut #cf::TypeRegistry) {
                    ::core::unreachable!()
                }
            }
        },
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
        ObjectMode::Subscription => quote! {
            #[automatically_derived]
            impl #impl_generics #cf::GraphQLType for #self_ty #where_clause {
                fn type_name() -> ::std::borrow::Cow<'static, str> {
                    ::core::unreachable!()
                }
                fn register(_: &mut #cf::TypeRegistry) {
                    ::core::unreachable!()
                }
            }

            #[automatically_derived]
            impl #impl_generics #cf::SubscriptionType for #self_ty #where_clause {
                fn register_subscription(self, _: &mut #cf::TypeRegistry) {
                    ::core::unreachable!()
                }
            }
        },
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
    let mut skip_span: Option<Span> = None;
    let mut stream_span: Option<Span> = None;
    let mut desc_override: Option<String> = None;
    let mut ty_override: AttrSlot<Box<Type>> = AttrSlot::Unset;
    let mut directives = Directives::default();
    let mut other_opt_span: Option<Span> = None;

    for attr in &graphql_attrs {
        if let Err(e) = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("skip") {
                if skip_span.is_some() {
                    errors.at(
                        meta.path.span(),
                        "`skip` cannot be specified more than once",
                    );
                } else {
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
                if stream_span.is_some() {
                    errors.at(
                        meta.path.span(),
                        "`stream` cannot be specified more than once",
                    );
                } else {
                    stream_span = Some(meta.path.span());
                }
                Ok(())
            } else if meta.path.is_ident("ty") {
                other_opt_span.get_or_insert_with(|| meta.path.span());
                ty_override.parse_lit(
                    &meta,
                    "`ty` cannot be specified more than once",
                    errors,
                    |s, errors| parse_lit_type(&s, errors).map(Box::new),
                );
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
        || !ty_override.is_unset()
        || !directives.items.is_empty();
    let cls = decide_method(MethodSummary {
        object_mode: mode,
        entity_count: entity_attrs.len(),
        has_subscription_attr: !sub_attrs.is_empty(),
        has_skip: skip_span.is_some(),
        has_stream: stream_span.is_some(),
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
            // Indexed by `sig.inputs` position (`Param::input_idx`) so `FnArg::Receiver`
            // and parameters dropped by `func::parse` never shift lookups.
            let mut param_metas = Vec::with_capacity(method.sig.inputs.len());
            for input in &mut method.sig.inputs {
                let FnArg::Typed(pt) = input else {
                    param_metas.push(None);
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
                param_metas.push(Some(pm));
            }

            let helpers = func::strip_helpers(&mut method.sig, errors);

            Some(PreparedMethod::Field {
                item_idx,
                gql_name,
                desc,
                directives,
                site,
                param_metas: ParamMetaTable(param_metas),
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

#[cfg(test)]
mod tests {
    use super::*;

    const PLAIN: MethodSummary = MethodSummary {
        object_mode: ObjectMode::Object,
        entity_count: 0,
        has_subscription_attr: false,
        has_skip: false,
        has_stream: false,
        has_other_graphql_opts: false,
    };

    /// `stream` next to `skip` is reported, not silently dropped.
    #[test]
    fn skip_rejects_stream() {
        let got = decide_method(MethodSummary {
            has_skip: true,
            has_stream: true,
            ..PLAIN
        });
        assert_eq!(got.kind, MethodKind::Skip);
        assert!(got.skip_with_graphql_opts);
    }

    /// `#[subscription]` next to `#[entity]` is reported, not silently dropped.
    #[test]
    fn entity_rejects_subscription_attr() {
        let got = decide_method(MethodSummary {
            entity_count: 1,
            has_subscription_attr: true,
            ..PLAIN
        });
        assert_eq!(got.kind, MethodKind::Entity);
        assert!(got.entity_with_subscription_attr);
    }

    fn collect_compile_errors(ts: TokenStream) -> Vec<String> {
        use proc_macro2::TokenTree;
        let tokens: Vec<TokenTree> = ts.into_iter().collect();
        let mut out = Vec::new();
        let mut i = 0;
        while i < tokens.len() {
            if let TokenTree::Ident(id) = &tokens[i]
                && id == "compile_error"
                && matches!(tokens.get(i + 1), Some(TokenTree::Punct(p)) if p.as_char() == '!')
                && let Some(TokenTree::Group(g)) = tokens.get(i + 2)
            {
                let msg = g
                    .stream()
                    .into_iter()
                    .find_map(|tt| match tt {
                        TokenTree::Literal(lit) => syn::parse_str::<syn::LitStr>(&lit.to_string())
                            .ok()
                            .map(|s| s.value()),
                        _ => None,
                    })
                    .unwrap_or_default();
                out.push(msg);
                i += 3;
                continue;
            }
            if let TokenTree::Group(g) = &tokens[i] {
                out.extend(collect_compile_errors(g.stream()));
            }
            i += 1;
        }
        out
    }

    #[test]
    fn param_metas_index_shift_does_not_drop_or_misattribute_graphql_attr() {
        // Case A: earlier invalid param dropped by `func::parse` must not drop
        // `#[graphql(...)]` diagnostic on a subsequent non-input param.
        let out_a = expand(
            quote!(),
            quote! {
                impl Query {
                    fn broken(bad: &String, #[data] #[graphql(default = 1)] db: &Db) -> i64 {
                        let _ = (bad, db);
                        1
                    }
                }
            },
        );
        let errs_a = collect_compile_errors(out_a);
        assert!(
            errs_a
                .iter()
                .any(|m| m.contains("only applies to GraphQL arguments")),
            "dropped earlier param must not suppress non-input `#[graphql]` error, got: {errs_a:?}"
        );

        // Case B: earlier invalid input param WITH `#[graphql(default = 1)]`
        // followed by a clean `#[data]` param must NOT misattribute a non-input
        // `#[graphql]` error onto the input param.
        let out_b = expand(
            quote!(),
            quote! {
                impl Query {
                    fn broken(#[graphql(default = 1)] bad: &String, #[data] db: &Db) -> i64 {
                        let _ = (bad, db);
                        1
                    }
                }
            },
        );
        let errs_b = collect_compile_errors(out_b);
        assert!(
            !errs_b
                .iter()
                .any(|m| m.contains("only applies to GraphQL arguments")),
            "dropped input param's `#[graphql]` must not be misattributed to later `#[data]`, got: {errs_b:?}"
        );

        // Case C: with `&self` receiver before a dropped param and a `#[data]`
        // param carrying `#[graphql(...)]`.
        let out_c = expand(
            quote!(),
            quote! {
                impl Query {
                    fn broken(&self, bad: &String, #[data] #[graphql(default = 1)] db: &Db) -> i64 {
                        let _ = (bad, db);
                        1
                    }
                }
            },
        );
        let errs_c = collect_compile_errors(out_c);
        assert!(
            errs_c
                .iter()
                .any(|m| m.contains("only applies to GraphQL arguments")),
            "receiver + dropped param must not suppress non-input `#[graphql]` error, got: {errs_c:?}"
        );
    }

    #[test]
    fn conflicting_object_modes_are_order_independent() {
        let item = quote! {
            #[entity(from_representation)]
            impl Mixed {
                fn ping(&self) -> i64 {
                    1
                }
            }
        };
        let errs_a = collect_compile_errors(expand(
            quote!(
                complex,
                subscription,
                implements = "Node",
                desc = "d",
                key = "id"
            ),
            item.clone(),
        ));
        let errs_b = collect_compile_errors(expand(
            quote!(
                subscription,
                complex,
                implements = "Node",
                desc = "d",
                key = "id"
            ),
            item,
        ));
        assert_eq!(
            errs_a, errs_b,
            "conflicting #[object] modes must produce identical diagnostics regardless of flag order"
        );
        assert!(
            errs_a
                .iter()
                .any(|m| m
                    .contains("accepts at most one of `complex`, `extends`, or `subscription`")),
            "expected multiple-modes error, got: {errs_a:?}"
        );
    }

    #[test]
    fn object_rename_all_invalid_followed_by_valid_reports_duplicate() {
        let errs = collect_compile_errors(expand(
            quote!(rename_all = "bogus", rename_all = "snake_case"),
            quote! {
                impl Query {
                    fn my_field() -> i64 {
                        1
                    }
                }
            },
        ));
        assert!(
            errs.iter().any(|m| m.contains("unknown rename rule")),
            "expected invalid rename_all error, got: {errs:?}"
        );
        assert!(
            errs.iter()
                .any(|m| m.contains("`rename_all` cannot be specified more than once")),
            "expected duplicate rename_all error after invalid first `rename_all`, got: {errs:?}"
        );
    }

    #[test]
    fn object_method_error_emits_fallback_trait_impls() {
        let bad_impl = quote! {
            impl Query {
                fn bad(x: &String) -> i64 {
                    let _ = x;
                    1
                }
            }
        };

        let obj = expand(quote!(), bad_impl.clone()).to_string();
        assert!(
            obj.contains("GraphQLType for Query") && obj.contains("ObjectType for Query"),
            "#[object] error must emit fallback GraphQLType + ObjectType impls, got:\n{obj}"
        );

        let complex = expand(quote!(complex), bad_impl.clone()).to_string();
        assert!(
            complex.contains("ComplexObject for Query"),
            "#[object(complex)] error must emit fallback ComplexObject impl, got:\n{complex}"
        );

        let extends = expand(quote!(extends), bad_impl.clone()).to_string();
        assert!(
            extends.contains("ObjectExtension for Query"),
            "#[object(extends)] error must emit fallback ObjectExtension impl, got:\n{extends}"
        );

        let sub = expand(quote!(subscription), bad_impl).to_string();
        assert!(
            sub.contains("GraphQLType for Query") && sub.contains("SubscriptionType for Query"),
            "#[object(subscription)] error must emit fallback GraphQLType + SubscriptionType impls, got:\n{sub}"
        );
    }

    /// Exhaustively pins `ContainerMode::apply` + `decide_container` against
    /// `spec/ObjectAttrs.tla` Table 1 (all flag pairs for commutativity + all
    /// 5 `ContainerMode` variants x 16 boolean flag combinations = 80 rows).
    #[test]
    fn container_mode_table_agrees_with_model() {
        const FLAGS: [ModeFlag; 3] = [ModeFlag::Complex, ModeFlag::Extends, ModeFlag::Subscription];
        for f1 in FLAGS {
            assert_eq!(ContainerMode::Default.apply(f1), ContainerMode::Single(f1));
            for f2 in FLAGS {
                let fwd = ContainerMode::Default.apply(f1).apply(f2);
                let rev = ContainerMode::Default.apply(f2).apply(f1);
                assert_eq!(fwd, ContainerMode::Conflict, "({f1:?}, {f2:?})");
                assert_eq!(fwd, rev, "mode transition must be commutative");
                for f3 in FLAGS {
                    assert_eq!(fwd.apply(f3), ContainerMode::Conflict);
                }
            }
        }

        let modes = [
            ContainerMode::Default,
            ContainerMode::Single(ModeFlag::Complex),
            ContainerMode::Single(ModeFlag::Extends),
            ContainerMode::Single(ModeFlag::Subscription),
            ContainerMode::Conflict,
        ];
        let mut rows = 0usize;
        for mode in modes {
            for has_desc in [false, true] {
                for has_implements in [false, true] {
                    for has_item_entity in [false, true] {
                        for has_sub_disallowed_directive in [false, true] {
                            let got = decide_container(ContainerSummary {
                                mode,
                                has_desc,
                                has_implements,
                                has_item_entity,
                                has_sub_disallowed_directive,
                            });
                            let want = ContainerErrors {
                                multiple_modes: matches!(mode, ContainerMode::Conflict),
                                desc_on_augment: has_desc
                                    && matches!(
                                        mode,
                                        ContainerMode::Single(
                                            ModeFlag::Complex | ModeFlag::Extends
                                        )
                                    ),
                                implements_on_subscription: has_implements
                                    && matches!(
                                        mode,
                                        ContainerMode::Single(ModeFlag::Subscription)
                                    ),
                                entity_on_subscription: has_item_entity
                                    && matches!(
                                        mode,
                                        ContainerMode::Single(ModeFlag::Subscription)
                                    ),
                                directive_on_subscription: has_sub_disallowed_directive
                                    && matches!(
                                        mode,
                                        ContainerMode::Single(ModeFlag::Subscription)
                                    ),
                            };
                            assert_eq!(got, want);
                            rows += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(rows, 80);
    }

    #[test]
    fn object_method_invalid_ty_does_not_emit_spurious_unit_return_error() {
        let errs = collect_compile_errors(expand(
            quote!(),
            quote! {
                impl Query {
                    #[graphql(ty = "123 not a type")]
                    fn f() {}
                }
            },
        ));
        assert!(!errs.is_empty(), "expected type parse error");
        assert!(
            !errs
                .iter()
                .any(|m| m.contains("must declare a return type")),
            "invalid `ty` must not emit spurious unit-return error, got: {errs:?}"
        );

        let dup_errs = collect_compile_errors(expand(
            quote!(),
            quote! {
                impl Query {
                    #[graphql(ty = "123 not a type", ty = "i64")]
                    fn f() {}
                }
            },
        ));
        assert!(
            dup_errs
                .iter()
                .any(|m| m.contains("`ty` cannot be specified more than once")),
            "expected duplicate `ty` after invalid first `ty`, got: {dup_errs:?}"
        );
    }

    #[test]
    fn conflicting_object_modes_do_not_suggest_subscription_for_streams() {
        for attr in [
            quote!(complex, subscription),
            quote!(subscription, complex),
            quote!(subscription, extends),
        ] {
            let errs = collect_compile_errors(expand(
                attr,
                quote! {
                    impl Events {
                        fn ticks() -> impl Stream<Item = i64> {
                            iter(0..1)
                        }
                    }
                },
            ));
            assert_eq!(
                errs,
                ["`#[object]` accepts at most one of `complex`, `extends`, or `subscription`"],
                "conflicting modes must not add a mode-specific stream error"
            );
        }
    }

    #[test]
    fn object_non_string_ty_and_rename_all_are_invalid_not_unset() {
        let errs = collect_compile_errors(expand(
            quote!(),
            quote! {
                impl Query {
                    #[graphql(ty = 123, ty = "i64")]
                    fn f() {}
                }
            },
        ));
        assert!(
            errs.iter().any(|m| m.contains("expected string literal"))
                && errs
                    .iter()
                    .any(|m| m.contains("`ty` cannot be specified more than once")),
            "expected value and duplicate errors, got: {errs:?}"
        );
        assert!(
            !errs
                .iter()
                .any(|m| m.contains("must declare a return type")),
            "a non-string `ty` must not emit a spurious unit-return error, got: {errs:?}"
        );

        let errs = collect_compile_errors(expand(
            quote!(rename_all = 123, rename_all = "snake_case"),
            quote! {
                impl Query {
                    fn f() -> i64 {
                        1
                    }
                }
            },
        ));
        assert!(
            errs.iter()
                .any(|m| m.contains("`rename_all` cannot be specified more than once")),
            "expected duplicate rename_all error, got: {errs:?}"
        );
    }

    /// `spec/Expansion.tla` `ObjectFallbackIffContainerKnown`: placeholder impls
    /// are never guessed when the container does not say which traits it promises.
    #[test]
    fn unknown_container_emits_no_fallback_trait_impls() {
        let method = quote!(
            fn bad(x: &String) -> i64 {
                1
            }
        );
        for (attr, self_ty) in [
            (quote!(complex, subscription), quote!(Query)),
            (quote!(subscription, bogus), quote!(Query)),
            (quote!(name = 123), quote!(Query)),
            (quote!(name = "Query"), quote!((Query, i64))),
        ] {
            let out = expand(attr.clone(), quote!(impl #self_ty { #method }));
            assert!(
                !out.to_string().contains("automatically_derived"),
                "`{attr}` on `{self_ty}` must not emit fallback impls, got:\n{out}"
            );
            let errs = collect_compile_errors(out);
            assert!(
                errs.iter().any(|m| m.contains("take `String`")),
                "`{attr}` on `{self_ty}`: methods are still checked, got: {errs:?}"
            );
        }
    }
}
