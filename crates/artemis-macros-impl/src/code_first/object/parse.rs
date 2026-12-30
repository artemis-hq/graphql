//! Attribute parsing, validation, and method preparation for `#[object]`.

use proc_macro2::{Span, TokenStream};
use syn::spanned::Spanned;
use syn::{Expr, FnArg, LitStr, Type};

use crate::args::{Args, Positional};
use crate::diag::Errors;
use crate::forms::{
    EntityAttrSite, EntityFnKind, EntityItemKind, EntityOpts, EntitySym, decide_entity_fn,
    decide_entity_item, decide_entity_key,
};
use crate::func::{self, Output, ReceiverMode, Role, Site};
use crate::item::{EntityMode, RawImplFn, RawImplItem};
use crate::meta::{
    ArgDefault, AttrSlot, DirectiveMask, Directives, extract_doc_comment, parse_lit_type,
    parse_rename_rule, push_syn_err,
};
use crate::names::{RenameRule, strip_raw_owned};

use super::super::{CfCrate, parse_crate_type};
use super::{
    ContainerAttrs, ContainerMode, EntityEntry, FieldEntry, MethodKind, ModeFlag, ObjectMode,
    ParamMeta, ParamMetaTable, PreparedMethod,
};

struct ContainerParseState {
    name_override: Option<String>,
    container_mode: ContainerMode,
    rename_fields: AttrSlot<RenameRule>,
    cf: CfCrate,
    server_override: Option<Type>,
    directives: Directives,
    sub_disallowed_dir_span: Option<Span>,
    implements: Vec<LitStr>,
    desc_override: Option<(String, Span)>,
}

impl ContainerParseState {
    fn new() -> Self {
        Self {
            name_override: None,
            container_mode: ContainerMode::Default,
            rename_fields: AttrSlot::Unset,
            cf: CfCrate::default_path(),
            server_override: None,
            directives: Directives::default(),
            sub_disallowed_dir_span: None,
            implements: Vec::new(),
            desc_override: None,
        }
    }

    fn apply_meta(
        &mut self,
        meta: &syn::meta::ParseNestedMeta<'_>,
        errors: &mut Errors,
    ) -> syn::Result<()> {
        if meta.path.is_ident("name") {
            let s: LitStr = meta.value()?.parse()?;
            if self.name_override.is_some() {
                errors.at(
                    meta.path.span(),
                    "`name` cannot be specified more than once",
                );
            } else {
                self.name_override = Some(s.value());
            }
            Ok(())
        } else if meta.path.is_ident("desc") {
            let s: LitStr = meta.value()?.parse()?;
            if self.desc_override.is_some() {
                errors.at(
                    meta.path.span(),
                    "`desc` cannot be specified more than once",
                );
            } else {
                self.desc_override = Some((s.value(), meta.path.span()));
            }
            Ok(())
        } else if meta.path.is_ident("rename_all") {
            self.rename_fields.parse_lit(
                meta,
                "`rename_all` cannot be specified more than once",
                errors,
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
            self.container_mode = self.container_mode.apply(ModeFlag::Complex);
            Ok(())
        } else if meta.path.is_ident("extends") {
            self.container_mode = self.container_mode.apply(ModeFlag::Extends);
            Ok(())
        } else if meta.path.is_ident("subscription") {
            self.container_mode = self.container_mode.apply(ModeFlag::Subscription);
            Ok(())
        } else if meta.path.is_ident("implements") {
            let s: LitStr = meta.value()?.parse()?;
            self.implements.push(s);
            Ok(())
        } else if meta.path.is_ident("crate") {
            let ty = parse_crate_type(meta)?;
            if self.cf.is_custom() {
                errors.at(
                    meta.path.span(),
                    "`crate` cannot be specified more than once",
                );
            } else {
                self.cf.set(ty);
            }
            Ok(())
        } else if meta.path.is_ident("server_crate") {
            let ty = parse_crate_type(meta)?;
            if self.server_override.is_some() {
                errors.at(
                    meta.path.span(),
                    "`server_crate` cannot be specified more than once",
                );
            } else {
                self.server_override = Some(ty);
            }
            Ok(())
        } else if self
            .directives
            .try_parse_meta_masked(meta, DirectiveMask::OBJECT)?
        {
            if let Some(last) = self.directives.items.last()
                && !DirectiveMask::SUBSCRIPTION.allows(last)
            {
                self.sub_disallowed_dir_span
                    .get_or_insert_with(|| meta.path.span());
            }
            Ok(())
        } else {
            Err(meta.error("unknown attribute on `#[object]`"))
        }
    }
}

pub(super) fn parse_container_attrs(attr: TokenStream, errors: &mut Errors) -> ContainerAttrs {
    let mut state = ContainerParseState::new();
    let mut attr_parsed_ok = true;
    if !attr.is_empty() {
        let parser = syn::meta::parser(|meta| state.apply_meta(&meta, errors));
        if let Err(e) = syn::parse::Parser::parse2(parser, attr) {
            attr_parsed_ok = false;
            push_syn_err(errors, e);
        }
    }

    ContainerAttrs {
        name_override: state.name_override,
        container_mode: state.container_mode,
        rename_fields: state
            .rename_fields
            .take_valid()
            .unwrap_or(RenameRule::CamelCase),
        cf: state.cf,
        server_override: state.server_override,
        directives: state.directives,
        sub_disallowed_dir_span: state.sub_disallowed_dir_span,
        implements: state.implements,
        desc_override: state.desc_override,
        attr_parsed_ok,
    }
}

/// Validate container-level attribute combinations against `ContainerMode`
/// (`spec/ObjectAttrs.tla`), emitting diagnostics directly into `errors`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn validate_container(
    mode: ContainerMode,
    desc_span: Option<Span>,
    implements_span: Option<Span>,
    item_entity_span: Option<Span>,
    sub_disallowed_dir_span: Option<Span>,
    errors: &mut Errors,
) {
    match mode {
        ContainerMode::Default => {}
        ContainerMode::Single(flag) => match flag {
            ModeFlag::Complex | ModeFlag::Extends => {
                if let Some(span) = desc_span {
                    errors.at(
                        span,
                        "`desc` is only supported on `#[object]` and `#[object(subscription)]`; \
                         `#[object(complex)]` and `#[object(extends)]` augment an existing type",
                    );
                }
            }
            ModeFlag::Subscription => {
                if let Some(span) = implements_span {
                    errors.at(
                        span,
                        "`implements` is not supported on `#[object(subscription)]`",
                    );
                }
                if let Some(span) = item_entity_span {
                    errors.at(
                        span,
                        "`#[entity]` / `#[entity_key]` is not supported on `#[object(subscription)]`",
                    );
                }
                if let Some(span) = sub_disallowed_dir_span {
                    errors.at(
                        span,
                        "this federation directive is not supported on `#[object(subscription)]`",
                    );
                }
            }
        },
        ContainerMode::Conflict => {
            errors.at(
                Span::call_site(),
                "`#[object]` accepts at most one of `complex`, `extends`, or `subscription`",
            );
        }
    }
}

/// Collect and strip impl-level `#[entity(...)]` and `#[entity_key(...)]` attributes.
pub(super) fn drain_item_entities(
    attrs: &mut Vec<syn::Attribute>,
    gql_name: &str,
    is_subscription_container: bool,
    errors: &mut Errors,
) -> (Vec<EntityMode>, Option<Span>) {
    let mut item_entities = Vec::new();
    let mut first_span = None;
    let mut i = 0;
    while i < attrs.len() {
        if attrs[i].path().is_ident("entity") {
            let entity_attr = attrs.remove(i);
            first_span.get_or_insert_with(|| entity_attr.span());
            if !is_subscription_container
                && let Some(ent) = parse_item_entity_attr(&entity_attr, gql_name, errors)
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
        } else if attrs[i].path().is_ident("entity_key") {
            let attr = attrs.remove(i);
            first_span.get_or_insert_with(|| attr.span());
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
    (item_entities, first_span)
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
        EntityOpts {
            loader,
            loader_name,
            key: keys,
        },
        true,
    ) {
        Ok((_, EntityItemKind::Loader { loader, name, keys })) => {
            Some(EntityMode::LoaderDirect { loader, name, keys })
        }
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
        parse_entity_key_method_attr(entity_attr, &args, gql_name, errors)?
    } else {
        parse_entity_fn_method_attr(entity_attr, &args, gql_name, errors)?
    };
    let site = mode.site();
    Some((mode, site))
}

fn parse_entity_key_method_attr(
    entity_attr: &syn::Attribute,
    args: &Args,
    gql_name: &str,
    errors: &mut Errors,
) -> Option<EntityMode> {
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
            format!("`#[entity_key]` on `#[object]` for `{gql_name}` cannot target `{ty_ident}`"),
        );
        return None;
    }
    match decide_entity_key(syms, loader, true) {
        Ok((_, loader)) => Some(EntityMode::LoaderKey {
            loader,
            name: loader_name,
        }),
        Err(err) => {
            errors.spanned(entity_attr, err.message(EntityAttrSite::Object));
            None
        }
    }
}

fn parse_entity_fn_method_attr(
    entity_attr: &syn::Attribute,
    args: &Args,
    gql_name: &str,
    errors: &mut Errors,
) -> Option<EntityMode> {
    if let Err(e) = args.check("#[entity]", &["loader", "loader_name", "key"], 2) {
        push_syn_err(errors, e);
        return None;
    }
    let opts = EntityOpts {
        loader: args.get("loader").map(|_| ()),
        loader_name: args.get("loader_name").map(|_| ()),
        key: args.get("key").map(|_| ()),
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
    match decide_entity_fn(syms, &opts, true) {
        Ok((_, EntityFnKind::Single)) => Some(EntityMode::Single),
        Ok((_, EntityFnKind::Batch)) => Some(EntityMode::Batch),
        Err(err) => {
            errors.spanned(
                entity_attr,
                err.message(EntityAttrSite::Object, syms.is_empty()),
            );
            None
        }
    }
}

struct MethodGraphqlOpts {
    name_override: Option<String>,
    skip_span: Option<Span>,
    stream_span: Option<Span>,
    desc_override: Option<String>,
    ty_override: AttrSlot<Box<Type>>,
    directives: Directives,
    other_opt_span: Option<Span>,
}

fn parse_method_graphql_opts(
    graphql_attrs: &[syn::Attribute],
    errors: &mut Errors,
) -> MethodGraphqlOpts {
    let mut name_override = None;
    let mut skip_span = None;
    let mut stream_span = None;
    let mut desc_override = None;
    let mut ty_override: AttrSlot<Box<Type>> = AttrSlot::Unset;
    let mut directives = Directives::default();
    let mut other_opt_span = None;

    for attr in graphql_attrs {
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

    MethodGraphqlOpts {
        name_override,
        skip_span,
        stream_span,
        desc_override,
        ty_override,
        directives,
        other_opt_span,
    }
}

/// Primary role discriminant for a method in `#[object]`, replacing coupled
/// boolean flags (`has_skip`, `entity_count > 0`, ...).
enum MethodRole<'a> {
    Skip(Span),
    Entity(&'a [(syn::Attribute, bool)]),
    Field,
}

#[deny(clippy::wildcard_enum_match_arm)]
fn classify_method(
    mode: ObjectMode,
    opts: &MethodGraphqlOpts,
    entity_attrs: &[(syn::Attribute, bool)],
    sub_attrs: &[syn::Attribute],
    ident_span: Span,
    errors: &mut Errors,
) -> MethodKind {
    let role = if let Some(span) = opts.skip_span {
        MethodRole::Skip(span)
    } else if !entity_attrs.is_empty() {
        MethodRole::Entity(entity_attrs)
    } else {
        MethodRole::Field
    };
    let opt_span = opts.stream_span.or(opts.other_opt_span);
    match role {
        MethodRole::Skip(skip_span) => {
            if !entity_attrs.is_empty() {
                errors.at(
                    skip_span,
                    "`#[graphql(skip)]` cannot be combined with `#[entity]` / `#[entity_key]`",
                );
            }
            if let Some(span) = opt_span {
                errors.at(
                    span,
                    "`#[graphql(skip)]` hides this method from GraphQL; remove other `#[graphql(...)]` options",
                );
            }
            for sub in sub_attrs {
                errors.spanned(
                    sub,
                    "use `#[object(subscription)]` on the impl block instead of `#[subscription]` on a method",
                );
            }
            MethodKind::Skip
        }
        MethodRole::Entity(attrs) => {
            if matches!(mode, ObjectMode::Subscription) {
                errors.spanned(
                    &attrs[0].0,
                    "`#[entity]` / `#[entity_key]` is not supported on `#[object(subscription)]`",
                );
            }
            for (extra, _) in &attrs[1..] {
                errors.spanned(
                    extra,
                    "a method takes at most one `#[entity]` or `#[entity_key]` attribute",
                );
            }
            for sub in sub_attrs {
                errors.spanned(
                    sub,
                    "`#[subscription]` cannot be combined with `#[entity]` / `#[entity_key]`",
                );
            }
            if let Some(span) = opt_span {
                errors.at(
                    span,
                    "`#[graphql(...)]` field options do not apply to `#[entity]` / `#[entity_key]` methods",
                );
            }
            MethodKind::Entity
        }
        MethodRole::Field => {
            for sub in sub_attrs {
                errors.spanned(
                    sub,
                    "use `#[object(subscription)]` on the impl block instead of `#[subscription]` on a method",
                );
            }
            let is_sub = matches!(mode, ObjectMode::Subscription) || !sub_attrs.is_empty();
            if is_sub && let Some(span) = opts.stream_span {
                errors.at(
                    span,
                    "`#[graphql(stream)]` is for list-stream fields on `#[object]`, not `#[object(subscription)]` methods",
                );
            }
            let _ = ident_span;
            let site = if is_sub {
                Site::Subscription
            } else if opts.stream_span.is_some() {
                Site::ListStream
            } else {
                Site::Resolver
            };
            MethodKind::Field(site)
        }
    }
}

fn extract_param_metas(sig: &mut syn::Signature, errors: &mut Errors) -> ParamMetaTable {
    let mut param_metas = Vec::with_capacity(sig.inputs.len());
    for input in &mut sig.inputs {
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
    ParamMetaTable(param_metas)
}

/// Strip all macro-owned attributes from `method`, classify it via
/// [`classify_method`], and prepare either an entity, field, or skipped entry.
///
/// Guarantees that every `#[entity]`, `#[entity_key]`, `#[subscription]`,
/// `#[graphql]`, and parameter attribute is stripped on every path
/// (including error paths), satisfying `spec/Expansion.tla::HelpersStripped`.
pub(super) fn prepare_method(
    item_idx: usize,
    method: &mut RawImplFn,
    mode: ObjectMode,
    rename_fields: RenameRule,
    gql_type_name: &str,
    receiver_mode: ReceiverMode,
    errors: &mut Errors,
) -> Option<PreparedMethod> {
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

    let mut opts = parse_method_graphql_opts(&graphql_attrs, errors);
    let kind = classify_method(
        mode,
        &opts,
        &entity_attrs,
        &sub_attrs,
        method.sig.ident.span(),
        errors,
    );

    match kind {
        MethodKind::Skip => {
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
            let gql_name = opts.name_override.unwrap_or_else(|| {
                rename_fields.apply_owned(strip_raw_owned(method.sig.ident.to_string()))
            });

            opts.directives.add_rust_deprecated(&method.attrs);
            let desc = opts
                .desc_override
                .or_else(|| extract_doc_comment(&method.attrs));
            method.add_allow_lint = true;

            let param_metas = extract_param_metas(&mut method.sig, errors);
            let helpers = func::strip_helpers(&mut method.sig, errors);

            Some(PreparedMethod::Field {
                item_idx,
                gql_name,
                desc,
                directives: opts.directives,
                site,
                param_metas,
                ty_override: opts.ty_override,
                helpers,
            })
        }
    }
}

fn validate_entity_method(
    ent_mode: &EntityMode,
    parsed: &func::Func<'_>,
    method: &RawImplFn,
    errors: &mut Errors,
) {
    let ret_span = match &method.sig.output {
        syn::ReturnType::Default => method.sig.ident.span(),
        syn::ReturnType::Type(_, t) => t.span(),
    };
    match ent_mode {
        EntityMode::Single => {}
        EntityMode::Batch => {
            let inputs = parsed.batch_keys_count();
            if inputs != 1 {
                errors.at(
                    method.sig.ident.span(),
                    "a batch #[entity] function takes exactly one keys parameter (`Vec<K>`, `#[rep] Vec<K>`, or `Vec<Representation>`)",
                );
            } else if func::batch_output(parsed).is_none() {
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
}

fn validate_field_method(
    site: Site,
    parsed: &func::Func<'_>,
    method: &RawImplFn,
    ty_override: &AttrSlot<Box<Type>>,
    param_metas: &ParamMetaTable,
    container_mode: ContainerMode,
    errors: &mut Errors,
) {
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
}

pub(super) fn finalize_methods<'a>(
    items: &'a [RawImplItem],
    prepared: Vec<PreparedMethod>,
    container_mode: ContainerMode,
    gql_name: &str,
    receiver_mode: ReceiverMode,
    has_item_entities: bool,
    errors: &mut Errors,
) -> (Vec<FieldEntry<'a>>, Vec<EntityEntry<'a>>) {
    let mut fields: Vec<FieldEntry<'a>> = Vec::with_capacity(prepared.len());
    let mut entities = Vec::new();
    for prep in prepared {
        match prep {
            PreparedMethod::Entity {
                item_idx,
                mode: ent_mode,
                site,
                helpers,
            } => {
                let RawImplItem::Fn(method) = &items[item_idx] else {
                    unreachable!("prepared index points to a method");
                };
                if has_item_entities || !entities.is_empty() {
                    errors.at(
                        method.sig.ident.span(),
                        format!("entity `{gql_name}` is already registered on this impl block"),
                    );
                }
                let parsed = func::parse(&method.sig, &helpers, site, receiver_mode, errors);
                validate_entity_method(&ent_mode, &parsed, method, errors);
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
                let RawImplItem::Fn(method) = &items[item_idx] else {
                    unreachable!("prepared index points to a method");
                };
                if fields.iter().any(|prev| prev.gql_name == field_gql_name) {
                    errors.at(
                        method.sig.ident.span(),
                        format!("field `{field_gql_name}` is already defined on `{gql_name}`"),
                    );
                }
                let parsed = func::parse(&method.sig, &helpers, site, receiver_mode, errors);
                validate_field_method(
                    site,
                    &parsed,
                    method,
                    &ty_override,
                    &param_metas,
                    container_mode,
                    errors,
                );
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
    (fields, entities)
}
