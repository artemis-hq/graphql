//! `#[resolvers]` on impl blocks and `#[query]` / `#[mutation]` /
//! `#[subscription]` / `#[resolver]` / `#[entity]` on functions: targets, SDL checks and the
//! generated registration code.

mod raw;
mod register;
mod sdl;

use proc_macro2::{Delimiter, Spacing, Span, TokenStream};
use quote::{format_ident, quote};
use syn::spanned::Spanned;
use syn::{Attribute, Ident, LitStr, Signature, Token, Type};

use crate::args::{Args, Positional};
use crate::check;
use crate::diag::Errors;
use crate::emit::{self, Callee, CratePath, lazy};
use crate::forms::{
    EntityAttrSite, EntityFlags, EntityFnError, EntityFnKind, EntityItemError, EntityItemKind,
    EntityKeyError, EntitySym, EntityType, MarkerSym, NameRule, Naming, NamingError, Pos1,
    StreamError, decide_entity_fn, decide_entity_item, decide_entity_key, decide_naming,
    decide_stream,
};
use crate::func::{self, Func, ReceiverMode, Role, Site, StrippedHelper};
use crate::names::to_camel_case_owned;
use crate::sdl::{Loaded, Root, Schema, SchemaSource};

use raw::RawItemFn;
use register::{
    RegistrationPlan, emit_item_entity_chain, emit_registration_chain, plan_registration,
};
use sdl::{CoordIndex, CoordOrigin, SdlCheck, check_item_entity, check_sdl, misplaced_stream};

pub(crate) use raw::{RawImplFn, RawImplItem, RawItemImpl};
pub(crate) use register::emit_declared_entity_chain;

/// Which attribute a function carries.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Marker {
    /// `#[query]`.
    Query,
    /// `#[mutation]`.
    Mutation,
    /// `#[subscription]`: a subscribe resolver.
    Subscription,
    /// `#[resolver]`.
    Resolver,
    /// `#[entity]`.
    Entity,
    /// `#[entity_key]`: maps key fields to a dataloader key.
    EntityKey,
}

impl Marker {
    fn from_ident(ident: &Ident) -> Option<Self> {
        if ident == "query" {
            Some(Self::Query)
        } else if ident == "mutation" {
            Some(Self::Mutation)
        } else if ident == "subscription" {
            Some(Self::Subscription)
        } else if ident == "resolver" {
            Some(Self::Resolver)
        } else if ident == "entity" {
            Some(Self::Entity)
        } else if ident == "entity_key" {
            Some(Self::EntityKey)
        } else {
            None
        }
    }

    /// The site parameters are checked for when the target is unknown
    /// (its arguments are wrong): the most permissive one of the marker.
    const fn fallback_site(self) -> Site {
        match self {
            Self::Entity => Site::EntitySingle,
            Self::EntityKey => Site::EntityKey,
            Self::Subscription => Site::Subscription,
            Self::Query | Self::Mutation | Self::Resolver => Site::Resolver,
        }
    }

    /// Whether the marker takes `stream` (a list-stream resolver).
    const fn streams(self) -> bool {
        matches!(self, Self::Query | Self::Mutation | Self::Resolver)
    }

    const fn attr(self) -> &'static str {
        match self {
            Self::Query => "#[query]",
            Self::Mutation => "#[mutation]",
            Self::Subscription => "#[subscription]",
            Self::Resolver => "#[resolver]",
            Self::Entity => "#[entity]",
            Self::EntityKey => "#[entity_key]",
        }
    }
}

/// What a function is registered as.
enum Target {
    Root {
        root: Root,
        field: String,
        span: Span,
        /// `stream` (its span): a list-stream resolver.
        stream: Option<Span>,
    },
    Field {
        ty: String,
        ty_span: Span,
        field: String,
        field_span: Span,
        /// `stream` (its span): a list-stream resolver.
        stream: Option<Span>,
    },
    Entity {
        ty: String,
        ty_span: Span,
        mode: EntityMode,
    },
}

/// How an entity resolver (function or declarative impl/struct attribute) is registered.
pub(crate) enum EntityMode {
    Single,
    Batch,
    LoaderKey {
        loader: Box<Type>,
        name: Option<LitStr>,
    },
    LoaderDirect {
        loader: Box<Type>,
        name: Option<LitStr>,
        keys: Vec<LitStr>,
    },
    FromRepresentation,
}

impl EntityMode {
    pub(crate) const fn site(&self) -> Site {
        match self {
            Self::Single => Site::EntitySingle,
            Self::Batch => Site::EntityBatch,
            Self::LoaderKey { .. } | Self::LoaderDirect { .. } | Self::FromRepresentation => {
                Site::EntityKey
            }
        }
    }
}

impl Target {
    fn site(&self) -> Site {
        match self {
            Self::Root {
                root: Root::Subscription,
                ..
            } => Site::Subscription,
            Self::Root {
                stream: Some(_), ..
            }
            | Self::Field {
                stream: Some(_), ..
            } => Site::ListStream,
            Self::Root { .. } | Self::Field { .. } => Site::Resolver,
            Self::Entity { mode, .. } => mode.site(),
        }
    }

    /// `Query.product` style coordinate (root fields use the schema's
    /// root type name when known).
    fn coordinate(&self, schema: Option<&Schema>) -> String {
        match self {
            Self::Root { root, field, .. } => format!("{}.{field}", root_type(*root, schema)),
            Self::Field { ty, field, .. } => format!("{ty}.{field}"),
            Self::Entity { ty, .. } => format!("entity {ty}"),
        }
    }
}

/// The name of a root type: the schema's when known, else the default
/// (`Query`, `Mutation`, `Subscription`).
fn root_type(root: Root, schema: Option<&Schema>) -> &str {
    schema
        .and_then(|s| s.index.root(root))
        .unwrap_or(match root {
            Root::Query => "Query",
            Root::Mutation => "Mutation",
            Root::Subscription => "Subscription",
        })
}

/// The positional arguments of a marker as `decide_naming` sees them: for
/// a marker that may stream, after `decide_stream` split off `stream`.
fn split_stream<'a>(
    marker: Marker,
    args: &'a Args,
    func_ident: &Ident,
    cx: &Context<'_>,
) -> syn::Result<(Pos1, Option<&'a Positional>, Option<Span>)> {
    let what = marker.attr();
    if !marker.streams() {
        let named = args.positional.first();
        return Ok((Pos1::of(named), named, None));
    }
    let mut syms = [MarkerSym::Str; 2];
    let len = args.positional.len().min(2);
    for (slot, p) in syms[..len].iter_mut().zip(&args.positional) {
        *slot = MarkerSym::of(p);
    }
    match decide_stream(&syms[..len]) {
        Ok((Pos1::None, true)) if marker == Marker::Resolver && cx.default_type.is_none() => {
            Err(syn::Error::new(
                func_ident.span(),
                "name the field's type: #[resolver(Product.reviews, stream)] (`stream` is a \
                 keyword, not a type)",
            ))
        }
        Ok((pos1, stream)) => {
            let (named, stream_span) = match (stream, len) {
                (false, 0) => (None, None),
                (false, _) => (Some(&args.positional[0]), None),
                (true, 1) => (None, Some(args.positional[0].span())),
                (true, _) if syms[0] == MarkerSym::Stream => {
                    (Some(&args.positional[1]), Some(args.positional[0].span()))
                }
                (true, _) => (Some(&args.positional[0]), Some(args.positional[1].span())),
            };
            Ok((pos1, named, stream_span))
        }
        Err(StreamError::Twice) => Err(syn::Error::new(
            args.positional[1].span(),
            format!("`stream` is given twice for {what}"),
        )),
        // As `Args::check` reports it for a marker without `stream`.
        Err(StreamError::Form) => Err(syn::Error::new(
            args.positional[1].span(),
            format!("unexpected argument for {what}"),
        )),
    }
}

/// Settings shared by every function of an expansion.
struct Context<'a> {
    krate: CratePath<'a>,
    schema: Option<Schema>,
    /// `#[resolvers(Type)]`.
    default_type: Option<Ident>,
}

fn load_schema(args: &Args, span: Span, errors: &mut Errors) -> Loaded {
    errors
        .take(SchemaSource::from_args(args, span).and_then(|s| s.load()))
        .unwrap_or_default()
}

/// Parse a marker's arguments into a target.
fn target(
    marker: Marker,
    args: &Args,
    func_ident: &Ident,
    cx: &Context<'_>,
    free: bool,
) -> syn::Result<Target> {
    if !free
        && let Some(n) = args
            .named
            .iter()
            .find(|n| n.key == "schema" || n.key == "crate")
    {
        return Err(syn::Error::new(
            n.key.span(),
            format!("set `{}` on #[resolvers], not on a method", n.key),
        ));
    }
    match marker {
        Marker::Query | Marker::Mutation | Marker::Subscription => {
            root_target(marker, args, func_ident, cx, free)
        }
        Marker::Resolver => resolver_target(args, func_ident, cx, free),
        Marker::Entity => entity_fn_target(args, func_ident, cx, free),
        Marker::EntityKey => entity_key_target(args, func_ident, cx, free),
    }
}

fn root_target(
    marker: Marker,
    args: &Args,
    func_ident: &Ident,
    cx: &Context<'_>,
    free: bool,
) -> syn::Result<Target> {
    let what = marker.attr();
    let allowed: &[&str] = if free { &["schema", "crate"] } else { &[] };
    args.check(what, allowed, if marker.streams() { 2 } else { 1 })?;
    let (pos1, named, stream) = split_stream(marker, args, func_ident, cx)?;
    let (field, span) = match decide_naming(NameRule::RootField, pos1) {
        Naming::Positional => match named {
            Some(Positional::Str(s)) => (s.value(), s.span()),
            _ => unreachable!("decided from a positional string"),
        },
        Naming::Default => (
            to_camel_case_owned(func_ident.to_string()),
            func_ident.span(),
        ),
        Naming::Error(_) => {
            return Err(syn::Error::new(
                named.map_or_else(Span::call_site, Positional::span),
                format!("{what} takes the field name as a string: {what}(\"productBySku\")"),
            ));
        }
    };
    let root = match marker {
        Marker::Query => Root::Query,
        Marker::Mutation => Root::Mutation,
        _ => Root::Subscription,
    };
    Ok(Target::Root {
        root,
        field,
        span,
        stream,
    })
}

fn resolver_target(
    args: &Args,
    func_ident: &Ident,
    cx: &Context<'_>,
    free: bool,
) -> syn::Result<Target> {
    let allowed: &[&str] = if free { &["schema", "crate"] } else { &[] };
    args.check(Marker::Resolver.attr(), allowed, 2)?;
    let rule = NameRule::Resolver {
        default_type: cx.default_type.is_some(),
    };
    let (pos1, named, stream) = split_stream(Marker::Resolver, args, func_ident, cx)?;
    let naming = decide_naming(rule, pos1);
    let ty: &Ident = match (named, &cx.default_type) {
        (Some(Positional::Ident(t) | Positional::Dotted(t, _)), _)
        | (None | Some(Positional::Str(_)), Some(t)) => t,
        _ => func_ident,
    };
    let (field, field_span) = match naming {
        Naming::Positional => match named {
            Some(Positional::Dotted(_, f)) => (f.to_string(), f.span()),
            Some(Positional::Str(s)) => (s.value(), s.span()),
            _ => unreachable!("decided from `Type.field` or `\"field\"`"),
        },
        Naming::Default => (
            to_camel_case_owned(func_ident.to_string()),
            func_ident.span(),
        ),
        Naming::Error(NamingError::ExpectedType) => {
            return Err(syn::Error::new(
                named.map_or_else(Span::call_site, Positional::span),
                "name the type without quotes: #[resolver(Product)] or #[resolver(Product.warehouse)]",
            ));
        }
        Naming::Error(_) => {
            return Err(syn::Error::new(
                func_ident.span(),
                if free {
                    "name the field's type: #[resolver(Product)] or #[resolver(Product.warehouse)]"
                } else {
                    "name the field's type: #[resolver(Product)], or give the impl a default with #[resolvers(Product)]"
                },
            ));
        }
    };
    Ok(Target::Field {
        ty_span: ty.span(),
        ty: ty.to_string(),
        field,
        field_span,
        stream,
    })
}

fn entity_fn_target(
    args: &Args,
    func_ident: &Ident,
    cx: &Context<'_>,
    free: bool,
) -> syn::Result<Target> {
    let allowed: &[&str] = if free {
        &["loader", "loader_name", "key", "schema", "crate"]
    } else {
        &["loader", "loader_name", "key"]
    };
    args.check(Marker::Entity.attr(), allowed, 2)?;
    let loader = args.get("loader").is_some();
    let loader_name = args.get("loader_name").is_some();
    let key = args.get("key").is_some();
    let key_span = |k: &str| args.get(k).map_or_else(Span::call_site, |n| n.key.span());
    let (sym_buf, sym_len) = EntitySym::collect::<2>(&args.positional);
    let syms = &sym_buf[..sym_len];
    let decided = decide_entity_fn(
        syms,
        EntityFlags {
            loader,
            loader_name,
            key,
            default_type: cx.default_type.is_some(),
        },
    );
    let (ty_from, kind) = match decided {
        Ok(d) => d,
        Err(err) => {
            let span = match err {
                EntityFnError::FromRepresentationOnFn => args
                    .flag("from_representation")
                    .unwrap_or_else(Span::call_site),
                EntityFnError::LoaderOnFn => {
                    if loader {
                        key_span("loader")
                    } else {
                        key_span("loader_name")
                    }
                }
                EntityFnError::KeyOnFn => key_span("key"),
                EntityFnError::Form => args
                    .positional
                    .iter()
                    .enumerate()
                    .find(|(i, p)| match (i, EntitySym::of(p)) {
                        (0, EntitySym::Ident) | (1, EntitySym::Batch) => false,
                        (0, EntitySym::Batch) => syms.len() > 1,
                        _ => true,
                    })
                    .map_or_else(Span::call_site, |(_, p)| p.span()),
                EntityFnError::NoType => func_ident.span(),
            };
            return Err(syn::Error::new(
                span,
                err.message(EntityAttrSite::Resolvers, syms.is_empty()),
            ));
        }
    };
    let ty: &Ident = match ty_from {
        EntityType::Positional => match args.positional.first().and_then(Positional::as_ident) {
            Some(i) => i,
            None => unreachable!("decided from a type name"),
        },
        EntityType::Default => cx.default_type.as_ref().expect("decided from the default"),
    };
    let mode = match kind {
        EntityFnKind::Single => EntityMode::Single,
        EntityFnKind::Batch => EntityMode::Batch,
    };
    Ok(Target::Entity {
        ty_span: ty.span(),
        ty: ty.to_string(),
        mode,
    })
}

fn entity_key_target(
    args: &Args,
    func_ident: &Ident,
    cx: &Context<'_>,
    free: bool,
) -> syn::Result<Target> {
    let allowed: &[&str] = if free {
        &["loader", "loader_name", "schema", "crate"]
    } else {
        &["loader", "loader_name"]
    };
    args.check(Marker::EntityKey.attr(), allowed, 1)?;
    let loader = args.ty("loader").cloned().map(Box::new);
    let loader_name = args.str("loader_name")?;
    let first = args.positional.first();
    let (sym_buf, sym_len) = EntitySym::collect::<1>(&args.positional);
    let syms = &sym_buf[..sym_len];
    let ty_from = match decide_entity_key(syms, loader.is_some(), cx.default_type.is_some()) {
        Ok(t) => t,
        Err(err) => {
            let span = match err {
                EntityKeyError::Form => first.map_or_else(Span::call_site, Positional::span),
                EntityKeyError::NoType | EntityKeyError::MissingLoader => func_ident.span(),
            };
            return Err(syn::Error::new(
                span,
                err.message(EntityAttrSite::Resolvers),
            ));
        }
    };
    let ty: &Ident = match ty_from {
        EntityType::Positional => match first.and_then(Positional::as_ident) {
            Some(i) => i,
            None => unreachable!("decided from a type name"),
        },
        EntityType::Default => cx.default_type.as_ref().expect("decided from the default"),
    };
    Ok(Target::Entity {
        ty_span: ty.span(),
        ty: ty.to_string(),
        mode: EntityMode::LoaderKey {
            loader: loader.expect("decided from `loader`"),
            name: loader_name,
        },
    })
}

/// Parse a declarative `#[entity(...)]` on a `#[resolvers]` impl block or unit
/// struct: `#[entity(Type, key = "sku", loader = L)]`,
/// `#[entity(Type, key = ["a", "b"], loader = L)]`, or
/// `#[entity(Type, from_representation)]`.
fn item_entity_target(
    args: &Args,
    attr_span: Span,
    cx: &Context<'_>,
    standalone: bool,
) -> syn::Result<Target> {
    if !standalone
        && let Some(n) = args
            .named
            .iter()
            .find(|n| n.key == "schema" || n.key == "crate")
    {
        return Err(syn::Error::new(
            n.key.span(),
            format!("set `{}` on #[resolvers], not on #[entity]", n.key),
        ));
    }
    let allowed: &[&str] = if standalone {
        &["loader", "loader_name", "key", "schema", "crate"]
    } else {
        &["loader", "loader_name", "key"]
    };
    args.check("#[entity]", allowed, 2)?;
    let loader = args.ty("loader").cloned().map(Box::new);
    let loader_name = args.str("loader_name")?;
    let keys = args.key_spec()?;
    let key_span = |key: &str| args.get(key).map_or(attr_span, |n| n.key.span());
    let (sym_buf, sym_len) = EntitySym::collect::<2>(&args.positional);
    let syms = &sym_buf[..sym_len];
    let (ty_from, kind) = match decide_entity_item(
        syms,
        EntityFlags {
            loader: loader.is_some(),
            loader_name: loader_name.is_some(),
            key: keys.is_some(),
            default_type: cx.default_type.is_some(),
        },
    ) {
        Ok(d) => d,
        Err(err) => {
            let span = match err {
                EntityItemError::BatchOnItem => args.flag("batch").unwrap_or(attr_span),
                EntityItemError::Form => args
                    .positional
                    .iter()
                    .enumerate()
                    .find(|(i, p)| match (i, EntitySym::of(p)) {
                        (0, EntitySym::Ident) | (1, EntitySym::FromRepresentation) => false,
                        (0, EntitySym::FromRepresentation) => syms.len() > 1,
                        _ => true,
                    })
                    .map_or(attr_span, |(_, p)| p.span()),
                EntityItemError::FromRepresentationConflict => {
                    args.flag("from_representation").unwrap_or(attr_span)
                }
                EntityItemError::LoaderWithoutKey => key_span("loader"),
                EntityItemError::KeyWithoutLoader => key_span("key"),
                EntityItemError::LoaderNameWithoutLoader => key_span("loader_name"),
                EntityItemError::NoType | EntityItemError::MissingMode => attr_span,
            };
            return Err(syn::Error::new(
                span,
                err.message(EntityAttrSite::Resolvers, syms.is_empty()),
            ));
        }
    };
    let ty: &Ident = match ty_from {
        EntityType::Positional => match args.positional.first().and_then(Positional::as_ident) {
            Some(i) => i,
            None => unreachable!("decided from a type name"),
        },
        EntityType::Default => cx.default_type.as_ref().expect("decided from the default"),
    };
    let mode = match kind {
        EntityItemKind::Loader => EntityMode::LoaderDirect {
            loader: loader.expect("decided from `loader`"),
            name: loader_name,
            keys: keys.expect("decided from `key`"),
        },
        EntityItemKind::FromRepresentation => EntityMode::FromRepresentation,
    };
    Ok(Target::Entity {
        ty_span: ty.span(),
        ty: ty.to_string(),
        mode,
    })
}

/// `#[graphql(unchecked)]` opt-out annotations stripped from a resolver
/// function and its parameters.
#[derive(Default)]
struct UncheckedInfo {
    return_type: bool,
    params: Vec<(usize, Span)>,
}

impl UncheckedInfo {
    fn is_param_unchecked(&self, input_idx: usize) -> bool {
        self.params.iter().any(|(idx, _)| *idx == input_idx)
    }

    fn validate_params(&self, f: &Func<'_>, errors: &mut Errors) {
        for &(input_idx, span) in &self.params {
            if let Some(p) = f.params.iter().find(|p| p.input_idx == input_idx)
                && !matches!(p.role, Role::Input { .. })
            {
                errors.at(
                    span,
                    "`#[graphql(unchecked)]` only applies to GraphQL arguments and representation fields",
                );
            }
        }
    }
}

fn parse_unchecked_graphql_attr(
    attr: &Attribute,
    what: &str,
    already: &mut bool,
    errors: &mut Errors,
) -> Option<Span> {
    let mut found_span = None;
    match &attr.meta {
        syn::Meta::Path(p) => {
            errors.spanned(p, format!("expected `#[graphql(unchecked)]` on {what}"));
        }
        syn::Meta::NameValue(nv) => {
            errors.spanned(nv, "use `#[graphql(unchecked)]` instead of `=`");
        }
        syn::Meta::List(_) => {
            if let Err(e) = attr.parse_nested_meta(|meta| {
                if meta.path.is_ident("unchecked") {
                    if meta.input.peek(Token![=]) || meta.input.peek(syn::token::Paren) {
                        return Err(meta.error("`unchecked` takes no value"));
                    }
                    if *already {
                        errors.at(meta.path.span(), "`unchecked` is given twice");
                    } else {
                        *already = true;
                        found_span = Some(meta.path.span());
                    }
                    Ok(())
                } else {
                    Err(meta.error(format!(
                        "unknown attribute for `#[graphql(...)]` on {what}; expected `unchecked`"
                    )))
                }
            }) {
                errors.push(e);
            }
        }
    }
    found_span
}

/// Strip `#[graphql(unchecked)]` from a resolver function/method's attributes
/// and its parameters.
fn strip_unchecked_attrs(
    fn_attrs: &mut Vec<Attribute>,
    sig: &mut Signature,
    errors: &mut Errors,
) -> UncheckedInfo {
    let mut info = UncheckedInfo::default();
    let mut i = 0;
    while i < fn_attrs.len() {
        if fn_attrs[i].path().is_ident("graphql") {
            let attr = fn_attrs.remove(i);
            parse_unchecked_graphql_attr(&attr, "a resolver", &mut info.return_type, errors);
        } else {
            i += 1;
        }
    }
    for (input_idx, input) in sig.inputs.iter_mut().enumerate() {
        let syn::FnArg::Typed(pt) = input else {
            continue;
        };
        if pt.attrs.is_empty() {
            continue;
        }
        let mut seen_param = false;
        let mut j = 0;
        while j < pt.attrs.len() {
            if pt.attrs[j].path().is_ident("graphql") {
                let attr = pt.attrs.remove(j);
                if let Some(span) =
                    parse_unchecked_graphql_attr(&attr, "a parameter", &mut seen_param, errors)
                {
                    info.params.push((input_idx, span));
                }
            } else {
                j += 1;
            }
        }
    }
    info
}

/// The span of an item's first token (its keyword, visibility or first
/// attribute), for "wrong kind of item" errors.
fn first_span(item: &TokenStream) -> Span {
    item.clone()
        .into_iter()
        .next()
        .map_or_else(Span::call_site, |t| t.span())
}

fn marker_of(attr: &syn::Attribute) -> Option<Marker> {
    attr.path()
        .segments
        .last()
        .and_then(|s| Marker::from_ident(&s.ident))
}

fn ret_span(sig: &syn::Signature) -> Span {
    match &sig.output {
        syn::ReturnType::Default => sig.ident.span(),
        syn::ReturnType::Type(_, t) => t.span(),
    }
}

/// Per-method attributes stripped in pass 1 so pass 2 can borrow `&imp`
/// without cloning AST types or identifiers.
struct MarkedMethod {
    item_idx: usize,
    marker: Marker,
    attr: Attribute,
    helpers: Vec<StrippedHelper>,
    unchecked: UncheckedInfo,
    marker_errors: Errors,
    helper_errors: Errors,
}

/// Pass 1 (mutable): strip impl-level `#[entity(...)]` attributes, method
/// marker attributes, and parameter attributes in place so pass 2 can borrow
/// `&imp` without cloning AST nodes.
fn strip_impl_markers(
    imp: &mut RawItemImpl,
    errors: &mut Errors,
) -> (Vec<Attribute>, Vec<MarkedMethod>) {
    let mut item_entity_attrs: Vec<Attribute> = Vec::new();
    if !imp.attrs.is_empty() {
        let mut i = 0;
        while i < imp.attrs.len() {
            match marker_of(&imp.attrs[i]) {
                Some(Marker::Entity) => {
                    item_entity_attrs.push(imp.attrs.remove(i));
                }
                Some(Marker::EntityKey) => {
                    let attr = imp.attrs.remove(i);
                    errors.spanned(
                        &attr,
                        "`#[entity_key]` goes on a function that computes a loader key; for a \
                         direct key field with no function, put \
                         `#[entity(Type, key = \"...\", loader = L)]` on the `#[resolvers]` impl \
                         block",
                    );
                }
                _ => i += 1,
            }
        }
    }

    let mut prepared: Vec<MarkedMethod> = Vec::with_capacity(imp.items.len());
    for (item_idx, item) in imp.items.iter_mut().enumerate() {
        let RawImplItem::Fn(method) = item else {
            continue;
        };
        let mut found = None;
        let mut marker_errors = Errors::default();
        if !method.attrs.is_empty() {
            let mut i = 0;
            while i < method.attrs.len() {
                if let Some(m) = marker_of(&method.attrs[i]) {
                    let attr = method.attrs.remove(i);
                    if found.is_some() {
                        marker_errors.spanned(
                            &attr,
                            format!("{}: a method takes one marker attribute", m.attr()),
                        );
                    } else {
                        found = Some((m, attr));
                    }
                } else {
                    i += 1;
                }
            }
        }
        let Some((marker, attr)) = found else {
            continue;
        };
        // Arguments and data arrive as owned values by design.
        method.add_allow_lint = true;
        let mut helper_errors = Errors::default();
        let helpers = func::strip_helpers(&mut method.sig, &mut helper_errors);
        let unchecked =
            strip_unchecked_attrs(&mut method.attrs, &mut method.sig, &mut helper_errors);
        prepared.push(MarkedMethod {
            item_idx,
            marker,
            attr,
            helpers,
            unchecked,
            marker_errors,
            helper_errors,
        });
    }
    (item_entity_attrs, prepared)
}

fn process_item_entity_attrs(
    item_entity_attrs: Vec<Attribute>,
    args_ok: bool,
    cx: &Context<'_>,
    seen: &mut CoordIndex<'_>,
    errors: &mut Errors,
) -> Vec<usize> {
    let mut item_registered: Vec<usize> = Vec::with_capacity(item_entity_attrs.len());
    for attr in item_entity_attrs {
        let attr_span = attr.span();
        let margs = errors.take(match &attr.meta {
            syn::Meta::Path(_) => Ok(Args::default()),
            _ => Args::from_attr(&attr),
        });
        let Some(margs) = margs else { continue };
        if !args_ok {
            continue;
        }
        let Some(target) = errors.take(item_entity_target(&margs, attr_span, cx, false)) else {
            continue;
        };
        let before = errors.is_empty();
        let mut local = Errors::default();
        if let Some(schema) = &cx.schema {
            check_item_entity(&target, schema, &mut local);
        }
        let target_idx = match seen.insert(target, CoordOrigin::EntityAttr, cx.schema.as_ref()) {
            Ok(idx) => Some(idx),
            Err((dup_target, prev)) => {
                let coord = dup_target.coordinate(cx.schema.as_ref());
                let span = match dup_target {
                    Target::Entity { ty_span, .. } => ty_span,
                    _ => attr_span,
                };
                local.at(span, format!("`{coord}` is already registered by {prev}"));
                None
            }
        };
        let ok = local.is_empty();
        if let Err(e) = local.finish() {
            errors.push(e);
        }
        if ok
            && before
            && let Some(target_idx) = target_idx
        {
            item_registered.push(target_idx);
        }
    }
    item_registered
}

struct AnalyzedMethods<'a> {
    registered: Vec<(usize, Func<'a>, RegistrationPlan)>,
    sdl_asserts: TokenStream,
    uses_self: bool,
}

fn process_marked_methods<'a>(
    imp: &'a RawItemImpl,
    prepared: Vec<MarkedMethod>,
    args_ok: bool,
    cx: &Context<'_>,
    seen: &mut CoordIndex<'a>,
    errors: &mut Errors,
) -> AnalyzedMethods<'a> {
    let mut registered: Vec<(usize, Func<'a>, RegistrationPlan)> =
        Vec::with_capacity(prepared.len());
    let mut sdl_asserts = TokenStream::new();
    let mut uses_self = false;

    for m in prepared {
        let RawImplItem::Fn(method) = &imp.items[m.item_idx] else {
            unreachable!("marked index points to a method");
        };
        if let Err(e) = m.marker_errors.finish() {
            errors.push(e);
        }
        let margs = errors.take(match &m.attr.meta {
            syn::Meta::Path(_) => Ok(Args::default()),
            _ => Args::from_attr(&m.attr),
        });
        let target = match margs {
            Some(margs) if args_ok => {
                errors.take(target(m.marker, &margs, &method.sig.ident, cx, false))
            }
            _ => None,
        };
        let Some(target) = target else {
            // Still check the parameters: every problem is reported at once,
            // and the method compiles without the parameter attributes
            // (`spec/Expansion.tla`, `HelpersStripped`). A returned stream is
            // not reported: whether `stream` was meant is in the arguments
            // (`NoSpuriousTargetError`).
            if let Err(e) = m.helper_errors.finish() {
                errors.push(e);
            }
            func::parse(
                &method.sig,
                &m.helpers,
                m.marker.fallback_site(),
                ReceiverMode::SelfArc,
                errors,
            );
            continue;
        };
        let before = errors.is_empty();
        let mut local = m.helper_errors;
        let f = func::parse(
            &method.sig,
            &m.helpers,
            target.site(),
            ReceiverMode::SelfArc,
            &mut local,
        );
        m.unchecked.validate_params(&f, &mut local);
        let mut method_asserts = TokenStream::new();
        if let Some(schema) = &cx.schema {
            let mut sdl_ctx = SdlCheck {
                schema,
                krate: cx.krate,
                unchecked: &m.unchecked,
                errors: &mut local,
                asserts: &mut method_asserts,
            };
            check_sdl(&target, &f, &method.sig.ident, &mut sdl_ctx);
        }
        if target.site() == Site::Resolver {
            misplaced_stream(m.marker, &target, &f, cx.schema.as_ref(), &mut local);
        }
        let (target_idx, plan) = match seen.insert(
            target,
            CoordOrigin::Method(&method.sig.ident),
            cx.schema.as_ref(),
        ) {
            Ok(idx) => {
                uses_self |= f.is_self_arc();
                let plan =
                    plan_registration(&seen.entries[idx].0, &f, &mut local, ret_span(&method.sig));
                (Some(idx), plan)
            }
            Err((dup_target, prev)) => {
                let coord = dup_target.coordinate(cx.schema.as_ref());
                local.at(
                    method.sig.ident.span(),
                    format!("`{coord}` is already registered by {prev}"),
                );
                uses_self |= f.is_self_arc();
                let plan = plan_registration(&dup_target, &f, &mut local, ret_span(&method.sig));
                (None, plan)
            }
        };
        let ok = local.is_empty();
        if let Err(e) = local.finish() {
            errors.push(e);
        }
        if ok
            && before
            && let (Some(target_idx), Some(plan)) = (target_idx, plan)
        {
            sdl_asserts.extend(method_asserts);
            registered.push((target_idx, f, plan));
        }
    }

    AnalyzedMethods {
        registered,
        sdl_asserts,
        uses_self,
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_resolvers_body(
    errors_empty: bool,
    sdl_asserts: &TokenStream,
    analyzed: &AnalyzedMethods<'_>,
    item_registered: &[usize],
    seen: &CoordIndex<'_>,
    cx: &Context<'_>,
    self_ty: &Type,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    let empty = TokenStream::new();
    if errors_empty {
        out.extend(sdl_asserts.clone());
        if analyzed.uses_self {
            emit::ident(out, "let", cs);
            emit::ident(out, "__artemis_this", cs);
            emit::punct(out, '=', Spacing::Alone, cs);
            emit::path(out, &["std", "sync", "Arc", "new"], cs);
            emit::group(out, Delimiter::Parenthesis, cs, |a| {
                emit::ident(a, "self", cs);
            });
            emit::punct(out, ';', Spacing::Alone, cs);
        } else {
            emit::ident(out, "let", cs);
            emit::ident(out, "_", cs);
            emit::punct(out, '=', Spacing::Alone, cs);
            emit::ident(out, "self", cs);
            emit::punct(out, ';', Spacing::Alone, cs);
        }
        let hoisted_fe = analyzed
            .registered
            .iter()
            .any(|(idx, f, _)| f.uses_hoisted_future_err(seen.entries[*idx].0.site()))
            && func::emit_hoisted_fe(cx.krate, out);
        emit::ident(out, "__artemis_builder", cs);
        for &target_idx in item_registered {
            let target = &seen.entries[target_idx].0;
            emit_item_entity_chain(target, cx.krate, &empty, out);
        }
        for (target_idx, f, plan) in &analyzed.registered {
            let target = &seen.entries[*target_idx].0;
            emit_registration_chain(
                target,
                f,
                plan,
                cx,
                Callee::Method(f.ident),
                Some(self_ty),
                &empty,
                hoisted_fe,
                out,
            );
        }
    } else {
        // Keep `register` callable so the only errors are ours.
        emit::ident(out, "let", cs);
        emit::ident(out, "_", cs);
        emit::punct(out, '=', Spacing::Alone, cs);
        emit::ident(out, "self", cs);
        emit::punct(out, ';', Spacing::Alone, cs);
        emit::ident(out, "__artemis_builder", cs);
    }
}

/// `#[resolvers]` on an inherent impl block.
pub(crate) fn resolvers(attr: TokenStream, item: TokenStream) -> TokenStream {
    let mut errors = Errors::default();
    let Ok(mut imp) = syn::parse2::<RawItemImpl>(item.clone()) else {
        let e = syn::Error::new(
            first_span(&item),
            "#[resolvers] goes on an inherent `impl` block: `#[resolvers] impl MyResolvers { ... }`",
        );
        let mut out = item;
        out.extend(e.to_compile_error());
        return out;
    };
    // Unparsable arguments are reported once; nothing is derived from
    // them (`spec/Expansion.tla`, `NoSpuriousTargetError`).
    let (args, args_ok) = match Args::parse_tokens(attr) {
        Ok(a) => (a, true),
        Err(e) => {
            errors.push(e);
            (Args::default(), false)
        }
    };
    errors.take(args.check("#[resolvers]", &["schema", "crate"], 1));
    let default_type = match args.positional.first() {
        Some(Positional::Ident(t)) => Some(t.clone()),
        Some(other) => {
            errors.at(
                other.span(),
                "#[resolvers] takes the default type of #[resolver] methods: #[resolvers(Product)]",
            );
            None
        }
        None => None,
    };
    if let Some((_, path, _)) = &imp.trait_ {
        errors.spanned(
            path,
            "#[resolvers] goes on an inherent `impl` block, not a trait impl",
        );
    }
    if !imp.generics.params.is_empty() {
        errors.spanned(&imp.generics, "#[resolvers] impl blocks cannot be generic");
    }
    let loaded = load_schema(&args, imp.self_ty.span(), &mut errors);
    let cx = Context {
        krate: CratePath::from_args(&args),
        schema: loaded.schema.clone(),
        default_type,
    };

    let (item_entity_attrs, prepared) = strip_impl_markers(&mut imp, &mut errors);

    let mut seen = CoordIndex::with_capacity(item_entity_attrs.len() + prepared.len());
    let item_registered =
        process_item_entity_attrs(item_entity_attrs, args_ok, &cx, &mut seen, &mut errors);
    let mut analyzed = process_marked_methods(&imp, prepared, args_ok, &cx, &mut seen, &mut errors);

    let self_ty = &imp.self_ty;
    let sdl_asserts = check::replace_self(std::mem::take(&mut analyzed.sdl_asserts), self_ty);
    let krate = cx.krate;
    let body = lazy(|out| {
        emit_resolvers_body(
            errors.is_empty(),
            &sdl_asserts,
            &analyzed,
            &item_registered,
            &seen,
            &cx,
            self_ty,
            out,
        );
    });
    let tracking = lazy(|out| loaded.emit_tracking(out));
    let errs = lazy(|out| errors.emit(out));
    quote! {
        #imp
        #[automatically_derived]
        impl #krate::Registration for #self_ty {
            fn register(self, __artemis_builder: #krate::ServerBuilder) -> #krate::ServerBuilder {
                #body
            }
        }
        #tracking
        #errs
    }
}

/// `#[entity]` on a free function (per-representation or batch) or on a unit
/// struct (declarative `key = "...", loader = L` or `from_representation`).
pub(crate) fn entity(attr: TokenStream, item: TokenStream) -> TokenStream {
    if let Ok(item_fn) = syn::parse2::<RawItemFn>(item.clone()) {
        return function_parsed(Marker::Entity, attr, item_fn);
    }
    if let Ok(item_struct) = syn::parse2::<syn::ItemStruct>(item.clone()) {
        return entity_struct(attr, &item_struct);
    }
    if syn::parse2::<RawItemImpl>(item.clone()).is_ok() {
        let e = syn::Error::new(
            first_span(&item),
            "put #[resolvers] above #[entity(...)]: #[resolvers] collects #[entity(...)] \
             attributes on its impl block",
        );
        let mut out = item;
        out.extend(e.to_compile_error());
        return out;
    }
    let e = syn::Error::new(
        first_span(&item),
        "#[entity] goes on a function, a #[resolvers] impl block, or a unit struct",
    );
    let mut out = item;
    out.extend(e.to_compile_error());
    out
}

/// Declarative `#[entity(Type, key = "...", loader = L)]` or
/// `#[entity(Type, from_representation)]` on a standalone unit struct.
fn entity_struct(attr: TokenStream, item_struct: &syn::ItemStruct) -> TokenStream {
    let mut errors = Errors::default();
    if !matches!(item_struct.fields, syn::Fields::Unit) {
        errors.spanned(
            &item_struct.fields,
            "declarative #[entity] goes on a unit struct (`struct ProductEntity;`) or on a \
             #[resolvers] impl block",
        );
    }
    if !item_struct.generics.params.is_empty() {
        errors.spanned(
            &item_struct.generics,
            "declarative #[entity] structs cannot be generic",
        );
    }
    let (args, args_ok) = match Args::parse_tokens(attr) {
        Ok(a) => (a, true),
        Err(e) => {
            errors.push(e);
            (Args::default(), false)
        }
    };
    let loaded = load_schema(&args, item_struct.ident.span(), &mut errors);
    let cx = Context {
        krate: CratePath::from_args(&args),
        schema: loaded.schema.clone(),
        default_type: None,
    };
    let target = if args_ok {
        errors.take(item_entity_target(
            &args,
            item_struct.ident.span(),
            &cx,
            true,
        ))
    } else {
        None
    };
    if let (Some(target), Some(schema)) = (&target, &cx.schema) {
        check_item_entity(target, schema, &mut errors);
    }
    let krate = cx.krate;
    let ident = &item_struct.ident;
    let empty = TokenStream::new();
    let body = lazy(|out| {
        let cs = Span::call_site();
        emit::ident(out, "let", cs);
        emit::ident(out, "_", cs);
        emit::punct(out, '=', Spacing::Alone, cs);
        emit::ident(out, "self", cs);
        emit::punct(out, ';', Spacing::Alone, cs);
        emit::ident(out, "__artemis_builder", cs);
        if errors.is_empty()
            && let Some(target) = &target
        {
            emit_item_entity_chain(target, cx.krate, &empty, out);
        }
    });
    let tracking = lazy(|out| loaded.emit_tracking(out));
    let errs = lazy(|out| errors.emit(out));
    quote! {
        #item_struct
        #[automatically_derived]
        impl #krate::Registration for #ident {
            fn register(self, __artemis_builder: #krate::ServerBuilder) -> #krate::ServerBuilder {
                #body
            }
        }
        #tracking
        #errs
    }
}

/// `#[entity_key]` on a free function: maps key fields to a dataloader key.
pub(crate) fn entity_key(attr: TokenStream, item: TokenStream) -> TokenStream {
    function(Marker::EntityKey, attr, item)
}

/// `#[query]` / `#[mutation]` / `#[resolver]` / `#[entity]` / `#[entity_key]`
/// on a free function: the function plus `register_<name>(builder) -> builder`.
pub(crate) fn function(marker: Marker, attr: TokenStream, item: TokenStream) -> TokenStream {
    let Ok(item_fn) = syn::parse2::<RawItemFn>(item.clone()) else {
        let msg = if marker == Marker::EntityKey {
            "#[entity_key] goes on a function (or a method inside a #[resolvers] impl block); for \
             a direct key field with no function, use #[entity(Type, key = \"...\", loader = L)] \
             on a #[resolvers] impl block or unit struct"
                .to_owned()
        } else {
            format!(
                "{} goes on a function (or on a method inside a #[resolvers] impl block)",
                marker.attr()
            )
        };
        let e = syn::Error::new(first_span(&item), msg);
        let mut out = item;
        out.extend(e.to_compile_error());
        return out;
    };
    function_parsed(marker, attr, item_fn)
}

#[allow(clippy::too_many_lines)]
fn function_parsed(marker: Marker, attr: TokenStream, mut item_fn: RawItemFn) -> TokenStream {
    let mut errors = Errors::default();
    let (args, args_ok) = match Args::parse_tokens(attr) {
        Ok(a) => (a, true),
        Err(e) => {
            errors.push(e);
            (Args::default(), false)
        }
    };
    // Arguments and data arrive as owned values by design.
    item_fn.add_allow_lint = true;
    let loaded = load_schema(&args, item_fn.sig.ident.span(), &mut errors);
    let cx = Context {
        krate: CratePath::from_args(&args),
        schema: loaded.schema.clone(),
        default_type: None,
    };
    let target = if args_ok {
        errors.take(target(marker, &args, &item_fn.sig.ident, &cx, true))
    } else {
        None
    };
    let helpers = func::strip_helpers(&mut item_fn.sig, &mut errors);
    let unchecked = strip_unchecked_attrs(&mut item_fn.attrs, &mut item_fn.sig, &mut errors);
    let ret = ret_span(&item_fn.sig);
    let mut registered: Option<(Target, Func<'_>, RegistrationPlan)> = None;
    let mut sdl_asserts = TokenStream::new();
    if let Some(target) = target {
        let f = func::parse(
            &item_fn.sig,
            &helpers,
            target.site(),
            ReceiverMode::FreeFn,
            &mut errors,
        );
        unchecked.validate_params(&f, &mut errors);
        if let Some(schema) = &cx.schema {
            let mut sdl_ctx = SdlCheck {
                schema,
                krate: cx.krate,
                unchecked: &unchecked,
                errors: &mut errors,
                asserts: &mut sdl_asserts,
            };
            check_sdl(&target, &f, &item_fn.sig.ident, &mut sdl_ctx);
        }
        if target.site() == Site::Resolver {
            misplaced_stream(marker, &target, &f, cx.schema.as_ref(), &mut errors);
        }
        if let Some(plan) = plan_registration(&target, &f, &mut errors, ret) {
            registered = Some((target, f, plan));
        }
    } else {
        // Still check the parameters, so every problem is reported at once
        // and the function itself compiles. A returned stream is not reported:
        // whether `stream` was meant is in the arguments (`NoSpuriousTargetError`).
        func::parse(
            &item_fn.sig,
            &helpers,
            marker.fallback_site(),
            ReceiverMode::FreeFn,
            &mut errors,
        );
    }
    let krate = cx.krate;
    let vis = &item_fn.vis;
    let ident = &item_fn.sig.ident;
    let register = format_ident!("register_{}", ident.to_string().trim_start_matches("r#"));
    let doc = format!(
        "Registers [`{ident}`] on a `ServerBuilder` (generated by `{}`): pass it to `ServerBuilder::register`.",
        marker.attr()
    );
    let empty = TokenStream::new();
    let body = lazy(|out| {
        let cs = Span::call_site();
        if errors.is_empty() {
            out.extend(sdl_asserts.clone());
        }
        emit::ident(out, "__artemis_builder", cs);
        if errors.is_empty()
            && let Some((target, f, plan)) = &registered
        {
            emit_registration_chain(
                target,
                f,
                plan,
                &cx,
                Callee::Free(f.ident),
                None,
                &empty,
                false,
                out,
            );
        }
    });
    let tracking = lazy(|out| loaded.emit_tracking(out));
    let errs = lazy(|out| errors.emit(out));
    quote! {
        #item_fn
        #[doc = #doc]
        #vis fn #register(__artemis_builder: #krate::ServerBuilder) -> #krate::ServerBuilder {
            #body
        }
        #tracking
        #errs
    }
}
