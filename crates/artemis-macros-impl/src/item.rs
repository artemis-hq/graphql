//! `#[resolvers]` on impl blocks and `#[query]` / `#[mutation]` /
//! `#[subscription]` / `#[resolver]` / `#[entity]` on functions: targets, SDL checks and the
//! generated registration code.

use proc_macro2::{Delimiter, Group, Spacing, Span, TokenStream, TokenTree};
use quote::{ToTokens, TokenStreamExt, format_ident, quote};
use syn::parse::{Parse, ParseStream};
use syn::spanned::Spanned;
use syn::{Attribute, Generics, Ident, ImplItem, LitStr, Path, Signature, Token, Type, Visibility};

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
use crate::func::{self, Func, Gen, ReceiverMode, Role, Site, StrippedHelper};
use crate::names::{did_you_mean, to_camel_case_owned};
use crate::sdl::{FieldInfo, Kind, Loaded, Root, Schema, SchemaSource, TypeInfo};
use crate::types::{Shape, unwrap_named};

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
#[allow(clippy::too_many_lines)]
fn target(
    marker: Marker,
    args: &Args,
    func_ident: &Ident,
    cx: &Context<'_>,
    free: bool,
) -> syn::Result<Target> {
    let what = marker.attr();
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
    let default_name = || {
        (
            to_camel_case_owned(func_ident.to_string()),
            func_ident.span(),
        )
    };
    let first = args.positional.first();
    let key_span = |key: &str| args.get(key).map_or_else(Span::call_site, |n| n.key.span());
    match marker {
        Marker::Query | Marker::Mutation | Marker::Subscription => {
            let allowed: &[&str] = if free { &["schema", "crate"] } else { &[] };
            args.check(what, allowed, if marker.streams() { 2 } else { 1 })?;
            let (pos1, named, stream) = split_stream(marker, args, func_ident, cx)?;
            let (field, span) = match decide_naming(NameRule::RootField, pos1) {
                Naming::Positional => match named {
                    Some(Positional::Str(s)) => (s.value(), s.span()),
                    _ => unreachable!("decided from a positional string"),
                },
                Naming::Default => default_name(),
                Naming::Error(_) => {
                    return Err(syn::Error::new(
                        named.map_or_else(Span::call_site, Positional::span),
                        format!(
                            "{what} takes the field name as a string: {what}(\"productBySku\")"
                        ),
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
        Marker::Resolver => {
            let allowed: &[&str] = if free { &["schema", "crate"] } else { &[] };
            args.check(what, allowed, 2)?;
            let rule = NameRule::Resolver {
                default_type: cx.default_type.is_some(),
            };
            let (pos1, named, stream) = split_stream(marker, args, func_ident, cx)?;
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
                Naming::Default => default_name(),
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
        Marker::Entity => {
            let allowed: &[&str] = if free {
                &["loader", "loader_name", "key", "schema", "crate"]
            } else {
                &["loader", "loader_name", "key"]
            };
            args.check(what, allowed, 2)?;
            let loader = args.get("loader").is_some();
            let loader_name = args.get("loader_name").is_some();
            let key = args.get("key").is_some();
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
                EntityType::Positional => match first.and_then(Positional::as_ident) {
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
        Marker::EntityKey => {
            let allowed: &[&str] = if free {
                &["loader", "loader_name", "schema", "crate"]
            } else {
                &["loader", "loader_name"]
            };
            args.check(what, allowed, 1)?;
            let loader = args.ty("loader").cloned().map(Box::new);
            let loader_name = args.str("loader_name")?;
            let (sym_buf, sym_len) = EntitySym::collect::<1>(&args.positional);
            let syms = &sym_buf[..sym_len];
            let ty_from = match decide_entity_key(syms, loader.is_some(), cx.default_type.is_some())
            {
                Ok(t) => t,
                Err(err) => {
                    let span = match err {
                        EntityKeyError::Form => {
                            first.map_or_else(Span::call_site, Positional::span)
                        }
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
    }
}

/// Parse a declarative `#[entity(...)]` on a `#[resolvers]` impl block or unit
/// struct: `#[entity(Type, key = "sku", loader = L)]`,
/// `#[entity(Type, key = ["a", "b"], loader = L)]`, or
/// `#[entity(Type, from_representation)]`.
#[allow(clippy::too_many_lines)]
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

/// Check a target and its function against the SDL, accumulating compile-time
/// `const _: ()` assertions for user-defined types and custom scalars into
/// `asserts`.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
fn check_sdl(
    target: &Target,
    f: &Func<'_>,
    schema: &Schema,
    krate: CratePath<'_>,
    unchecked: &UncheckedInfo,
    sig_ident: &Ident,
    errors: &mut Errors,
    asserts: &mut TokenStream,
) {
    let index = &schema.index;
    let field: Option<&FieldInfo> = match target {
        Target::Root {
            root, field, span, ..
        } => {
            let Some(root_name) = index.root(*root) else {
                errors.at(*span, format!("the schema has no {} type", root.keyword()));
                return;
            };
            let info = index.get(root_name).expect("root type is indexed");
            let found = info.field(field);
            if found.is_none() {
                errors.at(
                    *span,
                    format!(
                        "`{root_name}` has no field `{field}`{}",
                        did_you_mean(field, info.fields.iter().map(|f| f.name.as_str()))
                    ),
                );
            }
            found
        }
        Target::Field {
            ty,
            ty_span,
            field,
            field_span,
            ..
        } => {
            let Some(info) = index.get(ty) else {
                errors.at(
                    *ty_span,
                    format!(
                        "the schema has no type `{ty}`{}",
                        did_you_mean(ty, index.type_names())
                    ),
                );
                return;
            };
            if info.kind != Kind::Object {
                let hint = if info.kind == Kind::Interface {
                    "; register the resolver on each object type implementing it"
                } else {
                    ""
                };
                errors.at(
                    *ty_span,
                    format!(
                        "`{ty}` is {}, and resolvers are registered on object types{hint}",
                        info.kind.describe()
                    ),
                );
                return;
            }
            if index.subscription_root() == Some(ty.as_str()) {
                errors.at(
                    *ty_span,
                    format!(
                        "`{ty}` is the subscription root: its fields take a subscribe resolver \
                         returning a stream of events, not a field resolver; use \
                         `#[subscription]` (or `#[subscription(\"{field}\")]`) on a function \
                         returning the stream"
                    ),
                );
                return;
            }
            let found = info.field(field);
            if found.is_none() {
                errors.at(
                    *field_span,
                    format!(
                        "`{ty}` has no field `{field}`{}",
                        did_you_mean(field, info.fields.iter().map(|f| f.name.as_str()))
                    ),
                );
            }
            found
        }
        Target::Entity { ty, ty_span, mode } => {
            check_entity(
                ty, *ty_span, mode, f, schema, krate, unchecked, errors, asserts,
            );
            return;
        }
    };
    let Some(field) = field else { return };
    // Arguments.
    for (p, name, span) in f.inputs() {
        let Some(arg) = field.args.iter().find(|a| a.name == name) else {
            let coord = target.coordinate(Some(schema));
            let known = field.args.iter().map(|a| a.name.as_str());
            let list = if field.args.is_empty() {
                " (it takes no arguments)".to_owned()
            } else {
                did_you_mean(name, known)
            };
            errors.at(span, format!("`{coord}` has no argument `{name}`{list}"));
            continue;
        };
        if let Err(e) = check::input(index, &arg.ty, &Shape::of(p.ty), arg.has_default) {
            let coord = target.coordinate(Some(schema));
            errors.spanned(p.ty, format!("argument `{name}` of `{coord}`: {e}"));
        } else if !unchecked.is_param_unchecked(p.input_idx) {
            let coord = format!("argument `{name}` of `{}`", target.coordinate(Some(schema)));
            check::emit_input_assert(krate, index, arg.ty.as_ast(), p.ty, &coord, asserts);
        }
    }
    if !f.takes_ctx() {
        for arg in field
            .args
            .iter()
            .filter(|a| a.is_required() && !f.inputs().any(|(_, n, _)| n == a.name))
        {
            let coord = target.coordinate(Some(schema));
            errors.at(
                sig_ident.span(),
                format!(
                    "`{coord}` has a required argument `{}: {}` and the function takes no \
                     parameter for it; add `{}: <type>` (or `#[arg(\"{}\")] name: <type>`)",
                    arg.name, arg.ty, arg.name, arg.name
                ),
            );
        }
    }
    // Return type: a subscription's is its stream's events, a list-stream
    // resolver's its stream's items, when visible.
    let subscription = matches!(
        target,
        Target::Root {
            root: Root::Subscription,
            ..
        }
    );
    if subscription {
        check_events(
            target,
            f,
            field,
            schema,
            krate,
            unchecked.return_type,
            errors,
            asserts,
        );
    } else if target.site() == Site::ListStream {
        check_items(
            target,
            f,
            field,
            schema,
            krate,
            unchecked.return_type,
            errors,
            asserts,
        );
    } else if f.misplaced_stream().is_some() {
        // Reported by `misplaced_stream`, with what the field is.
    } else if let Some(ty) = f.output.value_type() {
        if let Err(e) = check::output(index, &field.ty, &Shape::of(ty)) {
            let coord = target.coordinate(Some(schema));
            errors.spanned(ty, format!("`{coord}` returns `{}`: {e}", field.ty));
        } else if !unchecked.return_type {
            let coord = format!("return type of `{}`", target.coordinate(Some(schema)));
            check::emit_output_assert(krate, index, field.ty.as_ast(), ty, &coord, asserts);
        }
    }
}

/// A subscription's events against its field's type: the stream's item
/// (`impl Stream<Item = T>`, or `Result<T, E>` items) when the macro can see
/// it, and a compile-time `SdlStreamOutput` check for named stream types.
#[allow(clippy::too_many_arguments)]
fn check_events(
    target: &Target,
    f: &Func<'_>,
    field: &FieldInfo,
    schema: &Schema,
    krate: CratePath<'_>,
    return_unchecked: bool,
    errors: &mut Errors,
    asserts: &mut TokenStream,
) {
    let Some(stream) = f.output.value_type() else {
        return;
    };
    let Some(item) = func::stream_item(stream) else {
        if !return_unchecked {
            let coord = format!("event type of `{}`", target.coordinate(Some(schema)));
            check::emit_stream_output_assert(
                krate,
                &schema.index,
                field.ty.as_ast(),
                stream,
                &coord,
                asserts,
            );
        }
        return;
    };
    let event = crate::types::unwrap_first_arg(item, "Result").unwrap_or(item);
    if let Err(e) = check::output(&schema.index, &field.ty, &Shape::of(event)) {
        let coord = target.coordinate(Some(schema));
        errors.spanned(
            event,
            format!("the events of `{coord}` are `{}`: {e}", field.ty),
        );
    } else if !return_unchecked {
        let coord = format!("event type of `{}`", target.coordinate(Some(schema)));
        check::emit_output_assert(
            krate,
            &schema.index,
            field.ty.as_ast(),
            event,
            &coord,
            asserts,
        );
    }
}

/// A list-stream resolver's items against its field's type: the field must
/// be a list, and the stream's item (`impl Stream<Item = T>`, or `Result<T,
/// E>` items) its item type, with a compile-time `SdlStreamOutput` check for
/// named stream types.
#[allow(clippy::too_many_arguments)]
fn check_items(
    target: &Target,
    f: &Func<'_>,
    field: &FieldInfo,
    schema: &Schema,
    krate: CratePath<'_>,
    return_unchecked: bool,
    errors: &mut Errors,
    asserts: &mut TokenStream,
) {
    let coord = target.coordinate(Some(schema));
    let Some(item_ty) = field.ty.list_item_ast() else {
        let span = match target {
            Target::Root {
                stream: Some(s), ..
            }
            | Target::Field {
                stream: Some(s), ..
            } => *s,
            _ => Span::call_site(),
        };
        errors.at(
            span,
            format!(
                "`{coord}` is `{}`, not a list: `stream` makes a list-stream resolver, which \
                 returns a list field's items one by one; remove `stream` to return the value",
                field.ty
            ),
        );
        return;
    };
    let Some(stream) = f.output.value_type() else {
        return;
    };
    let Some(item) = func::stream_item(stream) else {
        if !return_unchecked {
            let label = format!("item type of `{coord}`");
            check::emit_stream_output_assert(
                krate,
                &schema.index,
                item_ty,
                stream,
                &label,
                asserts,
            );
        }
        return;
    };
    let item = crate::types::unwrap_first_arg(item, "Result").unwrap_or(item);
    if let Err(e) = check::output_ast(&schema.index, item_ty, &Shape::of(item)) {
        errors.spanned(
            item,
            format!("the items of `{coord}: {}` are `{item_ty}`: {e}", field.ty),
        );
    } else if !return_unchecked {
        let label = format!("item type of `{coord}`");
        check::emit_output_assert(krate, &schema.index, item_ty, item, &label, asserts);
    }
}

/// What the field of a resolver returning `impl Stream` is, for the
/// diagnostic (`spec/Expansion.tla` `StreamHint`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum StreamedField {
    /// Not known: no schema, or no such field.
    Unknown,
    /// A list field: it may stream its items.
    List,
    /// A field of the subscription root (already refused by the SDL
    /// check, pointing to `#[subscription]`).
    SubscriptionRoot,
    /// Any other field: it returns one value.
    Single,
}

/// The diagnostic for a field resolver returning `impl Stream`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum StreamHint {
    /// Both ways a stream is returned: `stream` on a list field,
    /// `#[subscription]` on a subscription root field.
    Either,
    /// The field is a list: add `stream`.
    AddStream,
    /// The field returns one value: neither applies.
    OneValue,
    /// Reported already (the subscription root, by `check_sdl`).
    Reported,
}

/// `spec/Expansion.tla` `StreamHint`.
pub(crate) const fn decide_stream_hint(field: StreamedField) -> StreamHint {
    match field {
        StreamedField::Unknown => StreamHint::Either,
        StreamedField::List => StreamHint::AddStream,
        StreamedField::SubscriptionRoot => StreamHint::Reported,
        StreamedField::Single => StreamHint::OneValue,
    }
}

/// A field resolver (no `stream`) returning `impl Stream`, told what
/// its field can do: a list field may stream its items (`stream`), a
/// subscription root field takes `#[subscription]`.
fn misplaced_stream(
    marker: Marker,
    target: &Target,
    f: &Func<'_>,
    schema: Option<&Schema>,
    errors: &mut Errors,
) {
    let Some(ret) = f.misplaced_stream() else {
        return;
    };
    let streamed = |schema: &Schema, ty: Option<&str>, field: &str| {
        let info = ty
            .and_then(|t| schema.index.get(t))
            .and_then(|t| t.field(field));
        match (ty, info) {
            (Some(t), Some(_)) if schema.index.subscription_root() == Some(t) => {
                StreamedField::SubscriptionRoot
            }
            (_, Some(info)) if info.ty.list_item_ast().is_some() => StreamedField::List,
            (_, Some(_)) => StreamedField::Single,
            (_, None) => StreamedField::Unknown,
        }
    };
    let field = match (target, schema) {
        (Target::Root { root, field, .. }, Some(schema)) => {
            streamed(schema, schema.index.root(*root), field)
        }
        (Target::Field { ty, field, .. }, Some(schema)) => {
            streamed(schema, Some(ty.as_str()), field)
        }
        _ => StreamedField::Unknown,
    };
    let what = marker.attr();
    let with_stream = match target {
        Target::Field { ty, field, .. } => format!("#[resolver({ty}.{field}, stream)]"),
        Target::Root { field, .. } => {
            format!("{}(\"{field}\", stream)]", what.trim_end_matches(']'))
        }
        Target::Entity { .. } => return,
    };
    let coord = target.coordinate(schema);
    let message = match decide_stream_hint(field) {
        StreamHint::Reported => return,
        StreamHint::Either => format!(
            "a resolver returns one value, not a stream: a list field may return a stream of its \
             items with `stream` ({with_stream}); a stream of events is returned by a \
             `#[subscription]` function, on a subscription root field"
        ),
        StreamHint::AddStream => format!(
            "`{coord}` is a list field, which may stream its items: add `stream` \
                 ({with_stream}) to register this function as its list-stream resolver"
        ),
        StreamHint::OneValue => format!(
            "`{coord}` is not a list and not a subscription field, so its resolver returns \
                 one value, not a stream (only a list field streams its items, with `stream`; a \
                 stream of events belongs to a `#[subscription]` function)"
        ),
    };
    errors.spanned(ret, message);
}

fn check_entity_type<'a>(
    ty: &str,
    ty_span: Span,
    schema: &'a Schema,
    errors: &mut Errors,
) -> Option<&'a TypeInfo> {
    let index = &schema.index;
    let Some(info) = index.get(ty) else {
        errors.at(
            ty_span,
            format!(
                "the schema has no type `{ty}`{}",
                did_you_mean(ty, index.type_names())
            ),
        );
        return None;
    };
    if !matches!(info.kind, Kind::Object | Kind::Interface) {
        errors.at(
            ty_span,
            format!(
                "`{ty}` is {}, and only object types and interfaces can be entities",
                info.kind.describe()
            ),
        );
        return None;
    }
    if !info.has_key {
        errors.at(
            ty_span,
            format!("`{ty}` is not an entity: it has no `@key` directive in the schema"),
        );
        return None;
    }
    Some(info)
}

#[allow(clippy::too_many_arguments)]
fn check_entity(
    ty: &str,
    ty_span: Span,
    mode: &EntityMode,
    f: &Func<'_>,
    schema: &Schema,
    krate: CratePath<'_>,
    unchecked: &UncheckedInfo,
    errors: &mut Errors,
    asserts: &mut TokenStream,
) {
    let Some(info) = check_entity_type(ty, ty_span, schema, errors) else {
        return;
    };
    let index = &schema.index;
    for (p, name, span) in f.inputs() {
        let rust = match mode {
            EntityMode::Batch => match (&p.role, unwrap_named(p.ty, "Vec")) {
                (Role::Input { explicit: true, .. }, Some(k)) => k,
                _ => continue,
            },
            _ => p.ty,
        };
        let Some(field) = info.field(name) else {
            errors.at(
                span,
                format!(
                    "`{ty}` has no field `{name}` to read from the representation{}",
                    did_you_mean(name, info.fields.iter().map(|f| f.name.as_str()))
                ),
            );
            continue;
        };
        if let Err(e) = check::input(index, &field.ty, &Shape::of(rust), false) {
            errors.spanned(rust, format!("representation field `{ty}.{name}`: {e}"));
        } else if !unchecked.is_param_unchecked(p.input_idx) {
            let coord = format!("representation field `{ty}.{name}`");
            check::emit_input_assert(krate, index, field.ty.as_ast(), rust, &coord, asserts);
        }
        if matches!(mode, EntityMode::LoaderKey { .. })
            && !info.keys.is_empty()
            && !info.has_key_field(name)
        {
            errors.at(
                span,
                format!(
                    "`{ty}.{name}` is not part of any `@key` on `{ty}` (declared: {})",
                    info.format_keys()
                ),
            );
        }
    }
    if !unchecked.return_type {
        match mode {
            EntityMode::Single => {
                if let Some(ret_ty) = f.output.value_type() {
                    let coord = format!("return type of entity `{ty}`");
                    check::emit_named_output_assert(krate, index, ty, ret_ty, &coord, asserts);
                }
            }
            EntityMode::Batch => {
                if let Some(ret_ty) = f.output.value_type()
                    && let Some(item_ty) = unwrap_named(ret_ty, "Vec")
                {
                    let coord = format!("item type of batch entity `{ty}`");
                    check::emit_named_output_assert(krate, index, ty, item_ty, &coord, asserts);
                }
            }
            EntityMode::LoaderKey { .. }
            | EntityMode::LoaderDirect { .. }
            | EntityMode::FromRepresentation => {}
        }
    }
}

fn check_item_entity(target: &Target, schema: &Schema, errors: &mut Errors) {
    let Target::Entity { ty, ty_span, mode } = target else {
        return;
    };
    let Some(info) = check_entity_type(ty, *ty_span, schema, errors) else {
        return;
    };
    if let EntityMode::LoaderDirect { keys, .. } = mode {
        let mut all_in_some_key = true;
        let mut key_names = Vec::with_capacity(keys.len());
        for lit in keys {
            let name = lit.value();
            if info.field(&name).is_none() {
                errors.at(
                    lit.span(),
                    format!(
                        "`{ty}` has no field `{name}` to read from the representation{}",
                        did_you_mean(&name, info.fields.iter().map(|f| f.name.as_str()))
                    ),
                );
                all_in_some_key = false;
                continue;
            }
            if !info.keys.is_empty() && !info.has_key_field(&name) {
                errors.at(
                    lit.span(),
                    format!(
                        "`{ty}.{name}` is not part of any `@key` on `{ty}` (declared: {})",
                        info.format_keys()
                    ),
                );
                all_in_some_key = false;
            }
            key_names.push(name);
        }
        if all_in_some_key && key_names.len() > 1 && !info.keys.is_empty() {
            let refs: Vec<&str> = key_names.iter().map(String::as_str).collect();
            if !info.has_key_covering(&refs) {
                errors.at(
                    keys[0].span(),
                    format!(
                        "`{ty}` has no single `@key` containing all of [{}] (declared: {})",
                        refs.join(", "),
                        info.format_keys()
                    ),
                );
            }
        }
    }
}

/// Extra validated metadata needed to emit a registration without
/// re-validating or building intermediate `TokenStream`s.
enum RegistrationPlan {
    Standard,
    Batch(func::BatchOutput),
    EntityKey { returns_option: bool },
}

/// Validate registration-specific constraints for `target` and `f` before
/// emitting tokens.
fn plan_registration(
    target: &Target,
    f: &Func<'_>,
    errors: &mut Errors,
    ret_span: Span,
) -> Option<RegistrationPlan> {
    match target {
        Target::Root {
            root: Root::Subscription,
            ..
        } if matches!(f.output, func::Output::Unit) => {
            errors.at(
                ret_span,
                "a #[subscription] function returns the subscription's source stream: \
                 `impl Stream<Item = T>` (or `Result<impl Stream<Item = T>, E>`), whose items \
                 are the events (`T`, or `Result<T, E>` to end with an error)",
            );
            None
        }
        Target::Root {
            stream: Some(_), ..
        }
        | Target::Field {
            stream: Some(_), ..
        } if matches!(f.output, func::Output::Unit) => {
            errors.at(
                ret_span,
                "a list-stream resolver (`stream`) returns a stream of the list's items: \
                 `impl Stream<Item = T>` (or `Result<impl Stream<Item = T>, E>`), whose items are \
                 the list's items (`T`, or `Result<T, E>` to end the list with an error)",
            );
            None
        }
        Target::Root { .. } | Target::Field { .. } => Some(RegistrationPlan::Standard),
        Target::Entity { mode, .. } => match mode {
            EntityMode::Single => Some(RegistrationPlan::Standard),
            EntityMode::Batch => {
                let inputs = f
                    .params
                    .iter()
                    .filter(|p| matches!(p.role, Role::Input { .. } | Role::Representations))
                    .count();
                if inputs != 1 {
                    errors.at(
                        f.ident.span(),
                        "a batch #[entity] function takes exactly one keys parameter (`Vec<K>` or `Vec<Representation>`)",
                    );
                    return None;
                }
                let Some(out) = func::batch_output(f) else {
                    errors.at(ret_span, "a batch #[entity] function returns one value per key, in order: `Vec<T>` or `Result<Vec<T>, E>`");
                    return None;
                };
                Some(RegistrationPlan::Batch(out))
            }
            EntityMode::LoaderKey { .. } => {
                let returns_option = match f.output {
                    func::Output::Plain(t) => unwrap_named(t, "Option").is_some(),
                    func::Output::Result(_) | func::Output::Unit => {
                        errors.at(
                            ret_span,
                            "an #[entity_key] function returns the loader key `K` (or `Option<K>` \
                             to reject a representation with `BAD_USER_INPUT`)",
                        );
                        return None;
                    }
                };
                if f.is_async {
                    errors.at(
                        f.ident.span(),
                        "an #[entity_key] function projects key fields to a loader key \
                         synchronously; remove `async`",
                    );
                    return None;
                }
                Some(RegistrationPlan::EntityKey { returns_option })
            }
            EntityMode::LoaderDirect { .. } | EntityMode::FromRepresentation => {
                unreachable!("declarative entity has no function plan")
            }
        },
    }
}

/// Emit `.method(...)` chained onto the builder expression directly into `out`.
/// When `f.is_self_arc()` is true, the closure argument is wrapped in
/// `{ let __artemis_this = Arc::clone(&__artemis_this); <closure> }` so every
/// registration chains cleanly without per-method `let __artemis_builder` bindings.
#[allow(clippy::too_many_lines)]
fn emit_registration_chain(
    target: &Target,
    f: &Func<'_>,
    plan: &RegistrationPlan,
    cx: &Context<'_>,
    callee: Callee<'_>,
    empty: &TokenStream,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    let type_name: &str = match target {
        Target::Root { .. } => "",
        Target::Field { ty, .. } | Target::Entity { ty, .. } => ty.as_str(),
    };
    let g = Gen {
        krate: cx.krate,
        callee,
        type_name,
        site: target.site(),
        empty,
    };
    let emit_closure = |args: &mut TokenStream, emit_inner: &dyn Fn(&mut TokenStream)| {
        if f.is_self_arc() {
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
    };
    emit::punct(out, '.', Spacing::Alone, cs);
    match target {
        Target::Root { root, field, .. } => {
            let method = match root {
                Root::Query => "query",
                Root::Mutation => "mutation",
                Root::Subscription => "subscription",
            };
            emit::ident(out, method, cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, field, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                emit_closure(args, &|a| func::emit_resolver_closure(&g, f, a));
            });
        }
        Target::Field { ty, field, .. } => {
            emit::ident(out, "resolver", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, ty, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                emit::str_lit(args, field, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                emit_closure(args, &|a| func::emit_resolver_closure(&g, f, a));
            });
        }
        Target::Entity { ty, mode, .. } => match (mode, plan) {
            (EntityMode::Single, _) => {
                emit::ident(out, "entity", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |args| {
                    emit::str_lit(args, ty, cs);
                    emit::punct(args, ',', Spacing::Alone, cs);
                    emit_closure(args, &|a| func::emit_entity_single_closure(&g, f, a));
                });
            }
            (EntityMode::Batch, RegistrationPlan::Batch(batch_out)) => {
                emit::ident(out, "entity_batch", cs);
                emit::group(out, Delimiter::Parenthesis, cs, |args| {
                    emit::str_lit(args, ty, cs);
                    emit::punct(args, ',', Spacing::Alone, cs);
                    emit_closure(args, &|a| {
                        func::emit_entity_batch_closure(&g, f, *batch_out, a);
                    });
                });
            }
            (
                EntityMode::LoaderKey { loader, name },
                RegistrationPlan::EntityKey { returns_option },
            ) => {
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
                    emit::str_lit(args, ty, cs);
                    emit::punct(args, ',', Spacing::Alone, cs);
                    if let Some(n) = name {
                        n.to_tokens(args);
                        emit::punct(args, ',', Spacing::Alone, cs);
                    }
                    func::emit_entity_key_closure(&g, f, *returns_option, args);
                });
            }
            _ => unreachable!("mismatched entity plan"),
        },
    }
}

/// Emit `.entity_loader(...)` / `.entity_loader_named(...)` /
/// `.entity_from_representation(...)` for a declarative `#[entity(...)]` on a
/// `#[resolvers]` or `#[object]` impl block or unit struct.
pub(crate) fn emit_declared_entity_chain(
    krate: CratePath<'_>,
    ty: &str,
    mode: &EntityMode,
    empty: &TokenStream,
    out: &mut TokenStream,
) {
    let cs = Span::call_site();
    emit::punct(out, '.', Spacing::Alone, cs);
    match mode {
        EntityMode::LoaderDirect { loader, name, keys } => {
            let single = match keys.as_slice() {
                [only] => Some(only),
                _ => None,
            };
            let method = match (name.is_some(), single.is_some()) {
                (false, true) => "entity_loader",
                (true, true) => "entity_loader_named",
                (false, false) => "entity_loader_with_key",
                (true, false) => "entity_loader_named_with_key",
            };
            emit::ident(out, method, cs);
            emit::colon2(out, cs);
            emit::punct(out, '<', Spacing::Alone, cs);
            loader.to_tokens(out);
            emit::punct(out, '>', Spacing::Alone, cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, ty, cs);
                emit::punct(args, ',', Spacing::Alone, cs);
                if let Some(n) = name {
                    n.to_tokens(args);
                    emit::punct(args, ',', Spacing::Alone, cs);
                }
                if let Some(key) = single {
                    key.to_tokens(args);
                } else {
                    func::emit_declared_key_closure(krate, ty, keys, empty, args);
                }
            });
        }
        EntityMode::FromRepresentation => {
            emit::ident(out, "entity_from_representation", cs);
            emit::group(out, Delimiter::Parenthesis, cs, |args| {
                emit::str_lit(args, ty, cs);
            });
        }
        _ => unreachable!("declarative entity mode"),
    }
}

fn emit_item_entity_chain(
    target: &Target,
    krate: CratePath<'_>,
    empty: &TokenStream,
    out: &mut TokenStream,
) {
    let Target::Entity { ty, mode, .. } = target else {
        unreachable!("declarative target is always an entity");
    };
    emit_declared_entity_chain(krate, ty, mode, empty, out);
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

/// Grab a `{ ... }` block as an unparsed `proc_macro2::Group` so the macro
/// never parses or re-tokenizes function bodies it only emits verbatim.
pub(crate) fn parse_braced_group(input: ParseStream<'_>) -> syn::Result<Group> {
    if !input.peek(syn::token::Brace) {
        return Err(input.error("expected `{`"));
    }
    input.step(|cursor| match cursor.token_tree() {
        Some((TokenTree::Group(g), rest)) if g.delimiter() == Delimiter::Brace => Ok((g, rest)),
        _ => Err(cursor.error("expected `{`")),
    })
}

/// Lightweight `ItemFn` that keeps the function body as a raw `{ ... }` group.
struct RawItemFn {
    attrs: Vec<Attribute>,
    vis: Visibility,
    sig: Signature,
    body: Group,
    add_allow_lint: bool,
}

impl Parse for RawItemFn {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let attrs = input.call(Attribute::parse_outer)?;
        let vis: Visibility = input.parse()?;
        let sig: Signature = input.parse()?;
        let body = parse_braced_group(input)?;
        Ok(Self {
            attrs,
            vis,
            sig,
            body,
            add_allow_lint: false,
        })
    }
}

impl ToTokens for RawItemFn {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        for attr in &self.attrs {
            attr.to_tokens(tokens);
        }
        if self.add_allow_lint {
            emit::allow_needless_pass_by_value(tokens);
        }
        self.vis.to_tokens(tokens);
        self.sig.to_tokens(tokens);
        tokens.append(TokenTree::Group(self.body.clone()));
    }
}

/// A method inside an impl block whose body is kept unparsed.
pub(crate) struct RawImplFn {
    pub(crate) attrs: Vec<Attribute>,
    pub(crate) vis: Visibility,
    pub(crate) defaultness: Option<Token![default]>,
    pub(crate) sig: Signature,
    pub(crate) body: Group,
    pub(crate) add_allow_lint: bool,
}

impl RawImplFn {
    fn to_tokens_with_allow(&self, tokens: &mut TokenStream, allow_group: Option<&Group>) {
        for attr in &self.attrs {
            attr.to_tokens(tokens);
        }
        if self.add_allow_lint {
            if let Some(group) = allow_group {
                emit::emit_allow_needless_pass_by_value(tokens, group);
            } else {
                emit::allow_needless_pass_by_value(tokens);
            }
        }
        self.vis.to_tokens(tokens);
        self.defaultness.to_tokens(tokens);
        self.sig.to_tokens(tokens);
        tokens.append(TokenTree::Group(self.body.clone()));
    }
}

impl ToTokens for RawImplFn {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        self.to_tokens_with_allow(tokens, None);
    }
}

// Nearly every item in a `#[resolvers]` or `#[object]` block is a method;
// keeping `Fn` inline avoids a Box allocation per method while still boxing
// the rare `Other` case.
#[allow(clippy::large_enum_variant)]
pub(crate) enum RawImplItem {
    Fn(RawImplFn),
    Other(Box<ImplItem>),
}

impl RawImplItem {
    fn to_tokens_with_allow(&self, tokens: &mut TokenStream, allow_group: Option<&Group>) {
        match self {
            Self::Fn(f) => f.to_tokens_with_allow(tokens, allow_group),
            Self::Other(item) => item.to_tokens(tokens),
        }
    }
}

impl ToTokens for RawImplItem {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        self.to_tokens_with_allow(tokens, None);
    }
}

/// Peek via `syn::buffer::Cursor` (without forking or cloning attribute
/// groups) whether the next item in an `impl` block is a method
/// (`[attrs] [vis] [default] [const] [async] [unsafe] [extern ...] fn`).
pub(crate) fn peek_impl_fn(input: ParseStream<'_>) -> bool {
    let mut c = input.cursor();
    while let Some((p, rest)) = c.punct() {
        if p.as_char() != '#' {
            break;
        }
        let Some((_, _, after)) = rest.group(Delimiter::Bracket) else {
            return false;
        };
        c = after;
    }
    let Some((mut id, mut rest)) = c.ident() else {
        return false;
    };
    if id == "pub" {
        c = rest;
        if let Some((_, _, after)) = c.group(Delimiter::Parenthesis) {
            c = after;
        }
        let Some((next_id, next_rest)) = c.ident() else {
            return false;
        };
        id = next_id;
        rest = next_rest;
    }
    for kw in ["default", "const", "async", "unsafe"] {
        if id == kw {
            c = rest;
            let Some((next_id, next_rest)) = c.ident() else {
                return false;
            };
            id = next_id;
            rest = next_rest;
        }
    }
    if id == "extern" {
        c = rest;
        if let Some((_, after_lit)) = c.literal() {
            c = after_lit;
        }
        let Some((next_id, _)) = c.ident() else {
            return false;
        };
        return next_id == "fn";
    }
    id == "fn"
}

/// Lightweight `ItemImpl` that keeps every method body as a raw `{ ... }` group.
pub(crate) struct RawItemImpl {
    pub(crate) attrs: Vec<Attribute>,
    pub(crate) defaultness: Option<Token![default]>,
    pub(crate) unsafety: Option<Token![unsafe]>,
    pub(crate) impl_token: Token![impl],
    pub(crate) generics: Generics,
    pub(crate) trait_: Option<(Option<Token![!]>, Path, Token![for])>,
    pub(crate) self_ty: Box<Type>,
    pub(crate) brace_token: syn::token::Brace,
    pub(crate) inner_attrs: Vec<Attribute>,
    pub(crate) items: Vec<RawImplItem>,
}

impl Parse for RawItemImpl {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let attrs = input.call(Attribute::parse_outer)?;
        let defaultness: Option<Token![default]> = input.parse()?;
        let unsafety: Option<Token![unsafe]> = input.parse()?;
        let impl_token: Token![impl] = input.parse()?;
        let mut generics: Generics = input.parse()?;
        let polarity = if input.peek(Token![!]) && !input.peek2(syn::token::Brace) {
            Some(input.parse::<Token![!]>()?)
        } else {
            None
        };
        let mut first_ty: Type = input.parse()?;
        let trait_ = if input.peek(Token![for]) {
            let for_token: Token![for] = input.parse()?;
            let Type::Path(tp) = first_ty else {
                return Err(syn::Error::new_spanned(first_ty, "expected trait path"));
            };
            if tp.qself.is_some() {
                return Err(syn::Error::new_spanned(tp, "expected trait path"));
            }
            first_ty = input.parse()?;
            Some((polarity, tp.path, for_token))
        } else {
            if let Some(bang) = polarity {
                return Err(syn::Error::new_spanned(bang, "expected `for` after `!`"));
            }
            None
        };
        generics.where_clause = input.parse()?;
        let content;
        let brace_token = syn::braced!(content in input);
        let inner_attrs = content.call(Attribute::parse_inner)?;
        let mut items = Vec::new();
        while !content.is_empty() {
            if peek_impl_fn(&content) {
                let fn_attrs = content.call(Attribute::parse_outer)?;
                let vis: Visibility = content.parse()?;
                let fn_default: Option<Token![default]> = content.parse()?;
                let sig: Signature = content.parse()?;
                let body = parse_braced_group(&content)?;
                items.push(RawImplItem::Fn(RawImplFn {
                    attrs: fn_attrs,
                    vis,
                    defaultness: fn_default,
                    sig,
                    body,
                    add_allow_lint: false,
                }));
            } else {
                items.push(RawImplItem::Other(Box::new(content.parse()?)));
            }
        }
        Ok(Self {
            attrs,
            defaultness,
            unsafety,
            impl_token,
            generics,
            trait_,
            self_ty: Box::new(first_ty),
            brace_token,
            inner_attrs,
            items,
        })
    }
}

impl ToTokens for RawItemImpl {
    fn to_tokens(&self, tokens: &mut TokenStream) {
        for attr in &self.attrs {
            attr.to_tokens(tokens);
        }
        self.defaultness.to_tokens(tokens);
        self.unsafety.to_tokens(tokens);
        self.impl_token.to_tokens(tokens);
        self.generics.to_tokens(tokens);
        if let Some((polarity, path, for_token)) = &self.trait_ {
            polarity.to_tokens(tokens);
            path.to_tokens(tokens);
            for_token.to_tokens(tokens);
        }
        self.self_ty.to_tokens(tokens);
        self.generics.where_clause.to_tokens(tokens);
        let allow_group = self
            .items
            .iter()
            .any(|it| matches!(it, RawImplItem::Fn(f) if f.add_allow_lint))
            .then(emit::allow_needless_pass_by_value_group);
        self.brace_token.surround(tokens, |tokens| {
            for attr in &self.inner_attrs {
                attr.to_tokens(tokens);
            }
            for item in &self.items {
                item.to_tokens_with_allow(tokens, allow_group.as_ref());
            }
        });
    }
}

/// Label of a previously registered coordinate for duplicate-target diagnostics.
#[derive(Clone, Copy)]
enum CoordOrigin<'a> {
    Method(&'a Ident),
    EntityAttr,
}

impl std::fmt::Display for CoordOrigin<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Method(id) => write!(f, "`{id}`"),
            Self::EntityAttr => f.write_str("an earlier `#[entity]` attribute"),
        }
    }
}

/// Zero-allocation coordinate index for duplicate target detection inside a
/// `#[resolvers]` block: stores each unique `(Target, CoordOrigin)` once and uses
/// a linear scan for small blocks or an open-addressed `Vec<u32>` hash table
/// for larger blocks (avoiding `format!("{ty}.{field}")` + `Ident::clone()`
/// per method).
struct CoordIndex<'a> {
    entries: Vec<(Target, CoordOrigin<'a>)>,
    table: Vec<u32>,
}

impl<'a> CoordIndex<'a> {
    fn with_capacity(cap: usize) -> Self {
        let table = if cap > 12 {
            vec![u32::MAX; (cap * 2).next_power_of_two()]
        } else {
            Vec::new()
        };
        Self {
            entries: Vec::with_capacity(cap),
            table,
        }
    }

    fn parts<'b>(target: &'b Target, schema: Option<&'b Schema>) -> (bool, &'b str, &'b str) {
        match target {
            Target::Root { root, field, .. } => (false, root_type(*root, schema), field.as_str()),
            Target::Field { ty, field, .. } => (false, ty.as_str(), field.as_str()),
            Target::Entity { ty, .. } => (true, ty.as_str(), ""),
        }
    }

    fn hash(is_entity: bool, ty: &str, field: &str) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ u64::from(is_entity);
        for &b in ty.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        h ^= 0xff;
        h = h.wrapping_mul(0x0100_0000_01b3);
        for &b in field.as_bytes() {
            h ^= u64::from(b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        h
    }

    /// Insert `target` if its coordinate is unseen, returning `Ok(index)` into
    /// `self.entries`; otherwise return `Err((target, prev_origin))`.
    fn insert(
        &mut self,
        target: Target,
        origin: CoordOrigin<'a>,
        schema: Option<&Schema>,
    ) -> Result<usize, (Target, CoordOrigin<'a>)> {
        let key = Self::parts(&target, schema);
        if self.table.is_empty() {
            for (existing, prev_origin) in &self.entries {
                if Self::parts(existing, schema) == key {
                    let prev = *prev_origin;
                    return Err((target, prev));
                }
            }
            let idx = self.entries.len();
            self.entries.push((target, origin));
            return Ok(idx);
        }
        let mask = self.table.len() - 1;
        #[allow(clippy::cast_possible_truncation)]
        let mut slot = (Self::hash(key.0, key.1, key.2) as usize) & mask;
        loop {
            let entry = self.table[slot];
            if entry == u32::MAX {
                let idx = self.entries.len();
                #[allow(clippy::cast_possible_truncation)]
                {
                    self.table[slot] = idx as u32;
                }
                self.entries.push((target, origin));
                return Ok(idx);
            }
            let (existing, prev_origin) = &self.entries[entry as usize];
            if Self::parts(existing, schema) == key {
                let prev = *prev_origin;
                return Err((target, prev));
            }
            slot = (slot + 1) & mask;
        }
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

/// `#[resolvers]` on an inherent impl block.
#[allow(clippy::too_many_lines)]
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

    // Pass 1 (mutable): strip impl-level `#[entity(...)]` attributes, method
    // marker attributes, and parameter attributes in place so pass 2 can
    // borrow `&imp` without cloning AST nodes.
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

    // Pass 2 (shared borrow of `imp`): parse targets, analyse signatures, run
    // SDL and duplicate checks, and collect registration plans.
    let mut item_registered: Vec<usize> = Vec::with_capacity(item_entity_attrs.len());
    let mut registered: Vec<(usize, Func<'_>, RegistrationPlan)> =
        Vec::with_capacity(prepared.len());
    let mut sdl_asserts = TokenStream::new();
    let mut uses_self = false;
    let mut seen = CoordIndex::with_capacity(item_entity_attrs.len() + prepared.len());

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
        let Some(target) = errors.take(item_entity_target(&margs, attr_span, &cx, false)) else {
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
                errors.take(target(m.marker, &margs, &method.sig.ident, &cx, false))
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
                &mut errors,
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
            check_sdl(
                &target,
                &f,
                schema,
                cx.krate,
                &m.unchecked,
                &method.sig.ident,
                &mut local,
                &mut method_asserts,
            );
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
    let self_ty = &imp.self_ty;
    let sdl_asserts = check::replace_self(sdl_asserts, self_ty);
    let krate = cx.krate;
    let empty = TokenStream::new();
    let body = lazy(|out| {
        let cs = Span::call_site();
        if errors.is_empty() {
            out.extend(sdl_asserts.clone());
            if uses_self {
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
            emit::ident(out, "__artemis_builder", cs);
            for &target_idx in &item_registered {
                let target = &seen.entries[target_idx].0;
                emit_item_entity_chain(target, cx.krate, &empty, out);
            }
            for (target_idx, f, plan) in &registered {
                let target = &seen.entries[*target_idx].0;
                emit_registration_chain(target, f, plan, &cx, Callee::Method(f.ident), &empty, out);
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
    if syn::parse2::<RawItemFn>(item.clone()).is_ok() {
        return function(Marker::Entity, attr, item);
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
#[allow(clippy::too_many_lines)]
pub(crate) fn function(marker: Marker, attr: TokenStream, item: TokenStream) -> TokenStream {
    let mut errors = Errors::default();
    let Ok(mut item_fn) = syn::parse2::<RawItemFn>(item.clone()) else {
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
            check_sdl(
                &target,
                &f,
                schema,
                cx.krate,
                &unchecked,
                &item_fn.sig.ident,
                &mut errors,
                &mut sdl_asserts,
            );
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
            emit_registration_chain(target, f, plan, &cx, Callee::Free(f.ident), &empty, out);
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
