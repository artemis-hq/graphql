//! Which attribute-argument forms mean what: one decision per attribute,
//! on an abstract view of its arguments, so that every combination is
//! decided on purpose (model-checked in `spec/AttrArgs.tla`).
//!
//! Duplicate keys (`name = "a", name = "b"`) are rejected earlier, by
//! [`Args::check`](crate::args::Args::check); these tables see at most one
//! of each key.

use crate::args::Positional;

/// The first positional argument of a naming attribute.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Pos1 {
    /// None given.
    None,
    /// A string literal: `"productBySku"`.
    Str,
    /// A single identifier: `Product`.
    Type,
    /// A dotted pair: `Product.warehouse`.
    Dotted,
}

impl Pos1 {
    pub(crate) const fn of(p: Option<&Positional>) -> Self {
        match p {
            None => Self::None,
            Some(Positional::Str(_)) => Self::Str,
            Some(Positional::Ident(_)) => Self::Type,
            Some(Positional::Dotted(_, _)) => Self::Dotted,
        }
    }
}

/// Which attribute names something.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum NameRule {
    /// `#[query]` / `#[mutation]` / `#[subscription]`: positional string literal.
    RootField,
    /// `#[resolver]`: `Type`, `Type.field`, or (inside `#[resolvers(Type)]`)
    /// `"fieldName"` / empty using the enclosing default type.
    Resolver {
        /// The enclosing `#[resolvers(Type)]` names a default type.
        default_type: bool,
    },
    /// `#[arg]` / `#[field]` / `#[loader]` / `#[parent]`.
    Helper,
}

/// Where the name comes from, or why the arguments are rejected.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Naming {
    /// The positional argument (`"x"` or the `field` of `Type.field`).
    Positional,
    /// Derived from the Rust identifier.
    Default,
    /// Rejected.
    Error(NamingError),
}

/// Why naming arguments are rejected.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum NamingError {
    /// A path where a string is expected.
    ExpectedString,
    /// A string where a type is expected (`#[resolver("x")]` without a default type).
    ExpectedType,
    /// `#[resolver]` without a type and no default.
    NoType,
}

/// `spec/AttrArgs.tla` `Naming`.
#[deny(clippy::wildcard_enum_match_arm)]
pub(crate) const fn decide_naming(rule: NameRule, pos1: Pos1) -> Naming {
    match rule {
        NameRule::RootField | NameRule::Helper => match pos1 {
            Pos1::Str => Naming::Positional,
            Pos1::Type | Pos1::Dotted => Naming::Error(NamingError::ExpectedString),
            Pos1::None => Naming::Default,
        },
        NameRule::Resolver { default_type } => match pos1 {
            Pos1::Dotted => Naming::Positional,
            Pos1::Str if default_type => Naming::Positional,
            Pos1::Str => Naming::Error(NamingError::ExpectedType),
            Pos1::None if !default_type => Naming::Error(NamingError::NoType),
            Pos1::None | Pos1::Type => Naming::Default,
        },
    }
}

/// A positional argument of a marker that may stream its list's items
/// (`#[query]`, `#[mutation]`, `#[resolver]`), as [`decide_stream`] sees
/// it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum MarkerSym {
    /// A string literal: `"productBySku"`.
    Str,
    /// A single identifier other than `stream`: `Product`.
    Type,
    /// A dotted pair: `Product.reviews`.
    Dotted,
    /// The `stream` keyword.
    Stream,
}

impl MarkerSym {
    pub(crate) fn of(p: &Positional) -> Self {
        match p {
            Positional::Str(_) => Self::Str,
            Positional::Ident(id) if id == "stream" => Self::Stream,
            Positional::Ident(_) => Self::Type,
            Positional::Dotted(_, _) => Self::Dotted,
        }
    }

    const fn pos1(self) -> Pos1 {
        match self {
            Self::Str => Pos1::Str,
            Self::Type | Self::Stream => Pos1::Type,
            Self::Dotted => Pos1::Dotted,
        }
    }
}

/// Why the positional arguments of a streaming marker are rejected.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum StreamError {
    /// `stream` given twice.
    Twice,
    /// A second positional argument that is not `stream`.
    Form,
}

/// `spec/AttrArgs.tla` `StreamSplit`: the `stream` keyword marks a list-stream
/// resolver and is split off (before or after the naming argument); what is
/// left names the field ([`decide_naming`]). `pos` has at most two items
/// (`Args::check` rejects more first). `stream` is a keyword: it never names a
/// type (`#[resolver(stream)]` in `#[resolvers(Product)]` streams a field of
/// `Product`).
pub(crate) const fn decide_stream(pos: &[MarkerSym]) -> Result<(Pos1, bool), StreamError> {
    match pos {
        [] => Ok((Pos1::None, false)),
        [MarkerSym::Stream] => Ok((Pos1::None, true)),
        [first] => Ok((first.pos1(), false)),
        [MarkerSym::Stream, MarkerSym::Stream] => Err(StreamError::Twice),
        [first, MarkerSym::Stream] => Ok((first.pos1(), true)),
        [MarkerSym::Stream, second] => Ok((second.pos1(), true)),
        _ => Err(StreamError::Form),
    }
}

/// A positional argument of `#[entity]` or `#[entity_key]`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum EntitySym {
    /// A type name (any identifier other than the keywords `batch` and `from_representation`).
    Ident,
    /// The `batch` keyword.
    Batch,
    /// The `from_representation` keyword.
    FromRepresentation,
    /// Anything else (`a.b`, `"x"`).
    Other,
}

impl EntitySym {
    pub(crate) fn of(p: &Positional) -> Self {
        match p.as_ident() {
            Some(i) if i == "batch" => Self::Batch,
            Some(i) if i == "from_representation" => Self::FromRepresentation,
            Some(_) => Self::Ident,
            None => Self::Other,
        }
    }

    pub(crate) fn collect<const N: usize>(positional: &[Positional]) -> ([Self; N], usize) {
        let mut buf = [Self::Other; N];
        let len = positional.len().min(N);
        for (slot, p) in buf[..len].iter_mut().zip(positional) {
            *slot = Self::of(p);
        }
        (buf, len)
    }
}

/// Macro context for `#[entity]` / `#[entity_key]` error messages.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum EntityAttrSite {
    /// Schema-first `#[resolvers]` impl block, free function, or unit struct.
    Resolvers,
    /// Code-first `#[object]` impl block or method.
    Object,
}

/// How an `#[entity]` function resolves.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum EntityFnKind {
    /// `#[entity(T)]`: one representation per call.
    Single,
    /// `#[entity(T, batch)]`: every representation of a request at once.
    Batch,
}

/// How a declarative `#[entity]` on a `#[resolvers]` impl block or unit struct
/// resolves, carrying its validated typed payloads so callers never unwrap.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum EntityItemKind<L, N, K> {
    /// `#[entity(T, key = "sku", loader = L)]` or `key = ["a", "b"]`.
    Loader { loader: L, name: Option<N>, keys: K },
    /// `#[entity(T, from_representation)]`.
    FromRepresentation,
}

/// Where the entity type comes from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum EntityType {
    /// The first positional argument.
    Positional,
    /// The enclosing `#[resolvers(T)]`.
    Default,
}

/// Why `#[entity]` on a function is rejected.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum EntityFnError {
    /// Not one of `T`, `T, batch` (or empty / `batch` with a default type).
    Form,
    /// No type and no default type.
    NoType,
    /// `from_representation` placed on a function.
    FromRepresentationOnFn,
    /// `loader` / `loader_name` placed on a `#[entity]` function.
    LoaderOnFn,
    /// `key` placed on a `#[entity]` function.
    KeyOnFn,
}

impl EntityFnError {
    pub(crate) const fn message(self, site: EntityAttrSite, empty_pos: bool) -> &'static str {
        match (self, site) {
            (Self::FromRepresentationOnFn, EntityAttrSite::Resolvers) => {
                "`from_representation` needs no function: put \
                 `#[entity(Type, from_representation)]` on the `#[resolvers]` impl block \
                 (or on a unit struct)"
            }
            (Self::FromRepresentationOnFn, EntityAttrSite::Object) => {
                "`from_representation` needs no method: put `#[entity(from_representation)]` \
                 on the `#[object]` impl block"
            }
            (Self::LoaderOnFn, EntityAttrSite::Resolvers) => {
                "`#[entity]` on a function returns the entity, not a loader key: use \
                 `#[entity(Type, key = \"...\", loader = L)]` on the `#[resolvers]` impl \
                 block (or a unit struct) when a key field maps directly, or \
                 `#[entity_key(Type, loader = L)]` on a function that computes the loader \
                 key"
            }
            (Self::LoaderOnFn, EntityAttrSite::Object) => {
                "`#[entity]` on a method returns the entity, not a loader key: use \
                 `#[entity(key = \"...\", loader = L)]` on the `#[object]` impl block when a \
                 key field maps directly, or `#[entity_key(loader = L)]` on a method that \
                 computes the loader key"
            }
            (Self::KeyOnFn, EntityAttrSite::Resolvers) => {
                "`key = ...` goes on a declarative `#[entity(Type, key = \"...\", loader = L)]` \
                 on a `#[resolvers]` impl block (or unit struct); on a function, take the \
                 key fields as parameters"
            }
            (Self::KeyOnFn, EntityAttrSite::Object) => {
                "`key = ...` goes on `#[entity(key = \"...\", loader = L)]` on the `#[object]` \
                 impl block; on a method, take the key fields as parameters"
            }
            (Self::Form, EntityAttrSite::Resolvers) => {
                "expected #[entity(Type)] or #[entity(Type, batch)]"
            }
            (Self::NoType, EntityAttrSite::Resolvers) if empty_pos => {
                "name the entity type: #[entity(Product)]"
            }
            (Self::NoType, EntityAttrSite::Resolvers) => {
                "name the entity type: #[entity(Product, batch)] (`batch` is a keyword, not a type)"
            }
            (Self::Form | Self::NoType, EntityAttrSite::Object) => {
                "expected `#[entity]` or `#[entity(batch)]`"
            }
        }
    }
}

/// Named options passed to the `#[entity]` decision tables.
/// Carrying typed `Option`s lets `decide_entity_item` return the validated
/// payloads directly without downstream `.expect()` calls.
#[derive(Debug)]
pub(crate) struct EntityOpts<L, N, K> {
    pub(crate) loader: Option<L>,
    pub(crate) loader_name: Option<N>,
    pub(crate) key: Option<K>,
}

/// Decision table for `#[entity(...)]` on a function (method or free fn).
/// `pos` has at most two items (`Args::check` rejects more first).
pub(crate) fn decide_entity_fn<L, N, K>(
    pos: &[EntitySym],
    opts: &EntityOpts<L, N, K>,
    has_default_type: bool,
) -> Result<(EntityType, EntityFnKind), EntityFnError> {
    if pos.contains(&EntitySym::FromRepresentation) {
        return Err(EntityFnError::FromRepresentationOnFn);
    }
    if opts.loader.is_some() || opts.loader_name.is_some() {
        return Err(EntityFnError::LoaderOnFn);
    }
    if opts.key.is_some() {
        return Err(EntityFnError::KeyOnFn);
    }
    let (ty, batch) = match pos {
        [] => (None, false),
        [EntitySym::Batch] => (None, true),
        [EntitySym::Ident] => (Some(EntityType::Positional), false),
        [EntitySym::Ident, EntitySym::Batch] => (Some(EntityType::Positional), true),
        _ => return Err(EntityFnError::Form),
    };
    let ty = match ty {
        Some(t) => t,
        None if has_default_type => EntityType::Default,
        None => return Err(EntityFnError::NoType),
    };
    let kind = if batch {
        EntityFnKind::Batch
    } else {
        EntityFnKind::Single
    };
    Ok((ty, kind))
}

/// Why declarative `#[entity(...)]` on an `impl` block or unit `struct` is rejected.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum EntityItemError {
    /// `batch` placed on an item rather than a function.
    BatchOnItem,
    /// Positional arguments are not `T`, `T, from_representation`, empty, or `from_representation`.
    Form,
    /// No type and no default type.
    NoType,
    /// `from_representation` combined with `loader`, `loader_name`, or `key`.
    FromRepresentationConflict,
    /// `loader = L` without `key = "..."` / `key = [...]`.
    LoaderWithoutKey,
    /// `key = ...` without `loader = L`.
    KeyWithoutLoader,
    /// `loader_name = "..."` without `loader = L`.
    LoaderNameWithoutLoader,
    /// Neither `loader = L, key = ...` nor `from_representation` was given.
    MissingMode,
}

impl EntityItemError {
    pub(crate) const fn message(self, site: EntityAttrSite, empty_pos: bool) -> &'static str {
        match (self, site) {
            (Self::BatchOnItem, EntityAttrSite::Resolvers) => {
                "`batch` goes on an `#[entity(Type, batch)]` function, not on an impl block or \
                 struct"
            }
            (Self::BatchOnItem, EntityAttrSite::Object) => {
                "`batch` goes on an `#[entity(batch)]` method, not on the `#[object]` impl block"
            }
            (Self::FromRepresentationConflict, _) => {
                "`from_representation` cannot be combined with `loader`, `loader_name`, or `key`"
            }
            (Self::LoaderWithoutKey, EntityAttrSite::Resolvers) => {
                "`loader = ...` on an impl block or struct needs `key = \"field\"` (or \
                 `key = [\"a\", \"b\"]`); for custom key projection, use \
                 `#[entity_key(Type, loader = ...)]` on a function"
            }
            (Self::LoaderWithoutKey, EntityAttrSite::Object) => {
                "`loader = ...` on `#[object]` needs `key = \"field\"` (or `key = [\"a\", \"b\"]`); \
                 for custom key projection, use `#[entity_key(loader = ...)]` on a method"
            }
            (Self::KeyWithoutLoader, _) => "`key` needs `loader = L`",
            (Self::LoaderNameWithoutLoader, _) => "`loader_name` needs `loader = L`",
            (Self::Form, EntityAttrSite::Resolvers) => {
                "expected #[entity(Type, key = \"field\", loader = L)] or \
                 #[entity(Type, from_representation)]"
            }
            (Self::NoType, EntityAttrSite::Resolvers) if empty_pos => {
                "name the entity type: #[entity(Product, key = \"sku\", loader = ProductLoader)]"
            }
            (Self::NoType, EntityAttrSite::Resolvers) => {
                "name the entity type: #[entity(Product, from_representation)] \
                 (`from_representation` is a keyword, not a type)"
            }
            (Self::MissingMode, EntityAttrSite::Resolvers) => {
                "expected `key = \"field\", loader = L` or `from_representation` (per-representation \
                 and batch `#[entity]` resolvers go on functions)"
            }
            (Self::MissingMode | Self::Form | Self::NoType, EntityAttrSite::Object) => {
                "expected `#[entity(key = \"field\", loader = L)]` or `#[entity(from_representation)]`"
            }
        }
    }
}

/// Decision table for declarative `#[entity(...)]` on a `#[resolvers]` impl
/// block or unit struct. `pos` has at most two items (`Args::check` rejects more).
pub(crate) fn decide_entity_item<L, N, K>(
    pos: &[EntitySym],
    opts: EntityOpts<L, N, K>,
    has_default_type: bool,
) -> Result<(EntityType, EntityItemKind<L, N, K>), EntityItemError> {
    if pos.contains(&EntitySym::Batch) {
        return Err(EntityItemError::BatchOnItem);
    }
    let (ty, from_rep) = match pos {
        [] => (None, false),
        [EntitySym::FromRepresentation] => (None, true),
        [EntitySym::Ident] => (Some(EntityType::Positional), false),
        [EntitySym::Ident, EntitySym::FromRepresentation] => (Some(EntityType::Positional), true),
        _ => return Err(EntityItemError::Form),
    };
    let ty = match ty {
        Some(t) => t,
        None if has_default_type => EntityType::Default,
        None => return Err(EntityItemError::NoType),
    };
    let kind = match (from_rep, opts.loader, opts.loader_name, opts.key) {
        (true, None, None, None) => EntityItemKind::FromRepresentation,
        (true, _, _, _) => return Err(EntityItemError::FromRepresentationConflict),
        (false, Some(loader), name, Some(keys)) => EntityItemKind::Loader { loader, name, keys },
        (false, Some(_), _, None) => return Err(EntityItemError::LoaderWithoutKey),
        (false, None, _, Some(_)) => return Err(EntityItemError::KeyWithoutLoader),
        (false, None, Some(_), None) => return Err(EntityItemError::LoaderNameWithoutLoader),
        (false, None, None, None) => return Err(EntityItemError::MissingMode),
    };
    Ok((ty, kind))
}

/// Why `#[entity_key(...)]` on a function is rejected.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum EntityKeyError {
    /// Positional argument is not a type name.
    Form,
    /// No type and no default type.
    NoType,
    /// Missing required `loader = L`.
    MissingLoader,
}

impl EntityKeyError {
    pub(crate) const fn message(self, site: EntityAttrSite) -> &'static str {
        match (self, site) {
            (Self::MissingLoader, _) => {
                "`#[entity_key]` requires `loader = L` to name the dataloader receiving the key"
            }
            (Self::Form, EntityAttrSite::Resolvers) => "expected #[entity_key(Type, loader = L)]",
            (Self::NoType, EntityAttrSite::Resolvers) => {
                "name the entity type: #[entity_key(Product, loader = ProductLoader)]"
            }
            (Self::Form | Self::NoType, EntityAttrSite::Object) => {
                "expected `#[entity_key(loader = L)]`"
            }
        }
    }
}

/// Decision table for `#[entity_key(...)]` on a function. `pos` has at most one
/// item (`Args::check` rejects more).
pub(crate) fn decide_entity_key<L>(
    pos: &[EntitySym],
    loader: Option<L>,
    has_default_type: bool,
) -> Result<(EntityType, L), EntityKeyError> {
    let ty = match pos {
        [] => None,
        [EntitySym::Ident] => Some(EntityType::Positional),
        _ => return Err(EntityKeyError::Form),
    };
    let ty = match ty {
        Some(t) => t,
        None if has_default_type => EntityType::Default,
        None => return Err(EntityKeyError::NoType),
    };
    let Some(loader) = loader else {
        return Err(EntityKeyError::MissingLoader);
    };
    Ok((ty, loader))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Item-only options on an `#[entity]` function are rejected, each with
    /// its own error.
    #[test]
    fn entity_fn_rejects_item_options() {
        for (opts, expected) in [
            (
                EntityOpts {
                    loader: Some(()),
                    loader_name: None,
                    key: None,
                },
                EntityFnError::LoaderOnFn,
            ),
            (
                EntityOpts {
                    loader: None,
                    loader_name: Some(()),
                    key: None,
                },
                EntityFnError::LoaderOnFn,
            ),
            (
                EntityOpts {
                    loader: None,
                    loader_name: None,
                    key: Some(()),
                },
                EntityFnError::KeyOnFn,
            ),
        ] {
            assert_eq!(
                decide_entity_fn(&[EntitySym::Ident], &opts, false),
                Err(expected),
                "{opts:?}"
            );
        }
    }
}
