//! SDL type-checking against loaded schemas and duplicate coordinate indexing
//! for `#[resolvers]` blocks and resolver functions.

use proc_macro2::{Span, TokenStream};
use syn::Ident;

use crate::check;
use crate::diag::Errors;
use crate::emit::CratePath;
use crate::func::{self, Func, Role, Site};
use crate::names::did_you_mean;
use crate::sdl::{FieldInfo, Kind, ResolvedRoot, Root, Schema, SchemaIndex, TypeInfo};
use crate::types::{Shape, unwrap_named};

use super::{EntityMode, Marker, Target, UncheckedInfo, root_type};

/// Shared inputs for SDL checking a function against a loaded schema.
pub(super) struct SdlCheck<'a> {
    pub(super) schema: &'a Schema,
    pub(super) krate: CratePath<'a>,
    pub(super) unchecked: &'a UncheckedInfo,
    pub(super) errors: &'a mut Errors,
    pub(super) asserts: &'a mut TokenStream,
}

/// Why `root` is unset although a type has its default name, or `""`.
fn unset_root_hint(root: Root, index: &SchemaIndex) -> String {
    let name = root.default_name();
    match index.get(name).map(|info| info.kind) {
        None => String::new(),
        // Unset despite an object type: only a `schema { ... }` definition
        // turns the default names off.
        Some(Kind::Object) => format!(
            " (`type {name}` is defined, but the `schema {{ ... }}` definition does not declare \
             `{}: {name}`)",
            root.keyword()
        ),
        Some(
            kind @ (Kind::Interface | Kind::Union | Kind::Scalar | Kind::Enum | Kind::InputObject),
        ) => format!(" (`{name}` is {}, not an object type)", kind.describe()),
    }
}

/// Resolve a root-operation field (`#[query]`, `#[mutation]`, `#[subscription]`)
/// against `index`, emitting spanned diagnostics for unset, undefined, or
/// non-object root types without panicking.
#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_root_field<'a>(
    root: Root,
    field: &str,
    span: Span,
    index: &'a SchemaIndex,
    errors: &mut Errors,
) -> Option<&'a FieldInfo> {
    match index.resolve_root(root) {
        ResolvedRoot::Unset => {
            errors.at(
                span,
                format!(
                    "the schema has no {} type{}",
                    root.keyword(),
                    unset_root_hint(root, index)
                ),
            );
            None
        }
        ResolvedRoot::Missing(root_name) => {
            let objects = index
                .type_names()
                .filter(|n| index.get(n).is_some_and(|t| t.kind == Kind::Object));
            errors.at(
                span,
                format!(
                    "the schema's {} root type `{root_name}` is not defined in the schema{}",
                    root.keyword(),
                    did_you_mean(root_name, objects)
                ),
            );
            None
        }
        ResolvedRoot::NotObject {
            name: root_name,
            kind,
        } => {
            errors.at(
                span,
                format!(
                    "the schema's {} root type `{root_name}` is {}, not an object type",
                    root.keyword(),
                    kind.describe()
                ),
            );
            None
        }
        ResolvedRoot::Duplicate { first, duplicate } => {
            let first_name = first.name();
            let message = if first_name == duplicate {
                format!(
                    "the schema declares the {} root type `{duplicate}` more than once; must \
                     provide only one {} type in schema",
                    root.keyword(),
                    root.keyword(),
                )
            } else {
                format!(
                    "the schema declares more than one {} root type (`{first_name}` and \
                     `{duplicate}`); must provide only one {} type in schema",
                    root.keyword(),
                    root.keyword(),
                )
            };
            errors.at(span, message);
            None
        }
        ResolvedRoot::Valid(root_name, info) => {
            let found = info.field(field);
            if found.is_none() {
                errors.at(
                    span,
                    format!(
                        "`{root_name}` has no field `{field}`{}",
                        did_you_mean(field, info.fields.iter().map(|f| f.name.as_str()))
                    ),
                );
            }
            found
        }
    }
}

/// Resolve `target` to its [`FieldInfo`] in `schema`, reporting missing root,
/// missing type, non-object type, subscription-root misuse, or missing field.
#[deny(clippy::wildcard_enum_match_arm)]
fn resolve_sdl_field<'a>(
    target: &Target,
    schema: &'a Schema,
    errors: &mut Errors,
) -> Option<&'a FieldInfo> {
    let index = &schema.index;
    match target {
        Target::Root {
            root, field, span, ..
        } => resolve_root_field(*root, field, *span, index, errors),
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
                return None;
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
                return None;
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
                return None;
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
        Target::Entity { .. } => unreachable!("entities are checked via check_entity"),
    }
}

/// Check a target and its function against the SDL, accumulating compile-time
/// `const _: ()` assertions for user-defined types and custom scalars into
/// `ctx.asserts`.
pub(super) fn check_sdl(target: &Target, f: &Func<'_>, sig_ident: &Ident, ctx: &mut SdlCheck<'_>) {
    if let Target::Entity { ty, ty_span, mode } = target {
        check_entity(ty, *ty_span, mode, f, ctx);
        return;
    }
    let Some(field) = resolve_sdl_field(target, ctx.schema, ctx.errors) else {
        return;
    };
    let index = &ctx.schema.index;
    // Arguments.
    for (p, name, span) in f.inputs() {
        let Some(arg) = field.args.iter().find(|a| a.name == name) else {
            let coord = target.coordinate(Some(ctx.schema));
            let known = field.args.iter().map(|a| a.name.as_str());
            let list = if field.args.is_empty() {
                " (it takes no arguments)".to_owned()
            } else {
                did_you_mean(name, known)
            };
            ctx.errors
                .at(span, format!("`{coord}` has no argument `{name}`{list}"));
            continue;
        };
        if let Err(e) = check::input(index, &arg.ty, &Shape::of(p.ty), arg.has_default) {
            let coord = target.coordinate(Some(ctx.schema));
            ctx.errors
                .spanned(p.ty, format!("argument `{name}` of `{coord}`: {e}"));
        } else if !ctx.unchecked.is_param_unchecked(p.input_idx) {
            let coord = format!(
                "argument `{name}` of `{}`",
                target.coordinate(Some(ctx.schema))
            );
            check::emit_input_assert(ctx.krate, index, arg.ty.as_ast(), p.ty, &coord, ctx.asserts);
        }
    }
    if !f.takes_ctx() {
        for arg in field
            .args
            .iter()
            .filter(|a| a.is_required() && !f.inputs().any(|(_, n, _)| n == a.name))
        {
            let coord = target.coordinate(Some(ctx.schema));
            ctx.errors.at(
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
        check_events(target, f, field, ctx);
    } else if target.site() == Site::ListStream {
        check_items(target, f, field, ctx);
    } else if f.misplaced_stream().is_some() {
        // Reported by `misplaced_stream`, with what the field is.
    } else if let Some(ty) = f.output.value_type() {
        if let Err(e) = check::output(index, &field.ty, &Shape::of(ty)) {
            let coord = target.coordinate(Some(ctx.schema));
            ctx.errors
                .spanned(ty, format!("`{coord}` returns `{}`: {e}", field.ty));
        } else if !ctx.unchecked.return_type {
            let coord = format!("return type of `{}`", target.coordinate(Some(ctx.schema)));
            check::emit_output_assert(ctx.krate, index, field.ty.as_ast(), ty, &coord, ctx.asserts);
        }
    }
}

/// A subscription's events against its field's type: the stream's item
/// (`impl Stream<Item = T>`, or `Result<T, E>` items) when the macro can see
/// it, and a compile-time `SdlStreamOutput` check for named stream types.
fn check_events(target: &Target, f: &Func<'_>, field: &FieldInfo, ctx: &mut SdlCheck<'_>) {
    let Some(stream) = f.output.value_type() else {
        return;
    };
    let Some(item) = func::stream_item(stream) else {
        if !ctx.unchecked.return_type {
            let coord = format!("event type of `{}`", target.coordinate(Some(ctx.schema)));
            check::emit_stream_output_assert(
                ctx.krate,
                &ctx.schema.index,
                field.ty.as_ast(),
                stream,
                &coord,
                ctx.asserts,
            );
        }
        return;
    };
    let event = crate::types::unwrap_first_arg(item, "Result").unwrap_or(item);
    if let Err(e) = check::output(&ctx.schema.index, &field.ty, &Shape::of(event)) {
        let coord = target.coordinate(Some(ctx.schema));
        ctx.errors.spanned(
            event,
            format!("the events of `{coord}` are `{}`: {e}", field.ty),
        );
    } else if !ctx.unchecked.return_type {
        let coord = format!("event type of `{}`", target.coordinate(Some(ctx.schema)));
        check::emit_output_assert(
            ctx.krate,
            &ctx.schema.index,
            field.ty.as_ast(),
            event,
            &coord,
            ctx.asserts,
        );
    }
}

/// A list-stream resolver's items against its field's type: the field must
/// be a list, and the stream's item (`impl Stream<Item = T>`, or `Result<T,
/// E>` items) its item type, with a compile-time `SdlStreamOutput` check for
/// named stream types.
fn check_items(target: &Target, f: &Func<'_>, field: &FieldInfo, ctx: &mut SdlCheck<'_>) {
    let coord = target.coordinate(Some(ctx.schema));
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
        ctx.errors.at(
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
        if !ctx.unchecked.return_type {
            let label = format!("item type of `{coord}`");
            check::emit_stream_output_assert(
                ctx.krate,
                &ctx.schema.index,
                item_ty,
                stream,
                &label,
                ctx.asserts,
            );
        }
        return;
    };
    let item = crate::types::unwrap_first_arg(item, "Result").unwrap_or(item);
    if let Err(e) = check::output_ast(&ctx.schema.index, item_ty, &Shape::of(item)) {
        ctx.errors.spanned(
            item,
            format!("the items of `{coord}: {}` are `{item_ty}`: {e}", field.ty),
        );
    } else if !ctx.unchecked.return_type {
        let label = format!("item type of `{coord}`");
        check::emit_output_assert(
            ctx.krate,
            &ctx.schema.index,
            item_ty,
            item,
            &label,
            ctx.asserts,
        );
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
pub(super) fn misplaced_stream(
    marker: Marker,
    target: &Target,
    f: &Func<'_>,
    schema: Option<&Schema>,
    errors: &mut Errors,
) {
    let Some(ret) = f.misplaced_stream() else {
        return;
    };
    let shape = |info: Option<&FieldInfo>| match info {
        Some(info) if info.ty.list_item_ast().is_some() => StreamedField::List,
        Some(_) => StreamedField::Single,
        None => StreamedField::Unknown,
    };
    let field = match schema.map(|s| &s.index) {
        None => StreamedField::Unknown,
        Some(index) => match target {
            // Never `SubscriptionRoot`, even for a type that is also the
            // subscription root: `check_sdl` accepts the target, so nothing
            // else reports the stream.
            Target::Root { root, field, .. } => shape(
                index
                    .root(*root)
                    .and_then(|ty| index.get(ty))
                    .and_then(|t| t.field(field)),
            ),
            Target::Field { ty, field, .. } => {
                let info = index.get(ty).and_then(|t| t.field(field));
                if info.is_some() && index.subscription_root() == Some(ty.as_str()) {
                    StreamedField::SubscriptionRoot
                } else {
                    shape(info)
                }
            }
            Target::Entity { .. } => return,
        },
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
    if info.has_key {
        return Some(info);
    }
    let message = if index.has_unresolvable_key(ty) {
        format!(
            "`{ty}` needs no reference resolver: all its `@key` directives are \
             `resolvable: false`, so the router never resolves it in this subgraph"
        )
    } else {
        format!("`{ty}` is not an entity: it has no `@key` directive in the schema")
    };
    errors.at(ty_span, message);
    None
}

fn check_entity(ty: &str, ty_span: Span, mode: &EntityMode, f: &Func<'_>, ctx: &mut SdlCheck<'_>) {
    let Some(info) = check_entity_type(ty, ty_span, ctx.schema, ctx.errors) else {
        return;
    };
    let index = &ctx.schema.index;
    for (p, name, span) in f.inputs() {
        let rust = match mode {
            EntityMode::Batch => match (&p.role, unwrap_named(p.ty, "Vec")) {
                (Role::Input { explicit: true, .. }, Some(k)) => k,
                _ => continue,
            },
            _ => p.ty,
        };
        let Some(field) = info.field(name) else {
            ctx.errors.at(
                span,
                format!(
                    "`{ty}` has no field `{name}` to read from the representation{}",
                    did_you_mean(name, info.fields.iter().map(|f| f.name.as_str()))
                ),
            );
            continue;
        };
        if let Err(e) = check::input(index, &field.ty, &Shape::of(rust), false) {
            ctx.errors
                .spanned(rust, format!("representation field `{ty}.{name}`: {e}"));
        } else if !ctx.unchecked.is_param_unchecked(p.input_idx) {
            let coord = format!("representation field `{ty}.{name}`");
            check::emit_input_assert(
                ctx.krate,
                index,
                field.ty.as_ast(),
                rust,
                &coord,
                ctx.asserts,
            );
        }
        if matches!(mode, EntityMode::LoaderKey { .. })
            && !info.keys.is_empty()
            && !info.has_key_field(name)
        {
            ctx.errors.at(
                span,
                format!(
                    "`{ty}.{name}` is not part of any `@key` on `{ty}` (declared: {})",
                    info.format_keys()
                ),
            );
        }
    }
    if !ctx.unchecked.return_type {
        match mode {
            EntityMode::Single => {
                if let Some(ret_ty) = f.output.value_type() {
                    let coord = format!("return type of entity `{ty}`");
                    check::emit_named_output_assert(
                        ctx.krate,
                        index,
                        ty,
                        ret_ty,
                        &coord,
                        ctx.asserts,
                    );
                }
            }
            EntityMode::Batch => {
                if let Some(ret_ty) = f.output.value_type()
                    && let Some(item_ty) = unwrap_named(ret_ty, "Vec")
                {
                    let coord = format!("item type of batch entity `{ty}`");
                    check::emit_named_output_assert(
                        ctx.krate,
                        index,
                        ty,
                        item_ty,
                        &coord,
                        ctx.asserts,
                    );
                }
            }
            EntityMode::LoaderKey { .. }
            | EntityMode::LoaderDirect { .. }
            | EntityMode::FromRepresentation => {}
        }
    }
}

pub(super) fn check_item_entity(target: &Target, schema: &Schema, errors: &mut Errors) {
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

/// Label of a previously registered coordinate for duplicate-target diagnostics.
#[derive(Clone, Copy)]
pub(super) enum CoordOrigin<'a> {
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

/// What a coordinate's name refers to: equal names of different scopes are
/// different coordinates.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CoordScope {
    /// A field of the named object type (roots included).
    Field,
    /// A field of a root the schema does not resolve. The name is only a label:
    /// an ordinary type may have it (`type Mutation` that `schema { ... }`
    /// leaves out).
    UnresolvedRoot(Root),
    /// An entity.
    Entity,
}

/// Zero-allocation coordinate index for duplicate target detection inside a
/// `#[resolvers]` block: stores each unique `(Target, CoordOrigin)` once and uses
/// a linear scan for small blocks or an open-addressed `Vec<u32>` hash table
/// for larger blocks (avoiding `format!("{ty}.{field}")` + `Ident::clone()`
/// per method).
pub(super) struct CoordIndex<'a> {
    pub(super) entries: Vec<(Target, CoordOrigin<'a>)>,
    table: Vec<u32>,
}

impl<'a> CoordIndex<'a> {
    pub(super) fn with_capacity(cap: usize) -> Self {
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

    fn parts<'b>(target: &'b Target, schema: Option<&'b Schema>) -> (CoordScope, &'b str, &'b str) {
        match target {
            Target::Root { root, field, .. } => {
                let scope = if schema.is_some_and(|s| s.index.root(*root).is_none()) {
                    CoordScope::UnresolvedRoot(*root)
                } else {
                    CoordScope::Field
                };
                (scope, root_type(*root, schema), field.as_str())
            }
            Target::Field { ty, field, .. } => (CoordScope::Field, ty.as_str(), field.as_str()),
            Target::Entity { ty, .. } => (CoordScope::Entity, ty.as_str(), ""),
        }
    }

    fn hash(scope: CoordScope, ty: &str, field: &str) -> u64 {
        let scope = match scope {
            CoordScope::Field => 0,
            CoordScope::Entity => 1,
            CoordScope::UnresolvedRoot(_) => 2,
        };
        let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ scope;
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
    pub(super) fn insert(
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn schema_from(sdl: &str) -> Schema {
        Schema {
            index: Arc::new(SchemaIndex::parse(&[("test.graphql", sdl)]).unwrap()),
            files: Arc::new(Vec::new()),
        }
    }

    fn errors_text(errors: &Errors) -> String {
        let mut out = TokenStream::new();
        errors.emit(&mut out);
        out.to_string()
    }

    /// Bug 1: `schema { query: MissingQuery }` previously panicked in
    /// `resolve_sdl_field` on `.expect("root type is indexed")`.
    #[test]
    fn resolve_sdl_field_missing_explicit_root_reports_error_without_panic() {
        let schema = schema_from("schema { query: MissingQuery }");
        let target = Target::Root {
            root: Root::Query,
            field: "hello".to_owned(),
            span: Span::call_site(),
            stream: None,
        };
        let mut errors = Errors::default();
        assert!(resolve_sdl_field(&target, &schema, &mut errors).is_none());
        let msg = errors_text(&errors);
        assert!(
            msg.contains("MissingQuery") && msg.contains("not defined"),
            "unexpected diagnostic: {msg}"
        );
    }

    /// Bug 2: With `schema { query: CustomQuery }`, `type Subscription` is NOT
    /// the subscription root, so `#[resolver(Subscription.x)]` must succeed and
    /// `#[mutation]` against `type Mutation` must fail.
    #[test]
    fn resolve_sdl_field_explicit_schema_allows_non_root_subscription_resolver() {
        let schema = schema_from(
            "schema { query: CustomQuery }
             type CustomQuery { ok: Int }
             type Mutation { m: Int }
             type Subscription { x: Int }",
        );

        let sub_field = Target::Field {
            ty: "Subscription".to_owned(),
            ty_span: Span::call_site(),
            field: "x".to_owned(),
            field_span: Span::call_site(),
            stream: None,
        };
        let mut errors = Errors::default();
        assert!(resolve_sdl_field(&sub_field, &schema, &mut errors).is_some());
        assert!(
            errors.is_empty(),
            "unexpected error: {}",
            errors_text(&errors)
        );

        let mut_root = Target::Root {
            root: Root::Mutation,
            field: "m".to_owned(),
            span: Span::call_site(),
            stream: None,
        };
        let mut errors = Errors::default();
        assert!(resolve_sdl_field(&mut_root, &schema, &mut errors).is_none());
        let msg = errors_text(&errors);
        assert!(
            msg.contains("the schema has no mutation type"),
            "unexpected diagnostic: {msg}"
        );
    }

    /// Bug 3: Explicit non-Object roots (`interface`, `input`, `scalar`) must
    /// report a clear "not an object type" error instead of silently accepting
    /// interface fields or reporting "has no field".
    #[test]
    fn resolve_sdl_field_non_object_explicit_root_reports_kind_error() {
        let schema = schema_from(
            "schema { query: MyInterface, mutation: MyInput }
             interface MyInterface { hello: String }
             input MyInput { x: Int }",
        );

        let query_target = Target::Root {
            root: Root::Query,
            field: "hello".to_owned(),
            span: Span::call_site(),
            stream: None,
        };
        let mut errors = Errors::default();
        assert!(resolve_sdl_field(&query_target, &schema, &mut errors).is_none());
        let msg = errors_text(&errors);
        assert!(
            msg.contains("MyInterface") && msg.contains("an interface"),
            "unexpected diagnostic: {msg}"
        );

        let mut_target = Target::Root {
            root: Root::Mutation,
            field: "x".to_owned(),
            span: Span::call_site(),
            stream: None,
        };
        let mut errors = Errors::default();
        assert!(resolve_sdl_field(&mut_target, &schema, &mut errors).is_none());
        let msg = errors_text(&errors);
        assert!(
            msg.contains("MyInput") && msg.contains("an input object type"),
            "unexpected diagnostic: {msg}"
        );
    }

    #[test]
    fn misplaced_stream_respects_resolved_roots() {
        let schema = schema_from(
            "schema { query: CustomQuery }
             type CustomQuery { ok: Int }
             type Subscription { events: [Int!]! }",
        );
        let sig: syn::Signature =
            syn::parse_str("fn events() -> impl futures::Stream<Item = i32>").unwrap();
        let mut parse_errors = Errors::default();
        let f = func::parse(
            &sig,
            &[],
            Site::Resolver,
            crate::func::ReceiverMode::FreeFn,
            &mut parse_errors,
        );
        assert!(parse_errors.is_empty());

        let target = Target::Field {
            ty: "Subscription".to_owned(),
            ty_span: Span::call_site(),
            field: "events".to_owned(),
            field_span: Span::call_site(),
            stream: None,
        };
        let mut errors = Errors::default();
        misplaced_stream(Marker::Resolver, &target, &f, Some(&schema), &mut errors);
        let msg = errors_text(&errors);
        assert!(
            msg.contains("add `stream`"),
            "expected list-stream hint on non-root Subscription type, got: {msg}"
        );
    }

    fn root_target(root: Root, field: &str) -> Target {
        Target::Root {
            root,
            field: field.to_owned(),
            span: Span::call_site(),
            stream: None,
        }
    }

    fn field_target(ty: &str, field: &str) -> Target {
        Target::Field {
            ty: ty.to_owned(),
            ty_span: Span::call_site(),
            field: field.to_owned(),
            field_span: Span::call_site(),
            stream: None,
        }
    }

    /// The diagnostic for each way a root fails to resolve, in full.
    #[test]
    fn unresolved_root_diagnostics_say_why() {
        for (sdl, root, expected) in [
            (
                "type Query { a: Int }",
                Root::Mutation,
                "the schema has no mutation type",
            ),
            (
                "schema { query: Query } type Query { a: Int } type Mutation { a: Int }",
                Root::Mutation,
                "the schema has no mutation type (`type Mutation` is defined, but the \
                 `schema { ... }` definition does not declare `mutation: Mutation`)",
            ),
            (
                "type Query { a: Int } input Mutation { a: Int }",
                Root::Mutation,
                "the schema has no mutation type (`Mutation` is an input object type, not an \
                 object type)",
            ),
            (
                "schema { query: RootQuer } type RootQuery { a: Int }",
                Root::Query,
                "the schema's query root type `RootQuer` is not defined in the schema (did you \
                 mean `RootQuery`?)",
            ),
            // Only an object type can be a root, so only one is suggested.
            (
                "schema { query: RootQuer } input RootQuery { a: Int }",
                Root::Query,
                "the schema's query root type `RootQuer` is not defined in the schema",
            ),
            (
                "schema { query: Q } union Q = A type A { a: Int }",
                Root::Query,
                "the schema's query root type `Q` is a union, not an object type",
            ),
            (
                "schema { query: A } extend schema { query: B } type A { helo: Int } type B { helo: Int }",
                Root::Query,
                "the schema declares more than one query root type (`A` and `B`); must provide \
                 only one query type in schema",
            ),
            (
                "extend schema { query: B } schema { query: A } type A { helo: Int } type B { helo: Int }",
                Root::Query,
                "the schema declares more than one query root type (`A` and `B`); must provide \
                 only one query type in schema",
            ),
            (
                "schema { query: A, query: A } type A { helo: Int }",
                Root::Query,
                "the schema declares the query root type `A` more than once; must provide only \
                 one query type in schema",
            ),
            (
                "type Query { hello: Int }",
                Root::Query,
                "`Query` has no field `helo` (did you mean `hello`?)",
            ),
        ] {
            let schema = schema_from(sdl);
            let mut errors = Errors::default();
            let target = root_target(root, "helo");
            assert!(resolve_sdl_field(&target, &schema, &mut errors).is_none());
            let error = errors.finish().unwrap_err();
            assert_eq!(error.to_string(), expected, "{sdl}");
            assert_eq!(error.into_iter().count(), 1, "{sdl}");
        }
    }

    /// An unresolved root is not the ordinary type that happens to have its
    /// default name, so their fields are not duplicates of each other.
    #[test]
    fn unresolved_root_does_not_collide_with_default_named_type() {
        let ordinary = schema_from(
            "schema { query: Q }
             type Q { a: Int }
             type Mutation { m: Int }",
        );
        let missing = schema_from("schema { mutation: Gone } type Mutation { m: Int }");
        let implicit = schema_from("type Mutation { m: Int }");
        for (schema, duplicate) in [
            (Some(&ordinary), false),
            (Some(&missing), false),
            (Some(&implicit), true),
            (None, true),
        ] {
            // A linear scan and a hash table.
            for cap in [2, 64] {
                let mut seen = CoordIndex::with_capacity(cap);
                let origin = CoordOrigin::EntityAttr;
                let first = seen.insert(root_target(Root::Mutation, "m"), origin, schema);
                assert!(first.is_ok());
                let second = seen.insert(field_target("Mutation", "m"), origin, schema);
                assert_eq!(second.is_err(), duplicate);
                let again = seen.insert(root_target(Root::Mutation, "m"), origin, schema);
                assert!(again.is_err());
            }
        }
        assert_eq!(
            root_target(Root::Mutation, "m").coordinate(Some(&missing)),
            "Gone.m"
        );
    }

    /// A type whose keys are all `resolvable: false` does have a `@key`, so it
    /// must not be reported as having none.
    #[test]
    fn check_entity_type_tells_unresolvable_keys_from_missing_keys() {
        let schema = schema_from(
            r#"extend schema @link(url: "https://specs.apollo.dev/federation/v2.3", import: ["@key"])
               type Query { a: Int }
               type Plain { id: ID! }
               type Stub @key(fields: "id", resolvable: false) { id: ID! }
               type Real @key(fields: "id") { id: ID! }"#,
        );
        for (ty, expected) in [
            ("Plain", "it has no `@key` directive"),
            ("Stub", "all its `@key` directives are `resolvable: false`"),
            ("Real", ""),
        ] {
            let mut errors = Errors::default();
            let info = check_entity_type(ty, Span::call_site(), &schema, &mut errors);
            assert_eq!(info.is_some(), expected.is_empty(), "{ty}");
            let msg = errors_text(&errors);
            assert_eq!(msg.is_empty(), expected.is_empty(), "{ty}: {msg}");
            assert!(msg.contains(expected), "{ty}: {msg}");
        }
    }

    /// `check_sdl` leaves a returned stream to `misplaced_stream`, which must
    /// therefore report it unless the SDL check refused the target itself.
    #[test]
    fn misplaced_stream_is_reported_on_a_query_root_shared_with_subscription() {
        let schema = schema_from(
            "schema { query: Root, subscription: Root }
             type Root { one: Int, many: [Int!]! }",
        );
        let sig: syn::Signature =
            syn::parse_str("fn f() -> impl futures::Stream<Item = i32>").unwrap();
        let mut errors = Errors::default();
        let f = func::parse(
            &sig,
            &[],
            Site::Resolver,
            crate::func::ReceiverMode::FreeFn,
            &mut errors,
        );
        for (target, expected) in [
            (root_target(Root::Query, "one"), "is not a list"),
            (root_target(Root::Query, "many"), "add `stream`"),
            (field_target("Root", "many"), ""),
        ] {
            let mut errors = Errors::default();
            misplaced_stream(Marker::Query, &target, &f, Some(&schema), &mut errors);
            let msg = errors_text(&errors);
            assert_eq!(msg.is_empty(), expected.is_empty(), "{msg}");
            assert!(msg.contains(expected), "{msg}");
        }
    }
}
