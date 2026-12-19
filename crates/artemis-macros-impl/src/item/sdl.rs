//! SDL type-checking against loaded schemas and duplicate coordinate indexing
//! for `#[resolvers]` blocks and resolver functions.

use proc_macro2::{Span, TokenStream};
use syn::Ident;

use crate::check;
use crate::diag::Errors;
use crate::emit::CratePath;
use crate::func::{self, Func, Role, Site};
use crate::names::did_you_mean;
use crate::sdl::{FieldInfo, Kind, Root, Schema, TypeInfo};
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

/// Resolve `target` to its [`FieldInfo`] in `schema`, reporting missing root,
/// missing type, non-object type, subscription-root misuse, or missing field.
fn resolve_sdl_field<'a>(
    target: &Target,
    schema: &'a Schema,
    errors: &mut Errors,
) -> Option<&'a FieldInfo> {
    let index = &schema.index;
    match target {
        Target::Root {
            root, field, span, ..
        } => {
            let Some(root_name) = index.root(*root) else {
                errors.at(*span, format!("the schema has no {} type", root.keyword()));
                return None;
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
