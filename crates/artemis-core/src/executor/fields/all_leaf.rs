//! Fast paths for all-leaf objects across owned, borrowed, shared-slice, and typed parents.

use std::sync::Arc;

use super::super::NULL_VALUE;
use super::super::compile::{CollectedField, LazySharedKeys, LeafKind};
use super::super::complete::push_non_null_error;
use super::super::path::{ExecCtx, ExecPath, InstStates, NullBubble, ValueInput};
use crate::coerce::serialize_leaf_value_owned;
use crate::instrumentation::FieldInstrumentationContext;
use crate::local_context::LocalContext;
use crate::map::{OrderedMap, fast_str_eq};
use crate::types::{EnumType, ObjectType};
use crate::value::{ObjectField, TypedObject, Value};

use super::ObjectExecArgs;
use super::staging::ObjectBuilder;

#[inline]
pub(in crate::executor) fn is_valid_enum_fast(enum_ty: &EnumType, s: &str) -> bool {
    let slice = enum_ty.values.as_slice();
    if slice.len() <= 12 {
        for (k, _) in slice {
            if fast_str_eq(k, s) {
                return true;
            }
        }
        false
    } else {
        enum_ty.values.contains_key(s)
    }
}

/// Fast read-only check whether `val` is already a valid serialized leaf value
/// for `kind` with no coercion, allocation, or error needed.
#[expect(clippy::inline_always)]
#[inline(always)]
pub(in crate::executor) fn is_valid_leaf_fast(kind: LeafKind<'_>, val: &Value) -> bool {
    match kind {
        LeafKind::String | LeafKind::Id => matches!(val, Value::String(_) | Value::SharedStr(_)),
        LeafKind::Int => matches!(val, Value::Int(i) if i32::try_from(*i).is_ok()),
        LeafKind::Float => matches!(val, Value::Float(f) if f.is_finite()),
        LeafKind::Boolean => matches!(val, Value::Boolean(_)),
        LeafKind::Enum(enum_ty) => matches!(val, Value::Enum(s) if is_valid_enum_fast(enum_ty, s)),
        LeafKind::CustomScalar(scalar) => scalar.coercer.is_none() && !val.is_null(),
        LeafKind::NotLeaf => false,
    }
}

#[cold]
#[inline(never)]
pub(in crate::executor) fn push_non_null_error_for_field<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
) {
    let err_path = path.with_field(cf.response_name, |fp| fp.to_vec());
    push_non_null_error(
        ctx,
        &object_type.name,
        cf.field_name,
        cf.nodes.first().span,
        err_path,
    );
}

/// Cold path for leaf serialization when `val` is null, needs coercion (e.g.
/// `Int` -> `ID`, `String` -> `Enum`), uses a custom scalar coercer, or fails
/// validation. Mutates `val` in place and returns `true` on `NullBubble`.
#[cold]
#[inline(never)]
pub(in crate::executor) fn finish_leaf_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    val: &mut Value,
) -> bool {
    if val.is_null() {
        if cf.non_null {
            push_non_null_error_for_field(ctx, object_type, cf, path);
            return true;
        }
        return false;
    }
    let type_def = cf
        .named_return_type
        .expect("leaf field always has named_return_type");
    let owned = std::mem::replace(val, Value::Null);
    match serialize_leaf_value_owned(type_def, owned) {
        Ok(v) => {
            *val = v;
            false
        }
        Err(err) => {
            let err_path = path.with_field(cf.response_name, |fp| fp.to_vec());
            let gql_err = err.into_graphql_error(ctx.location(cf.nodes.first().span), err_path);
            ctx.push_error(gql_err);
            cf.non_null
        }
    }
}

/// Find `field_name` in `raw[idx..]` using `hints[idx]` first, updating the
/// hint on a miss.
#[expect(clippy::inline_always)]
#[inline(always)]
pub(in crate::executor) fn find_entry_with_hint(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let h = hints.get(idx).copied().unwrap_or(idx);
    if h >= idx && h < raw.len() && fast_str_eq(&raw[h].0, field_name) {
        return Some(h);
    }
    find_entry_miss(raw, idx, field_name, hints)
}

#[cold]
#[inline(never)]
pub(in crate::executor) fn find_entry_miss(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let pos = raw
        .get(idx..)?
        .iter()
        .position(|(k, _)| fast_str_eq(k, field_name))
        .map(|rel| idx + rel)?;
    if let Some(slot) = hints.get_mut(idx) {
        *slot = pos;
    }
    Some(pos)
}

/// Overwrite `raw[idx]`'s key with `name`, reusing an existing string buffer
/// (picking a sufficiently large spare buffer in `raw[idx..]` when available)
/// so renaming a discarded field into a custom resolver's key allocates zero
/// memory.
#[inline]
pub(in crate::executor) fn reuse_spare_key_in_place(
    raw: &mut [(String, Value)],
    idx: usize,
    name: &str,
) {
    if raw[idx].0 == name {
        return;
    }
    if raw[idx].0.capacity() < name.len()
        && let Some(rel) = raw[(idx + 1)..]
            .iter()
            .position(|(k, _)| k.capacity() >= name.len())
    {
        raw.swap(idx, idx + 1 + rel);
    }
    raw[idx].0.clear();
    raw[idx].0.push_str(name);
}

/// Zero-allocation, zero-clone tight fast path for owned objects whose
/// collected fields are all unique, argument-free, default-resolved leaves
/// with no instrumentation active.
///
/// Compacts `parent_map`'s existing `Vec<(String, Value)>` in place using
/// per-list `hints` so subsets and reordered field selections never allocate a
/// second `Vec` or linearly scan keys after the first element.
/// In-place core of [`execute_all_leaf_fields_owned`]: compacts `raw` and
/// validates every leaf field without moving the owning `Value::Object`.
/// Returns `true` if a non-null error bubbled up.
#[inline]
pub(in crate::executor) fn execute_all_leaf_entries_in_place<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    raw: &mut Vec<(String, Value)>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> bool {
    let n = collected.len();
    let mut bubbled = false;

    for (idx, cf) in collected.iter().enumerate() {
        if let Some(pos) = find_entry_with_hint(raw, idx, cf.field_name, hints) {
            if pos != idx {
                raw.swap(idx, pos);
            }
            if cf.is_aliased {
                raw[idx].0.clear();
                raw[idx].0.push_str(cf.response_name);
            }
            if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubbled = true;
            }
        } else {
            let key = if bubbled {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, Value::Null));
            let last = raw.len() - 1;
            if idx != last {
                raw.swap(idx, last);
            }
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
        }
    }

    if !bubbled {
        raw.truncate(n);
    }
    bubbled
}

/// Read-only hint lookup across the full slice `raw` (entries are never swapped).
#[expect(clippy::inline_always)]
#[inline(always)]
pub(in crate::executor) fn find_entry_with_hint_ro(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let h = hints.get(idx).copied().unwrap_or(idx);
    if h < raw.len() && fast_str_eq(&raw[h].0, field_name) {
        return Some(h);
    }
    find_entry_miss_ro(raw, idx, field_name, hints)
}

#[cold]
#[inline(never)]
pub(in crate::executor) fn find_entry_miss_ro(
    raw: &[(String, Value)],
    idx: usize,
    field_name: &str,
    hints: &mut [usize],
) -> Option<usize> {
    let pos = raw.iter().position(|(k, _)| fast_str_eq(k, field_name))?;
    if let Some(slot) = hints.get_mut(idx) {
        *slot = pos;
    }
    Some(pos)
}

/// Outcome of validating a shared read-only all-leaf object against `collected`.
pub(in crate::executor) enum SharedLeafPlan {
    Narrow {
        start: u32,
        end: u32,
    },
    Project {
        indices: [u8; crate::map::PROJECTED_INLINE_CAP],
        len: u8,
    },
    Empty,
    Fallback,
}

/// Validate a shared read-only slice in a tight loop without touching `Arc`
/// refcounts. Returns a plan that mutates `parent_map` in place when all fields
/// are unaliased, present, and valid leaves.
#[expect(clippy::cast_possible_truncation, clippy::inline_always)]
#[inline(always)]
pub(in crate::executor) fn plan_all_leaf_shared(
    active: &[(String, Value)],
    start: usize,
    end: usize,
    collected: &[CollectedField<'_>],
    hints: &mut [usize],
    any_alias: bool,
) -> SharedLeafPlan {
    let n = collected.len();
    if n == 0 {
        return SharedLeafPlan::Empty;
    }
    if any_alias {
        return SharedLeafPlan::Fallback;
    }
    let mut indices = [0u8; crate::map::PROJECTED_INLINE_CAP];
    let can_project = n <= crate::map::PROJECTED_INLINE_CAP && end <= 256;
    let mut first_abs = 0usize;
    let mut contiguous = n <= crate::map::INDEX_THRESHOLD;
    let active_len = active.len();
    let has_hints = hints.len() >= n;

    for (idx, cf) in collected.iter().enumerate() {
        let h = if has_hints { hints[idx] } else { idx };
        let rel_pos = if h < active_len && fast_str_eq(&active[h].0, cf.field_name) {
            h
        } else if let Some(pos) = find_entry_miss_ro(active, idx, cf.field_name, hints) {
            pos
        } else {
            return SharedLeafPlan::Fallback;
        };
        if !is_valid_leaf_fast(cf.leaf_kind, &active[rel_pos].1) {
            return SharedLeafPlan::Fallback;
        }
        let abs_pos = start + rel_pos;
        if idx == 0 {
            first_abs = abs_pos;
        } else if abs_pos != first_abs + idx {
            contiguous = false;
        }
        if can_project {
            indices[idx] = abs_pos as u8;
        }
    }

    if contiguous {
        SharedLeafPlan::Narrow {
            start: first_abs as u32,
            end: (first_abs + n) as u32,
        }
    } else if can_project {
        SharedLeafPlan::Project {
            indices,
            len: n as u8,
        }
    } else {
        SharedLeafPlan::Fallback
    }
}

#[cold]
#[inline(never)]
pub(in crate::executor) fn execute_all_leaf_shared_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &mut OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> bool {
    let Some((data, start, end)) = parent_map.as_shared_slice() else {
        return parent_map.mutate_entries_unique(|raw| {
            execute_all_leaf_entries_in_place(ctx, object_type, raw, collected, hints, path)
        });
    };
    let active = &data[start..end];
    let mut out = Vec::with_capacity(collected.len());
    let mut bubbled = false;
    for (idx, cf) in collected.iter().enumerate() {
        if let Some(rel_pos) = find_entry_with_hint_ro(active, idx, cf.field_name, hints) {
            let mut val = active[rel_pos].1.clone();
            if !is_valid_leaf_fast(cf.leaf_kind, &val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
            {
                bubbled = true;
            }
            if !bubbled {
                let key = if cf.is_aliased {
                    cf.response_name.to_owned()
                } else {
                    active[rel_pos].0.clone()
                };
                out.push((key, val));
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                out.push((cf.response_name.to_owned(), Value::Null));
            }
        }
    }
    if !bubbled {
        *parent_map = OrderedMap::from_unique_entries(out);
    }
    bubbled
}

#[inline]
pub(in crate::executor) fn take_spare_key(
    spare_slice: &mut [(String, Value)],
    response_name: &str,
) -> String {
    let need = response_name.len();
    for (k, _) in spare_slice {
        if k.capacity() >= need && !k.is_empty() {
            let mut reused = std::mem::take(k);
            reused.clear();
            reused.push_str(response_name);
            return reused;
        }
    }
    response_name.to_owned()
}

#[cold]
#[inline(never)]
pub(in crate::executor) fn finish_unique_shared_missing_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    active: &mut [(String, Value)],
    missing_idx: usize,
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
    mut bubbled: bool,
) -> Option<OrderedMap<String, Value>> {
    let n = collected.len();
    let mut out = if bubbled {
        Vec::new()
    } else {
        let mut v = Vec::with_capacity(n);
        for entry in &mut active[..missing_idx] {
            v.push(std::mem::replace(entry, (String::new(), Value::Null)));
        }
        v
    };

    let cf_missing = &collected[missing_idx];
    if cf_missing.non_null {
        push_non_null_error_for_field(ctx, object_type, cf_missing, path);
        bubbled = true;
    }
    if !bubbled {
        out.push((String::new(), Value::Null));
    }

    let mut rem_start = missing_idx;
    for cf in &collected[missing_idx + 1..] {
        if let Some(rel) = active[rem_start..]
            .iter()
            .position(|(k, _)| fast_str_eq(k, cf.field_name))
        {
            let pos = rem_start + rel;
            let (mut k, mut v) = std::mem::replace(&mut active[pos], (String::new(), Value::Null));
            if pos != rem_start {
                active.swap(rem_start, pos);
            }
            rem_start += 1;
            if !is_valid_leaf_fast(cf.leaf_kind, &v)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut v)
            {
                bubbled = true;
            }
            if !bubbled {
                if cf.is_aliased {
                    k.clear();
                    k.push_str(cf.response_name);
                }
                out.push((k, v));
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                out.push((String::new(), Value::Null));
            }
        }
    }

    if bubbled {
        return None;
    }
    for (entry, cf) in out[missing_idx..].iter_mut().zip(&collected[missing_idx..]) {
        if entry.0.is_empty() {
            entry.0 = take_spare_key(&mut active[rem_start..], cf.response_name);
        }
    }
    Some(OrderedMap::from_unique_entries(out))
}

#[cold]
#[inline(never)]
pub(in crate::executor) fn execute_all_leaf_unique_shared_grow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    active: &mut [(String, Value)],
    collected: &[CollectedField<'a>],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Option<OrderedMap<String, Value>> {
    let n = collected.len();
    let mut out = Vec::with_capacity(n);
    let mut bubbled = false;
    let mut any_missing = false;
    let mut rem_start = 0usize;

    for cf in collected {
        if let Some(rel) = active[rem_start..]
            .iter()
            .position(|(k, _)| fast_str_eq(k, cf.field_name))
        {
            let pos = rem_start + rel;
            let (mut k, mut v) = std::mem::replace(&mut active[pos], (String::new(), Value::Null));
            if pos != rem_start {
                active.swap(rem_start, pos);
            }
            rem_start += 1;
            if !is_valid_leaf_fast(cf.leaf_kind, &v)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut v)
            {
                bubbled = true;
            }
            if !bubbled {
                if cf.is_aliased {
                    k.clear();
                    k.push_str(cf.response_name);
                }
                out.push((k, v));
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                bubbled = true;
            }
            if !bubbled {
                any_missing = true;
                out.push((String::new(), Value::Null));
            }
        }
    }

    if bubbled {
        return None;
    }
    if any_missing {
        for (entry, cf) in out.iter_mut().zip(collected) {
            if entry.0.is_empty() {
                entry.0 = take_spare_key(&mut active[rem_start..], cf.response_name);
            }
        }
    }
    Some(OrderedMap::from_unique_entries(out))
}

/// Complete all-leaf default fields directly on `parent_map`, using in-place
/// compaction for uniquely-owned maps (`Linear` or uniquely-owned `SharedSlice`)
/// and zero-allocation, zero-refcount-churn slicing/projection for shared maps.
#[inline]
#[expect(clippy::cast_possible_truncation, clippy::too_many_lines)]
pub(in crate::executor) fn execute_all_leaf_map_in_place<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &mut OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    any_alias: bool,
) -> bool {
    match parent_map.leaf_access_mut() {
        crate::map::LeafMapAccess::ReadOnlyShared { data, start, end } => {
            match plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias) {
                SharedLeafPlan::Narrow {
                    start: new_start,
                    end: new_end,
                } => {
                    parent_map.narrow_shared_slice(new_start, new_end);
                    false
                }
                SharedLeafPlan::Project { indices, len } => {
                    parent_map.convert_shared_to_projected(indices, len);
                    false
                }
                SharedLeafPlan::Empty => {
                    *parent_map = OrderedMap::new();
                    false
                }
                SharedLeafPlan::Fallback => execute_all_leaf_shared_slow(
                    ctx,
                    object_type,
                    parent_map,
                    collected,
                    hints,
                    path,
                ),
            }
        }
        crate::map::LeafMapAccess::Owned(raw) => {
            if raw.len() <= crate::map::INDEX_THRESHOLD
                && collected.len() <= crate::map::INDEX_THRESHOLD
            {
                return execute_all_leaf_entries_in_place(
                    ctx,
                    object_type,
                    raw,
                    collected,
                    hints,
                    path,
                );
            }
            parent_map.mutate_entries_unique(|raw| {
                execute_all_leaf_entries_in_place(ctx, object_type, raw, collected, hints, path)
            })
        }
        crate::map::LeafMapAccess::UniqueShared { slice, start, end } => {
            let active = &mut slice[start as usize..*end as usize];
            let n = collected.len();
            if n <= active.len() {
                let mut bubbled = false;
                let mut replaced: Option<Option<OrderedMap<String, Value>>> = None;
                for (idx, cf) in collected.iter().enumerate() {
                    if let Some(pos) = find_entry_with_hint(active, idx, cf.field_name, hints) {
                        if pos != idx {
                            active.swap(idx, pos);
                        }
                        if cf.is_aliased {
                            active[idx].0.clear();
                            active[idx].0.push_str(cf.response_name);
                        }
                        if !is_valid_leaf_fast(cf.leaf_kind, &active[idx].1)
                            && finish_leaf_slow(ctx, object_type, cf, path, &mut active[idx].1)
                        {
                            bubbled = true;
                        }
                    } else {
                        replaced = Some(finish_unique_shared_missing_slow(
                            ctx,
                            object_type,
                            active,
                            idx,
                            collected,
                            path,
                            bubbled,
                        ));
                        break;
                    }
                }
                if let Some(maybe_map) = replaced {
                    if let Some(map) = maybe_map {
                        *parent_map = map;
                        return false;
                    }
                    return true;
                }
                if !bubbled {
                    for entry in &mut active[n..] {
                        entry.0 = String::new();
                        entry.1 = Value::Null;
                    }
                    *end = start + n as u32;
                }
                return bubbled;
            }
            match execute_all_leaf_unique_shared_grow(ctx, object_type, active, collected, path) {
                Some(map) => {
                    *parent_map = map;
                    false
                }
                None => true,
            }
        }
        crate::map::LeafMapAccess::Other => parent_map.mutate_entries_unique(|raw| {
            execute_all_leaf_entries_in_place(ctx, object_type, raw, collected, hints, path)
        }),
    }
}

/// Fire `on_field_start` / `on_field_end` callbacks synchronously for a
/// validated default leaf field without cloning the field value or allocating
/// an output map.
#[inline]
pub(in crate::executor) fn fire_leaf_field_callbacks<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    cf: &CollectedField<'a>,
    val: &Value,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) {
    let field_def = cf.field_def.expect("AllDefault guarantees field_def");
    path.with_field(cf.response_name, |field_path| {
        let p = field_path.as_cow();
        let mut inst_ctx = FieldInstrumentationContext {
            execution_id: ctx.execution_id,
            parent_type: object_type,
            field_def,
            response_name: cf.response_name,
            path: p.as_ref(),
            has_custom_resolver: false,
            data: ctx.data,
            local_context: local,
            extensions: ctx.extensions,
            request_state: None,
        };
        let inst_states = InstStates::start(
            ctx.instrumentations,
            ctx.field_cb_mask,
            ctx.request_states,
            &mut inst_ctx,
        );
        inst_states.end(
            ctx.instrumentations,
            ctx.field_cb_mask,
            ctx.request_states,
            &mut inst_ctx,
            Ok(val),
        );
    });
}

/// Zero-copy all-leaf fast path for owned `SharedSlice` maps when field
/// callbacks (`on_field_start` / `on_field_end`) are active: validates the
/// slice, fires callbacks in selection order against the backing values, and
/// narrows/projects the map in place without allocating.
#[inline]
pub(in crate::executor) fn try_execute_all_leaf_shared_owned_with_callbacks<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> Result<Value, OrderedMap<String, Value>> {
    let any_alias = collected.iter().any(|cf| cf.is_aliased);
    let plan = match parent_map.as_shared_slice() {
        Some((data, start, end)) => {
            let plan =
                plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias);
            match plan {
                SharedLeafPlan::Narrow {
                    start: new_start,
                    end: _,
                } => {
                    for (i, cf) in collected.iter().enumerate() {
                        fire_leaf_field_callbacks(
                            ctx,
                            object_type,
                            cf,
                            &data[new_start as usize + i].1,
                            path,
                            local,
                        );
                    }
                }
                SharedLeafPlan::Project { indices, len: _ } => {
                    for (i, cf) in collected.iter().enumerate() {
                        fire_leaf_field_callbacks(
                            ctx,
                            object_type,
                            cf,
                            &data[indices[i] as usize].1,
                            path,
                            local,
                        );
                    }
                }
                SharedLeafPlan::Empty | SharedLeafPlan::Fallback => {}
            }
            plan
        }
        None => SharedLeafPlan::Fallback,
    };
    match plan {
        SharedLeafPlan::Narrow {
            start: new_start,
            end: new_end,
        } => {
            parent_map.narrow_shared_slice(new_start, new_end);
            Ok(Value::Object(parent_map))
        }
        SharedLeafPlan::Project { indices, len } => {
            parent_map.convert_shared_to_projected(indices, len);
            Ok(Value::Object(parent_map))
        }
        SharedLeafPlan::Empty => Ok(Value::empty_object()),
        SharedLeafPlan::Fallback => Err(parent_map),
    }
}

/// Zero-copy all-leaf fast path for borrowed `SharedSlice` maps when field
/// callbacks (`on_field_start` / `on_field_end`) are active.
#[inline]
pub(in crate::executor) fn try_execute_all_leaf_shared_borrowed_with_callbacks<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> Option<Value> {
    let (data, start, end) = parent_map.as_shared_slice()?;
    let any_alias = collected.iter().any(|cf| cf.is_aliased);
    match plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias) {
        SharedLeafPlan::Narrow {
            start: new_start,
            end: new_end,
        } => {
            for (i, cf) in collected.iter().enumerate() {
                fire_leaf_field_callbacks(
                    ctx,
                    object_type,
                    cf,
                    &data[new_start as usize + i].1,
                    path,
                    local,
                );
            }
            Some(Value::Object(OrderedMap::from_shared_slice(
                Arc::clone(data),
                new_start,
                new_end,
            )))
        }
        SharedLeafPlan::Project { indices, len } => {
            for (i, cf) in collected.iter().enumerate() {
                fire_leaf_field_callbacks(
                    ctx,
                    object_type,
                    cf,
                    &data[indices[i] as usize].1,
                    path,
                    local,
                );
            }
            Some(Value::Object(OrderedMap::from_projected(
                Arc::clone(data),
                indices,
                len,
            )))
        }
        SharedLeafPlan::Empty => Some(Value::empty_object()),
        SharedLeafPlan::Fallback => None,
    }
}

pub(in crate::executor) fn execute_all_leaf_fields_owned<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    mut parent_map: OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let any_alias = collected.iter().any(|cf| cf.is_aliased);
    if execute_all_leaf_map_in_place(
        ctx,
        object_type,
        &mut parent_map,
        collected,
        hints,
        path,
        any_alias,
    ) {
        return Err(NullBubble);
    }
    Ok(Value::Object(parent_map))
}

/// Complete all-leaf default fields from a borrowed [`OrderedMap`], returning a
/// zero-copy `SharedSlice` or `Projected` view (single `Arc::clone`, zero heap
/// allocations) whenever `parent_map` is a `SharedSlice` and all selected fields
/// are unaliased valid leaves.
#[inline]
pub(in crate::executor) fn execute_all_leaf_fields_borrowed<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_map: &OrderedMap<String, Value>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    any_alias: bool,
) -> Result<Value, NullBubble> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        shared_keys,
        ..
    } = exec;
    if let Some((data, start, end)) = parent_map.as_shared_slice() {
        match plan_all_leaf_shared(&data[start..end], start, end, collected, hints, any_alias) {
            SharedLeafPlan::Narrow {
                start: new_start,
                end: new_end,
            } => {
                return Ok(Value::Object(OrderedMap::from_shared_slice(
                    Arc::clone(data),
                    new_start,
                    new_end,
                )));
            }
            SharedLeafPlan::Project { indices, len } => {
                return Ok(Value::Object(OrderedMap::from_projected(
                    Arc::clone(data),
                    indices,
                    len,
                )));
            }
            SharedLeafPlan::Empty => return Ok(Value::empty_object()),
            SharedLeafPlan::Fallback => {}
        }
    }
    execute_all_leaf_borrowed_slow(
        ctx,
        object_type,
        parent_map,
        collected,
        shared_keys,
        hints,
        path,
    )
}

#[inline(never)]
pub(in crate::executor) fn execute_all_leaf_borrowed_slow<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut out = ObjectBuilder::new(collected, shared_keys);
    for (idx, cf) in collected.iter().enumerate() {
        let entry_val = if let Some(slice) = active {
            find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
        } else {
            parent_map.get_str(cf.field_name)
        };
        if let Some(raw_val) = entry_val {
            if is_valid_leaf_fast(cf.leaf_kind, raw_val) {
                if out.is_building() {
                    out.push_value(cf.response_name, raw_val.clone());
                }
            } else {
                let mut val = raw_val.clone();
                if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                    out.bubble();
                }
                out.push_value(cf.response_name, val);
            }
        } else {
            if cf.non_null {
                push_non_null_error_for_field(ctx, object_type, cf, path);
                out.bubble();
            }
            out.push_value(cf.response_name, Value::Null);
        }
    }
    out.into_result()
}

/// Access to a [`TypedObject`] after checking `Arc::get_mut` once: moves
/// fields out when uniquely owned, otherwise borrows.
pub(in crate::executor) enum TypedAccess<'a> {
    Unique(&'a mut dyn TypedObject),
    Shared(&'a dyn TypedObject),
}

impl TypedAccess<'_> {
    #[inline]
    pub(in crate::executor) fn read(&mut self, field_name: &str) -> Value {
        match self {
            Self::Unique(obj) => obj.take_field(field_name).unwrap_or(Value::Null),
            Self::Shared(obj) => obj
                .field(field_name)
                .map_or(Value::Null, ObjectField::into_value),
        }
    }

    /// Read a nested (non-leaf) field as a [`ValueInput`]: moves it out when
    /// uniquely owned, otherwise borrows it from the shared object instead of
    /// deep-cloning the whole subtree.
    #[inline]
    pub(in crate::executor) fn read_input(&mut self, field_name: &str) -> ValueInput<'_> {
        match self {
            Self::Unique(obj) => {
                ValueInput::Owned(obj.take_field(field_name).unwrap_or(Value::Null))
            }
            Self::Shared(obj) => typed_default_field(*obj, field_name),
        }
    }
}

/// Fast path for owned [`Value::Typed`] objects whose collected fields are all
/// unique, argument-free, default-resolved leaves. Moves field values out via
/// `take_field` when the executor owns the sole `Arc` reference.
pub(in crate::executor) fn execute_all_leaf_fields_typed<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_arc: &mut Arc<dyn TypedObject>,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    path: &mut ExecPath<'_, '_, 'a>,
) -> Result<Value, NullBubble> {
    let mut raw = ObjectBuilder::new(collected, shared_keys);
    let unique = Arc::get_mut(parent_arc);

    if let Some(obj) = unique {
        for cf in collected {
            match obj.take_field(cf.field_name) {
                Some(mut val) => {
                    if !is_valid_leaf_fast(cf.leaf_kind, &val)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
                    {
                        raw.bubble();
                    }
                    raw.push_value(cf.response_name, val);
                }
                None => {
                    if cf.non_null {
                        push_non_null_error_for_field(ctx, object_type, cf, path);
                        raw.bubble();
                    } else {
                        raw.push_value(cf.response_name, Value::Null);
                    }
                }
            }
        }
    } else {
        for cf in collected {
            match parent_arc.field(cf.field_name) {
                Some(field) => {
                    let mut val = field.into_value();
                    if !is_valid_leaf_fast(cf.leaf_kind, &val)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut val)
                    {
                        raw.bubble();
                    }
                    raw.push_value(cf.response_name, val);
                }
                None => {
                    if cf.non_null {
                        push_non_null_error_for_field(ctx, object_type, cf, path);
                        raw.bubble();
                    } else {
                        raw.push_value(cf.response_name, Value::Null);
                    }
                }
            }
        }
    }

    raw.into_result()
}

#[inline(never)]
pub(in crate::executor) fn typed_default_field<'p>(
    obj: &'p dyn TypedObject,
    field_name: &str,
) -> ValueInput<'p> {
    match obj.field(field_name) {
        None | Some(ObjectField::Null) => ValueInput::Borrowed(&NULL_VALUE),
        Some(ObjectField::Value(v)) => ValueInput::Borrowed(v),
        Some(other) => ValueInput::Owned(other.into_value()),
    }
}

#[cfg(test)]
mod shared_leaf_callback_tests {
    use std::sync::{Arc, Mutex};

    use crate::error::{GraphQLError, PathSegment};
    use crate::instrumentation::{
        FieldInstrumentationContext, Instrumentation, InstrumentationPhases,
    };
    use crate::map::OrderedMap;
    use crate::{ExecutionRequest, FieldTimingInstrumentation, SchemaBuilder, Value, execute};

    struct RecordCallbacks(Arc<Mutex<Vec<(String, String, String)>>>);

    impl Instrumentation for RecordCallbacks {
        fn phases(&self) -> InstrumentationPhases {
            InstrumentationPhases::FIELD
        }

        fn on_field_end(
            &self,
            ctx: &FieldInstrumentationContext<'_>,
            _state: Option<Box<dyn std::any::Any + Send>>,
            result: Result<&Value, &GraphQLError>,
        ) {
            let path = ctx
                .path
                .iter()
                .map(|s| match s {
                    PathSegment::Field(f) => f.clone(),
                    PathSegment::Index(i) => i.to_string(),
                })
                .collect::<Vec<_>>()
                .join(".");
            let val = match result {
                Ok(v) => v.to_json_string(),
                Err(e) => format!("ERR:{}", e.message),
            };
            self.0
                .lock()
                .unwrap()
                .push((path, ctx.field_def.name.clone(), val));
        }
    }

    #[tokio::test]
    async fn shared_slice_all_leaf_callbacks_cover_narrow_project_and_fallbacks() {
        let item0: Arc<[(String, Value)]> = Arc::from([
            ("a".to_owned(), Value::Int(1)),
            ("b".to_owned(), Value::from("x")),
            ("c".to_owned(), Value::Boolean(true)),
        ]);
        let item1: Arc<[(String, Value)]> = Arc::from([
            ("a".to_owned(), Value::Int(2)),
            ("b".to_owned(), Value::from("y")),
            ("c".to_owned(), Value::Boolean(false)),
        ]);
        let list_items = vec![
            Value::Object(OrderedMap::from_shared_slice(Arc::clone(&item0), 0, 3)),
            Value::Object(OrderedMap::from_shared_slice(Arc::clone(&item1), 0, 3)),
        ];
        let items_arc = Arc::new(list_items);

        let schema = SchemaBuilder::new()
            .add_sdl(
                r"
                type Query { items: [Item!]! }
                type Item { a: Int! b: String! c: Boolean! }
                ",
            )
            .sync_resolver("Query", "items", move |_| {
                Ok(Value::List((*items_arc).clone()))
            })
            .build()
            .unwrap();

        // 1. Contiguous narrow (`b c`) + FieldTimingInstrumentation
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let timing = Arc::new(FieldTimingInstrumentation::new(false));
        let req = ExecutionRequest::new("{ items { b c } }")
            .instrumentation(Arc::new(RecordCallbacks(Arc::clone(&recorded))))
            .instrumentation(Arc::clone(&timing) as Arc<dyn Instrumentation>);
        let resp = execute(&schema, req).await;
        assert_eq!(resp.errors.len(), 0, "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"b":"x","c":true},{"b":"y","c":false}]}}"#
        );
        let events = recorded.lock().unwrap().clone();
        assert_eq!(
            events,
            vec![
                (
                    "items".into(),
                    "items".into(),
                    r#"[{"a":1,"b":"x","c":true},{"a":2,"b":"y","c":false}]"#.into(),
                ),
                ("items.0.b".into(), "b".into(), "\"x\"".into()),
                ("items.0.c".into(), "c".into(), "true".into()),
                ("items.1.b".into(), "b".into(), "\"y\"".into()),
                ("items.1.c".into(), "c".into(), "false".into()),
            ]
        );
        assert_eq!(timing.timings().len(), 5);

        // 2. Non-contiguous projection (`c a`)
        recorded.lock().unwrap().clear();
        let req = ExecutionRequest::new("{ items { c a } }")
            .instrumentation(Arc::new(RecordCallbacks(Arc::clone(&recorded))));
        let resp = execute(&schema, req).await;
        assert_eq!(resp.errors.len(), 0, "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"c":true,"a":1},{"c":false,"a":2}]}}"#
        );
        assert_eq!(recorded.lock().unwrap().len(), 5);

        // 3. Aliased fallback (`first: a`)
        recorded.lock().unwrap().clear();
        let req = ExecutionRequest::new("{ items { first: a } }")
            .instrumentation(Arc::new(RecordCallbacks(Arc::clone(&recorded))));
        let resp = execute(&schema, req).await;
        assert_eq!(resp.errors.len(), 0, "errors: {:?}", resp.errors);
        assert_eq!(
            resp.to_json_string(),
            r#"{"data":{"items":[{"first":1},{"first":2}]}}"#
        );
        let events = recorded.lock().unwrap().clone();
        assert_eq!(events[1].0, "items.0.first");
        assert_eq!(events[1].1, "a");
    }
}
