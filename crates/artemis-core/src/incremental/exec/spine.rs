//! Spine traversal and value completion for selections containing `@defer` or `@stream`.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use artemis_parser as ast;

use crate::coerce::coerce_argument_values;
use crate::dispatch::JoinAll;
use crate::error::{GraphQLError, PathSegment};
use crate::executor::{
    CompiledItemPlan, ExecCtx, FieldOutcome, InstStates, NullBubble, StepResult,
    complete_stream_items_step, delegate_complete_value, delegate_complete_value_step,
    delegate_field_step, push_non_null_error,
};
use crate::incremental::__private::FastPath;
use crate::incremental::list_stream::{ItemStream, ListStreamFuture};
use crate::incremental::plan::{
    CollectEnv, DeferMap, DeferSet, FieldGroup, GroupedFields, Usage, active_stream, build_plan,
    collect_tagged, directive_label,
};
use crate::instrumentation::{
    FieldInstrumentationContext, FieldLayerStep, FieldWrapContext, run_field_layer_root,
};
use crate::local_context::{LocalContext, LocalContextTree, ResolvedListBuilder, ResolvedValue};
use crate::map::OrderedMap;
use crate::resolver::{BoxFuture, ResolveContext, ResolveStep};
use crate::types::{FieldDef, ObjectType, TypeDef, TypeRef};
use crate::value::Value;

use super::handoff::StreamSource;
use super::stream_batch::{SplitListResult, next_item, split_sync_list};
use super::{
    FragmentRecord, GroupRecord, NewRecord, ParentValue, StreamRecord, Unit, null_or_bubble,
    with_field, with_index,
};

impl<'a> Unit<'a> {
    fn collect_env(&self) -> CollectEnv<'a, 'a> {
        CollectEnv {
            schema: self.op.schema,
            source: self.op.source,
            fragments: self.op.fragments,
            variables: self.op.variables,
            operation: self.op.operation,
            general: self.op.general,
        }
    }

    /// `true` if the general executor can run this response key whole: no
    /// node's subtree has an active directive, no node streams, and every
    /// node is deferred the same way (so its subfields would all land in the
    /// current unit). Introspection fields are always delegated
    /// (`@defer`/`@stream` inside them are ignored).
    fn delegable(&self, group: &FieldGroup<'a>) -> bool {
        let first = &group[0];
        if first.node.name.as_str().starts_with("__") {
            return true;
        }
        let analysis = self.op.analysis;
        group.iter().all(|d| {
            !analysis.subtree_active(d.node)
                && active_stream(d.node, self.op.variables).is_none()
                && same_tag(d.tag.as_ref(), first.tag.as_ref())
        })
    }

    /// `true` if the items of this list field need the incremental executor.
    fn items_need_spine(&self, group: &FieldGroup<'a>) -> bool {
        let first = &group[0];
        group.iter().any(|d| {
            self.op.analysis.subtree_active(d.node) || !same_tag(d.tag.as_ref(), first.tag.as_ref())
        })
    }
}

pub(super) fn same_tag(a: Option<&Usage>, b: Option<&Usage>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        _ => false,
    }
}

/// Shared object-level execution context along the incremental spine.
#[derive(Clone, Copy)]
pub(super) struct SpineObjectCtx<'x, 'a> {
    pub(super) u: &'x Unit<'a>,
    pub(super) object_type: &'a ObjectType,
    pub(super) path: &'x [PathSegment],
    pub(super) local: &'x LocalContext,
}

/// Shared field-level completion context along the incremental spine.
#[derive(Clone, Copy)]
pub(super) struct SpineFieldCtx<'x, 'a> {
    pub(super) u: &'x Unit<'a>,
    pub(super) parent_type_name: &'a str,
    pub(super) field_name: &'a str,
    pub(super) group: &'x FieldGroup<'a>,
    pub(super) nodes: &'x [&'a ast::Field],
    pub(super) local: &'x LocalContext,
}

/// Shared field metadata for completing off-spine list items via delegation.
#[derive(Clone, Copy)]
pub(super) struct DelegatedItemsMeta<'x, 'a> {
    pub(super) ctx: &'x ExecCtx<'a>,
    pub(super) item_type: &'a TypeRef,
    pub(super) parent_type_name: &'a str,
    pub(super) field_name: &'a str,
    pub(super) nodes: &'x [&'a ast::Field],
    pub(super) local: &'x LocalContext,
}

fn record_new_usages(
    obj: SpineObjectCtx<'_, '_>,
    new_usages: Vec<Usage>,
    defer_map: &mut DeferMap,
) {
    for usage in new_usages {
        let key = obj.u.op.next_key.fetch_add(1, Ordering::Relaxed);
        let parent = usage.parent.as_ref().and_then(|p| defer_map.get(p));
        obj.u.record(NewRecord::Fragment(FragmentRecord {
            key,
            path: obj.path.to_vec(),
            label: usage.label.clone(),
            parent,
        }));
        defer_map.insert(usage, key);
    }
}

fn record_deferred_groups<'a>(
    obj: SpineObjectCtx<'_, 'a>,
    deferred: Vec<(DeferSet, GroupedFields<'a>)>,
    defer_map: &DeferMap,
    mut make_parent: impl FnMut() -> ParentValue<'a>,
) {
    for (set, fields) in deferred {
        let fragments = if let [only] = set.as_slice() {
            defer_map.get(only).map_or_else(Vec::new, |k| vec![k])
        } else {
            let mut frags: Vec<usize> = set
                .iter()
                .filter_map(|usage| defer_map.get(usage))
                .collect();
            frags.sort_unstable();
            frags
        };
        debug_assert!(
            !fragments.is_empty(),
            "a deferred grouped field set has fragments"
        );
        let has_spine = obj.u.op.general || fields.iter().any(|(_, fg)| !obj.u.delegable(fg));
        let (group_defer_set, group_defer_map) = if has_spine {
            (set, defer_map.clone())
        } else {
            (DeferSet::default(), DeferMap::default())
        };
        obj.u.record(NewRecord::Group(GroupRecord {
            fragments,
            path: obj.path.to_vec(),
            parent_type: obj.object_type,
            parent_value: make_parent(),
            local_context: obj.local.clone(),
            fields,
            defer_set: group_defer_set,
            defer_map: group_defer_map,
        }));
    }
}

/// Collect `inputs` for `object_type` at the operation root (borrowing
/// `root_value` with lifetime `'a`), record deferred fragments and grouped
/// field sets, and execute the current unit's fields synchronously when
/// possible.
pub(super) fn execute_root_selection_step<'x, 'a: 'x>(
    obj: SpineObjectCtx<'x, 'a>,
    root_value: &'a Value,
    inputs: &[(&'a ast::SelectionSet, Option<Usage>)],
    defer_set: &DeferSet,
    mut defer_map: DeferMap,
    serial: bool,
) -> StepResult<'x, Result<OrderedMap<String, Value>, NullBubble>> {
    if obj.u.ctx.is_cancelled() {
        return StepResult::Ready(Err(NullBubble));
    }
    let env = obj.u.collect_env();
    let collected = collect_tagged(&env, obj.object_type, inputs);
    let plan = build_plan(collected.fields, defer_set, obj.u.op.general);
    record_new_usages(obj, collected.new_usages, &mut defer_map);
    record_deferred_groups(obj, plan.deferred, &defer_map, || {
        if obj.u.op.general {
            ParentValue::Shared(Arc::new(root_value.clone()))
        } else {
            obj.u.op.hit(FastPath::BorrowedParent);
            ParentValue::Borrowed(root_value)
        }
    });
    execute_fields_step(obj, root_value, plan.current, defer_set, &defer_map, serial)
}

/// Collect `inputs` for a nested `object_type` owning `value`, sharing `value`
/// via `Arc` only when deferred grouped field sets are created, and executing
/// the current unit's fields without an extra nested `BoxFuture`.
async fn execute_owned_selection<'x, 'a: 'x>(
    obj: SpineObjectCtx<'x, 'a>,
    value: Value,
    inputs: &[(&'a ast::SelectionSet, Option<Usage>)],
    defer_set: &'x DeferSet,
    mut defer_map: DeferMap,
) -> Result<OrderedMap<String, Value>, NullBubble> {
    if obj.u.ctx.is_cancelled() {
        return Err(NullBubble);
    }
    let env = obj.u.collect_env();
    let collected = collect_tagged(&env, obj.object_type, inputs);
    let plan = build_plan(collected.fields, defer_set, obj.u.op.general);
    record_new_usages(obj, collected.new_usages, &mut defer_map);
    if plan.deferred.is_empty() {
        return match execute_fields_step(obj, &value, plan.current, defer_set, &defer_map, false) {
            StepResult::Ready(r) => r,
            StepResult::Pending(fut) => fut.await,
        };
    }
    let shared = Arc::new(value);
    record_deferred_groups(obj, plan.deferred, &defer_map, || {
        ParentValue::Shared(Arc::clone(&shared))
    });
    if plan.current.is_empty() {
        return Ok(OrderedMap::new());
    }
    match execute_fields_step(obj, &shared, plan.current, defer_set, &defer_map, false) {
        StepResult::Ready(r) => r,
        StepResult::Pending(fut) => fut.await,
    }
}

/// Execute grouped fields of one object (concurrently, or serially for a
/// mutation's root fields), completing synchronously without boxing when
/// every field resolves synchronously.
#[allow(clippy::too_many_lines)]
pub(super) fn execute_fields_step<'x, 'a: 'x>(
    obj: SpineObjectCtx<'x, 'a>,
    parent_value: &'x Value,
    fields: GroupedFields<'a>,
    defer_set: &DeferSet,
    defer_map: &DeferMap,
    serial: bool,
) -> StepResult<'x, Result<OrderedMap<String, Value>, NullBubble>> {
    let SpineObjectCtx {
        u,
        object_type,
        path,
        local,
    } = obj;
    if fields.is_empty() {
        return StepResult::Ready(Ok(OrderedMap::new()));
    }
    let mut entries: Vec<(String, Value)> = Vec::with_capacity(fields.len());
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'x, FieldOutcome>> = Vec::new();
    let mut bubbled = false;

    let mut iter = fields.into_iter();
    while let Some((key, group)) = iter.next() {
        if u.ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let step = if u.delegable(&group) {
            if let [only] = group.as_slice() {
                delegate_field_step(
                    &u.ctx,
                    object_type,
                    parent_value,
                    key,
                    std::slice::from_ref(&only.node),
                    path,
                    local,
                )
            } else {
                let nodes: Vec<&'a ast::Field> = group.iter().map(|d| d.node).collect();
                delegate_field_step(&u.ctx, object_type, parent_value, key, &nodes, path, local)
            }
        } else {
            let field_path = with_field(path, key);
            let ds = defer_set.clone();
            let dm = defer_map.clone();
            StepResult::Pending(Box::pin(async move {
                let nodes: Vec<&'a ast::Field> = group.iter().map(|d| d.node).collect();
                spine_field(obj, parent_value, key, &group, &nodes, field_path, (ds, dm)).await
            }))
        };

        match step {
            StepResult::Ready(FieldOutcome::Value(v)) => entries.push((key.to_owned(), v)),
            StepResult::Ready(FieldOutcome::Omit) => {}
            StepResult::Ready(FieldOutcome::NullBubble) => {
                if serial {
                    return StepResult::Ready(Err(NullBubble));
                }
                bubbled = true;
            }
            StepResult::Pending(fut) => {
                if serial {
                    let rest: GroupedFields<'a> = iter.collect();
                    let ds = defer_set.clone();
                    let dm = defer_map.clone();
                    return StepResult::Pending(Box::pin(async move {
                        match fut.await {
                            FieldOutcome::Value(v) => entries.push((key.to_owned(), v)),
                            FieldOutcome::Omit => {}
                            FieldOutcome::NullBubble => return Err(NullBubble),
                        }
                        for (rkey, rgroup) in rest {
                            if u.ctx.is_cancelled() {
                                return Err(NullBubble);
                            }
                            let outcome = if u.delegable(&rgroup) {
                                let step = if let [only] = rgroup.as_slice() {
                                    delegate_field_step(
                                        &u.ctx,
                                        object_type,
                                        parent_value,
                                        rkey,
                                        std::slice::from_ref(&only.node),
                                        path,
                                        local,
                                    )
                                } else {
                                    let nodes: Vec<&'a ast::Field> =
                                        rgroup.iter().map(|d| d.node).collect();
                                    delegate_field_step(
                                        &u.ctx,
                                        object_type,
                                        parent_value,
                                        rkey,
                                        &nodes,
                                        path,
                                        local,
                                    )
                                };
                                match step {
                                    StepResult::Ready(o) => o,
                                    StepResult::Pending(f) => f.await,
                                }
                            } else {
                                let nodes: Vec<&'a ast::Field> =
                                    rgroup.iter().map(|d| d.node).collect();
                                spine_field(
                                    obj,
                                    parent_value,
                                    rkey,
                                    &rgroup,
                                    &nodes,
                                    with_field(path, rkey),
                                    (ds.clone(), dm.clone()),
                                )
                                .await
                            };
                            match outcome {
                                FieldOutcome::Value(v) => entries.push((rkey.to_owned(), v)),
                                FieldOutcome::Omit => {}
                                FieldOutcome::NullBubble => return Err(NullBubble),
                            }
                        }
                        Ok(OrderedMap::from_unique_entries(entries))
                    }));
                }
                pending_slots.push(entries.len());
                entries.push((key.to_owned(), Value::Null));
                pending_futs.push(fut);
            }
        }
    }

    if pending_futs.is_empty() {
        return StepResult::Ready(if bubbled {
            Err(NullBubble)
        } else {
            Ok(OrderedMap::from_unique_entries(entries))
        });
    }

    if u.ctx.is_cancelled() {
        return StepResult::Ready(Err(NullBubble));
    }

    StepResult::Pending(Box::pin(async move {
        let outcomes = JoinAll::new(pending_futs).await;
        let mut omitted: Vec<usize> = Vec::new();
        for (slot, outcome) in pending_slots.into_iter().zip(outcomes) {
            match outcome {
                FieldOutcome::Value(v) => entries[slot].1 = v,
                FieldOutcome::Omit => omitted.push(slot),
                FieldOutcome::NullBubble => bubbled = true,
            }
        }
        if bubbled {
            return Err(NullBubble);
        }
        for slot in omitted.into_iter().rev() {
            entries.remove(slot);
        }
        Ok(OrderedMap::from_unique_entries(entries))
    }))
}

/// A field's resolved value before completion.
enum Resolved {
    Value(ResolvedValue),
    Stream(ItemStream),
}

/// An active `@stream` on a list field.
pub(super) struct StreamUsage {
    pub(super) label: Option<String>,
    pub(super) initial_count: usize,
}

/// graphql-js `getStreamUsage`: the field's active `@stream`, if any.
fn stream_usage(
    u: &Unit<'_>,
    node: &ast::Field,
    field_def: &FieldDef,
    path: &[PathSegment],
) -> Result<Option<StreamUsage>, Box<GraphQLError>> {
    let op = u.op;
    let Some(directive) = node.directives.iter().find(|d| d.name.as_str() == "stream") else {
        return Ok(None);
    };
    if op.operation.operation_type == ast::OperationType::Subscription
        || !matches!(field_def.ty.nullable_type(), TypeRef::List(_))
    {
        return Ok(None);
    }
    let Some(def) = op.schema.directive("stream") else {
        return Ok(None);
    };
    let args = coerce_argument_values(
        op.schema,
        &def.arguments,
        &directive.arguments,
        op.variables,
        op.source,
    )
    .map_err(|mut err| {
        err.path = path.to_vec();
        err
    })?;
    if args.get("if").and_then(Value::as_bool) == Some(false) {
        return Ok(None);
    }
    let count = args
        .get("initialCount")
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let Ok(initial_count) = usize::try_from(count) else {
        let mut err =
            GraphQLError::new("initialCount must be a positive integer").with_path(path.to_vec());
        if let Some(loc) = u.ctx.location(node.span) {
            err = err.with_location(loc);
        }
        return Err(Box::new(err));
    };
    Ok(Some(StreamUsage {
        label: directive_label(directive, op.variables),
        initial_count,
    }))
}

/// Execute a spine field: resolve it here and complete it with the spine.
#[allow(clippy::too_many_lines)]
async fn spine_field<'x, 'a: 'x>(
    obj: SpineObjectCtx<'x, 'a>,
    parent_value: &'x Value,
    key: &'a str,
    group: &FieldGroup<'a>,
    nodes: &[&'a ast::Field],
    path: Vec<PathSegment>,
    (defer_set, defer_map): (DeferSet, DeferMap),
) -> FieldOutcome {
    let SpineObjectCtx {
        u,
        object_type: parent_type,
        local,
        ..
    } = obj;
    let ctx = &u.ctx;
    if ctx.is_cancelled() {
        return FieldOutcome::NullBubble;
    }
    let node = nodes[0];
    let field_name = node.name.as_str();
    let Some(field_def) = ctx.schema.get_object_field_def(parent_type, field_name) else {
        return FieldOutcome::Omit;
    };

    let arguments = if field_def.arguments.is_empty() {
        OrderedMap::new()
    } else {
        match coerce_argument_values(
            ctx.schema,
            &field_def.arguments,
            &node.arguments,
            ctx.variables,
            ctx.source,
        ) {
            Ok(args) => args,
            Err(mut err) => {
                err.path = path;
                if err.locations.is_empty()
                    && let Some(loc) = ctx.location(node.span)
                {
                    err.locations.push(loc);
                }
                ctx.push_error(*err);
                return null_or_bubble(field_def);
            }
        }
    };

    let stream = match stream_usage(u, node, field_def, &path) {
        Ok(stream) => stream,
        Err(err) => {
            ctx.push_error(*err);
            return null_or_bubble(field_def);
        }
    };

    let resolved_resolvers = ctx
        .get_type_resolvers(&parent_type.name)
        .resolve_for_stream(field_name, stream.is_some());
    let custom_resolver = resolved_resolvers.field;
    let list_stream = resolved_resolvers.list_stream;
    let has_custom_resolver = custom_resolver.is_some();
    let use_wrappers = ctx.has_field_wrappers
        && list_stream.is_none()
        && crate::executor::any_wrapper_wraps_field(
            ctx.instrumentations,
            ctx.request_states,
            ctx.field_mask,
            parent_type,
            field_def,
            has_custom_resolver,
            crate::instrumentation::field_depth_of_path(&path),
            parent_value,
        );

    let inst_states = if !ctx.has_field_callbacks || use_wrappers {
        InstStates::None
    } else {
        let mut inst_ctx = FieldInstrumentationContext {
            execution_id: ctx.execution_id,
            parent_type,
            field_def,
            response_name: key,
            path: &path,
            has_custom_resolver,
            data: ctx.data,
            local_context: local,
            extensions: ctx.extensions,
            request_state: None,
        };
        InstStates::start(
            ctx.instrumentations,
            ctx.field_cb_mask,
            ctx.request_states,
            &mut inst_ctx,
        )
    };

    let resolved = {
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: parent_value,
            parent_type,
            field_def,
            field_node: node,
            field_nodes: nodes,
            arguments: &arguments,
            variables: ctx.variables,
            extensions: ctx.extensions,
            path: &path,
            data: ctx.data,
            local_context: local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };
        if let Some(list_stream) = list_stream {
            match list_stream.resolve_stream(rctx) {
                ListStreamFuture::Ready(r) => r.map(Resolved::Stream),
                ListStreamFuture::Pending(fut) => fut.await.map(Resolved::Stream),
            }
        } else if use_wrappers {
            let wrap_ctx = FieldWrapContext {
                execution_id: ctx.execution_id,
                response_name: key,
                has_custom_resolver,
                resolve: rctx,
                extensions: ctx.extensions,
                request_resolvers: ctx.request_resolvers,
                request_state: None,
            };
            let mut base = crate::executor::WrappedFieldBase {
                field_name,
                is_introspection: false,
                resolver: custom_resolver,
                root_field_local: None,
            };
            let location = ctx.location(node.span);
            let res = match run_field_layer_root(
                ctx.instrumentations,
                ctx.request_states,
                ctx.field_mask,
                ctx.field_cb_mask,
                location,
                wrap_ctx,
                &mut base,
            ) {
                FieldLayerStep::Ready(res) => res,
                FieldLayerStep::Pending { fut, deferred } => {
                    let res = fut.await;
                    if let Some(deferred) = deferred {
                        deferred.finish(
                            ctx.instrumentations,
                            ctx.request_states,
                            ctx.field_cb_mask,
                            location,
                            ctx.execution_id,
                            parent_type,
                            field_def,
                            key,
                            has_custom_resolver,
                            &path,
                            ctx.data,
                            local,
                            ctx.extensions,
                            &res,
                        );
                    }
                    res
                }
            };
            res.map(Resolved::Value)
        } else if let Some(resolver) = custom_resolver {
            match resolver.resolve(rctx).into_step() {
                ResolveStep::Ready(r) => r.map(Resolved::Value),
                ResolveStep::Pending(fut) => fut.await.map(Resolved::Value),
            }
        } else {
            Ok(Resolved::Value(ResolvedValue::new(match parent_value {
                Value::Object(map) => map.get(field_name).cloned().unwrap_or(Value::Null),
                Value::Typed(obj) => obj
                    .field(field_name)
                    .map_or(Value::Null, crate::value::ObjectField::into_value),
                _ => Value::Null,
            })))
        }
    };

    let resolved = match resolved {
        Ok(resolved) => {
            if !matches!(inst_states, InstStates::None) {
                let value = match &resolved {
                    Resolved::Value(v) => &v.value,
                    Resolved::Stream(_) => &Value::Null,
                };
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name: key,
                    path: &path,
                    has_custom_resolver,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Ok(value),
                );
            }
            resolved
        }
        Err(field_err) => {
            let err = u.located(field_err, node, path);
            if !matches!(inst_states, InstStates::None) {
                let mut inst_ctx = FieldInstrumentationContext {
                    execution_id: ctx.execution_id,
                    parent_type,
                    field_def,
                    response_name: key,
                    path: &err.path,
                    has_custom_resolver,
                    data: ctx.data,
                    local_context: local,
                    extensions: ctx.extensions,
                    request_state: None,
                };
                inst_states.end(
                    ctx.instrumentations,
                    ctx.field_cb_mask,
                    ctx.request_states,
                    &mut inst_ctx,
                    Err(&err),
                );
            }
            ctx.push_error(err);
            return null_or_bubble(field_def);
        }
    };

    if ctx.is_cancelled() {
        return FieldOutcome::NullBubble;
    }

    let field = SpineFieldCtx {
        u,
        parent_type_name: &parent_type.name,
        field_name: &field_def.name,
        group,
        nodes,
        local,
    };
    match complete(
        field,
        &field_def.ty,
        path,
        resolved,
        stream,
        (defer_set, defer_map),
    )
    .await
    {
        Ok(v) => FieldOutcome::Value(v),
        Err(NullBubble) => FieldOutcome::NullBubble,
    }
}

/// `CompleteValue` on the spine.
fn complete<'x, 'a: 'x>(
    field: SpineFieldCtx<'x, 'a>,
    ty: &'a TypeRef,
    path: Vec<PathSegment>,
    resolved: Resolved,
    stream: Option<StreamUsage>,
    defer: (DeferSet, DeferMap),
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    Box::pin(async move {
        if field.u.ctx.is_cancelled() {
            return Err(NullBubble);
        }
        let is_null = matches!(resolved, Resolved::Value(ref rv) if rv.value.is_null());
        if let TypeRef::NonNull(inner) = ty {
            if is_null {
                push_non_null_error(
                    &field.u.ctx,
                    field.parent_type_name,
                    field.field_name,
                    field.nodes[0].span,
                    path,
                );
                return Err(NullBubble);
            }
            return complete_non_null(field, inner, path, resolved, stream, defer).await;
        }
        if is_null {
            return Ok(Value::Null);
        }
        Ok(complete_non_null(field, ty, path, resolved, stream, defer)
            .await
            .unwrap_or(Value::Null))
    })
}

#[allow(clippy::too_many_lines)]
fn complete_non_null<'x, 'a: 'x>(
    field: SpineFieldCtx<'x, 'a>,
    ty: &'a TypeRef,
    path: Vec<PathSegment>,
    resolved: Resolved,
    stream: Option<StreamUsage>,
    defer: (DeferSet, DeferMap),
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    Box::pin(async move {
        let SpineFieldCtx {
            u,
            parent_type_name,
            field_name,
            group,
            nodes,
            local,
        } = field;
        let ctx = &u.ctx;
        match ty {
            TypeRef::NonNull(inner) => {
                complete_non_null(field, inner, path, resolved, stream, defer).await
            }
            TypeRef::List(inner) => {
                complete_list(field, inner, path, resolved, stream, defer).await
            }
            TypeRef::Named(type_name) => {
                let Resolved::Value(ResolvedValue {
                    value,
                    local_updates: local_tree,
                }) = resolved
                else {
                    return Ok(Value::Null);
                };
                match ctx.schema.type_def(type_name) {
                    Some(TypeDef::Object(obj)) => {
                        let owned_local = local_tree.map(|t| t.split_for_value(local).0);
                        let child_local = owned_local.as_ref().unwrap_or(local);
                        complete_object(u, obj, value, group, path, child_local, defer).await
                    }
                    Some(TypeDef::Interface(_) | TypeDef::Union(_)) => {
                        let obj = {
                            let Some(concrete_name) = ctx.resolve_abstract_type(type_name, &value)
                            else {
                                let mut err = GraphQLError::new(format!(
                                    "Abstract type \"{type_name}\" must resolve to an Object type at runtime for field \"{parent_type_name}.{field_name}\"."
                                ))
                                .with_path(path);
                                if let Some(loc) = ctx.location(nodes[0].span) {
                                    err = err.with_location(loc);
                                }
                                ctx.push_error(err);
                                return Err(NullBubble);
                            };
                            if !ctx.schema.is_possible_type(type_name, &concrete_name) {
                                let mut err = GraphQLError::new(format!(
                                    "Runtime Object type \"{concrete_name}\" is not a possible type for \"{type_name}\"."
                                ))
                                .with_path(path);
                                if let Some(loc) = ctx.location(nodes[0].span) {
                                    err = err.with_location(loc);
                                }
                                ctx.push_error(err);
                                return Err(NullBubble);
                            }
                            let Some(obj) = ctx
                                .schema
                                .type_def(&concrete_name)
                                .and_then(TypeDef::as_object)
                            else {
                                return Ok(Value::Null);
                            };
                            obj
                        };
                        let owned_local = local_tree.map(|t| t.split_for_value(local).0);
                        let child_local = owned_local.as_ref().unwrap_or(local);
                        complete_object(u, obj, value, group, path, child_local, defer).await
                    }
                    Some(TypeDef::Scalar(_) | TypeDef::Enum(_)) => {
                        delegate_complete_value(
                            ctx,
                            ty,
                            parent_type_name,
                            field_name,
                            nodes,
                            &path,
                            local,
                            local_tree,
                            value,
                        )
                        .await
                    }
                    Some(TypeDef::InputObject(_)) | None => Ok(Value::Null),
                }
            }
        }
    })
}

/// Complete an object value: collect its subfields (with their deferral)
/// and execute those of the current unit.
fn complete_object<'x, 'a: 'x>(
    u: &'x Unit<'a>,
    object_type: &'a ObjectType,
    value: Value,
    group: &'x FieldGroup<'a>,
    path: Vec<PathSegment>,
    local: &'x LocalContext,
    (defer_set, defer_map): (DeferSet, DeferMap),
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    let inputs: Vec<(&'a ast::SelectionSet, Option<Usage>)> = group
        .iter()
        .filter_map(|d| d.node.selection_set.as_ref().map(|ss| (ss, d.tag.clone())))
        .collect();
    Box::pin(async move {
        let obj = SpineObjectCtx {
            u,
            object_type,
            path: &path,
            local,
        };
        execute_owned_selection(obj, value, &inputs, &defer_set, defer_map)
            .await
            .map(Value::Object)
    })
}

/// Complete one list item, on the spine or delegated.
pub(super) fn complete_item<'x, 'a: 'x>(
    field: SpineFieldCtx<'x, 'a>,
    item_type: &'a TypeRef,
    spine: bool,
    path: Vec<PathSegment>,
    item: ResolvedValue,
    defer: (DeferSet, DeferMap),
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    if spine {
        complete(field, item_type, path, Resolved::Value(item), None, defer)
    } else {
        Box::pin(async move {
            delegate_complete_value(
                &field.u.ctx,
                item_type,
                field.parent_type_name,
                field.field_name,
                field.nodes,
                &path,
                field.local,
                item.local_updates,
                item.value,
            )
            .await
        })
    }
}

/// Complete list items whose subtrees are off the spine the way `execute`
/// completes a list: each item as far as it goes without waiting, in order,
/// then the suspended ones together (so errors are raised in the same order
/// as `execute`'s).
pub(super) async fn complete_delegated_items<'x, 'a: 'x>(
    meta: DelegatedItemsMeta<'x, 'a>,
    paths: &'x [Vec<PathSegment>],
    mut item_locals: Option<Vec<Option<LocalContextTree>>>,
    items: Vec<Value>,
) -> Vec<Result<Value, NullBubble>> {
    let DelegatedItemsMeta {
        ctx,
        item_type,
        parent_type_name,
        field_name,
        nodes,
        local,
    } = meta;
    let mut results: Vec<Result<Value, NullBubble>> = Vec::with_capacity(items.len());
    let mut pending_slots: Vec<usize> = Vec::new();
    let mut pending_futs: Vec<BoxFuture<'x, Result<Value, NullBubble>>> = Vec::new();
    for (i, item) in items.into_iter().enumerate() {
        if ctx.is_cancelled() {
            return vec![Err(NullBubble)];
        }
        let item_tree = item_locals
            .as_mut()
            .and_then(|arr| arr.get_mut(i))
            .and_then(Option::take)
            .map(Box::new);
        match delegate_complete_value_step(
            ctx,
            item_type,
            parent_type_name,
            field_name,
            nodes,
            &paths[i],
            local,
            item_tree,
            item,
        ) {
            StepResult::Ready(result) => results.push(result),
            StepResult::Pending(fut) => {
                pending_slots.push(i);
                pending_futs.push(fut);
                results.push(Ok(Value::Null));
            }
        }
    }
    if !pending_futs.is_empty() {
        if ctx.is_cancelled() {
            return vec![Err(NullBubble)];
        }
        for (slot, result) in pending_slots
            .into_iter()
            .zip(JoinAll::new(pending_futs).await)
        {
            results[slot] = result;
        }
    }
    results
}

/// Complete a list on the spine, splitting off a stream at `initialCount`.
#[allow(clippy::too_many_lines)]
fn complete_list<'x, 'a: 'x>(
    field: SpineFieldCtx<'x, 'a>,
    item_type: &'a TypeRef,
    path: Vec<PathSegment>,
    resolved: Resolved,
    stream: Option<StreamUsage>,
    (defer_set, defer_map): (DeferSet, DeferMap),
) -> BoxFuture<'x, Result<Value, NullBubble>> {
    let SpineFieldCtx {
        u,
        parent_type_name,
        field_name,
        group,
        nodes,
        local,
    } = field;
    Box::pin(async move {
        let item_spine = u.items_need_spine(group);
        let SplitListResult {
            owned_list_local,
            initial,
            mut initial_locals,
            rest,
        } = match resolved {
            Resolved::Value(ResolvedValue {
                value: Value::List(items),
                local_updates,
            }) => split_sync_list(local, items, local_updates, stream.as_ref()),
            Resolved::Value(_) => {
                let mut err = GraphQLError::new(format!(
                    "Expected Iterable, but did not find one for field \"{parent_type_name}.{field_name}\"."
                ))
                .with_path(path);
                if let Some(loc) = u.ctx.location(nodes[0].span) {
                    err = err.with_location(loc);
                }
                u.ctx.push_error(err);
                return Err(NullBubble);
            }
            Resolved::Stream(mut source) => {
                let initial_count = stream.as_ref().map_or(usize::MAX, |s| s.initial_count);
                let mut builder = ResolvedListBuilder::new();
                let mut exhausted = false;
                while builder.len() < initial_count {
                    if u.ctx.is_cancelled() {
                        return Err(NullBubble);
                    }
                    match next_item(&mut source).await {
                        Some(Ok(item)) => builder.push(item),
                        Some(Err(err)) => {
                            let err = u.located(err, nodes[0], path);
                            u.ctx.push_error(err);
                            return Err(NullBubble);
                        }
                        None => {
                            exhausted = true;
                            break;
                        }
                    }
                }
                if u.ctx.is_cancelled() {
                    return Err(NullBubble);
                }
                let (initial, initial_locals) = builder.into_parts();
                SplitListResult {
                    owned_list_local: None,
                    initial,
                    initial_locals,
                    rest: (!exhausted).then_some(StreamSource::Async(source)),
                }
            }
        };
        if u.ctx.is_cancelled() {
            return Err(NullBubble);
        }
        let list_local = owned_list_local.as_ref().unwrap_or(local);

        let will_stream = stream.is_some() && rest.is_some();
        let item_plan = (!u.op.general && !item_spine && (!initial.is_empty() || will_stream))
            .then(|| CompiledItemPlan::new(&u.ctx, item_type, nodes));
        let out = if let Some(plan) = item_plan.as_ref() {
            u.op.hit(FastPath::CompiledItems);
            let done = match complete_stream_items_step(
                &u.ctx,
                plan,
                item_type,
                parent_type_name,
                field_name,
                nodes,
                &path,
                list_local,
                initial_locals,
                0,
                initial,
            ) {
                StepResult::Ready(done) => done,
                StepResult::Pending(fut) => fut.await,
            };
            if done.failed_at.is_some() {
                return Err(NullBubble);
            }
            done.items
        } else if initial.is_empty() {
            Vec::new()
        } else if !item_spine {
            let paths: Vec<Vec<PathSegment>> =
                (0..initial.len()).map(|i| with_index(&path, i)).collect();
            let results = complete_delegated_items(
                DelegatedItemsMeta {
                    ctx: &u.ctx,
                    item_type,
                    parent_type_name,
                    field_name,
                    nodes,
                    local: list_local,
                },
                &paths,
                initial_locals,
                initial,
            )
            .await;
            let mut out = Vec::with_capacity(results.len());
            for result in results {
                out.push(result?);
            }
            out
        } else {
            let item_field = SpineFieldCtx {
                local: list_local,
                ..field
            };
            let futs: Vec<BoxFuture<'_, Result<Value, NullBubble>>> = initial
                .into_iter()
                .enumerate()
                .map(|(i, item)| {
                    let item_tree = initial_locals
                        .as_mut()
                        .and_then(|arr| arr.get_mut(i))
                        .and_then(Option::take)
                        .map(Box::new);
                    complete_item(
                        item_field,
                        item_type,
                        item_spine,
                        with_index(&path, i),
                        ResolvedValue::with_local_updates(item, item_tree),
                        (defer_set.clone(), defer_map.clone()),
                    )
                })
                .collect();
            let results = JoinAll::new(futs).await;
            let mut out = Vec::with_capacity(results.len());
            for result in results {
                out.push(result?);
            }
            out
        };
        if u.ctx.is_cancelled() {
            return Err(NullBubble);
        }
        if let (Some(stream), Some(source)) = (stream, rest) {
            u.record(NewRecord::Stream(StreamRecord {
                path,
                label: stream.label,
                source,
                local_context: list_local.clone(),
                next_index: out.len(),
                item_type,
                parent_type_name,
                field_name,
                nodes: nodes.to_vec(),
                item_spine,
                item_plan,
            }));
        }
        Ok(Value::List(out))
    })
}
