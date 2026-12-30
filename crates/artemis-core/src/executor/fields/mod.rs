//! Core selection-set and field execution across borrowed, owned, shared,
//! typed, and hybrid fast paths.

mod all_leaf;
mod hybrid;
mod staging;

pub(super) use self::all_leaf::*;
pub(super) use self::hybrid::*;
pub(super) use self::staging::*;

use std::sync::Arc;

use artemis_parser as ast;

use super::compile::{
    CollectedField, CompiledSelection, LazySharedKeys, LeafKind, OwnedParentMode,
    build_collected_field, classify_owned_parent_mode, collect_compiled_fields,
    does_fragment_type_apply, is_all_leaves, with_sub_selection_sets,
};
use super::complete::{finish_resolved_saved_async, finish_resolved_value_step};
use super::introspection::{
    IntrospectionPlan, TypeRefCache, execute_introspection_plan_node,
    execute_root_type_introspection,
};
use super::path::{
    ExecCtx, ExecPath, FieldNodes, FieldOutcome, InstStates, NullBubble, PathNode, RootFieldLocal,
    StepResult, ValueInput, any_collected_field_wrapped, any_wrapper_wraps_field,
};
use super::wrapped::{
    ObjectResult, WrappedFieldCall, execute_compiled_fields_wrapped, execute_field_wrapped,
};
use super::{EMPTY_ARGS, NULL_VALUE};
use crate::coerce::coerce_argument_values;
use crate::instrumentation::FieldInstrumentationContext;
use crate::introspection::{
    IntroObjKind, IntroSchemaObjs, IntrospectionTarget, resolve_introspection_field,
};
use crate::local_context::{LocalContext, ResolvedValue};
use crate::map::{OrderedMap, fast_str_eq};
use crate::resolver::{
    BoxFuture, FieldResolver, OwnedResolveContext, ResolveContext, ResolveFuture, ResolveStep,
};
use crate::types::{FieldDef, ObjectType, is_introspection_type};
use crate::value::{TypedObject, Value};

/// Bundled immutable arguments shared across compiled object-field execution paths.
#[derive(Clone, Copy)]
pub(in crate::executor) struct ObjectExecArgs<'a, 'b> {
    pub(in crate::executor) ctx: &'a ExecCtx<'a>,
    pub(in crate::executor) object_type: &'a ObjectType,
    pub(in crate::executor) collected: &'b [CollectedField<'a>],
    pub(in crate::executor) shared_keys: Option<&'b LazySharedKeys>,
    pub(in crate::executor) local: &'b LocalContext,
}

/// Bundled immutable arguments shared across single-field resolution & completion helpers.
#[derive(Clone, Copy)]
pub(in crate::executor) struct FieldExecArgs<'a, 'b> {
    pub(in crate::executor) ctx: &'a ExecCtx<'a>,
    pub(in crate::executor) parent_type: &'a ObjectType,
    pub(in crate::executor) field_def: &'a FieldDef,
    pub(in crate::executor) cf: &'b CollectedField<'a>,
    pub(in crate::executor) local: &'b LocalContext,
}

impl<'a, 'b> ObjectExecArgs<'a, 'b> {
    #[inline]
    pub(in crate::executor) const fn new(
        ctx: &'a ExecCtx<'a>,
        object_type: &'a ObjectType,
        collected: &'b [CollectedField<'a>],
        shared_keys: Option<&'b LazySharedKeys>,
        local: &'b LocalContext,
    ) -> Self {
        Self {
            ctx,
            object_type,
            collected,
            shared_keys,
            local,
        }
    }
}

/// Start `on_field_start` callbacks for a default-resolved field when
/// `has_field_callbacks` is active.
#[inline]
pub(in crate::executor) fn start_default_field_inst(
    ctx: &ExecCtx<'_>,
    object_type: &ObjectType,
    field_def: &FieldDef,
    response_name: &str,
    field_path: &ExecPath<'_, '_, '_>,
    local: &LocalContext,
) -> InstStates {
    if !ctx.has_field_callbacks {
        return InstStates::None;
    }
    let p = field_path.as_cow();
    let mut inst_ctx = FieldInstrumentationContext {
        execution_id: ctx.execution_id,
        parent_type: object_type,
        field_def,
        response_name,
        path: p.as_ref(),
        has_custom_resolver: false,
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
}

#[inline(never)]
fn execute_direct_fields<'a, const N: usize>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    fields: [(&'a str, &'a ast::Field); N],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let type_resolvers = ctx.get_type_resolvers(&object_type.name);
    let is_intro_obj = is_introspection_type(&object_type.name);
    let is_query_root = object_type.name == ctx.schema.query_type_name();
    let cfs: [CollectedField<'a>; N] = std::array::from_fn(|i| {
        let (response_name, field) = fields[i];
        build_collected_field(
            ctx,
            object_type,
            type_resolvers,
            is_intro_obj,
            is_query_root,
            response_name,
            field,
        )
    });
    let mode = classify_owned_parent_mode(&cfs, ctx.has_field_hooks());
    let all_leaves = is_all_leaves(&cfs);
    execute_compiled_fields_step(
        ObjectExecArgs::new(ctx, object_type, &cfs, None, local),
        parent_value,
        mode,
        all_leaves,
        &mut [],
        path,
        serial,
    )
}

pub(super) fn execute_selection_set_step<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: ValueInput<'_>,
    selection_sets: &[&'a ast::SelectionSet],
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    // Fast path for a single selection set: unwrap a single unconditional
    // fragment spread (e.g. `{ ...F1 }`) and handle 1–3 direct distinct fields
    // with no directives entirely on the stack (zero `Vec<CollectedField>` alloc).
    // Each arity lives in its own `#[inline(never)]` monomorphization so debug
    // builds do not reserve stack slots for all arities in every recursive frame.
    if selection_sets.len() == 1 {
        let mut ss = selection_sets[0];
        if ss.selections.len() == 1
            && let ast::Selection::FragmentSpread(spread) = &ss.selections[0]
            && spread.directives.is_empty()
            && let Some(&frag) = ctx.fragments.get(spread.name.as_str())
            && does_fragment_type_apply(ctx.schema, object_type, frag.type_condition.as_str())
        {
            ss = &frag.selection_set;
        }

        let rname = |f: &'a ast::Field| {
            f.alias
                .as_ref()
                .map_or_else(|| f.name.as_str(), ast::Name::as_str)
        };
        match ss.selections.as_slice() {
            [ast::Selection::Field(f0)] if f0.directives.is_empty() => {
                return execute_direct_fields(
                    ctx,
                    object_type,
                    parent_value,
                    [(rname(f0), f0)],
                    path,
                    local,
                    serial,
                );
            }
            [ast::Selection::Field(f0), ast::Selection::Field(f1)]
                if f0.directives.is_empty() && f1.directives.is_empty() =>
            {
                let (r0, r1) = (rname(f0), rname(f1));
                if r0 != r1 {
                    return execute_direct_fields(
                        ctx,
                        object_type,
                        parent_value,
                        [(r0, f0), (r1, f1)],
                        path,
                        local,
                        serial,
                    );
                }
            }
            [
                ast::Selection::Field(f0),
                ast::Selection::Field(f1),
                ast::Selection::Field(f2),
            ] if f0.directives.is_empty()
                && f1.directives.is_empty()
                && f2.directives.is_empty() =>
            {
                let (r0, r1, r2) = (rname(f0), rname(f1), rname(f2));
                if r0 != r1 && r0 != r2 && r1 != r2 {
                    return execute_direct_fields(
                        ctx,
                        object_type,
                        parent_value,
                        [(r0, f0), (r1, f1), (r2, f2)],
                        path,
                        local,
                        serial,
                    );
                }
            }
            _ => {}
        }
    }

    let collected = collect_compiled_fields(ctx, object_type, selection_sets);
    let mode = classify_owned_parent_mode(&collected, ctx.has_field_hooks());
    let all_leaves = is_all_leaves(&collected);
    execute_compiled_fields_step(
        ObjectExecArgs::new(ctx, object_type, &collected, None, local),
        parent_value,
        mode,
        all_leaves,
        &mut [],
        path,
        serial,
    )
}

pub(super) fn execute_compiled_fields_step<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_value: ValueInput<'_>,
    mode: OwnedParentMode,
    all_leaves: bool,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let ctx = exec.ctx;
    if !serial {
        if any_collected_field_wrapped(
            ctx,
            exec.object_type,
            exec.collected,
            path.field_depth() + 1,
            parent_value.as_ref(),
        ) {
            if exec.collected.len() > 1 {
                return execute_compiled_fields_wrapped(
                    ctx,
                    exec.object_type,
                    parent_value,
                    exec.collected,
                    exec.shared_keys,
                    path,
                    exec.local,
                );
            }
        } else if let ValueInput::Owned(Value::Typed(parent_arc)) = parent_value {
            return execute_compiled_fields_typed_dispatch(
                exec, parent_arc, mode, all_leaves, path,
            );
        } else if let ValueInput::Borrowed(Value::Typed(parent_arc)) = parent_value {
            return execute_compiled_fields_typed_dispatch(
                exec,
                Arc::clone(parent_arc),
                mode,
                all_leaves,
                path,
            );
        } else if let ValueInput::Owned(Value::Object(parent_map)) = parent_value {
            match mode {
                OwnedParentMode::AllDefault => {
                    if all_leaves {
                        if !ctx.has_field_callbacks {
                            return StepResult::Ready(execute_all_leaf_fields_owned(
                                ctx,
                                exec.object_type,
                                parent_map,
                                exec.collected,
                                hints,
                                path,
                            ));
                        }
                        match try_execute_all_leaf_shared_owned_with_callbacks(
                            ctx,
                            exec.object_type,
                            parent_map,
                            exec.collected,
                            hints,
                            path,
                            exec.local,
                        ) {
                            Ok(val) => return StepResult::Ready(Ok(val)),
                            Err(parent_map) => {
                                return execute_compiled_fields_owned::<false>(
                                    exec, parent_map, hints, path,
                                );
                            }
                        }
                    }
                    return execute_compiled_fields_owned::<false>(exec, parent_map, hints, path);
                }
                OwnedParentMode::AllDefaultWithTypename => {
                    return execute_compiled_fields_owned::<true>(exec, parent_map, hints, path);
                }
                OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks() => {
                    return execute_compiled_fields_hybrid_owned(exec, parent_map, hints, path);
                }
                OwnedParentMode::BorrowedOnly | OwnedParentMode::HybridCustomAndDefault => {
                    return execute_compiled_fields_borrowed(
                        exec,
                        &Value::Object(parent_map),
                        path,
                        false,
                    );
                }
            }
        } else if let ValueInput::Borrowed(parent_val @ Value::Object(parent_map)) = parent_value {
            return execute_compiled_fields_borrowed_object_dispatch(
                exec, parent_val, parent_map, mode, all_leaves, hints, path,
            );
        }
    }

    execute_compiled_fields_borrowed(exec, parent_value.as_ref(), path, serial)
}

#[cold]
#[inline(never)]
fn finish_last_serial_detached<'a>(
    ctx: &'a ExecCtx<'a>,
    mut result_map: OrderedMap<String, Value>,
    response_name: &'a str,
    pd: PendingDetachedField<'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let path = pd.parent_path.into_default_cap_with_field(response_name);
    let field_nodes = FieldNodes::from_owned_nodes(pd.field_nodes);
    StepResult::Pending(Box::pin(async move {
        let resolved = pd.fut.await;
        // `finish_resolved_saved_async` observes cancellation itself, after
        // pairing `on_field_start` with `on_field_end`.
        match finish_resolved_saved_async(
            ctx,
            pd.parent_type,
            pd.field_def,
            response_name,
            &pd.field_def.name,
            field_nodes,
            pd.named_return_type,
            pd.child_selection.as_deref(),
            path,
            &pd.local_context,
            InstStates::None,
            resolved,
        )
        .await
        {
            FieldOutcome::Value(val) => {
                result_map.push_unique(response_name.to_owned(), val);
                Ok(Value::Object(result_map))
            }
            FieldOutcome::Omit => Ok(Value::Object(result_map)),
            FieldOutcome::NullBubble => Err(NullBubble),
        }
    }))
}

#[cold]
#[inline(never)]
fn finish_last_serial_future<'a>(
    mut result_map: OrderedMap<String, Value>,
    response_name: &'a str,
    fut: BoxFuture<'a, FieldOutcome>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    StepResult::Pending(Box::pin(async move {
        match fut.await {
            FieldOutcome::Value(val) => {
                result_map.push_unique(response_name.to_owned(), val);
                Ok(Value::Object(result_map))
            }
            FieldOutcome::Omit => Ok(Value::Object(result_map)),
            FieldOutcome::NullBubble => Err(NullBubble),
        }
    }))
}

/// Whether a borrowed field loop (`execute_compiled_fields_borrowed` or
/// `execute_compiled_fields_borrowed_parallel_raw`) must observe cancellation
/// before field `idx`: once on entry, whenever field instrumentation hooks are
/// active, and before every field that can run user code (a custom resolver,
/// argument coercion, or custom scalar coercer), non-`__typename`
/// introspection, or a child selection.
///
/// Built-in default leaves without hooks or arguments, uninstrumented
/// `__typename`, and unknown omitted fields only read or clone values, while
/// [`ExecCtx::is_cancelled`] reads the clock whenever the request has a
/// deadline, so those fields skip the check. That includes built-in leaves read
/// through [`TypedObject::field`], which the executor treats as a plain field
/// read here and in hybrid Phase 2 even though a hand-written impl is user code.
#[deny(clippy::wildcard_enum_match_arm)]
#[inline]
pub(super) fn borrowed_checks_cancellation(
    idx: usize,
    has_field_hooks: bool,
    cf: &CollectedField<'_>,
) -> bool {
    if idx == 0 || has_field_hooks || cf.resolver.is_some() {
        return true;
    }
    if cf.is_introspection {
        return cf.field_name != "__typename";
    }
    let Some(fd) = cf.field_def else {
        return false;
    };
    if !fd.arguments.is_empty() {
        return true;
    }
    match cf.leaf_kind {
        LeafKind::NotLeaf | LeafKind::CustomScalar(_) => true,
        LeafKind::String
        | LeafKind::Id
        | LeafKind::Int
        | LeafKind::Float
        | LeafKind::Boolean
        | LeafKind::Enum(_) => false,
    }
}

pub(super) fn execute_compiled_fields_borrowed<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_value: &Value,
    path: &mut ExecPath<'_, '_, 'a>,
    serial: bool,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        shared_keys,
        local,
    } = exec;
    let has_field_hooks = ctx.has_field_hooks();
    if serial || collected.len() <= 1 {
        let mut result_map = OrderedMap::with_capacity(collected.len());
        for (idx, cf) in collected.iter().enumerate() {
            if borrowed_checks_cancellation(idx, has_field_hooks, cf) && ctx.is_cancelled() {
                return StepResult::Ready(Err(NullBubble));
            }
            let step = path.with_field(cf.response_name, |field_path| {
                execute_field_step(ctx, object_type, parent_value, cf, field_path, local)
            });
            match step {
                FieldStep::Ready(FieldOutcome::Value(val)) => {
                    result_map.push_unique(cf.response_name.to_owned(), val);
                }
                FieldStep::Ready(FieldOutcome::Omit) => {}
                FieldStep::Ready(FieldOutcome::NullBubble) => {
                    return StepResult::Ready(Err(NullBubble));
                }
                FieldStep::PendingDetached(pd) => {
                    let response_name = cf.response_name;
                    if idx + 1 >= collected.len() {
                        return finish_last_serial_detached(ctx, result_map, response_name, pd);
                    }
                    let fut = pd.into_boxed(ctx);
                    return continue_serial_pending(
                        exec,
                        parent_value,
                        idx,
                        response_name,
                        result_map,
                        path,
                        fut,
                    );
                }
                FieldStep::PendingFuture(fut) => {
                    let response_name = cf.response_name;
                    if idx + 1 >= collected.len() {
                        return finish_last_serial_future(result_map, response_name, fut);
                    }
                    return continue_serial_pending(
                        exec,
                        parent_value,
                        idx,
                        response_name,
                        result_map,
                        path,
                        fut,
                    );
                }
            }
        }
        return StepResult::Ready(Ok(Value::Object(result_map)));
    }

    // Parallel execution (queries & nested object selection sets):
    // execute all synchronous fields inline without boxing, and only box/join
    // fields that genuinely suspend.
    let mut builder = ObjectBuilder::new(collected, shared_keys);
    let mut pending = PendingObjectFields::None;

    for (idx, cf) in collected.iter().enumerate() {
        if borrowed_checks_cancellation(idx, has_field_hooks, cf) && ctx.is_cancelled() {
            return StepResult::Ready(Err(NullBubble));
        }
        let step = path.with_field(cf.response_name, |field_path| {
            execute_field_step(ctx, object_type, parent_value, cf, field_path, local)
        });
        match step {
            FieldStep::Ready(FieldOutcome::Value(val)) => {
                builder.push_value(cf.response_name, val);
            }
            FieldStep::Ready(FieldOutcome::Omit) => {}
            FieldStep::Ready(FieldOutcome::NullBubble) => {
                builder.bubble();
            }
            FieldStep::PendingDetached(pd) => {
                let slot = builder.reserve_slot(cf.response_name);
                pending.push_detached(ctx, slot, pd);
            }
            FieldStep::PendingFuture(fut) => {
                let slot = builder.reserve_slot(cf.response_name);
                pending.push_future(ctx, slot, fut);
            }
        }
    }

    if pending.is_none() {
        return StepResult::Ready(builder.into_result());
    }
    finalize_pending_object_results(ctx, builder.into_object_result(), pending)
}

#[inline(never)]
pub(super) fn execute_compiled_fields_borrowed_parallel_raw<'a>(
    ctx: &'a ExecCtx<'a>,
    object_type: &'a ObjectType,
    parent_value: &Value,
    collected: &[CollectedField<'a>],
    shared_keys: Option<&LazySharedKeys>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> HybridStep<'a> {
    let has_field_hooks = ctx.has_field_hooks();
    let mut builder = ObjectBuilder::new(collected, shared_keys);
    let mut pending = PendingObjectFields::None;

    for (idx, cf) in collected.iter().enumerate() {
        if borrowed_checks_cancellation(idx, has_field_hooks, cf) && ctx.is_cancelled() {
            return HybridStep::Ready(Err(NullBubble));
        }
        let step = path.with_field(cf.response_name, |field_path| {
            execute_field_step(ctx, object_type, parent_value, cf, field_path, local)
        });
        match step {
            FieldStep::Ready(FieldOutcome::Value(val)) => {
                builder.push_value(cf.response_name, val);
            }
            FieldStep::Ready(FieldOutcome::Omit) => {}
            FieldStep::Ready(FieldOutcome::NullBubble) => {
                builder.bubble();
            }
            FieldStep::PendingDetached(pd) => {
                let slot = builder.reserve_slot(cf.response_name);
                pending.push_detached(ctx, slot, pd);
            }
            FieldStep::PendingFuture(fut) => {
                let slot = builder.reserve_slot(cf.response_name);
                pending.push_future(ctx, slot, fut);
            }
        }
    }

    if pending.is_none() {
        return HybridStep::Ready(builder.into_result());
    }
    pending.into_hybrid_step_pending(ctx, builder.into_object_result())
}

#[cold]
#[inline(never)]
pub(super) fn continue_serial_pending<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_value: &Value,
    idx: usize,
    response_name: &'a str,
    mut result_map: OrderedMap<String, Value>,
    path: &ExecPath<'_, '_, 'a>,
    fut: BoxFuture<'a, FieldOutcome>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        local,
        ..
    } = exec;
    let remaining: Vec<OwnedCollectedField<'a>> = collected[(idx + 1)..]
        .iter()
        .map(OwnedCollectedField::from_ref)
        .collect();
    let owned_parent = parent_value.clone();
    let owned_local = local.clone();
    let saved_path = path.to_saved();
    StepResult::Pending(Box::pin(async move {
        match fut.await {
            FieldOutcome::Value(val) => {
                result_map.push_unique(response_name.to_owned(), val);
            }
            FieldOutcome::Omit => {}
            FieldOutcome::NullBubble => return Err(NullBubble),
        }
        for rem in remaining {
            if ctx.is_cancelled() {
                return Err(NullBubble);
            }
            let rem_cf = rem.as_collected();
            let next_step = {
                let mut p = ExecPath::Lazy(PathNode::Saved(saved_path.as_slice()));
                p.with_field(rem_cf.response_name, |fp| {
                    execute_field_step(ctx, object_type, &owned_parent, &rem_cf, fp, &owned_local)
                })
            };
            let outcome = match next_step {
                FieldStep::Ready(o) => o,
                FieldStep::PendingDetached(pd) => {
                    let resp_name = field_response_name(&pd.field_nodes);
                    let pd_path = pd.parent_path.into_default_cap_with_field(resp_name);
                    let pd_nodes = FieldNodes::from_owned_nodes(pd.field_nodes);
                    let resolved = pd.fut.await;
                    // `finish_resolved_saved_async` observes cancellation itself, after
                    // pairing `on_field_start` with `on_field_end`.
                    finish_resolved_saved_async(
                        ctx,
                        pd.parent_type,
                        pd.field_def,
                        resp_name,
                        &pd.field_def.name,
                        pd_nodes,
                        pd.named_return_type,
                        pd.child_selection.as_deref(),
                        pd_path,
                        &pd.local_context,
                        InstStates::None,
                        resolved,
                    )
                    .await
                }
                FieldStep::PendingFuture(f) => f.await,
            };
            match outcome {
                FieldOutcome::Value(val) => {
                    result_map.push_unique(rem_cf.response_name.to_owned(), val);
                }
                FieldOutcome::Omit => {}
                FieldOutcome::NullBubble => return Err(NullBubble),
            }
        }
        Ok(Value::Object(result_map))
    }))
}

/// Convert a borrowed field value from a shared/borrowed parent into a
/// [`ValueInput`], cloning `SharedSlice`/`Projected`/`Typed` handles in O(1)
/// (zero heap allocation) so nested all-leaf objects can narrow/project
/// zero-copy and nested objects keep owned fast paths.
#[inline]
pub(super) fn shared_child_input(entry_val: &Value) -> ValueInput<'_> {
    match entry_val {
        Value::Object(map) if map.is_shared_or_projected() => {
            ValueInput::Owned(Value::Object(map.clone()))
        }
        Value::Typed(arc) => ValueInput::Owned(Value::Typed(Arc::clone(arc))),
        other => ValueInput::Borrowed(other),
    }
}

/// Out-of-line dispatch for borrowed `Value::Object` parents so
/// [`execute_compiled_fields_step`] stays compact on owned hot paths.
#[inline(never)]
pub(super) fn execute_compiled_fields_borrowed_object_dispatch<'a>(
    exec: ObjectExecArgs<'a, '_>,
    parent_val: &Value,
    parent_map: &OrderedMap<String, Value>,
    mode: OwnedParentMode,
    all_leaves: bool,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let ctx = exec.ctx;
    match mode {
        OwnedParentMode::AllDefault => {
            if all_leaves {
                if !ctx.has_field_callbacks {
                    let any_alias = exec.collected.iter().any(|cf| cf.is_aliased);
                    return StepResult::Ready(execute_all_leaf_fields_borrowed(
                        exec, parent_map, hints, path, any_alias,
                    ));
                }
                if let Some(val) = try_execute_all_leaf_shared_borrowed_with_callbacks(
                    ctx,
                    exec.object_type,
                    parent_map,
                    exec.collected,
                    hints,
                    path,
                    exec.local,
                ) {
                    return StepResult::Ready(Ok(val));
                }
            }
            execute_compiled_fields_shared::<false>(exec, parent_map, hints, path)
        }
        OwnedParentMode::AllDefaultWithTypename => {
            execute_compiled_fields_shared::<true>(exec, parent_map, hints, path)
        }
        OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks() => {
            execute_compiled_fields_hybrid_borrowed(exec, parent_val, parent_map, hints, path)
        }
        OwnedParentMode::BorrowedOnly | OwnedParentMode::HybridCustomAndDefault => {
            execute_compiled_fields_borrowed(exec, parent_val, path, false)
        }
    }
}

/// Out-of-line dispatch for owned [`Value::Typed`] parents so the recursive
/// [`execute_compiled_fields_step`] frame stays compact in debug builds.
#[inline(never)]
pub(super) fn execute_compiled_fields_typed_dispatch<'a>(
    exec: ObjectExecArgs<'a, '_>,
    mut parent_arc: Arc<dyn TypedObject>,
    mode: OwnedParentMode,
    all_leaves: bool,
    path: &mut ExecPath<'_, '_, 'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let ctx = exec.ctx;
    match mode {
        OwnedParentMode::AllDefault => {
            if all_leaves && !ctx.has_field_callbacks {
                return StepResult::Ready(execute_all_leaf_fields_typed(
                    ctx,
                    exec.object_type,
                    &mut parent_arc,
                    exec.collected,
                    exec.shared_keys,
                    path,
                ));
            }
            execute_compiled_fields_typed::<false>(exec, parent_arc, path)
        }
        OwnedParentMode::AllDefaultWithTypename => {
            execute_compiled_fields_typed::<true>(exec, parent_arc, path)
        }
        OwnedParentMode::HybridCustomAndDefault if !ctx.has_field_hooks() => {
            execute_compiled_fields_hybrid_typed(exec, parent_arc, path)
        }
        OwnedParentMode::BorrowedOnly | OwnedParentMode::HybridCustomAndDefault => {
            execute_compiled_fields_borrowed(exec, &Value::Typed(parent_arc), path, false)
        }
    }
}

/// Fast path for owned [`Value::Typed`] objects when all collected fields are
/// unique, argument-free, default-resolved fields (possibly with nested objects,
/// lists, `__typename`, or field instrumentation).
#[inline(never)]
pub(super) fn execute_compiled_fields_typed<'a, const HAS_TYPENAME: bool>(
    exec: ObjectExecArgs<'a, '_>,
    mut parent_arc: Arc<dyn TypedObject>,
    path: &mut ExecPath<'_, '_, 'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        shared_keys,
        local,
    } = exec;
    let has_inst = ctx.has_field_callbacks;
    let mut entries = ObjectBuilder::new(collected, shared_keys);
    let mut pending = PendingFutures::None;
    let mut typed_access = match Arc::get_mut(&mut parent_arc) {
        Some(obj) => TypedAccess::Unique(obj),
        None => TypedAccess::Shared(parent_arc.as_ref()),
    };

    for cf in collected {
        if HAS_TYPENAME && cf.is_introspection {
            if entries.is_building() {
                entries.push_value(cf.response_name, Value::String(object_type.name.clone()));
            }
            continue;
        }

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            let mut raw_val = typed_access.read(cf.field_name);
            if !is_valid_leaf_fast(cf.leaf_kind, &raw_val)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw_val)
            {
                entries.bubble();
            }
            entries.push_value(cf.response_name, raw_val);
            continue;
        }

        let field_def = cf.field_def.expect("AllDefault guarantees field_def");
        let child_input = typed_access.read_input(cf.field_name);
        let step = path.with_field(cf.response_name, |field_path| {
            let inst_states = start_default_field_inst(
                ctx,
                object_type,
                field_def,
                cf.response_name,
                field_path,
                local,
            );
            let local_tree =
                RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                    field_path.field_depth()
                });
            finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                inst_states,
                Ok((child_input, local_tree)),
            )
        });
        match step {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                entries.push_value(cf.response_name, val);
            }
            StepResult::Ready(FieldOutcome::Omit) => {
                entries.push_value(cf.response_name, Value::Null);
            }
            StepResult::Ready(FieldOutcome::NullBubble) => {
                entries.bubble();
            }
            StepResult::Pending(fut) => {
                let slot = entries.reserve_slot(cf.response_name);
                pending.push(slot, fut);
            }
        }
    }

    if pending.is_none() {
        return StepResult::Ready(entries.into_result());
    }
    finalize_pending_futures(entries.into_object_result(), pending)
}

/// Fast execution path for shared/borrowed `Value::Object` parents when all
/// collected fields are unique, argument-free, default-resolved fields (with
/// nested objects, lists, `__typename`, or field instrumentation).
///
/// Clones only the selected leaf entries using `hints` and `is_valid_leaf_fast`
/// and passes O(1)-cloned shared child objects / borrowed child lists downstream.
#[inline(never)]
pub(super) fn execute_compiled_fields_shared<'a, const HAS_TYPENAME: bool>(
    exec: ObjectExecArgs<'a, '_>,
    parent_map: &OrderedMap<String, Value>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        shared_keys,
        local,
    } = exec;
    let has_inst = ctx.has_field_callbacks;
    let active = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    let mut entries = ObjectBuilder::new(collected, shared_keys);
    let mut pending = PendingFutures::None;

    for (idx, cf) in collected.iter().enumerate() {
        if HAS_TYPENAME && cf.is_introspection {
            if entries.is_building() {
                entries.push_value(cf.response_name, Value::String(object_type.name.clone()));
            }
            continue;
        }

        let entry_val = if let Some(slice) = active {
            find_entry_with_hint_ro(slice, idx, cf.field_name, hints).map(|pos| &slice[pos].1)
        } else {
            parent_map.get_str(cf.field_name)
        };

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            if let Some(raw_val) = entry_val {
                if is_valid_leaf_fast(cf.leaf_kind, raw_val) {
                    if entries.is_building() {
                        entries.push_value(cf.response_name, raw_val.clone());
                    }
                } else {
                    let mut val = raw_val.clone();
                    if finish_leaf_slow(ctx, object_type, cf, path, &mut val) {
                        entries.bubble();
                    }
                    entries.push_value(cf.response_name, val);
                }
            } else {
                if cf.non_null {
                    push_non_null_error_for_field(ctx, object_type, cf, path);
                    entries.bubble();
                }
                entries.push_value(cf.response_name, Value::Null);
            }
            continue;
        }

        let field_def = cf.field_def.expect("AllDefault guarantees field_def");
        let child_input = match entry_val {
            Some(v) => shared_child_input(v),
            None => ValueInput::Borrowed(&NULL_VALUE),
        };
        let step = path.with_field(cf.response_name, |field_path| {
            let inst_states = start_default_field_inst(
                ctx,
                object_type,
                field_def,
                cf.response_name,
                field_path,
                local,
            );
            let local_tree =
                RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                    field_path.field_depth()
                });
            finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                inst_states,
                Ok((child_input, local_tree)),
            )
        });
        match step {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                entries.push_value(cf.response_name, val);
            }
            StepResult::Ready(FieldOutcome::Omit) => {
                entries.push_value(cf.response_name, Value::Null);
            }
            StepResult::Ready(FieldOutcome::NullBubble) => {
                entries.bubble();
            }
            StepResult::Pending(fut) => {
                let slot = entries.reserve_slot(cf.response_name);
                pending.push(slot, fut);
            }
        }
    }

    if pending.is_none() {
        return StepResult::Ready(entries.into_result());
    }
    finalize_pending_futures(entries.into_object_result(), pending)
}

#[inline]
pub(super) fn owned_peak_capacity<const HAS_TYPENAME: bool>(
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'_>],
) -> usize {
    let len = parent_map.len();
    let mut extra = 0usize;
    if let Some(slice) = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD)
    {
        for cf in collected {
            let key = if HAS_TYPENAME && cf.is_introspection {
                "__typename"
            } else {
                cf.field_name
            };
            if !slice.iter().any(|(k, _)| fast_str_eq(k, key)) {
                extra += 1;
            }
        }
    } else {
        for cf in collected {
            let key = if HAS_TYPENAME && cf.is_introspection {
                "__typename"
            } else {
                cf.field_name
            };
            if parent_map.get_str(key).is_none() {
                extra += 1;
            }
        }
    }
    (len + extra).max(collected.len())
}

#[inline]
pub(super) fn hybrid_owned_peak_capacity(
    parent_map: &OrderedMap<String, Value>,
    collected: &[CollectedField<'_>],
    last_default_idx: Option<usize>,
) -> usize {
    let mut peak = parent_map.len();
    let small_slice = parent_map
        .try_as_slice()
        .filter(|s| s.len() <= crate::map::INDEX_THRESHOLD);
    for (idx, cf) in collected.iter().enumerate() {
        if cf.resolver.is_some() || cf.is_introspection {
            if !(last_default_idx.is_none_or(|last| idx > last) && idx < peak) {
                peak += 1;
            }
        } else {
            let present = if let Some(slice) = small_slice {
                slice.iter().any(|(k, _)| fast_str_eq(k, cf.field_name))
            } else {
                parent_map.get_str(cf.field_name).is_some()
            };
            if !present {
                peak += 1;
            }
        }
    }
    peak.max(collected.len())
}

/// Zero-clone execution path when `parent_map` is owned and all collected fields
/// are unique, argument-free, default-resolved fields.
///
/// Compacts `parent_map`'s existing `Vec<(String, Value)>` in place using
/// per-list `hints`, completing fields without allocating a new `Vec`, key
/// `String`s, or leaf `String`s even when the selection is a subset or
/// reordered relative to the parent object's keys.
#[expect(clippy::too_many_lines)]
pub(super) fn execute_compiled_fields_owned<'a, const HAS_TYPENAME: bool>(
    exec: ObjectExecArgs<'a, '_>,
    mut parent_map: OrderedMap<String, Value>,
    hints: &mut [usize],
    path: &mut ExecPath<'_, '_, 'a>,
) -> StepResult<'a, Result<Value, NullBubble>> {
    let ObjectExecArgs {
        ctx,
        object_type,
        collected,
        local,
        ..
    } = exec;
    let has_inst = ctx.has_field_callbacks;
    if parent_map
        .as_shared_slice()
        .is_some_and(|(data, _, _)| Arc::strong_count(data) > 1 || Arc::weak_count(data) > 0)
    {
        return execute_compiled_fields_shared::<HAS_TYPENAME>(exec, &parent_map, hints, path);
    }

    // In-place compaction on uniquely-owned `SharedSlice` (`strong_count == 1`)
    // when no extra entries need pushing, avoiding a `Vec` allocation and clones.
    if let Some((slice, start, end)) = parent_map.try_unique_shared_mut() {
        let active = &mut slice[start as usize..*end as usize];
        let n = collected.len();
        if n <= active.len()
            && (!HAS_TYPENAME || !collected.iter().any(|cf| cf.is_introspection))
            && collected
                .iter()
                .all(|cf| active.iter().any(|(k, _)| fast_str_eq(k, cf.field_name)))
        {
            let mut bubble = BubbleState::Building;
            let mut pending = PendingFutures::None;
            for (idx, cf) in collected.iter().enumerate() {
                let pos = find_entry_with_hint(active, idx, cf.field_name, hints)
                    .expect("all fields verified present");
                if pos != idx {
                    active.swap(idx, pos);
                }
                if cf.is_aliased {
                    active[idx].0.clear();
                    active[idx].0.push_str(cf.response_name);
                }
                if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
                    if !is_valid_leaf_fast(cf.leaf_kind, &active[idx].1)
                        && finish_leaf_slow(ctx, object_type, cf, path, &mut active[idx].1)
                    {
                        bubble.bubble();
                    }
                    continue;
                }
                let field_def = cf.field_def.expect("AllDefault guarantees field_def");
                let raw_val = std::mem::replace(&mut active[idx].1, Value::Null);
                let step = path.with_field(cf.response_name, |field_path| {
                    let inst_states = start_default_field_inst(
                        ctx,
                        object_type,
                        field_def,
                        cf.response_name,
                        field_path,
                        local,
                    );
                    let local_tree = RootFieldLocal::for_default_field(
                        ctx.root_field_local,
                        cf.field_name,
                        || field_path.field_depth(),
                    );
                    finish_resolved_value_step(
                        ctx,
                        object_type,
                        field_def,
                        cf,
                        field_path,
                        local,
                        inst_states,
                        Ok((ValueInput::Owned(raw_val), local_tree)),
                    )
                });
                match step {
                    StepResult::Ready(FieldOutcome::Value(val)) => {
                        active[idx].1 = val;
                    }
                    StepResult::Ready(FieldOutcome::Omit) => {}
                    StepResult::Ready(FieldOutcome::NullBubble) => {
                        bubble.bubble();
                    }
                    StepResult::Pending(fut) => {
                        pending.push(bubble.slot(idx), fut);
                    }
                }
            }
            for entry in &mut active[n..] {
                entry.0 = String::new();
                entry.1 = Value::Null;
            }
            #[expect(clippy::cast_possible_truncation)]
            {
                *end = start + n as u32;
            }
            let object = bubble.into_object_result(parent_map);
            if pending.is_none() {
                return StepResult::Ready(object.into_object_result());
            }
            return finalize_pending_futures(object, pending);
        }
    }

    let n = collected.len();
    let peak_cap = owned_peak_capacity::<HAS_TYPENAME>(&parent_map, collected);
    let mut raw = parent_map.into_entries_moving(peak_cap, || Value::Null);
    let mut bubble = BubbleState::Building;
    let mut pending = PendingFutures::None;

    for (idx, cf) in collected.iter().enumerate() {
        if HAS_TYPENAME && cf.is_introspection {
            // `__typename` never consumes a later default field's key unless it
            // matches `__typename` itself; push + swap if another key sits at `idx`.
            if let Some(pos) = find_entry_with_hint(&raw, idx, "__typename", hints) {
                if pos != idx {
                    raw.swap(idx, pos);
                }
                if cf.response_name != "__typename" {
                    raw[idx].0.clear();
                    raw[idx].0.push_str(cf.response_name);
                }
                let keep = matches!(&raw[idx].1, Value::String(s) if *s == object_type.name)
                    || matches!(&raw[idx].1, Value::SharedStr(s) if s.as_ref() == object_type.name);
                if !keep {
                    raw[idx].1 = Value::String(object_type.name.clone());
                }
            } else {
                let key = if bubble.is_bubbled() {
                    String::new()
                } else {
                    cf.response_name.to_owned()
                };
                raw.push((key, Value::String(object_type.name.clone())));
                let last = raw.len() - 1;
                if idx != last {
                    raw.swap(idx, last);
                }
            }
            continue;
        }

        if let Some(pos) = find_entry_with_hint(&raw, idx, cf.field_name, hints) {
            if pos != idx {
                raw.swap(idx, pos);
            }
            if cf.is_aliased {
                raw[idx].0.clear();
                raw[idx].0.push_str(cf.response_name);
            }
        } else {
            let key = if bubble.is_bubbled() {
                String::new()
            } else {
                cf.response_name.to_owned()
            };
            raw.push((key, Value::Null));
            let last = raw.len() - 1;
            if idx != last {
                raw.swap(idx, last);
            }
        }

        if !has_inst && !matches!(cf.leaf_kind, LeafKind::NotLeaf) {
            if !is_valid_leaf_fast(cf.leaf_kind, &raw[idx].1)
                && finish_leaf_slow(ctx, object_type, cf, path, &mut raw[idx].1)
            {
                bubble.bubble();
            }
            continue;
        }

        let field_def = cf.field_def.expect("AllDefault guarantees field_def");
        let raw_val = std::mem::replace(&mut raw[idx].1, Value::Null);
        let step = path.with_field(cf.response_name, |field_path| {
            let inst_states = start_default_field_inst(
                ctx,
                object_type,
                field_def,
                cf.response_name,
                field_path,
                local,
            );
            let local_tree =
                RootFieldLocal::for_default_field(ctx.root_field_local, cf.field_name, || {
                    field_path.field_depth()
                });
            finish_resolved_value_step(
                ctx,
                object_type,
                field_def,
                cf,
                field_path,
                local,
                inst_states,
                Ok((ValueInput::Owned(raw_val), local_tree)),
            )
        });
        match step {
            StepResult::Ready(FieldOutcome::Value(val)) => {
                raw[idx].1 = val;
            }
            StepResult::Ready(FieldOutcome::Omit) => {}
            StepResult::Ready(FieldOutcome::NullBubble) => {
                bubble.bubble();
            }
            StepResult::Pending(fut) => {
                pending.push(bubble.slot(idx), fut);
            }
        }
    }

    let object = match bubble {
        BubbleState::Building => {
            raw.truncate(n);
            ObjectResult::Building(OrderedMap::from_unique_entries(raw))
        }
        BubbleState::Bubbled => ObjectResult::Bubbled,
    };
    if pending.is_none() {
        return StepResult::Ready(object.into_object_result());
    }
    finalize_pending_futures(object, pending)
}

#[cold]
#[inline(never)]
pub(super) fn make_pending_detached_step<'a>(
    field: FieldExecArgs<'a, '_>,
    fut: BoxFuture<'a, Result<ResolvedValue, crate::error::FieldError>>,
    path: &ExecPath<'_, '_, 'a>,
    inst_states: InstStates,
) -> FieldStep<'a> {
    if !matches!(inst_states, InstStates::None) {
        return FieldStep::PendingFuture(box_detached_with_inst(field, fut, path, inst_states));
    }
    FieldStep::PendingDetached(PendingDetachedField {
        fut,
        parent_type: field.parent_type,
        field_def: field.field_def,
        field_nodes: field.cf.nodes.to_owned_nodes(),
        named_return_type: field.cf.named_return_type,
        child_selection: field.cf.child_selection.clone(),
        parent_path: path.to_saved_parent_cap(field.cf.response_name),
        local_context: field.local.clone(),
    })
}

#[expect(clippy::too_many_lines)]
pub(super) fn execute_field_step<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    parent_value: &Value,
    cf: &CollectedField<'a>,
    path: &mut ExecPath<'_, '_, 'a>,
    local: &LocalContext,
) -> FieldStep<'a> {
    let Some(field_def) = cf.field_def else {
        // Unvalidated query selecting unknown field: omit it from the response
        // (GraphQL spec Section 6.3 `ExecuteSelectionSet`).
        return FieldStep::Ready(FieldOutcome::Omit);
    };
    let field_node = cf.nodes.first();
    let field_name = cf.field_name;
    let response_name = cf.response_name;
    let has_inst = ctx.has_field_hooks();

    // Zero-allocation borrowed introspection fast path (when no instrumentation needs raw descriptors).
    if cf.is_introspection && !has_inst {
        if field_name == "__typename" {
            return FieldStep::Ready(FieldOutcome::Value(Value::String(parent_type.name.clone())));
        }
        if parent_type.name == ctx.schema.query_type_name() {
            if field_name == "__schema" {
                let Some(objs) = IntroSchemaObjs::from_schema(ctx.schema) else {
                    return FieldStep::Ready(FieldOutcome::Value(Value::Null));
                };
                let mut plan = IntrospectionPlan::new(objs);
                let root_set = with_sub_selection_sets(cf.nodes.as_slice(), |sub_sets| {
                    plan.compile(ctx, IntroObjKind::Schema, sub_sets)
                });
                let path_node = match path {
                    ExecPath::Lazy(node) => *node,
                    ExecPath::Active(buf) => PathNode::Saved(buf.as_borrowed_slice()),
                };
                let mut cache = TypeRefCache::default();
                let outcome = execute_introspection_plan_node(
                    ctx,
                    &plan,
                    &mut cache,
                    root_set,
                    IntrospectionTarget::Schema,
                    path_node,
                );
                return FieldStep::Ready(match outcome {
                    Ok(v) => FieldOutcome::Value(v),
                    Err(NullBubble) => FieldOutcome::NullBubble,
                });
            }
            if field_name == "__type" {
                return FieldStep::Ready(execute_root_type_introspection(ctx, field_def, cf, path));
            }
        }
    }

    // Coerce arguments (0 allocations when `field_def.arguments` is empty or
    // pre-coerced for a compiled list selection).
    let arguments = match resolve_field_args(ctx, field_def, cf, path) {
        Ok(args) => args,
        Err(outcome) => return FieldStep::Ready(outcome),
    };

    let has_custom_resolver = cf.resolver.is_some();

    // Field wrappers: run the full onion chain (on_field_start -> wrap_field -> on_field_end)
    // around custom resolvers, introspection, and default property lookups,
    // unless every active wrapper opted out for this field or parent via
    // `wraps_field` / `wraps_parent`.
    if ctx.has_field_wrappers
        && any_wrapper_wraps_field(
            ctx.instrumentations,
            ctx.request_states,
            ctx.field_mask,
            parent_type,
            field_def,
            has_custom_resolver,
            path.field_depth(),
            parent_value,
        )
    {
        return execute_field_wrapped(
            ctx,
            WrappedFieldCall {
                parent_type,
                parent_value,
                cf,
                field_def,
                arguments: arguments.into_owned(),
                path,
                local,
            },
        );
    }

    // Instrumentation: field start.
    let inst_states = if ctx.has_field_callbacks {
        let p = path.as_cow();
        let mut inst_ctx = FieldInstrumentationContext {
            execution_id: ctx.execution_id,
            parent_type,
            field_def,
            response_name,
            path: p.as_ref(),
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
    } else {
        InstStates::None
    };

    // 1. Introspection (when instrumentation is active).
    if cf.is_introspection
        && let Some(intro_val) = resolve_introspection_field(
            ctx.schema,
            &parent_type.name,
            field_name,
            parent_value,
            arguments.as_ref(),
        )
    {
        return match finish_resolved_value_step(
            ctx,
            parent_type,
            field_def,
            cf,
            path,
            local,
            inst_states,
            Ok((ValueInput::Owned(intro_val), None)),
        ) {
            StepResult::Ready(o) => FieldStep::Ready(o),
            StepResult::Pending(f) => FieldStep::PendingFuture(f),
        };
    }

    // 2. Custom resolver (if registered).
    if let Some(resolver) = cf.resolver {
        let p_cow = path.as_cow();
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: parent_value,
            parent_type,
            field_def,
            field_node,
            field_nodes: cf.nodes.as_slice(),
            arguments: arguments.as_ref(),
            variables: ctx.variables,
            extensions: ctx.extensions,
            path: p_cow.as_ref(),
            data: ctx.data,
            local_context: local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };

        match resolver
            .resolve_detached_borrowed(rctx)
            .map(ResolveFuture::into_step)
        {
            Some(ResolveStep::Ready(res)) => {
                return match finish_resolved_value_step(
                    ctx,
                    parent_type,
                    field_def,
                    cf,
                    path,
                    local,
                    inst_states,
                    res.map(|rv| (ValueInput::Owned(rv.value), rv.local_updates)),
                ) {
                    StepResult::Ready(o) => FieldStep::Ready(o),
                    StepResult::Pending(f) => FieldStep::PendingFuture(f),
                };
            }
            Some(ResolveStep::Pending(fut)) => {
                drop(p_cow);
                return make_pending_detached_step(
                    FieldExecArgs {
                        ctx,
                        parent_type,
                        field_def,
                        cf,
                        local,
                    },
                    fut,
                    path,
                    inst_states,
                );
            }
            None => {
                // Out-of-line path for owned-context async resolvers (`resolve_owned`) and
                // custom `FieldResolver` implementations whose `resolve()` future may borrow
                // from `ResolveContext`. Kept out-of-line so neither `OwnedResolveContext`
                // nor the fallback `async move` state machine bloats `execute_field_step`'s
                // stack frame on deep recursive queries in debug builds.
                drop(p_cow);
                return execute_field_step_owned_or_borrowed_async(
                    FieldExecArgs {
                        ctx,
                        parent_type,
                        field_def,
                        cf,
                        local,
                    },
                    parent_value,
                    path,
                    resolver,
                    arguments.into_owned(),
                    inst_states,
                );
            }
        }
    }

    // 3. Default property resolver (zero-clone borrowed lookup!).
    let value_input = match parent_value {
        Value::Object(map) => ValueInput::Borrowed(map.get_str(field_name).unwrap_or(&NULL_VALUE)),
        Value::Typed(obj) => typed_default_field(obj.as_ref(), field_name),
        _ => ValueInput::Borrowed(&NULL_VALUE),
    };
    let local_tree =
        RootFieldLocal::for_default_field(ctx.root_field_local, field_name, || path.field_depth());
    match finish_resolved_value_step(
        ctx,
        parent_type,
        field_def,
        cf,
        path,
        local,
        inst_states,
        Ok((value_input, local_tree)),
    ) {
        StepResult::Ready(o) => FieldStep::Ready(o),
        StepResult::Pending(f) => FieldStep::PendingFuture(f),
    }
}

#[inline(never)]
pub(super) fn box_borrowed_async_fallback<'a>(
    ctx: &'a ExecCtx<'a>,
    parent_type: &'a ObjectType,
    field_def: &'a FieldDef,
    cf: &CollectedField<'a>,
    resolver: &'a Arc<dyn FieldResolver>,
    owned: OwnedResolveContext<'a>,
    inst_states: InstStates,
) -> BoxFuture<'a, FieldOutcome> {
    let OwnedResolveContext {
        parent: owned_parent,
        field_nodes,
        arguments,
        parent_path,
        local_context: owned_local,
        ..
    } = owned;
    let arguments = arguments.map_or_else(OrderedMap::new, |b| *b);
    let owned_path = parent_path.to_vec_with_trailing_field(cf.response_name);
    let saved_path = parent_path.into_default_cap_with_field(cf.response_name);
    let owned_nodes = FieldNodes::from_owned_nodes(field_nodes);
    let named_return_type = cf.named_return_type;
    let child_selection = cf.child_selection.clone();
    let response_name = cf.response_name;
    let field_name = cf.field_name;
    Box::pin(async move {
        let rctx = ResolveContext {
            schema: ctx.schema,
            parent: &owned_parent,
            parent_type,
            field_def,
            field_node: owned_nodes.first(),
            field_nodes: owned_nodes.as_slice(),
            arguments: &EMPTY_ARGS,
            variables: ctx.variables,
            extensions: ctx.extensions,
            path: &owned_path,
            data: ctx.data,
            local_context: &owned_local,
            operation: ctx.operation,
            fragments: ctx.fragments,
            errors: &ctx.errors,
            response_headers: &ctx.response_headers,
        };
        let outcome = match resolver.resolve_taking_args(rctx, arguments) {
            Ok(fut) => match fut.into_step() {
                ResolveStep::Ready(res) => res,
                ResolveStep::Pending(fut) => fut.await,
            },
            Err(arguments) => {
                let rctx = ResolveContext {
                    schema: ctx.schema,
                    parent: &owned_parent,
                    parent_type,
                    field_def,
                    field_node: owned_nodes.first(),
                    field_nodes: owned_nodes.as_slice(),
                    arguments: &arguments,
                    variables: ctx.variables,
                    extensions: ctx.extensions,
                    path: &owned_path,
                    data: ctx.data,
                    local_context: &owned_local,
                    operation: ctx.operation,
                    fragments: ctx.fragments,
                    errors: &ctx.errors,
                    response_headers: &ctx.response_headers,
                };
                match resolver.resolve(rctx).into_step() {
                    ResolveStep::Ready(res) => res,
                    ResolveStep::Pending(fut) => fut.await,
                }
            }
        };
        finish_resolved_saved_async(
            ctx,
            parent_type,
            field_def,
            response_name,
            field_name,
            owned_nodes,
            named_return_type,
            child_selection.as_deref(),
            saved_path,
            &owned_local,
            inst_states,
            outcome,
        )
        .await
    })
}
