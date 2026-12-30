//! Deferred grouped field-set execution (sync fast paths and async fallback).

use std::sync::Mutex;

use artemis_parser as ast;

use crate::coerce::{coerce_argument_values, serialize_leaf_value_owned};
use crate::error::{ErrorSink, FieldError, GraphQLError, PathSegment, SourceLocation};
use crate::executor::{
    ExecCtx, ExecuteOutcome, ExecutionResponse, FieldOutcome, StepResult, delegate_field_step,
};
use crate::incremental::__private::FastPath;
use crate::incremental::plan::{GroupedFields, active_stream};
use crate::instrumentation::{ExecuteContext, ExecutionId, run_execute_chain};
use crate::local_context::ResolvedValue;
use crate::map::OrderedMap;
use crate::resolver::{ResolveContext, ResolveStep};
use crate::timeout::Cancellation;
use crate::types::{FieldDef, ObjectType, TypeDef, TypeRef};
use crate::value::Value;

use super::handoff::IncrementalExecuteHandoff;
use super::spine::{SpineObjectCtx, execute_fields_step, same_tag};
use super::{GroupRecord, NewRecord, OpCtx, Unit, UnitOutcome, with_field};

/// A finished deferred grouped field set.
pub(crate) struct GroupDone<'a> {
    /// Path of the group's parent object, returned from `GroupRecord` so
    /// `Graph` never clones it up front.
    pub(crate) path: Vec<PathSegment>,
    /// The fields' object data, or `None` if a null bubbled to the fragment
    /// boundary (or `wrap_execute` returned non-object data; the fragments fail
    /// with `errors`).
    pub(crate) data: Option<OrderedMap<String, Value>>,
    pub(crate) errors: Vec<GraphQLError>,
    pub(crate) extensions: OrderedMap<String, Value>,
    pub(crate) records: Vec<NewRecord<'a>>,
}

/// Start a deferred grouped field set, running synchronously without boxing
/// when uninstrumented and its fields cannot suspend (no custom resolvers in
/// the selected subtree, or a single leaf field whose resolver returns
/// `ResolveStep::Ready` via `resolve_detached_borrowed`).
#[allow(clippy::too_many_lines)]
pub(crate) fn start_group_step<'a>(
    op: &'a OpCtx<'a>,
    mut record: GroupRecord<'a>,
) -> StepResult<'a, UnitOutcome<GroupDone<'a>>> {
    if op.abort_if_cancelled() {
        return StepResult::Ready(UnitOutcome::TimedOut);
    }
    if op.general
        || !op.execute_instrumentations.is_empty()
        || !op.field_instrumentations.is_empty()
    {
        return StepResult::Pending(if op.execute_instrumentations.is_empty() {
            Box::pin(run_group_uninstrumented(op, record))
        } else {
            Box::pin(run_group_instrumented(op, record))
        });
    }

    if group_has_no_custom_resolvers(op, record.parent_type, &record.fields) {
        op.hit(FastPath::InlineGroup);
        let ctx = ExecCtx {
            schema: op.schema,
            source: op.source,
            operation: op.operation,
            fragments: op.fragments,
            variables: op.variables,
            data: op.data,
            root_field_local: None,
            extensions: op.extensions,
            request_resolvers: op.resolvers,
            instrumentations: &[],
            request_states: op.request_states,
            field_mask: 0,
            field_cb_mask: 0,
            has_field_callbacks: false,
            has_field_wrappers: false,
            execution_id: ExecutionId::NONE,
            errors: ErrorSink::new(op.source),
            response_headers: crate::ResponseHeaderSink::new(),
            cancellation: op.data.get::<Cancellation>(),
        };
        let mut entries: Vec<(String, Value)> = Vec::with_capacity(record.fields.len());
        let mut bubbled = false;
        for (key, group) in record.fields {
            if ctx.is_cancelled() {
                if let Some(cancel) = ctx.cancellation {
                    cancel.trigger();
                }
                return StepResult::Ready(UnitOutcome::TimedOut);
            }
            let outcome = if let [only] = group.as_slice() {
                delegate_field_step(
                    &ctx,
                    record.parent_type,
                    record.parent_value.as_ref(),
                    key,
                    std::slice::from_ref(&only.node),
                    &record.path,
                    &record.local_context,
                )
            } else {
                let nodes: Vec<&'a ast::Field> = group.iter().map(|d| d.node).collect();
                delegate_field_step(
                    &ctx,
                    record.parent_type,
                    record.parent_value.as_ref(),
                    key,
                    &nodes,
                    &record.path,
                    &record.local_context,
                )
            };
            match outcome {
                StepResult::Ready(FieldOutcome::Value(v)) => entries.push((key.to_owned(), v)),
                StepResult::Ready(FieldOutcome::Omit) => {}
                StepResult::Ready(FieldOutcome::NullBubble) => bubbled = true,
                StepResult::Pending(_) => {
                    unreachable!("resolver-free delegable group suspended")
                }
            }
        }
        if op.abort_if_cancelled() {
            return StepResult::Ready(UnitOutcome::TimedOut);
        }
        let data = (!bubbled).then(|| OrderedMap::from_unique_entries(entries));
        return StepResult::Ready(UnitOutcome::Committed(GroupDone {
            path: record.path,
            data,
            errors: ctx.errors.into_errors(),
            extensions: OrderedMap::new(),
            records: Vec::new(),
        }));
    }

    // Single delegable leaf field with a custom resolver: call
    // `resolve_detached_borrowed` so synchronous resolvers (e.g.
    // `artemis-server`'s `SyncFn`) complete without boxing a `GroupDone`
    // future, while async resolvers hand off their future directly.
    if record.fields.len() == 1 && record.fields[0].1.len() == 1 {
        let (key, ref group) = record.fields[0];
        let node = group[0].node;
        let field_name = node.name.as_str();
        if !op.analysis.subtree_active(node)
            && active_stream(node, op.variables).is_none()
            && let Some(field_def) = op
                .schema
                .get_object_field_def(record.parent_type, field_name)
            && matches!(field_def.ty.nullable_type(), TypeRef::Named(_))
            && let Some(type_def) = op.schema.type_def(field_def.ty.type_name())
            && matches!(type_def, TypeDef::Scalar(_) | TypeDef::Enum(_))
            && let Some(resolver) = op
                .resolvers
                .and_then(|r| r.field_resolver(&record.parent_type.name, field_name))
                .or_else(|| {
                    op.schema
                        .resolvers()
                        .field_resolver(&record.parent_type.name, field_name)
                })
        {
            let field_path = with_field(&record.path, key);
            let arguments = if field_def.arguments.is_empty() {
                OrderedMap::new()
            } else {
                match coerce_argument_values(
                    op.schema,
                    &field_def.arguments,
                    &node.arguments,
                    op.variables,
                    op.source,
                ) {
                    Ok(args) => args,
                    Err(mut err) => {
                        err.path = field_path;
                        if err.locations.is_empty()
                            && let Some(src) = op.source
                        {
                            err.locations
                                .push(SourceLocation::from_span(src, node.span));
                        }
                        let data = (!field_def.ty.is_non_null()).then(|| {
                            let mut map = OrderedMap::with_capacity(1);
                            map.push_unique(key.to_owned(), Value::Null);
                            map
                        });
                        return StepResult::Ready(UnitOutcome::Committed(GroupDone {
                            path: record.path,
                            data,
                            errors: vec![*err],
                            extensions: OrderedMap::new(),
                            records: Vec::new(),
                        }));
                    }
                }
            };

            let errors = ErrorSink::new(op.source);
            let response_headers = crate::ResponseHeaderSink::new();
            let rctx = ResolveContext {
                schema: op.schema,
                parent: record.parent_value.as_ref(),
                parent_type: record.parent_type,
                field_def,
                field_node: node,
                field_nodes: std::slice::from_ref(&node),
                arguments: &arguments,
                variables: op.variables,
                extensions: op.extensions,
                path: &field_path,
                data: op.data,
                local_context: &record.local_context,
                operation: op.operation,
                fragments: op.fragments,
                errors: &errors,
                response_headers: &response_headers,
            };
            if let Some(resolved) = resolver.resolve_detached_borrowed(rctx) {
                op.hit(FastPath::SingleLeafGroup);
                let target = SingleLeafGroupTarget {
                    source: op.source,
                    path: std::mem::take(&mut record.path),
                    field_path,
                    parent_type_name: record.parent_type.name.as_str(),
                    field_def,
                    type_def,
                    key,
                    span: node.span,
                };
                return match resolved.into_step() {
                    ResolveStep::Ready(res) => {
                        if op.abort_if_cancelled() {
                            return StepResult::Ready(UnitOutcome::TimedOut);
                        }
                        StepResult::Ready(UnitOutcome::Committed(finish_single_leaf_group(
                            target, errors, res,
                        )))
                    }
                    ResolveStep::Pending(fut) => StepResult::Pending(Box::pin(async move {
                        let res = fut.await;
                        if op.abort_if_cancelled() {
                            return UnitOutcome::TimedOut;
                        }
                        UnitOutcome::Committed(finish_single_leaf_group(target, errors, res))
                    })),
                };
            }
        }
    }

    StepResult::Pending(Box::pin(run_group_uninstrumented(op, record)))
}

struct SingleLeafGroupTarget<'a> {
    source: Option<&'a str>,
    path: Vec<PathSegment>,
    field_path: Vec<PathSegment>,
    parent_type_name: &'a str,
    field_def: &'a FieldDef,
    type_def: &'a TypeDef,
    key: &'a str,
    span: ast::Span,
}

fn finish_single_leaf_group<'a>(
    target: SingleLeafGroupTarget<'a>,
    errors: ErrorSink<'_>,
    resolved: Result<ResolvedValue, FieldError>,
) -> GroupDone<'a> {
    let SingleLeafGroupTarget {
        source,
        path,
        field_path,
        parent_type_name,
        field_def,
        type_def,
        key,
        span,
    } = target;
    let mut all_errors = errors.into_errors();
    let non_null = field_def.ty.is_non_null();
    let outcome = match resolved.map(|rv| rv.value) {
        Err(err) => {
            let loc = source.map(|src| SourceLocation::from_span(src, span));
            all_errors.push(err.into_graphql_error(loc, field_path));
            if non_null { None } else { Some(Value::Null) }
        }
        Ok(Value::Null) => {
            if non_null {
                let mut err = GraphQLError::new(format!(
                    "Cannot return null for non-nullable field {parent_type_name}.{}.",
                    field_def.name
                ))
                .with_path(field_path);
                if let Some(src) = source {
                    err = err.with_location(SourceLocation::from_span(src, span));
                }
                all_errors.push(err);
                None
            } else {
                Some(Value::Null)
            }
        }
        Ok(val) => match serialize_leaf_value_owned(type_def, val) {
            Ok(serialized) => Some(serialized),
            Err(err) => {
                let loc = source.map(|src| SourceLocation::from_span(src, span));
                all_errors.push(err.into_graphql_error(loc, field_path));
                if non_null { None } else { Some(Value::Null) }
            }
        },
    };
    let data = outcome.map(|v| {
        let mut map = OrderedMap::with_capacity(1);
        map.push_unique(key.to_owned(), v);
        map
    });
    GroupDone {
        path,
        data,
        errors: all_errors,
        extensions: OrderedMap::new(),
        records: Vec::new(),
    }
}

fn has_custom_field_resolver(op: &OpCtx<'_>, type_name: &str, field_name: &str) -> bool {
    op.resolvers
        .and_then(|r| r.field_resolver(type_name, field_name))
        .is_some()
        || op
            .schema
            .resolvers()
            .field_resolver(type_name, field_name)
            .is_some()
}

fn group_has_no_custom_resolvers(
    op: &OpCtx<'_>,
    parent_type: &ObjectType,
    fields: &GroupedFields<'_>,
) -> bool {
    fields.iter().all(|(_, group)| {
        let first = &group[0];
        for d in group {
            if op.analysis.subtree_active(d.node)
                || active_stream(d.node, op.variables).is_some()
                || !same_tag(d.tag.as_ref(), first.tag.as_ref())
            {
                return false;
            }
        }
        let field_name = first.node.name.as_str();
        if field_name.starts_with("__") {
            return field_name == "__typename";
        }
        if has_custom_field_resolver(op, &parent_type.name, field_name) {
            return false;
        }
        let Some(field_def) = op.schema.get_object_field_def(parent_type, field_name) else {
            return true;
        };
        let Some(target) = op.schema.type_def(field_def.ty.type_name()) else {
            return false;
        };
        match target {
            TypeDef::Scalar(_) | TypeDef::Enum(_) => true,
            TypeDef::Object(child_obj) => group.iter().all(|d| {
                d.node
                    .selection_set
                    .as_ref()
                    .is_none_or(|ss| selection_set_has_no_custom_resolvers(op, child_obj, ss, 0))
            }),
            _ => false,
        }
    })
}

fn selection_set_has_no_custom_resolvers(
    op: &OpCtx<'_>,
    parent_type: &ObjectType,
    ss: &ast::SelectionSet,
    depth: usize,
) -> bool {
    if depth >= 4 {
        return false;
    }
    if op
        .resolvers
        .and_then(|r| r.get_type_fields(&parent_type.name))
        .is_some()
        || op
            .schema
            .resolvers()
            .get_type_fields(&parent_type.name)
            .is_some()
    {
        return false;
    }
    for sel in &ss.selections {
        match sel {
            ast::Selection::Field(field) => {
                let fname = field.name.as_str();
                if fname.starts_with("__") {
                    if fname != "__typename" {
                        return false;
                    }
                    continue;
                }
                let Some(fd) = op.schema.get_object_field_def(parent_type, fname) else {
                    continue;
                };
                match op.schema.type_def(fd.ty.type_name()) {
                    Some(TypeDef::Scalar(_) | TypeDef::Enum(_)) => {}
                    Some(TypeDef::Object(child_obj)) => {
                        if let Some(sub) = &field.selection_set
                            && !selection_set_has_no_custom_resolvers(op, child_obj, sub, depth + 1)
                        {
                            return false;
                        }
                    }
                    _ => return false,
                }
            }
            ast::Selection::InlineFragment(inline) => {
                if !selection_set_has_no_custom_resolvers(
                    op,
                    parent_type,
                    &inline.selection_set,
                    depth + 1,
                ) {
                    return false;
                }
            }
            ast::Selection::FragmentSpread(spread) => {
                let Some(frag) = op.fragments.get(spread.name.as_str()) else {
                    return false;
                };
                if !selection_set_has_no_custom_resolvers(
                    op,
                    parent_type,
                    &frag.selection_set,
                    depth + 1,
                ) {
                    return false;
                }
            }
        }
    }
    true
}

/// Execute a deferred grouped field set without `EXECUTE` hooks (small future).
async fn run_group_uninstrumented<'a>(
    op: &'a OpCtx<'a>,
    record: GroupRecord<'a>,
) -> UnitOutcome<GroupDone<'a>> {
    if op.abort_if_cancelled() {
        return UnitOutcome::TimedOut;
    }
    let unit = Unit::new(op);
    let done = run_group_body(unit, record).await;
    if op.abort_if_cancelled() {
        return UnitOutcome::TimedOut;
    }
    UnitOutcome::Committed(done)
}

/// Execute a deferred grouped field set with `EXECUTE` instrumentation hooks.
#[cold]
async fn run_group_instrumented<'a>(
    op: &'a OpCtx<'a>,
    record: GroupRecord<'a>,
) -> UnitOutcome<GroupDone<'a>> {
    let unit = Unit::new_followup(op);
    let exec_ctx = ExecuteContext {
        info: unit.info(),
        variables: op.variables,
    };
    let GroupRecord {
        path,
        parent_type,
        parent_value,
        local_context,
        fields,
        defer_set,
        defer_map,
        ..
    } = record;
    let handoff = Mutex::new(IncrementalExecuteHandoff::pending());
    let handoff_ref = &handoff;
    let path_ref = &path;
    let outcome = run_execute_chain(
        op.execute_instrumentations,
        op.request_states,
        op.execute_mask,
        exec_ctx,
        move || async move {
            handoff_ref
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .mark_running();
            let result = match execute_fields_step(
                SpineObjectCtx {
                    u: &unit,
                    object_type: parent_type,
                    path: path_ref,
                    local: &local_context,
                },
                parent_value.as_ref(),
                fields,
                &defer_set,
                &defer_map,
                false,
            ) {
                StepResult::Ready(r) => r,
                StepResult::Pending(fut) => fut.await,
            };
            let data = result.ok().map(Value::Object);
            let (errors, records) = unit.finish(path_ref, data.as_ref(), None);
            handoff_ref
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .store_records(records);
            ExecutionResponse::new(data, errors)
        },
    )
    .await;
    let response = match outcome {
        ExecuteOutcome::Committed(resp) => resp,
        ExecuteOutcome::TimedOut => return UnitOutcome::TimedOut,
    };
    let (data, records) = handoff
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .collect_group(&path, response.data);
    UnitOutcome::Committed(GroupDone {
        path,
        data,
        errors: response.errors,
        extensions: response.extensions,
        records,
    })
}

async fn run_group_body<'a>(unit: Unit<'a>, record: GroupRecord<'a>) -> GroupDone<'a> {
    let GroupRecord {
        path,
        parent_type,
        parent_value,
        local_context,
        fields,
        defer_set,
        defer_map,
        ..
    } = record;
    let result = match execute_fields_step(
        SpineObjectCtx {
            u: &unit,
            object_type: parent_type,
            path: &path,
            local: &local_context,
        },
        parent_value.as_ref(),
        fields,
        &defer_set,
        &defer_map,
        false,
    ) {
        StepResult::Ready(r) => r,
        StepResult::Pending(fut) => fut.await,
    };
    let data = result.ok().map(Value::Object);
    let (errors, records) = unit.finish(&path, data.as_ref(), None);
    let data = match data {
        Some(Value::Object(map)) => Some(map),
        _ => None,
    };
    GroupDone {
        path,
        data,
        errors,
        extensions: OrderedMap::new(),
        records,
    }
}
