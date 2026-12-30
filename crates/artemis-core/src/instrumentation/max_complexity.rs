//! Built-in [`MaxComplexityInstrumentation`] and query complexity scoring helpers.

use std::collections::HashMap;

use artemis_parser as ast;

use super::{Instrumentation, InstrumentationPhases, ValidationCacheability};
use crate::error::GraphQLError;
use crate::map::OrderedMap;
use crate::types::{Schema, TypeDef};
use crate::value::Value;

// ---------------------------------------------------------------------------
// Built-in: MaxComplexityInstrumentation & query complexity helpers
// ---------------------------------------------------------------------------

/// Default multiplier charged for a list limit argument supplied via a variable.
const DEFAULT_VARIABLE_LIST_MULTIPLIER: usize = 100;

/// Configuration parameters for query complexity scoring.
///
/// Used by [`compute_query_complexity`], [`compute_document_complexity`], and
/// [`MaxComplexityInstrumentation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ComplexityConfig {
    /// Base cost charged for each selected field (default `1`).
    pub default_field_cost: usize,
    /// Default multiplier applied to a list field's child complexity when no
    /// limit argument (`first`, `last`, or `limit`) is present (default `1`).
    pub default_list_multiplier: usize,
    /// Multiplier charged when a list limit argument (`first`, `last`, or
    /// `limit`) is supplied via a variable that cannot be resolved to a
    /// positive integer (default `100`).
    ///
    /// The fallback actually charged is
    /// `variable_list_multiplier.max(default_list_multiplier)`, so a
    /// variable-backed limit is never cheaper than an unlimited list field.
    pub variable_list_multiplier: usize,
}

impl Default for ComplexityConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ComplexityConfig {
    /// Create a complexity configuration with the default weights
    /// (`default_field_cost = 1`, `default_list_multiplier = 1`,
    /// `variable_list_multiplier = 100`).
    pub const fn new() -> Self {
        Self {
            default_field_cost: 1,
            default_list_multiplier: 1,
            variable_list_multiplier: DEFAULT_VARIABLE_LIST_MULTIPLIER,
        }
    }

    /// Configure the base cost charged for each selected field (default `1`).
    pub const fn default_field_cost(mut self, cost: usize) -> Self {
        self.default_field_cost = cost;
        self
    }

    /// Configure the default list-field multiplier (default `1`).
    pub const fn default_list_multiplier(mut self, multiplier: usize) -> Self {
        self.default_list_multiplier = multiplier;
        self
    }

    /// Configure the multiplier charged when a list limit argument
    /// (`first`/`last`/`limit`) is supplied through a variable (default `100`).
    pub const fn variable_list_multiplier(mut self, multiplier: usize) -> Self {
        self.variable_list_multiplier = multiplier;
        self
    }

    #[inline]
    const fn unresolved_variable_multiplier(&self) -> usize {
        if self.variable_list_multiplier >= self.default_list_multiplier {
            self.variable_list_multiplier
        } else {
            self.default_list_multiplier
        }
    }
}

/// Compute the query complexity score for a single `operation` in `document`
/// against `schema`.
///
/// When `variables` is `None` (static validation mode, matching
/// [`MaxComplexityInstrumentation`]):
/// - Variable-backed list limit arguments (`first: $n`, `last: $n`, `limit: $n`)
///   use `config.variable_list_multiplier.max(config.default_list_multiplier)`.
/// - `@include` and `@skip` directives are ignored so static scoring matches
///   [`MaxComplexityInstrumentation::measure_document`].
///
/// When `variables` is `Some(vars)` (execution-time mode):
/// - Variable-backed list limit arguments resolve from `vars`, falling back to
///   the variable's constant default value in `operation.variable_definitions`
///   when absent from `vars`, or
///   `config.variable_list_multiplier.max(config.default_list_multiplier)` when
///   absent, non-positive, or non-integer.
/// - `@include(if: ...)` and `@skip(if: ...)` directives are evaluated on fields,
///   inline fragments, and fragment spreads using literal booleans, `vars`, and
///   boolean variable defaults.
///
/// All cost additions and multiplications use saturating arithmetic to avoid
/// overflow on large multipliers or limits. Fragment spreads, inline fragments,
/// and cyclic fragments are handled iteratively without unbounded recursion
/// (cyclic fragments with positive cost saturate to `usize::MAX`).
///
/// Fragment definitions are looked up in `document`, so `operation` should be
/// one of `document`'s operations. Inside
/// [`Instrumentation::wrap_execute`], pass [`super::ExecutionInfo::operation`] and
/// [`super::ExecuteContext::variables`].
///
/// # Example
///
/// ```
/// use artemis_core::{ComplexityConfig, OrderedMap, SchemaBuilder, Value, compute_query_complexity};
///
/// let schema = SchemaBuilder::new()
///     .add_sdl("type Query { users(first: Int): [User!]! } type User { id: ID! name: String! }")
///     .build()
///     .unwrap();
/// let document = artemis_parser::parse("query($n: Int) { users(first: $n) { id name } }").document;
/// let artemis_parser::Definition::Operation(operation) = &document.definitions[0] else {
///     unreachable!()
/// };
/// let config = ComplexityConfig::new();
///
/// // Static mode: `$n` is charged `variable_list_multiplier` (100).
/// assert_eq!(compute_query_complexity(&schema, &document, operation, None, &config), 1 + 100 * 2);
///
/// // Execution-time mode: `$n` resolves to 5.
/// let mut vars = OrderedMap::new();
/// vars.insert("n".to_owned(), Value::Int(5));
/// assert_eq!(
///     compute_query_complexity(&schema, &document, operation, Some(&vars), &config),
///     1 + 5 * 2
/// );
/// ```
pub fn compute_query_complexity(
    schema: &Schema,
    document: &ast::Document,
    operation: &ast::OperationDefinition,
    variables: Option<&OrderedMap<String, Value>>,
    config: &ComplexityConfig,
) -> usize {
    let eval = ComplexityEval {
        config: *config,
        variables: variables.map(|vars| (vars, operation.variable_definitions.as_slice())),
    };
    eval.measure_operation(schema, document, operation)
}

/// Compute the maximum static query complexity score across all operations in
/// `document` against `schema` (with `variables: None`).
///
/// Matches [`MaxComplexityInstrumentation::measure_document`].
pub fn compute_document_complexity(
    schema: &Schema,
    document: &ast::Document,
    config: &ComplexityConfig,
) -> usize {
    let eval = ComplexityEval {
        config: *config,
        variables: None,
    };
    eval.measure_document(schema, document)
}

/// Enforces a maximum static query complexity score during validation.
///
/// By default, each selected field contributes `1` plus the sum of its child
/// complexity; list fields can optionally multiply their child complexity by a
/// configurable factor (or by a numeric limit argument such as `first`/`limit`).
///
/// Complexity is measured statically, before variables are known. A limit
/// argument supplied through a variable (`first: $n`) is therefore charged the
/// conservative [variable list multiplier](Self::with_variable_list_multiplier)
/// (default `100`) rather than being treated as an unbounded-but-free list, so
/// clients cannot bypass the limit by moving a large page size into variables.
///
/// For execution-time complexity scoring with coerced variables (for example in
/// warning-only or header-gated middleware), see [`compute_query_complexity`]
/// and [`ComplexityConfig`].
#[derive(Debug, Clone, Copy)]
pub struct MaxComplexityInstrumentation {
    max_complexity: usize,
    config: ComplexityConfig,
}

impl MaxComplexityInstrumentation {
    /// Create a complexity limiter rejecting operations exceeding `max_complexity`.
    pub const fn new(max_complexity: usize) -> Self {
        Self {
            max_complexity,
            config: ComplexityConfig::new(),
        }
    }

    /// Replace the underlying [`ComplexityConfig`].
    pub const fn with_config(mut self, config: ComplexityConfig) -> Self {
        self.config = config;
        self
    }

    /// Return the [`ComplexityConfig`] used by this instrumentation.
    pub const fn config(&self) -> ComplexityConfig {
        self.config
    }

    /// Configure the default list-field multiplier (default `1`).
    pub const fn list_multiplier(mut self, multiplier: usize) -> Self {
        self.config = self.config.default_list_multiplier(multiplier);
        self
    }

    /// Configure the multiplier charged when a list limit argument
    /// (`first`/`last`/`limit`) is supplied through a variable (default `100`).
    ///
    /// Set this to the largest page size your resolvers accept so the static
    /// estimate is an upper bound on the real cost.
    pub const fn with_variable_list_multiplier(mut self, multiplier: usize) -> Self {
        self.config = self.config.variable_list_multiplier(multiplier);
        self
    }

    /// Compute the maximum static complexity across all operations in `document`.
    pub fn measure_document(&self, schema: &Schema, document: &ast::Document) -> usize {
        compute_document_complexity(schema, document, &self.config)
    }
}

#[derive(Clone, Copy)]
struct ComplexityEval<'a> {
    config: ComplexityConfig,
    variables: Option<(&'a OrderedMap<String, Value>, &'a [ast::VariableDefinition])>,
}

impl ComplexityEval<'_> {
    fn measure_operation(
        &self,
        schema: &Schema,
        document: &ast::Document,
        operation: &ast::OperationDefinition,
    ) -> usize {
        let frags = crate::depth::FragTable::from_document(document);
        let parent = schema
            .root_type(operation.operation_type)
            .and_then(|o| schema.type_def(&o.name));
        if frags.is_empty() {
            return self.collect_cost_plain(schema, parent, &operation.selection_set);
        }

        let mut memo = crate::depth::FragMemo::new();
        if let Some(op_cost) =
            self.measure_cost_dag(schema, parent, &operation.selection_set, &frags, &mut memo)
        {
            return op_cost;
        }

        self.measure_cyclic_for_operations(schema, document, std::iter::once(operation))
    }

    fn measure_document(&self, schema: &Schema, document: &ast::Document) -> usize {
        let frags = crate::depth::FragTable::from_document(document);
        if frags.is_empty() {
            let mut max_seen = 0usize;
            for def in &document.definitions {
                if let ast::Definition::Operation(op) = def {
                    let parent = schema
                        .root_type(op.operation_type)
                        .and_then(|o| schema.type_def(&o.name));
                    let op_cost = self.collect_cost_plain(schema, parent, &op.selection_set);
                    max_seen = max_seen.max(op_cost);
                }
            }
            return max_seen;
        }

        let mut memo = crate::depth::FragMemo::new();
        let mut max_seen = 0usize;
        let mut had_cycle = false;
        for def in &document.definitions {
            if let ast::Definition::Operation(op) = def {
                let parent = schema
                    .root_type(op.operation_type)
                    .and_then(|o| schema.type_def(&o.name));
                if let Some(op_cost) =
                    self.measure_cost_dag(schema, parent, &op.selection_set, &frags, &mut memo)
                {
                    max_seen = max_seen.max(op_cost);
                } else {
                    had_cycle = true;
                    break;
                }
            }
        }
        if !had_cycle {
            return max_seen;
        }

        let ops = document.definitions.iter().filter_map(|def| match def {
            ast::Definition::Operation(op) => Some(op),
            _ => None,
        });
        self.measure_cyclic_for_operations(schema, document, ops)
    }

    #[cold]
    fn measure_cyclic_for_operations<'a>(
        &self,
        schema: &Schema,
        document: &ast::Document,
        operations: impl Iterator<Item = &'a ast::OperationDefinition>,
    ) -> usize {
        let frag_index = FragmentIndex::from_document(document);
        let frag_nodes: Vec<(usize, Vec<(usize, usize)>)> = frag_index
            .defs
            .iter()
            .map(|frag| {
                let mut edges = Vec::new();
                let own_cost = self.collect_cost(
                    schema,
                    schema.type_def(frag.type_condition.as_str()),
                    &frag.selection_set,
                    &frag_index.by_name,
                    1,
                    &mut edges,
                );
                (own_cost, edges)
            })
            .collect();

        let frag_costs = solve_fragment_costs(&frag_nodes);

        let mut max_seen = 0usize;
        let mut edges = Vec::new();
        for op in operations {
            let parent = schema
                .root_type(op.operation_type)
                .and_then(|o| schema.type_def(&o.name));
            edges.clear();
            let own_cost = self.collect_cost(
                schema,
                parent,
                &op.selection_set,
                &frag_index.by_name,
                1,
                &mut edges,
            );
            let mut op_cost = own_cost;
            for &(target, mult) in &edges {
                op_cost = op_cost.saturating_add(mult.saturating_mul(frag_costs[target]));
            }
            max_seen = max_seen.max(op_cost);
        }
        max_seen
    }

    #[inline]
    fn should_include(&self, directives: &[ast::Directive]) -> bool {
        if directives.is_empty() {
            return true;
        }
        let Some((vars, var_defs)) = self.variables else {
            return true;
        };
        should_include_for_complexity(directives, vars, var_defs)
    }

    fn resolve_variable_limit(&self, var_name: &str) -> usize {
        let fallback = self.config.unresolved_variable_multiplier();
        let Some((vars, var_defs)) = self.variables else {
            return fallback;
        };
        if let Some(val) = vars.get_str(var_name) {
            return match val {
                Value::Int(n) if *n > 0 => usize::try_from(*n).unwrap_or(usize::MAX),
                _ => fallback,
            };
        }
        var_defs
            .iter()
            .find(|vd| vd.name.as_str() == var_name)
            .and_then(|vd| vd.default_value.as_ref())
            .and_then(|dv| match &dv.kind {
                ast::ValueKind::Int(s) if !s.starts_with('-') => match s.parse::<usize>() {
                    Ok(0) => None,
                    Ok(n) => Some(n),
                    Err(_) => Some(usize::MAX),
                },
                _ => None,
            })
            .unwrap_or(fallback)
    }

    #[inline]
    fn field_cost_step<'a>(
        &self,
        schema: &'a Schema,
        cur_parent: Option<&'a TypeDef>,
        field: &ast::Field,
        cur_mult: usize,
    ) -> (usize, Option<&'a TypeDef>, usize) {
        let has_sub = field.selection_set.is_some();
        let fdef = cur_parent.and_then(|p| schema.get_type_field_def(p, field.name.as_str()));
        let is_list = fdef
            .as_ref()
            .is_some_and(|fd| fd.ty.nullable_type().is_list());
        let child_parent = if has_sub {
            fdef.as_ref()
                .and_then(|fd| schema.type_def(fd.ty.type_name()))
                .filter(|t| t.is_composite_type())
        } else {
            None
        };

        let field_multiplier = if is_list {
            match extract_limit_arg(field) {
                Some(LimitArg::Literal(n)) => n,
                Some(LimitArg::Variable(var_name)) => self.resolve_variable_limit(var_name),
                None => self.config.default_list_multiplier,
            }
        } else {
            1
        };

        let self_cost = cur_mult.saturating_mul(self.config.default_field_cost);
        let child_multiplier = cur_mult.saturating_mul(field_multiplier);
        (self_cost, child_parent, child_multiplier)
    }

    fn collect_cost_plain<'a>(
        &self,
        schema: &'a Schema,
        parent_type: Option<&'a TypeDef>,
        ss: &'a ast::SelectionSet,
    ) -> usize {
        let mut total = 0usize;
        let mut stack = crate::depth::InlineStack::<
            (Option<&'a TypeDef>, &'a ast::SelectionSet, usize),
            32,
        >::new((None, ss, 0));
        stack.push((parent_type, ss, 1));
        while let Some((cur_parent, cur_ss, cur_mult)) = stack.pop() {
            for sel in &cur_ss.selections {
                match sel {
                    ast::Selection::Field(field) => {
                        if !self.should_include(&field.directives) {
                            continue;
                        }
                        let (self_cost, child_parent, child_mult) =
                            self.field_cost_step(schema, cur_parent, field, cur_mult);
                        total = total.saturating_add(self_cost);
                        if let Some(sub) = &field.selection_set
                            && child_mult > 0
                        {
                            stack.push((child_parent, sub, child_mult));
                        }
                    }
                    ast::Selection::InlineFragment(inline) => {
                        if !self.should_include(&inline.directives) {
                            continue;
                        }
                        let next_parent = inline
                            .type_condition
                            .as_ref()
                            .map_or(cur_parent, |tc| schema.type_def(tc.as_str()));
                        stack.push((next_parent, &inline.selection_set, cur_mult));
                    }
                    ast::Selection::FragmentSpread(_) => {}
                }
            }
        }
        total
    }

    #[expect(clippy::too_many_lines)]
    fn measure_cost_dag<'a>(
        &self,
        schema: &'a Schema,
        parent_type: Option<&'a TypeDef>,
        ss: &'a ast::SelectionSet,
        frags: &crate::depth::FragTable<'a>,
        memo: &mut crate::depth::FragMemo,
    ) -> Option<usize> {
        #[derive(Clone, Copy)]
        enum CostWork<'a> {
            Sels {
                parent_type: Option<&'a TypeDef>,
                sels: &'a [ast::Selection],
                mult: usize,
            },
            EndFrag {
                id: usize,
                edge_mult: usize,
                saved_total: usize,
            },
        }

        let mut stack = crate::depth::InlineStack::<CostWork<'a>, 24>::new(CostWork::Sels {
            parent_type: None,
            sels: &[],
            mult: 0,
        });
        stack.push(CostWork::Sels {
            parent_type,
            sels: &ss.selections,
            mult: 1,
        });
        let mut cur_total = 0usize;

        while let Some(work) = stack.pop() {
            match work {
                CostWork::EndFrag {
                    id,
                    edge_mult,
                    saved_total,
                } => {
                    let frag_cost = cur_total;
                    memo.set_done(id, frag_cost);
                    cur_total = saved_total.saturating_add(edge_mult.saturating_mul(frag_cost));
                }
                CostWork::Sels {
                    parent_type: cur_parent,
                    sels,
                    mult: cur_mult,
                } => {
                    let mut i = 0;
                    while i < sels.len() {
                        let sel = &sels[i];
                        i += 1;
                        match sel {
                            ast::Selection::Field(field) => {
                                if !self.should_include(&field.directives) {
                                    continue;
                                }
                                let (self_cost, child_parent, child_mult) =
                                    self.field_cost_step(schema, cur_parent, field, cur_mult);
                                cur_total = cur_total.saturating_add(self_cost);
                                if let Some(sub) = &field.selection_set
                                    && child_mult > 0
                                {
                                    stack.push(CostWork::Sels {
                                        parent_type: child_parent,
                                        sels: &sub.selections,
                                        mult: child_mult,
                                    });
                                }
                            }
                            ast::Selection::InlineFragment(inline) => {
                                if !self.should_include(&inline.directives) {
                                    continue;
                                }
                                let next_parent = inline
                                    .type_condition
                                    .as_ref()
                                    .map_or(cur_parent, |tc| schema.type_def(tc.as_str()));
                                stack.push(CostWork::Sels {
                                    parent_type: next_parent,
                                    sels: &inline.selection_set.selections,
                                    mult: cur_mult,
                                });
                            }
                            ast::Selection::FragmentSpread(spread) => {
                                if cur_mult == 0 || !self.should_include(&spread.directives) {
                                    continue;
                                }
                                let Some(frag) = frags.get(spread.name.as_str()) else {
                                    continue;
                                };
                                let ptr = std::ptr::from_ref(frag).addr();
                                if let Some(state) = memo.get(ptr) {
                                    match state {
                                        crate::depth::FragMetricState::Done(frag_cost) => {
                                            cur_total = cur_total
                                                .saturating_add(cur_mult.saturating_mul(frag_cost));
                                        }
                                        crate::depth::FragMetricState::Visiting => return None,
                                    }
                                } else {
                                    let id = memo.insert_visiting(ptr);
                                    if i < sels.len() {
                                        stack.push(CostWork::Sels {
                                            parent_type: cur_parent,
                                            sels: &sels[i..],
                                            mult: cur_mult,
                                        });
                                    }
                                    stack.push(CostWork::EndFrag {
                                        id,
                                        edge_mult: cur_mult,
                                        saved_total: cur_total,
                                    });
                                    cur_total = 0;
                                    stack.push(CostWork::Sels {
                                        parent_type: schema.type_def(frag.type_condition.as_str()),
                                        sels: &frag.selection_set.selections,
                                        mult: 1,
                                    });
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }

        Some(cur_total)
    }

    fn collect_cost<'a>(
        &self,
        schema: &'a Schema,
        parent_type: Option<&'a TypeDef>,
        ss: &'a ast::SelectionSet,
        frag_ids: &HashMap<&str, usize>,
        enclosing_multiplier: usize,
        edges: &mut Vec<(usize, usize)>,
    ) -> usize {
        let mut total = 0usize;
        let mut stack = crate::depth::InlineStack::<
            (Option<&'a TypeDef>, &'a ast::SelectionSet, usize),
            32,
        >::new((None, ss, 0));
        stack.push((parent_type, ss, enclosing_multiplier));
        while let Some((cur_parent, cur_ss, cur_mult)) = stack.pop() {
            for sel in &cur_ss.selections {
                match sel {
                    ast::Selection::Field(field) => {
                        if !self.should_include(&field.directives) {
                            continue;
                        }
                        let (self_cost, child_parent, child_multiplier) =
                            self.field_cost_step(schema, cur_parent, field, cur_mult);
                        total = total.saturating_add(self_cost);
                        if let Some(sub) = &field.selection_set
                            && child_multiplier > 0
                        {
                            stack.push((child_parent, sub, child_multiplier));
                        }
                    }
                    ast::Selection::InlineFragment(inline) => {
                        if !self.should_include(&inline.directives) {
                            continue;
                        }
                        let next_parent = inline
                            .type_condition
                            .as_ref()
                            .map_or(cur_parent, |tc| schema.type_def(tc.as_str()));
                        stack.push((next_parent, &inline.selection_set, cur_mult));
                    }
                    ast::Selection::FragmentSpread(spread) => {
                        if cur_mult > 0
                            && self.should_include(&spread.directives)
                            && let Some(&target) = frag_ids.get(spread.name.as_str())
                        {
                            edges.push((target, cur_mult));
                        }
                    }
                }
            }
        }
        total
    }
}

fn should_include_for_complexity(
    directives: &[ast::Directive],
    vars: &OrderedMap<String, Value>,
    var_defs: &[ast::VariableDefinition],
) -> bool {
    for dir in directives {
        match dir.name.as_str() {
            "skip" if resolve_bool_if_arg(&dir.arguments, vars, var_defs) == Some(true) => {
                return false;
            }
            "include" if resolve_bool_if_arg(&dir.arguments, vars, var_defs) == Some(false) => {
                return false;
            }
            _ => {}
        }
    }
    true
}

fn resolve_bool_if_arg(
    args: &[ast::Argument],
    vars: &OrderedMap<String, Value>,
    var_defs: &[ast::VariableDefinition],
) -> Option<bool> {
    let arg = args.iter().find(|a| a.name.as_str() == "if")?;
    match &arg.value.kind {
        ast::ValueKind::Boolean(b) => Some(*b),
        ast::ValueKind::Variable(v) => {
            if let Some(val) = vars.get_str(v.as_str()) {
                val.as_bool()
            } else {
                var_defs
                    .iter()
                    .find(|vd| vd.name.as_str() == v.as_str())
                    .and_then(|vd| vd.default_value.as_ref())
                    .and_then(|dv| match &dv.kind {
                        ast::ValueKind::Boolean(b) => Some(*b),
                        _ => None,
                    })
            }
        }
        _ => None,
    }
}

/// A `first`/`last`/`limit` argument as seen by the complexity estimator.
enum LimitArg<'a> {
    /// An integer literal (`first: 10`).
    Literal(usize),
    /// A variable (`first: $n`) resolved at execution time or charged the
    /// static fallback multiplier during validation.
    Variable(&'a str),
}

fn extract_limit_arg(field: &ast::Field) -> Option<LimitArg<'_>> {
    for arg in &field.arguments {
        if !matches!(arg.name.as_str(), "first" | "last" | "limit") {
            continue;
        }
        match &arg.value.kind {
            ast::ValueKind::Int(s) => {
                // An out-of-range literal saturates rather than falling back to `1`.
                return Some(LimitArg::Literal(
                    s.parse::<usize>()
                        .unwrap_or(if s.starts_with('-') { 0 } else { usize::MAX }),
                ));
            }
            ast::ValueKind::Variable(name) => return Some(LimitArg::Variable(name.as_str())),
            _ => {}
        }
    }
    None
}

impl Instrumentation for MaxComplexityInstrumentation {
    fn phases(&self) -> InstrumentationPhases {
        InstrumentationPhases::VALIDATE
    }

    fn validation_cacheability(&self) -> ValidationCacheability {
        ValidationCacheability::DocumentOnly
    }

    fn on_validate_end(
        &self,
        schema: &Schema,
        document: &ast::Document,
        errors: &mut Vec<GraphQLError>,
    ) {
        let complexity = self.measure_document(schema, document);
        if complexity > self.max_complexity {
            errors.push(GraphQLError::new(format!(
                "Query complexity {complexity} exceeds maximum allowed complexity of {}.",
                self.max_complexity
            )));
        }
    }
}

struct FragmentIndex<'a> {
    defs: Vec<&'a ast::FragmentDefinition>,
    by_name: HashMap<&'a str, usize>,
}

impl<'a> FragmentIndex<'a> {
    fn from_document(document: &'a ast::Document) -> Self {
        let mut defs = Vec::new();
        let mut by_name = HashMap::new();
        for def in &document.definitions {
            if let ast::Definition::Fragment(frag) = def
                && !by_name.contains_key(frag.name.as_str())
            {
                let id = defs.len();
                by_name.insert(frag.name.as_str(), id);
                defs.push(frag);
            }
        }
        Self { defs, by_name }
    }
}

fn solve_fragment_costs(nodes: &[(usize, Vec<(usize, usize)>)]) -> Vec<usize> {
    let mut costs = vec![0usize; nodes.len()];
    let mut in_scc: Vec<bool> = Vec::new();

    crate::depth::for_each_scc_reverse_topo(nodes, |scc| {
        let is_cyclic = scc.len() > 1
            || (scc.len() == 1 && nodes[scc[0]].1.iter().any(|&(target, _)| target == scc[0]));

        if !is_cyclic {
            let u = scc[0];
            let mut total = nodes[u].0;
            for &(target, mult) in &nodes[u].1 {
                total = total.saturating_add(mult.saturating_mul(costs[target]));
            }
            costs[u] = total;
            return;
        }

        if in_scc.is_empty() {
            in_scc.resize(nodes.len(), false);
        }

        // Cyclic SCC: if any node in the cycle contributes positive cost (directly
        // or via an outgoing acyclic edge), unrolling the cycle has unbounded cost.
        for &u in scc {
            in_scc[u] = true;
        }

        let mut has_positive_cost = false;
        for &u in scc {
            if nodes[u].0 > 0 {
                has_positive_cost = true;
            }
            for &(target, mult) in &nodes[u].1 {
                if !in_scc[target] && mult.saturating_mul(costs[target]) > 0 {
                    has_positive_cost = true;
                }
            }
        }

        let scc_cost = if has_positive_cost { usize::MAX } else { 0 };
        for &u in scc {
            costs[u] = scc_cost;
            in_scc[u] = false;
        }
    });

    costs
}
