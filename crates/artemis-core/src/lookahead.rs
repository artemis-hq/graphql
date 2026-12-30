//! Lazy, allocation-minimal lookahead over a GraphQL field's selection set.
//!
//! Resolvers often inspect which sub-fields a client requested before hitting a
//! downstream service or database (the `graphql-java`
//! `DataFetchingFieldSelectionSet` analog). [`SelectionSetLookahead`] wraps
//! borrowed references from [`crate::ResolveContext`] (or
//! `artemis_federation::EntityContext` / `artemis_server::Ctx`) with zero heap
//! allocation until a query method such as [`SelectionSetLookahead::contains`]
//! or [`SelectionSetLookahead::immediate_fields`] is invoked.

use std::collections::{HashMap, HashSet};
use std::fmt;

use artemis_parser as ast;

use crate::executor::{does_fragment_type_apply, should_include_directives};
use crate::map::OrderedMap;
use crate::types::{FieldDef, Schema, TypeDef};
use crate::value::Value;

/// Storage for the AST field nodes contributing to a selection set, keeping
/// borrowed slices and single-node child selections allocation-free.
#[derive(Clone)]
enum FieldNodes<'a> {
    Borrowed(&'a [&'a ast::Field]),
    One(&'a ast::Field),
    Owned(Vec<&'a ast::Field>),
}

impl<'a> FieldNodes<'a> {
    #[inline]
    fn as_slice(&self) -> &[&'a ast::Field] {
        match self {
            Self::Borrowed(nodes) => nodes,
            Self::One(node) => std::slice::from_ref(node),
            Self::Owned(nodes) => nodes.as_slice(),
        }
    }

    #[inline]
    fn first(&self) -> Option<&'a ast::Field> {
        match self {
            Self::Borrowed(nodes) => nodes.first().copied(),
            Self::One(node) => Some(node),
            Self::Owned(nodes) => nodes.first().copied(),
        }
    }

    #[inline]
    fn push(&mut self, node: &'a ast::Field) {
        match self {
            Self::Borrowed(nodes) => {
                let mut vec = Vec::with_capacity(nodes.len() + 1);
                vec.extend_from_slice(nodes);
                vec.push(node);
                *self = Self::Owned(vec);
            }
            Self::One(prev) => {
                *self = Self::Owned(vec![*prev, node]);
            }
            Self::Owned(nodes) => nodes.push(node),
        }
    }
}

/// Lazy view over the merged selection set of a GraphQL field (or `_entities`).
///
/// Constructing a [`SelectionSetLookahead`] (via
/// [`ResolveContext::selection_set`](crate::ResolveContext::selection_set),
/// `EntityContext::selection_set`, `Ctx::selection_set`, or
/// [`SelectionSetLookahead::new`]) copies only references and performs **zero**
/// heap allocations. Fragment expansion, `@skip`/`@include` evaluation, and
/// schema type-condition filtering happen lazily when query methods are called.
///
/// Path lookups ([`SelectionSetLookahead::contains`],
/// [`SelectionSetLookahead::contains_any_of`],
/// [`SelectionSetLookahead::contains_for_type`]) match against **schema field
/// names** rather than client response aliases, while [`SelectedField`] exposes
/// both [`SelectedField::name`] and [`SelectedField::response_name`] /
/// [`SelectedField::alias`].
#[derive(Clone)]
pub struct SelectionSetLookahead<'a> {
    schema: &'a Schema,
    field_nodes: FieldNodes<'a>,
    parent_return_type: &'a str,
    fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
    variables: &'a OrderedMap<String, Value>,
}

impl fmt::Debug for SelectionSetLookahead<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SelectionSetLookahead")
            .field("parent_return_type", &self.parent_return_type)
            .field("field_node_count", &self.field_nodes.as_slice().len())
            .finish()
    }
}

impl<'a> SelectionSetLookahead<'a> {
    /// Construct a lookahead view directly from raw execution/AST references.
    ///
    /// This performs zero heap allocation and can be used both with standard
    /// field resolvers and custom contexts (for example inspecting `_entities`
    /// with `parent_return_type = "_Entity"` or a concrete entity type name).
    ///
    /// ```
    /// use std::collections::HashMap;
    ///
    /// use artemis_core::{OrderedMap, Schema, SelectionSetLookahead};
    /// use artemis_parser as ast;
    ///
    /// let schema = Schema::from_sdl(
    ///     "type Query { user: User } type User { id: ID! profile: Profile } \
    ///      type Profile { bio: String }",
    /// )
    /// .unwrap();
    /// let doc = ast::parse("{ user { id ...P } } fragment P on User { profile { bio } }")
    ///     .into_result()
    ///     .unwrap();
    /// let mut fragments = HashMap::new();
    /// let mut user = None;
    /// for def in &doc.definitions {
    ///     match def {
    ///         ast::Definition::Fragment(f) => {
    ///             fragments.insert(f.name.as_str().to_owned(), f);
    ///         }
    ///         ast::Definition::Operation(op) => {
    ///             if let Some(ast::Selection::Field(f)) = op.selection_set.selections.first() {
    ///                 user = Some(f);
    ///             }
    ///         }
    ///         _ => {}
    ///     }
    /// }
    /// let user = user.unwrap();
    /// let vars = OrderedMap::new();
    /// let ss = SelectionSetLookahead::new(
    ///     &schema,
    ///     std::slice::from_ref(&user),
    ///     "User",
    ///     &fragments,
    ///     &vars,
    /// );
    /// assert!(ss.contains("profile/bio"));
    /// assert!(!ss.contains("profile/missing"));
    /// let names: Vec<_> = ss.immediate_fields().iter().map(|f| f.name()).collect();
    /// assert_eq!(names, ["id", "profile"]);
    /// ```
    #[inline]
    pub const fn new(
        schema: &'a Schema,
        field_nodes: &'a [&'a ast::Field],
        parent_return_type: &'a str,
        fragments: &'a HashMap<String, &'a ast::FragmentDefinition>,
        variables: &'a OrderedMap<String, Value>,
    ) -> Self {
        Self {
            schema,
            field_nodes: FieldNodes::Borrowed(field_nodes),
            parent_return_type,
            fragments,
            variables,
        }
    }

    /// The named GraphQL type that this selection set selects fields on
    /// (for example `"User"` or `"_Entity"`).
    #[inline]
    pub const fn parent_return_type(&self) -> &'a str {
        self.parent_return_type
    }

    /// All merged AST field nodes backing this lookahead view.
    #[inline]
    pub fn field_nodes(&self) -> &[&'a ast::Field] {
        self.field_nodes.as_slice()
    }

    /// Return `true` if no fields are selected in this selection set (for
    /// example on a scalar leaf, or when every selection is excluded by
    /// `@skip`/`@include` or non-matching fragment type conditions).
    pub fn is_empty(&self) -> bool {
        !self.has_any_immediate_field(self.parent_return_type)
    }

    /// Return `true` if a field path is selected under this selection set.
    ///
    /// Paths are slash-separated **schema field names** (aliases are ignored
    /// when matching):
    ///
    /// - `"id"` — direct field `id` on [`Self::parent_return_type`].
    /// - `"edges/node/id"` — nested field `id` inside `edges` -> `node`.
    /// - `"*"` — matches any single selected field segment (e.g. `"edges/*/id"`).
    /// - `"*Id"` / `"get*"` — simple `*` (0+ chars) and `?` (1 char) globs
    ///   within a single segment.
    /// - `"**"` — matches zero or more intermediate field segments (e.g.
    ///   `"**/id"`, `"edges/**/id"`, or `"edges/**"` requiring at least one
    ///   child field under `edges`).
    ///
    /// Empty paths and paths with empty segments (`""`, `"/a"`, `"a/"`,
    /// `"a//b"`) return `false`.
    pub fn contains(&self, field_path: &str) -> bool {
        self.contains_with_root(self.parent_return_type, field_path)
    }

    /// Return `true` if any of `paths` is selected (see [`Self::contains`]).
    pub fn contains_any_of(&self, paths: &[&str]) -> bool {
        paths.iter().any(|path| self.contains(path))
    }

    /// Return `true` if `field_path` is selected when this selection set is
    /// narrowed to `type_name` (such as an object implementing an interface or a
    /// member of a union).
    ///
    /// Accepts both single field names (e.g. `"variantId"`) and nested
    /// slash/glob paths (e.g. `"variant/price"` or `"**/price"`). Returns
    /// `false` if `type_name` is incompatible with
    /// [`Self::parent_return_type`].
    pub fn contains_for_type(&self, type_name: &str, field_path: &str) -> bool {
        let Some(root_type) = self.resolve_filter_type(type_name) else {
            return false;
        };
        self.contains_with_root(root_type, field_path)
    }

    /// Collect all immediate fields selected on [`Self::parent_return_type`],
    /// expanding fragments, evaluating `@skip`/`@include`, and merging
    /// duplicate selections across [`Self::field_nodes`] and fragments in
    /// first-seen source order.
    ///
    /// Selections sharing a response name are merged into one
    /// [`SelectedField`] only when they also resolve to the same schema field
    /// and return type. On an abstract [`Self::parent_return_type`], a
    /// covariant field selected both directly and inside `... on Concrete`
    /// therefore yields one entry per return type; use
    /// [`Self::immediate_fields_for_type`] to get the executor's merged view
    /// for a single concrete type.
    pub fn immediate_fields(&self) -> Vec<SelectedField<'a>> {
        self.collect_fields(self.parent_return_type, None)
    }

    /// Like [`Self::immediate_fields`], filtered to selections applicable to
    /// `type_name` (checked via [`Schema`] for exact matches, interface
    /// implementations, and union memberships).
    ///
    /// Returns an empty `Vec` if `type_name` is incompatible with
    /// [`Self::parent_return_type`].
    pub fn immediate_fields_for_type(&self, type_name: &str) -> Vec<SelectedField<'a>> {
        let Some(root_type) = self.resolve_filter_type(type_name) else {
            return Vec::new();
        };
        self.collect_fields(root_type, None)
    }

    fn resolve_filter_type(&self, type_name: &str) -> Option<&'a str> {
        if type_name == self.parent_return_type {
            return Some(self.parent_return_type);
        }
        let target_def = self.schema.type_def(type_name)?;
        let parent_def = self.schema.type_def(self.parent_return_type)?;
        types_compatible_defs(self.schema, parent_def, target_def).then(|| target_def.name())
    }

    fn initial_scope(&self, root_type: &'a str) -> &'a str {
        if root_type != self.parent_return_type
            && matches!(
                self.schema.type_def(self.parent_return_type),
                Some(TypeDef::Object(_))
            )
        {
            self.parent_return_type
        } else {
            root_type
        }
    }

    fn contains_with_root(&self, root_type: &'a str, field_path: &str) -> bool {
        if field_path.is_empty() {
            return false;
        }
        if !field_path.contains('/') {
            if field_path == "**" {
                return self.has_any_immediate_field(root_type);
            }
            return self.has_matching_immediate_field(root_type, field_path);
        }

        let mut segments: Vec<&str> = Vec::new();
        for seg in field_path.split('/') {
            if seg.is_empty() {
                return false;
            }
            if seg == "**" && segments.last().copied() == Some("**") {
                continue;
            }
            segments.push(seg);
        }

        let mut active_nodes = Vec::new();
        self.contains_segments(root_type, &segments, &mut active_nodes)
    }

    fn contains_segments(
        &self,
        root_type: &'a str,
        segments: &[&str],
        active_nodes: &mut Vec<*const ast::Field>,
    ) -> bool {
        let Some((&first, rest)) = segments.split_first() else {
            return false;
        };

        if first == "**" {
            if rest.is_empty() {
                return self.has_any_immediate_field(root_type);
            }
            if self.contains_segments(root_type, rest, active_nodes) {
                return true;
            }
            let children = self.collect_fields(root_type, None);
            return descend_children(&children, segments, active_nodes, true);
        }

        if rest.is_empty() {
            return self.has_matching_immediate_field(root_type, first);
        }

        let children = self.collect_fields(root_type, Some(first));
        descend_children(&children, rest, active_nodes, false)
    }

    fn has_any_immediate_field(&self, root_type: &'a str) -> bool {
        let mut found = false;
        self.visit_immediate_fields(root_type, |_, _, _| {
            found = true;
            false
        });
        found
    }

    fn has_matching_immediate_field(&self, root_type: &'a str, pattern: &str) -> bool {
        let mut found = false;
        self.visit_immediate_fields(root_type, |field, _, _| {
            if segment_matches(pattern, field.name.as_str()) {
                found = true;
                false
            } else {
                true
            }
        });
        found
    }

    fn collect_fields(
        &self,
        root_type: &'a str,
        name_pattern: Option<&str>,
    ) -> Vec<SelectedField<'a>> {
        // Key by `(response_name, schema_field_name, child_return_type)`:
        // - Identical fields with matching alias/name/return type merge AST nodes.
        // - Distinct aliases (`a: x`, `b: x`) stay separate `SelectedField`s.
        // - Disjoint union/interface members with different fields or return
        //   types preserve accurate child `parent_return_type`s.
        let mut grouped: OrderedMap<(&'a str, &'a str, &'a str), SelectedField<'a>> =
            OrderedMap::new();
        self.visit_immediate_fields(root_type, |field, scope, eff_root| {
            let name = field.name.as_str();
            if let Some(pat) = name_pattern
                && !segment_matches(pat, name)
            {
                return true;
            }
            let alias = field.alias.as_ref().map(ast::Name::as_str);
            let response_name = alias.unwrap_or(name);
            // `scope` is the most specific type known for this selection, but
            // when narrowing to an overlapping abstract type (e.g. interface
            // `Node` narrowed to interface `Named` via `*_for_type`), fields
            // selected directly on the parent are only declared on
            // `parent_return_type`, so fall back to it last.
            let field_def = self
                .schema
                .field_def(scope, name)
                .or_else(|| self.schema.field_def(eff_root, name))
                .or_else(|| self.schema.field_def(self.parent_return_type, name));
            let child_return_type = field_def.map_or("", |fd| fd.ty.type_name());
            let key = (response_name, name, child_return_type);

            if let Some(existing) = grouped.get_mut(&key) {
                existing.selection_set.field_nodes.push(field);
            } else {
                grouped.push_unique(
                    key,
                    SelectedField {
                        name,
                        response_name,
                        alias,
                        selection_set: SelectionSetLookahead {
                            schema: self.schema,
                            field_nodes: FieldNodes::One(field),
                            parent_return_type: child_return_type,
                            fragments: self.fragments,
                            variables: self.variables,
                        },
                        field_def,
                    },
                );
            }
            true
        });
        grouped.into_iter().map(|(_, v)| v).collect()
    }

    fn visit_immediate_fields<F>(&self, root_type: &'a str, mut visitor: F)
    where
        F: FnMut(&'a ast::Field, &'a str, &'a str) -> bool,
    {
        let mut state = WalkState {
            root_type,
            initial_scope: self.initial_scope(root_type),
            visited_frags: HashSet::new(),
            active_frags: Vec::new(),
            stack: Vec::new(),
        };

        for &parent_node in self.field_nodes.as_slice() {
            let Some(ss) = &parent_node.selection_set else {
                continue;
            };
            if !self.walk_selection_set(ss, &mut state, &mut visitor) {
                return;
            }
        }
    }

    fn walk_selection_set<F>(
        &self,
        ss: &'a ast::SelectionSet,
        state: &mut WalkState<'a>,
        visitor: &mut F,
    ) -> bool
    where
        F: FnMut(&'a ast::Field, &'a str, &'a str) -> bool,
    {
        let mut cur: &'a [ast::Selection] = &ss.selections;
        let mut scope = state.initial_scope;
        let mut i = 0;

        'outer: loop {
            while i < cur.len() {
                let sel = &cur[i];
                i += 1;
                match sel {
                    ast::Selection::Field(field) => {
                        if self.should_include(&field.directives)
                            && !visitor(field, scope, state.root_type)
                        {
                            return false;
                        }
                    }
                    ast::Selection::InlineFragment(inline) => {
                        if !self.should_include(&inline.directives) {
                            continue;
                        }
                        let next_scope = match &inline.type_condition {
                            Some(tc) => {
                                let Some(next) = self.fragment_scope_if_applicable(
                                    state.root_type,
                                    scope,
                                    tc.as_str(),
                                ) else {
                                    continue;
                                };
                                next
                            }
                            None => scope,
                        };
                        if i < cur.len() {
                            state.stack.push(WalkFrame::Slice(&cur[i..], scope));
                        }
                        cur = &inline.selection_set.selections;
                        scope = next_scope;
                        i = 0;
                    }
                    ast::Selection::FragmentSpread(spread) => {
                        let Some((frag, next_scope)) = self.resolve_spread(spread, scope, state)
                        else {
                            continue;
                        };
                        if i < cur.len() {
                            state.stack.push(WalkFrame::Slice(&cur[i..], scope));
                        }
                        state.stack.push(WalkFrame::LeaveFrag);
                        state.active_frags.push(spread.name.as_str());
                        cur = &frag.selection_set.selections;
                        scope = next_scope;
                        i = 0;
                    }
                }
            }

            loop {
                match state.stack.pop() {
                    Some(WalkFrame::LeaveFrag) => {
                        state.active_frags.pop();
                    }
                    Some(WalkFrame::Slice(next_slice, prev_scope)) => {
                        cur = next_slice;
                        scope = prev_scope;
                        i = 0;
                        continue 'outer;
                    }
                    None => break 'outer,
                }
            }
        }
        true
    }

    #[inline]
    fn should_include(&self, directives: &[ast::Directive]) -> bool {
        should_include_directives(self.schema, self.variables, None, directives)
    }

    fn resolve_spread(
        &self,
        spread: &'a ast::FragmentSpread,
        scope: &'a str,
        state: &mut WalkState<'a>,
    ) -> Option<(&'a ast::FragmentDefinition, &'a str)> {
        if !self.should_include(&spread.directives) {
            return None;
        }
        let fname = spread.name.as_str();
        if state.active_frags.contains(&fname) || !state.visited_frags.insert((scope, fname)) {
            return None;
        }
        let frag = *self.fragments.get(fname)?;
        let next_scope = self.fragment_scope_if_applicable(
            state.root_type,
            scope,
            frag.type_condition.as_str(),
        )?;
        Some((frag, next_scope))
    }

    fn fragment_scope_if_applicable(
        &self,
        root_type: &'a str,
        scope: &'a str,
        fragment_type: &str,
    ) -> Option<&'a str> {
        if !types_compatible(self.schema, self.parent_return_type, fragment_type) {
            return None;
        }
        if root_type != self.parent_return_type
            && !types_compatible(self.schema, root_type, fragment_type)
        {
            return None;
        }
        if scope != root_type && !types_compatible(self.schema, scope, fragment_type) {
            return None;
        }
        Some(narrow_scope(self.schema, scope, fragment_type))
    }
}

/// A single resolved field entry produced by
/// [`SelectionSetLookahead::immediate_fields`] or
/// [`SelectionSetLookahead::immediate_fields_for_type`].
#[derive(Clone)]
pub struct SelectedField<'a> {
    name: &'a str,
    response_name: &'a str,
    alias: Option<&'a str>,
    selection_set: SelectionSetLookahead<'a>,
    field_def: Option<&'a FieldDef>,
}

impl fmt::Debug for SelectedField<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SelectedField")
            .field("name", &self.name)
            .field("response_name", &self.response_name)
            .field("alias", &self.alias)
            .field("return_type", &self.return_type())
            .field("field_node_count", &self.field_nodes().len())
            .finish()
    }
}

impl<'a> SelectedField<'a> {
    /// The GraphQL schema field name (ignoring any client alias).
    #[inline]
    pub const fn name(&self) -> &'a str {
        self.name
    }

    /// The JSON response key (`alias` if present, otherwise [`Self::name`]).
    #[inline]
    pub const fn response_name(&self) -> &'a str {
        self.response_name
    }

    /// The client-specified response alias, if any.
    #[inline]
    pub const fn alias(&self) -> Option<&'a str> {
        self.alias
    }

    /// The primary AST field node (first in source order).
    #[inline]
    pub fn field_node(&self) -> &'a ast::Field {
        self.selection_set
            .field_nodes
            .first()
            .expect("SelectedField always carries at least one AST field node")
    }

    /// All merged AST field nodes contributing to this selected field.
    #[inline]
    pub fn field_nodes(&self) -> &[&'a ast::Field] {
        self.selection_set.field_nodes()
    }

    /// The schema [`FieldDef`] for this field, if found on the parent type.
    #[inline]
    pub const fn field_def(&self) -> Option<&'a FieldDef> {
        self.field_def
    }

    /// The named return type of this field (unwrapping list/non-null), if
    /// known from the schema.
    #[inline]
    pub fn return_type(&self) -> Option<&'a str> {
        self.field_def.map(|fd| fd.ty.type_name())
    }

    /// Borrow the [`SelectionSetLookahead`] over this field's child selection
    /// set (no clone; use [`Self::into_selection_set`] to take ownership).
    #[inline]
    pub const fn selection_set(&self) -> &SelectionSetLookahead<'a> {
        &self.selection_set
    }

    /// Consume this [`SelectedField`] into its child [`SelectionSetLookahead`].
    #[inline]
    pub fn into_selection_set(self) -> SelectionSetLookahead<'a> {
        self.selection_set
    }
}

enum WalkFrame<'a> {
    Slice(&'a [ast::Selection], &'a str),
    LeaveFrag,
}

struct WalkState<'a> {
    root_type: &'a str,
    initial_scope: &'a str,
    visited_frags: HashSet<(&'a str, &'a str)>,
    active_frags: Vec<&'a str>,
    stack: Vec<WalkFrame<'a>>,
}

fn descend_children(
    children: &[SelectedField<'_>],
    next_segments: &[&str],
    active_nodes: &mut Vec<*const ast::Field>,
    check_cycle: bool,
) -> bool {
    for child in children {
        let nodes = child.selection_set.field_nodes.as_slice();
        let saved_len = active_nodes.len();

        let found = if let [single] = nodes {
            let ptr = std::ptr::from_ref(*single);
            if single.selection_set.is_none()
                || (check_cycle && active_nodes.iter().any(|&seen| std::ptr::eq(seen, ptr)))
            {
                false
            } else {
                if check_cycle {
                    active_nodes.push(ptr);
                }
                child.selection_set.contains_segments(
                    child.selection_set.parent_return_type,
                    next_segments,
                    active_nodes,
                )
            }
        } else {
            let mut unvisited = Vec::with_capacity(nodes.len());
            for &node in nodes {
                let ptr = std::ptr::from_ref(node);
                if node.selection_set.is_some()
                    && (!check_cycle || !active_nodes.iter().any(|&seen| std::ptr::eq(seen, ptr)))
                {
                    if check_cycle {
                        active_nodes.push(ptr);
                    }
                    unvisited.push(node);
                }
            }
            if unvisited.is_empty() {
                false
            } else {
                let filtered = SelectionSetLookahead {
                    schema: child.selection_set.schema,
                    field_nodes: FieldNodes::Owned(unvisited),
                    parent_return_type: child.selection_set.parent_return_type,
                    fragments: child.selection_set.fragments,
                    variables: child.selection_set.variables,
                };
                filtered.contains_segments(filtered.parent_return_type, next_segments, active_nodes)
            }
        };

        active_nodes.truncate(saved_len);
        if found {
            return true;
        }
    }
    false
}

#[inline]
fn types_compatible(schema: &Schema, type_a: &str, type_b: &str) -> bool {
    if type_a == type_b {
        return true;
    }
    let (Some(def_a), Some(def_b)) = (schema.type_def(type_a), schema.type_def(type_b)) else {
        return false;
    };
    types_compatible_defs(schema, def_a, def_b)
}

#[inline]
fn types_compatible_defs(schema: &Schema, def_a: &TypeDef, def_b: &TypeDef) -> bool {
    if schema.do_type_defs_overlap(def_a, def_b) {
        return true;
    }
    // Fallback for minimal schemas where an interface implements another
    // interface without concrete object implementors declared yet.
    if let (TypeDef::Interface(ia), TypeDef::Interface(ib)) = (def_a, def_b) {
        return ia.interfaces.iter().any(|i| i == def_b.name())
            || ib.interfaces.iter().any(|i| i == def_a.name());
    }
    false
}

fn narrow_scope<'a>(schema: &'a Schema, current_scope: &'a str, fragment_type: &str) -> &'a str {
    if current_scope == fragment_type {
        return current_scope;
    }
    let Some(cur_def) = schema.type_def(current_scope) else {
        return current_scope;
    };
    if let TypeDef::Object(obj) = cur_def {
        // An object type cannot narrow further; verify applicability defensively.
        debug_assert!(does_fragment_type_apply(schema, obj, fragment_type));
        return current_scope;
    }
    let Some(frag_def) = schema.type_def(fragment_type) else {
        return current_scope;
    };
    if let (TypeDef::Interface(cur_iface), TypeDef::Interface(_)) = (cur_def, frag_def)
        && cur_iface.interfaces.iter().any(|i| i == frag_def.name())
    {
        return current_scope;
    }
    frag_def.name()
}

fn segment_matches(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return !text.is_empty();
    }
    if !pattern.contains('*') && !pattern.contains('?') {
        return pattern == text;
    }
    if pattern.is_ascii() && text.is_ascii() {
        return glob_match_slice(pattern.as_bytes(), text.as_bytes(), b'*', b'?');
    }
    let pat_chars: Vec<char> = pattern.chars().collect();
    let text_chars: Vec<char> = text.chars().collect();
    glob_match_slice(&pat_chars, &text_chars, '*', '?')
}

fn glob_match_slice<T: PartialEq + Copy>(pat: &[T], text: &[T], star: T, qmark: T) -> bool {
    let (mut pi, mut ti) = (0, 0);
    let mut star_idx: Option<usize> = None;
    let mut match_idx = 0;

    while ti < text.len() {
        if pi < pat.len() && (pat[pi] == qmark || pat[pi] == text[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < pat.len() && pat[pi] == star {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(s) = star_idx {
            pi = s + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }

    while pi < pat.len() && pat[pi] == star {
        pi += 1;
    }
    pi == pat.len()
}
