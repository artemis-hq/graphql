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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use artemis_parser as ast;

    use super::*;
    use crate::{ExecutionRequest, SchemaBuilder, execute};

    fn block_on<F: std::future::Future>(fut: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(fut)
    }

    fn test_schema<F>(sdl: &str, root_field: &str, inspect: F) -> Schema
    where
        F: Fn(SelectionSetLookahead<'_>) + Send + Sync + 'static,
    {
        let inspect = Arc::new(inspect);
        SchemaBuilder::new()
            .add_sdl(sdl)
            .sync_resolver("Query", root_field, move |ctx| {
                let lookahead = ctx.selection_set();
                inspect(lookahead);
                Ok(Value::Null)
            })
            .build()
            .expect("valid schema")
    }

    fn run_query(schema: &Schema, query: &str, vars: OrderedMap<String, Value>) {
        let mut req = ExecutionRequest::new(query);
        req.variables = vars;
        let resp = block_on(execute(schema, req));
        assert!(resp.errors.is_empty(), "errors: {:?}", resp.errors);
    }

    const DIRECT_SDL: &str = r"
        type Query { viewer: Viewer }
        type Viewer {
            id: ID!
            userId: ID!
            displayName: String!
            edges: [Edge!]!
            a: LevelA
        }
        type Edge { cursor: String! node: Node! }
        type Node { id: ID! title: String! }
        type LevelA { b: LevelB }
        type LevelB { c: String! }
    ";

    #[test]
    fn direct_fields_and_aliases() {
        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let cap_clone = Arc::clone(&captured);

        let schema = test_schema(DIRECT_SDL, "viewer", move |ss| {
            assert_eq!(ss.parent_return_type(), "Viewer");
            assert_eq!(ss.field_nodes().len(), 1);
            assert!(!ss.is_empty());
            assert!(format!("{ss:?}").contains("Viewer"));

            // Aliased field matches by schema field name, NOT alias.
            assert!(ss.contains("displayName"));
            assert!(!ss.contains("handle"));

            let fields = ss.immediate_fields();
            let mut summary = cap_clone.lock().expect("lock");
            for f in &fields {
                summary.push(format!(
                    "{}:{}:{}",
                    f.name(),
                    f.response_name(),
                    f.alias().unwrap_or("-")
                ));
                assert!(format!("{f:?}").contains(f.name()));
            }

            let handle_field = fields
                .iter()
                .find(|f| f.response_name() == "handle")
                .expect("aliased displayName");
            assert_eq!(handle_field.name(), "displayName");
            assert_eq!(handle_field.alias(), Some("handle"));
            assert_eq!(handle_field.return_type(), Some("String"));
            assert!(handle_field.field_def().is_some());
            assert!(handle_field.selection_set().is_empty());

            let a_fields: Vec<_> = fields.into_iter().filter(|f| f.name() == "a").collect();
            assert_eq!(a_fields.len(), 2);
            assert_eq!(a_fields[0].response_name(), "firstA");
            assert_eq!(a_fields[1].response_name(), "secondA");
            assert!(a_fields[0].selection_set().contains("b/c"));
            assert!(!a_fields[1].selection_set().contains("b/c"));
            assert!(a_fields[1].selection_set().contains("b"));
        });

        run_query(
            &schema,
            r"
            {
                viewer {
                    userId
                    handle: displayName
                    firstA: a { b { c } }
                    secondA: a { b { __typename } }
                }
            }
            ",
            OrderedMap::new(),
        );

        let recorded = captured.lock().expect("lock");
        assert_eq!(
            *recorded,
            vec![
                "userId:userId:-",
                "displayName:handle:handle",
                "a:firstA:firstA",
                "a:secondA:secondA",
            ]
        );
    }

    #[test]
    fn nested_paths_globs_and_contains_any_of() {
        let checked = Arc::new(Mutex::new(false));
        let flag = Arc::clone(&checked);

        let schema = test_schema(DIRECT_SDL, "viewer", move |ss| {
            assert!(ss.contains("edges/node/id"));
            assert!(ss.contains("a/b/c"));
            assert!(!ss.contains("a/b/missing"));
            assert!(!ss.contains("edges/node/missing"));

            // Invalid/empty paths always return false.
            assert!(!ss.contains(""));
            assert!(!ss.contains("/"));
            assert!(!ss.contains("/id"));
            assert!(!ss.contains("id/"));
            assert!(!ss.contains("a//b"));

            // Single-segment and intra-segment globs.
            assert!(ss.contains("*"));
            assert!(ss.contains("*Id"));
            assert!(ss.contains("display*"));
            assert!(ss.contains("user?d"));
            assert!(!ss.contains("missing*"));
            assert!(ss.contains("edges/*/id"));
            assert!(!ss.contains("edges/*/missing"));

            // Multi-segment `**` globbing.
            assert!(ss.contains("**"));
            assert!(ss.contains("**/id"));
            assert!(ss.contains("**/c"));
            assert!(ss.contains("edges/**/id"));
            assert!(ss.contains("edges/**"));
            assert!(!ss.contains("displayName/**"));
            assert!(!ss.contains("**/notSelected"));

            assert!(ss.contains_any_of(&["missing", "a/b/c"]));
            assert!(!ss.contains_any_of(&["missing", "edges/node/missing"]));

            let edges = ss
                .immediate_fields()
                .into_iter()
                .find(|f| f.name() == "edges")
                .expect("edges");
            assert_eq!(edges.return_type(), Some("Edge"));
            let edge_ss = edges.into_selection_set();
            assert!(edge_ss.contains("node/id"));
            assert!(!edge_ss.contains("cursor"));

            *flag.lock().expect("lock") = true;
        });

        run_query(
            &schema,
            r"
            {
                viewer {
                    userId
                    displayName
                    edges {
                        node { id }
                    }
                    a { b { c } }
                }
            }
            ",
            OrderedMap::new(),
        );
        assert!(*checked.lock().expect("lock"));
    }

    const FRAGMENT_SDL: &str = r"
        type Query { node: Node }
        type Node {
            id: ID!
            title: String
            child: Node
            meta: Meta
        }
        type Meta { tag: String author: Author }
        type Author { name: String }
    ";

    #[test]
    fn named_and_nested_fragments() {
        let checked = Arc::new(Mutex::new(false));
        let checked_clone = Arc::clone(&checked);

        let schema = test_schema(FRAGMENT_SDL, "node", move |ss| {
            assert!(ss.contains("id"));
            assert!(ss.contains("title"));
            assert!(ss.contains("meta/tag"));
            assert!(ss.contains("meta/author/name"));
            assert!(ss.contains("**/author/name"));
            assert!(!ss.contains("child"));

            let names: Vec<_> = ss
                .immediate_fields()
                .into_iter()
                .map(|f| f.name())
                .collect();
            assert_eq!(names, vec!["id", "meta", "title"]);
            *checked_clone.lock().expect("lock") = true;
        });

        run_query(
            &schema,
            r"
            {
                node {
                    ...Outer
                    ... { title }
                }
            }
            fragment Outer on Node {
                id
                ...InnerMeta
            }
            fragment InnerMeta on Node {
                meta {
                    ...MetaFields
                }
            }
            fragment MetaFields on Meta {
                tag
                author { ...AuthorFields }
            }
            fragment AuthorFields on Author {
                name
            }
            ",
            OrderedMap::new(),
        );
        assert!(*checked.lock().expect("lock"));
    }

    #[test]
    fn cyclic_fragments_and_field_cycle_guard() {
        let schema = Schema::from_sdl(FRAGMENT_SDL).expect("schema");
        let doc = ast::parse(
            r"
            query {
                node {
                    ...CycleA
                    ...FieldCycle
                }
            }
            fragment CycleA on Node { id ...CycleB }
            fragment CycleB on Node { title ...CycleA }
            fragment FieldCycle on Node {
                child {
                    ...FieldCycle
                }
            }
            ",
        )
        .into_result()
        .expect("parse");

        let mut fragments = HashMap::new();
        let mut root_field = None;
        for def in &doc.definitions {
            match def {
                ast::Definition::Fragment(f) => {
                    fragments.insert(f.name.as_str().to_owned(), f);
                }
                ast::Definition::Operation(op) => {
                    if let Some(ast::Selection::Field(f)) = op.selection_set.selections.first() {
                        root_field = Some(f);
                    }
                }
                _ => {}
            }
        }
        let field = root_field.expect("root field");
        let vars = OrderedMap::new();
        let lookahead = SelectionSetLookahead::new(
            &schema,
            std::slice::from_ref(&field),
            "Node",
            &fragments,
            &vars,
        );
        assert!(lookahead.contains("id"));
        assert!(lookahead.contains("title"));
        assert!(lookahead.contains("child/child/child"));
        assert!(!lookahead.contains("**/missing"));
        assert!(!lookahead.contains("child/**/missing"));
    }

    const TYPE_COND_SDL: &str = r"
        type Query {
            node: Node
            search: SearchResult
            covariant: Node
        }
        interface Named { name: String! }
        interface Node implements Named {
            id: ID!
            name: String!
            related: Node
        }
        type ConcreteA implements Node & Named {
            id: ID!
            name: String!
            onlyA: String!
            nested: ConcreteANested
            related: ConcreteA
        }
        type ConcreteANested { deepA: Int! }
        type ConcreteB implements Node & Named {
            id: ID!
            name: String!
            onlyB: Int!
            related: ConcreteB
        }
        type Book { title: String! item: BookDetail }
        type Movie { duration: Int! item: MovieDetail }
        type BookDetail { isbn: String! }
        type MovieDetail { studio: String! }
        union SearchResult = Book | Movie
        type Unrelated { x: String }
    ";

    #[test]
    fn interface_type_condition_filtering() {
        let iface_checked = Arc::new(Mutex::new(false));
        let iface_flag = Arc::clone(&iface_checked);
        let iface_schema = test_schema(TYPE_COND_SDL, "node", move |ss| {
            let all: Vec<_> = ss
                .immediate_fields()
                .into_iter()
                .map(|f| f.name())
                .collect();
            assert_eq!(all, vec!["id", "name", "onlyA", "nested", "onlyB"]);

            let a_fields: Vec<_> = ss
                .immediate_fields_for_type("ConcreteA")
                .into_iter()
                .map(|f| f.name())
                .collect();
            assert_eq!(a_fields, vec!["id", "name", "onlyA", "nested"]);

            let b_fields: Vec<_> = ss
                .immediate_fields_for_type("ConcreteB")
                .into_iter()
                .map(|f| f.name())
                .collect();
            assert_eq!(b_fields, vec!["id", "name", "onlyB"]);

            assert!(ss.contains_for_type("ConcreteA", "id"));
            assert!(ss.contains_for_type("ConcreteA", "name"));
            assert!(ss.contains_for_type("ConcreteA", "onlyA"));
            assert!(ss.contains_for_type("ConcreteA", "nested/deepA"));
            assert!(!ss.contains_for_type("ConcreteA", "onlyB"));

            assert!(ss.contains_for_type("ConcreteB", "onlyB"));
            assert!(!ss.contains_for_type("ConcreteB", "onlyA"));
            assert!(!ss.contains_for_type("ConcreteB", "nested/deepA"));

            assert!(ss.immediate_fields_for_type("Unrelated").is_empty());
            assert!(ss.immediate_fields_for_type("NoSuchType").is_empty());
            assert!(!ss.contains_for_type("Unrelated", "id"));
            assert!(!ss.contains_for_type("NoSuchType", "id"));

            *iface_flag.lock().expect("lock") = true;
        });

        run_query(
            &iface_schema,
            r"
            {
                node {
                    id
                    ... on Named { name }
                    ... on ConcreteA {
                        onlyA
                        nested { deepA }
                    }
                    ...FragB
                }
            }
            fragment FragB on ConcreteB {
                onlyB
            }
            ",
            OrderedMap::new(),
        );
        assert!(*iface_checked.lock().expect("lock"));
    }

    #[test]
    fn union_type_condition_filtering() {
        let union_checked = Arc::new(Mutex::new(false));
        let union_flag = Arc::clone(&union_checked);
        let union_schema = test_schema(TYPE_COND_SDL, "search", move |ss| {
            assert!(ss.contains("title"));
            assert!(ss.contains("duration"));
            assert!(ss.contains("item/isbn"));
            assert!(ss.contains("item/studio"));

            let book_fields: Vec<_> = ss
                .immediate_fields_for_type("Book")
                .into_iter()
                .map(|f| (f.name(), f.return_type()))
                .collect();
            assert_eq!(
                book_fields,
                vec![
                    ("__typename", Some("String")),
                    ("title", Some("String")),
                    ("item", Some("BookDetail")),
                ]
            );
            assert!(ss.contains_for_type("Book", "item/isbn"));
            assert!(!ss.contains_for_type("Book", "item/studio"));
            assert!(!ss.contains_for_type("Book", "duration"));

            let movie_fields: Vec<_> = ss
                .immediate_fields_for_type("Movie")
                .into_iter()
                .map(|f| (f.name(), f.return_type()))
                .collect();
            assert_eq!(
                movie_fields,
                vec![
                    ("__typename", Some("String")),
                    ("duration", Some("Int")),
                    ("item", Some("MovieDetail")),
                ]
            );
            assert!(ss.contains_for_type("Movie", "item/studio"));
            assert!(!ss.contains_for_type("Movie", "item/isbn"));
            assert!(!ss.contains_for_type("Movie", "title"));

            *union_flag.lock().expect("lock") = true;
        });

        run_query(
            &union_schema,
            r"
            {
                search {
                    __typename
                    ... on Book {
                        title
                        item { isbn }
                    }
                    ... on Movie {
                        duration
                        item { studio }
                    }
                }
            }
            ",
            OrderedMap::new(),
        );
        assert!(*union_checked.lock().expect("lock"));
    }

    #[test]
    fn covariant_and_unimplemented_interface_filtering() {
        let cov_checked = Arc::new(Mutex::new(false));
        let cov_flag = Arc::clone(&cov_checked);
        let cov_schema = test_schema(TYPE_COND_SDL, "covariant", move |ss| {
            let a_fields = ss.immediate_fields_for_type("ConcreteA");
            assert_eq!(a_fields.len(), 1);
            assert_eq!(a_fields[0].name(), "related");
            assert_eq!(a_fields[0].return_type(), Some("ConcreteA"));
            assert_eq!(a_fields[0].field_nodes().len(), 2);
            assert!(a_fields[0].selection_set().contains("id"));
            assert!(a_fields[0].selection_set().contains("onlyA"));
            *cov_flag.lock().expect("lock") = true;
        });

        run_query(
            &cov_schema,
            r"
            {
                covariant {
                    related { id }
                    ... on ConcreteA {
                        related { onlyA }
                    }
                }
            }
            ",
            OrderedMap::new(),
        );
        assert!(*cov_checked.lock().expect("lock"));

        // Interface-implements-interface with zero concrete implementors.
        let bare_schema = Schema::from_sdl(
            r"
            type Query { base: Base }
            interface Base { id: ID! }
            interface Derived implements Base { id: ID! extra: String }
            ",
        )
        .expect("bare schema");
        let doc = ast::parse("{ base { id ... on Derived { extra } } }")
            .into_result()
            .expect("parse");
        let ast::Definition::Operation(op) = &doc.definitions[0] else {
            unreachable!()
        };
        let ast::Selection::Field(base_field) = &op.selection_set.selections[0] else {
            unreachable!()
        };
        let frags = HashMap::new();
        let vars = OrderedMap::new();
        let lookahead = SelectionSetLookahead::new(
            &bare_schema,
            std::slice::from_ref(&base_field),
            "Base",
            &frags,
            &vars,
        );
        assert!(lookahead.contains("id"));
        assert!(lookahead.contains("extra"));
        assert!(lookahead.contains_for_type("Derived", "id"));
        assert!(lookahead.contains_for_type("Derived", "extra"));
    }

    #[test]
    fn skip_and_include_directives_literals_and_variables() {
        let sdl = r"
            type Query { item: Item }
            type Item {
                keptLiteral: String
                skippedLiteral: String
                excludedLiteral: String
                keptVar: String
                skippedVar: String
                excludedVar: String
                inlineKept: String
                inlineSkipped: String
                fragSkippedThenIncluded: String
                fragVarExcluded: String
                bothDirsExcluded: String
                nested: Nested
            }
            type Nested { leaf: String }
        ";

        let checked = Arc::new(Mutex::new(false));
        let flag = Arc::clone(&checked);
        let schema = test_schema(sdl, "item", move |ss| {
            assert!(ss.contains("keptLiteral"));
            assert!(!ss.contains("skippedLiteral"));
            assert!(!ss.contains("excludedLiteral"));

            assert!(ss.contains("keptVar"));
            assert!(!ss.contains("skippedVar"));
            assert!(!ss.contains("excludedVar"));

            assert!(ss.contains("inlineKept"));
            assert!(!ss.contains("inlineSkipped"));

            // First spread of `...Reused` had `@include(if: false)`, second has
            // `@include(if: true)` — the skipped spread must not poison the
            // visited fragment set.
            assert!(ss.contains("fragSkippedThenIncluded"));
            assert!(!ss.contains("fragVarExcluded"));
            assert!(!ss.contains("bothDirsExcluded"));

            // Skipped copy of `nested { leaf }` must not leak `leaf`.
            assert!(!ss.contains("nested/leaf"));
            assert!(!ss.contains("nested"));

            *flag.lock().expect("lock") = true;
        });

        let mut vars = OrderedMap::new();
        vars.insert("doSkip".to_owned(), Value::Boolean(true));
        vars.insert("doNotSkip".to_owned(), Value::Boolean(false));
        vars.insert("doInclude".to_owned(), Value::Boolean(true));
        vars.insert("doNotInclude".to_owned(), Value::Boolean(false));

        run_query(
            &schema,
            r"
            query ($doSkip: Boolean!, $doNotSkip: Boolean!, $doInclude: Boolean!, $doNotInclude: Boolean!) {
                item {
                    keptLiteral @skip(if: false) @include(if: true)
                    skippedLiteral @skip(if: true)
                    excludedLiteral @include(if: false)
                    keptVar @skip(if: $doNotSkip) @include(if: $doInclude)
                    skippedVar @skip(if: $doSkip)
                    excludedVar @include(if: $doNotInclude)
                    bothDirsExcluded @include(if: true) @skip(if: $doSkip)
                    ... on Item @include(if: $doInclude) { inlineKept }
                    ... on Item @skip(if: $doSkip) { inlineSkipped }
                    ...Reused @include(if: false)
                    ...Reused @include(if: $doInclude)
                    ...ExcludedFrag @skip(if: $doSkip)
                    nested @skip(if: $doSkip) { leaf }
                }
            }
            fragment Reused on Item { fragSkippedThenIncluded }
            fragment ExcludedFrag on Item { fragVarExcluded }
            ",
            vars,
        );
        assert!(*checked.lock().expect("lock"));

        // All selections excluded -> `is_empty()` is true.
        let empty_checked = Arc::new(Mutex::new(false));
        let empty_flag = Arc::clone(&empty_checked);
        let empty_schema = test_schema(sdl, "item", move |ss| {
            assert!(ss.is_empty());
            assert!(ss.immediate_fields().is_empty());
            *empty_flag.lock().expect("lock") = true;
        });
        run_query(
            &empty_schema,
            "{ item { keptLiteral @skip(if: true) } }",
            OrderedMap::new(),
        );
        assert!(*empty_checked.lock().expect("lock"));
    }

    #[test]
    fn merged_duplicate_field_selections_across_fragments_and_repeated_fields() {
        let sdl = r"
            type Query {
                user: User
            }
            type User {
                id: ID!
                profile: Profile
            }
            type Profile {
                bio: String
                avatar: Avatar
                settings: Settings
            }
            type Avatar { url: String }
            type Settings { theme: String }
        ";

        let checked = Arc::new(Mutex::new(false));
        let flag = Arc::clone(&checked);

        let schema = test_schema(sdl, "user", move |ss| {
            // Merged across repeated top-level `user` fields.
            assert_eq!(ss.field_nodes().len(), 2);
            assert!(ss.contains("id"));
            assert!(ss.contains("profile/bio"));
            assert!(ss.contains("profile/avatar/url"));
            assert!(ss.contains("profile/settings/theme"));

            let fields = ss.immediate_fields();
            let names: Vec<_> = fields.iter().map(SelectedField::name).collect();
            assert_eq!(names, vec!["profile", "id"]);

            let profile = &fields[0];
            assert_eq!(profile.name(), "profile");
            // `profile` was selected inside both `FragA` and `FragB`.
            assert_eq!(profile.field_nodes().len(), 2);
            assert!(std::ptr::eq(profile.field_node(), profile.field_nodes()[0]));

            let profile_ss = profile.selection_set();
            assert_eq!(profile_ss.field_nodes().len(), 2);
            assert!(profile_ss.contains("bio"));
            assert!(profile_ss.contains("avatar/url"));
            assert!(profile_ss.contains("settings/theme"));

            let child_names: Vec<_> = profile_ss
                .immediate_fields()
                .into_iter()
                .map(|f| f.name())
                .collect();
            assert_eq!(child_names, vec!["bio", "avatar", "settings"]);

            *flag.lock().expect("lock") = true;
        });

        run_query(
            &schema,
            r"
            {
                user {
                    ...FragA
                }
                user {
                    ...FragB
                    id
                }
            }
            fragment FragA on User {
                profile {
                    bio
                    avatar { url }
                }
            }
            fragment FragB on User {
                profile {
                    bio
                    settings { theme }
                }
            }
            ",
            OrderedMap::new(),
        );
        assert!(*checked.lock().expect("lock"));
    }

    #[test]
    fn owned_resolve_context_selection_set_works() {
        struct OwnedInspector;

        impl crate::FieldResolver for OwnedInspector {
            fn resolve<'a>(&'a self, ctx: crate::ResolveContext<'a>) -> crate::ResolveFuture<'a> {
                let has_b = ctx.selection_set().contains("b");
                crate::ResolveFuture::ready_value(Ok(Value::object([("b", Value::Boolean(has_b))])))
            }

            fn resolve_owned<'a>(
                &'a self,
                ctx: &mut Option<crate::OwnedResolveContext<'a>>,
            ) -> Option<crate::ResolveFuture<'a>> {
                let owned = ctx.take()?;
                Some(crate::ResolveFuture::pending_value(async move {
                    let has_b = owned.selection_set().contains("b");
                    Ok(Value::object([("b", Value::Boolean(has_b))]))
                }))
            }
        }

        let schema = SchemaBuilder::new()
            .add_sdl("type Query { item: Item } type Item { a: String b: Boolean }")
            .resolver_impl("Query", "item", OwnedInspector)
            .build()
            .expect("schema");
        let resp = block_on(execute(&schema, ExecutionRequest::new("{ item { b } }")));
        assert!(resp.errors.is_empty(), "{:?}", resp.errors);
        assert_eq!(
            resp.data.expect("data").to_json_string(),
            r#"{"item":{"b":true}}"#
        );
    }

    #[test]
    fn lookahead_types_are_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<SelectionSetLookahead<'static>>();
        assert_send_sync::<SelectedField<'static>>();
    }

    #[test]
    fn interface_narrowed_to_overlapping_interface_keeps_parent_field_defs() {
        // Regression: narrowing an interface parent (`Node`) to an overlapping
        // interface (`Named`) that does not declare `related` used to lose the
        // field's return type, dropping typed fragments under it.
        let schema = Schema::from_sdl(
            r"
            type Query { node: Node }
            interface Named { name: String! }
            interface Node { id: ID! related: Node }
            type ConcreteA implements Node & Named {
                id: ID!
                name: String!
                related: Node
                onlyA: Int
            }
            ",
        )
        .expect("schema");
        let doc = ast::parse("{ node { related { ... on ConcreteA { onlyA } } } }")
            .into_result()
            .expect("parse");
        let ast::Definition::Operation(op) = &doc.definitions[0] else {
            unreachable!()
        };
        let ast::Selection::Field(node_field) = &op.selection_set.selections[0] else {
            unreachable!()
        };
        let frags = HashMap::new();
        let vars = OrderedMap::new();
        let ss = SelectionSetLookahead::new(
            &schema,
            std::slice::from_ref(&node_field),
            "Node",
            &frags,
            &vars,
        );
        assert!(ss.contains("related/onlyA"));

        let named_fields = ss.immediate_fields_for_type("Named");
        assert_eq!(named_fields.len(), 1);
        assert_eq!(named_fields[0].name(), "related");
        assert_eq!(named_fields[0].return_type(), Some("Node"));
        assert_eq!(named_fields[0].selection_set().parent_return_type(), "Node");
        assert!(ss.contains_for_type("Named", "related/onlyA"));
        assert!(ss.contains_for_type("Named", "**/onlyA"));
    }

    #[test]
    fn selected_field_selection_set_borrows_merged_nodes() {
        let schema = Schema::from_sdl(
            "type Query { user: User } type User { profile: Profile } \
             type Profile { bio: String avatar: String }",
        )
        .expect("schema");
        let doc = ast::parse("{ user { profile { bio } profile { avatar } } }")
            .into_result()
            .expect("parse");
        let ast::Definition::Operation(op) = &doc.definitions[0] else {
            unreachable!()
        };
        let ast::Selection::Field(user) = &op.selection_set.selections[0] else {
            unreachable!()
        };
        let frags = HashMap::new();
        let vars = OrderedMap::new();
        let ss =
            SelectionSetLookahead::new(&schema, std::slice::from_ref(&user), "User", &frags, &vars);
        let fields = ss.immediate_fields();
        assert_eq!(fields.len(), 1);
        let profile = &fields[0];
        assert_eq!(profile.field_nodes().len(), 2);
        // Borrowing must not clone the merged node list.
        assert!(std::ptr::eq(
            profile.selection_set().field_nodes().as_ptr(),
            profile.field_nodes().as_ptr()
        ));
        assert!(profile.selection_set().contains("bio"));
        assert!(profile.selection_set().contains("avatar"));
        let owned = profile.clone().into_selection_set();
        assert!(owned.contains("avatar"));
    }
}
