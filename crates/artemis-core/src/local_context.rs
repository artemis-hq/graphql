//! Subtree-scoped immutable local context (`LocalContext`), mirroring
//! `graphql-java`'s `DataFetcherResult` local-context propagation with
//! Rust-idiomatic typed layering.
//!
//! Unlike [`crate::RequestData`] (which is shared across the entire request),
//! [`LocalContext`] flows strictly downward along the GraphQL execution tree:
//!
//! - Extending a [`LocalContext`] layers a typed value on top of the inherited
//!   context without mutating or copying it (siblings remain isolated).
//! - Descendant fields (children, grandchildren, list elements, `@defer`
//!   branches, `@stream` items, federation entity subtrees, subscription
//!   events) inherit the active [`LocalContext`].
//! - Setting a value of the same Rust type shadows the ancestor's value for
//!   that subtree; setting a different type composes alongside ancestor types.
//! - [`LocalContextUpdate::Replace`] / [`LocalContextUpdate::clear`] let a
//!   field replace or clear inherited local context completely.

use std::any::{Any, TypeId};
use std::fmt;
use std::sync::Arc;

use crate::map::OrderedMap;
use crate::value::Value;

/// Subtree-scoped heterogeneous context container indexed by concrete Rust
/// [`TypeId`].
///
/// Internally this is a persistent, parent-linked chain (`Option<Arc<...>>`):
/// an empty `LocalContext` is a single null pointer (zero heap allocations and
/// zero atomic operations on clone), and extending it shares the parent chain
/// in `O(1)` time without copying.
#[derive(Default, Clone)]
pub struct LocalContext {
    head: Option<Arc<LocalNode>>,
}

const _: () = assert!(std::mem::size_of::<LocalContext>() == std::mem::size_of::<usize>());

enum LocalNode {
    Single {
        type_id: TypeId,
        value: Arc<dyn Any + Send + Sync>,
        parent: Option<Arc<Self>>,
    },
    Many {
        entries: OrderedMap<TypeId, Arc<dyn Any + Send + Sync>>,
        parent: Option<Arc<Self>>,
    },
}

impl fmt::Debug for LocalContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut layers = 0usize;
        let mut entries = 0usize;
        let mut cur = self.head.as_deref();
        while let Some(node) = cur {
            layers += 1;
            match node {
                LocalNode::Single { parent, .. } => {
                    entries += 1;
                    cur = parent.as_deref();
                }
                LocalNode::Many {
                    entries: map,
                    parent,
                } => {
                    entries += map.len();
                    cur = parent.as_deref();
                }
            }
        }
        f.debug_struct("LocalContext")
            .field("layers", &layers)
            .field("entries", &entries)
            .finish()
    }
}

enum FoundLocal<'a> {
    Direct(&'a Arc<dyn Any + Send + Sync>),
    WrappedArc(&'a Arc<dyn Any + Send + Sync>),
}

impl LocalContext {
    /// Create an empty `LocalContext`.
    #[inline]
    pub const fn new() -> Self {
        Self { head: None }
    }

    /// Return `true` if no local context entries are present.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.head.is_none()
    }

    /// Builder-style: layer `value` on top of `self`, shadowing any existing
    /// value of type `T`.
    ///
    /// Passing an `Arc<T>` is transparently found by
    /// [`LocalContext::get::<T>()`], [`LocalContext::get_arc::<T>()`], and
    /// [`LocalContext::contains::<T>()`]; prefer [`LocalContext::with_arc`]
    /// to avoid an extra outer `Arc` wrapper.
    #[inline]
    pub fn with<T: Send + Sync + 'static>(self, value: T) -> Self {
        self.with_arc(Arc::new(value))
    }

    /// Builder-style: layer an already `Arc`-wrapped value on top of `self`
    /// without an extra outer `Arc` wrapper. Keyed by `T`, not `Arc<T>`.
    #[inline]
    pub fn with_arc<T: Send + Sync + 'static>(self, value: Arc<T>) -> Self {
        Self {
            head: Some(Arc::new(LocalNode::Single {
                type_id: TypeId::of::<T>(),
                value,
                parent: self.head,
            })),
        }
    }

    /// Layer `value` onto `self` in place, shadowing any existing value of
    /// type `T`.
    ///
    /// Passing an `Arc<T>` is transparently found by
    /// [`LocalContext::get::<T>()`], [`LocalContext::get_arc::<T>()`], and
    /// [`LocalContext::contains::<T>()`]; prefer [`LocalContext::insert_arc`]
    /// to avoid an extra outer `Arc` wrapper.
    #[inline]
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) -> &mut Self {
        self.insert_arc(Arc::new(value))
    }

    /// Layer an already `Arc`-wrapped value onto `self` in place without an
    /// extra outer `Arc` wrapper. Keyed by `T`, not `Arc<T>`.
    #[inline]
    pub fn insert_arc<T: Send + Sync + 'static>(&mut self, value: Arc<T>) -> &mut Self {
        let parent = self.head.take();
        self.head = Some(Arc::new(LocalNode::Single {
            type_id: TypeId::of::<T>(),
            value,
            parent,
        }));
        self
    }

    /// Return `true` if a value of type `T` (or a wrapped `Arc<T>` fallback)
    /// is present in any layer.
    #[inline]
    pub fn contains<T: Send + Sync + 'static>(&self) -> bool {
        if self.head.is_none() {
            return false;
        }
        self.find_entry(TypeId::of::<T>(), TypeId::of::<Arc<T>>())
            .is_some()
    }

    /// Retrieve a reference to the nearest (most deeply nested) value of type `T`.
    ///
    /// A wrapped `Arc<T>` (from `with(arc)` / `insert(arc)`) counts as a value
    /// of type `T`: whichever of the two was layered last wins.
    #[inline]
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.head.as_ref()?;
        match self.find_entry(TypeId::of::<T>(), TypeId::of::<Arc<T>>())? {
            FoundLocal::Direct(v) => v.downcast_ref::<T>(),
            FoundLocal::WrappedArc(v) => v.downcast_ref::<Arc<T>>().map(Arc::as_ref),
        }
    }

    /// Retrieve a cloned `Arc<T>` for the nearest value of type `T`.
    ///
    /// A wrapped `Arc<T>` (from `with(arc)` / `insert(arc)`) counts as a value
    /// of type `T`: whichever of the two was layered last wins.
    #[inline]
    pub fn get_arc<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        self.head.as_ref()?;
        match self.find_entry(TypeId::of::<T>(), TypeId::of::<Arc<T>>())? {
            FoundLocal::Direct(v) => Arc::clone(v).downcast::<T>().ok(),
            FoundLocal::WrappedArc(v) => v.downcast_ref::<Arc<T>>().map(Arc::clone),
        }
    }

    /// Find the most recently layered direct `T` or wrapped `Arc<T>` entry.
    ///
    /// Entries of a `Many` layer are ordered oldest to newest (see
    /// [`overlay_entry`]), so a composed update resolves exactly like the
    /// separate layers it was composed from.
    #[inline(never)]
    fn find_entry(&self, direct_id: TypeId, arc_id: TypeId) -> Option<FoundLocal<'_>> {
        let mut cur = self.head.as_deref();
        while let Some(node) = cur {
            match node {
                LocalNode::Single {
                    type_id,
                    value,
                    parent,
                } => {
                    if *type_id == direct_id {
                        return Some(FoundLocal::Direct(value));
                    }
                    if *type_id == arc_id {
                        return Some(FoundLocal::WrappedArc(value));
                    }
                    cur = parent.as_deref();
                }
                LocalNode::Many { entries, parent } => {
                    if entries.len() <= crate::map::INDEX_THRESHOLD {
                        for (k, v) in entries.as_slice().iter().rev() {
                            if *k == direct_id {
                                return Some(FoundLocal::Direct(v));
                            }
                            if *k == arc_id {
                                return Some(FoundLocal::WrappedArc(v));
                            }
                        }
                    } else {
                        match (entries.get_full(&direct_id), entries.get_full(&arc_id)) {
                            (Some((direct_pos, _)), Some((arc_pos, v))) if arc_pos > direct_pos => {
                                return Some(FoundLocal::WrappedArc(v));
                            }
                            (Some((_, v)), _) => return Some(FoundLocal::Direct(v)),
                            (None, Some((_, v))) => return Some(FoundLocal::WrappedArc(v)),
                            (None, None) => {}
                        }
                    }
                    cur = parent.as_deref();
                }
            }
        }
        None
    }

    /// Apply a [`LocalContextUpdate`] on top of `self`, returning the child
    /// subtree's [`LocalContext`].
    #[inline]
    pub fn apply(&self, update: LocalContextUpdate) -> Self {
        match update {
            LocalContextUpdate::ExtendOne { type_id, value } => Self {
                head: Some(Arc::new(LocalNode::Single {
                    type_id,
                    value,
                    parent: self.head.clone(),
                })),
            },
            LocalContextUpdate::ExtendMany(entries) => match entries.len() {
                0 => self.clone(),
                1 => {
                    let (type_id, value) = entries
                        .into_iter()
                        .next()
                        .expect("ExtendMany with len == 1 has one entry");
                    Self {
                        head: Some(Arc::new(LocalNode::Single {
                            type_id,
                            value,
                            parent: self.head.clone(),
                        })),
                    }
                }
                _ => Self {
                    head: Some(Arc::new(LocalNode::Many {
                        entries,
                        parent: self.head.clone(),
                    })),
                },
            },
            LocalContextUpdate::Replace(ctx) => ctx,
        }
    }

    /// Borrowed variant of [`LocalContext::apply`].
    #[inline]
    pub fn apply_ref(&self, update: &LocalContextUpdate) -> Self {
        self.apply(update.clone())
    }
}

/// A local-context transition attached to a resolved value for its child
/// subtree.
#[derive(Clone)]
pub enum LocalContextUpdate {
    /// Layer one typed value on top of the inherited [`LocalContext`].
    ExtendOne {
        /// Concrete Rust [`TypeId`] of `value`.
        type_id: TypeId,
        /// The stored value.
        value: Arc<dyn Any + Send + Sync>,
    },
    /// Layer multiple typed values on top of the inherited [`LocalContext`],
    /// ordered oldest to newest: if the map holds both a `T` and an `Arc<T>`
    /// entry, the later one answers lookups of `T`.
    ExtendMany(OrderedMap<TypeId, Arc<dyn Any + Send + Sync>>),
    /// Replace the inherited [`LocalContext`] completely (use
    /// [`LocalContext::new`] to clear all inherited entries).
    Replace(LocalContext),
}

impl fmt::Debug for LocalContextUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ExtendOne { .. } => f.debug_struct("ExtendOne").finish(),
            Self::ExtendMany(entries) => f
                .debug_struct("ExtendMany")
                .field("entry_count", &entries.len())
                .finish(),
            Self::Replace(ctx) => f.debug_tuple("Replace").field(ctx).finish(),
        }
    }
}

impl LocalContextUpdate {
    /// Extend the inherited [`LocalContext`] with `value`.
    #[inline]
    pub fn extend<T: Send + Sync + 'static>(value: T) -> Self {
        Self::extend_arc(Arc::new(value))
    }

    /// Extend the inherited [`LocalContext`] with an `Arc<T>`.
    #[inline]
    pub fn extend_arc<T: Send + Sync + 'static>(value: Arc<T>) -> Self {
        Self::ExtendOne {
            type_id: TypeId::of::<T>(),
            value,
        }
    }

    /// Replace the inherited [`LocalContext`] with `ctx`.
    #[inline]
    pub const fn replace(ctx: LocalContext) -> Self {
        Self::Replace(ctx)
    }

    /// Clear all inherited [`LocalContext`] entries for this subtree.
    #[inline]
    pub const fn clear() -> Self {
        Self::Replace(LocalContext::new())
    }

    /// Return `true` if applying this update leaves any [`LocalContext`]
    /// unchanged (an empty [`LocalContextUpdate::ExtendMany`]).
    #[inline]
    pub fn is_noop(&self) -> bool {
        matches!(self, Self::ExtendMany(entries) if entries.is_empty())
    }

    /// Canonicalize this update:
    /// - an empty [`LocalContextUpdate::ExtendMany`] becomes `None`;
    /// - a single-entry [`LocalContextUpdate::ExtendMany`] collapses to
    ///   [`LocalContextUpdate::ExtendOne`];
    /// - all other variants are returned unchanged as `Some`.
    pub fn canonicalize(self) -> Option<Self> {
        match self {
            Self::ExtendMany(entries) => canonical_extend_map(entries),
            other => Some(other),
        }
    }

    #[inline]
    fn contains_type_id(&self, id: TypeId) -> bool {
        match self {
            Self::ExtendOne { type_id, .. } => *type_id == id,
            Self::ExtendMany(entries) => entries.contains_key(&id),
            Self::Replace(_) => false,
        }
    }

    #[inline]
    fn update_kind(&self) -> UpdateKind {
        match self {
            Self::ExtendOne { .. } => UpdateKind::Extend,
            Self::ExtendMany(entries) => {
                if entries.is_empty() {
                    UpdateKind::Noop
                } else {
                    UpdateKind::Extend
                }
            }
            Self::Replace(_) => UpdateKind::Replace,
        }
    }

    /// Layer an additional typed value onto this update.
    pub fn and_with<T: Send + Sync + 'static>(self, value: T) -> Self {
        self.and_with_arc(Arc::new(value))
    }

    /// Layer an additional `Arc<T>` onto this update.
    pub fn and_with_arc<T: Send + Sync + 'static>(self, value: Arc<T>) -> Self {
        let new_id = TypeId::of::<T>();
        let new_val: Arc<dyn Any + Send + Sync> = value;
        match self {
            Self::ExtendOne {
                type_id,
                value: prev,
            } => {
                if type_id == new_id {
                    Self::ExtendOne {
                        type_id: new_id,
                        value: new_val,
                    }
                } else {
                    let mut map = OrderedMap::with_capacity(2);
                    map.push_unique(type_id, prev);
                    map.push_unique(new_id, new_val);
                    Self::ExtendMany(map)
                }
            }
            Self::ExtendMany(mut map) => {
                overlay_entry(&mut map, new_id, new_val);
                canonical_extend_map(map).expect("map has at least one entry after insert")
            }
            Self::Replace(ctx) => Self::Replace(LocalContext {
                head: Some(Arc::new(LocalNode::Single {
                    type_id: new_id,
                    value: new_val,
                    parent: ctx.head,
                })),
            }),
        }
    }

    /// Compose two updates so `outer` is applied on top of `inner`:
    /// `base.apply(compose(inner, outer)) == base.apply(inner).apply(outer)`.
    ///
    /// Canonicalizes single-entry maps to [`LocalContextUpdate::ExtendOne`].
    pub fn compose(inner: Self, outer: Self) -> Self {
        match (inner, outer) {
            (_, Self::Replace(ctx)) => Self::Replace(ctx),
            (Self::Replace(ctx), other) => Self::Replace(ctx.apply(other)),
            (
                Self::ExtendOne {
                    type_id: id1,
                    value: v1,
                },
                Self::ExtendOne {
                    type_id: id2,
                    value: v2,
                },
            ) => {
                if id1 == id2 {
                    Self::ExtendOne {
                        type_id: id2,
                        value: v2,
                    }
                } else {
                    let mut map = OrderedMap::with_capacity(2);
                    map.push_unique(id1, v1);
                    map.push_unique(id2, v2);
                    Self::ExtendMany(map)
                }
            }
            (Self::ExtendOne { type_id, value }, Self::ExtendMany(other)) => {
                if other.is_empty() {
                    return Self::ExtendOne { type_id, value };
                }
                let mut map = OrderedMap::with_capacity(other.len() + 1);
                map.push_unique(type_id, value);
                for (k, v) in other {
                    overlay_entry(&mut map, k, v);
                }
                canonical_extend_map(map).expect("map has at least one entry")
            }
            (Self::ExtendMany(mut map), Self::ExtendOne { type_id, value }) => {
                if map.is_empty() {
                    return Self::ExtendOne { type_id, value };
                }
                overlay_entry(&mut map, type_id, value);
                canonical_extend_map(map).expect("map has at least one entry")
            }
            (Self::ExtendMany(mut map), Self::ExtendMany(other)) => {
                for (k, v) in other {
                    overlay_entry(&mut map, k, v);
                }
                canonical_extend_map(map).unwrap_or_else(|| Self::ExtendMany(OrderedMap::new()))
            }
        }
    }

    /// Compose two optional updates canonically (`second` applied on top of
    /// `first`), returning `None` when both are absent or no-ops.
    pub fn compose_opt(first: Option<Self>, second: Option<Self>) -> Option<Self> {
        match (
            first.and_then(Self::canonicalize),
            second.and_then(Self::canonicalize),
        ) {
            (None, None) => None,
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (Some(a), Some(b)) => Some(Self::compose(a, b)),
        }
    }
}

/// Set `type_id` to `value` as the newest entry of `entries`.
///
/// Unlike [`OrderedMap::insert`], a replaced key moves to the end: `T` and
/// `Arc<T>` are distinct keys that both answer lookups of `T`, so
/// [`LocalContext::get`] relies on entry order to tell which was layered last.
fn overlay_entry(
    entries: &mut OrderedMap<TypeId, Arc<dyn Any + Send + Sync>>,
    type_id: TypeId,
    value: Arc<dyn Any + Send + Sync>,
) {
    entries.shift_remove(&type_id);
    entries.insert(type_id, value);
}

fn canonical_extend_map(
    entries: OrderedMap<TypeId, Arc<dyn Any + Send + Sync>>,
) -> Option<LocalContextUpdate> {
    match entries.len() {
        0 => None,
        1 => {
            let (type_id, value) = entries
                .into_iter()
                .next()
                .expect("map with len == 1 has one entry");
            Some(LocalContextUpdate::ExtendOne { type_id, value })
        }
        _ => Some(LocalContextUpdate::ExtendMany(entries)),
    }
}

// ---------------------------------------------------------------------------
// Explicit LocalContextTree composition state machine
// (model-checked in crates/artemis-core/spec/LocalContextTree.tla)
// ---------------------------------------------------------------------------

/// Explicit structural shape of an `Option<LocalContextTree>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TreeStateKind {
    /// No local context updates anywhere in this subtree (`None`).
    None,
    /// Node-level update only (`Scoped { update, items: None }`).
    ScopedOnly,
    /// Per-item list updates only (`List(items)`).
    ListOnly,
    /// Both a node-level update and per-item updates (`Scoped { update, items: Some(_) }`).
    ScopedList,
}

/// Direction in which a [`LocalContextUpdate`] composes with a
/// [`LocalContextTree`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreeComposeMode {
    /// Enclosing lexical scope (left action): `outer` applies *before* the
    /// inner tree so inner node and item updates shadow `outer`.
    ///
    /// Law: `eval(u · T, base, path) == eval(T, base.apply(u), path)`.
    OuterScope,
    /// Post-update / override (right action): `update` applies *on top of* the
    /// existing tree at both node level and every list item recursively.
    ///
    /// Law: `eval(T · u, base, path) == eval(T, base, path).apply(u)`.
    ApplyOnTop,
}

/// Abstract classification of a [`LocalContextUpdate`] for the transition
/// table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UpdateKind {
    /// Empty `ExtendMany` (identity).
    Noop,
    /// Non-empty `ExtendOne` or `ExtendMany`.
    Extend,
    /// `Replace(ctx)` (including `clear()`).
    Replace,
}

/// How a tree transition updates the node-level [`LocalContextUpdate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NodeUpdateAction {
    /// Keep the existing node-level update unchanged (or absent).
    Keep,
    /// Store the incoming update directly at the node.
    UseIncoming,
    /// Compose `LocalContextUpdate::compose(incoming, existing)` (outer wraps inner).
    ComposeOuterOverInner,
    /// Compose `LocalContextUpdate::compose(existing, incoming)` (incoming on top of existing).
    ComposeInnerThenIncoming,
}

/// How a tree transition handles per-item list subtrees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ItemsAction {
    /// No items present or discard all per-item subtrees.
    Drop,
    /// Keep existing per-item subtrees unchanged.
    Preserve,
    /// Push an incoming `Extend` update down into every per-item subtree
    /// (removing overridden keys and re-applying `Extend` on top of item
    /// `Replace` nodes), dropping `items` if all collapse to `None`.
    PushExtend,
}

/// Pure decision produced by [`tree_transition_plan`] for a
/// `(TreeStateKind, TreeComposeMode, UpdateKind)` triple.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TreeTransitionPlan {
    pub(crate) node: NodeUpdateAction,
    pub(crate) items: ItemsAction,
}

/// Pure transition table for [`LocalContextTree::transition`], matching
/// `TransitionPlan(state, mode, updKind)` in
/// `crates/artemis-core/spec/LocalContextTree.tla` across all 24 triples.
#[allow(clippy::match_same_arms)]
pub(crate) const fn tree_transition_plan(
    state: TreeStateKind,
    mode: TreeComposeMode,
    update: UpdateKind,
) -> TreeTransitionPlan {
    match (state, mode, update) {
        (TreeStateKind::None | TreeStateKind::ScopedOnly, _, UpdateKind::Noop) => {
            TreeTransitionPlan {
                node: NodeUpdateAction::Keep,
                items: ItemsAction::Drop,
            }
        }
        (TreeStateKind::ListOnly | TreeStateKind::ScopedList, _, UpdateKind::Noop) => {
            TreeTransitionPlan {
                node: NodeUpdateAction::Keep,
                items: ItemsAction::Preserve,
            }
        }
        (
            TreeStateKind::None,
            TreeComposeMode::OuterScope,
            UpdateKind::Extend | UpdateKind::Replace,
        ) => TreeTransitionPlan {
            node: NodeUpdateAction::UseIncoming,
            items: ItemsAction::Drop,
        },
        (
            TreeStateKind::ListOnly,
            TreeComposeMode::OuterScope,
            UpdateKind::Extend | UpdateKind::Replace,
        ) => TreeTransitionPlan {
            node: NodeUpdateAction::UseIncoming,
            items: ItemsAction::Preserve,
        },
        (
            TreeStateKind::ScopedOnly,
            TreeComposeMode::OuterScope,
            UpdateKind::Extend | UpdateKind::Replace,
        ) => TreeTransitionPlan {
            node: NodeUpdateAction::ComposeOuterOverInner,
            items: ItemsAction::Drop,
        },
        (
            TreeStateKind::ScopedList,
            TreeComposeMode::OuterScope,
            UpdateKind::Extend | UpdateKind::Replace,
        ) => TreeTransitionPlan {
            node: NodeUpdateAction::ComposeOuterOverInner,
            items: ItemsAction::Preserve,
        },
        (
            TreeStateKind::None
            | TreeStateKind::ScopedOnly
            | TreeStateKind::ListOnly
            | TreeStateKind::ScopedList,
            TreeComposeMode::ApplyOnTop,
            UpdateKind::Replace,
        ) => TreeTransitionPlan {
            node: NodeUpdateAction::UseIncoming,
            items: ItemsAction::Drop,
        },
        (TreeStateKind::None, TreeComposeMode::ApplyOnTop, UpdateKind::Extend) => {
            TreeTransitionPlan {
                node: NodeUpdateAction::UseIncoming,
                items: ItemsAction::Drop,
            }
        }
        (TreeStateKind::ScopedOnly, TreeComposeMode::ApplyOnTop, UpdateKind::Extend) => {
            TreeTransitionPlan {
                node: NodeUpdateAction::ComposeInnerThenIncoming,
                items: ItemsAction::Drop,
            }
        }
        (TreeStateKind::ListOnly, TreeComposeMode::ApplyOnTop, UpdateKind::Extend) => {
            TreeTransitionPlan {
                node: NodeUpdateAction::UseIncoming,
                items: ItemsAction::PushExtend,
            }
        }
        (TreeStateKind::ScopedList, TreeComposeMode::ApplyOnTop, UpdateKind::Extend) => {
            TreeTransitionPlan {
                node: NodeUpdateAction::ComposeInnerThenIncoming,
                items: ItemsAction::PushExtend,
            }
        }
    }
}

/// Tree of local-context updates mirroring a resolved [`Value`] only at nodes
/// where local context is attached (supports both field-level and recursive
/// per-list-item local context).
#[derive(Clone, Debug)]
pub enum LocalContextTree {
    /// Apply `update` to the current [`LocalContext`] for this value's subtree,
    /// with optional per-element updates if the value is a [`Value::List`].
    Scoped {
        /// Update applied at this value.
        update: LocalContextUpdate,
        /// Optional per-element updates for a list value.
        items: Option<Box<[Option<Self>]>>,
    },
    /// Keep the inherited [`LocalContext`] at this list level, applying
    /// per-element updates to individual list elements.
    List(Box<[Option<Self>]>),
}

impl LocalContextTree {
    /// Create a scoped update with no per-item list updates.
    #[inline]
    pub const fn scoped(update: LocalContextUpdate) -> Self {
        Self::Scoped {
            update,
            items: None,
        }
    }

    /// Create a list tree from per-element updates, recursively canonicalizing
    /// every item and returning `None` if every element is `None` or a no-op
    /// (avoiding heap allocation when no item sets context).
    pub fn list(mut items: Vec<Option<Self>>) -> Option<Self> {
        let mut any_some = false;
        for slot in &mut items {
            if let Some(child) = slot.take()
                && let Some(canon) = child.canonicalize()
            {
                any_some = true;
                *slot = Some(canon);
            }
        }
        if any_some {
            Some(Self::List(items.into_boxed_slice()))
        } else {
            None
        }
    }

    /// Recursively canonicalize this tree:
    /// - empty [`LocalContextUpdate::ExtendMany`] updates are dropped (collapsing
    ///   `Scoped` with items to `List`, or without items to `None`);
    /// - single-entry `ExtendMany` updates collapse to `ExtendOne`;
    /// - empty or all-`None` `items` slices are dropped.
    pub fn canonicalize(self) -> Option<Self> {
        match self {
            Self::Scoped { update, items } => {
                let update = update.canonicalize();
                let items = items.and_then(canonicalize_items);
                match (update, items) {
                    (Some(update), items) => Some(Self::Scoped { update, items }),
                    (None, Some(items)) => Some(Self::List(items)),
                    (None, None) => None,
                }
            }
            Self::List(items) => canonicalize_items(items).map(Self::List),
        }
    }

    /// Single explicit canonical transition function driving both outer-scope
    /// wrapping ([`TreeComposeMode::OuterScope`]) and post-update overrides
    /// ([`TreeComposeMode::ApplyOnTop`]).
    pub fn transition(
        tree: Option<Box<Self>>,
        mode: TreeComposeMode,
        update: LocalContextUpdate,
    ) -> Option<Box<Self>> {
        let tree = tree.and_then(|b| (*b).canonicalize());
        let state = match &tree {
            None => TreeStateKind::None,
            Some(Self::Scoped { items: None, .. }) => TreeStateKind::ScopedOnly,
            Some(Self::List(_)) => TreeStateKind::ListOnly,
            Some(Self::Scoped { items: Some(_), .. }) => TreeStateKind::ScopedList,
        };
        let upd_kind = update.update_kind();
        let plan = tree_transition_plan(state, mode, upd_kind);

        let (existing_update, existing_items) = match tree {
            None => (None, None),
            Some(Self::Scoped { update, items }) => (Some(update), items),
            Some(Self::List(items)) => (None, Some(items)),
        };

        let incoming = update.canonicalize();
        let next_items = match plan.items {
            ItemsAction::Drop => None,
            ItemsAction::Preserve => existing_items,
            ItemsAction::PushExtend => {
                let ext = incoming
                    .as_ref()
                    .expect("PushExtend only planned for non-noop Extend");
                existing_items.and_then(|its| apply_extend_to_items(its, ext))
            }
        };

        let next_update = match plan.node {
            NodeUpdateAction::Keep => existing_update,
            NodeUpdateAction::UseIncoming => incoming,
            NodeUpdateAction::ComposeOuterOverInner => Some(LocalContextUpdate::compose(
                incoming.expect("ComposeOuterOverInner requires non-noop incoming"),
                existing_update.expect("ComposeOuterOverInner requires existing update"),
            )),
            NodeUpdateAction::ComposeInnerThenIncoming => Some(LocalContextUpdate::compose(
                existing_update.expect("ComposeInnerThenIncoming requires existing update"),
                incoming.expect("ComposeInnerThenIncoming requires non-noop incoming"),
            )),
        };

        match (next_update, next_items) {
            (Some(update), items) => Some(Box::new(Self::Scoped { update, items })),
            (None, Some(items)) => Some(Box::new(Self::List(items))),
            (None, None) => None,
        }
    }

    /// Wrap an optional inner [`LocalContextTree`] inside an outer scope
    /// `outer` (left action: `outer` applies before `inner`, so `inner`
    /// shadows `outer`). Returns `None` if both `outer` and `inner` are no-ops.
    #[inline]
    pub fn compose_outer(outer: LocalContextUpdate, inner: Option<Box<Self>>) -> Option<Box<Self>> {
        Self::transition(inner, TreeComposeMode::OuterScope, outer)
    }

    /// Apply `update` on top of an optional existing [`LocalContextTree`]
    /// (right action: `update` overrides both the node and every list item
    /// recursively). Returns `None` if both `inner` and `update` are no-ops.
    #[inline]
    pub fn apply_update(inner: Option<Box<Self>>, update: LocalContextUpdate) -> Option<Box<Self>> {
        Self::transition(inner, TreeComposeMode::ApplyOnTop, update)
    }

    /// Wrap an optional inner [`LocalContextTree`] inside an outer scope
    /// `outer` (`outer` applies first, then `inner` shadows it).
    ///
    /// Prefer [`LocalContextTree::compose_outer`] when `outer` may be an empty
    /// [`LocalContextUpdate::ExtendMany`] so a no-op collapses to `None`.
    pub fn wrap(outer: LocalContextUpdate, inner: Option<Box<Self>>) -> Self {
        match Self::compose_outer(outer, inner) {
            Some(tree) => *tree,
            None => Self::Scoped {
                update: LocalContextUpdate::ExtendMany(OrderedMap::new()),
                items: None,
            },
        }
    }

    /// Apply this tree's node-level update (if any) to `base`, returning the
    /// active [`LocalContext`] for this value and any per-element list updates.
    #[inline]
    pub fn split_for_value(
        self,
        base: &LocalContext,
    ) -> (LocalContext, Option<Box<[Option<Self>]>>) {
        match self {
            Self::Scoped { update, items } => (base.apply(update), items),
            Self::List(items) => (base.clone(), Some(items)),
        }
    }

    /// Borrowed variant of [`LocalContextTree::split_for_value`].
    #[inline]
    pub fn split_for_value_ref(
        &self,
        base: &LocalContext,
    ) -> (LocalContext, Option<&[Option<Self>]>) {
        match self {
            Self::Scoped { update, items } => (base.apply_ref(update), items.as_deref()),
            Self::List(items) => (base.clone(), Some(items.as_ref())),
        }
    }
}

/// Output of a [`crate::FieldResolver`], [`crate::EventStream`], or
/// [`crate::incremental::ItemStream`]: a GraphQL [`Value`] paired with an
/// optional [`LocalContextTree`] to propagate into child selection sets.
#[derive(Debug, Clone)]
pub struct ResolvedValue {
    /// The resolved GraphQL runtime value.
    pub value: Value,
    /// Optional local-context update(s) for this value's subtree.
    pub local_updates: Option<Box<LocalContextTree>>,
}

impl Default for ResolvedValue {
    #[inline]
    fn default() -> Self {
        Self::new(Value::Null)
    }
}

impl From<Value> for ResolvedValue {
    #[inline]
    fn from(value: Value) -> Self {
        Self::new(value)
    }
}

impl ResolvedValue {
    /// Wrap a plain [`Value`] with no local-context update (zero allocation).
    #[inline]
    pub const fn new(value: Value) -> Self {
        Self {
            value,
            local_updates: None,
        }
    }

    /// Construct a `ResolvedValue` with an explicit [`LocalContextTree`].
    #[inline]
    pub const fn with_local_updates(
        value: Value,
        local_updates: Option<Box<LocalContextTree>>,
    ) -> Self {
        Self {
            value,
            local_updates,
        }
    }

    /// Layer a typed local-context value onto this resolved value's subtree.
    #[inline]
    pub fn with_local<T: Send + Sync + 'static>(self, local: T) -> Self {
        self.with_update(LocalContextUpdate::extend(local))
    }

    /// Layer an `Arc<T>` local-context value onto this resolved value's subtree.
    #[inline]
    pub fn with_local_arc<T: Send + Sync + 'static>(self, local: Arc<T>) -> Self {
        self.with_update(LocalContextUpdate::extend_arc(local))
    }

    /// Replace the inherited [`LocalContext`] for this resolved value's subtree.
    #[inline]
    pub fn replace_local(self, local: LocalContext) -> Self {
        self.with_update(LocalContextUpdate::replace(local))
    }

    /// Clear all inherited [`LocalContext`] entries for this resolved value's
    /// subtree.
    #[inline]
    pub fn clear_local(self) -> Self {
        self.with_update(LocalContextUpdate::clear())
    }

    /// Apply a [`LocalContextUpdate`] on top of any local context already
    /// attached to `self` (both at node level and recursively across per-item
    /// list context).
    #[inline]
    pub fn with_update(self, update: LocalContextUpdate) -> Self {
        Self {
            value: self.value,
            local_updates: LocalContextTree::apply_update(self.local_updates, update),
        }
    }

    /// Wrap this resolved value inside an outer [`LocalContextUpdate`] scope
    /// (`outer` applies before any local context already attached to `self`,
    /// so inner updates shadow `outer`).
    #[inline]
    pub fn wrap_update(self, outer: LocalContextUpdate) -> Self {
        Self {
            value: self.value,
            local_updates: LocalContextTree::compose_outer(outer, self.local_updates),
        }
    }

    /// Transform the underlying [`Value`] while preserving any attached
    /// local-context tree.
    #[inline]
    pub fn map_value(self, f: impl FnOnce(Value) -> Value) -> Self {
        Self {
            value: f(self.value),
            local_updates: self.local_updates,
        }
    }
}

/// Explicit state backing [`ResolvedListBuilder`].
#[derive(Debug, Clone)]
enum ListBuilderState {
    /// No element currently carries a canonical [`LocalContextTree`]
    /// (zero heap allocation for per-item local context).
    Plain(Vec<Value>),
    /// At least one element carries a canonical [`LocalContextTree`].
    ///
    /// Invariants maintained on every transition:
    /// - `locals.len() == values.len()`
    /// - `active == locals.iter().filter(|slot| slot.is_some()).count()`
    /// - `active >= 1`
    /// - Every `Some(tree)` in `locals` is canonical.
    Scoped {
        values: Vec<Value>,
        locals: Vec<Option<LocalContextTree>>,
        active: usize,
    },
}

/// Canonical, zero-overhead-when-unused builder for collecting a GraphQL list
/// of [`ResolvedValue`]s (sequentially via [`push`](Self::push) or into
/// pre-sized slots via [`with_len`](Self::with_len) + [`set`](Self::set)).
///
/// Every incoming [`LocalContextTree`] is canonicalized on insertion, and the
/// builder's internal state transitions explicitly between `Plain` (no
/// per-item local-context allocation) and `Scoped`, guaranteeing by
/// construction that:
/// - no allocation is made for per-item local context unless at least one item
///   attaches a canonical (non-noop) [`LocalContextTree`];
/// - overwriting the last scoped slot with `None` or a no-op tree transitions
///   back to `Plain` and drops the per-item vector;
/// - [`into_parts`](Self::into_parts) always returns `(values, locals)` where
///   `locals.is_some()` implies `locals.len() == values.len()` and at least
///   one entry is `Some(canonical_tree)`;
/// - [`into_resolved`](Self::into_resolved) returns a canonical
///   [`ResolvedValue`] in `O(1)` without re-scanning the list.
#[derive(Debug, Clone)]
pub struct ResolvedListBuilder {
    state: ListBuilderState,
}

impl Default for ResolvedListBuilder {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl ResolvedListBuilder {
    /// Create an empty list builder with no allocation.
    #[inline]
    pub const fn new() -> Self {
        Self {
            state: ListBuilderState::Plain(Vec::new()),
        }
    }

    /// Create an empty list builder reserving space for `capacity` values
    /// (without allocating per-item local-context storage).
    #[inline]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            state: ListBuilderState::Plain(Vec::with_capacity(capacity)),
        }
    }

    /// Create a pre-sized list builder filled with `len` [`Value::Null`] slots
    /// (without allocating per-item local-context storage).
    #[inline]
    pub fn with_len(len: usize) -> Self {
        Self {
            state: ListBuilderState::Plain(vec![Value::Null; len]),
        }
    }

    /// Number of values currently in the list.
    #[inline]
    pub const fn len(&self) -> usize {
        match &self.state {
            ListBuilderState::Plain(values) | ListBuilderState::Scoped { values, .. } => {
                values.len()
            }
        }
    }

    /// Return `true` if the list currently has zero elements.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return `true` if at least one element currently carries a canonical
    /// [`LocalContextTree`].
    #[inline]
    pub const fn has_locals(&self) -> bool {
        matches!(self.state, ListBuilderState::Scoped { .. })
    }

    /// Append a [`ResolvedValue`] to the end of the list, canonicalizing its
    /// local-context tree if present.
    #[inline]
    pub fn push(&mut self, item: ResolvedValue) {
        self.push_parts(item.value, item.local_updates);
    }

    /// Append a `(Value, Option<Box<LocalContextTree>>)` pair to the end of
    /// the list, canonicalizing `local_updates` if present.
    pub fn push_parts(&mut self, value: Value, local_updates: Option<Box<LocalContextTree>>) {
        let canonical = local_updates.and_then(|tree| (*tree).canonicalize());
        match (&mut self.state, canonical) {
            (ListBuilderState::Plain(values), None) => {
                values.push(value);
            }
            (ListBuilderState::Plain(values), Some(tree)) => {
                let mut locals = Vec::with_capacity(values.len() + 1);
                locals.resize(values.len(), None);
                locals.push(Some(tree));
                let mut values = std::mem::take(values);
                values.push(value);
                self.state = ListBuilderState::Scoped {
                    values,
                    locals,
                    active: 1,
                };
            }
            (ListBuilderState::Scoped { values, locals, .. }, None) => {
                values.push(value);
                locals.push(None);
            }
            (
                ListBuilderState::Scoped {
                    values,
                    locals,
                    active,
                },
                Some(tree),
            ) => {
                values.push(value);
                locals.push(Some(tree));
                *active += 1;
            }
        }
    }

    /// Set the element at `idx` to `(value, local_updates)`, canonicalizing
    /// `local_updates` if present and clearing any prior local-context entry at
    /// `idx` when `local_updates` is `None` or a no-op.
    ///
    /// Panics if `idx >= self.len()`.
    pub fn set_parts(
        &mut self,
        idx: usize,
        value: Value,
        local_updates: Option<Box<LocalContextTree>>,
    ) {
        let canonical = local_updates.and_then(|tree| (*tree).canonicalize());
        match (&mut self.state, canonical) {
            (ListBuilderState::Plain(values), None) => {
                values[idx] = value;
            }
            (ListBuilderState::Plain(values), Some(tree)) => {
                values[idx] = value;
                let mut locals = vec![None; values.len()];
                locals[idx] = Some(tree);
                let values = std::mem::take(values);
                self.state = ListBuilderState::Scoped {
                    values,
                    locals,
                    active: 1,
                };
            }
            (
                ListBuilderState::Scoped {
                    values,
                    locals,
                    active,
                },
                Some(tree),
            ) => {
                values[idx] = value;
                if locals[idx].replace(tree).is_none() {
                    *active += 1;
                }
            }
            (
                ListBuilderState::Scoped {
                    values,
                    locals,
                    active,
                },
                None,
            ) => {
                values[idx] = value;
                if locals[idx].take().is_some() {
                    *active -= 1;
                    if *active == 0 {
                        let values = std::mem::take(values);
                        self.state = ListBuilderState::Plain(values);
                    }
                }
            }
        }
    }

    /// Set the element at `idx` to a [`ResolvedValue`].
    ///
    /// Panics if `idx >= self.len()`.
    #[inline]
    pub fn set(&mut self, idx: usize, item: ResolvedValue) {
        self.set_parts(idx, item.value, item.local_updates);
    }

    /// Consume the builder into its raw `(values, locals)` parts.
    ///
    /// Whenever `locals` is `Some(vec)`, `vec.len() == values.len()`, at least
    /// one slot is `Some`, and every `Some` tree is canonical.
    #[inline]
    pub fn into_parts(self) -> (Vec<Value>, Option<Vec<Option<LocalContextTree>>>) {
        match self.state {
            ListBuilderState::Plain(values) => (values, None),
            ListBuilderState::Scoped { values, locals, .. } => (values, Some(locals)),
        }
    }

    /// Consume the builder into a canonical [`ResolvedValue`] holding
    /// [`Value::List`].
    #[inline]
    pub fn into_resolved(self) -> ResolvedValue {
        match self.state {
            ListBuilderState::Plain(values) => ResolvedValue::new(Value::List(values)),
            ListBuilderState::Scoped { values, locals, .. } => ResolvedValue::with_local_updates(
                Value::List(values),
                Some(Box::new(LocalContextTree::List(locals.into_boxed_slice()))),
            ),
        }
    }
}

impl FromIterator<ResolvedValue> for ResolvedListBuilder {
    fn from_iter<I: IntoIterator<Item = ResolvedValue>>(iter: I) -> Self {
        let iter = iter.into_iter();
        let mut builder = Self::with_capacity(iter.size_hint().0);
        for item in iter {
            builder.push(item);
        }
        builder
    }
}

impl Extend<ResolvedValue> for ResolvedListBuilder {
    fn extend<I: IntoIterator<Item = ResolvedValue>>(&mut self, iter: I) {
        for item in iter {
            self.push(item);
        }
    }
}

fn canonicalize_items(
    items: Box<[Option<LocalContextTree>]>,
) -> Option<Box<[Option<LocalContextTree>]>> {
    let mut vec = items.into_vec();
    let mut any_some = false;
    for slot in &mut vec {
        if let Some(child) = slot.take()
            && let Some(canon) = child.canonicalize()
        {
            any_some = true;
            *slot = Some(canon);
        }
    }
    if any_some {
        Some(vec.into_boxed_slice())
    } else {
        None
    }
}

fn apply_extend_to_items(
    items: Box<[Option<LocalContextTree>]>,
    ext: &LocalContextUpdate,
) -> Option<Box<[Option<LocalContextTree>]>> {
    let mut vec = items.into_vec();
    let mut any_some = false;
    for slot in &mut vec {
        if let Some(child) = slot.take()
            && let Some(updated) = apply_extend_to_child(child, ext)
        {
            any_some = true;
            *slot = Some(updated);
        }
    }
    if any_some {
        Some(vec.into_boxed_slice())
    } else {
        None
    }
}

fn apply_extend_to_child(
    child: LocalContextTree,
    ext: &LocalContextUpdate,
) -> Option<LocalContextTree> {
    match child {
        LocalContextTree::List(items) => {
            apply_extend_to_items(items, ext).map(LocalContextTree::List)
        }
        LocalContextTree::Scoped { update, items } => {
            let next_items = items.and_then(|its| apply_extend_to_items(its, ext));
            // An unshadowed child entry may still be the `T` / `Arc<T>`
            // counterpart of an `ext` entry, which erased keys cannot reveal,
            // so re-layer `ext` on top instead of keeping the child as is.
            let fully_shadowed = match &update {
                LocalContextUpdate::Replace(_) => false,
                LocalContextUpdate::ExtendOne { type_id, .. } => ext.contains_type_id(*type_id),
                LocalContextUpdate::ExtendMany(entries) => {
                    entries.keys().all(|k| ext.contains_type_id(*k))
                }
            };
            let next_update =
                (!fully_shadowed).then(|| LocalContextUpdate::compose(update, ext.clone()));
            match (next_update, next_items) {
                (Some(update), items) => Some(LocalContextTree::Scoped { update, items }),
                (None, Some(items)) => Some(LocalContextTree::List(items)),
                (None, None) => None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    fn assert_builder_invariants(builder: &super::ResolvedListBuilder) {
        match &builder.state {
            super::ListBuilderState::Plain(_) => assert!(!builder.has_locals()),
            super::ListBuilderState::Scoped {
                values,
                locals,
                active,
            } => {
                assert!(builder.has_locals());
                assert_eq!(locals.len(), values.len());
                let real_active = locals.iter().filter(|s| s.is_some()).count();
                assert_eq!(*active, real_active);
                assert!(*active >= 1);
                for tree in locals.iter().flatten() {
                    if let super::LocalContextTree::Scoped { update, .. } = tree
                        && let super::LocalContextUpdate::ExtendMany(map) = update
                    {
                        assert!(map.len() >= 2, "non-canonical ExtendMany stored in builder");
                    }
                }
            }
        }
    }

    fn noop_scoped() -> super::LocalContextTree {
        super::LocalContextTree::Scoped {
            update: super::LocalContextUpdate::ExtendMany(crate::map::OrderedMap::new()),
            items: None,
        }
    }

    fn single_entry_extend_many(v: u32) -> super::LocalContextTree {
        let mut map = crate::map::OrderedMap::new();
        map.insert(
            std::any::TypeId::of::<u32>(),
            std::sync::Arc::new(v) as std::sync::Arc<dyn std::any::Any + Send + Sync>,
        );
        super::LocalContextTree::Scoped {
            update: super::LocalContextUpdate::ExtendMany(map),
            items: None,
        }
    }

    #[test]
    fn resolved_list_builder_push_stays_plain_for_plain_and_noop_items() {
        let mut b = super::ResolvedListBuilder::with_capacity(4);
        assert!(b.is_empty());
        assert!(!b.has_locals());
        assert_builder_invariants(&b);

        b.push(super::ResolvedValue::new(crate::value::Value::Int(1)));
        b.push(super::ResolvedValue::with_local_updates(
            crate::value::Value::Int(2),
            Some(Box::new(noop_scoped())),
        ));
        b.push(super::ResolvedValue::with_local_updates(
            crate::value::Value::Int(3),
            Some(Box::new(super::LocalContextTree::List(Box::new([
                None,
                Some(noop_scoped()),
            ])))),
        ));
        assert_eq!(b.len(), 3);
        assert!(!b.has_locals());
        assert_builder_invariants(&b);

        let (vals, locals) = b.clone().into_parts();
        assert_eq!(vals.len(), 3);
        assert!(locals.is_none());

        let rv = b.into_resolved();
        assert!(rv.local_updates.is_none());
        assert_eq!(
            rv.value,
            crate::value::Value::List(vec![
                crate::value::Value::Int(1),
                crate::value::Value::Int(2),
                crate::value::Value::Int(3),
            ])
        );
    }

    #[test]
    fn resolved_list_builder_push_aligns_and_canonicalizes() {
        let mut b = super::ResolvedListBuilder::new();
        b.push(super::ResolvedValue::new(crate::value::Value::Int(0)));
        b.push(super::ResolvedValue::with_local_updates(
            crate::value::Value::Int(1),
            Some(Box::new(noop_scoped())),
        ));
        assert!(!b.has_locals());

        // First real (non-canonical 1-entry ExtendMany) triggers Plain -> Scoped and canonicalizes.
        b.push(super::ResolvedValue::with_local_updates(
            crate::value::Value::Int(2),
            Some(Box::new(single_entry_extend_many(20))),
        ));
        assert_builder_invariants(&b);
        b.push(super::ResolvedValue::new(crate::value::Value::Int(3)));
        b.push(super::ResolvedValue::new(crate::value::Value::Int(4)).with_local(40u32));
        assert_builder_invariants(&b);

        let (vals, locals) = b.clone().into_parts();
        assert_eq!(vals.len(), 5);
        let locals = locals.expect("must have locals");
        assert_eq!(locals.len(), 5);
        assert!(locals[0].is_none());
        assert!(locals[1].is_none());
        assert!(matches!(
            locals[2],
            Some(super::LocalContextTree::Scoped {
                update: super::LocalContextUpdate::ExtendOne { .. },
                items: None,
            })
        ));
        assert!(locals[3].is_none());
        assert!(locals[4].is_some());

        let rv = b.into_resolved();
        let Some(tree) = rv.local_updates else {
            panic!("expected List tree");
        };
        let (_, items) = tree.split_for_value(&super::LocalContext::new());
        let items = items.expect("list items");
        assert_eq!(items.len(), 5);
        assert_eq!(
            items[2]
                .as_ref()
                .unwrap()
                .split_for_value_ref(&super::LocalContext::new())
                .0
                .get::<u32>(),
            Some(&20)
        );
        assert_eq!(
            items[4]
                .as_ref()
                .unwrap()
                .split_for_value_ref(&super::LocalContext::new())
                .0
                .get::<u32>(),
            Some(&40)
        );
    }

    #[test]
    fn resolved_list_builder_indexed_set_out_of_order_and_overwrite_to_plain() {
        let mut b = super::ResolvedListBuilder::with_len(3);
        assert_eq!(b.len(), 3);
        assert!(!b.has_locals());
        assert_builder_invariants(&b);

        // No-op tree at slot 2 keeps Plain.
        b.set_parts(
            2,
            crate::value::Value::Int(2),
            Some(Box::new(noop_scoped())),
        );
        assert!(!b.has_locals());
        assert_builder_invariants(&b);

        // Set slot 2 scoped -> Plain -> Scoped (active = 1).
        b.set(
            2,
            super::ResolvedValue::new(crate::value::Value::Int(20)).with_local(200u32),
        );
        assert_builder_invariants(&b);

        // Set slot 0 scoped out of order -> Scoped (active = 2).
        b.set_parts(
            0,
            crate::value::Value::Int(10),
            Some(Box::new(single_entry_extend_many(100))),
        );
        assert_builder_invariants(&b);

        // Overwrite slot 0 with another scoped value -> active stays 2.
        b.set(
            0,
            super::ResolvedValue::new(crate::value::Value::Int(11)).with_local(101u32),
        );
        assert_builder_invariants(&b);

        // Overwrite slot 0 with plain value -> clears slot 0, active = 1.
        b.set_parts(0, crate::value::Value::Int(12), None);
        assert!(b.has_locals());
        assert_builder_invariants(&b);

        // Overwrite slot 2 (last active) with no-op -> clears slot 2, transitions Scoped -> Plain!
        b.set_parts(
            2,
            crate::value::Value::Int(22),
            Some(Box::new(noop_scoped())),
        );
        assert!(!b.has_locals());
        assert_builder_invariants(&b);

        let (vals, locals) = b.into_parts();
        assert_eq!(
            vals,
            vec![
                crate::value::Value::Int(12),
                crate::value::Value::Null,
                crate::value::Value::Int(22),
            ]
        );
        assert!(locals.is_none());
    }

    #[test]
    fn resolved_list_builder_from_iterator_and_extend() {
        let mut b: super::ResolvedListBuilder = [
            super::ResolvedValue::new(crate::value::Value::Int(1)),
            super::ResolvedValue::new(crate::value::Value::Int(2)).with_local(2u32),
        ]
        .into_iter()
        .collect();
        b.extend([super::ResolvedValue::with_local_updates(
            crate::value::Value::Int(3),
            Some(Box::new(noop_scoped())),
        )]);
        assert_builder_invariants(&b);
        let (vals, locals) = b.into_parts();
        assert_eq!(vals.len(), 3);
        let locals = locals.expect("locals");
        assert_eq!(locals.len(), 3);
        assert!(locals[0].is_none());
        assert!(locals[1].is_some());
        assert!(locals[2].is_none());
    }

    #[test]
    fn local_context_contains_wrapped_arc_and_nearest_layer_shadowing() {
        use std::any::{Any, TypeId};
        use std::sync::Arc;

        #[derive(Debug, PartialEq, Eq)]
        struct Tag(&'static str);
        struct Pad<const N: usize>;

        fn many_update(
            extra: bool,
            direct: Option<Tag>,
            wrapped: Option<Arc<Tag>>,
        ) -> super::LocalContextUpdate {
            let mut map: crate::map::OrderedMap<TypeId, Arc<dyn Any + Send + Sync>> =
                crate::map::OrderedMap::new();
            map.insert(TypeId::of::<Pad<0>>(), Arc::new(Pad::<0>));
            map.insert(TypeId::of::<Pad<1>>(), Arc::new(Pad::<1>));
            if extra {
                map.insert(TypeId::of::<Pad<2>>(), Arc::new(Pad::<2>));
                map.insert(TypeId::of::<Pad<3>>(), Arc::new(Pad::<3>));
                map.insert(TypeId::of::<Pad<4>>(), Arc::new(Pad::<4>));
                map.insert(TypeId::of::<Pad<5>>(), Arc::new(Pad::<5>));
                map.insert(TypeId::of::<Pad<6>>(), Arc::new(Pad::<6>));
                map.insert(TypeId::of::<Pad<7>>(), Arc::new(Pad::<7>));
                map.insert(TypeId::of::<Pad<8>>(), Arc::new(Pad::<8>));
                map.insert(TypeId::of::<Pad<9>>(), Arc::new(Pad::<9>));
                map.insert(TypeId::of::<Pad<10>>(), Arc::new(Pad::<10>));
                map.insert(TypeId::of::<Pad<11>>(), Arc::new(Pad::<11>));
                map.insert(TypeId::of::<Pad<12>>(), Arc::new(Pad::<12>));
            }
            if let Some(d) = direct {
                map.insert(TypeId::of::<Tag>(), Arc::new(d));
            }
            if let Some(w) = wrapped {
                map.insert(TypeId::of::<Arc<Tag>>(), Arc::new(w));
            }
            super::LocalContextUpdate::ExtendMany(map)
        }

        let empty = super::LocalContext::new();
        assert!(!empty.contains::<Tag>());
        assert_eq!(empty.get::<Tag>(), None);
        assert!(empty.get_arc::<Tag>().is_none());

        // Single-layer shadowing: parent T -> child Arc<T>.
        let child_arc = Arc::new(Tag("child-arc"));
        let shadowed_by_arc = super::LocalContext::new()
            .with(Tag("parent-direct"))
            .with(Arc::clone(&child_arc));
        assert!(shadowed_by_arc.contains::<Tag>());
        assert!(shadowed_by_arc.contains::<Arc<Tag>>());
        assert_eq!(shadowed_by_arc.get::<Tag>(), Some(&Tag("child-arc")));
        assert!(Arc::ptr_eq(
            &shadowed_by_arc.get_arc::<Tag>().unwrap(),
            &child_arc
        ));

        // Single-layer shadowing: parent Arc<T> -> child T.
        let parent_arc = Arc::new(Tag("parent-arc"));
        let shadowed_by_direct = super::LocalContext::new()
            .with(Arc::clone(&parent_arc))
            .with(Tag("child-direct"));
        assert_eq!(shadowed_by_direct.get::<Tag>(), Some(&Tag("child-direct")));
        assert_eq!(
            shadowed_by_direct.get_arc::<Tag>().as_deref(),
            Some(&Tag("child-direct"))
        );

        // Parent with_arc(Arc<T>) shadowed by child with(Arc<T>), and with_arc does not match Arc<T>.
        let base_arc_only = super::LocalContext::new().with_arc(Arc::clone(&parent_arc));
        assert!(base_arc_only.contains::<Tag>());
        assert!(!base_arc_only.contains::<Arc<Tag>>());
        let child_over_with_arc = base_arc_only.with(Arc::clone(&child_arc));
        assert!(Arc::ptr_eq(
            &child_over_with_arc.get_arc::<Tag>().unwrap(),
            &child_arc
        ));

        // Parent Many layer with T shadowed by child Single layer with Arc<T>.
        for large in [false, true] {
            let parent_many = super::LocalContext::new().apply(many_update(
                large,
                Some(Tag("many-direct")),
                None,
            ));
            assert!(parent_many.contains::<Tag>());
            let child_over_many = parent_many.with(Arc::clone(&child_arc));
            assert_eq!(child_over_many.get::<Tag>(), Some(&Tag("child-arc")));
            assert!(Arc::ptr_eq(
                &child_over_many.get_arc::<Tag>().unwrap(),
                &child_arc
            ));

            // Within one Many layer the newest of T and Arc<T> wins, exactly as
            // if the entries had been applied as separate layers.
            let arc_newest = many_update(
                large,
                Some(Tag("same-direct")),
                Some(Arc::clone(&parent_arc)),
            );
            let ctx = super::LocalContext::new().apply(arc_newest.clone());
            assert!(ctx.contains::<Tag>());
            assert!(Arc::ptr_eq(&ctx.get_arc::<Tag>().unwrap(), &parent_arc));
            assert_eq!(ctx.get::<Tag>(), Some(&Tag("parent-arc")));
            assert!(Arc::ptr_eq(ctx.get::<Arc<Tag>>().unwrap(), &parent_arc));

            // Re-layering T makes it the newest again, although its key was
            // already present ahead of Arc<T>.
            let ctx = super::LocalContext::new().apply(arc_newest.and_with(Tag("re-layered")));
            assert_eq!(ctx.get::<Tag>(), Some(&Tag("re-layered")));
            assert_eq!(ctx.get_arc::<Tag>().as_deref(), Some(&Tag("re-layered")));
            assert!(Arc::ptr_eq(ctx.get::<Arc<Tag>>().unwrap(), &parent_arc));
        }
    }
}
